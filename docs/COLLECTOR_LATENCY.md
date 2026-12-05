> 分钟计算时机与验收口径见 [MARKET_FEATURES](MARKET_FEATURES.md)：初版 now-2、定稿 now-7 与迟到修订已实现；5 秒延迟仅为监控参考。合约数量由 OKX 目录动态决定，下文 289 合约为历史测试规模。

# Collector latency and late feature repair

The 289-contract profile identified per-event Redis requests as 34% of collector main-thread work. The following trade admission and dedup behavior applies to legacy mode. Bounded tasks (`buffer_max_size`) let dedup checks from a connection share a pipeline. Memory is checked and reserved first, without holding a lock across network I/O. Redis checks and durable markers batch over 5ms, with a configurable 2s total budget. Cache failure falls back to database primary keys and increments `redis_failures`. Database failures release reservations and fail the collector. Only durable writes publish seen markers. Memory markers and pending writes are bounded. Marker eviction can cause another lookup or primary-key conflict. Redis dedup TTL is **one hour**. [Batch trade ingestion](TRADE_BATCH_INGEST.md)

Latest cache values coalesce by `(kind, symbol)` and SET in one pipeline at most once a second during normal operation. Non-trade kinds also publish that coalesced value. **Trades publish separately and individually**, in source admission order per symbol, after database durability. A bounded queue flushes every 100ms in one pipeline with a configurable 2s background timeout (`redis_publish_timeout_seconds`). Dedup uses its own configurable 2s budget (`redis_dedup_timeout_seconds`). A 75ms deadline was below observed event-loop scheduling delays and cancelled healthy commands. This is not a guaranteed 250ms publication budget. The trade latest-value Lua call never publishes a second copy. The queue holds at most `buffer_max_size` pending events plus one in-flight batch of that size. Overflow, failed/ambiguous batches and shutdown cancellation increment `trade_publish_dropped`; failed batches also increment `trade_publish_failures`, exposed in collector status logs. Failed pub/sub batches are not retried to avoid duplication or reordering. Durable historical trades remain in PostgreSQL regardless of live-stream drops. Shutdown drains pending publications. Only the newest event per key survives latest-cache coalescing; historical events still all go to PostgreSQL. Failed flushes retain values, newer values arriving during a flush remain pending, and Redis shutdown flushes the remainder. New cache keys apply backpressure at the configured buffer bound. Order book depth remains 20 and historical sampling remains 60s; further upstream book optimization needs a new profile after removing Redis round trips.

## WebSocket connection stalls

On 2026-11-30, during the US session, trade receipt lag (`receipt_timestamp - time`) had a p99 above 5 seconds in six minutes: 14:44 (23.6s), 14:45, 16:01 (6s), 16:45–16:46 (22s), and 17:49 (7s). Every late trade belonged to shard 0 (`crc32(symbol) % 2 == 0`). In each event a set of symbols went silent and then flushed together. The 14:44 set was about 41 symbols and flushed at 14:45:12–13. The 16:45 set was about 80 symbols and flushed at 16:46:21–25. The sets were disjoint. With 149 symbols and `limit=100` per connection, shard 0 has two public trade connections, so each set fits one connection. The other shard-0 symbols kept flowing. Shard CPU stayed under 10%, event-loop lag max stayed under 12ms, pending writes stayed low, and those windows produced no non-status log lines.

Cryptofeed reads one frame at a time on each connection. `ConnectionHandler._handler` awaits the per-message handler before it pulls the next frame, and `WSAsyncConn.read` sets `last_message` when it yields that frame. The websockets client may buffer up to `max_queue=4` frames before TCP backpressure; those frames do not update `last_message` until the previous handler returns. An awaited callback therefore holds the read loop and looks like a silent socket. The receipt time is the read time. A synchronous block of the event loop would stall the probe task as well. The measured loop lag makes an awaited callback, or a socket that stopped delivering frames, the two cases this probe separates. Protocol pings (`ping_interval=10`, `ping_timeout=None`) do not update `last_message`. The library watcher still checks every 30 seconds and closes only when `last_message` is set and older than `feed_timeout_seconds` (default 30), so it needs 30–60 seconds and ignores a connection that has never read a frame.

Every `PublicOKX` connection, on the main collector and on each trade shard, runs one probe task. The separate books process does not use `PublicOKX`. The task ticks every `feed_stall_tick_seconds` (default 1). Silence is `now - last_message`, or time since subscribe when no frame has arrived. At `feed_stall_probe_seconds` of silence (default 5), with no probe outstanding, it sends the text `ping` that OKX answers with `pong` and records `probe_sent_at`. Any frame read after that send, including `pong`, within `feed_stall_pong_seconds` (default 5) clears the probe. No frame inside that window marks the connection stalled. `stall_started` is the last frame read before the unanswered probe, snapshotted when the ping is sent, because the next `read()` overwrites `last_message` before `message_handler` runs. If no frame has ever arrived, `stall_started` is the subscribe time. The probe logs `feed_connection_stalled` once, with `process`, `label`, `silence_seconds`, `probe_age_seconds`, and `channels`. The label is the endpoint without its query string, the connection's index among handlers on that endpoint, the lexicographically first trade symbol, and the trade-symbol count (`wss://ws.okx.com/ws/v5/public#0 BTC-USDT-SWAP/2`). It contains no secrets. `pong_timeouts` and `stalls_total` both increment on that detection.

While a connection stays silent, a text ping still goes out at least every 10 seconds, so the OKX 30-second idle close still sees an application frame. The probe ping counts toward that interval. A keepalive sent while a probe is outstanding does not move `probe_sent_at`. After a stall is declared, further pings are keepalives only and do not start a new probe. `feed_stall_probe_seconds + feed_stall_pong_seconds` must be less than `feed_timeout_seconds`, so the probe reports the stall before the watcher can hide it. A connection that has never delivered a frame is still closed after `feed_timeout_seconds`. A failed ping logs `feed_keepalive_failed` and closes the socket. Resubscribe cancels and replaces the one probe task for that connection id. A trade shard that has lost its lease still refuses to subscribe.

The next frame on a stalled connection ends the stall. `stall_seconds` is the gap from `stall_started` to that frame's read time. Messages read in the following 2 seconds, including the ending frame, increment `burst_messages`. `feed_connection_stall_ended` is written when that window closes, or when a later frame arrives after it, so the count is complete. `stall_seconds` stays the value at the ending frame.

`feed_stall_action` is `log` or `reconnect`, default `log`. Log mode leaves the socket open. Reconnect mode closes it once, logs `feed_connection_stall_reconnect`, and lets cryptofeed reconnect and resubscribe the same way the 30-second watcher does. A frame that is already in hand when the deadline passes ends the stall and does not reconnect. Trades dropped across the gap are healed by the existing repair: `Completeness.short_trade_minutes` selects confirmed 1-minute candles whose stored trade volume is short and backfills those minutes. The open minute is outside that repair. That is the cost of closing a live trade socket.

`PublicOKX.message_handler` measures monotonic time around the handler, including awaited callbacks. At or above `feed_handler_slow_seconds` (default 1) it logs `feed_handler_slow` with `process`, the connection label, `seconds`, and the channel when the frame contains `"channel":"..."`. The log is limited to one line per connection per 10 seconds. `handler_slow_total` counts every slow call. A stall whose `handler_slow_total` did not move, on a process whose loop lag stayed small, points at the socket. A stall whose `handler_max_seconds` is near the silence points at the callback holding the read loop.

`connection_status()` includes `feed_connections`, one dict per armed connection and no history list:

- `label`, `last_message_age_seconds`, `stalled`
- `stalls_total`, `max_stall_seconds`, `last_stall_seconds`, `last_stall_at`
- `probes_sent`, `pong_timeouts`, `stall_reconnects`
- `handler_slow_total`, `handler_max_seconds`

While a stall is open, the reported `last_stall_seconds` and `max_stall_seconds` include the running duration. The stored maximum is updated when the stall ends. `last_stall_seconds` is null before the first stall. `handler_max_seconds` is 0 when no handler has been slow. The block is in the main `collector_status` log and the `collector:status` Redis key, in each shard's `trade_shard_status` log and `collector:trades:{index}:status` key, and on the pipeline snapshot as `collector.feed_connections`. Older Redis payloads omit the key, and the API leaves it null.

Settings, also environment variables of the same name in upper case: `feed_stall_tick_seconds` (1), `feed_stall_probe_seconds` (5), `feed_stall_pong_seconds` (5), `feed_stall_action` (`log`), `feed_handler_slow_seconds` (1).

## Trade data lag

On 2026-12-01, during the US session, with a68a8f8 in log mode, trade receipt lag (`receipt_timestamp - time`, per-minute p99) exceeded 5 seconds five times: 15:12 (38s, 135 symbols on both shards), 16:22 (22s, 97 symbols on shard 0), 18:00–18:03 (196s, 99 symbols on shard 1 connection #0, `1INCH-USDT-SWAP/100`), 18:08 (10s, 80 symbols on shard 1), and 18:43 (28s, 36 symbols on shard 1). The stall probe logged nothing: 0 stalls and 0 pong timeouts. The connection never went silent. Late trades kept arriving, the lag grew about one second per second, and then a catch-up burst arrived. At 16:22 the lag went from 6s to 22s between 16:22:50 and 16:23:18, and about 1,200 rows arrived in 16:23:19–20. During that trickle, shard CPU was 2–3%, loop lag stayed under 0.03s, `handler_slow` was 0, and the sibling connection in the same process was normal. The delay is upstream of this process.

The silence probe cannot see a trickle. It measures time since the last frame, and these sockets kept delivering frames the whole time. What we need is the lag of the exchange trade time against the read time, per connection, so we can see how often this happens, whether it sticks to one connection, endpoint or time of day, and how long it lasts.

`PublicOKX` measures it only on a connection whose subscription includes `TRADES`. `_arm_stall` stores that flag. Book, open-interest, funding, liquidation and candle frames are not read for this: their `ts` means something else, and a candle `ts` is the candle start. A connection that also carries one of those channels checks for the compact `"channel":"trades"` before it looks at a timestamp. A trades-only connection, which is what a trade shard runs, skips that check.

On each trade frame, next to the existing stall hook in `message_handler`, the exchange time comes from the raw string. There is no `json.loads`. The handler finds the last `"ts":"`, reads the following 13-digit millisecond value, and sets `lag = timestamp - ts/1000`. `timestamp` is cryptofeed's wall-clock read time, the same clock as the stored `receipt_timestamp`. Cryptofeed 2.5.0's OKX `_trade` uses that field: each object in `data` carries `"ts"` as a millisecond string, and the parser divides by 1000. OKX sends compact JSON, with no space after the colon. A frame with no `"ts":"` (a subscribe ack, an error, `pong`) is ignored. A value that is not 13 digits inside quotes is ignored, and a parse failure does not raise.

On a trades-only connection the steady path, while no episode is open and the lag is under the threshold, is one `rfind`, one 13-character slice and `int`, one subtraction and a compare, then two float stores. It does not build a sample list, write a log line, or start a task.

An OKX `trades` push is a `data` array. The channel aggregates matches that share a taker order, price and source into one object, and `count` is how many matches that object represents. The documented example has one object. The field is still an array, and cryptofeed 2.5.0 loops over every object, so one frame can hold several trades with different `ts` values. This signal uses the last `"ts":"`, because that is one `rfind`. The lag on a stored row is that row's own `ts`. The largest lag in the frame is the smallest `ts`. If a push mixes an older trade with a newer one and the array is oldest-first, the last `ts` under-states the lag the rows will show. Scanning every `ts` would close that gap and is a later change, not this one.

`feed_lag_threshold_seconds` defaults to 5 and `feed_lag_clear_seconds` defaults to 1. Both must be greater than 0, and the clear level must be strictly below the threshold. The names are also environment variables in upper case.

An episode starts on the first trade frame with `lag >= threshold` while none is open. It logs `feed_connection_lagging` once, with `process`, `label`, `lag_seconds` and `symbol` (the frame's `instId`). More lagging frames do not log again. While it is open the connection tracks the max lag, the number of trade frames, and up to 5 distinct `instId` values. That list is allocated only while an episode is open. A frame with `clear <= lag < threshold` keeps the episode open.

The episode ends on the first trade frame with `lag < clear`. `feed_connection_lag_ended` is written when the next 2 seconds have closed, on a later trade frame, on the existing probe tick, or when the connection is resubscribed, so `catchup_frames` is complete. There is no extra task. The same 2 second window the stall burst uses is the idea; the lag window is its own constant. The log has `process`, `label`, `duration_seconds` (read time of the clearing frame minus the opening frame), `max_lag_seconds`, `frames` (trade frames while the episode was open, not the clearing frame), `symbols_sample`, and `catchup_frames` (trade frames read after the clearing frame, at or before that frame's read time plus 2 seconds).

A resubscribe closes an episode that is still open and logs `feed_connection_lag_ended` with `reason="reconnect"`. The open episode's samples are dropped. If the episode had already cleared and was only waiting out the catch-up window, that end is logged without `reason`, with the count so far. Lifetime counters stay on the connection object, the same way stall totals do. A new connection object starts them at zero.

The same `feed_connections` rows gain:

- `trade_lag_seconds`, the last trade-frame lag, null until the first parsed trade
- `trade_lag_max_seconds`, the largest single lag on this connection object, null until that first trade
- `lag_episodes_total`
- `lag_episode_active`, and `lag_episode_seconds` (how long the active episode has run; 0 when none is active)
- `max_lag_episode_seconds`, `last_lag_episode_at` (read time of the frame that opened the latest episode), `last_lag_episode_max_seconds` (max lag of the latest episode that has ended)

While an episode is open, the reported `max_lag_episode_seconds` includes the running duration. The stored maximum is updated when the episode ends. A connection with no trades subscription reports null or 0 for every one of these, including `lag_episode_active` null. `feed_connections` is still one dict per armed connection and is passed through whole: the shard `trade_shard_status` log and `collector:trades:{index}:status` key, the main `collector_status` log and `collector:status` key, and the pipeline snapshot's `collector.feed_connections`. The API types that field as a list of dicts, so these keys are not a new schema field.

This is observe-only. It does not close the socket, change a subscription, or add an action. `feed_stall_action` still applies only to silence. Whether a lag-triggered reconnect is worth doing is a later, separate decision.

Docker json logs (50m × 3) keep about 31 hours for the trade shards and the books process. On the 2026-12-02/03 close check, every `feed_connection_lag_ended` and `feed_connection_stall_ended` from before 2026-12-02 18:30 was already gone, so those episodes could only be inferred from the status counters. The busiest day so far, 2026-12-03, was 79 lag episodes and a handful of stalls. `feed_episodes` keeps that history for 180 days so days, connections, and the coming 4C/16G host can be compared.

The table is not `quality_logs`. Feature calculation treats `quality_logs` rows with `severity='error'` as anomalies, and that table retains 7 days. A feed episode must not change a feature row.

One finished episode is one row. A lag row starts at the first lagging frame's read time and ends at the frame that fell below the clear level, or at the resubscribe time when the episode was still open. A stall row starts at the silence origin and ends at the first frame after the silence, or at the resubscribe time when a declared stall never opened a burst. `duration_seconds` is the lag log's `duration_seconds`, or the stall's `stall_seconds`. `catchup_frames` is the lag catch-up count, or the stall's `burst_messages`. A stall closed by resubscribe before any burst stores `catchup_frames` NULL. `reason` is NULL for a normal end and `'reconnect'` when a resubscribe closed the episode. The primary key is `(started_at, process, label, kind)`. A repeat insert does nothing. The hypertable chunks `started_at` by 30 days and drops chunks older than 180 days.

The collector writes the row only where it already logs the episode end. The per-frame path does not build the row or touch the database. `PublicOKX` calls an optional sink and does not know about the database. `CryptofeedWrapper` schedules the insert, keeps at most 50 inserts in flight, and times each one out at 5 seconds. On shutdown it waits at most 2 seconds for those inserts. A missing table, a timeout, or any other write error logs `feed_episode_write_failed` and increments `feed_episode_write_failures`. Past 50 in flight the row is counted in `feed_episodes_dropped` and is not inserted. `feed_episodes_written`, `feed_episode_write_failures`, and `feed_episodes_dropped` are on the main `collector_status` log and the `collector:status` key, and on each shard's `trade_shard_status` log and `collector:trades:{index}:status` key. The pipeline snapshot does not define these counters. Extra keys on the status payload are ignored.

Episodes per day by process and label:

```sql
SELECT date_trunc('day', started_at) AS day,
       process, label, kind, count(*) AS episodes
FROM feed_episodes
WHERE started_at >= '2026-12-01 00:00:00+00'
  AND started_at <  '2026-12-04 00:00:00+00'
GROUP BY 1, 2, 3, 4
ORDER BY 1, 2, 3, 4;
```

The longest episodes in a window:

```sql
SELECT started_at, ended_at, process, label, kind,
       duration_seconds, max_lag_seconds, catchup_frames, reason
FROM feed_episodes
WHERE started_at >= '2026-12-03 00:00:00+00'
  AND started_at <  '2026-12-04 00:00:00+00'
ORDER BY duration_seconds DESC
LIMIT 20;
```

Deploy order: apply `scripts/migrate_feed_episodes.sql` first. Old code ignores the table. Then restart trades-0, trades-1, and the backend. Fresh databases already include the table in `scripts/init_db.sql`. Rollback: restore the old images, then run `scripts/rollback_feed_episodes.sql` if the table should go too. The rollback drops only `feed_episodes`.

Deploy order for mover events: apply `scripts/migrate_mover_events.sql` after `migrate_case_library.sql` (the foreign key needs `library_cases`). Deploy the backend next. While `processed_through` is NULL the live movers job waits and logs at most once an hour. Dry-run `scripts/backfill_mover_events.py`, then run it again with `--apply`. Apply holds the movers session lock for the replay and the write, so live ticks skip until it unlocks and then catch up. It sets the watermark when that value is empty or older, and refuses a re-run that would move it backward. The live tick then continues from that watermark. `--end` defaults to the latest settled minute plus one minute and cannot go past it.

## Quality cache

The collector and separate books process check for staleness on every
`QUALITY_CHECK_SECONDS` tick (default 5 seconds). Each process refreshes its
per-symbol counters at most once every `QUALITY_CACHE_SECONDS` (default 30
seconds) in a single non-transactional Redis pipeline. The JSON payloads and
`REDIS_QUALITY_TTL` (default 86400 seconds) stay the same for
`quality:{symbol}` and `quality:orderbook:{symbol}`. There are no in-repo
readers of either collector cache prefix. The API quality views use durable
`quality_logs` and their own `api:quality:*` cache keys.

The whole pipeline is bounded by `REDIS_PUBLISH_TIMEOUT_SECONDS` (default
2 seconds). A failed refresh logs a warning and the next attempt waits for
the normal cache interval. The CI benchmark counts round trips over a
simulated minute with 289 symbols. At default settings the old loop
made 3,468 per-key requests and the new loop is gated at two pipelines.

## Liquidations and funding

[OKX public liquidation channel documentation](https://www.okx.com/docs-v5/en/#public-data-websocket-liquidation-orders-channel) specifies `/ws/v5/public`, `channel=liquidation-orders`, `instType=SWAP`. `instFamily` is returned in data, not a documented subscription selector. One public connection subscribes across SWAP; the adapter filters exact instrument IDs against the discovery subscription (crypto category 1 only). Each `details` entry maps `side` to order side (`sell` closes longs), `sz` to contracts, `bkPx` to bankruptcy/system liquidation price, and `ts` to exchange milliseconds.

One REST owner fetches filled orders at startup and in periodic catch-up sweeps: 0.5s between instrument requests, then 300s after each sweep (about 445s plus HTTP time at 289 instruments). Unfilled liquidation orders are not executions. Each symbol keeps a REST-only timestamp high-water mark, plus identities at the boundary timestamp. A response is compared against its previous sweep boundary, so all rows/details in an initial newest-first response are consumed. Later sweeps skip older entries and already-emitted boundary entries; unseen boundary ties are retained. WS observations do not advance the REST watermark, so they cannot hide a disconnected interval. The mark resets on feed replacement/restart; primary keys safely reject repeated history. Replay skips arrival latency, staleness and ordering diagnostics. WS and REST normalize symbol, millisecond timestamp, side, decimal quantity and price into the same hash, excluding transport and status. The hash is used for both Redis dedup and the stored primary-key identity. Existing rows using the older status-based hash are not rewritten; historical overlap during deployment can require a separate audited cleanup.

OKX explicitly states that its public liquidation feed does **not** represent all liquidations. REST catch-up can only recover the history the exchange returns. Extended disconnects, exchange truncation and identical details with no exchange event ID cannot have a provable lossless recovery guarantee.

### OKX WebSocket liquidation replays

The `liquidation-orders` channel re-pushes executions long after they happen. Measured delays were about 1–26 hours. One WLFI liquidation stored by the REST sweep at 2026-11-28 04:44 was pushed on the socket again the next day. The primary key already drops the duplicate, but the late push was still run through `quality.check` and reported as latency, out-of-order, or staleness.

A WebSocket liquidation is a replay when its event time is strictly older than `receipt - liquidation_replay_seconds` (default 600 seconds), or when it is older than that symbol's socket high-water mark by more than `out_of_order_tolerance_ms` (default 2000 ms). `event_time == receipt - 600` is not an age replay, and a second liquidation with the same timestamp is not a high-water replay. Replays are stored on the same upsert path and skip `quality.check`. The feed object is left unchanged; REST backfill still skips through `raw["backfill"]`. Only a newer event time advances the high-water mark. The map lives on the collector process, keyed by native instrument id such as `BTC-USDT-SWAP`, and a symbol is removed when it leaves the subscription. A restart clears the map, so until new live events arrive only the age rule applies. Collector status field `liquidation_ws_replays` has `total` and `last_minute` (replay receipts inside the rolling 60 seconds). REST backfill does not use this rule and does not move the WebSocket high-water mark.

Funding uses raw `ts` (observation time), with settlement stored separately. Live samples showed initial subscription snapshots already about 36s old, followed by fresh updates arriving in about 0.1s. Quality checks formerly ran before dedup, so replayed snapshots could repeatedly report their age as transport latency even though the database retained only the first receipt. Subscription snapshots are now tagged per connection (reset on reconnect) and excluded from arrival-latency checks; incremental funding is checked after dedup. New delayed incremental observations still alert, including a 10s-delay regression test. [OKX funding documentation](https://www.okx.com/docs-v5/en/#public-data-websocket-funding-rate-channel) distinguishes observation `ts` from settlement. A stale initial snapshot cannot establish transport latency and is not used to claim a fresh observation; its original timestamp remains stored.

## Durable late-data invalidation

Apply `scripts/migrate_feature_invalidations.sql` before deploying either updated service. Fresh databases include it in `scripts/init_db.sql`. No migration has been applied to production. The additional ordinary table is necessary to retain recalculation work across process crashes: invalidation merges in the **same database transaction** as source rows. Batched source inserts use `ON CONFLICT DO NOTHING RETURNING time, symbol`: only actually inserted source rows may invalidate features. Redis marker expiry, restart and REST replay therefore cannot generate repair work for primary-key duplicates. Invalidation intersects dependency ranges with existing `market_features_1m` rows; no matching feature means no queue entry. The scheduler queries existing rows again inside each repair chunk and skips holes, rather than manufacturing historical feature rows before collection began. It contains one coalesced minute range per symbol and a generation counter. Concurrent arrivals change the generation, preventing the scheduler from acknowledging work based on an older snapshot. Failed calculations leave work pending.

The scheduler normally calculates the minute opened two minutes ago and finalizes existing provisional rows at least seven minutes old. Candle-backed hole recovery additionally revisits the last 60 minutes, plus a bounded 24-hour startup sweep, both restricted to each symbol's earliest stored feature row. Each tick has a total 1200-calculation cap and 45s budget with bounded prefix acknowledgement. The normal now-2 tick establishes new feature baselines only when a stored trade proves collection has begun. Historical candle backfill never establishes a trade or feature floor. A row becomes `is_final` six minutes after its close, exceeding the observed 286s liquidation P99 plus flush margin. Final means past this operational watermark, not immutable: later source data invalidates and revises it, and upserts increment `revision_count`.

Genuinely inserted sources arriving after the first calculation invalidate existing feature rows in their source minute and dependent minutes: trades through UTC midnight (CVD); candles through 59 more minutes (volatility); OI through five minutes; funding through nine hours; books through two minutes; liquidations in their source minute. Ranges stop at the last currently closed minute; future calculations naturally include the data. The scheduler drains up to a 60-minute range of existing feature rows per dirty symbol per tick, with existing feature concurrency limits. Overlapping ranges may recalculate unaffected minutes as a conservative completeness tradeoff. Repeated concurrent arrivals retry the range rather than clear newer work.

Affected fields include liquidation counts, long/short USD amounts, imbalance, intensity and ratio; trade count, buy/sell USD amounts, delta, volume, CVD and ratios; candle prices, volume and volatility; OI and funding values/trends; book depth, imbalance and spread; plus dependent coverage, source flags, freshness and quality. Each recalculation rebuilds the full row.

At steady state with 289 symbols, ordinary work is about 289 initial calculations plus 289 finalizations. Recent holes are selected oldest first; startup history and dirty existing-row repair use the remaining per-tick capacity. The shared default cap is 1200 calculations, not an unbounded expansion of 60 rows for every dirty symbol. Successful prefixes acknowledge only unchanged generations, including after a deadline. Duplicate REST replay adds no source invalidation; pre-collection history only invalidates already existing features. The separate bounded hole scanner can deliberately create candle-backed features inside its approved lookback. Source writes still add at most one conditional invalidation upsert per symbol per database batch. Query/lag results from isolated tests do not establish a production 75-minute SLO.

## Changed files

- `backend/collector/cryptofeed_wrapper.py`, `backend/collector/deduplication.py`
- `backend/storage/redis_client.py`, `backend/storage/timescale_client.py`
- `backend/features/calculator.py`, `backend/features/runtime.py`, `backend/features/invalidation.py`
- `scripts/init_db.sql`, `scripts/migrate_feature_invalidations.sql`
- `tests/test_collector.py`, `tests/test_integration.py`, `tests/test_m2_integration.py`, `tests/test_latency_liquidation.py`, `tests/test_api_integration.py` (release the integration app's process-global metrics gauge in teardown)
- `README.md`, `docs/DATA_ARCHITECTURE.md`, `docs/DEVELOPMENT.md`, `docs/COLLECTOR_LATENCY.md`
- `pyproject.toml` (exclude illustrative Markdown fragments from Python formatting)

The review rechecked Ruff without the format exclusion using `ruff format --check --config 'format.exclude=[]'`. It fails on four pre-existing Markdown documents: `DATA_ARCHITECTURE.md`, `DEVELOPMENT.md`, `FEATURE_RECOGNITION.md`, and `MARKET_FEATURES.md`. The exclusion is retained to avoid unrelated formatting changes to illustrative snippets, including embedded SQL.

Review regression checks also run against disposable TimescaleDB/Redis services: startup history without features creates no invalidation, new late liquidation data repairs its existing feature count, primary-key replay after actual Redis marker expiry creates no work, and 20 trades produce 20 ordered Redis publications without an extra cache publication. These checks do not measure the production 289-contract latency SLO.

## Collection completeness (2026-11-05)

Apply `scripts/migrate_mark_index_prices.sql`, `scripts/migrate_trade_repair.sql` and `scripts/migrate_invalidation_pending_since.sql` in addition to the existing feature invalidation migration before deploying. They are idempotent and included in fresh initialization. No production migrations have been run.

`mark_index_prices` is the eighth raw market/quality table: one UTC-minute sample, native mark/index observation timestamps, nullable index and receipt time, daily chunks and seven-day retention. Two bulk calls per minute use `/api/v5/public/mark-price?instType=SWAP` and `/api/v5/market/index-tickers?quoteCcy=USDT`; exact current crypto subscriptions filter the results. Read it through authenticated `/api/v1/mark-index/{symbol}`. Missing index and basis above 1% are rate-limited quality issues. Features are unchanged.

All collector REST work, including discovery, feed symbol metadata and liquidation catch-up, shares one non-bursting priority pacer (205ms between grants, at most five starts in any second). Priorities are prices, liquidations/catalog, recent candle/trade repair, historical candles. HTTP 429 and OKX 50011 set a shared cooldown; individual poll failures do not stop other tasks. Initial snapshot metadata is fetched asynchronously through this budget, rather than through an unpaced synchronous symbol refresh.

One candle repair loop scans the latest two hours with one all-symbol query every five minutes. A seven-day scan runs once to completion, then hourly, using bounded all-symbol 100-minute slices. It queries stored identities before fetching contiguous missing runs of at most 100 confirmed candles and uses field 5 (`vol`, contracts), matching live WS units. Historical and recent scans share the same worker, so they cannot fetch the same pending page concurrently. Missing/omitted/unconfirmed minutes receive at most three attempts inside the seven-day window; one byte per symbol/minute bounds retry memory to about 2.9MB for 289 symbols. Real `listTime` wins over inferred history; empty-page inference expires after one hour and never permanently hides older gaps. History writes bypass Redis/publishing/quality and invalidate only existing related feature rows.

We deliberately retain the six-day continuous aggregate refresh window. The oldest backfill day remains available through raw 1m candles but is not automatically materialized into 5m/1h/1d views. This avoids an expensive global refresh on the production host and preserves the safety boundary inside raw retention. The dedicated integration test inserts a 6.5-day-old candle, refreshes the six-day range and proves all three aggregate views omit it.

Trade sweeps query exactly the recent two hours (clamped to lookback), newest
first. `undrained_since`, initially None, records the earliest recent-window
start that left pending work or used the whole sweep budget. Once recent drains,
if its start has passed that marker, only `[undrained_since, recent_start)` is
queued for re-checking. `escaped_cursor` starts at recent_start; `escaped_floor`
keeps the minimum of the old floor and undrained_since. Both start as None and
clear after the range is scanned. The marker clears in either drained case.
A new escape can move escaped_cursor up and retain the older floor; it may repeat
some clean slices but skips none. `startup_cursor` only moves backwards again.
Each sweep processes recent, then escaped, then startup, using one shared budget.
Both range walks use at most one-hour slices, the existing scan pauses and
lower_bound. The startup walk still scans the configured lookback in
hour slices through `TRADE_REPAIR_LOOKBACK_HOURS` (default 72, strictly between 0
and 168 hours). Attempts are pruned at the same moving boundary. Each symbol is
bounded by its cached earliest stored trade (exact timestamp, excluding a partially
collected first minute); without trades it is never repaired. Each sweep attempts
at most `TRADE_REPAIR_MINUTES_PER_SWEEP` (default 200), newest first, once per
minute. Budget exhaustion or retryable remaining work schedules another sweep
in `TRADE_REPAIR_CONTINUE_INTERVAL_SECONDS` (default 10s). Empty/excluded-only
sweeps and sweep errors wait `REPAIR_RECENT_INTERVAL_SECONDS` (default 300s).
Candle scheduling is unchanged. Startup hour queries yield for at least their
own query duration and `TRADE_REPAIR_SCAN_PAUSE_SECONDS` (default 1s), outside
the transaction. Back-pressure gates remain before queries, every REST page and
writes. Three ordinary failures exclude a minute; a deterministic 1000-page cap
excludes it immediately, logs symbol/minute/pages and increments
`trade_repair_page_limit_excluded`. Exclusions last for the owner lifetime or
until pruned, and are reset on restart. No pre-collection trade backfill occurs.
Excluded minutes cannot keep marking recent as undrained: the attempts dictionary
and existing SQL exclude them. A failed recent query leaves an existing marker
intact; retryable escaped work keeps its range for the next sweep. Third failures
are excluded and permit progress. A range already older than lower_bound clears
without issuing a zero-width query. Empty range re-checks do not themselves
request the 10s continue path; existing full-budget/retryable-work logic remains.
A restart safely loses these states because its startup scan covers the same
minutes inside lookback.

Re-check cost is proportional to the escaped interval: about one query per
escaped hour, or one extra 10-minute query after a 10-minute overflow. At the
measured 5–20s/query scale this is about `ceil(escaped_hours) * 5–20s` query work,
plus existing pauses, REST and back-pressure; partial slices can be cheaper.
An exactly full successful sweep may conservatively mark recent as undrained,
but the next drained sweep checks only the small interval that has since aged
out, rather than restarting the history walk. No new pacing or settings.


At the observed 200 minutes / five active minutes, dropping the post-sweep pause
from 300s to 10s projects roughly **2320 symbol-minutes/hour**, versus 1200 before.
This is a planning estimate; busy BTC/ETH minutes can need hundreds of paced REST
requests each. The shared five-starts/s pacer, other REST owners, DB scan cost and
live back-pressure still bound actual progress. Increase
`TRADE_REPAIR_CONTINUE_INTERVAL_SECONDS` (e.g. 300) to restore the old duty cycle;
reduce the sweep budget to yield more frequently, increase the scan pause to slow
startup discovery, or set `TRADE_REPAIR_ENABLED=false` to stop automatic repair.
Changing `REPAIR_RECENT_INTERVAL_SECONDS` also affects candle repair; prefer the
trade-specific knobs. Measured lock, memory and startup costs are in
[TRADE_REPAIR_REACH.md](TRADE_REPAIR_REACH.md).

Real samples show shared trade IDs can have different quantities (WS aggregates versus REST split executions). Therefore a repair validates exact Decimal total equality with its candle, rechecks under a transaction and replaces the whole minute. Writer and repair take a shared per-symbol advisory lock (exclusive for CVD
backfill), then an exclusive `(symbol hash, UTC epoch minute)` lock; `trade_repaired_minutes` (seven-day operational metadata, not a ninth raw market source) prevents a delayed WS batch from appending aggregate rows after replacement. Feature invalidation is in the same transaction. Mismatched REST totals leave original rows intact. Repeating a repair does not rewrite a complete minute.

`collector_status` exposes discovered outstanding candle/trade minutes, scan symbols, rows/minutes repaired, request/failure/rate-limit counters. Gap counts are scan progress, not a synchronous full-universe census. Pool, command, cancellation and heartbeat measurements were obtained with an external validation harness; the temporary backend instrumentation has been removed. Socket frames yield cooperatively every 5ms of CPU processing so buffered book messages cannot monopolize the event loop. Queues and timing samples remain bounded. The external validation harness measures live receipt/durability lag separately from repaired history: historical `receipt_timestamp - time` is intentionally large and must not be used as a live SLO.

The isolated host measurements and report are kept outside the worktree, rather than shipping validation artifacts. The captured three-symbol volume/ID comparison used by regression tests is in `tests/fixtures/okx_trade_comparison.json`. These are short runs, not a replacement for a 75-minute production soak or a full 2.9-million-row memory acceptance run.

## Integrity, feature holes and API recreation (addendum)

Apply `migrate_liquidations_unique.sql` and `migrate_invalidation_pending_since.sql` as well as `migrate_feature_invalidations.sql`, `migrate_mark_index_prices.sql` and `migrate_trade_repair.sql` before deploying code, with old collector/API still running. The liquidation migration locks writes, fails with an explicit error if exact natural-key duplicates exist, and deletes nothing. Its additive unique index is `(time,exchange,symbol,side,quantity,price)`. Existing IDs and primary keys are not rewritten. The existing untargeted `ON CONFLICT DO NOTHING RETURNING` path rejects alternate-ID duplicates without invalidation; committed insert/duplicate counters expose the result.

The API's existing scheduler runs eight independent integrity checks every 15 minutes (`max_instances=1`), never in the collector loop. Checks cover liquidation duplicates, missing candles, bad OHLC, trades over candle volume, unrepaired aged trade shortages, candle-backed feature holes, oldest stale invalidation and observations outside the crypto catalog. Each has an independent timeout (20s by default, configurable through `INTEGRITY_CHECK_TIMEOUT_SECONDS`) and logs one bounded system incident on failure, none on success. Normal scans cover two recent hours with a two-minute processing grace; aged trade shortages use a separate 30-minute band immediately preceding `now_minute - 2h02m` (configurable through `INTEGRITY_TRADE_GAP_BAND_MINUTES`, 15–240 minutes). At the 15-minute job cadence the default band checks each minute twice, tolerating one skipped or failed run. New-listing candle expectations start at the exchange listing minute rounded up. Invalidation age defaults to 15 minutes and uses `pending_since`, not source-minute age. The additive PostgreSQL 15 fast-default migration does not rewrite the table; old inserts omit the column safely. Existing queued rows receive migration time because their original insertion time was not recorded. Trade-shortage and feature-hole checks share the same cached collection floors as repair; backfilled pre-collection candles cannot produce false failures. `data_type=integrity,symbol=__system__` incidents appear under a separate `integrity` map in `/api/v1/quality/summary`, not in per-symbol or normal issue totals.

A restart-like 289-symbol invalidation backlog completed only 2546 calculations in a 35s baseline cutoff and was still running. Each calculation repeats the day-to-minute CVD scan; expanding all dirty/provisional work into one gather could schedule roughly 17000 calculations. The tick now selects at most 1200 rows, uses only the configured number of worker tasks, has a 45s overall budget plus at most 3s to acknowledge completed prefixes, and retains generation protection. Each tick discovers missing candle-backed feature minutes from the last 60 minutes oldest first; a bounded startup sweep covers the last 24 hours in ten-minute slices, strictly at or after the symbol's cached earliest feature row. Symbols without features get only a normal now-2 baseline, and only after a first stored trade. Durable hole discovery makes skipped/deadline-limited calls retry on later ticks. Ordinary finalization and dirty-prefix recovery continue within the same cap. No source formulas or `market_features_1m` schema changed. A 1200-row backlog tick measured 18.8s on the isolated limited-resource database; representative steady-load timings and query costs are in the external report.

The frontend Nginx template resolves the variable API upstream via Docker DNS (`127.0.0.11 valid=5s ipv6=off`). API, root auth/profile and WebSocket routes use the same variable without a URI suffix, preserving the original path/query. Nginx can start without an API DNS entry. A real isolated test changed the API IP and logged in again without reload; URI probes included percent-encoded and repeated query parameters, and a real authenticated trade WebSocket. DNS cache and API startup still impose a brief restart recovery period; this change does not promise zero downtime during API replacement.

## Online deployment and reviewed idle cost

Migrate first while old code keeps running, then recreate collector, API and frontend. Order: `migrate_m2.sql` (existing dependency), `migrate_feature_invalidations.sql`, `migrate_invalidation_pending_since.sql`, `migrate_mark_index_prices.sql`, `migrate_trade_repair.sql`, `migrate_liquidations_unique.sql`. Use fresh `init_db.sql` only for fresh databases. New tables are unused by old services; omitted-column defaults and untargeted conflict handling are backward compatible. The unique migration briefly blocks writes for validation/index creation, rather than stopping the collector or its sockets. A real old-style writer test kept 200 rows, had no write errors, observed the migration's lock wait, and rejected an alternate ID afterwards; measured migration 174ms and maximum insert wait 171ms on the isolated host. Production lock duration is unverified. Deploy the new frontend template once; subsequent API-only recreation needs no Nginx reload.

With 289 symbols, 2,913,120 complete candles and 416,160 trades, idle recent candle scans measured 46–105ms and trade scans 425–763ms. The pre-Review-2 hourly seven-day benchmark used 166 all-symbol hour queries (recent two hours already covered), 12.8s wall / 4.97 CPU seconds. Floor loading plus the one-time trade startup sweep used 8.1s wall. All produced zero REST requests. Measured CPU seconds amortized over 300s/3600s intervals imply about 0.24% of one core for repair scans; a separate 15s no-query sample observed 3.39% of one core including database maintenance. These are synthetic, short isolated measurements with a 0.5-core/384MiB database and CAGG jobs paused in that test database, not production or a long-run CPU guarantee. Evidence and the full report remain outside the worktree.

## Review 2 controls and minute scheduling

`CANDLE_BACKFILL_ENABLED` defaults to `true`. Set it to `false` in the collector environment and recreate the collector to disable only the seven-day priority-3 scan. The recent two-hour candle scan, trade repair, mark/index polls and live feeds continue; this is not a global repair or collector switch. Disabled history does not leave an overdue timer spinning. No schema migration is needed for this setting.

Historical candle scans now use 100-minute slices, allowing a contiguous gap to fill the OKX maximum of 100 candles per request (the last slice may be shorter). The prior 166-query measurement above describes the old 60-minute slicing, not the new configuration. Integrity query SQL is unchanged; the default per-check timeout increases from 5s to 20s for contention during real-data scans.

Mark/index scheduling uses the sampled minute plus one minute as its next deadline. If a poll crosses that boundary, the next poll runs immediately instead of sleeping past the new minute. `receipt_timestamp - time` includes rounding the sample label down to the UTC minute; it is not the actual HTTP/poll duration. An external priority-zero cold probe measured about 0.39s despite a 51.55s receipt-minus-minute value. The boundary regression reproduces 60.2s of label age with only 0.4s elapsed and verifies consecutive minute rows. No request-start trace was provided for the original copied-data run, so its exact breakdown cannot be reconstructed from the stored minute label alone.

## Writer review: independent completeness rollout

`TRADE_REPAIR_ENABLED`, `CANDLE_REPAIR_ENABLED`, and `MARK_INDEX_ENABLED` all default
to `true`. They independently control the trade repair owner, recent two-hour
candle repair, and mark/index polling. `CANDLE_BACKFILL_ENABLED` independently
controls the older seven-day priority-3 candle scan. Disabling recent candle
repair does not disable history or extend history into the recent two-hour window.
Disabled owners are not scheduled; their return cannot shut down the live feed.
With all four flags false there are no completeness REST calls, scans, or repair
locks. Live WebSocket collection, liquidation polling, instrument discovery and
quality monitoring continue. Direct helper methods remain callable for explicit
maintenance; these flags control the automatic owners. Recreate the collector to
apply environment changes.

`collector_status.completeness_enabled` reports `trade_repair`, `candle_repair`,
`candle_backfill`, and `mark_index`, including when all are false.
`write_backpressure` reports `queue_size`, `pending_writes`, `pressure`, `paused`,
`pause_count` and `queue_capacity`. Pressure is the **maximum** of queue depth and
pending persistence work. In legacy mode this counts persistence tasks,
including time spent in dedup admission and after commit. Batch mode also
counts trade rows awaiting writer commit or post-commit processing.
Pause at 50% of capacity, resume at 20%; both values must fall to the low water
mark. Mark/index never waits on the historical-work gate.

For staged production releases, start the new code with all four flags explicitly
`false`. Keep the intended baseline batch size explicit: `BATCH_SIZE` in the real
`.env` overrides the new code default of 1000. An existing `BATCH_SIZE=100` stays
100; changing it to 1000 should be a separate measured release if that comparison
has not yet been made. Do not assume replacing the image changes an existing env
value. No new schema migration is required for these controls.

Then enable only one flag per release: mark/index first, recent candle repair,
trade repair, and seven-day backfill last. Observe each relevant scheduling cycle
and compare queue/pending pressure, receipt-to-commit latency, RSS, repair counts,
invalidations and final feature/base trade counts before proceeding. Keep the
other flags at their previously measured values. Disable just the last flag to
roll back that owner. This is a rollout plan, not a deployment performed by the
coding task.

With `max_queue=4`, pausing reads also delays WebSocket control frames. A local
40-second stall with the actual endpoint's `ping_timeout=None` kept the connection
alive and delayed a pong by about 39 seconds. A control with a local 20-second
ping timeout closed at about 31 seconds (10-second ping interval plus timeout and
1-second close grace). A peer enforcing the same deadline can also disconnect;
the paused client may discover that only after reads resume. Our local
`ping_timeout=None` does not control the exchange's deadline or resource policy.
No overloaded live OKX connection was tested, and its sustained TCP-backpressure
policy is unverified; there is no evidence here guaranteeing that OKX will retain
such a connection or that no reconnect/gap will occur.
