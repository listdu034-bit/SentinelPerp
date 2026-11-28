# Batch trade ingestion

`TRADE_INGEST_MODE=legacy` is the default. The collector uses the existing
per-event admission tasks, memory and Redis dedup, and durability futures.
`TRADE_INGEST_MODE=batch` uses an in-memory recent-ID cache for live trades.
Funding, open interest, liquidations, candles and books keep their existing
paths. Both modes use the same database flush limits and per-symbol index for
collection-mode checks.

| Setting | Default | Purpose |
| --- | --- | --- |
| `TRADE_INGEST_MODE` | `legacy` | Live trade ingest path |
| `TRADE_RECENT_IDS_PER_SYMBOL` | 1000 | Recent admitted IDs held per symbol |
| `TRADE_DEDUP_SEED_MINUTES` | 15 | Startup lookback |
| `TRADE_DEDUP_SEED_TIMEOUT_SECONDS` | 5 | Startup seed budget in seconds |

## Admission and seed

The callback builds and checks the same trade model before dedup. OKX sends one
trade per WebSocket message, so the writer batches across messages. It drains
available work, then waits for additional rows until `BATCH_SIZE` or the
`BATCH_FLUSH_SECONDS` deadline is reached. A full live queue blocks the
callback and applies TCP backpressure.

| Trade ID | Admission | Counter |
| --- | --- | --- |
| Seen in the recent window or still in flight | Drop | `recent_hits` |
| New numeric ID above the admitted maximum, or the first numeric ID | Admit | |
| Numeric ID at or below the admitted maximum and absent from the cache | Admit and leave the decision to PostgreSQL | `below_max_to_pk` |
| New non-numeric ID | Admit and leave the decision to PostgreSQL | `non_numeric` |

The bounded window records IDs at admission. PostgreSQL deduplicates by
`(time, exchange, symbol, trade_id)`, and receipt time does not change that
key. The committed maximum is diagnostic. Discovery and collection-mode
changes clear trade state for dropped symbols.

Before the first WebSocket feed starts, the collector selects up to the
configured number of recent trade IDs per subscribed trade symbol using
`idx_trades_symbol_time`. It loads those IDs oldest first. The database query
has a transaction-local statement timeout, and the overall startup budget
also covers pool acquisition. A failed or timed-out seed logs a warning and
starts with an empty cache. PostgreSQL continues to guard replays.

## Commit, publication and shutdown

One writer hands successfully committed batches to one consumer in queue
order. The consumer calls completeness, invokes the existing Redis latest and
ordered trade-stream path, then updates dedup outcomes. Repaired minutes stay
filtered from the raw trade insert, and the minute notional rollup only sees
rows PostgreSQL inserts. Completeness and publication follow the successful
writer batch, including rows PostgreSQL filters or rejects as duplicates, as
in legacy mode.

A writer error fails the collector, wakes callbacks blocked on a full queue,
and prevents publication from the failed batch or queued writes. A consumer
error also fails the collector. On clean shutdown the collector stops the
feeds, drains the writer and consumer, and then closes Redis. A callback
cancelled while blocked on a full queue waits for space and enqueues its trade
before cancellation propagates because the ID is already in the recent window,
so shutdown drains admitted rows just as legacy does with `gather(self.writes)`.
Compose allows 60 seconds for shutdown.

## Status and CI

| Field | Meaning |
| --- | --- |
| `pending_writes` | Legacy persistence tasks plus batch trade rows waiting for commit or post-commit processing. Historical work still pauses at 50% and resumes at 20% using the larger of pending writes and live queue depth. |
| `dedup` | Batch trades contribute to received, memory hits, duplicates and accepted totals. Trade accepted counts successfully processed committed rows, and batch trades make no Redis dedup calls. |
| `trade_dedup.mode` | `batch` when the batch status object is present |
| `recent_hits`, `below_max_to_pk`, `non_numeric` | Admission outcomes described above |
| `below_max_inserted`, `below_max_conflict` | Below-maximum admissions split by whether the row was inserted. Filtered repaired minutes contribute to the latter. |
| `symbols`, `ids_held` | Symbols with recent state and total IDs held in their recent windows |
| `seed_rows`, `seed_seconds`, `seed_failed` | Startup query row count, elapsed time and failure flag |
| `post_commit_queue_rows` | Rows handed off by the writer that the consumer has yet to finish |

Heavy CI records CPU-seconds per 1,000 trades for each mode in
`trade-ingest-benchmark.json`. It sends 50,000 synthetic callbacks per mode
through normalization, quality checks, admission, writer scheduling and
post-commit handoff using in-process fakes. Fake Redis calls return immediately
and exclude its batching futures and pipeline. The fake database excludes SQL.
The benchmark also excludes WebSocket, TLS and cryptofeed parsing. The 15%
savings gate compares legacy and batch on asyncio. The report also includes
`batch_uvloop_ms_per_trade`, the batch CPU cost on uvloop, without a gate. Measure
collector-wide CPU savings in production with `py-spy`.

## Roll out and roll back

1. Deploy the image with `TRADE_INGEST_MODE` unset to use legacy admission.
2. Outside US market hours, set `TRADE_INGEST_MODE=batch` in the deployment
   environment and recreate `backend`.
3. To roll back, set `TRADE_INGEST_MODE=legacy` or unset it, then recreate
   `backend`. Legacy Redis dedup keys last at most one hour. PostgreSQL absorbs
   replays after a mode switch.

## Collector event loop

`COLLECTOR_EVENT_LOOP` defaults to `asyncio`. To opt in, set
`COLLECTOR_EVENT_LOOP=uvloop` in `.env` and recreate only `backend`. Check the
collector status page or the `collector_status` log for the active loop.
To roll back, unset the variable and recreate only `backend`. The separate
books process continues to use asyncio.

## OKX trade fast path

`TRADE_FAST_PATH` defaults to `false` and requires `TRADE_INGEST_MODE=batch`.
The fast path recognizes compact OKX `trades` data frames and parses them
with orjson. It skips Cryptofeed's JSON parser, Trade object and callback
chain, and constructs the storage Trade after explicit field validation.
Control messages, other channels and malformed envelopes still go through
Cryptofeed. Both trade paths use the same quality checks (including reference
intervals), dedup and batch admission. The writer passes trade attributes
directly to PostgreSQL in model column order in both ingest modes.

For valid OKX rows, the instrument mapping, decimal values and UTC timestamps
match the callback path. Both paths report wrapper validation failures with
the `trade` / `validation` issue, though error text can differ. The fast path
rejects unknown sides, which Cryptofeed otherwise coerces to sell. Missing
required fields such as `tradeId` or `ts`, unknown instruments, and conversion
errors that would escape before the legacy wrapper callback can produce a
validation issue in the fast path. Its trade receipt heartbeat advances for
these rejected rows. Invalid symbols use the wire instrument ID in the issue
when available. The fast path also rejects mappings that fail to round-trip
and floating-point JSON tokens for price, size, count or timestamp to avoid
using rounded numbers. OKX supplies those values as strings or exact integers.

Heavy CI also reports CPU milliseconds per trade from raw OKX frames for
batch mode with the flag off and on. This measures JSON parsing, feed and
wrapper normalization, and batch dedup with quality and enqueue stubs. It
includes Cryptofeed Trade creation with the flag off and excludes WebSocket,
TLS, SQL and Redis. The raw-frame comparison requires at least 20% savings.
The separate legacy/batch callback benchmark retains its 15% gate.

To roll out, keep `TRADE_INGEST_MODE=batch`, set `TRADE_FAST_PATH=true` in
`.env`, and recreate only `backend`. To roll back the fast path, unset
`TRADE_FAST_PATH` and recreate only `backend`. The status page shows the
ingest mode and whether the fast path is enabled.
