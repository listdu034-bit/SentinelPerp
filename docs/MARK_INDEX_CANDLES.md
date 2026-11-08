# Confirmed mark/index candles

`MARK_INDEX_CANDLES_ENABLED=true` adds collection and storage only. It does not
change `mark_index_prices`, its minute bulk sampler, `/mark-index`, feature columns,
or the calculator. A closed bucket `[M,M+1m)` is stored as `time=M`. The product's
look-ahead rule is event time: fetching a confirmed bucket after its close adds
latency, not information from a later minute. `receipt_timestamp` records that
latency and is not a filter for this source's event-time eligibility.

## Storage and revisions

`mark_index_candles` has `(time,symbol,source)` identity, Decimal/NUMERIC OHLC,
minute alignment, positive finite prices and consistent OHLC checks. `source` is
`mark` or `index`. Only six-field rows with `confirm=1` whose bucket has closed are
accepted. A one-day Timescale chunk interval and seven-day retention match candles.
The `(symbol,source,time DESC)` index supports latest-row reads.

An equal re-fetch is a no-op. A different confirmed OHLC never replaces the first
stored row. `revisions` counts conflicting observations, while the retained
`mark_index_candle_revisions` claim emits one `confirmed_revision` quality log per
key, including after collector restarts. Source insertion and revision claims/logs
share a transaction with the basis feature's bounded late-arrival queue. Accepted
inserts later than C+5 minutes queue exactly M only for an existing feature whose
basis_status is MISSING. Normal live arrivals, pre-step NULL statuses, VALID or
INVALID statuses, and absent feature rows do not queue. The separate per-minute
queue prevents cold backfill from merging NULL historical feature rows into a
recompute range. See BASIS_FEATURE.md for generation acknowledgement, the
repeatable-read race test and deployment/rollback order.

## Scheduling and repair

Live passes start at C+5 seconds and request `bar=1m&limit=3`, including the last
two closed buckets and the current unconfirmed bucket. An unconfirmed bucket is
picked up next pass. Mark and index use independent caller-anchored pacers at
6 requests/s. There is no catch-up burst. At 289 symbols each endpoint needs about
48.2 seconds per pass; database pressure can extend or pause the pass.

Repair scans database holes in 100-minute windows, with the recent window first
and a rotating cursor through the remaining seven days. Recent scans remain on
the 30-second repair loop, subject to live priority/back-pressure and outstanding
repair work. On restart the historical cursor runs at the same fast cadence.
After a full pass finds no database gap, historical scans slow to one 100-minute
window per five minutes; recent scans continue. Any recent gap immediately clears
the historical delay and resumes full speed. A pass that found gaps, even if
repaired, must be followed by a clean full pass before slowing. Each symbol/source
page
uses `after` and `limit=100`. Recent data uses the live endpoints; a page crossing
the conservative 23-hour cutoff uses the history endpoint. Both history endpoints
use 2 requests/s: 20% of mark history's 20/2s limit and
40% of index history's 10/2s limit. Both recent endpoints remain at 6/s
(below 20/2s). Recent repair and live share the same endpoint pacer, not additive
budgets. Only recent-endpoint repair pauses while a live pass is active. History requests
and inserts continue during live passes, with their own 2/s budgets. Both remain
subject to the database writer's back-pressure gate. Recent and historical cursor
loops run independently, so a recent loop waiting for live cannot block an old
history window. A shared per-endpoint semaphore bounds repair HTTP work to three
calls across the two loops; this does not consume live request slots.

Listing timestamps round up to the first complete minute. Missing slots in
successful empty/omitting responses stop being requested after three attempts in
the process, using bounded seven-day byte counters; HTTP failures do not consume
these attempts. A restart can retry excluded slots, as with the existing candle
repair. Cold seven-day backfill can take many passes under live priority.

`collector_status.mark_index_candles` reports request counts, inserted rows by
source, failures by reason, rate-limit count, conflicting observations, last live
pass duration, and actionable gaps remaining in the last scanned repair window
(`gaps_pending`, the sum of both loops' latest windows, not a seven-day aggregate). Status also exposes the
historical cursor, fixed pass floor, pass state, gaps-seen flag, completed pass
count, slow-walk flag and seconds until the next historical scan. Empty/unconfirmed
latest payloads
are not proof of complete coverage; use database gap scans.

## Count-first scans and measured cost

Gap scans first aggregate stored row counts by `(symbol,source)` for the window.
Expected slots are bounded by the first complete listing minute and attempts <3.
Partial listing floors also restrict counted rows, so old pre-listing rows cannot
hide later gaps. Exhausted slots are excluded from both expected and available
counts, including slots another writer has subsequently filled. Only short pairs
are expanded with generate_series; a complete window uses one index-only
aggregate, with no minute enumeration or disk sort. Raw gap visibility remains
local to each scan so the two repair loops cannot overwrite one another's state.

Review 2 compared old/new SQL on the same 832,320-row synthetic day, using a
0.25-CPU/512MiB disposable DB and production-sized work_mem=6400kB. A complete
57,800-slot window fell from 1182.802ms to 112.265ms (one query); a window with
six gaps in three pairs fell from 960.526ms to 110.066+191.418=301.484ms. The
new enumerator generates only 300 candidate minutes in that case. Both forms had
zero shared reads and zero temp reads/writes in these warm-cache measurements;
we do not apply Review 1's 4MiB-work_mem spill estimate to production's 6400kB.
Full plans are in `data/mark-index-candles-review2/measurement.json`.

A static seven-day universe still has 5,826,240 rows: about 3,757 recent and
25,432 history requests per endpoint (29,189 each / 58,378 combined), excluding
retries and repeated recent holes. The history phase now has no live-pass duty
penalty: two 2/s endpoints support up to 400 inserted rows/s even during live
passes, subject to write back-pressure. Recent repair keeps its shared 6/s budget
and live-pass pause. During idle time recent backfill can additionally burst up
to 1,200 rows/s; those peak budgets are not measured production throughput.

With the accepted live-pass median 49.145s, a static budget model is now about
5.33 hours: history 3.53h, recent about 0.96h after its live duty penalty, plus
about 0.83h of cursor sleeps. The previous all-repair-pauses model was about
21.32h. Actual HTTP/SQL latency, parallel work, back-pressure, retries, listing
bounds and rolling retention change this estimate; it is not a completion SLA.

Review 1's same-schema size measurement was 251.177 bytes/row: about 1.363GiB
for seven days. One extra daily chunk gives about 1.558GiB, not a retention-size
cap; policy scheduling delays may retain more. These sizes exclude WAL, quality
logs and maintenance space. Review reports retain the measurement assumptions.

## Deploy and rollback

1. Run `scripts/migrate_mark_index_candles.sql` against the intended database before
   deploying the collector. It is additive and idempotent, with a 2s lock timeout;
   retry a timed-out migration after inspecting contention. Do not stop existing
   ingestion to apply it. Fresh databases include it in `init_db.sql`.
2. Deploy the collector with the flag enabled. Observe rows by source, event close
   to receipt delay, pass time, revisions, unavailable gaps and rate limits. Keep
   the legacy sampler enabled according to its existing setting.
3. To roll back, set `MARK_INDEX_CANDLES_ENABLED=false` and restart only the intended
   collector, or deploy the prior code. Keep the additive tables and their data;
   no destructive rollback or feature-schema rollback is required.

Initial live measurements and the isolated test configuration are recorded in
`data/mark-index-candles/REPORT.md`; review changes, filled-table query measurements
and the initial cold-start estimate are in
`data/mark-index-candles-review1/REPORT.md`. Review 2's query comparisons and revised
cold-start estimate are in `data/mark-index-candles-review2/REPORT.md`. A live test must run only this owner:
disable
ORDERBOOK_REST, LONG_SHORT, TRADE_REPAIR, CANDLE_REPAIR, CANDLE_BACKFILL and MARK_INDEX,
and do not start WS feeds. No production project or production database is used.

For basis features, a first revision claim also queues an existing VALID minute
in the source transaction, without a late guard; repeat claims queue nothing.

## Live writer and timing status

`run()` starts one long-lived live writer across both sources and all passes.
Live HTTP workers enqueue per-response deduplicated events; a pass returns when
its fetching/handoff finishes, without joining the writer or waiting for commits.
The recent-repair idle gate opens when fetching ends. The writer's one-second
monotonic flush schedule handles the tail and continues through the next pass.
It flushes at capacity and drains queued backlog before an overdue flush. Commits
longer than the interval necessarily delay its next flush, without adding another
one-second sleep. Endpoints, pacing, LIVE_OFFSET/LIVE_LIMIT and repair logic stay
unchanged; repair still performs request then persist in order.

The queue holds at most **256 events**, plus at most 256 in the writer batch.
Six workers may each hold one parsed response while waiting for queue space
(normal live response has two confirmed candles, parser hard limit 100 rows).
At 24 confirmed events/second, queue capacity is about 10.7 seconds of headroom;
backpressure remains possible during sustained storage stalls. There is no
window-sized or unbounded event buffer.

Repeated keys across responses/passes force sequential batch boundaries, keeping
first values and revision claims in order. Per-response malformed duplicates
retain the existing last-value policy. `_persist` SQL and post-INSERT wall-clock
basis invalidation checks are unchanged; only one live transaction is in flight.

A recoverable storage flush failure is logged and counted in writer_flush_failures
by reason: timeout, transport, connection, transaction_rollback, resources,
operator_intervention or postgres_io. The **same batch** is tried at most three
times, with 1s and 2s waits before attempts two and three. It remains in the bounded
inflight buffer during retry; producers still obey queue backpressure. Exhaustion
drops it from memory, increments writer_dropped_rows, acknowledges queue work and
continues with the next batch. Confirmed missing keys can be fetched by recent
repair. Drop counts mean unacknowledged rows abandoned from memory; an ambiguous
commit acknowledgement may mean some already exist in the database.

Retries use unchanged _persist transactions: ON CONFLICT keeps existing keys,
revision claims/logs stay once per key, and basis invalidation sees only actual
inserts/first claims. Both rollback-before-commit and lost-ack-after-commit cases
are tested. Dropped batches do not contribute successful commit-lag samples.

Unexpected bugs use collector-local writer restart (option a), with writer_failures
and writer_restarts counters and a live_writer failure reason. Restart backoff
starts at 1s and doubles up to 30s. Accepted batch data and any dequeued event
waiting on a duplicate-key boundary survive re-entry. run() also watches the
supervisor task itself and replaces an unexpectedly terminated task; queue
admission checks wake/recover rather than hang on a dead task. main.py is unchanged:
one candle writer bug must not finish run() and cancel unrelated collectors.
A persistent code bug still needs a code fix; repeated restarts remain visible
and bounded buffers continue to apply pressure.

Shutdown first stops fetch/repair producers and finishes parsed handoffs, then
shields queued work through the same finite retry/drop policy, including repeated
cancellation. Successful batches commit before exit; exhausted storage failures
are counted rather than falsely reported as committed. The writer is stopped only
at shutdown, not at pass end. A bug during shutdown re-enters with pending data
and the stop request retained.

Status timings_seconds keeps live/recent_repair/history_repair lane windows of
300 samples per metric: count/p50/p95/max seconds for HTTP (body decoding included,
pacer excluded), pacer_wait, and persist (pool acquisition, SQL and transaction
exit/commit, background admission excluded). Canceled pacer waits do not become
HTTP samples. Percentiles are computed only on status reads, with no request logs.

live_writer exposes queue_depth/queue_limit/inflight, lifetime queue_peak/batches,
fetch_seconds and max_lag (lifetime maximum receipt-to-commit lag), plus the last
300 committed-event receipt_to_commit_seconds statistics. last_pass_seconds is
exactly fetch_seconds and includes bounded handoff backpressure, **not** the final
writer drain. Lag is independent of pass boundaries; older-pass commits can
finish while the next pass fetches. Shutdown drain time is separate.

late_passes counts starts at least one second after the planned wake (sub-second
scheduler jitter is ignored); last_start_delay_seconds gives the exact delay.
skipped_slots counts missing C+5 minute slots between actual pass starts, including
slots missed by a delayed first wake, but not periods before collector startup.
A normal next wake is still the next absolute C+5; no catch-up burst is added.
A severely full queue can still make fetching late; these counters expose that.

Original per-pass-writer measurements in data/candle-live-writer/REPORT.md are
historical: their full pass included writer drain. The long-lived writer's
continuous two-slot measurements are in data/candle-live-writer-review1/REPORT.md.
No OKX request or production operation was used for either change.

Storage-error recovery and retry idempotency verification are recorded in
`data/candle-live-writer-review2/REPORT.md`. The review-1 healthy-path performance
measurements remain the accepted baseline; this review did not make OKX requests
or repeat live-performance trials.
