# Disposable writer overload reproduction

Run from the repository root. Never use the production Compose file or project.
`compose.yml` uses the existing local DB image and starts only a 512 MiB / 0.5 CPU
TimescaleDB and a 128 MiB / 0.15 CPU Redis on loopback ports 55439 / 56389.
No collector connects to OKX. The replay uses a local WebSocket source and the real
`OKX._book`, writer, Redis dedup/publishing and feature recovery code.

```bash
docker compose -f scripts/overload/compose.yml up -d
export TEST_DATABASE_URL=postgresql://writer_test:writer_test_disposable@127.0.0.1:55439/writer_test
export TEST_M2_DATABASE_URL="$TEST_DATABASE_URL"
export TEST_REDIS_URL=redis://127.0.0.1:56389/0
.venv/bin/python -m pytest -q
.venv/bin/python -m scripts.overload.bench
.venv/bin/python -m scripts.overload.replay --baseline --seconds 180
.venv/bin/python -m scripts.overload.replay --seconds 180
.venv/bin/python -m scripts.overload.socket_probe
.venv/bin/python -m scripts.overload.socket_probe --bounded
docker compose -f scripts/overload/compose.yml down -v
```

Save JSONL output under `data/writer-overload/` (gitignored). `--baseline` loads
writer/repair/invalidation code from `45071e2`, selects the original batch size 100 and
unbounded socket buffers. Both versions receive 1200 trades/s for 180 seconds,
then 400/s for 30 seconds, across 289 symbols with an existing final feature and
invalidation for each. A repair of 2000 rows runs for the first 32 symbols, every 180/32 seconds. All trades
are deliberately late, to exercise invalidation throughout. The local source
retains original receipt times so socket backlog is included in durability lag.
A real OKX book update loop takes approximately 45% of the same event loop; it
uses synthetic 20-level updates, so this is not a production order-book profile.
`--rate` and `--book-share` allow further overload and capacity experiments.

The writer throughput excludes repair rows. RSS is process high water, in MiB.
Recovery is the first post-burst sample whose maximum committed receipt lag is
under two seconds. This is reported only when observed. The additional `drain_recovery_seconds` measures all socket/admission/write
backlog draining after the burst, including the 30-second normal-volume tail.
If receipt lag never falls below two seconds before the source stops, report the
drain time separately rather than interpreting a missing lag measurement as zero.
The summary also reports
final feature row count and mismatches after the normal M2 feature tick processes
the invalidation backlog. All replay rows remain in the disposable stack until
it is removed. Benchmarks use unique symbols; no production schema is accessed.

`socket_probe` holds the consumer after the first frame, simulating admission
blocked by a full queue, and emits 8 KiB frames. A WebSocket `max_queue` is a flow
control high-water mark; one transport read may contain additional frames. The
bounded result should plateau rather than equal exactly four buffered frames.

For an exact queue-capacity memory test, use `--stall-seconds 180 --seconds 180
--rate 1200 --repair-spacing 0`. This deliberately delays the writer's first dequeue while leaving
admission active, so all 10,000 slots and queue entries fill. Only the disposable
writer is stalled; the original process resumes and drains without a restart.

For a shorter capacity/recovery check, use `--stall-seconds 60 --seconds 90
--rate 3600 --repair-spacing 0`, then compare with `--seconds 30 --rate 3600
--book-share 0 --repair-spacing 0`. Compare intervals where both queues exceed
4000 and historical repair is paused. A backpressured source cannot maintain its
nominal emission rate indefinitely; use actual source counts from JSONL. The
controlled 1200/s three-minute baseline comparison must report all 228,000 trades.
The local client reuses the real endpoint's ping/size/queue options; the source
sends an end marker and waits for the client to close after consumption, so socket
flow control cannot be mistaken for a keepalive or server-close failure.

Review 1 low-CPU probes (no Docker needed):

```bash
nice -n 15 .venv/bin/python -m scripts.overload.review_pressure
nice -n 15 .venv/bin/python -m scripts.overload.review_socket
```

The first holds 10,000 tasks before admission and after commit, with paced task
creation and an in-memory SQL sink. The second stalls reads for 40 seconds on
three local connections: actual endpoint settings, a 20-second client deadline,
and a 20-second peer deadline. Peer closure and client detection are recorded
separately. It does not establish OKX's sustained-backpressure policy.
For lower-CPU full regression tests add `-f scripts/overload/compose.review.yml`
to the Compose commands (DB 0.25 CPU, Redis 0.10 CPU). Existing `__pycache__/`
ignore rules exclude the generated Python bytecode.

## CVD rollup review

Use the same resource-limited disposable stack and Python environment. Do not run
pytest concurrently with these commands. `TEST_DATABASE_URL` and `TEST_REDIS_URL`
must point to the disposable services above. Keep JSONL under ignored `data/`.

```bash
nice -n 15 python -m scripts.overload.cvd_bench --day
nice -n 15 python -m scripts.overload.cvd_features
nice -n 15 python -m scripts.overload.cvd_features --ticks-only --tick-minutes 4
```

`cvd_bench` alternates three A/B pairs with 150 batches per arm, resetting the
source/rollup/feature tables each time. Its p99 interpolates all batch durations.
The replay's `--writer-ref HEAD` loads only the pre-change writer and repair;
all queue, socket, dedup, invalidation and batch settings remain identical.
`--cvd-reset` empties the disposable tables before each arm and leaves feature
recovery on raw CVD for both arms. Summary `rows_s` counts committed trades over
source-to-drain wall time, and `commit_p99_ms` is the interpolated 99th percentile
of insert-batch transaction latency. JSON samples also support a burst-only rate.

Review 2 accepts the existing writer A/B and burst numbers; do not repeat whole-path
bursts on the shared production host.

`--day` replaces the fixture with 5M trades across 289 contracts (1.8M in the
heaviest), times candidate backfill slices and the paced production backfill,
then compares midnight CVD at 00:10, 12:00 and 23:50. It interrupts after 1,000
committed backfill slices and resumes on a new connection, with today-first
readiness and full raw/rollup reconciliation assertions. `cvd_features` must follow
that fixture: it compares all 289 stored CVDs and runs real 45-second scheduler
ticks with four workers and 578 pending calculations at 23:50. Only the scheduler
admission clock is frozen; actual calculation SQL, storage and timeout are used.
It also compares incremental vs touched-minute maintenance aggregation costs
(using parameterized LATERAL index scans for recomputation). `--ticks-only` skips
the already verified stored-CVD/maintenance passes; `--maintenance-only` runs just
the aggregation comparison. `--tick-minutes 4` schedules 1,156 late-day rows to
measure backlog capacity with the same real 45s tick deadline.

The CVD baseline is the original task commit at HEAD, unlike the historical
`--baseline` overload option above (which changes several earlier writer fixes).

## Trade repair reach

Use a fresh dedicated project and the existing baseline venv (do not create one
or cache under `/tmp`). Run probes sequentially, separately from pytest:

```bash
nice -n 15 docker compose -p trade-reach-test -f scripts/overload/compose.yml -f scripts/overload/compose.review.yml up -d --wait
export TEST_DATABASE_URL=postgresql://writer_test:writer_test_disposable@127.0.0.1:55439/writer_test
export TEST_REDIS_URL=redis://127.0.0.1:56389/0
export TEST_M2_DATABASE_URL="$TEST_DATABASE_URL"
export REACH_PY=/root/.herdr/worktrees/SentinelPerp/baseline-2026-11-04/.venv/bin/python
PROBE_BEFORE=1 nice -n 15 "$REACH_PY" -m scripts.overload.trade_reach_bench
nice -n 15 "$REACH_PY" -m scripts.overload.trade_reach_bench
PROBE_MODE=scan nice -n 15 "$REACH_PY" -m scripts.overload.trade_reach_bench
PROBE_MODE=memory nice -n 15 "$REACH_PY" -m scripts.overload.trade_reach_bench
PROBE_ROWS=100000 PROBE_COMPACT=1 PROBE_LABEL=100k nice -n 15 "$REACH_PY" -m scripts.overload.trade_reach_bench
nice -n 15 "$REACH_PY" -m pytest -q
nice -n 15 docker compose -p trade-reach-test -f scripts/overload/compose.yml -f scripts/overload/compose.review.yml down -v
```

The lock probe uses 70k rows and starts a two-symbol current-minute batch as soon
as the repair lock is acquired. Each arm verifies raw/rollup counts and an actual
invalidation. Baseline repair is loaded from task HEAD with `git show`; no checkout
or production access occurs. `scan` creates 200k interleaved trades across 289
symbols and times three real hourly gap queries, printing a labelled 4x linear
projection for 800k. Run `scan` once per fresh DB. SQL fixture generation explicitly
rebuilds its rollup. `memory` measures the 100k-row pagination cap and the 100k-row
repair Python allocations (SQL sink), printing tracemalloc and RSS separately.
`PROBE_ROWS=100000 PROBE_COMPACT=1` also measures actual 100k-row SQL encoding
and commit RSS from synthetic compact input, independently of the REST boundary
probe cap; it verifies raw/rollup counts and a durable invalidation.

`PROBE_MODE=okx` is an explicit network probe, **not** part of normal reproduction
or tests. It pages only BTC 2026-11-05 15:30 UTC, waits at least 550ms between
request starts, and never retries. This task's one allowed attempt already got
HTTP 403 on page one; do not run it again on this shared production IP.
Results and limitations: [TRADE_REPAIR_REACH.md](../../docs/TRADE_REPAIR_REACH.md).

## Stranded trade repair: gap-query plans

After the full suite, run `scripts.overload.trade_stranded_plan` once against a
fresh, disposable stack using `compose.yml` plus `compose.review.yml`, with an
explicit project name (this task uses `trade-stranded-db-test`). The override
limits DB to 0.25 CPU / 512MiB and Redis to 0.10 CPU / 128MiB. Reuse the baseline
venv and run both tests and measurement with `nice -n 15`. Set
`TEST_DATABASE_URL`, `TEST_M2_DATABASE_URL` and `TEST_REDIS_URL` to those disposable
services for the full suite; never run pytest concurrently with measurement.
Always use a shell EXIT trap to execute the same project's `down -v`, including
on failure. No OKX requests, production services or whole-path bursts are used.

The measurement seeds 120k interleaved trades for 32 symbols across 48 hours/two
daily chunks in paced 20k SQL batches, plus 92,160 minute candles and the matching
rollup. After ANALYZE, it invokes the actual `short_trade_minutes` query with its
normal binds and LIMIT 201. A connection adapter prefixes only that exact query
with `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`, for a 10-minute and a 1-hour window,
once each. It does not force planner settings or indexes. Collection floors are
preloaded so the measured query is the gap query itself. Raw plans are JSONL:

```bash
nice -n 15 /root/.herdr/worktrees/SentinelPerp/baseline-2026-11-04/.venv/bin/python -m scripts.overload.trade_stranded_plan > data/trade-stranded/db-plan.jsonl
```

Run once per disposable DB; the fixed synthetic symbols are not intended for
repeated seeding into the same database. This is a time-bound plan check, not a
production-scale latency or throughput benchmark.
