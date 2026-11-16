# Transactional CVD minute rollup

`trade_notional_1m` stores one `(symbol, UTC minute)` row: exact NUMERIC signed
`price * quantity` (buy minus sell, before contract size), and `sum(trade_count)`.
The calculator still aggregates the current minute from `trades`; only its
midnight-to-minute CVD source changes. Feature fields and formulas are unchanged.
The symbol/time primary key is the only index. Chunks and retention match raw
trades (one day / seven days).

The live writer's data-modifying CTE groups only `INSERT ... ON CONFLICT DO
NOTHING RETURNING` rows and upserts their contribution in that same statement.
Duplicates contribute nothing. An error anywhere in the batch transaction rolls
back trades, rollup and invalidation together. No per-row round trips are added.
`repair_trade` replaces trades and rebuilds the minute from all remaining raw
rows inside its existing transaction, before invalidation. Repository searches
of `backend/` find these as the only raw trade writers; collector backfill and
WebSocket ingestion both go through `insert_batch`. Direct SQL in tests and
benchmark fixture generators must explicitly rebuild the rollup.

Writer and repair first take shared per-symbol transaction advisory locks in the
one-bigint namespace, then exclusive `(hashtext(symbol), UTC epoch minute)` locks
in PostgreSQL's separate two-integer namespace. The writer orders distinct numeric
symbol hashes first and distinct numeric hash/minute pairs second, including hash
collisions. Repair takes just one of each. Thus current-minute live trades can
commit while a large historical minute is replaced; same-minute late batches
wait, then see the repair tombstone and cannot double-count WS aggregates.
Backfill retains its exclusive one-bigint symbol lock, excluding both writer and
repair, and never holds more than one symbol. Backfill job publication's separate
lock is never held simultaneously with a symbol lock. Rollup writes remain ordered
by symbol/minute. READ COMMITTED rebuilds see all prior committed trades after
lock acquisition. Trades, rollup, tombstone and invalidation remain one transaction.

While `scripts/backfill_cvd_rollup.py` runs, **trade repair must be off**
(`TRADE_REPAIR_ENABLED=false`). PostgreSQL queues advisory lock requests fairly:
a backfill exclusive symbol-lock request waiting behind a repair's shared lock
(up to about 10s for a huge minute) also makes later live shared-lock requests
queue behind it. Every live batch containing that symbol can then stall despite
using different minute keys. Disable repair and let its in-flight transaction
finish before starting the script; keep repair off through all backfill slices
and restarts, and re-enable only after the script has exited.

Production has one collector (`backend`) container. A configuration change needs
only a container recreate, **no image build**: after updating its environment,
`docker compose up -d --no-deps backend` stops the old container (60s stop grace)
before starting the new one, so that replacement does not mix lock protocols.
For an explicit recreate use `--force-recreate`. Never run two live writers or an
extra old collector alongside it; all old in-flight writers must finish before
new writers start. No schema migration is needed for the minute-lock change.
The measured follow-up is in [TRADE_REPAIR_REACH.md](TRADE_REPAIR_REACH.md).

## Deployment and rollback

Run against the intended database using the existing deployment secret mechanism;
do not paste connection strings into logs. No production operation is performed
by the benchmark scripts.

1. From the production repository root, pipe the migration into `psql` inside
   the running TimescaleDB container:

   ```bash
   cat scripts/migrate_cvd_rollup.sql | docker compose exec -T timescaledb sh -c 'exec psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1'
   ```

   Repeatable, no raw-table rewrite, no readiness seeding.
2. Deploy/recreate the single collector with `TRADE_REPAIR_ENABLED=false`.
   The replacement stops the old container (60s grace) before starting the new
   one. Never run an extra live writer. Let any in-flight trade repair finish
   before starting backfill, and keep trade repair off while the script runs.
   The API may keep running its old raw query throughout this phase.
3. The production backend image has `WORKDIR /app` and copies only `backend/`,
   so mount the host scripts read-only when launching backfill from the production
   repository root:

   ```bash
   docker compose run --rm --no-deps -T -v "$PWD/scripts:/app/scripts:ro" backend python -m scripts.backfill_cvd_rollup --days today
   ```

   Then repeat that command with `--days yesterday` (or use `--days both`, the
   default, which processes today first). Default duty cycle
   is 50%; heavy symbols use two-minute slices, light symbols up to an hour,
   targeting about 2,500 raw rows per slice. `--slice-minutes` sets the minimum.
   Symbol counts are enumerated once per day. Each slice checkpoints its end in
   `cvd_backfill_progress` in the rebuild transaction. Restart the same command
   after interruption; committed slices are skipped. Lock timeout is 2 seconds,
   statement timeout 5 seconds. `lock_timeout` failures are safe to rerun with
   the same command: the failed slice rolls back, committed slices are skipped,
   and an incomplete day is not published as ready. Progress tables are small
   deployment metadata, not trade history.
4. Run `scripts/reconcile_cvd_rollup.sql` with minute-aligned `start` and `end`
   psql variables covering both days. It must return zero rows. It compares exact
   NUMERIC values and trade counts in one MVCC snapshot, including missing rows.
5. Deploy the API, where the feature scheduler runs. The readiness boundary is
   published only after a whole day finishes; today enables today onward and
   yesterday later extends it backward without a gap. Older backlog dates keep
   using the raw query. New and late writes after collector deployment are
   maintained transactionally, including symbols first seen during backfill.

The calculator caches readiness for at most **2 seconds**, including an empty
marker. It reads a refreshed marker before opening its repeatable-read source
snapshot. Thus it cannot consume a published rollup from a pre-backfill snapshot.

**Rollback order:** first `DELETE FROM cvd_rollup_ready`; wait at least 2 seconds
and let in-flight feature calculations finish (or stop the API scheduler), then
roll back the collector/API. Keep the new collector running during that interval.
The API then uses raw scans. Never roll back the writer first. Before re-enabling
rollups after any old writer has run, clear `cvd_backfill_days` (cascades progress),
repeat backfill and reconcile, and only then publish readiness again. The ready
marker must remain absent during this recovery.

Fresh installs seed readiness in `init_db.sql` only and only if `trades` is empty.
Checked the actual disposable image's `/usr/local/bin/docker-entrypoint.sh`:
`docker_process_init_files /docker-entrypoint-initdb.d/*` runs inside the
`[ -z "$DATABASE_ALREADY_EXISTS" ]` branch; populated PGDATA skips initialization.
The production Compose file mounts init SQL there, and backend startup does not
execute it. The extra empty-trades guard also protects accidental manual reruns.

## Validation and measurements

See the recorded results below. All measurements use the dedicated
`cvd-rollup-test` Compose project with database 0.5 CPU / 512 MiB and Redis
0.15 CPU / 128 MiB. Tests and benchmarks run sequentially. Production remains
active on the same two-core host, so absolute timings include host contention.

### Isolated database writer comparison

Each arm starts with empty source/rollup/feature tables and fresh symbol names.
Three rounds alternate before/after, using the writer at the original `HEAD` as
baseline. Each arm commits 150 batches of 1,000 rows; each batch spans three
minutes and 289 possible symbols (60% probability in the top three, 30% in the
next 17, 10% in the remaining 269). Both arms have identical seeded final
features, exercising late invalidation. Rows/s excludes model construction;
commit p99 is the interpolated 99th percentile of 150 transaction durations,
not the maximum. No pytest or other test-stack workload runs concurrently.

| Round | Before rows/s | After rows/s | Before p99 ms | After p99 ms |
|---|---:|---:|---:|---:|
| 1 | 5155 | 3933 | 548.92 | 551.40 |
| 2 | 5411 | 3828 | 450.58 | 632.24 |
| 3 | 5601 | 4103 | 455.10 | 714.35 |
| Median | 5411 | 3933 | 455.10 | 632.24 |

The database-only cost is material (27.3% less throughput, 38.9% higher median
p99), but capacity still exceeds the previously measured whole-path saturation
by several times. The isolated whole-path results below contextualize that cost; review 2
explicitly accepts it and requires completing the read-side validation.

### Tuple churn and vacuum

One accepted symbol/minute group per chunk causes one upsert. Duplicates cause
none; repeated updates create dead tuple versions until vacuum removes them.
The fixed benchmark shape touches 163 symbol/minute groups per 1,000 trades:
24,287 updates in each 150,000-row after arm (24,450 groups minus 163 inserts).
At 15M trades/day that shape projects about 2.03M dead versions/day after the
416,160 possible first inserts; batches spread uniformly over all symbols in
one minute project about 3.92M. The hard upper bound is one version per accepted
raw row (15M/day), plus explicit rebuilds/repairs. These are versions **created**,
not permanently retained rows, and the production batch distribution will differ.

Keep autovacuum enabled. Default per-chunk scale factor 0.2 means a full
416k-row day can accumulate roughly 83k dead versions before triggering vacuum;
this tiny, frequently updated table benefits from a lower threshold if production
stats show persistent bloat. Recommended operational tuning on its active chunks:
`autovacuum_vacuum_scale_factor=0.02`, `autovacuum_vacuum_threshold=1000`, and
`fillfactor=90` for future pages to encourage HOT updates (only non-indexed values
change). No global autovacuum settings are changed on this busy shared host.
Inspect chunk `pg_stat_user_tables.n_dead_tup`, `n_tup_hot_upd`, `last_autovacuum`
and relation size after deployment; tuple creation does not by itself prove the
vacuum worker cannot keep up. Size measurements below reflect default storage
settings, not the optional tuning.

### Whole-path write cost: accepted in review 2

Isolated sequential runs use the same 180-second 1,200-trades/s burst, 30-second
400/s tail, 289 fresh symbols, batch size 1,000, local WebSocket source, real
OKX book processing (`--book-share .45`), Redis dedup/publishing and 32 concurrent
2,000-row repairs. Tables are reset before each arm. Only writer and repair code
are loaded from original HEAD in the before arm; other pipeline settings match.
Feature recovery uses raw CVD in both arms, independently of the proposed speedup.

| Metric | Before | After |
|---|---:|---:|
| Trades received/committed | 227960 | 227640 |
| Trades/s, source start through final commit | 1079.09 | 1079.27 |
| Insert transaction p99 ms (inclusive interpolation) | 1491.81 | 1863.87 |
| Measured commit batches | 240 | 237 |
| Successful repairs | 32 | 32 |
| Final feature rows | 289 | 289 |
| Final feature trade-count mismatches | 0 | 0 |

The time-based source can emit slightly different counts when the event loop is
busy; actual committed counts, not nominal input, determine throughput. All emitted
rows drain, Redis reports zero failures and publishing drops, and all 32 repairs
finish in both arms. End-to-end receipt-lag sample p99 peaks are 4.07s / 8.30s;
these are distinct from insert transaction p99 above.

Throughput is effectively unchanged (+0.016%), while transaction p99 is 24.94%
worse. **Review 2 accepts this write cost.** The unchanged throughput confirms the
main event loop, rather than DB capacity, limits this path. A 1.49s to 1.86s p99
is from one sustained-saturation run, versus the incident's 242s; normal production
input is about one quarter of the tested rate. Database-only 3,933 rows/s remains
more than three times the whole-path limit. Neither write comparison includes the
benefit of removing full-day feature scans from this same two-core host.

No further whole-path bursts are run. Production trade lag reached 19.4s during
the earlier run; all remaining Python test/load processes use `nice -n 15` and test
DB CPU stays at or below 0.5. Review 2 replaces the 15M fixture with 5M trades
(1.8M in one heavy symbol, 3.2M shared across 288 others); extrapolations are
explicit calculations rather than claims of full-production-scale measurements.

### Correctness and regression results (review 2)

The full suite passes against disposable TimescaleDB + Redis:
**295 passed, zero skipped**, 120.35s, run under `nice -n 15` with the existing
baseline Python environment. `ruff check`, `ruff format --check` and
`git diff --check` pass. An existing watermark/revision unit mock was updated to
return a timestamp/NULL for the new readiness query, and parameterized to exercise
both CVD source branches; watermark, finalization and revision assertions remain.

`tests/test_cvd_rollup.py` verifies:

- Exact NUMERIC minute totals and `sum(trade_count)` after duplicate batches,
  late rows, multiple symbols and adjacent-minute boundary rows; concurrent
  writers receiving reversed symbol order finish without deadlock.
- Migration reapplication alongside an upgraded live writer is harmless.
- Failure after the real trade/rollup insert rolls back both, including a newly
  created minute; no trade or rollup row survives.
- Repair replaces an aggregate with mixed-side REST executions, including an
  overlapping old trade ID. A failure after rebuilding rolls back replacement,
  rollup and tombstone. Repair, live writer and backfill overlap correctly in
  tests; operationally repair must be off during backfill to avoid lock queues;
  delayed WS aggregates remain excluded after repair.
- Rollup and original raw CVD produce the same stored `market_features_1m.cvd`
  with high-precision prices/quantities, UTC midnight and half-open minute bounds.
  Clearing readiness, expiring its TTL and deliberately corrupting the rollup
  proves the calculator returns to raw scans.
- Migration does not seed readiness; fresh init does. Re-running init on populated
  raw data cannot certify an incomplete rollup.
- Partial today backfill leaves readiness absent; after interruption a rerun starts
  at its durable checkpoint. Today completion publishes today only, yesterday
  completion extends backward, and yesterday alone cannot publish across an
  incomplete today. The opposite completion order also preserves a gap-free suffix.
- The deployment sequence (legacy raw rows, upgraded collector append while API
  falls back, backfill, reconciliation, then API rollup reads) preserves stored CVD.

These tests run before the scale benchmark, never concurrently with it.

### Scale fixture and measurement method

Review 2 fixture: exactly **5,000,000 raw trades / 289 symbols / one UTC day**,
including 1,800,000 in the heavy symbol and 3,200,000 split across the other 288.
Each symbol is uniform across the day with one-third sells, synthetic exact
NUMERIC prices/quantities, and the real raw-table indexes/constraints. Generation
uses SQL batches of at most 100k, per symbol; this heap layout is more clustered
by symbol than production. No unlogged tables, missing indexes or raw retention
changes are used. This makes backfill/old-scan I/O favorable relative to a fully
interleaved production heap; the rollup's small bounded footprint does not depend
on that clustering. Generation itself took 583.46s under the resource limits.

Scheduled Timescale refresh/retention jobs are disabled **only in the disposable
benchmark database**, after pytest, to isolate measurements from periodic refresh
work. Autovacuum remains enabled. The generator and subsequent benchmark Python
processes run with nice level 15 and one OpenBLAS thread. No new whole-path burst
or writer-capacity benchmark is run after review 2.

CVD SQL times are medians of three repetitions on the same rows; the named minute
is included, so the half-open upper bound for 23:50 is 23:51. Stored feature
comparisons query the actual `market_features_1m.cvd` column for all 289 symbols,
as well as comparing returned feature values. Tick tests use the actual
`M2Runtime.feature_tick`, four workers, a 45s deadline and 578 pending calculations
(two minutes per symbol). Only scheduler admission's clock is frozen to select
the late-day backlog; source SQL, transactions, persistence and timeout are real.

### Measured CVD, backfill and daily size

| Feature minute | Original raw SUM median ms | Rollup SUM median ms |
|---|---:|---:|
| 00:10 | 22.767 | 1.529 |
| 12:00 | 3055.837 | 1.318 |
| 23:50 | 7333.013 | 2.955 |

All paired SQL values are exactly equal as NUMERIC. The heavy symbol has 1.8M
trades; each minute contains 1,250 raw rows, while late-day rollup CVD reads only
1,431 rows. These are synthetic-host measurements, not replacements for the
provided production observations (0.7s at noon, 16–20s near day end).

The paced 50%-duty backfill took **233.815s (3.90 minutes)** for 7,632 slices,
including enumeration, deliberate interruption after 1,000 committed slices,
closing/reopening the connection and resuming. Active symbol-lock time summed to
98.626s. The resumed interval set has no intersection with the already committed
set; no completed slice was replayed. Today readiness was published first and
remained unchanged throughout partial yesterday work; only full completion
extended the boundary to yesterday. The final single-snapshot reconcile over
all **5,000,000 raw rows returns zero differences**, including counts and missing
rollup rows.

Candidate heavy-slice timings (five repetitions, median / maximum ms): 1 minute
19.10 / 248.89, 2 minutes 20.55 / 65.23, 5 minutes 24.61 / 27.60, 10 minutes
36.38 / 47.50. The first one-minute probe includes initial chunk creation; its
cold 248.89ms outlier is reported rather than hidden. Two minutes is the selected
conservative heavy-slice default: during the full backfill, **worst heavy-symbol
lock hold is 121.565ms; worst across all symbols is 182.177ms**, under the roughly
200ms target. Lighter symbols use hour slices at this dataset's density.

The added hypertable (heap, indexes and TOAST as returned by `hypertable_size`)
is **55,910,400 bytes = 53.32 MiB/day for 416,160 rows**. There is one symbol/time
primary index and no additional time index. This is retained live data size after
backfill, not the total WAL/temporary space used to generate the test fixture.

### Scheduler and stored feature comparison

All **289 actual stored `market_features_1m.cvd` values** at 23:50 match between
raw-source and rollup-source calculations (contract size 0.01); none are NULL.
The complete passes took 15.682s / 3.939s. The dedicated regression additionally
checks high-precision prices/quantities and midnight boundaries.

For normal 578-row work, real scheduler summaries and committed revision counters
both report **578/578 completed**, before **31.310s**, after **9.922s**, with neither
exhausting the 45s budget. Thus the same workload is 3.16x faster with about 35s
of deadline headroom. The initial scale-run revision counter was invalid because
the seed omitted `revision_count` (NULL+1 stays NULL); only the corrected rerun
with explicit zero seeds is used for these completion figures. No production
revision/finalization formula or field was changed.

With 1,156 pending late-day calculations (four minutes per symbol), the original
source completes **1,152**, exhausts its 45s calculation budget and takes **48.136s**
including the runtime's bounded acknowledgement/cancellation cleanup. The rollup
source completes **all 1,156 in 21.419s**, with `budget_exhausted=False`, and leaves
no invalidations. Both the normal workload and the backlog test therefore regain
substantial deadline headroom; the heaviest symbol is no longer left behind.

Maintenance aggregation comparison on the same fixture: 1,000 proposed accepted
rows across three minutes with the writer benchmark's heavy-tailed symbol shape,
five repetitions. Aggregating those new signed contributions takes **18.645ms**
median; rebuilding their touched symbol/minute totals from existing trades takes
**28.338ms**. The latter uses a parameterized LATERAL aggregate per touched key so
it can use the symbol/time index, rather than forcing a whole-day join scan.
This is an aggregation microbenchmark, not another writer throughput test; array
binding/SQL overhead is included, full insert/upsert work is not. Incremental
maintenance is chosen because it is faster here and its scan volume is bounded by
accepted batch rows, whereas rebuilding grows with existing trades in touched
minutes. Only actually inserted rows can contribute in either correctness proof.

### Calculated 15M/day projection and remaining limits

These are **calculations, not another loaded fixture**:

- A volume-linear backfill planning estimate is `233.815 * 3 = 701.446s`, about
  **11.7 minutes/day** at 15M, or 23.4 minutes for two full such days. Actual time
  includes fixed per-slice work and depends on heap layout, I/O and host load;
  this simple estimate is not an SLA. Today's partial day can be run first.
- The raw CVD work for the two-minute tick rises from roughly **9.93M raw rows**
  at 5M/day to **29.80M** at 15M/day. The same 289-symbol rollup still reads about
  **827k minute rows** across that work, irrespective of underlying trade count.
  The current-minute trade queries are intentionally unchanged, so total tick
  time must not be extrapolated as strictly constant. Production's heavier and
  less clustered heap is not recreated by this fixture.
- Rollup row count stays **416,160/day**, rather than tripling. At these data
  types/value widths, use roughly **53.3 MiB/day**, about 373 MiB for seven full
  days, with normal vacuum/index/page overhead and NUMERIC width variation.
  Metadata/temporary/WAL space is separate.
- Under the measured 163-groups-per-1,000-trades batch shape, projected upsert
  dead versions are `163*5000 - 416160 = 398840/day` at 5M and
  `163*15000 - 416160 = 2028840/day` at 15M. This extrapolates the earlier writer
  benchmark, not the static generation fixture (which has no live upsert stream).
  Production flush sizes/symbol skew can differ; the 15M/day accepted-row upper
  bound and vacuum recommendations above remain relevant. Versions created do
  not equal `n_dead_tup` retained after pruning/vacuum.

Not exercised: production deployment, a 15M-row or multi-day endurance fixture,
and production autovacuum/churn behavior. The first is outside this worktree task;
review 2 explicitly prohibits the larger fixture and another burst. All requested
correctness tests and the permitted 5M-scale measurements are complete. Keep
monitoring production chunk vacuum statistics when deploying; no global vacuum
settings or production services were changed.

Implementation files: `backend/storage/timescale_client.py`,
`backend/collector/completeness.py`, `backend/features/calculator.py`;
`scripts/init_db.sql`, `migrate_cvd_rollup.sql`, `backfill_cvd_rollup.py`,
`reconcile_cvd_rollup.sql`; `scripts/overload/{cvd_bench,cvd_features,replay}.py`
and its README; `tests/test_cvd_rollup.py`, `tests/test_latency_liquidation.py`;
this document and `docs/MARKET_FEATURES.md`. No feature formula or field changes.

## Late-trade feature invalidation (code pending validation/deployment)

The new CVD-only queue and bounded SQL refresh do not replace this rollup or
its transactional maintenance. Late trades invalidate only their own full
feature minute; later existing rows in the UTC day get only CVD corrections.
The same raw-versus-rollup readiness gate and float(sum) * float(size) order
apply. See [CVD_INVALIDATION.md](CVD_INVALIDATION.md) for the dependency audit,
race proof, progress fencing and the required API-before-collector rollout.
No production operation or test has been performed for this change.
