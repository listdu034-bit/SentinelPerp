# Confirmed minute basis

For feature bucket `[M,C)`, read only `mark_index_candles.time=M` for the same
symbol: `(mark_close / index_close - 1) * 10000`. Both sources and their revision
EXISTS checks are read in one primary-key query inside the calculator's existing
repeatable-read transaction. Receipt time is not an eligibility cutoff: confirmed
bucket content follows event time. There is no prior-minute fallback or STALE.

The four nullable fields are `mark_close`, `index_close`, `basis_mark_index_bps`
and `basis_status`. NULL status means not evaluated under this feature step.
MISSING means at least one candle is absent; retain whichever close exists.
INVALID means both exist but at least one key is in mark_index_candle_revisions;
retain both closes, leave the basis NULL. Otherwise the result is VALID. Equal
closes yield an actual numeric zero. Large basis has no magnitude bound. Existing
coverage, quality, source_flags and other source policies remain unchanged.

## Bounded late arrival

The collector calls `invalidate_basis()` for accepted INSERT rows only, inside
the source transaction. The guard uses fresh wall time after INSERT, not the
HTTP receipt or transaction-start timestamp. Only commits later than C+5 minutes
(`FEATURE_FINAL_DELAY - 1 minute`) are eligible. On-time observations are covered
by the normal C+6-minute final pass.

An eligible row queues M only if the stored feature already has
`basis_status='MISSING'`. Pre-step NULL, VALID, INVALID and absent feature rows do
not queue. A new per-minute `basis_feature_invalidations` table is intentional:
the existing generic queue coalesces ranges per symbol, which could sweep a NULL
historical row between two MISSING minutes into recomputation. This queue keeps
exact `(time,symbol)` keys with generation acknowledgements. Runtime prioritizes
these bounded keys before bulk startup history; generic source invalidations and
their ranges are unchanged. No basis-driven seven-day feature rebuild is started.

A final-pass snapshot can miss a concurrently committed candle. For an existing
MISSING feature, the late insert leaves a durable minute key; a concurrent second
arrival advances generation, so an older drain cannot acknowledge newer work.
Tests hold an actual repeatable-read snapshot, commit both sources, then show a
VALID final row after the runtime drains the key. Missing feature rows are never
manufactured by invalidation.

## Revision invalidation and queue maintenance

The first successful revision claim for either candle key queues the exact minute
in the same source transaction, only when its feature is VALID. There is no late
commit guard. Repeated claims enqueue nothing. Recalculation retains the original
closes and changes the result to INVALID.

Runtime rotates through at most 100 queue keys per tick and deletes keys whose
feature row no longer exists, or whose symbol is absent from a nonempty current
catalog and pending_since is older than 24 hours. Temporary absence preserves
recent pending work; an empty catalog never triggers membership cleanup.
Feature retention is 180 days, versus seven days for raw candles; physical feature
existence governs cleanup, including delayed retention chunk removal. Existing
normal feature rows are preserved. The feature_tick_summary log exposes
basis_queue_size, basis_oldest_pending_since, basis_cleanup_deleted,
basis_cleanup_no_feature and basis_cleanup_not_in_catalog alongside
the existing startup backlog.

Known window: during a first calculation more than five minutes after C (startup
or hole recovery), a candle can commit while the feature row does not exist yet.
The insert join then queues nothing, and a calculator with an older snapshot can
subsequently write MISSING. This window lasts the few milliseconds of that
transaction. No additional machinery is introduced here; the later final-row
consistency check will cover it.

## Migration and deployment

1. Stop the old API before `scripts/migrate_basis_feature.sql`: its extra-forbid
   SELECT-star model rejects the four new columns even when all are NULL.
2. Apply the idempotent migration (2s lock timeout), then start the new API and
   backend. Old candle collection may keep running during nullable DDL. The
   migration also creates the exact-minute queue. Fresh init is covered by
   init_db.sql and migrate_m2.sql.
3. Monitor MISSING/INVALID separately from minute-source quality. Historical NULL
   rows are not queued by candle backfill. Recomputing them is an explicit future
   operation, not this migration.

On the disposable image's TimescaleDB 2.17.2, nullable ADD COLUMN with no default
was verified on populated compressed and plain chunks: physical relfilenodes and
sizes of ten related relations were unchanged and 1,000 old rows remained NULL
in the new fields. Idempotency, online lock timeout, rollback and re-upgrade were
also exercised. Production was not accessed to check its running version.

Rollback: stop the new API and feature/candle writers, apply
`scripts/rollback_basis_feature.sql`, then restore bd495ed API/backend. This drops
only the four derived columns and their queue, retaining raw candles, revisions,
other feature values and existing continuous aggregates.

Measurements, query plan, schema proof and synthetic-only test results are under
`data/basis-feature/REPORT.md`. The task's test processes allow loopback TCP only;
no OKX requests, collector feeds or API scheduler were used.
