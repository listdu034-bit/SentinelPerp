### backend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/backend/heavy/heavy/junit.xml | 9 | 0 | 0 | 0 |
| ci-artifacts/backend/suite-1/suite-1/junit.xml | 491 | 2 | 0 | 0 |
| ci-artifacts/backend/suite-2/suite-2/junit.xml | 635 | 10 | 0 | 0 |
| ci-artifacts/backend/suite-3/suite-3/junit.xml | 572 | 5 | 0 | 0 |

### Collected test ID verification

| Check | Count | Status |
|---|---:|---|
| Collected | 1724 | OK |
| Executed (total) | 1724 | OK |
| Executed (unique) | 1724 | OK |
| Passed + Skipped | 1707 | FAIL |
| Duplicate executed IDs | 0 | OK |
| Missing (`collected - executed`) | 0 | OK |
| Unexpected (`executed - collected`) | 0 | OK |

Count invariant violated: collected=1724, passed=1707, skipped=0, failed=17, errors=0, no_skips=True.

### Matrix part outcomes

| Part | Outcome | Status |
|---|---|---|
| suite-1 | failure | FAIL |
| suite-2 | failure | FAIL |
| suite-3 | failure | FAIL |
| heavy | success | OK |
| roundtrip | failure | FAIL |

Non-success parts: suite-1=failure, suite-2=failure, suite-3=failure, roundtrip=failure

### Heavy selection (excluded from full, run once in heavy)
```json
{
  "tests/test_book_process_integration.py": [
    "tests/test_book_process_integration.py::test_289_symbols_two_sweeps_across_lease_loss"
  ],
  "tests/test_cross_section_integration.py": "not applicable: matching test absent",
  "tests/test_cross_section_status_integration.py": [
    "tests/test_cross_section_status_integration.py::test_unaligned_realtime_materialized_equivalence_and_revision_lag",
    "tests/test_cross_section_status_integration.py::test_timescaledb_2172_watermark_contract"
  ],
  "tests/test_cvd_invalidation_integration.py": [
    "tests/test_cvd_invalidation_integration.py::test_day_boundary_raw_rollup_equivalence_revisions_and_race",
    "tests/test_cvd_invalidation_integration.py::test_one_late_trade_updates_600_followers_with_one_statement",
    "tests/test_cvd_invalidation_integration.py::test_generation_change_mid_update_keeps_marker_and_prefix_cas",
    "tests/test_cvd_invalidation_integration.py::test_migration_idempotence_utc_constraint_and_lossless_rollback",
    "tests/test_cvd_invalidation_integration.py::test_regenerating_old_day_cannot_starve_new_day"
  ]
}
```
