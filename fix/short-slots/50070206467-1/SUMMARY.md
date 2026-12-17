# Heavy tests results

Source: `fix/short-slots` @ `c03ac307847a26d4effb4e30b05c925016d1faf2`
Run: https://github.com/listdu034-bit/SentinelPerp/actions/runs/50070206467/attempts/1

## backend: cancelled

| Step | Outcome |
|---|---|
| checkout | success |
| python | success |
| prepare | success |
| select | success |
| dependencies | success |
| trade_ingest_benchmark | success |
| start | cancelled |
| initialize | skipped |
| old_api | skipped |
| full | skipped |
| heavy | skipped |
| migrations | skipped |
| ruff_check | skipped |
| ruff_format | skipped |
| diff | skipped |
| cleanup | success |
| summary | failure |
| upload | success |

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
### backend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|

No junit was produced; setup or the test command did not finish.


## frontend: cancelled

| Step | Outcome |
|---|---|
| checkout | success |
| node | success |
| python | success |
| dependencies | success |
| vitest | cancelled |
| build | skipped |
| browser | skipped |
| screenshots | skipped |
| summary | failure |
| upload | success |
