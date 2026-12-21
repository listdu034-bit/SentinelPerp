# Heavy tests results

Source: `ci/backend-split` @ `74e3bb208188923f19b946107521ad74a75b8990`
Run: https://github.com/listdu034-bit/SentinelPerp/actions/runs/50821561526/attempts/1

## backend: failure

| Step | Outcome |
|---|---|
| checkout | success |
| python | success |
| dependencies | success |
| download_suite_1 | success |
| download_suite_2 | success |
| download_suite_3 | success |
| download_heavy | success |
| download_roundtrip | success |
| collect_ids | success |
| verify_and_merge | failure |
| part_summaries | success |
| check_matrix_result | failure |
| upload | success |

### backend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/backend/heavy/heavy/junit.xml | 9 | 0 | 0 | 0 |
| ci-artifacts/backend/suite-1/suite-1/junit.xml | 597 | 0 | 0 | 0 |

### Collected test ID verification

| Check | Count | Status |
|---|---:|---|
| Collected | 1791 | OK |
| Executed (total) | 606 | FAIL |
| Executed (unique) | 606 | FAIL |
| Passed + Skipped | 606 | FAIL |
| Duplicate executed IDs | 0 | OK |
| Missing (`collected - executed`) | 1188 | FAIL |
| Unexpected (`executed - collected`) | 3 | FAIL |

Missing test IDs (`collected - executed`):
- `tests.test_analysis_rules::test_all_conditions_obey_validity_contract`
- `tests.test_analysis_rules::test_crowding_kleene[updates0-TRIGGERED]`
- `tests.test_analysis_rules::test_crowding_kleene[updates1-NOT_TRIGGERED]`
- `tests.test_analysis_rules::test_crowding_kleene[updates2-NOT_TRIGGERED]`
- `tests.test_analysis_rules::test_crowding_kleene[updates3-NOT_TRIGGERED]`
- `tests.test_analysis_rules::test_crowding_kleene[updates4-INSUFFICIENT]`
- `tests.test_analysis_rules::test_crowding_kleene[updates5-NOT_TRIGGERED]`
- `tests.test_analysis_rules::test_crowding_kleene[updates6-INSUFFICIENT]`
- `tests.test_analysis_rules::test_flow_or_of_ands[-3-4.999-100-VALID-NOT_TRIGGERED-None]`
- `tests.test_analysis_rules::test_flow_or_of_ands[-3-5-100-VALID-TRIGGERED-/u4e0b/u8dcc/u4f46/u4e70/u65b9/u4e3b/u5bfc]`
- `tests.test_analysis_rules::test_flow_or_of_ands[0-None-None-MISSING-NOT_TRIGGERED-None]`
- `tests.test_analysis_rules::test_flow_or_of_ands[2.999--5-100-VALID-NOT_TRIGGERED-None]`
- `tests.test_analysis_rules::test_flow_or_of_ands[3--10-100-STALE-INSUFFICIENT-None]`
- `tests.test_analysis_rules::test_flow_or_of_ands[3--4.999-100-VALID-NOT_TRIGGERED-None]`
- `tests.test_analysis_rules::test_flow_or_of_ands[3--5-100-VALID-TRIGGERED-/u4e0a/u6da8/u4f46/u5356/u65b9/u4e3b/u5bfc]`
- `tests.test_analysis_rules::test_flow_or_of_ands[3-0-0-VALID-NOT_TRIGGERED-None]`
- `tests.test_analysis_rules::test_flow_or_of_ands[3-None-0-MISSING-INSUFFICIENT-None]`
- `tests.test_analysis_rules::test_flow_or_of_ands[3-None-0-ZERO-NOT_TRIGGERED-None]`
- `tests.test_analysis_rules::test_flow_or_of_ands[3-None-None-INCOMPLETE-INSUFFICIENT-None]`
- `tests.test_analysis_rules::test_one_hour_band_and_unknown_do_not_affect_main_verdict`
- ... and 1168 more

Unexpected test IDs (`executed - collected`):
- `tests.test_key_settings::test_invalid_key[sk-\u5bc6\u94a5-12345678]`
- `tests.test_key_settings::test_invalid_key[sk-secret\nkey]`
- `tests.test_long_short::test_timestamp_boundaries[1797863100001]`

Count invariant violated: collected=1791, passed=606, skipped=0, failed=0, errors=0, no_skips=True.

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


## binance: success

| Step | Outcome |
|---|---|
| checkout | success |
| python | success |
| prepare | success |
| dependencies | success |
| start | success |
| initialize | success |
| suite | success |
| cleanup | success |
| summary | success |
| upload | success |

### binance test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/binance/tests/junit.xml | 94 | 0 | 0 | 0 |


## frontend: success

| Step | Outcome |
|---|---|
| checkout | success |
| node | success |
| python | success |
| dependencies | success |
| vitest | success |
| build | success |
| browser | success |
| screenshots | success |
| summary | success |
| upload | success |

### frontend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/frontend/vitest.xml | 430 | 0 | 0 | 3 |

- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reads seeded candles, quality charts and server-paginated logs through nginx`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reuses the real status cache and automatically refreshes it after 30 seconds`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > receives real market snapshots and subsequent pushes through nginx WebSocket upgrade`: No reason supplied



