# Heavy tests results

Source: `feat/program-reports-wiring` @ `bc30c143c89d95525daf09480e22b73c071c4525`
Run: https://github.com/listdu034-bit/SentinelPerp/actions/runs/52526596522/attempts/1

## backend: failure

| Step | Outcome |
|---|---|
| checkout | success |
| python | success |
| download_suite_1 | success |
| download_suite_2 | success |
| download_suite_3 | success |
| download_heavy | success |
| download_roundtrip | success |
| verify_and_merge | failure |
| part_summaries | success |
| check_matrix_result | failure |
| upload | success |

### backend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/backend/heavy/heavy/junit.xml | 9 | 0 | 0 | 0 |
| ci-artifacts/backend/suite-1/suite-1/junit.xml | 519 | 3 | 0 | 0 |
| ci-artifacts/backend/suite-2/suite-2/junit.xml | 711 | 4 | 0 | 0 |
| ci-artifacts/backend/suite-3/suite-3/junit.xml | 523 | 1 | 0 | 0 |

### Collected test ID verification

| Check | Count | Status |
|---|---:|---|
| Collected | 1770 | OK |
| Executed (total) | 1770 | OK |
| Executed (unique) | 1770 | OK |
| Passed + Skipped | 1762 | FAIL |
| Duplicate executed IDs | 0 | OK |
| Missing (`collected - executed`) | 0 | OK |
| Unexpected (`executed - collected`) | 0 | OK |

Count invariant violated: collected=1770, passed=1762, skipped=0, failed=8, errors=0, no_skips=True.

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
| ci-artifacts/binance/tests/junit.xml | 120 | 0 | 0 | 0 |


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
| ci-artifacts/frontend/vitest.xml | 332 | 0 | 0 | 3 |

- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reads seeded candles, quality charts and server-paginated logs through nginx`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reuses the real status cache and automatically refreshes it after 30 seconds`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > receives real market snapshots and subsequent pushes through nginx WebSocket upgrade`: No reason supplied



