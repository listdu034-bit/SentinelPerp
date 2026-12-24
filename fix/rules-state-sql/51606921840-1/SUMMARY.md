# Heavy tests results

Source: `fix/rules-state-sql` @ `7cb78478ddebbb9b36c51d76bd9d2589121da759`
Run: https://github.com/listdu034-bit/SentinelPerp/actions/runs/51606921840/attempts/1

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
| ci-artifacts/backend/suite-2/suite-2/junit.xml | 575 | 0 | 0 | 0 |
| ci-artifacts/backend/suite-3/suite-3/junit.xml | 505 | 0 | 0 | 0 |

### Collected test ID verification

| Check | Count | Status |
|---|---:|---|
| Collected | 1666 | OK |
| Executed (total) | 1089 | FAIL |
| Executed (unique) | 1089 | FAIL |
| Passed + Skipped | 1089 | FAIL |
| Duplicate executed IDs | 0 | OK |
| Missing (`collected - executed`) | 577 | FAIL |
| Unexpected (`executed - collected`) | 0 | OK |

Missing test IDs (`collected - executed`):
- `tests.test_api_logging::test_api_startup_logs_integrity_info_access_and_errors`
- `tests.test_auth_startup::test_production_startup_initializes_auth_and_login`
- `tests.test_backfill_basis_obi_integration::test_basis_batch_parity_dry_run_guards_and_idempotence`
- `tests.test_backfill_basis_obi_integration::test_concurrent_live_winner_is_never_overwritten`
- `tests.test_backfill_basis_obi_integration::test_held_lock_retries_three_times_then_rolls_back_whole_batch`
- `tests.test_backfill_basis_obi_integration::test_later_obi_dry_run_reports_populated_rows_identical`
- `tests.test_backfill_basis_obi_integration::test_obi_matches_live_selection_and_leaves_earlier_rows_unassessed`
- `tests.test_backfill_feature_hourly::test_arguments_default_to_dry_run_and_reject_partial_hours`
- `tests.test_backfill_feature_hourly::test_ci_does_not_execute_the_feature_hourly_backfill`
- `tests.test_backfill_feature_hourly::test_dry_run_writes_nothing_and_apply_is_idempotent`
- `tests.test_backfill_feature_hourly::test_start_and_end_limit_the_chunks`
- `tests.test_backfill_feature_hourly::test_window_stops_at_the_current_hour_and_chunks_by_utc_day`
- `tests.test_basis_migration::test_basis_ddl_online_compressed_metadata_rollback_and_old_api`
- `tests.test_bn_features_loader::test_compute_and_store_minute_explicit_final_flag`
- `tests.test_bn_features_loader::test_extra_columns_and_upsert_sql_exclude_okx_columns`
- `tests.test_bn_features_loader::test_floor_minute_and_ceil_minute`
- `tests.test_bn_features_loader::test_liquidation_side_convention_sell_is_long_buy_is_short`
- `tests.test_bn_features_loader::test_load_minute_selects_and_returns_tier_since`
- `tests.test_bn_features_loader::test_load_minute_validation_and_upsert_empty`
- `tests.test_bn_features_loader::test_okx_default_calculate_features_bit_identical_and_ls_max_age`
- ... and 557 more

Count invariant violated: collected=1666, passed=1089, skipped=0, failed=0, errors=0, no_skips=True.

### Matrix part outcomes

| Part | Outcome | Status |
|---|---|---|
| suite-1 | failure | FAIL |
| suite-2 | failure | FAIL |
| suite-3 | success | OK |
| heavy | success | OK |
| roundtrip | failure | FAIL |

Non-success parts: suite-1=failure, suite-2=failure, roundtrip=failure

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
| ci-artifacts/binance/tests/junit.xml | 98 | 0 | 0 | 0 |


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
| ci-artifacts/frontend/vitest.xml | 335 | 0 | 0 | 3 |

- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reads seeded candles, quality charts and server-paginated logs through nginx`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reuses the real status cache and automatically refreshes it after 30 seconds`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > receives real market snapshots and subsequent pushes through nginx WebSocket upgrade`: No reason supplied



