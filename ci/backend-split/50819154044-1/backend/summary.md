### backend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/backend/heavy/heavy/junit.xml | 9 | 0 | 0 | 0 |
| ci-artifacts/backend/suite-1/suite-1/junit.xml | 597 | 0 | 0 | 0 |
| ci-artifacts/backend/suite-2/suite-2/junit.xml | 572 | 0 | 0 | 0 |
| ci-artifacts/backend/suite-3/suite-3/junit.xml | 613 | 0 | 0 | 0 |

### Collected test ID verification

| Check | Count | Status |
|---|---:|---|
| Collected | 1791 | OK |
| Executed (total) | 1791 | OK |
| Executed (unique) | 1791 | OK |
| Passed + Skipped | 1791 | OK |
| Duplicate executed IDs | 0 | OK |
| Missing (`collected - executed`) | 11 | FAIL |
| Unexpected (`executed - collected`) | 11 | FAIL |

Missing test IDs (`collected - executed`):
- `tests.test_analysis_rules::test_flow_or_of_ands[-3-5-100-VALID-TRIGGERED-/u4e0b/u8dcc/u4f46/u4e70/u65b9/u4e3b/u5bfc]`
- `tests.test_analysis_rules::test_flow_or_of_ands[3--5-100-VALID-TRIGGERED-/u4e0a/u6da8/u4f46/u5356/u65b9/u4e3b/u5bfc]`
- `tests.test_key_settings::test_invalid_key[sk-/u5bc6/u94a5-12345678]`
- `tests.test_key_settings::test_invalid_key[sk-secret/nkey]`
- `tests.test_long_short::test_timestamp_boundaries[1797862500001]`
- `tests.test_okx_account::test_failed_validation_leaves_slot_empty[auth-400-OKX /u62d2/u7edd/u4e86/u8fd9/u4e2a/u5bc6/u94a5/uff1aInvalid key]`
- `tests.test_okx_account::test_failed_validation_leaves_slot_empty[network-502-/u65e0/u6cd5/u8bfb/u53d6 OKX /u54cd/u5e94]`
- `tests.test_okx_account::test_failed_validation_leaves_slot_empty[withdraw-400-/u8fd9/u4e2a/u5bc6/u94a5/u5e26/u63d0/u73b0/u6743/u9650/uff0c/u4e0d/u80fd/u4fdd/u5b58/u3002]`
- `tests.test_okx_account::test_live_key_requires_permissions_and_bound_ip[config0-/u5b9e/u76d8/u5bc6/u94a5/u5fc5/u987b/u7ed1/u5b9a/u670d/u52a1/u5668/u51fa/u53e3 IP/uff0c/u8bf7/u5728 OKX /u7ed1/u5b9a/u540e/u91cd/u8bd5/u3002]`
- `tests.test_okx_account::test_live_key_requires_permissions_and_bound_ip[config1-/u8bfb/u4e0d/u5230/u8fd9/u4e2a/u5bc6/u94a5/u7684/u6743/u9650/uff0c/u65e0/u6cd5/u786e/u8ba4/u5b89/u5168/uff0c/u672a/u4fdd/u5b58/u3002]`
- `tests.test_okx_account::test_live_key_requires_permissions_and_bound_ip[config2-/u8bfb/u4e0d/u5230/u8fd9/u4e2a/u5bc6/u94a5/u7684/u6743/u9650/uff0c/u65e0/u6cd5/u786e/u8ba4/u5b89/u5168/uff0c/u672a/u4fdd/u5b58/u3002]`

Unexpected test IDs (`executed - collected`):
- `tests.test_analysis_rules::test_flow_or_of_ands[-3-5-100-VALID-TRIGGERED-\u4e0b\u8dcc\u4f46\u4e70\u65b9\u4e3b\u5bfc]`
- `tests.test_analysis_rules::test_flow_or_of_ands[3--5-100-VALID-TRIGGERED-\u4e0a\u6da8\u4f46\u5356\u65b9\u4e3b\u5bfc]`
- `tests.test_key_settings::test_invalid_key[sk-\u5bc6\u94a5-12345678]`
- `tests.test_key_settings::test_invalid_key[sk-secret\nkey]`
- `tests.test_long_short::test_timestamp_boundaries[1797862200001]`
- `tests.test_okx_account::test_failed_validation_leaves_slot_empty[auth-400-OKX \u62d2\u7edd\u4e86\u8fd9\u4e2a\u5bc6\u94a5\uff1aInvalid key]`
- `tests.test_okx_account::test_failed_validation_leaves_slot_empty[network-502-\u65e0\u6cd5\u8bfb\u53d6 OKX \u54cd\u5e94]`
- `tests.test_okx_account::test_failed_validation_leaves_slot_empty[withdraw-400-\u8fd9\u4e2a\u5bc6\u94a5\u5e26\u63d0\u73b0\u6743\u9650\uff0c\u4e0d\u80fd\u4fdd\u5b58\u3002]`
- `tests.test_okx_account::test_live_key_requires_permissions_and_bound_ip[config0-\u5b9e\u76d8\u5bc6\u94a5\u5fc5\u987b\u7ed1\u5b9a\u670d\u52a1\u5668\u51fa\u53e3 IP\uff0c\u8bf7\u5728 OKX \u7ed1\u5b9a\u540e\u91cd\u8bd5\u3002]`
- `tests.test_okx_account::test_live_key_requires_permissions_and_bound_ip[config1-\u8bfb\u4e0d\u5230\u8fd9\u4e2a\u5bc6\u94a5\u7684\u6743\u9650\uff0c\u65e0\u6cd5\u786e\u8ba4\u5b89\u5168\uff0c\u672a\u4fdd\u5b58\u3002]`
- `tests.test_okx_account::test_live_key_requires_permissions_and_bound_ip[config2-\u8bfb\u4e0d\u5230\u8fd9\u4e2a\u5bc6\u94a5\u7684\u6743\u9650\uff0c\u65e0\u6cd5\u786e\u8ba4\u5b89\u5168\uff0c\u672a\u4fdd\u5b58\u3002]`

### Matrix part outcomes

| Part | Outcome | Status |
|---|---|---|
| suite-1 | success | OK |
| suite-2 | success | OK |
| suite-3 | success | OK |
| heavy | success | OK |
| roundtrip | success | OK |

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
