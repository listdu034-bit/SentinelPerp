# Heavy tests results

Source: `fix/cvd-invalidation` @ `4fed1947dc9d255244d586d6def1de7aeb183690`
Run: https://github.com/listdu034-bit/SentinelPerp/actions/runs/43797480464/attempts/1

## backend: failure

| Step | Outcome |
|---|---|
| checkout | success |
| python | success |
| prepare | success |
| select | success |
| dependencies | success |
| start | success |
| initialize | success |
| full | failure |
| heavy | failure |
| migrations | success |
| ruff_check | failure |
| ruff_format | failure |
| diff | success |
| cleanup | success |
| summary | failure |
| upload | success |

### Heavy selection (excluded from full, run once in heavy)
```json
{
  "tests/test_cross_section_integration.py": [
    "tests/test_cross_section_integration.py::test_289_symbols_72h_plans_latency_and_default_time"
  ],
  "tests/test_cross_section_status_integration.py": "not applicable: module absent on checked-out branch",
  "tests/test_cvd_invalidation_integration.py": [
    "tests/test_cvd_invalidation_integration.py::test_day_boundary_raw_rollup_equivalence_revisions_and_race",
    "tests/test_cvd_invalidation_integration.py::test_one_late_trade_updates_600_followers_with_one_statement",
    "tests/test_cvd_invalidation_integration.py::test_generation_change_mid_update_keeps_marker_and_prefix_cas",
    "tests/test_cvd_invalidation_integration.py::test_migration_idempotence_utc_constraint_and_lossless_rollback"
  ]
}
```
### backend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/backend/full/junit.xml | 785 | 1 | 0 | 0 |
| ci-artifacts/backend/heavy/junit.xml | 4 | 2 | 0 | 0 |


## frontend: failure

| Step | Outcome |
|---|---|
| checkout | success |
| node | success |
| python | success |
| dependencies | success |
| vitest | success |
| build | success |
| browser | failure |
| screenshots | skipped |
| summary | success |
| upload | success |

### frontend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/frontend/vitest.xml | 132 | 0 | 0 | 3 |

- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reads seeded candles, quality charts and server-paginated logs through nginx`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reuses the real status cache and automatically refreshes it after 30 seconds`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > receives real market snapshots and subsequent pushes through nginx WebSocket upgrade`: No reason supplied



