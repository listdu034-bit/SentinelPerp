# Heavy tests results

Source: `feat/cross-section-2` @ `6665305119d525470c5fb27f909144109ec0b056`
Run: https://github.com/listdu034-bit/SentinelPerp/actions/runs/43802870031/attempts/1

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
| old_api | success |
| full | success |
| heavy | success |
| migrations | success |
| ruff_check | success |
| ruff_format | failure |
| diff | success |
| cleanup | success |
| summary | success |
| upload | success |

### Heavy selection (excluded from full, run once in heavy)
```json
{
  "tests/test_cross_section_integration.py": [
    "tests/test_cross_section_integration.py::test_289_symbols_72h_plans_latency_and_default_time"
  ],
  "tests/test_cross_section_status_integration.py": [
    "tests/test_cross_section_status_integration.py::test_unaligned_realtime_materialized_equivalence_and_revision_lag",
    "tests/test_cross_section_status_integration.py::test_timescaledb_2172_watermark_contract"
  ],
  "tests/test_cvd_invalidation_integration.py": "not applicable: module absent on checked-out branch"
}
```
### backend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/backend/full/junit.xml | 782 | 0 | 0 | 0 |
| ci-artifacts/backend/heavy/junit.xml | 3 | 0 | 0 | 0 |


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
| ci-artifacts/frontend/vitest.xml | 132 | 0 | 0 | 3 |

- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reads seeded candles, quality charts and server-paginated logs through nginx`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reuses the real status cache and automatically refreshes it after 30 seconds`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > receives real market snapshots and subsequent pushes through nginx WebSocket upgrade`: No reason supplied



