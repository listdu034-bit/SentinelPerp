# Heavy tests results

Source: `feat/screener-long-sums` @ `032970615cfb1e9acc43de3d27c99b5c23a9cba4`
Run: https://github.com/listdu034-bit/SentinelPerp/actions/runs/43800622533/attempts/1

## backend: success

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
| ruff_format | success |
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
  "tests/test_cross_section_status_integration.py": "not applicable: module absent on checked-out branch",
  "tests/test_cvd_invalidation_integration.py": "not applicable: module absent on checked-out branch"
}
```
### Migration round trips: not applicable (no added migrations)
### backend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/backend/full/junit.xml | 774 | 0 | 0 | 0 |
| ci-artifacts/backend/heavy/junit.xml | 1 | 0 | 0 | 0 |


## frontend: failure

| Step | Outcome |
|---|---|
| checkout | success |
| node | success |
| python | success |
| dependencies | success |
| vitest | success |
| build | success |
| browser | success |
| screenshots | failure |
| summary | success |
| upload | success |

### frontend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/frontend/vitest.xml | 145 | 0 | 0 | 3 |

- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reads seeded candles, quality charts and server-paginated logs through nginx`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reuses the real status cache and automatically refreshes it after 30 seconds`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > receives real market snapshots and subsequent pushes through nginx WebSocket upgrade`: No reason supplied



