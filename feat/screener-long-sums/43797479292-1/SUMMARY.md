# Heavy tests results

Source: `feat/screener-long-sums` @ `b3fd021a8761d9cc4b228d0a2d63ea0b2e18afec`
Run: https://github.com/listdu034-bit/SentinelPerp/actions/runs/43797479292/attempts/1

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
| heavy | success |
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
  "tests/test_cvd_invalidation_integration.py": "not applicable: module absent on checked-out branch"
}
```
### Migration round trips: not applicable (no added migrations)
### backend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/backend/full/junit.xml | 773 | 1 | 0 | 0 |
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
| browser | failure |
| screenshots | skipped |
| summary | success |
| upload | success |

### frontend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|
| ci-artifacts/frontend/vitest.xml | 145 | 0 | 0 | 3 |

- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reads seeded candles, quality charts and server-paginated logs through nginx`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reuses the real status cache and automatically refreshes it after 30 seconds`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > receives real market snapshots and subsequent pushes through nginx WebSocket upgrade`: No reason supplied



