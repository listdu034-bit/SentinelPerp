# Heavy tests results

Source: `feat/cycle-trade-research` @ `3f6b16ed950ebbb38d3c132672651e8fe2102600`
Run: https://github.com/listdu034-bit/SentinelPerp/actions/runs/49499771364/attempts/1

## backend: failure

| Step | Outcome |
|---|---|
| checkout | success |
| python | success |
| prepare | success |
| select | success |
| dependencies | success |
| trade_ingest_benchmark | success |
| start | success |
| initialize | success |
| old_api | success |
| full | failure |
| heavy | skipped |
| migrations | skipped |
| ruff_check | skipped |
| ruff_format | skipped |
| diff | skipped |
| cleanup | skipped |
| summary | skipped |
| upload | skipped |

Artifact unavailable; see job and download outcomes.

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
| ci-artifacts/frontend/vitest.xml | 565 | 0 | 0 | 3 |

- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reads seeded candles, quality charts and server-paginated logs through nginx`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > reuses the real status cache and automatically refreshes it after 30 seconds`: No reason supplied
- `src/live.integration.test.tsx.live frontend/nginx/FastAPI/TimescaleDB/Redis integration > receives real market snapshots and subsequent pushes through nginx WebSocket upgrade`: No reason supplied



