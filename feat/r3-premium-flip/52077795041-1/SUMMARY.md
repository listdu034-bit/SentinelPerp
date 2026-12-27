# Heavy tests results

Source: `feat/r3-premium-flip` @ `33edd5658a581f5e3c0b5b7b4fd5ed493c82b02c`
Run: https://github.com/listdu034-bit/SentinelPerp/actions/runs/52077795041/attempts/1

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

No junit was produced; setup or the test command did not finish.

### Collected test ID verification

FAIL: collected nodeid file not found: `/home/runner/work/SentinelPerp/SentinelPerp/ci-artifacts/backend/heavy/collected-nodeids.txt`

### Matrix part outcomes

| Part | Outcome | Status |
|---|---|---|
| suite-1 | failure | FAIL |
| suite-2 | failure | FAIL |
| suite-3 | failure | FAIL |
| heavy | failure | FAIL |
| roundtrip | failure | FAIL |

Non-success parts: suite-1=failure, suite-2=failure, suite-3=failure, heavy=failure, roundtrip=failure


## binance: cancelled

| Step | Outcome |
|---|---|
| checkout | success |
| python | success |
| prepare | success |
| dependencies | cancelled |
| start | skipped |
| initialize | skipped |
| suite | skipped |
| cleanup | success |
| summary | failure |
| upload | success |

### binance test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|

No junit was produced; setup or the test command did not finish.


## frontend: cancelled

| Step | Outcome |
|---|---|
| checkout | success |
| node | success |
| python | success |
| dependencies | cancelled |
| vitest | skipped |
| build | skipped |
| browser | skipped |
| screenshots | skipped |
| summary | failure |
| upload | success |

### frontend test results

| Report | Pass | Fail | Error | Skip |
|---|---:|---:|---:|---:|

No junit was produced; setup or the test command did not finish.


