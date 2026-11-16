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
