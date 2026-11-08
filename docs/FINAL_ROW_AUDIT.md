# Manual final-row audit

`python -m backend.features.audit` compares final rows with fresh source snapshots.
It starts no collector, scheduler, Redis client or exchange client. It loads no
application `.env`. Supply `AUDIT_DATABASE_URL` explicitly, preferably for a
SELECT-only database role, plus an **offline** JSON object mapping symbol IDs to
positive contract sizes. The database does not persist this instrument metadata;
the mapping must match the sizes used by the feature runtime. Do not infer sizes
from the stored features being audited. No OKX discovery is performed by the audit.

For a later operator-authorized export, run
`python -m scripts.dump_contract_sizes --output /tmp/contract-sizes.json`.
This separate script makes exactly one public SWAP instruments request, parses
with CCXT and uses InstrumentDiscovery's real filter and the runtime's
contractSize mapping. It does not use load_markets' usual currency/multi-market
requests, DB, Redis or feeds. During development the endpoint was mocked only.

```sh
AUDIT_DATABASE_URL='<read-only DSN>' nice -n 15 python -m backend.features.audit \
  --contract-sizes /path/to/contract-sizes.json \
  --sample 100 --seed 20261108 --max-seconds 60 --pause 0.1 \
  --statement-timeout 2 --output audit.json
```

This is an operator-run command, not a scheduled job. No production command was
run during development. JSON goes to `--output` or stdout; a short summary goes
to stderr. `--symbols BTC-USDT-SWAP,ETH-USDT-SWAP` optionally restricts scope.
`--since` / `--until` take timezone-aware ISO timestamps and define `[since,until)`.
Defaults are a 24-hour window ending 30 minutes before the run starts.

The effective start is clamped to seven days minus one hour. It is further
restricted when necessary to retain the full nine-hour funding lookback and the
UTC-day CVD prefix. Entire source dependency windows must remain inside raw
retention, even if old chunks happen to still exist. The effective window is
included in the report; older rows are never compared as if their sources were
missing. No retention or policy configuration is changed.

## Reads, sampling and budgets

One connection is used sequentially. Every transaction is repeatable-read and
READ ONLY, including candidate selection, stored-row reading, recomputation,
invalidation checks and evidence collection. Each transaction has a local
`statement_timeout`; the CLI also sets default_transaction_read_only on connection
creation. No table, including quality_logs, is written. The read calculator has
no wall-clock access and the existing writer still sets finality after reading,
using the original clock rule. The auditor derives finality from its explicit run
time. Readiness is refreshed per row inside its snapshot rather than reused
across rows.

Python generates unique minute keys from a seeded, lazy shuffled set of
`(symbol, UTC hour)` strata, without enumerating database rows. Symbols come only
from `--symbols` or the offline contract-size mapping. Each stratum supplies one
random minute before a second round. A lazy Fisher-Yates permutation avoids
allocating the full symbol/hour cross-product. Each draw performs one indexed
`WHERE time=$1 AND symbol=$2` fetch, including pending checks. There is no window
count, window sort or window-wide pending check.

Skips describe sampled keys only: missing_contract_size (before DB access),
row_absent, not_final, feature_pending, basis_pending. An individual row SQL timeout
adds row_timeout and the next key is tried. Keys are drawn until `--sample` rows
are checked, the available minute space is exhausted, or min(sample*20, 200000)
unique draws have been used. The seed, actual drawn keys, draw limit and Python
selection time are reported. Reproducibility requires the same symbol list,
effective window and dataset; the default moving window should be replaced with
explicit timestamps when repeating a run.

`--max-seconds` bounds selection, SQL, formulas and pauses. Connection setup has
its own bounded timeout (at most ten seconds). Budget cancellation rolls back the
current row transaction and reports only completed rows. Statement timeouts skip
an individual row or evidence source, never end the run. The small synchronous
formula/selection sections yield to cancellation at the next await. `--pause`
applies between completed rows; the checked sample is capped at 10,000 rows.

## Comparison and evidence

Every MarketFeature1Min field is compared except revision_count: it is a write
counter, not a source-derived value, and a normal recompute increments it.
Numbers use relative tolerance 1e-9 with absolute floor 1e-8, matching the volume
check constants. Exact zero remains distinct from a nonzero number, including
numbers within that floor. NULL, zero, status strings, timestamps and booleans
retain their meanings; status changes are never hidden by numeric tolerance.
All differences retain their columns, stored/recomputed values and row keys.
Column summaries cap examples at five; the per-row differences retain every
checked difference.

For each changed row, evidence is collected only for sources on which changed
columns depend. With unchanged coverage, a quality-only change needs only the
quality-log source. Trade evidence covers the minute itself; only a changed cvd
requests the UTC-day prefix. Each source runs inside its own savepoint and
statement timeout. A timed-out source records evidence_timeout; other sources
and subsequent rows still run. Timeout-only evidence is classified unknown.

Each source query counts late receipts/commits, reports min/max event time and
the latest receipt, then separately retrieves up to five examples in index time
order. JSON conversion is outside the LIMIT-5 subquery, never over the full scan.
The latest_commit field is the latest commit among those examples, not the entire
scan. The source's window (minute/day/lookback) is included in the report.
`causes` counts rows once per evidenced source class; multiple candidates can
apply. Late means after scheduled `C+6m`, not proof of the exact historical
transaction ordering or a missing invalidation.

Insertion timestamps are **not persisted** in these schemas. The tool reads
`track_commit_timestamp` and uses `pg_xact_commit_timestamp(xmin)` only when it is
already enabled. It never enables it. Tracking disabled, expired commit history,
frozen tuples or compression can make insertion evidence unavailable. In
particular a late long/short insert with an old receipt, and a quality log whose
event time is inside M, cannot be proved late from receipt time alone. The report
then uses `unknown`, rather than inventing a timestamp or asserting a cause.
There is no persisted actual finalization timestamp either: C+6m is the scheduled
threshold, not proof of when a recovered row was first finalized. Removed source
rows, rollup-only changes and other unobservable history can also remain unknown.
This audit diagnoses differences; it does not fix them or enqueue invalidations.

`db_seconds` measures client SQL await time including transport, not server CPU.
Transaction control/formulas are excluded. An identical checked row uses 14
queries; differing rows add only relevant sources' timeout setup, scalar
aggregate, optional LIMIT-5 examples and timeout restore queries. Setup uses two
queries, and sampled absent/pending keys are counted in total queries.
`selection_seconds` measures Python key generation only; key-fetch SQL is included
in db_seconds. Original small-fixture measurements are historical; production
scale evidence/selection measurements and plans are now in
`data/final-row-audit-review1/REPORT.md`.
