# Quality screenshot fixture provenance

Input: approved design-quality snapshot (2026-11-17 03:55:20 UTC), events.csv,
log.jsonl (recent events and integrity incidents), sym.txt, pipeline.json and gen.py.
No live API calls. Event counts/hour buckets and symbol unions come from CSV and
sym.txt; the latter supplies union counts, never sums of hourly counts. Logs retain
integrity records and are filtered/paged by the CI route just like the endpoint.

Integrity history is reconstructed only for quarter-hour runs evidenced by an
incident. Absent slots stay unrecorded. All eight checks are attempted by the run;
absent failures/errors within an evidenced run count as pass. Historical durations
are unknown (empty dictionaries); only the latest durations and four queue minute
measurements are supplied by gen.py. Run timestamps are aligned to the scheduler's
quarter-hour +10 seconds, and finished timestamps are illustrative (+36 seconds).
Scope timeouts stay at the incident's own slot; the renderer never overrides an
error to pass. Live queue fields match gen.py. Last two queue snapshots give
504 / 15 = 33.6 minutes/minute, not the generator's illustrative 350; ETA is computed.

User-confirmed deviations from the drawing: actual recorded run counts rather
than 96 assumed passes; real elapsed-time speed/ETA; no speed or ETA with fewer
than two snapshots; phone retains filters and the trade-silence explanation.
quality-overview-empty has runs=[], latest=null, events=null, degraded=true, while
retaining the known live queue. quality-pipeline is the design snapshot's pipeline,
separate from the existing status page fixture. The quality screenshot clock and
auth expiry use this snapshot's time. Three widths: 1440, 1024, 390.


2026-11-18 small fixes: the existing `quality-snapshot-5` missing-candles event
is also captured expanded, with labelled counts, half-open interval and contract
links; raw JSON remains closed. The screenshot runner checks for page overflow.
`pipeline-partial.json` derives from `pipeline.json`, retaining the first ten
completed hours and replacing the remaining counts with null, simulating a
bounded cold-hour build. CI captures this scenario at 1440, 1024 and 390, in
addition to the existing complete and unavailable scenarios. No local browser,
test or build was run for these fixture/script changes.
