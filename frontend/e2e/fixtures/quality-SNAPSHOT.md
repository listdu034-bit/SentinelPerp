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
error to pass. Live queue fields match gen.py. Queue speed and ETA have been removed; the
queue panel now shows live wait and historical snapshot waits instead.

User-confirmed deviations from the drawing: actual recorded run counts rather
than 96 assumed passes; snapshot-based queue wait rather than speed/ETA; phone retains filters and the trade-silence explanation.
quality-overview-empty has runs=[], latest=null, events=null, degraded=true, and an explicitly empty live queue (feature, basis and CVD all zero). quality-pipeline is the design snapshot's pipeline,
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

2026-11-22 queue-panel redesign: `quality-queue-bursts.json` preserves the supplied
11-22 minute-count shape (141 / 1 / 0 / 12 / 0 / 229); waits of 1, 0 and 9 minutes
are illustrative, not additional production observations. This shared unit/page
fixture verifies that bursts alone never produce an amber warning. In the design
screenshot fixture the 03:30 snapshot is deliberately changed to a one-minute
wait with no oldest_invalidation failure, so the strip contains a neutral bar
beside the other warning bars; this is a UI scenario, not an amended incident
record. The live headline and latest failure retain the original warning state.
The empty screenshot fixture now uses a known empty live queue and no historical
runs, showing 无积压 and unknown historical statistics. Existing screenshot paths
in ci/screenshots.mjs still cover quality and quality-empty at 1440 and 390 (also
1024), with the existing expanded-page overflow check. No screenshot script or
backend/API changes were needed. Bars use 96 shrinking grid tracks with 1px gaps,
full-height tooltip targets, square-root heights, and Signal colour tokens.

Tests (written only, not run locally): quality.test.ts covers missing/null queue
slots, known zeros, maximum wait/time, attempted/failing checks, strict >15 minute
warnings, unknown timestamps, the 96-slot window and latest snapshot selection.
Quality.test.tsx covers live/historical wait and warn classes, neutral bursts at
1440/390, square-root heights, empty/unavailable queues, and preserves recent-lane
and basis/CVD display coverage. CI must run these tests and screenshot checks.
