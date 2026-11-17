# 数据质量 · Signal Terminal

`/quality` prioritizes integrity checks and pending recomputation; collector events
are context, paired with the status pipeline's 24-hour final non-valid row counts.
The page owns its h1; no Ant Design components or charts remain on this page.

After each completed integrity run the API runtime appends a JSON record to Redis
`integrity:runs`, trimming to 96. Redis write errors are isolated from the job.
Queue snapshots use three bounded aggregate statements. Redis is not persistent:
a restart means empty history, not 96 successful checks. Unrecorded slots are grey.

`GET /api/v1/quality/overview` uses authenticated v1 routing, a 30-second whole
response cache, 90,000-second finished-hour caches and a four-second build budget.
Each hourly aggregate and queue statement has a one-second SQL timeout; overview
pool acquisition uses the short timeout. Current hour is always recomputed.
Hour symbol sets are unioned across the window. Parts that time out remain null,
with degraded=true, and completed hourly cache entries survive for later requests.
No database migrations or new external requests are required.

Logs retain their backward compatible endpoint, adding data_type and
hide_trade_silence (default false). This page defaults the latter to true and always
bounds logs to the last 24 hours with server-side page size 20. Contract input is
debounced. Phone pages accumulate on “加载更多”, resetting on filter changes.
Times are local. Unknown parts display — or unavailable text, never fabricated zero.

Queue velocity uses the last two available run snapshots and their real elapsed
minutes; ETA uses the live pending minutes. With fewer than two snapshots, both
are —. With two snapshots and nonpositive velocity, ETA is “未在减少”. Trade silence
is muted and explained even in phone cards. Final-impact counts are unavailable
when the pipeline query or mapped hourly source counts are unavailable.

Tests added for runtime observation, caches/partial timeouts, SQL filters, pure
presentation rules, responsive panels and logs. CI screenshot fixtures and their
provenance are in frontend/e2e/fixtures/quality-SNAPSHOT.md; screenshots include
both design and empty-history/events-unavailable scenarios at 1440/1024/390.
Per host restriction, tests, builds, npm and Docker were **not run locally**.
