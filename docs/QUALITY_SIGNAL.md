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

## 完整性检查成本（2026-11-18）

`outside_crypto_scope` 在每张源表的有界时间范围内先 DISTINCT symbol，再在
`OFFSET 0` 计划围栏外应用目录 ANY。普通子查询不能阻止谓词下推，否则仍会
对约 150 万逐笔成交逐行比较约 290 项目录。表列表（含清算）、UNION ALL、
(table,symbol) 对计数及最多 20 个不同示例合约保持不变。

`INTEGRITY_TRADE_GAP_BAND_MINUTES` 默认 30，允许整数 15–240；检查区间改为
`[repair_start-band, repair_start)`，repair_start 仍是 `now_minute-2h02m`。
任务每 15 分钟运行，默认 30 分钟窗口让每分钟检查两次，能覆盖单次跳过或
失败。`INTEGRITY_LOOKBACK_HOURS`、其他检查、first_trade floors 和修复边界
guard 都不变；incident 的 start/end 直接记录实际区间。

任务书所附生产测量（2026-11-18，非本机复测）：逐行 ANY 的 trades 查询超过
25 秒被取消；普通 DISTINCT 子查询下推后为 14.5 秒，OFFSET 0 围栏后为 33ms
（150 万行探测，非整轮检查耗时）。原 trade-gap 检查 p50 11.5 秒、最大 19.8
秒，接近 20 秒期限；冷缓存成交聚合的 2 小时区间为 6.4 秒，30 分钟区间为
1.0 秒。不同区间的测量用于说明扫描成本，不是本次重新测得的结果。

读者审计：quality overview 将完整性结果按原样读入 run history，其事件聚合
排除 integrity；前端成交缺口行的“发现 N”为该带内失败分钟数，“N 次发现”
为失败轮次，未按两小时换算。`completeness` 的同名采集事件为独立修复失败提示，不读取该
integrity count。前端“2 小时前的分钟”仍然正确，保留。旧采集延迟文档的
“2–4 小时带”说明已同步更新。本次只需部署 API，无迁移、无需重启 collector；
测试代码交给 CI，本机未运行测试、构建、npm 或 Docker，未访问生产。
