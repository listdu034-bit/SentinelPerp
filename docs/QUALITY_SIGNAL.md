# 数据质量 · Signal Terminal

> 以下为界面与缓存的历次交付记录。文中 CI 和部署状态对应当时的记录。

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


## 日志详情与小时缓存小修（2026-11-18，代码待 CI 验证）

完整性日志按检查类型显示实际单位、最多两个合约简称及总数；20 个示例明确
标注为至少 20 个。超时仅表示本轮无结论。成交补拉失败显示分钟与页数上限。
展开区以标签网格显示半开检查区间、本地及 UTC 时间、全部示例合约链接，
原始 JSON 默认折叠。普通事件原有文案保留，限流数追加在详情末尾。
系统状态的桌面来源列为 148px，数据库列名单行省略并提供完整 title。

API 的 `pipeline_hours` 作业每 5 分钟的 :40 预热，启动首次安排在下一个
:40（最多等待 60 秒），避开特征 tick 的开始数秒。使用独立事务咨询锁
420213，复用持锁数据库连接；每小时查询设保存点，某次超时后能继续。
预热与请求共用小时范围、finality 判定及 HOUR_SQL；仅处理已关闭且可缓存
的小时，缺缓存或 PTTL 小于 900000ms 时刷新，恰好 15 分钟时跳过。单条
查询 2 秒、整轮 30 秒；逐小时失败合并为一条 warning，并记录一条含
refreshed/skipped/failed/duration_seconds 的 info。小时 TTL 仍为 3600 秒。

请求的 4 秒预算内逐个保留已完成小时，剩余小时的 rows/provisional/non_valid
为 null，expected_rows 可独立已知；前端各档显示 —，质量页影响数保持未知。
旧的完整小时 JSON 仍可读取。任务书称降级响应原本不缓存，但基线实现无条件
写整体缓存，本次补齐 `not degraded` 判断；完整响应 TTL 仍为 30 秒。
判定阈值与其他响应规则不变。

补充单元测试和 CI 截图脚本覆盖预热、失败恢复、部分小时、日志展开及来源列。
本机按要求未运行测试、构建、npm、Docker，未访问生产。部署范围为 API 与
前端，无迁移，无需重启 collector。
