# ±10bps 深度与 OBI

使用 calculator 原本选中的同一行盘口，不查询其他行或其他价格带。
买/卖侧 USD 深度 = 对应 `*_qty_px_10bps` × 合约大小。
`obi_10bps=(bid−ask)/(bid+ask)`，范围 [-1,1]。
NUMERIC 和合约大小先转 Decimal，乘法、求和和比例均在 Decimal 中完成，
只在写入 DOUBLE PRECISION 特征前转 float，避免先转 float 丢失微小不平衡。
源数字对齐后的精度预算保证乘积、加减精确，比例计算至少 50 位。

按下表顺序取第一个匹配的状态：

| 状态 | 条件 | 两侧 USD 深度 | OBI |
| --- | --- | --- | --- |
| MISSING | book_status=MISSING | NULL | NULL |
| STALE | book_status=STALE | NULL | NULL |
| NO_BAND | depth_source 为 NULL（旧行或 WS） | NULL | NULL |
| INVALID | depth_source 已设置，但 mid 为 NULL | NULL | NULL |
| UNCOVERED | 任一侧 10bps 总和为 NULL | NULL | NULL |
| ZERO | 两侧总和均严格为 0 | 0、0 | NULL |
| VALID | 其他情况 | 实际值 | 实际值 |

已穷尽的侧只要有真实总和就可用；不要求 covered_bps 非 NULL。
单侧 0、另侧正数仍 VALID，对应 OBI=−1 或 +1。
状态 NULL 只表示该特征行在本步骤之前计算，不能解释成任何一种新状态。

既有 book_status、top10 深度、obi、spread_bps 和它们的 STALE 行为不变。
coverage、quality、source_flags、age_seconds 不变，新状态不增加数据源。
不新增 ±5/25bps 特征，不做历史回填，不新增失效队列。
审计用相同 calculator 重算四列，并将它们归入 book 证据集合。

## 写入和 final 的边界

盘口源时间限制为 <=C，HTTP 轮次最晚在 C+5s 结束，特征在 C+6m 之后标记
final，但代码没有保证盘口提交一定早于 final：publish_rest_book 等待 writer 入队后便返回，
后台 finish 等待 durability；HTTP 截止不会取消已入队的写入。
队列积压、锁等待或慢存储可让盘口晚于特征 final 提交。

现有 TimescaleClient.insert_batch 在盘口 INSERT 的同一事务内调用通用
invalidate；迟到盘口按原有 orderbook_snapshots 两分钟依赖范围入队，
现有 runtime 后续重算。它不是即时同步屏障，final 也不是不可变承诺。
本任务沿用此机制，没有新增队列、修改截止时间或补历史。
绕过 writer 的直接 SQL 写入不享有该失效保护。

## 升级与回滚

旧 API 使用 SELECT * 且模型 extra=forbid，即使新列为 NULL 也拒绝响应。
必须先停止旧 API 和 feature writer，再执行
`scripts/migrate_obi_10bps_feature.sql`，然后启动新版 API / writer。
四列均 nullable、无默认值，迁移 metadata-only、幂等，事务内 lock_timeout=2s。
锁超时需回滚后择时重试；不可让旧 API 跨新 schema 服务。

回滚：停止新版 API / writer，执行 `scripts/rollback_obi_10bps_feature.sql`，
再启动旧代码。只删除四个新增特征列，不删除原始盘口带数据。
init_db.sql 与 migrate_m2.sql 包含新结构。

临时栈真实特征路由进程测得停机约 2.40s（含停旧进程和新版启动），
其中 DDL 约 0.036s。仅启动 API 路由与数据库连接，不启动 M2 后台任务；
这是本机合成测试值，不代表完整生产服务的启动时间。
压缩 chunk 迁移及 API 证据见 `data/obi-10bps-feature/migration.json`。
