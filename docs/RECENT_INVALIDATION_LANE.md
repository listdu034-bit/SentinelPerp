# 一分钟特征：近期失效优先与耗尽成交修复分钟

> 以下为近期失效机制的原交付记录。文中 CI 和部署状态对应当时的记录。

代码已实现，未在本机执行测试或迁移，未部署；CI 验证与部署由用户安排。
本次没有访问生产、OKX、Docker、数据库或 Redis。

## 依赖审计与近期优先的正确性

审计入口是 `MarketFeatureCalculator.calculate -> read_feature -> calculate_features`
及其 `read_book_source` / 基差读取辅助函数，覆盖持久化一分钟行的全部公式。
未发现读取其他 `market_features_1m` 行的数值来生成当前一分钟行。

- 蜡烛/波动率读当前及此前 59 分钟原始 K 线；成交与清算读当前分钟源表。
- OI、资金费率、盘口、多空比使用有界源表 lookback；基差读同分钟 mark/index K 线。
- CVD 从原始成交或 `trade_notional_1m` 的 UTC 当日累计计算，不把已存 CVD/delta
  当成前缀。独立 CVD 队列保持原来的处理阶段与代际围栏。
- 对 `market_features_1m` 的交集、存在性、待计算分钟、CVD 输出目标及本行 revision
  读取仅决定工作集合或本行版本，不是其他分钟特征数值的输入。
- 按读计算的 rolling/cross-section 会读取多分钟特征，但不会回写一分钟特征，
  不在上述生成依赖链中。

因此在同一原始源快照下，先算近期或先算历史不改变一分钟特征值。并发源修订
仍由事务、失效标记及 generation CAS 保留，不能把源本身变化误认为顺序依赖。
单测约束 source reader 不读取特征表；两条 lane 的合并、围栏、ack 共用实现。

## 两条队列

新增 `feature_invalidations_recent` 用 `LIKE ... INCLUDING ALL` 复制原表列、默认值、
约束与索引；原表和 symbol 主键不变。`FEATURE_INVALIDATION_RECENT_HOURS` 默认 6，
正整数。源插入后取新的 UTC 墙钟，B=floor_minute(now)-hours；完整闭区间在 B
分开，历史止于 B-1m，近期始于 B。每张表最多一条 bulk upsert，同一源事务中
按历史→近期顺序执行；每条都与已有特征分钟求交，不创建采集起点之前的行。

feature tick 保持原有 CVD 阶段和近期补洞/正常 now-2/定稿工作，然后基差队列、
近期 lane、startup holes、历史 lane。两 lane 都按 first_minute,symbol 排序，
保持 60 分钟 chunk、截断前缀及仅确认已完成 required 集合的规则。
ack 表名只允许这两张表；summary 的 dirty_recent_rows / dirty_history_rows
统计各 lane 新加入本 tick 工作集的分钟数，去重键不重复计数。

integrity 的 oldest_invalidation 与最早标记、audit 的 feature_pending、质量队列
快照都覆盖两表。feature.symbols 对 symbol 去重，minutes 求两条队列区间长度
总和（跨 lane 重复范围可能重复计入待处理工作量）；保留原有 oldest 字段，增加
可选 recent={symbols,minutes,oldest_minute}。旧 Redis run 未包含 recent 时仍可
验证。质量页仅增加“近 6 小时（优先）”一行；字段缺失为 —。

## 部署与一次性 split

顺序必须是：

1. 执行 `scripts/migrate_feature_invalidation_recent.sql`（additive）。
2. 部署 API，确保旧 worker 已退出。
3. 部署并重启 collector，确保写入方均使用新的分 lane 逻辑。
4. 手动执行 `psql -v ON_ERROR_STOP=1 -v recent_hours=6 -f scripts/split_feature_invalidations.sql`。

API、collector 的 hours 与手工脚本 recent_hours 应一致；连接参数由运维显式
指定到目标库。此处仅记录命令，未执行。fresh init_db 镜像包含新表。CI 的通用
migrate/rollback/remigrate 会自动发现同名迁移对，不在启动时自动 split。

split 在单个事务中用 psql 变量固定 B；先锁定候选历史行，再复制/合并近期尾段，
保留 pending_since 年龄，最后裁剪 last 或删除全近期行。锁定的候选 symbol 集
固定在临时表，防止复制与裁剪处理不同的行。数据迁移重复执行不扩张范围；
已不跨 B 的历史行不会再次移动。

**与在途消费者的 CAS：** 消费者已经读出 (symbol,first,generation) 后，split
仅改历史 last，不改 first/generation。若其已完成前缀 stop < B-1m，原 CAS
继续把历史 first 推到 stop+1；若 stop >= B-1m，可以删除剩余历史段。两种情形
中，B 之后的工作都已在同一事务复制到 recent，历史 ack 不会删除该副本。
全近期行会从历史表删除，旧 CAS 无匹配行，recent 副本仍在。近期合并触及其
头前缀时提高该表 generation，保护近期消费者。split 与新 writer 使用一致的
历史→近期加锁次序。集成测试涵盖未跨/跨 B 的在途 ack 和重复 split。

回滚前先停新 API 调度和 collector 写入，再执行
`scripts/rollback_feature_invalidation_recent.sql`：锁两表、将剩余近期区间无损
合并回历史（保留最早 pending_since 及头围栏），然后才 drop recent。随后恢复
旧 API/collector。不能先 drop 再等待新进程退出。迁移可以再次执行重新创建空表。

## 耗尽成交分钟

第三次仍失败时写 Redis ZSET `trade_repair:exhausted`：score=minute_epoch，
member=symbol|ISO minute。现有 TradePageLimit 已直接把 attempts 置为 3，本次
保持这一行为并立即持久化，不额外再付两次 1000 页成本。

trade_sweep 在查询待修分钟之前，按实际 repair lookback 删除旧 score，并加载
当前范围的 member 到 attempts=3，排除这些已耗尽分钟。边界分钟保留。计数
completeness.exhausted_minutes 表示当前活跃合约、lookback 内已知耗尽键数；
成功的第三次尝试不因此被计作耗尽。Redis 操作有短期限，错误仅记录日志并
退回内存行为，不中断修复。Redis 本身无持久化，Redis 重启后这组记录仍会
丢失；本任务解决 collector 重启后的重复修复。回滚代码不删除该 ZSET。

测试代码覆盖分界、交集与双表 merge/CAS、优先级、读取方兼容、split/无损
往返、耗尽键恢复/裁剪/Redis 故障及前端缺失态。所有测试和构建均未在本机运行。
