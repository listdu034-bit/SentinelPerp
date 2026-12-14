# 迟到成交的CVD列修订（已部署，2026-11-16）

> 以下为CVD 修订与当天优先补丁的原交付记录。文中 CI 和部署状态对应当时的记录。

部署基线为 main 0592063：API 于 05:27 UTC、collector 于 05:30 UTC 部署。
既有实现已通过 GitHub CI：全量 0 失败、0 跳过，CVD 重测 6/6 通过。
部署时间与 CI 结论依据本次任务说明；未在本机访问生产核验。
本次“当天优先”调度补丁仅写代码和测试代码，尚未部署、未在本机运行任何测试、
构建或 Docker；新增用例等待下一轮 CI。

## 第一步：依赖审计

审计基线e8c36c3的calculator.py、MarketFeature1Min所有存储字段及source读取。
唯一读取其他分钟成交的字段是cvd。其他跨分钟依赖属于K线/OI/funding等独立来源：

| 存储字段 | 读取依赖 | 是否跨分钟成交 |
|---|---|---|
| cvd | UTC日初至分钟end的NUMERIC成交净名义额；day≥ready_from用trade_notional_1m，否则raw trades | **是，唯一字段** |
| volume_usd、buy_volume_usd、sell_volume_usd、delta_usd、trade_count、buy_sell_ratio、avg_trade_size_usd | trades严格[minute,minute+1m) | 否 |
| trade_status | 本分钟trade_count/quantity与本分钟candle.volume | 否 |
| price_open/high/low/close、volume、price_change_pct、amplitude_pct | 本分钟K线 | 否 |
| volatility | 当前及前59分钟K线close，非此前成交查询 | 否 |
| oi、oi_usd、oi_delta、oi_change_pct、oi_volume_ratio | 当前/上一OI、有界5m as-of；USD用本分钟close，ratio用本分钟K线volume | 否 |
| funding_rate、funding_trend | 有界9h funding及上次观测 | 否 |
| bid_depth_10、ask_depth_10、obi、spread_bps | 选中的盘口 | 否 |
| bid_depth_10bps_usd、ask_depth_10bps_usd、obi_10bps、obi_10bps_status | 同一盘口的带覆盖与合约大小 | 否 |
| long_liq_usd、short_liq_usd、liq_count、liq_imbalance、liquidation_long_short_ratio | 本分钟清算 | 否 |
| liquidation_intensity | 本分钟清算/本分钟volume_usd | 否 |
| book_status、oi_status、funding_status、liq_status、book_time、oi_time、funding_time | 各自来源及分钟end | 否 |
| account_ls_ratio/status/time、top_account_ls_ratio/status/time | 5m多空比as-of及发布时点 | 否 |
| mark_close、index_close、basis_mark_index_bps、basis_status | 同分钟mark/index candle及修订标记 | 否 |
| source_flags、coverage、quality、age_seconds | 本分钟组状态、所选观测时点；quality另查本symbol本分钟error日志 | 否 |
| time、symbol、is_final、revision_count | 行身份、定稿时钟与写入元数据 | 否 |

quality未把CVD作为输入。跨分钟完整性告警的symbol是__system__，不会进入本symbol的
has_anomalies查询；collector延迟/乱序告警默认为warning，该查询只读取error。
未发现需扩大到后续分钟的其他成交字段，因此继续实施。

实时writer用accepted→rolled CTE在同一来源事务内维护NUMERIC signed_notional/count，
之后才invalidate；repair_trade先替换raw，再DELETE/INSERT对应分钟rollup，最后invalidate。
重复被拒绝的PK不进入队列。无需新建来源锁，不阻塞采集等候feature作业。

## 新队列与更新

feature_cvd_invalidations主键(symbol,day)，含UTC day、from_minute、generation。
同symbol/day取最早m+1并递增generation；只有存在后续特征行才入队。
23:59的迟到成交不向次日扩展；没有feature行时不制造历史数据。
队列与整行失效在来源事务内一起提交。

FEATURE_CVD_TICK_BUDGET_SECONDS默认5秒，FEATURE_CVD_MARKERS_PER_TICK默认300、上限300。
按 `ORDER BY day DESC, from_minute, symbol` 优先最新 UTC 日；同日从最早分钟开始。
历史 trade repair 会持续重生旧日标记，原来的日期升序可让当天标记完全饥饿。
新顺序先消化最新日，再用剩余预算处理旧日；达到任一预算即停止，下 tick 继续。
5 秒预算包含取连接、查候选、UPDATE/确认以及下述队列计数，计数不在预算外补跑。
超时取消在途 SQL，不确认该标记，随后继续整行阶段；取消/连接释放收尾仍计入实际耗时。
处理顺序为CVD阶段，然后现有hole/final/basis/dirty full-row计算。
每标记一条UPDATE语句：目标行→同源NUMERIC分钟数值→日内前缀→float8转换→乘float大小。
不累加已舍入USD delta，不在Python逐行计算CVD。
SQL按当前分钟真实trade_count与candle.volume决定cvd是否应为NULL，不能把
MISSING/UNKNOWN无成交分钟写成零；ZERO分钟保留当日运行值。
仅IS DISTINCT FROM的CVD写入，并revision_count+1；is_final及其他列不动。
读源只到最后一个目标分钟的end，固定UTC 24h边界，不受session DST日长影响。

日志 feature_tick_summary 包含 cvd_markers、cvd_rows、cvd_duration_seconds、
cvd_remaining，并新增 cvd_oldest_day、cvd_newest_day_remaining。
仅当取到非空候选且仍有剩余预算时，在 SELECT 标记之后、第一个 UPDATE 之前，
用同一条聚合查询读取全队列标记数、最旧 UTC 日和当天标记数。三个日志字段都是
**处理前的队列快照**，包含本 tick 即将处理的标记，不是处理后的剩余数；即便本 tick
清空队列，也保留处理前的数字。“当天”固定为 CVD 阶段开始时的 UTC 日，不是
剩余队列的最大日期。前置查询避免繁忙 tick 用满处理预算后看不到积压。
连接、查询及结果接收仍在同一 5 秒 deadline 内；快照查询前预算耗尽、快照查询超时
或未测量时记 None，不编造 0。成功取得的快照不会因后续 UPDATE 用完预算或超时
而被清掉，也不在预算外重查。只有查询实际返回 0 才能报告 0；空候选仍不额外计数。
更新失败或取消不会确认标记；UPDATE成功但DELETE前取消，重试的未变化行不会重复加revision。
删除严格匹配读取的generation，新的来源提交不能丢失。

## 并发证明

1. 生产整行feature写入只由runtime的feature job调用calculator.calculate；
   audit只读，basis/OBI回填不写CVD。既有_job('features')的事务advisory key 420210
   已排斥同数据库其他feature tick，持锁至CVD阶段和所有整行worker结束。
   因而没有前一tick的旧整行快照在下一CVD阶段之后覆盖新CVD。
   离线完整feature写入也必须遵守该作业锁，不能并行绕过runtime。
2. CVD的源、前缀、当前分钟是否有成交及UPDATE使用同一条语句的MVCC快照。
   readiness在该快照之前读取，与calculator协议一致。来源事务原子维护rollup+队列。
3. 来源在该快照之前提交：快照看到raw/rollup新值；若其from_minute早于旧标记，
   generation变化保留队列，下tick从更早位置补齐。
4. 来源在快照之后、DELETE之前提交：generation变化阻止DELETE，下tick重做。
   来源在DELETE之后提交：重新插入标记，下tick重做。没有第二个消费者并行制造代际ABA。
5. 来源在CVD之后、分钟m整行计算之前提交：m的repeatable-read读最新已提交来源；
   后续分钟由新/保留的CVD标记补齐。有限来源提交后，两队列排空即达到全量重算数值。

## 整行队列进度CAS：保留安全的代际围栏

仅检查first_minute不足以保证正确：若工作到m+30时，又有m+10的来源提交，
min合并仍是旧first=m；裸head CAS会把新失效吞掉。
因此source merge仅在incoming.first触及
[first,min(last,first+59m)]时递增整行generation；远端尾部合并保持generation。
该60m界与runtime的最大chunk共用同一常量；预算缩短chunk时保护范围保守但安全。

确认是一条CTE：DELETE要求first等于读取值、last≤已完成stop且generation相同；
若未删除，则UPDATE要求first和generation仍匹配，再推进至stop+1。
尾部仅延长的合并保留进度；重叠到潜在已完成前缀、同head重入或降低head均阻止确认。
旧feature_invalidations行不迁移、不清空、不改写；新围栏仅用于以后合并。

## 部署顺序与回退要求

1. 先运行migrate_cvd_invalidation.sql（init_db已镜像）；不扫描历史或重写积压。
2. **先替换API，再替换collector。** 所有旧API feature worker须先停止：
   新collector的远端尾部不换代，旧API只有generation DELETE会丢掉新尾部。
   新API配旧collector则只是暂时保守重做，安全。
3. 观察队列、tick预算、来源质量及列等价性；现有大范围积压仍逐行排空，
   不承诺部署即刻空队列或主机立刻恢复空闲。新迟到成交不再新增整日全行范围；
   多个分钟同symbol的既有范围合并仍会覆盖二者之间的分钟。
4. 回退先恢复旧collector（不再新增CVD标记），让新API排空CVD队列，
   再停止新API、恢复旧API；最后执行rollback。
   rollback在队列非空时明确拒绝，不静默丢弃待修订CVD。
   不改写既有feature_invalidations。

## 已完成的基线 CI 验证

既有 CI 已覆盖：单元的分钟范围/UTC合并/SQL与确认契约；
DB的跨日随机raw/rollup等价、NULL/ZERO、逐列对照、修订计数实际写入语义、
CVD与m整行之间新增成交、代际/尾部/重叠/rewind，以及一笔迟到成交600后继分钟
只有1次整行计算+1条CVD UPDATE。
测试中的revision对照为每次真正变化的CVD UPDATE加1、每次真实整行upsert加1；
如果旧整行范围覆盖同一行，两种写入各自计修订，未变化的CVD重试不计。

## 第一轮 CI 夹具修正

600 个后续分钟用例的直接 SQL 插入未填写 revision_count，而表定义允许 NULL。
因此无论 CVD 集合更新还是本分钟完整 upsert，NULL+1 都不会得到 1；原断言错误地
假定直接插入具有正常 feature writer 的 revision_count=0 初值。夹具现显式插入 0，
继续要求 601 行 CVD/修订/finality 全部正确；失败时报告前 5 行的时间、实际/预期
CVD 与 revision_count。本次没有修改 CVD 数值顺序、NULL 规则或修订更新逻辑。
DDL 用例重复使用的日期参数也显式转换为 timestamptz，消除 interval 重载推断歧义。
上述夹具修正已通过后续 GitHub CI；未在本机执行测试。


## 当天优先补丁的新增测试代码（待 CI）

- 单元：两日共存时最新日先处理；限额为 1 时旧日等最新日排空后才处理；同一条
  诊断快照记录各 tick 开始处理前的旧日/当天标记数，和实际排空结果分开断言。
- 单元：确认 SELECT → 快照 → UPDATE 的顺序，首个 UPDATE 用完预算仍保留已取得
  的快照；在途 UPDATE 超时不确认、不补查。前置 count 超时则三个字段 None，
  且不开始 UPDATE。300 标记上限不变，日志保留处理前的全队列 301 而非处理后 1。
- 集成：两个已结束 UTC 日共存，每 tick 前持续重生旧日标记，限制一 tick 一个标记，
  使用真实 feature_tick 验证新日两条标记在两 tick 内排空，之后旧日才获处理。
  用已结束的日避免测试恰在 UTC 午夜运行时引入未来/未闭合分钟。
