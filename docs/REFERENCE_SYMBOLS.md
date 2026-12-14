# 参考币采集模式（2026-11-22，代码待 CI 验证，未部署）

> 以下为采集模式的原交付记录。文中 CI 和部署状态对应当时的记录。

BTC/ETH 保留大盘背景，停止逐笔成交以降低采集负载。任务书提供的生产证据：

| 窗口 | 总成交笔数 | BTC | ETH |
|---|---:|---:|---:|
| 11-21 09:00 至 11-22 09:00 UTC | 38.3 M | 11.6% | 13.0% |
| 11-21 13:36 UTC | 292,598 | 33% | 16% |

本次没有查询生产、OKX 或 AI，没有运行测试、构建、npm/npx、pytest 或 Docker。
仅源码阅读、AST 解析、Ruff 静态检查/格式化及 Git 差异检查；以下测试均指代码，
不是本机实测结果。它不属于周一的多空比修复部署，部署仍须另行批准。

## 来源与历史

full 为无匹配历史区间时的默认值。reference 只停止 WS TRADES 以及区间内的
REST 成交修复；1m K 线、OI、资金费率、清算、mark/index、mark/index K 线、
多空比、REST 盘口、OBI 和深度保持全合约。切换时在途成交允许存储，但参考分钟
不消费它们。K 线的合约成交量仍保留，不能拿它冒充逐笔成交额或主动买卖比。

collection_modes 仅记录 reference 的 [valid_from,valid_to) 历史：分钟对齐、
每个 symbol 区间不重叠，数据库 GiST exclusion constraint 强制约束。
迁移创建空表，不默认启用 BTC/ETH。历史不随恢复 full 删除。

API（与其余 /api/v1 路由相同的 current_user 认证）：

- PUT /api/v1/collection/modes/{symbol}，body 为 mode=reference/full、可选 note。
- 新切换于 next minute boundary +2 分钟生效，返回 effective_minute 和 changed。
- 同方向请求幂等，包括尚未生效的请求；相反的待生效请求返回 409，避免已经
  提前退订后又取消变更，让“full”分钟永久少收成交。
- 按 symbol 事务 advisory lock 串行化首次/并发 PUT；数据库另有重叠约束。
- GET 返回当前 reference_symbols，以及最近 50 条区间历史（包括待生效切换）。

collector 每 30 秒一次查询模式，初始化建订阅前也加载；参考方向提前最多 60 秒
退订，恢复 full 不提前。使用 PublicOKX 的 per-channel subscription，只有 TRADES
移除参考币。feed 切换仍走 setup_feeds 的锁和取消围栏，成功切换后才更新已订阅
集合；失败留待下次轮询重试。collector_status / collector:status.collection_modes
暴露 reference_symbols 和 last_switch_time，API pipeline 同步带出该元数据。
质量监控在恢复 full 时清除跨参考区间的成交 ID 水位，重新开始静默观察。

已对照 [Cryptofeed Feed 上游实现](https://github.com/bmoscon/cryptofeed/blob/master/cryptofeed/feed.py)
确认 subscription 与 symbols/channels 互斥，并逐频道转换符号；本项目 PublicOKX
继续按 connection.subscription 发起订阅。CI 另有本机依赖签名契约测试，避免
仅依赖上游最新源码判断当前安装版本。

## 分钟语义与 CVD

参考分钟 trade_status=NOT_COLLECTED，显示“未采集”，不等于缺失、错误或有效零。
逐笔成交额、主动买卖额、delta、cvd、笔数、买卖比、平均单笔额为 NULL；依赖
逐笔成交额的清算强度也为空。其他来源按原规则计算。

coverage = 有效适用来源数 / 适用来源数；原五源为 K 线、成交、OI、资金、盘口。
full 分母为 5；reference 排除成交，分母为 4。quality 仍为 coverage × 原异常
扣减。source_flags 保留现有位定义：bit 0=K 线、bit 1=成交；参考分钟清除 bit 1，
K 线有效时保留 bit 0。任务书把成交写成 bit 0，与已部署代码不符，本次未重排
任何位，也未把有效 K 线标成不可用。

CVD 每 UTC 日重置：参考分钟 cvd=NULL、cvd_status=NOT_COLLECTED；该日恢复 full
之后 cvd 仍为 NULL、cvd_status=INCOMPLETE_DAY。参考开始之前的 full 分钟不变，
次日从零重新开始。绝不把恢复后的部分累计当作完整日 CVD。正常 full 分钟的
cvd_status 为 NULL 表示“CVD 沿用 trade_status 的语义”，不额外宣称有效；保留原计算。
历史行也保持 NULL，不回填新状态，确保 final-row audit 精确复现。
新的 nullable cvd_status 在迁移中新增。

没有历史成交的参考合约也以已生效的参考区间建立特征调度基线，不会因缺少 trade floor 而永远不生成特征。
计算器每 tick 加载一次历史快照，所有 symbol 共用；审计在自己的只读 MVCC
快照中读取同一历史。参考分钟不扫描原始成交及日累计。CVD 写入先聚合每批 accepted 成交到 symbol/minute，再逐分钟过滤意图，避免每笔成交查询模式。CVD 写入 rollup、
repair/backfill、核对和独立 CVD 失效路径均排除参考分钟；CVD 批量更新跳过
NOT_COLLECTED 目标并保留恢复 full 后 INCOMPLETE_DAY。

## 所有成交状态读者

- collector/cryptofeed_wrapper：逐频道订阅、历史轮询、重建、状态元数据。
- collector/completeness：short_trade_minutes、repair_trade、重建 rollup 跳过参考分钟。
- collector/quality_monitor：事件/静默/成交 ID 缺口处理。
- storage/timescale_client：成交原始记录可写，trade_notional_1m 排除参考分钟。
- features/calculator、models、runtime：历史判定、NULL、coverage、CVD 状态及 tick 快照。
- features/integrity：trade_gap_unrepaired、trade_volume_over 排除参考分钟。
- features/audit：通过同一 read_feature 精确复算，并把 cvd_status 纳入差异证据。
- features/rolling、rolling_read：窗口 (T-W,T] 任意未采集分钟使所有成交和为 NULL，
  trade_status_W=NOT_COLLECTED；原有效分钟计数仍保留，其他组不变。rolling_read
  继续复用两条 SQL，第一条查询在同一快照用历史标注状态。
- features/cross_section / api/routes/m2：排除 T 时刻参考币；响应 header
  X-Reference-Symbols 给出被排除符号；恢复 full 但长窗口含参考区间时成交仍为空。
- market_features_status_1h：不重建、不新增列，NOT_COLLECTED 从未计入 valid；
  aggregate_query 对 collection_modes 做窗口交叠 EXISTS 判定，显式区分未采集与
  gap，不从 count=0 猜测。保留 materialized_only、内部水位线与 bounded raw edges。
- api/pipeline：sources.trade.NOT_COLLECTED 单独计数，不进入 minute/hour non_valid。
- api/quality_overview：最近一小时 trade_not_collected 单独计数，参考成交事件在 monitor 按事件分钟抑制，不按日志写入时刻误过滤历史修复告警；未完整构建不缓存。analysis/snapshot 的 not_collected 独立计数，
  不进入 non_valid 或缺口示例；小时走势含未采集分钟时 delta 整小时为空，避免部分和。
- analysis/rules：主动成交背离规则固定 INSUFFICIENT，条件写明“参考币不采集成交”；
  其他两条规则不变。explain_view 不将未采集拼成数据缺口。
- cases/representation：供旧分析、历史案例及机会匹配共用的窗口表示，出现参考分钟时
  不生成部分窗口买卖比/清算强度均值，并显式带 NOT_COLLECTED；full 表示保持原样。
- scripts/backfill_cvd_rollup.py、reconcile_cvd_rollup.sql：只核对/回填 full 分钟。
- 前端 marketCells / MarketMinutes / MarketCards：中性“未采集”；CVD 日不完整单独
  解释。marketChart：参考分钟质量条中性、无成交柱。screener / Value / Inspector：
  未采集窗口不出数字、不告警。pipeline / StatusPanels：中性显示、排除 non-valid。
- analysis.ts / AnalysisContext / AnalysisRules：分析上下文翻译未采集原因，并中性列出未采集分钟数。Market 合约头下有参考币说明；Screener、
  Rankings 从模式 API 生成参考币说明；Status 的“采集范围”提供确认对话框及回执。

## 部署、验证、回退（仅说明，未执行）

1. 初装先执行 init_db.sql，再执行 migrate_m2.sql 及既有依赖迁移；
   migrate_retire_oi_direction.sql → migrate_case_library.sql → migrate_collection_modes.sql。
   已部署库升级时，必须先应用该模式迁移，再启动新的 collector/API/计算器。
   collection_modes 与 cvd_status 的唯一 DDL 来源是模式迁移，不放在 init_db.sql：
   market_features_1m 由 migrate_m2 创建，初始化原始表时尚不存在。
   模式表是硬前置条件，缺表时不静默退回 full，也不吞掉数据库错误。
   模式迁移在 library_case_minutes 已存在时以 DO 块同步添加 cvd_status；
   若案例库后迁移，其 LIKE market_features_1m 会继承该列，保持 schema parity。
2. 在美盘 13:30–21:00 UTC 之外发布 collector 和 API（包含 feature runtime），再
   发布前端；确认所有进程识别 NOT_COLLECTED 后才切换。
3. 分别 PUT BTC-USDT-SWAP 和 ETH-USDT-SWAP 到 reference，保存 effective_minute。
4. 检查 collector 模式/切换时间、各非成交频道仍在、参考分钟 NULL/coverage 和
   参考币从排名排除；确认 full 合约无变化。观察下一次突发写压力与数据质量。

只读验证 SQL 模板（由用户在批准的窗口执行；本机未查询）：

```sql
SELECT * FROM collection_modes ORDER BY valid_from DESC LIMIT 50;
SELECT time,symbol,trade_status,volume_usd,delta_usd,cvd,cvd_status,
       source_flags,coverage,quality
FROM market_features_1m
WHERE time >= :effective_minute AND time < :effective_minute + interval '10 minutes'
  AND symbol IN ('BTC-USDT-SWAP','ETH-USDT-SWAP') ORDER BY time,symbol;
SELECT time_bucket('1 minute',time) AS minute,symbol,sum(trade_count)
FROM trades WHERE time >= :start AND time < :stop GROUP BY 1,2 ORDER BY 1,2;
```

同时保存切换前后 collector_status.write_backpressure 的 queue_size、pending_writes、
pause_count，以及 loop lag 和盘口/多空比轮次耗时。历史 trade_notional_1m 的
trade_count 仍可用于前后窗口负载比较；参考区间不再贡献新 rollup 数据。

回退先 PUT 回 full，等生效、订阅恢复和首分钟修复，再回退 collector 镜像。若回退到完全不识别模式历史的旧 collector，需关闭 TRADE_REPAIR_ENABLED，直到参考区间退出修复保留窗口，避免旧修复器重新抓取该区间。
保留理解 NOT_COLLECTED 的 API/feature reader；不支持该 Literal 的旧 API 不能
解释仍存在的历史参考行。rollback_collection_modes.sql 幂等、拒绝尚未结束的
参考区间，但有意保留历史表和 nullable 列，防止重升级丢失精确语义。不 DROP
btree_gist（可能被其他表使用），不伪造未采集期间的成交，也不追补该区间。

## 测试映射（仅代码，待 CI）

- test_reference_symbols.py：切换时间、历史半开区间、幂等/待生效冲突、全源保持、
  NULL/coverage/位定义、full 对照、CVD 日不完整、滚动窗口、cagg 交叠契约、排除
  排名、规则、状态计数、修复 admission、频道范围、质量静默和重建集合判断。
- test_reference_symbols_api.py：真实路由、认证、PUT/GET、幂等、回执、409/422。
- test_reference_symbols_integration.py：数据库不重叠/分钟对齐约束、重复迁移与回退、
  恢复 full 后历史复算/审计一致、跨模式 CVD 的真实 set-based SQL。
- CollectionModes.test.tsx：参考列表、参考币说明、确认后才 PUT、恢复说明、取消、
  服务端生效分钟、不可用不冒充 full。marketCells/marketChart 新用例覆盖中性色和
  无成交柱。现有 Market/rolling/Inspector 测试继续约束原有行为。
- ci/screenshots.mjs：保留状态页 1440/390 并等待新面板；新增 market-reference
  两档截图与 overflow 检查，参考 fixture 的分钟/滚动成交字段为空。不连接生产。


## CI 45028484145 修正（仅代码，未本机运行测试）

init_db 只建原始来源，market_features_1m 由 migrate_m2 创建；模式迁移不再镜像到
init_db。CI bootstrap 将 migrate_collection_modes 固定在 retire_oi_direction 和 case_library 后，
roundtrip 共用该顺序并仍可 omit 当前待测迁移。直接 init+M2 的计算/CVD/聚合、
OI 往返、已有行迁移及最终行审计夹具显式补齐模式迁移；overload compose 同样
在 M2 后挂载该迁移。历史 DDL-only 兼容性测试仍保留各自旧基线。

状态页是三个数据源：/status、/status/pipeline、/collection/modes。采集范围不继承
全局 30 秒轮询：每次挂载读取，PUT 切换后手动刷新，不因窗口聚焦或重连刷新。
静态契约测试覆盖 DDL 单一来源和迁移顺序；CI 集成用例覆盖缺表必须报错；
前端测试保留 h1/banner，断言第三来源、两分钟无轮询及切换额外刷新一次。


## Rebase main 82b3694：案例库一致性（未运行本地测试）

CI bootstrap 在测试前依次运行 retire_oi_direction、case_library、collection_modes。
模式迁移给 public.market_features_1m 补 cvd_status，并通过条件 DO 块给已存在的
public.library_case_minutes 补同名 text 列。test_case_library.py 的私有夹具先 LIKE
公开特征表，再运行案例库迁移 LIKE 私有特征表，两张私有表因此也都继承该列；
现有 public/私有 schema-parity 测试和夹具无需修改。

案例库路由和前端健康集合接受 INCOMPLETE_DAY / NOT_COLLECTED，不算数据缺口。
只有 cvd_status 的 NULL 表示沿用 trade_status，不额外计缺口；其他来源 NULL
仍计缺口。摘要计数与保存快照保留原始状态，不改写 NULL。图表按列名使用同一
判定，避免将正常 full 分钟的 CVD NULL 误画为异常。新增测试代码覆盖这些边界。


## CI 45034218064 修正（未运行本地测试）

runtime.add()/basis_dirty 与 main 一致：前者只接收 symbol/time，区间脏队列先查询
实际存在的分钟再入队。新增模式读取消费了旧测试位置型 fetch.side_effect 的首项，
导致其余返回值错位、把区间行交给基差分钟查询。现按 SQL 分发测试返回值，并保留
分钟存在性、generation 确认断言及一次模式读取断言；不改变生产调度行类型契约。

正常 full 行完整字典期望显式增加 cvd_status=None；CVD 测试 K 线补上收盘时刻的
receipt_timestamp。rolling 使用按 symbol/范围预筛的 MATERIALIZED 模式 CTE，再
LEFT JOIN 分钟：不使用逐行相关 EXISTS，不增加往返，仍只扫描一次分钟表；原资金
费率查询保持不变。新增 API 与真实 SQL 测试代码覆盖未采集状态、相邻半开区间、
左端点、NULL 成交窗口和其他指标不变。已知聚合删除的调度死锁用例按要求未改。

## 本次文件清单

- `backend/analysis/explain_view.py`
- `backend/analysis/rules.py`
- `backend/analysis/snapshot.py`
- `backend/api/main.py`
- `backend/api/pipeline.py`
- `backend/api/quality_overview.py`
- `backend/api/routes/collection.py`
- `backend/api/routes/library.py`
- `backend/api/routes/m2.py`
- `backend/api/schemas.py`
- `backend/cases/representation.py`
- `backend/collector/completeness.py`
- `backend/collector/cryptofeed_wrapper.py`
- `backend/collector/quality_monitor.py`
- `backend/features/audit.py`
- `backend/features/calculator.py`
- `backend/features/cross_section.py`
- `backend/features/cvd.py`
- `backend/features/integrity.py`
- `backend/features/invalidation.py`
- `backend/features/models.py`
- `backend/features/rolling.py`
- `backend/features/runtime.py`
- `backend/storage/collection_modes.py`
- `backend/storage/timescale_client.py`
- `ci/backend.sh`
- `ci/screenshots.mjs`
- `docs/MARKET_FEATURES.md`
- `docs/REFERENCE_SYMBOLS.md`
- `docs/SOURCE_STATUS.md`
- `frontend/e2e/fixtures/collection-modes.json`
- `frontend/src/App.test.tsx`
- `frontend/src/analysis.ts`
- `frontend/src/pages/Library.test.tsx`
- `frontend/src/pages/Market.interaction.test.tsx`
- `frontend/src/pages/Market.tsx`
- `frontend/src/pages/Rankings.interaction.test.tsx`
- `frontend/src/pages/Rankings.tsx`
- `frontend/src/pages/Screener.test.tsx`
- `frontend/src/pages/Screener.tsx`
- `frontend/src/pages/Status.test.tsx`
- `frontend/src/pages/Status.tsx`
- `frontend/src/screener.ts`
- `frontend/src/signal/AnalysisContext.tsx`
- `frontend/src/signal/AnalysisRules.tsx`
- `frontend/src/signal/CollectionModes.test.tsx`
- `frontend/src/signal/CollectionModes.tsx`
- `frontend/src/signal/LibraryChart.tsx`
- `frontend/src/signal/Value.tsx`
- `frontend/src/signal/collectionModes.css`
- `frontend/src/signal/library.ts`
- `frontend/src/signal/marketCells.test.tsx`
- `frontend/src/signal/marketCells.tsx`
- `frontend/src/signal/marketChart.test.ts`
- `frontend/src/signal/marketChart.ts`
- `frontend/src/signal/marketData.ts`
- `frontend/src/signal/pipeline.test.ts`
- `frontend/src/signal/pipeline.ts`
- `frontend/src/signal/quality.ts`
- `scripts/backfill_cvd_rollup.py`
- `scripts/init_db.sql`
- `scripts/migrate_collection_modes.sql`
- `scripts/overload/compose.yml`
- `scripts/reconcile_cvd_rollup.sql`
- `scripts/rollback_collection_modes.sql`
- `tests/test_book_rest_integration.py`
- `tests/test_collector.py`
- `tests/test_cvd_rollup.py`
- `tests/test_discovery_watchdog.py`
- `tests/test_drop_feature_aggregates_integration.py`
- `tests/test_final_row_audit_integration.py`
- `tests/test_latency_liquidation.py`
- `tests/test_long_short_features_integration.py`
- `tests/test_m2_integration.py`
- `tests/test_migrations_existing.py`
- `tests/test_obi_10bps_integration.py`
- `tests/test_quality_overview.py`
- `tests/test_reference_symbols.py`
- `tests/test_reference_symbols_api.py`
- `tests/test_reference_symbols_integration.py`
- `tests/test_retire_oi_direction_integration.py`
- `tests/test_rolling_features_api.py`
