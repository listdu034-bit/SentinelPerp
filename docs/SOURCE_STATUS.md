# 分钟特征来源可靠性

后续变更说明（2026-11-11）：下文“保留OI方向标签”的措辞是历史任务记录；`oi_direction`后来**已撤销（`feat/retire-oi-direction`）**，不是当前能力。数值OI字段和状态规则不变，详见[M2 API部署与回退](M2_API.md#撤销-oi_direction部署与回退)。

本任务代码尚未部署。盘口采集已于2026-11-07以96d24da部署；本任务不再调用OKX，不修改collector、OI方向标签或其他特征公式。

## 字段与判断

新增八个可空列：trade_status、book_status、oi_status、funding_status、liq_status（TEXT），oi_time、funding_time、book_time（TIMESTAMPTZ）。枚举由Pydantic模型约束；SQL加列不加默认值或扫描历史行的约束。历史NULL表示“未按本规则评估”，不能解释为MISSING。API `/features/{symbol}` 已共用该模型，直接暴露字段，旧行返回NULL。

trade_status以当前分钟K线volume为独立总量，与sum(trades.quantity)比较，单位都是OKX合约张数，不是币、美元金额或执行笔数。基础表均为不限精度NUMERIC，读取后用Decimal比较，容差为max(1e-8张, abs(K线量)×1e-9)，再转换浮点派生金额。无K线UNKNOWN；K线严格为0且无成交ZERO；正量K线无成交MISSING；有成交且量在容差内VALID，低于为PARTIAL，高于为INVALID。严格零不受容差扩张：正量K线无成交即使很小也MISSING，零量K线出现成交即使很小也INVALID。

ZERO的buy/sell/delta/volume_usd和trade_count为0，CVD保持当日累计；buy_sell_ratio和avg_trade_size_usd为NULL（0/0），oi_volume_ratio同样在K线volume为0时NULL；若有清算，其liquidation_intensity在零成交额下也NULL。其余状态不因缺数据补0；实际已见成交的金额、笔数及比值照算并携带PARTIAL/INVALID/UNKNOWN状态，MISSING没有观测值仍NULL。单边有成交的另一侧0仍是真实观测汇总，不是给缺失分钟填0。CVD状态和跨缺口修复不是本任务。

book_time=coalesce(book_timestamp,time)，距close超过30秒为STALE，边界30秒仍VALID；STALE书值保留，失去有效覆盖位。30秒来自24秒REST冷阶段提前量加余量。保持原REST目标分钟限制及旧NULL时间戳两分钟回看，不搬用上一分钟的新REST行。无行MISSING。

OI与funding分别用真实time，超过60/120秒为STALE，保留候选oi_time/funding_time，但当前值和派生值为NULL；无回看候选MISSING。前值查询及OI方向标签语义保持原样；连续有效分钟OI delta尚未实现。age_seconds是所见来源（含STALE候选）的最大整秒年龄，book采用真实来源时间；不再把close−1µs当作盘口新鲜度。K线按close描述，其他时间口径不变。

liq_status只有OBSERVED/NONE_OBSERVED。未见事件保留所有清算字段NULL；公共频道不能证明真零、没有漏报或采集正常，不能称ZERO/MISSING。

coverage=有效来源数/5，来源为K线、成交、OI、funding、book；成交只认VALID/ZERO，其他状态来源只认VALID（K线为有当前行）。不计spot和清算。quality=coverage×(有error质量日志时0.8，否则1)，直接表达可靠来源比例并对已知错误再折减20%，不把来源正常发布间隔重复惩罚，不解释为预测成功率。source_flags位序保持：0当前K线、1可靠成交、2可靠OI、3可靠funding、4可靠book、5清算观测、6现货永不置位。低五位计数/5对应新coverage，整个flags.bit_count()/7不再成立。

## Funding时间语义（待修正）

raw `funding_rates.next_funding_time`当前优先保存OKX `nextFundingTime`，指即将结算之后
的下一次结算。生产观测2026-11-11 06:30 UTC，BTC记录16:00，当前费率对应08:00结算；
collector优先nextFundingTime而非fundingTime，故模型与文档的“下次结算”描述不准确。
此冲突**待修正**，与每分钟结算间隔字段一起另步处理；本次不修改collector或生产数据。
7天分位使用VALID分钟观测费率，不把它当已结算费率；周期改变时同品种窗口仍可能混合尺度。

## 生产只读证据

2026-11-07 06:47 UTC，只有3个SELECT请求，无COPY、写操作、OKX请求。SQL及原始输出在gitignored的data/source-status/。数据查询均以当前时间向前最多2小时为界；形状查询仅查元数据。

1. market_features_1m：未压缩，1个chunk；当时依赖的连续聚合为market_features_5m/1h/1d，均未压缩（历史观测；现已由退役方案取代，截面现使用状态感知 market_features_status_1h，永久小时归档见 [数据架构](DATA_ARCHITECTURE.md)）。
2. 最近一小时内每5分钟取已闭合且至少6分钟前的所有合约分钟，共3179个as-of样本，OI/funding全部有候选。OI年龄p50/p90/p99/max=1.57/13.7006/14.34866/14.445秒；funding=42.734/55.031/58.26422/59.029秒。
3. OI采用60秒（高于观测最大值约4倍），funding采用120秒（覆盖约两个正常分钟发布间隔）。这是基于本小时的保守阈值，不代表交易所永久保证。原查询5分钟/9小时回看已足以辨别STALE和MISSING，不加长、不加新查询；按原(symbol,time DESC)索引LIMIT 2。只在原成交聚合上增加sum(quantity)，输入行扫描范围不变，新增成本是同一行集的NUMERIC累加及8列写入。

生产有界样本为查询时10分钟前整分钟的全部289个合约，加06:08 BTC，共290行，在本机用真实纯计算函数重算质量（非生产回写）。旧quality：239行0.857142857、50行0.785714286、1行0.928571429；新quality：289行1.0、1行0.8。成交240个VALID、50个ZERO；OI/funding全部VALID；book289个VALID、1个STALE。质量重算使用真实来源数据与纯计算函数，contractSize设1，因为质量/状态不依赖合约面值；不将该次重算的美元指标作为公式验收。

06:08 BTC的当前已修复成交4737.10张，与K线4737.1张一致；K线receipt为06:27:48，无法从当前表还原修复前的集合。旧WS盘口来源06:08:01.701，距06:09收盘58.299秒，重算book_status=STALE，quality=0.8，旧quality=0.857142857没有表达这个差异。测试保留真实盘口时间，并明确模拟成交不足场景：PARTIAL+STALE得0.6，成交修复后为0.8，而完整新分钟为1.0；不将模拟缺口数量称作原生产缺口证据。

## 消费者逐项影响

| 读取方 | 字段/行为 | 影响与本任务处理 |
|---|---|---|
| backend/api/routes/m2.py features | SELECT *，MarketFeature1Min，min_quality默认0 | 模型新增八列并默认NULL；新API兼容迁移前缺列和历史NULL；过滤数值不变，分数口径变化须告知调用方。升级顺序见下文，不能让严格旧API遇到新增列。 |
| frontend/src/pages/Market.tsx | 当前行quality×100，FeatureGroups | 百分比随新质量变动；没有来源状态UI，本任务不加。 |
| frontend/src/components/FeatureGroups.tsx、format.ts、m2.ts | delta、比值、OI、book、清算；number/null | typeof number且finite，0显示真实0，NULL显示—；STALE OI/funding自然显示空，STALE book仍显示且暂无提示，列为后续UI项。Feature索引签名支持字符串状态/时间，无需前端改动。 |
| frontend/src/labels.ts及市场图表 | coverage/age/source_flags等仅标签定义；行情图用candles | 未做位数或/7计算，无需改。原始trade_count类型用于trades端点，不是可空特征count。 |
| backend/opportunities/service.py | 近1小时平均quality，默认门槛0.7、至少45分钟 | NULL状态旧行仍有旧quality，不崩溃；均分语义变为可靠来源比例。单个0.8分钟仍可能过0.7，平均也不能硬性排除坏来源；不擅改阈值，后续做阈值校准/逐状态策略。 |
| backend/cases/representation.py | 12维METRICS包含quality和成交比值；数值均值忽略NULL | 0保留，NULL不变0；新旧quality分布会影响快照和embedding，生产feature_cases当前为空（用户确认），因此今天没有旧embedding迁移影响；将来的版本/历史重嵌入策略列为后续，不在本任务改。 |
| backend/cases/service.py、backend/analysis/service.py | SELECT *→feature_snapshot；分析观测传递原行 | 取数可容纳新字段/NULL；数值表示仍是旧METRICS，分析观测带新状态；未新增外部模型调用。 |
| scripts/migrate_m2.sql 的5m/1h/1d连续聚合 | sum成交额/净额，last(CVD/OI/funding)，min(quality) | NULL仍被sum等按SQL规则忽略、ZERO参与0；min会反映最弱分钟。新状态暂不聚合，历史物化结果随原刷新策略逐步更新，不在迁移中重建视图或强刷历史。混合新旧质量是暂态限制。 |
| backend/collector/main.py rank_books | sum(volume_usd) | ZERO原NULL变0，不改变已观测正额排名；PARTIAL/INVALID/UNKNOWN实际金额保留，仍是观测排名，未变公式。 |
| backend/features/runtime.py / invalidation.py | 时间、final/revision及失效范围 | 不读新状态作筛选；迟到trade和K线仍走原失效重算，状态随重写更新；没有单独状态回填。 |
| backend/api/routes/status.py、quality.py；collector quality_monitor | quality_score / quality_logs / 实时age | 属于采集质量或日志而非feature quality，未受本次口径改变影响。 |
| scripts/overload/* 与测试/历史data分析脚本 | 人工插入quality/coverage/flags、比较成交数/CVD | 显式列插入兼容新增NULL列；旧离线报告仍是历史公式，不能拿旧阈值做新口径验收。本任务不运行压测、不修改这些工具。 |

仓库范围搜索未发现其他执行flags.bit_count()/7的读取方；coverage/source_flags/age_seconds在生产业务中的直接读取主要是API及前端标签，实际阈值在quality上。数值为NULL的成交比值在表示层被忽略；保留PARTIAL/INVALID实际值意味着这些消费者仍须结合状态，当前不新增过滤策略。

## 迁移与部署顺序

scripts/migrate_source_status.sql是单事务、lock_timeout=2s的可重复 nullable ADD COLUMN，无默认值、无历史数据回写、无约束验证扫描；获取锁失败后回滚再择时重试，不无限等待。当前生产未压缩，不需解压或重建三个连续聚合。fresh install仍按init_db.sql→migrate_m2.sql，后者定义完整新表；init_db对已存在M2表也幂等补列。

API与calculator共用一个容器，使用短暂停机，不做两阶段发布。部署顺序如下（这些是部署说明，本任务未在生产执行）：

1. 构建新镜像。
2. `docker compose stop api`。
3. 对目标数据库运行 `scripts/migrate_source_status.sql`；锁超时则保持API停止，回滚后择时重试。
4. 确认八列均存在：

   ```sql
   SELECT column_name, data_type
   FROM information_schema.columns
   WHERE table_schema='public' AND table_name='market_features_1m'
     AND column_name IN ('trade_status','book_status','oi_status','funding_status',
                         'liq_status','oi_time','funding_time','book_time')
   ORDER BY column_name;
   ```

   应返回5个text状态列、3个timestamp with time zone来源列，共8行。
5. `docker compose up -d --no-deps api`，使用刚构建的新镜像。feature scheduler从持久化失效记录恢复；collector不读新列，可以继续采集。

旧writer按原显式列写入时新状态为NULL；drain自然重算后更新，不安排单独回填。drain期间，WS时代最后快照距收盘超过30秒的行会变为book_status=STALE；其余四来源有效且无error日志时quality为0.8，这是诚实标记既有陈旧值，不是新增故障。

回退顺序：

1. `docker compose stop api`，等待API及其中的feature writer停止。
2. 运行 `scripts/rollback_source_status.sql`。单事务、lock_timeout=2s，幂等删除八个状态/来源时间列；只丢弃这八列，保留原指标、现有quality/coverage/flags/age数值和三个连续聚合，不恢复旧公式产生的历史分数。
3. 将api镜像配置切换为用户将打标的旧镜像 `rollback-2026-11-07c`，再执行 `docker compose up -d --no-deps api`。标签由用户提供，本任务未创建或启动该镜像。

不能在API仍运行时删列。回退后旧96d24da模型可以验证SELECT *结果；若再次部署，重新执行升级脚本，drain会随重算重建这八列，无需单独回填。

## 验证与成本

在同一DB0.25CPU/512MiB、Redis0.10CPU/128MiB栈，宿主nice=15，使用96d24da的真实旧calculator/model与本次版本，调用真实feature_tick；300个合约×4分钟=1200次，4并发、原45秒预算，各预热20次。业务查询每次仍10条（另有缓存readiness）；新增quantity聚合不增加查询。

| 测量 | 修改前秒/完成数/待确认 | 修改后秒/完成数/待确认 |
|---|---|---|
| 首次 | 37.647 / 1200 / 0 | 31.136 / 1200 / 197 |
| 复测 | 39.432 / 1200 / 177 | 31.989 / 1200 / 0 |

原调度器在计算完成后只给失效确认3秒，300个逐合约确认在0.25CPU下两版均出现过超期，遗留任务可再算，不能当作干净的提速证明，也没有在本任务延长期限或改变调度器。复测客户端观测调用总数16059/16230，差171正是多确认177项、少6次TTL-readiness查询；来源查询数没有增加。计数包含事务BEGIN/COMMIT、池reset和调度SQL，不能误称每次计算用了13.5条业务查询。两版1200次计算均在原预算内完成；本轮实测没有显示新增耗时，但不推断生产忙时收益。原始tick-first-attempt.log、tick.log、tick-cost.json保留在data/source-status/。

完整pytest：418 passed，零跳过，227.91秒；ruff check通过，ruff format --check确认101个文件，git diff --check通过。状态边界单测覆盖精确零、绝对/相对容差、每种状态及新鲜度边界；真实DB集成覆盖PARTIAL→VALID（迟到成交）、UNKNOWN→VALID（迟到K线）与原持久化失效范围/修订计数。

迁移测试从96d24da真实init_db.sql及migrate_m2.sql建立未压缩表和三个连续聚合，持续旧显式列writer期间先制造2秒锁超时，回滚后重复执行迁移，验证旧值/NULL状态、继续写入和聚合可查询。既有book迁移测试原先动态读取main；main现在已包含book_timestamp，已将旧形状固定到96d24da的前一提交，避免错误地把已部署结构当旧结构。

日志/原始证据位于data/source-status/；down -v已完成，项目ps为空。无OKX运行，3次生产只读SELECT，未部署、未提交。

不包含：连续有效分钟OI delta、cvd_status、book序列INVALID、obi_10bps、basis、心跳、滚动特征、oi_direction标签重定义。更早的funding前值仍按原两条样本定义trend；没有将费率当结算费率，也未修改既有公式。

## Review 1 验证

仅更新部署/回滚说明、回滚SQL及证明测试，未修改backend代码，保留前述418项全套通过结果。本次仅运行tests/test_source_status*.py（含新增回滚证明）：33 passed，零跳过，14.93秒；ruff check、format --check（101个文件）及git diff --check通过。

新增证明从96d24da真实schema加八列，写入全部状态后停止并关闭writer；保留三个连续聚合的实际物化结果，执行rollback脚本两次，验证八列全消失、其余SELECT *字段逐值不变、三个聚合仍可查询且保留quality结果。最后读取git中96d24da的真实MarketFeature1Min代码，以extra=forbid验证回滚后的SELECT *行成功。一次性DB/Redis已down -v，日志在data/source-status/review1/。无生产操作或提交。


当前代码的特征保留约定：`market_features_1m` 保留 180 天（`scripts/migrate_feature_retention_180d.sql`）；截面使用状态感知的 `market_features_status_1h`，永久小时归档由 `feature_hourly` 提供，两者均无 retention policy。参见 [DATA_ARCHITECTURE.md](DATA_ARCHITECTURE.md)。

## NOT_COLLECTED（参考币，2026-11-22，已实现，部署状态见 DATA_ARCHITECTURE.md）

只适用于成交：按 collection_modes 的分钟历史判定，显示中性“未采集”，不进入
非有效/故障/数据缺口计数。所有逐笔成交派生值为 NULL，不能作为有效零。
coverage 仅对其余四个适用源评分；原 bit 0=K 线、bit 1=成交不重排。
CVD 在参考分钟为 NULL/NOT_COLLECTED，恢复 full 后当日为 NULL/INCOMPLETE_DAY，
次日正常重置。滚动窗口出现参考分钟即为 NOT_COLLECTED，排名排除参考币。
完整规则和部署顺序见 [REFERENCE_SYMBOLS.md](REFERENCE_SYMBOLS.md)。
