# market_features_1m 核心定义

本文用 **已实现 / 已部署 / 待实现** 标注能力状态：已实现 = 在代码中；已部署 = 架构审查核对生产镜像的部署清单；待实现 = 不在代码中，不能当作上线能力。暂不采集的字段只保留定义，不纳入当前范围。基础功能存在不代表全部清洗原则已满足，具体差距见[状态对照表](#状态对照表)。

采集范围、现有表字段缺口和存储策略见 [OKX 采集清单与清洗规范](DATA_ARCHITECTURE.md#okx-采集清单与清洗规范)。

## 定义与作用

当前范围只有 OKX USDT 永续合约；现货**暂不采集**，不设排期，等永续合约数据整理好后再评估。

`market_features_1m` 是项目的核心数据层，也是 **1 分钟市场特征数据层**：把 OKX 采集到的 Trade、OI、Funding、L2 OrderBook、Liquidation、K 线等不同频率、不同格式的已保存基础数据，经过清洗、标准化、时间对齐和特征计算，形成**每个永续合约、每分钟一条可用于市场研究的特征记录**。它不只是清洗原始数据，还负责计算市场特征。

**已实现：** 基础分钟计算与按 `(time, symbol)` 保存。它不是交易所直接提供的表，也不只是每分钟最后一个数值。`10:00` 行描述 `[10:00:00, 10:01:00)` 的成交活动，以及按规定时间点对齐的其他市场状态。逐来源状态与质量区分**已实现、已部署**；收盘前 REST 盘口已于2026-11-07部署（96d24da）；采集起点、K 线缺口与任务预算也会影响覆盖，不能宣称每分钟已经无缺口。


部署基线（2026-11-10，部署状态由架构审查核对生产镜像）：Collector 为 `a022fe7`，API/Features 为 `7305f9b`。收盘前 REST 盘口（96d24da）、多空比采集（5512582）、±5/10/25bps 原始带深度（ef59268）、sweep 诊断（f20f10e）、锚定 pacer（a022fe7）均已部署；多空比特征（d93a8da）、基差（c0b14f3）和 10bps OBI（7305f9b）均已部署。hedge 已实现并随 Collector 镜像部署，但默认 false、生产关闭。生产观测（2026-11-10，架构审查）：部署后 19 小时盘口行丢失率 0.03%；此观测不代表零缺口或最终特征行已完成验收。

## 七类数据

| 类别 | 主要字段 | 用途与状态 |
|---|---|---|
| 价格与成交量 | OHLC、Volume、Spot Price、Perp Price | 判断价格变化、成交活跃程度；OHLC 与合约成交量**已实现**，来自 `candles`。Perp Price 对应永续 K 线价格，不另设现有模型字段；Spot Price 定义为对应现货价格，**暂不采集** |
| Trade / Order Flow | Buy/Sell Notional、Delta、CVD、Trade Count | 判断主动买卖压力；基础计算**已实现**，按独立K线总量判断分钟覆盖**已实现**；CVD跨缺口可靠性仍待实现 |
| Open Interest / 多空比 | OI、OI USD、OI Delta、OI Change %、全体/大户账户多空比 | 观察未平仓合约规模变化；基础计算**已实现**，STALE 标记**已实现**，连续有效分钟约束**待实现**；多空比为 P0 核心信号，采集/原始存储已部署（5512582）；分钟可用时间as-of及特征字段**已实现、已部署**（d93a8da） |
| Funding / Basis | Funding Rate、Basis、Basis bps | 费率观测**已实现**；早期定义用于观察永续与现货偏离，`Basis = 永续价格 - 现货价格`、`Basis bps = Basis / 现货价格 × 10000` **暂不采集**。当前范围改用标记价/指数价 `basis_mark_index_bps`，特征**已实现、已部署**（c0b14f3） |
| L2 OrderBook | Bid/Ask Depth、OBI、Spread | 衡量盘口流动性和不平衡；前 10 档字段及收盘前 REST 采样**已实现**（2026-11-07已部署，96d24da），`obi_10bps` 及双侧 10bps USD 深度、状态**已实现、已部署**（7305f9b）；±5/25bps 仅存于盘口原始行，特征待实现；50bps 未采集 |
| Liquidation | Long/Short Liquidation USD、Count、Imbalance | 观察公开可见的强制平仓事件；有观测时的汇总和 OBSERVED/NONE_OBSERVED **已实现**；公共频道无法证明真零或中断 |
| 数据质量 | Coverage、Quality、Age、Final、Revision | 判断特征是否可信；字段和公式**已实现**，五来源覆盖、质量分及逐来源状态**已实现**；缺心跳和CVD跨缺口状态仍待实现 |

示意记录（**示意数据，非实际行情**；展示已有字段形态，不证明该分钟质量可靠）：

```text
BTC-USDT-SWAP | 2026-11-05 10:00:00 UTC
price_close=100000 | volume=1200 | delta_usd=240000 | cvd=1800000
oi_change_pct=0.18 | funding_rate=0.0001 | obi=0.21
short_liq_usd=85000 | trade_status=VALID | book_status=VALID | oi_status=VALID
funding_status=VALID | liq_status=OBSERVED | coverage=1.0 | quality=1.0
is_final=true | revision_count=1
```

## 清洗流程

下图为目标流程；每一步的当前完成情况单独标注，输出中的book/OI/funding及多空比来源时间**已实现**，计算版本仍**待实现**。

```text
OKX 原始数据
    ↓
1. 原始数据标准化：Symbol、UTC 时间戳、数量单位、买卖方向、Schema
    ↓
2. 数据质量清洗：去重、异常检查、乱序处理、缺失识别、延迟检测
    ↓
3. 按分钟聚合与时间对齐：Trade 分钟聚合、OI/Funding as-of、L2 分钟末快照
    ↓
4. 特征计算：Delta、CVD、OI Δ、Basis、OBI、Liquidation Ratio
    ↓
market_features_1m：分钟特征 + 来源时间 + 数据质量 + 版本信息
```

- **已实现：** 采集适配与 Schema 校验、事件标识去重、延迟和乱序监控；按事件时间查询分钟成交、as-of 状态查询及基础派生计算。依据：`backend/collector/cryptofeed_wrapper.py`、`backend/collector/quality_monitor.py`、`backend/storage/models.py`、`backend/features/calculator.py`。
- **待实现：** 连续有效分钟 OI 变化、严格同瞬间收盘盘口（当前为收盘前分阶段采样）、其他来源时间及计算版本。现有质量日志与来源位不能替代这些能力。

## 各类数据的清洗规则

### 价格与成交量

**已实现：** 使用该分钟 `candles` 表的 1m K 线计算 OHLC 与合约成交量；当前 `volume_usd` 是逐笔成交名义金额之和。**已实现：** 以NUMERIC合约张数比较K线volume与sum(trades.quantity)，绝对容差1e-8张、相对容差1e-9，取较大值；不乘contractSize，不用美元金额或trade_count核对，不能把两种来源写成同一计算路径。

### Trade / Order Flow

**已实现：** 用交易所 Trade ID / 事件标识去重，避免重连重复统计；以 UTC 事件时间归分钟，接收时间用于监控。校验价格、数量、方向，按合约面值换算统一数量和美元名义金额；按分钟汇总主动买卖与成交次数。逐笔成交的主要用途是计算主动买卖结构。

`Delta_1m = BuyNotional - SellNotional`；`CVD_t = CVD_{t-1} + Delta_t`。**已实现：** CVD 以 UTC 自然日 0 点为累计起点，每日重置；正常路径累计与成交同事务维护的 `trade_notional_1m.signed_notional`，每个 symbol 每日最多 1440 行，避免扫描随时间增长的全天成交。未完成回填的日期仍使用原始成交查询；分钟内自身成交聚合保持不变。部署、回填和回退步骤见 [CVD_ROLLUP.md](CVD_ROLLUP.md)。跨日或任意窗口应累加 `delta_usd`，不能相减跨日 CVD，该滚动层**待实现**。

**已实现：** trade_status 区分 VALID/ZERO/PARTIAL/MISSING/INVALID/UNKNOWN。无K线为UNKNOWN；K线量严格为0且无成交为ZERO；量相等（容差内）为VALID；正量K线无成交为MISSING；成交量低于/高于K线为PARTIAL/INVALID。ZERO的买卖/净额/成交额/笔数为0，CVD保留当日运行值；0/0买卖比和平均成交额为NULL。其他状态不凭空填0；实际已有成交值保留，PARTIAL不是完整分钟。迟到成交与K线修复沿原失效重算路径更新状态。**待实现：** cvd_status及跨缺失区间的累计可靠性；当前CVD数值不等于完整覆盖证明。

### Open Interest

OI 是周期性状态快照，分钟内不能相加。**已实现：** 统一合约数量，取分钟结束前 5 分钟内最新状态；保留 OI 数量、OI USD、变化量和变化率。OI USD 受价格影响，研究真实仓位变化不能只看美元价值。

**已实现：** OI来源距收盘超过60秒标STALE，当前OI及其派生值为NULL，oi_time保留候选来源时间；5分钟回看不变，无候选为MISSING。**待实现：** 仅用**连续有效分钟**计算 `OI Delta = OI_t - OI_{t-1}`、`OI Change % = (OI_t - OI_{t-1}) / OI_{t-1} × 100%`。前值为上一分钟边界前 5 分钟内最新观测，不保证来自连续有效分钟。

**已撤销（`feat/retire-oi-direction`）：** `oi_direction`。
每张未平仓合约同时有多头和空头，价格与OI同向变化不能证明新增多头或空头。
该解释性标签可由已有数值精确重建，没有额外信息，因此从分钟代码、模型、API和表中移除。
历史复算公式（仅供审计与可选回填，不再作为分钟字段）：

```text
NULL         if oi_delta IS NULL or price_change_pct IS NULL
neutral      if oi_delta = 0 or price_change_pct = 0
long_build   if oi_delta > 0 and price_change_pct > 0
short_build  if oi_delta > 0 and price_change_pct < 0
short_unwind if oi_delta < 0 and price_change_pct > 0
long_unwind  if oi_delta < 0 and price_change_pct < 0
```

如需价格/OI共变描述，应在按读滚动层按窗口计算，使用`price_up_oi_up`等中性命名；**待实现**，本次不实现。
部署与回退顺序见[M2 API迁移说明](M2_API.md#撤销-oi_direction部署与回退)。

### 多空账户比

**已部署（5512582）：** 全体账户/大户账户比的采集与原始存储是P0；新增long_short_ratios表按(time,symbol,metric,period,receipt_timestamp)保存观测版本，ratio保持原值。大户指按仓位价值排序前5%的交易者，但这里的比值是账户数量比，**不是仓位金额比**，也不是liquidation_long_short_ratio。两接口period=5m，返回[ts,ratio]；limit默认/上限100，可用limit=5实测返回5条，不能把文档“最新1440条”当作一页1440条。

2026-11-07已完成20分53秒连续观测：4个新槽的24个品种/metric记录首次出现晚于ts 7.882至39.454秒，同ts累计219次改值。完整证据与全合约实盘数据见[LONG_SHORT.md](LONG_SHORT.md)。连续观测发现ts对应时间槽内反复改值且可能在ts+300秒后修订，因此不能把ts称为“该值已知的时刻”，也不能将首次写入值称为最终5分钟bar。表保留真实ts和实际receipt_timestamp；相对近期槽缓存末值改变时新增版本，同值跳过；重启缓存空时新receipt同值重插无害，不加比值查询。恢复补回的历史值只有补回时才被本系统看到。

**已实现、已部署（d93a8da）：** account_ls_ratio/top_account_ls_ratio、account_ls_status/top_account_ls_status、account_ls_time/top_account_ls_time。每metric在同一repeatable-read事务中，取period=5m、ts<=close、ts>close−30分钟、receipt_timestamp<=close的候选，先取最大ts，再取该槽最大receipt；三个指标共一条DISTINCT ON查询。receipt晚于close的首次值或修订一律排除。source time字段保存槽ts，不保存receipt。

来源年龄close−ts<=600秒为VALID；>600秒为STALE、值NULL但保留ts；30分钟内没有已知候选为MISSING、值与时间均NULL。600秒来自生产已知槽年龄约60–485秒，留出发布与轮询余量。历史NULL状态为未评估，不做回填；原有coverage/quality/source_flags/age_seconds仍只计五个分钟来源，完全不变。精确定稿界限、迁移/旧API回退及验证见[LONG_SHORT.md](LONG_SHORT.md)。

大户持仓比（金额）来自 `top_positions`。分钟行新增 `top_position_ls_ratio`（double precision）、`top_position_ls_status`（text）和 `top_position_ls_time`（timestamptz）。沿用上述 as-of 和时效规则。仅采集 K 线时为 NOT_COLLECTED，值与时间均为 NULL。历史行新增列保留 NULL。

### Funding / Basis

**已实现：** 9小时回看最新观测，funding_time保留真实来源时间，距收盘超过120秒标STALE并将费率及趋势置NULL，无候选为MISSING。保留回看范围只为辨别陈旧与缺失，不意味着9小时值仍有效。**待实现：** 特征适用时点、下次结算时间、预估/实际费率类型和结算状态。

资金费率不能相加，也不能按分钟平均后冒充结算费率；当前观测不得直接当作实际结算费率。

**已实现：** 标记价、指数价基础采样及各自来源时间。当前基差定义为 `basis_mark_index_bps = (标记价格 - 指数价格) / 指数价格 × 10000`，特征**已实现、已部署**（c0b14f3）：使用同 symbol、同分钟已确认 mark/index K 线收盘价，不用旧采样价配对；缺任一源为 MISSING，任一源存在修订标记为 INVALID。旧采样价配对时差阈值不属于当前实现，不能用最新价格对很久以前的价格。Spot Price 和永续减现货基差**暂不采集**，不能与标记价/指数价基差混在同一字段。

### L2 OrderBook

**已实现（preclose）：** 每个UTC收盘C之前，通过REST请求盘口（普通端点默认400档；覆盖不足时使用独立full路由），关闭WS books；C−24秒开始冷阶段，低成交额先采；C−2.5秒固定开始Top20热阶段，BTC/ETH先请求。采用66.7ms（15/s，官方40/2秒IP限额的75%）名义启动预算、独立端点会话和原排名来源。book_timestamp>C的响应拒绝；已在途响应可在C+5秒内返回，只要来源ts<=C。每品种每分钟一行，time=C−1微秒，book_timestamp保留真实ts，旧/回退WS行为NULL。**一分钟行只保存不晚于该分钟收盘的状态，禁止look-ahead。** 详见[BOOK_REST_CLOSE.md](BOOK_REST_CLOSE.md)。

失败最多重试一次且必须在C前发出；截止未到达的品种记not_reached，不写行，不沿用上一轮。计算器中：新REST行仅接受目标分钟，历史NULL行仍保留旧两分钟回看以保持重算兼容。缺失盘口字段为NULL。book_time=coalesce(book_timestamp,time)，距收盘超过30秒标STALE，仍保留盘口值但不计有效覆盖；这是24秒冷阶段提前量加余量。冷/热都是收盘前已知观测，receipt−book_timestamp用于既有质量检查；不是严格同一瞬间的所有品种同步状态。

基础校验保持非空、排序、唯一、非交叉及有限正档位。前10档深度、spread和OBI公式不变，分母为零返回NULL。±5/10/25bps原始带深度**已实现、已部署**（ef59268）；10bps USD深度、obi_10bps及其状态**已实现、已部署**（7305f9b）；±5/25bps特征、50bps采集、盘口序列INVALID和旧WS序列恢复仍待实现；book_status的VALID/STALE/MISSING已实现；普通端点默认400档，旧前20档保存与前10档特征口径不变；带覆盖不足不得视为完整带深度。


### Liquidation

**已实现：** 按事件标识去重，统一原始成交方向和被强平多空方向（sell 对应多头被平、buy 对应空头被平），转换美元名义金额；按事件时间归分钟，汇总多空金额、次数、失衡度与成交额比值。模型只接受 buy/sell，无法判定方向的记录不能强行归入多或空。与 OI 的比值**待实现**。

金额仅称为“公开观测到的清算量”，不能当作完整清算总额；未观察到强平不能用于证明没有发生。公开频道是否覆盖全部清算：**来源为用户资料，待核对 OKX 文档**。

**已实现：** liq_status=OBSERVED或NONE_OBSERVED；未见事件时金额、笔数、不平衡及比值均为NULL，不填0。公共频道不能据此证明真实零或采集中断，爆仓不计覆盖率分子或分母。

### 数据质量

**已实现：** coverage为五个真实来源（当前分钟K线、trades、OI、funding、book）的有效比例，分母5；trades仅VALID/ZERO有效，其余来源要求有K线或状态VALID。spot不再计入，爆仓无论有无事件都不影响覆盖。quality=coverage×（分钟内有severity=error日志时0.8，否则1.0）。这个简单分数表示可信来源占比，异常日志再减20%；不将年龄与覆盖重复加权，不把质量分解释为交易概率。坏分钟因PARTIAL/MISSING/INVALID/UNKNOWN或STALE失去对应来源，分数下降，详细生产证据、分布和消费者影响见[SOURCE_STATUS.md](SOURCE_STATUS.md)。

source_flags保留原位序：bit0当前K线存在，bit1成交VALID/ZERO，bit2有效OI，bit3有效funding，bit4有效book，bit5有清算观测；bit6现货始终0。故bit_count/7不再是coverage，取低5位计数/5才对应新coverage。历史行状态NULL表示尚未评估，不代表MISSING；旧quality/flags也仍是旧公式，feature drain自然重写，不另做回填。

age_seconds仍取所见来源的最大年龄（整秒、下限0；全缺失默认600），但book改用真实book_time，OI/funding用各自来源time，STALE候选也参与年龄并保留时间；K线视为描述至close。REST行的close−1µs标签不再掩盖盘口实际提前24秒。年龄不能独自解释有效性：例如funding正常50秒比新盘口更旧，是否有效以各自状态为准。

## 最重要的清洗原则

**清洗不是把所有异常值删除，而是判断数据是否足够可靠。0、NULL、STALE、INVALID 必须区别对待。** 否则案例和市场状态识别可能把“采集不到数据”误解成“没有交易活动”。下表是明确约束，不把目标规则视为全部已实现。

| 数据情况 | 处理 | 状态 |
|---|---|---|
| 重复 Trade ID | 去重，保留一条 | **已实现** |
| 迟到的成交 | 在允许修订窗口内重算并更新 Revision | **已实现**既有行失效与重算；本任务来源标记**已实现**。final 不等于关闭修订，当前不以 final 作为硬性截止 |
| OI 超过新鲜度期限 | 数值设为 NULL，标记 STALE | **已实现：** STALE与NULL |
| Funding 尚无有效记录 | NULL，标记 MISSING | **已实现：** MISSING与NULL |
| OrderBook 序列断裂 | 标记 INVALID，触发恢复流程 | 分钟状态及关联恢复流程**待实现**；不能把基础盘口校验等同于序列完整性证明 |
| 一分钟确实没有成交 | 在确认覆盖完整时，成交量可为 0 | **已实现：** K线确认ZERO后填0；无K线UNKNOWN，不能填0 |
| 一分钟采集服务中断 | 标记缺口，不把无数据当作 0 | **已实现：** 正量K线下无成交为MISSING，无K线为UNKNOWN；中断原因需心跳，仍待实现 |
| 数据仍可能被迟到事件修订 | provisional，完成校验后才 final | provisional/final 水位**已实现**；完整质量校验**待实现**，当前 final 不是质量可靠的证明 |

## 计算时机与注意事项

- **已实现：** 不做当前分钟持续增量计算。调度每分钟第 10 秒运行，初版目标分钟为 `now-2`（按分钟起点算约 2 分钟，实际距收线约 1 分 10 秒）；不能把“收线后约 2 分钟”理解为固定等待两分钟。迟到的新增基础数据使已存在的受影响分钟失效并重算，upsert 增加 `revision_count`。收线约 6 分钟后符合 `is_final` 条件（调度以 `now-7` 选取），对应分钟起点后约 7 分钟。`final` 表示已按规则完成计算，不代表以后绝不可能发现交易所数据错误或再次修订。预算和积压可能延后完成。
- **已实现（收盘前分阶段采样，2026-11-07部署96d24da）；当前范围：** 分钟末盘口不等于分钟内全过程，短暂撤单再恢复看不到。用户只看分钟结果，当前不做分钟内统计；未来如有需要，可增加分钟内最大值、最小值或变化统计，不必保存全部增量。
- **CVD失效拆分（已实现，部署状态见 [DATA_ARCHITECTURE.md](DATA_ARCHITECTURE.md)）：** 迟到成交只将本分钟加入整行失效；
  同UTC日的后续已存在分钟进入独立 `feature_cvd_invalidations` 队列。
  tick在既有全局feature作业锁内先执行集合SQL更新CVD，再处理整行重算；
  不改变其他来源horizon或历史失效积压。CVD仅在值变化时revision_count+1，is_final不动。
  ready_from之前用raw，之后用NUMERIC分钟汇总；先sum再float、乘合约大小。
  全行队列以first_minute CAS确认进度，并对当前最多60分钟前缀的重叠失效保留代际保护；
  远端尾部合并不再令已完成前缀丢失进度。依赖审计、竞态与部署/回退顺序见
  [CVD_INVALIDATION.md](CVD_INVALIDATION.md)。

- **已实现（保留策略）：** 基础数据只保留 7 天，过期后无法仅凭基础明细重算特征，所以特征行正确性优先；`market_features_1m` 保留 180 天；截面汇总使用 `market_features_status_1h`，`feature_hourly` 提供永久小时归档，两者均无自动过期策略。原始表、行情汇总和特征的现行策略见 [数据架构](DATA_ARCHITECTURE.md)。
- **已实现（技术选型与范围）：** 当前使用 pandas 和 numpy，不迁移 Polars；当前慢在按合约、按分钟查询的模式，主要成本在 SQL 查询，不在计算库。按分钟批量查询优化**待实现**，无需为此迁移 Polars；OI 继续使用实时流；盘口默认改为分钟收盘前 REST 采样。合约数量由 OKX 目录动态决定，不写死；289 仅为 2026-11-05 的任务背景快照，不是容量或覆盖保证。

验收目标（**待验收**）：收线后约 7 分钟内定稿，定稿特征行与基础数据核对一致，每分钟每个合约一行。5 秒延迟保留为监控参考，不作验收标准。

## 和 K 线的区别

| 数据 | 内容 | 主要用途 | 状态 |
|---|---|---|---|
| K 线（`candles`） | 开高低收和成交量 | 行情展示 | **已实现** |
| `market_features_1m` | K 线加成交结构、持仓、资金费率、盘口、爆仓和质量 | 市场结构研究、案例提取 | 基础特征**已实现**，增强项见状态表 |

**已实现（复用基础 K 线）：** K 线是特征的一部分，不需要另建一套 K 线。

一分钟行记录每分钟的状态与变化；OI、Funding、多空比等信号的变化应跨滚动窗口，并相对各自基准水平（base rate）解读。基础分钟记录已实现，多空比接入**已实现、已部署**（d93a8da），第一步滚动层已实现、已部署（2026-11-10，99eee86）；完整跨窗口信号分析待实现。

## 滚动特征层（第一步，按读计算）

**已实现、已部署（2026-11-10，99eee86）：** `GET /api/features/{symbol}/rolling?start=&end=&windows=15m,1h,6h,24h,72h`。
沿用 M2 鉴权，只读 `market_features_1m`；不查询基础表，不存滚动结果、不新增失效或写入。
start/end 必须是带时区、对齐分钟的时间，输出 `[start,end]` 每分钟一项（含两端），
`end−start<=24h`，因此最多1441项；默认全部五个窗口，支持选择或去重。
一次按 symbol、time 索引范围读取 `[start−maxW,end]`，无逐分钟SQL。
**左边界包含在读取中**，以取得首个输出 start 的最大窗口端点 `start−maxW`；
它不参与该窗口的求和。修订后的分钟行在后续读取中直接生效，不读取任何晚于 end 的行。

设 T 为输出分钟、W 为15/60/360/1440/4320分钟，窗口集合严格为 `(T−W,T]`，
预期恰好W行；端点单独取 T 和 T−W 两行，绝不把左端点算入和。
输出使用平铺字段名，窗口后缀为 `15m/1h/6h/24h/72h`，以下以 `{w}` 表示。

| 输出 | 有效条件与规则 |
|---|---|
| `delta_usd_{w}`、`volume_usd_{w}`、`buy_volume_usd_{w}`、`sell_volume_usd_{w}` | 同名分钟字段求和；trade_status=VALID且四字段均非NULL、有限，或ZERO（按真实0计入） |
| `long_liq_usd_{w}`、`short_liq_usd_{w}` | 同名分钟字段求和；liq_status=OBSERVED且两字段均非NULL、有限，或NONE_OBSERVED（按公开未观测到的0计入，不证明市场真零） |
| `trade_valid_minutes_{w}` / `liq_valid_minutes_{w}` | 各组有效分钟数0..W；缺行、无效状态、NULL状态不计入 |
| `trade_status_{w}` / `liq_status_{w}` | 全W分钟有效为VALID；有有效分钟但未齐为INCOMPLETE；有效分钟为0则MISSING |

只有全W分钟存在且整组有效才返回各自完整窗口和，否则为NULL，**不返回部分和**。
历史不足W也是INCOMPLETE（若无有效分钟则MISSING）。ZERO分钟有效且贡献0；
历史NULL状态不是ZERO。求和用Decimal精确前缀和，顺序不影响72h结果。

端点指标为 `price_change_pct_{w}`、`oi_change_pct_{w}`、
`bid_depth_10bps_change_pct_{w}`、`ask_depth_10bps_change_pct_{w}`，
均为 `(value_T/value_{T−W}−1)×100`，单位为百分数，与已有price_change_pct一致。
分别取price_close、oi、bid_depth_10bps_usd、ask_depth_10bps_usd；深度使用10bps字段，
不使用前10档深度。OI要求两端oi_status=VALID；深度要求两端book_status=VALID；
价格没有独立状态列，要求两端price_close非NULL且有限。所有端点值都须非NULL且有限。
两端行存在且book_status均为VALID时，若任一端点的10bps深度为NULL（例如带覆盖不足UNCOVERED），
该侧深度变化仍为NULL、状态为ENDPOINT_INVALID；book_status有效不代表价格带深度完整。
每个指标另有 `{metric}_{w}_status`，按以下顺序匹配，只有VALID返回数值：

1. ENDPOINT_MISSING：任一端点行缺失。
2. ENDPOINT_STALE：任一适用来源状态为STALE。
3. ENDPOINT_INVALID：任一适用来源状态不是VALID（含INVALID、MISSING、NULL），或值无效。
4. ZERO_BASE：基期端点数值为0，返回NULL，不能产生无穷大。
5. LOW_BASE：仅深度，基期为正且低于配置门槛（默认 $1,000），返回 NULL。
6. VALID：条件均满足，返回百分比变化。

#### 10bps 深度变化的 LOW_BASE 门槛

配置 `depth_change_min_base_usd`（环境变量 `DEPTH_CHANGE_MIN_BASE_USD`）默认
1000 USD，必须为有限正数。只检查各侧各窗口的 **T−W 基期端点**：
`0 < base < threshold` 返回 `LOW_BASE`，变化值为 NULL，不能当作 0 或截断百分比。
基期恰为阈值可 VALID；基期 0 仍为 ZERO_BASE；终值薄不受门槛限制，例如
$50,000 → $200 仍为 VALID（−99.6%）。价格和 OI 的变化规则不变。

rolling 与 SQL 截面路径共用稀疏端点计算函数，并从 API Settings 传入同一门槛；
不增加 SQL 查询或修改小时汇总。市场截面表格/Inspector 与合约详情滚动矩阵显示
“基数小”，tooltip 为“T−W 端点 10bps 深度低于 $1,000，百分比无意义”。
当前 API 不暴露门槛，前端解释使用默认常量；自定义门槛时前端常量需同步。
LOW_BASE 和其他非 VALID 状态一样不参与排序数值、统计和热力着色，排序置于有效值之后；
compact 的不完整窗口及其 sibling 规则不变。案例表示未消费这些滚动深度字段。

此规则已实现（1608c50a，部署状态见 [DATA_ARCHITECTURE.md](DATA_ARCHITECTURE.md)），会改变薄合约哪些变化值可判为 VALID。
这些都是按读计算指标，不改变已存分钟数据，不需要迁移或历史回填。

生产观测（2026-11-15，289 合约、24 个整点的 1h 买侧变化）：10bps 单侧深度
中位数约 $870，5% 的行低于 $6，1% 为 0。极小正基数把百分比放大为噪声，
$1,000 是本次采用的分界：

| 基期深度 | n | 绝对变化中位数 % | p99 % | 最大 % | 绝对变化 >100% 占比 |
| --- | --- | --- | --- | --- | --- |
| < $100 | 860 | 643 | 442,856 | 22,133,709 | 71% |
| $100–1k | 2,630 | 75 | 1,266 | 5,894 | 27% |
| $1k–10k | 2,275 | 45 | 323 | 1,510 | 8% |
| $10k–100k | 511 | 28 | 211 | 341 | 5% |
| ≥ $100k | 211 | 19 | 179 | 208 | 2% |

滚动行 `is_final` 的本次修正**已实现、已部署（2026-11-10，558b79a）**：设maxW为所选最大窗口，
只有 `[T−maxW,T]` 每个分钟均settled才为true，涵盖全部求和集合和端点。
已有行仅当自身is_final is True才settled；provisional已有行始终使滚动行is_final=false。
缺失行m仅当 `m+1分钟 <= now−FEATURE_HOLE_REPAIR_WINDOW` 才settled；
共享正常补洞窗口为60分钟，等号计settled，较新的缺口仍可能被正常补洞写入。
now为纯函数显式时区感知参数，路由传入当前UTC时间，不取整；未来缺口不settled。
缺失行settled不改变任何数值、valid_minutes或状态：仍可为INCOMPLETE、MISSING、
ENDPOINT_MISSING，数值仍为NULL；不能把缺失视为有效0或provisional。
无历史时仍输出请求的每分钟，是否final取决于缺口是否已过上述补洞窗口。
已知例外：重启时24h启动补洞仍可能补写较老缺口；迟到来源也能通过失效重算修订final行。
因此final滚动值和final分钟行一样可变，并非不可变承诺；本次不修改这些补洞或修订行为。
响应模型沿用Pydantic `extra="forbid"`；仅输出所选窗口字段。实现是确定性纯函数，
处理一个品种24h输出时线性建立精确前缀和与端点缓存，再按分钟与窗口取差。

跨品种截面第二步（状态感知小时汇总 `market_features_status_1h`）已实现，现行部署状态见 [DATA_ARCHITECTURE.md](DATA_ARCHITECTURE.md)；滚动结果存储及完整案例分阶段待实现。

### 跨品种截面（按读计算，第一步）

第一步已部署（12891a0）；第二步（`market_features_status_1h`）已实现，现行部署状态见 [DATA_ARCHITECTURE.md](DATA_ARCHITECTURE.md)。
`GET /api/features/cross-section?time=&windows=` 在同一输出分钟T，
为读取范围内出现过的每个品种输出一行，按symbol排序；没有任何行则返回空列表。
某品种在T缺行仍保留：端点为ENDPOINT_MISSING，若整个所选窗口没有有效组分钟则为MISSING；
部分有效分钟为INCOMPLETE，缺失不会补成有效零。

windows与单品种滚动接口共用解析和默认值15m/1h/6h/24h/72h。
所有所选窗口均有价格、OI、买卖10bps深度的端点变化及各自状态；
15m/1h/6h/24h/72h 均输出 trade/liq 和、valid_minutes 与组状态；选24h另有oi_acceleration_24h及其状态。
字段名称、单位、状态优先级及ZERO/NONE_OBSERVED有效分钟规则与滚动层相同。
截面组和使用数据库的**双精度float8 SQL sum**，而非滚动接口的精确Decimal前缀和：
数值最后几位可能不同，且不保证跨物理行顺序逐bit稳定；NULL与有效分钟/状态规则不变。
原因是共享2核主机上，逐品种Decimal计算及密集行解码会阻塞API事件循环数秒；
SQL聚合只返回每品种的汇总行，将端点计算和响应组装留在Python。
未选窗口字段不返回；响应模型关闭额外字段，**不包含 funding_percentile_7d**（精确分位不能由小时 partial 重建）。

显式time必须带时区、分钟对齐且不晚于now，否则422。省略时取(now−30min,now]
内至少有一行is_final=true的最新分钟；较新的provisional行不会占用该时间，没有候选则404。
这不保证该分钟所有品种均final，具体以每行的is_final为准；认证沿用M2。

读取最多两条SQL，省略time时额外一条有界查找。第一条在各所选窗口左界处分成互不重叠的区间：
短窗口仍读原始分钟；24h/72h 中完整且结束不晚于 `settle_from(now)` 所在小时起点的小时，
还必须位于物化水位线wm之前，才从新的 `market_features_status_1h` 读取。
每段小时范围为[first,max(first,min(last,wm)))，其余部分全部读取原始分钟（左侧不足60分钟，
正常刷新时右侧含尚未settled的约2小时；默认已有6h原始区间时复用其partial，不重复计数）。
跨窗口边界切开的小时也走原始边缘，确保每个partial完全落在某个窗口内。
稳态原始表仅按必要的分离边缘范围扫描；从未刷新或水位线落后时，
回退范围可扩大至整个24h/72h窗口。
同一SQL中以 UNION ALL 合并原始和小时 partial，再按symbol汇总，
Python只接收 O(symbols) 行；第二条 time=ANY 仅读精确端点列及is_final，
选24h再加T−720。不传输密集行、不逐品种调用rolling。

`market_features_status_1h` 按UTC小时bucket、symbol分组，含：
present_minutes=count(*)、all_final=bool_and(is_final IS TRUE)；
trade_valid_minutes（ZERO，或VALID且四个成交字段同时有限）、
liq_valid_minutes（NONE_OBSERVED，或OBSERVED且两个清算字段同时有限），
以及delta_usd/volume_usd/buy_volume_usd/sell_volume_usd/long_liq_usd/short_liq_usd的float8和。
仅VALID/OBSERVED且组内全部字段有限的行贡献和；有效零状态只计数、贡献0，
即使其底层载荷是NULL/NaN/±Infinity。有限性判断统一用 `abs(x) < 'Infinity'::float8`。
每组总有效分钟数等于W才VALID且返回和（全零返回0）；>0但不足W为INCOMPLETE，
0为MISSING；后两者值均NULL，缺口不能补成有效零。

`is_final` 的输入集合现在为完整 **[T−maxW,T]**，maxW为最大所选窗口：
组合小时all_final与原始部分all_final，并比较尚未settled区间的存在分钟数与应有分钟数。
已有provisional行始终使其false；缺行只有在minute+1min≤now−60min时settled。
T−maxW这一行只影响finality/端点，不参与任何和。选择72h时与rolling的区间规则一致；
未刷新小时的历史修订滞后也可能影响finality，见下文。

#### 小时汇总迁移、回填与已知滞后

迁移 `scripts/migrate_feature_status_1h.sql` 幂等创建连续聚合，
`materialized_only=true`、WITH NO DATA，不执行任何物化；init_db.sql镜像同一定义。
新装环境先运行migrate_m2及来源状态迁移，再运行本迁移。
不改旧5m/1h/1d聚合、原始列或写入器；保留Timescale默认group索引，不新增索引或保留策略。
策略start_offset=4 days、end_offset=1 hour、每5分钟执行：
[H,H+1h)到H+2h才可进入刷新，此时最后一分钟已越过60分钟修复窗。

初始回填用 `psql -X -v ON_ERROR_STOP=1 -f scripts/backfill_feature_status_1h.sql`，
从首个原始UTC自然日逐天到floor(now−1h)，每个CALL独立自动提交；
脚本回显每天边界与耗时，允许重跑，禁止包在事务内。
回退先切换不依赖长窗口汇总的调用方，再执行rollback_feature_status_1h.sql（先移除策略再drop视图）。

**已知滞后：** 大约2小时前且已经物化、并由本次请求的小时段读取的分钟修订，
24h/72h截面和、计数及其状态/finality
在下一次刷新后才反映（正常策略节奏≤5分钟；任务积压会延迟）。
超过4天的历史回填不会被策略覆盖，必须手工对对应小时范围执行
`CALL refresh_continuous_aggregate('market_features_status_1h', start, end)`，在事务外按天执行。
视图本身只读物化表，不使用Timescale实时聚合分支。截面SQL同一语句内从
`_timescaledb_catalog.continuous_agg`按视图schema/name查mat_hypertable_id，
用`_timescaledb_functions.cagg_watermark(integer)`及`to_timestamp(bigint)`取得wm，
通过物化CTE仅求值一次；没有额外查询。依赖TimescaleDB **2.17.2内部接口**，
版本固定，升级必须复核目录、函数签名及语义；契约测试不兼容时明确失败，
目录缺失也报错，不能静默降级。
从未刷新时wm为极小时间值，全部走原始分钟；水位线落后时，wm之后到last之间
也走原始边缘回退。因此刷新任务停摆时，新增未物化区间仍能正确计算，但原始扫描会扩大、查询变慢；
已物化部分的历史修订仍受上述刷新滞后规则影响。
已经物化的旧小时在刷新前仍为旧值。
rolling接口始终读原始分钟，不受此聚合滞后影响。

生产观测（2026-11-11，289个品种，单分钟截面；本任务未访问生产）：

| 读取 | 行数 | DB时间 |
|---|---:|---:|
| 六个时间戳端点，time=ANY | 1,734 | 3ms |
| 1h和 | 17,340 | 41ms |
| 6h和 | 104,040 | 218ms |
| 24h和 | 约416k | 约0.9s（估计） |
| 72h和 | 约1.25M | 约2.6s（估计） |
| funding 7d | 约2.9M | 约6s（估计） |

上表记录第一步直接扫描分钟的历史成本。第二步 `market_features_status_1h` 的 24h/72h 和已实现（部署状态见 [DATA_ARCHITECTURE.md](DATA_ARCHITECTURE.md)）；funding 分位仍不提供。下表保留上线前的读取预算记录：

| 第二步读取 | 行数预算/验证状态 | 耗时 |
|---|---|---|
| 小时partial | 每品种每完整小时1行，实际行数待EXPLAIN验证 | 待测 |
| 原始边缘 | 默认≤6h区间加长窗口左边缘，互不重叠 | 待测 |
| 稀疏端点 | 默认每品种7个时间戳 | 待测 |
| 默认响应（含Python/序列化） | 289品种×80h+，目标总计<600ms、SQL<300ms | 待测 |
上表是数据库读取成本，不是包含Python计算和JSON序列化的API延迟承诺。

**`oi_acceleration_24h` 已实现、已部署（2026-11-11，adcbc01）；定义由用户于2026-11-11批准。**
使用合约OI（`oi`），端点为T、T−720分钟、T−1440分钟：

```text
oi_acceleration_24h = (ln(oi_T / oi_{T−12h}) − ln(oi_{T−12h} / oi_{T−24h})) × 100
```

单位为**对数变化的百分点**。正数表示最近12h的OI增长更快，或下降更慢。
字段仅在所选windows包含`24h`时出现；默认窗口列表包含24h，其他窗口不附带此字段。
`oi_acceleration_24h_status`复用EndpointStatus，对三个端点一起按顺序判断：
任一行缺失为ENDPOINT_MISSING；否则任一oi_status=STALE为ENDPOINT_STALE；
否则任一oi_status不是VALID（含NULL）或oi非有限/NULL为ENDPOINT_INVALID；
否则**任一端点oi<=0**为ZERO_BASE，当前OI非正也包括在内，因为对数分子同样无定义；
最后才为VALID。只有VALID返回数值，其余为NULL，不返回inf或NaN。
实现复用现有OI端点缓存，使用math.log的差计算两个对数变化，避免中间比值上溢/下溢；
与存储DOUBLE上的SQL ln比值公式对照，采用绝对误差1e-9、相对容差0。
现有is_final规则不变：选择24h时`[T−maxW,T]`已包含三个端点。

生产观测：289个品种在2026-11-10 05:00、17:00及11-11 05:00 UTC的|acc|中位数
2.98–3.46、p90为8.99–10.27；端点平移1–2分钟的变化中位数0.07–0.13、p90为0.44–0.62，
噪声约为典型值的2–4%，因此采用单分钟端点，不做回归或平滑。
第一步不完成完整多窗口研究体系；原有5m/1h/1d聚合亦不等同于上述滚动值。

### 7天资金费率分位（按读计算）

**`funding_percentile_7d` 已实现、已部署（2026-11-11，cab0955）；定义由用户于2026-11-11批准。**
同品种样本为分钟行 `(T−10080分钟,T]` 中funding_status=VALID且funding_rate有限的值；
T包含、左边界不包含，缺失/STALE/NULL状态及非有限值不入样本，有效数为n。
cur为T行funding_rate，按存储DOUBLE精确比较，不取整、不设比较容差：

```text
funding_percentile_7d = 100 × (count(v < cur) + 0.5 × count(v == cur)) / n
```

使用mid-rank处理大量并列：23个采样品种中，最常见基准费率占比最高92%；
4h合约常见0.005%、8h合约常见0.01%。全样本相同则恰为50；有效值范围严格(0,100)，
50代表中间水平。取分钟观测而非已结算费率：7天仅21或42个结算点，且当前并未保存结算值。

新Literal `FundingPercentileStatus`独立于EndpointStatus，状态按以下顺序：
T行缺失为ENDPOINT_MISSING；T行funding_status=STALE为ENDPOINT_STALE；
其他非VALID状态（含MISSING/NULL）或T费率NULL/非有限为ENDPOINT_INVALID；
否则n<9072（10080的90%）为INSUFFICIENT_HISTORY；最后才为VALID。
只有VALID输出数值，其余NULL；费率0是有效样本。生产状态从11-06 02:36开始，
首个VALID预计约2026-11-12 09:48 UTC出现。

API任何windows选项均返回这两个字段。原ROLLING_QUERY范围不扩大；另一次轻查询
读取同symbol的`[start−10079分钟,end]`四列time/is_final/funding_rate/funding_status，
因此每请求恰为两条SQL。计算用滑动有序列表插入、移除过期样本及bisect计秩，
不为每个输出重扫10080行。纯函数funding_rows=None时不计算、字段unset，行为兼容旧调用。

is_final除原分钟区间规则外，还要求该7天集合的所有已有行均is_final=true，
即使该行funding状态无效、未入样本也如此；缺失分钟仍按收盘早于或等于now−60分钟
settled，沿用unsettled前缀和。恰在T−10080的行不属于此集合；不读取未来值。
不新增schema、持久化、collector或分钟行写入。

已知局限：这是单品种、每结算周期费率的秩，周期变更时窗口会混合不同尺度；
截至2026-11-11的7天中，AKE、HUMA、INIT（289品种中的3个）发生过周期变化。
完整修复需在每分钟行保存对应结算间隔，作为独立后续步骤；与下述结算时间语义冲突一并处理。

## 部署前 basis / OBI 补评估

**已执行（2026-11-11）**；工具随main `f2acb3f`部署。
本次basis执行范围为2026-11-05 06:58至2026-11-08 04:45 UTC，读取同分钟已确认
mark/index K线及修订标记，复用live的basis_features，不使用receipt过滤。
OBI仅在--apply时限于2026-11-08 **12:33–15:15 UTC**；dry run允许start不早于12:33且end不晚于now，用更晚已填充行检查等价。复用计算器同一盘口选择、book_status与
book_band_features，使用与runtime一致的离线contractSize快照。
更早盘口没有±10bps带深度、仅有20档快照，不能据此推导；这些历史行继续NULL=未评估。
范围均为[start,end)，不是补写缺失的分钟特征行。

工具默认dry run，打印读取数、NULL状态候选数、候选的预计状态分布；对已有状态的行
重算并逐列比对，报告一致/不同数量及最多10个不同的(time,symbol)键。
--apply才写，每批只更新所选特征的四列及revision_count+1；不改is_final或其他字段。
UPDATE仍要求该特征status IS NULL，并发live先完成的行跳过；每批事务使用READ COMMITTED，
不把读到的NULL状态当成写许可。成功批次已提交，可恢复重跑，已评估行不会再写。
默认60分钟一批，批间暂停1秒；lock_timeout=2s，初次失败后最多重试3次（共4次尝试），
耗尽则报错停止，该失败批次全部回滚，先前成功批次保留。
不刷新5m/1h/1d连续聚合，它们不含这些列；不调用交易所、不派生20档的带深度。

运行步骤及精确命令见[M2运行说明](M2_API.md#basis--obi-历史补评估)。

### 生产执行记录（2026-11-11 UTC）

**已执行（2026-11-11）**。由架构审查人员执行并核对生产；main `f2acb3f` 的API镜像于04:41重建并重启。本次文档任务未访问生产。

写入前dry run：

| 检查 | 范围 `[start,end)`（UTC） | 一致 | 不同 |
|---|---|---:|---:|
| basis已填充日 | 2026-11-08 05:00–2026-11-09 05:00 | 416,160（全部比较行） | 0 |
| basis回填范围内已填充行 | 2026-11-05 06:58–2026-11-08 04:45 | 9,534 | 0 |
| OBI | 2026-11-08 12:33–2026-11-09 00:33 | 163,073 | 0 |

实际apply：

| 特征 | 范围 `[start,end)`（UTC） | 执行时间（UTC） | 写入行数与状态 | 锁超时 |
|---|---|---|---|---:|
| basis | 2026-11-05 06:58–2026-11-08 04:45 | 04:47–05:05，1,091秒 | 1,200,162，全部VALID | 0 |
| OBI | 2026-11-08 12:33–15:15 | 05:06–05:07 | 45,007：VALID 44,575，ZERO 432（0.96%；live ZERO约1.2%） | 0 |

执行后核对：全表`basis_status`为NULL的行数为0；`obi_10bps_status`为NULL仍有1,344,938行，
仅分布于2026-11-05 06:58至2026-11-08 12:32。这些行是**未评估**：来源没有±10bps带深度、
只有20档快照，因此有意保留NULL，不作推导。
回填行的`revision_count`增加1；识别依据为对应时间范围及该特征status在运行前为NULL。
合约面值来自一次`dump_contract_sizes`导出，共289个品种，文件保存在仓库外。

## 四层职责

```text
基础数据层：市场实际发生了什么（已实现）
    ↓
market_features_1m：每一分钟的市场结构是什么（基础已实现，增强待实现）
    ↓
案例与研究层：某次行情前后，市场结构如何演变（窗口快照已实现，分阶段案例待实现）
    ↓
状态与分析层：当前结构与历史哪些情况相似（相似检索已实现，Composite State 待实现）
```

**完整滚动与案例分阶段设计（第一步滚动层已实现、已部署（2026-11-10，99eee86），OI加速度已实现、已部署（2026-11-11，adcbc01），funding分位已实现、已部署（2026-11-11，cab0955），截面第一步已部署（12891a0），第二步代码已实现、轻量数据库验证通过，性能与全量待验证、未部署，其余待实现）：** `market_features_1m` 不等于案例特征库。`oi_change_6h`、`oi_acceleration_24h`、`ask_depth_change_1h`、`funding_percentile_7d` 应在分钟数据之上做 15m / 1h / 6h / 24h / 72h 跨分钟滚动计算，再进入案例 PRE / TRIGGER / EVENT / POST 结构；现有 5m/1h/1d 聚合和案例窗口均值不等于这些研究特征。

**分层原则（基础层已实现，完整案例结构待实现）：`market_features_1m` 负责准确记录每分钟的市场结构；案例层负责把连续的分钟结构转换成可比较的历史案例。** 两层分开，修改案例提取方法或增加分析时，不需要重新定义基础行情数据。

## 状态对照表

| 设计点 | 状态 | 核对位置（相对仓库根目录） |
|---|---|---|
| 分钟 OHLC、主动买卖、日内 CVD、OI、费率、爆仓 | **已实现、已部署**；限制见上表 | `backend/features/calculator.py:102`；`backend/features/calculator.py:154`；`backend/features/calculator.py:177`；`backend/features/calculator.py:202`；`backend/features/calculator.py:231`；`backend/features/calculator.py:253` |
| 初版、定稿、迟到修订 | **已实现、已部署**；final 仍可修订 | `backend/features/runtime.py:172`；`backend/features/calculator.py:309`；`backend/features/invalidation.py:49` |
| 前 10 档 OBI | **已实现、已部署** | `backend/features/calculator.py:240` |
| 盘口对齐收盘 | **已实现、已部署**（96d24da）；收盘前分阶段观测，非所有品种同瞬间；历史 NULL 行保留旧回看 | `backend/collector/book_rest.py:287`；`backend/features/calculator.py:403` |
| 5/10/25/50 bps 深度及 `obi_10bps` | ±5/10/25bps 原始深度**已实现、已部署**（ef59268）；10bps 双侧 USD 深度、OBI、状态**已实现、已部署**（7305f9b）；±5/25bps 特征、50bps 采集**待实现** | `backend/collector/book_depth.py:13`；`backend/storage/models.py:130`；`backend/features/calculator.py:63`；`backend/features/models.py:43` |
| `basis_mark_index_bps` | **已实现、已部署**（c0b14f3）；同分钟已确认 mark/index 收盘价；历史回填**已执行（2026-11-11）**，全表basis_status NULL为0 | `backend/features/calculator.py:14`；`backend/features/calculator.py:275`；`backend/features/calculator.py:400`；`backend/features/models.py:73` |
| 各来源时间字段 | **已实现**book_time/oi_time/funding_time、account_ls_time/top_account_ls_time；basis按分钟键对齐；其他来源时间及计算版本未扩展 | `backend/features/calculator.py:102`；`docs/SOURCE_STATUS.md` |
| 计算版本 | **待实现（分钟行）**；案例表示版本不能代替计算版本 | `backend/features/models.py:10`；`backend/cases/representation.py:8` |
| 质量分有区分度 | **已实现**：五来源可靠覆盖比例，异常日志乘0.8；有界实数样本重算见SOURCE_STATUS.md | `backend/features/calculator.py:102`；`docs/SOURCE_STATUS.md` |
| 按分钟批量计算（一次查询算完同一分钟所有合约） | **待实现**：当前按合约、按分钟查询是主要计算成本；据 2026-11-05 隔离环境重启样本实测，一轮 2550 次计算约执行 25500 条 SQL。应优化查询模式，因此不需要迁移 Polars | `backend/features/runtime.py:302` 的逐合约调用；`backend/features/calculator.py:347` 的来源查询 |
| CVD 缺失分钟标记 | **待实现** | `backend/features/calculator.py:102` 累加分钟成交汇总；未覆盖日期回退原始成交 |
| Squeeze | **待实现** | `backend/features/models.py:10` 无相关输出字段 |
| 流动性评分 | **待实现** | `backend/features/models.py:10` 无 `liquidity_score` |
| 滚动特征 | 60 分钟波动率**已实现**；第一步窗口和与端点变化**已实现、已部署（99eee86）**；OI加速度`oi_acceleration_24h`**已实现、已部署（2026-11-11，adcbc01）**；funding分位**已实现、已部署（2026-11-11，cab0955）**，其余研究指标**待实现** | `backend/features/calculator.py:159`；`backend/cases/representation.py:26-35` 当前为窗口均值 |
| 跨品种截面 | 第一步已部署（12891a0）；第二步状态感知小时汇总（`market_features_status_1h`）及 24h/72h 组和已实现，现行部署状态见 [DATA_ARCHITECTURE.md](DATA_ARCHITECTURE.md) | `backend/features/cross_section.py`；`backend/api/routes/m2.py` |
| Funding分位 `funding_percentile_7d` | **已实现、已部署（2026-11-11，cab0955）**；2026-11-11用户批准，7天VALID有限分钟费率mid-rank、9072样本门槛，任意windows均输出；周期变更混合尺度的完整修复待实现 | `backend/features/rolling.py`；`backend/api/routes/m2.py` |
| OI加速度 `oi_acceleration_24h` | **已实现、已部署（2026-11-11，adcbc01）**；2026-11-11用户批准，三个合约OI端点的12h对数变化差，单位为百分点，仅24h选项输出 | `backend/features/rolling.py:50`；`backend/features/rolling.py:130` |
| 案例 PRE / TRIGGER / EVENT / POST | **待实现**；当前窗口快照与案例服务**已实现** | `backend/cases/representation.py:26`、`backend/cases/service.py:61` |
| Composite State | **待实现**；已有相似检索不等于复合状态 | `backend/opportunities/service.py:13`、`backend/features/models.py:10` |
| 各来源状态（VALID / MISSING / STALE / INVALID） | **已实现**逐来源状态，历史NULL为未评估；book序列INVALID仍待实现 | `backend/features/calculator.py:102`；`docs/SOURCE_STATUS.md` |
| 无成交与采集中断区分 | **已实现**K线核对的ZERO/MISSING/UNKNOWN；不提供中断原因证明 | `backend/features/calculator.py:102`；`docs/SOURCE_STATUS.md` |
| 无爆仓与采集缺失区分 | **已实现**OBSERVED/NONE_OBSERVED，不能证明真零或中断，不计覆盖 | `backend/features/calculator.py:102`；`docs/SOURCE_STATUS.md` |
| OI 新鲜度与连续有效分钟变化 | **已实现**60秒STALE并置NULL；**待实现**连续有效分钟变化，前值算法不变 | `backend/features/calculator.py:102`；`docs/SOURCE_STATUS.md` |
| Funding / 盘口新鲜度与序列状态 | **已实现**funding120秒、book30秒状态；STALE书值保留，funding置NULL；book序列INVALID仍待实现 | `backend/features/calculator.py:102`；`docs/SOURCE_STATUS.md` |
| oi_direction | **已撤销（`feat/retire-oi-direction`）**；多空标签不能由价格/OI符号证明，且可由保留数值精确重建；历史公式见上文 | `backend/features/calculator.py:202`；`scripts/migrate_retire_oi_direction.sql:5` |
| 机会发现质量过滤有效性 | **已实现**来源变化影响平均quality；历史/新公式混合、案例表示版本与阈值校准需后续评估 | `backend/features/calculator.py:102`；`docs/SOURCE_STATUS.md` |
| 基差价格时间差校验 | **已实现、已部署**同分钟键约束与修订检查；当前不是旧采样价时差阈值方案 | `backend/features/calculator.py:14`；`backend/features/calculator.py:275`；`backend/features/calculator.py:400` |
| 合约规格版本化 | **待实现**：无持久化历史规格；当前 contractSize 用于历史回算，存在单位解释风险 | `backend/features/runtime.py:42` |
| 多空账户比（全体 / 大户） | 采集**已实现、已部署**（5512582）；六个分钟字段、receipt as-of、600秒STALE **已实现、已部署**（d93a8da）；五来源质量口径不变 | `backend/storage/models.py:156`；`backend/features/calculator.py:263`；`backend/features/calculator.py:389`；`backend/features/models.py:67` |
| OI 多口径 | **待实现**：缺交易所 oiCcy、oiUsd 与原始单位 | `backend/storage/models.py:107` |
| Funding 结算字段 | **待修正**：raw funding_rates.next_funding_time实际优先保存OKX nextFundingTime，为即将结算之后的下一次结算；2026-11-11 06:30 BTC记录16:00，当前观测费率实际08:00结算，模型“next settlement”描述冲突，须与分钟结算间隔记录一并修正。独立结算时间、费率类型、状态及公式字段仍待实现 | `backend/storage/models.py:100` |
| 锚定 pacer 与 sweep 诊断 | **已实现、已部署**（a022fe7 / f20f10e）；最多0.2秒追赶，books滚动2秒最多32次 | `backend/collector/book_rest.py:42`；`backend/collector/book_rest.py:218` |
| 盘口 hedge | **已实现**（96a2fb5、413e398）；随 Collector 镜像**已部署但生产关闭**，默认false | `backend/collector/book_hedge.py:31`；`backend/config/settings.py:95` |
| 第一步滚动特征（按读计算） | **已实现、已部署（99eee86）**；五窗口严格完整和、端点变化、组状态；finality修正**已实现、已部署（2026-11-10，558b79a）**；不存储 | `backend/features/rolling.py:126`；`backend/api/routes/m2.py:119` |
| 部署前 basis / obi 历史回填 | **已执行（2026-11-11）**；basis写入1,200,162行，OBI在2026-11-08 12:33–15:15 UTC写入45,007行；更早OBI保留1,344,938行NULL=未评估，详见执行记录 | `scripts/backfill_basis_obi.py`；`backend/features/calculator.py:102` |

旧示例代码、Python 模型、SQL、API、前端组件和分阶段路线图已删除，历史版本保留于 git `cd2843a`。

### 参考币成交语义（2026-11-22，已实现，部署状态见 [DATA_ARCHITECTURE.md](DATA_ARCHITECTURE.md)）

`NOT_COLLECTED` 表示历史参考区间内按设计不采集成交，不等于 MISSING/ZERO。
成交相关字段为空，coverage 分母从 5 降为 4；参考分钟以及当日恢复 full 后的
CVD 为空，后者 `cvd_status=INCOMPLETE_DAY`。原有 source_flags bit 0 是 K 线、
bit 1 是成交，保留该定义。窗口含未采集分钟不返回部分成交和，参考币不参与
截面/榜单。小时 cagg 不改定义，读者用历史区间交叠判定未采集。
部署、历史模式 API、读者清单及测试见 [REFERENCE_SYMBOLS.md](REFERENCE_SYMBOLS.md)。
