# SentinelPerp 数据架构与采集优先级

## OKX 采集清单与清洗规范

**其余章节如有冲突，以本节为准。** 本节按 **已实现 / 已部署 / 待实现 / 暂不采集** 区分代码现状、架构审查核对生产镜像的部署状态与目标；下文旧示例和路线图仅为历史设计，不是当前表结构或迁移脚本。先确定采集清单和清洗规范，再决定存储时间；优先核对现有表缺失字段，不继续按数据概念新增表。

### 分级原则与范围

- **P0 必须采集（目标，部分待实现）：** 直接支持涨跌事件、OI、多空比、CVD、Funding、Basis、盘口和清算研究；多空比、Funding 与 OI 是核心信号。
- **P1 补充采集（待实现）：** 解释 P0 无法解释的现象，或补充市场环境。
- **P2 暂不采集：** 当前研究价值有限，或成本明显高于收益。
- **已实现：** OKX 加密货币 USDT 永续为主市场，目录动态发现活跃、线性、USDT 结算且 `instCategory=1` 的合约，不固定合约数量。其他交易所、股票和商品**暂不采集**。
- **现货暂不采集，不设排期：** 先把永续合约数据整理好，之后再评估。当前范围只有 OKX USDT 永续合约，优先完善合约信息（含规格版本化）、K 线、成交、OI、Funding、Mark / Index、L2、爆仓的字段和清洗规则。

### 采集清单

来源列列出目标接口类别，不代表所有 REST / WS 均在使用；OI继续使用实时流，盘口默认收盘前REST采样。

| 优先级 | 数据 | OKX 来源 | 范围 | 用途 | 当前状态 |
|---|---|---|---|---|---|
| P0 | Instruments 合约信息 | Public Instruments REST / WS | 永续 | 合约单位、精度、上下架 | 永续经 CCXT REST 目录发现**已实现**；规格持久化与版本化**待实现** |
| P0 | K 线 OHLCV | Candles REST / WS | 永续 | 价格及涨跌事件 | 永续 WS 与 REST 缺口回填**已实现** |
| P0 | Trades 逐笔成交 | Trades WS；REST 用于缺口修复 | 永续 | Delta、CVD、成交结构 | 永续 WS 与 REST 整分钟修复**已实现** |
| P0 | Open Interest | REST / WS | 永续 | 杠杆仓位变化 | WS **已实现**，不改用 REST；多口径字段保留**待实现** |
| P0 | Funding Rate | REST / WS | 永续 | 资金费率及拥挤程度 | WS 观测费率**已实现**；完整结算字段**待实现** |
| P0 | Mark / Index Price | REST / WS | 永续 | Basis、价格偏离 | 两个批量 REST 每分钟采样**已实现**；同分钟已确认 mark/index K线基差及修订检查**已实现、已部署**（c0b14f3），不使用旧采样价配对 |
| P0 | Order Book L2 | 收盘前 Books REST（WS为可选回退） | 永续 | OBI、流动性、盘口深度 | 收盘前REST采样**已实现、已部署**（96d24da）；±5/10/25bps原始深度**已实现、已部署**（ef59268）；10bps特征**已实现、已部署**（7305f9b）；±5/25bps特征、50bps采集待实现 |
| P0 | Liquidation | Liquidation Orders WS | 永续 | 强平活动、Squeeze 研究 | WS 与 REST 追补**已实现**；原始消息和破产价格保留**待实现** |
| P1 | Tickers | REST / WS | OKX USDT 永续 | 最新报价、24h 排名校验 | 专门采集**待实现**，现有分钟 K 线排名不等于 Tickers 采集 |
| P0 | 多空账户比（全体 / 大户） | Rubik contracts REST，按 instId、period=5m | OKX USDT 永续 | 与 Funding、OI 联合研究拥挤与变化 | 采集/原始存储**已实现、已部署**（5512582）；分钟feature接入**已实现、已部署**（d93a8da），见LONG_SHORT.md |
| P2 | 完整 L2 历史增量 | Books WS | 选定永续合约 | 秒级盘口重放 | **暂不采集** |
| P2 | 现货数据 | 不启用采集 | 现货 | 潜在比较研究 | **暂不采集**，不设排期；等永续合约数据整理好后再评估 |

核对依据：[目录发现](../backend/collector/instrument_discovery.py)、[实时采集](../backend/collector/cryptofeed_wrapper.py)、[回填与采样](../backend/collector/completeness.py)、[默认盘口深度](../backend/config/settings.py:82)。

### 每种数据的清洗规范与当前差距

| 数据 | 规范 | 已实现与当前差距 |
|---|---|---|
| Instruments | 至少保留 instId、instType、基础币、报价币、结算币、ctVal、ctValCcy、tickSz、lotSz、交易状态和配置生效时间。规格必须版本化，禁止用今天的规格重新解释过去成交 | 当前目录发现**已实现**，但无 Instruments 持久化表及历史版本，以上字段持久化**待实现**。`backend/features/runtime.py:51` 将当前 contractSize 传入历史分钟计算，违反历史规格约束；修复**待实现** |
| Trades | 保留 tradeId、成交时间、接收时间、主动方向、价格、原始数量与单位、换算后基础币数量及报价币成交额；统一 quote_notional 供 Delta/CVD 使用。按交易所、市场、成交 ID 去重并处理乱序、延迟与重放；主动买卖方向不得解释成开多或开空 | trade_id、time、receipt_timestamp、side、price、quantity、trade_count 与事件去重、延迟/乱序监控**已实现**；显式原始单位、基础币数量、quote_notional、规格版本**待实现**。当前特征计算临时使用 quantity × price × 当前 contractSize |
| OI | 明确区分 oi（合约张数）、oiCcy（币）、oiUsd（美元）；保留交易所时间、接收时间及原始值，检查无效值、重复更新与延迟 | time、receipt_timestamp、非负 open_interest 及主键去重**已实现**；oiCcy、交易所 oiUsd、原始值和显式单位**待实现**。不能把特征层估算 oi_usd 当成交易所原始 oiUsd；价格上涨可能带动 OI USD 上涨，不等于新增同比例仓位 |
| Funding | 保留当前/预估费率、结算费率、fundingTime、nextFundingTime，以及可用公式与结算状态；不能把所有更新视为已结算。间隔不能假定为 8 小时，须按各合约返回的结算时间确定 | 观测 time、接收时间、funding_rate、next_funding_time **已实现**；分开的 fundingTime / nextFundingTime、结算费率与状态、formulaType、impactValue **待实现**。当前适配将 nextFundingTime 或 fundingTime 写入同一 next_funding_time，语义需拆清 |
| Mark / Index | 两种价格及来源时间分别保存，清洗后按时间对齐；Basis 在特征层计算，禁止使用未来 Mark / Index 补过去时间点 | 同一 mark_index_prices 表中独立价格列与来源时间**已实现**，不需为两种价格另建表；basis_mark_index_bps **已实现、已部署**（c0b14f3），使用同分钟已确认K线及修订检查，非此表采样价配对 |
| L2 | Cryptofeed 实时维护，检查序列、快照恢复、买一卖一、价差、交叉与时效；不必永久保存完整盘口 | 实时重建、非空/排序/重复档位/交叉校验、默认保存 20 档及特征前 10 档深度**已实现**。序列状态与恢复关联**待实现**；收盘前REST采样、±5/10/25bps原始深度、10bps特征**已实现、已部署**；±5/25bps特征、50bps采集**待实现**。BTC/ETH采用更深盘口路由，带覆盖不足时不冒充完整深度，见BOOK_REST_CLOSE.md和OBI_10BPS_FEATURE.md |
| Liquidation | 保留原始方向、被清算仓位方向、数量、成交或破产价格、美元价值、事件时间及原始消息；计算金额仅称“公开观测到的清算量” | 事件时间、接收时间、side、quantity、price、事件标识去重及分钟换算汇总**已实现**；原始消息、独立仓位方向、价格类型/破产价格及基础表美元价值**待实现**。未知方向不能强行归类 |

**单位约束（换算基础已实现，显式原始单位与历史规格待实现）：** 永续 sz 不能直接当作币数量；衍生品通常为合约张数，现货通常为基础币。必须按面值、面值币种和计价规则换算，不能只看到 quantity 就假定同一单位。

**成交修复语义（已实现）：** WS 成交为聚合行，使用消息 count；REST 修复可能拆为多行，每行 trade_count 默认 1。缺口修复在 K 线成交量核对通过后，在事务中按整分钟替换并防止旧 WS 聚合行回写（`backend/collector/completeness.py:370-425`）。因此 trade_count 取决于来源粒度，不能当作稳定可比的消息行数；显式标注来源及粒度**待实现**。

**外部字段证据边界：** 2026-11-05 线上 REST 实测已确认：OI 返回 oi、oiCcy、oiUsd，Funding 返回 fundingRate、fundingTime、formulaType、impactValue。Funding 其他字段可用性**待核对**，采集保留**待实现**。公开强平频道是否覆盖全部清算：**来源为用户资料，待核对 OKX 文档**，不能将公开观测额当成完整清算总额。分钟末快照不能用于秒级撤单或盘口重放，这类研究所需完整增量当前**暂不采集**。

### 统一规则与字段缺口

**清洗不是删除所有异常，而是区分真实行情异常和采集错误；0、NULL、STALE、INVALID 必须区别对待。** 分钟清洗原则与状态见 [MARKET_FEATURES](MARKET_FEATURES.md#最重要的清洗原则)。

| 规则 | 当前状态 |
|---|---|
| UTC 时间，区分 event_time、receive_time 与入库时间 | 基础事件 time、receipt_timestamp **已实现**；Mark/Index 还保留各自来源时间。独立入库时间**待实现**；time 在 K 线为分钟起点、在 Mark/Index 为采样时间，不能一概当作原始事件时间 |
| 保留 market_id、交易所、市场类型、数据源、Schema Version | symbol 与 exchange **已实现**；独立 market_id、市场类型、WS/REST 数据源标识与 Schema Version **待实现** |
| 明确价格、合约张数、基础币数量、USDT/USD 名义金额单位 | 当前永续 quantity 与合约面值计算**已实现**；原始单位、持久化换算数量/quote_notional、报价币与 USD 区分**待实现**，不能隐含 USDT 恒等 USD |
| 记录重复、延迟、乱序、缺口及来源质量 | 去重、质量日志与监控、缺口扫描**已实现**；分钟逐来源状态**已实现、已部署**（见MARKET_FEATURES.md）；完整逐行来源版本审计**待实现** |
| MISSING 不等于真实 0；STALE 不得无限向后填充 | 有限 OI/Funding/盘口回看与 NULL **已实现**；逐来源状态及成交ZERO/MISSING/UNKNOWN、爆仓OBSERVED/NONE_OBSERVED **已实现、已部署**；中断原因证明**待实现** |
| 原始异常留存审计，明确的数据错误才排除有效计算 | 日志记录部分错误**已实现**；校验失败可提前丢弃、无完整原始消息审计，完整异常留存**待实现** |
| 最终分钟记录 final、revision 和来源版本 | is_final、revision_count **已实现**；来源版本和计算版本**待实现**。final 是计算水位，不保证不会再修订 |

### 现有表缺失字段清单

下列列出字段保留与语义补全状态；未完成项为**待实现**，优先修改现有表设计，不表示本次执行数据库变更。

| 现有表 | 待补字段或语义 |
|---|---|
| 七张已存储市场基础表共性（trades、candles、open_interest、funding_rates、orderbook_snapshots、liquidations、mark_index_prices；不含尚未持久化的 Instruments） | 独立 market_id、市场类型、数据源、Schema Version、入库时间、规格版本及明确单位；不重复添加已有 exchange、symbol、receipt_timestamp |
| trades | 原始数量单位、基础币数量、quote_notional 与报价币、规格版本、WS/REST 来源及聚合粒度；quantity 已保留原始合约数量 |
| candles | volume 单位与来源版本；如需统一成交额核对，保留基础币/报价币成交量口径，现有 volume 不能替代所有口径 |
| open_interest | oiCcy、交易所 oiUsd、显式单位及原始值/来源映射；已有 open_interest、time、receipt_timestamp |
| funding_rates | 独立 fundingTime 与 nextFundingTime、费率类型、实际结算费率/状态、formulaType、impactValue；其他外部字段待核对 |
| mark_index_prices | 时间配对有效性及质量/来源版本；两价格与两来源时间已存在，不另建价格表 |
| orderbook_snapshots | 序列/恢复状态、深度覆盖范围与有效性；5/10/25/50 bps 深度及 obi_10bps 优先补到特征层，基础采样需足够深 |
| liquidations | 原始消息、原始方向与独立清算仓位方向、价格类型与破产价格、美元名义金额及换算依据 |
| quality_logs | 原始异常内容或可追溯审计引用、来源版本；现有 details 仅保存部分错误详情，不等于原始消息全集 |
| market_features_1m | book/OI/funding及多空比来源时间、逐来源状态、basis_mark_index_bps、10bps双侧USD深度与obi_10bps、成交ZERO与缺失区分**已实现、已部署**；来源版本、计算版本、±5/25/50bps特征、OI多口径和Funding结算追溯**待实现**；basis/obi部署前历史回填待决策 |
| long_short_ratios | **已实现、已部署**（5512582）：两种metric的账户数量比、symbol、period、time与receipt_timestamp；一张7天观测版本表。feature接入**已实现、已部署**（d93a8da）；其他来源版本化待实现 |
| Instruments（无现有持久化表） | 上述规格字段、配置生效时间与历史版本；这是需要持久化实体的例外，理由是历史换算必须引用当时规格，内存中的当前目录无法满足 |

核对表结构与模型：[基础表](../scripts/init_db.sql)、[Mark/Index 表](../scripts/migrate_mark_index_prices.sql)、[特征表](../scripts/migrate_m2.sql)、[基础模型](../backend/storage/models.py)、[分钟模型](../backend/features/models.py)。

### 现有表与资料名称对照

| 资料中的名称 | 仓库实际 | 状态 |
|---|---|---|
| market_bars | candles | **已实现**，K 线表名以仓库为准 |
| liquidation_events | liquidations | **已实现**，清算表名以仓库为准 |
| market_samples | 无对应表；最接近的是分来源状态采样表 open_interest、funding_rates、orderbook_snapshots、mark_index_prices；综合分钟结构为 market_features_1m | 分来源采样与分钟特征**已实现**，不建立虚构的一一映射，不因此新增通用采样表 |

### 存储时间与当前运行事实

**先定清单和规范，再定存储时间；当前策略待清单和规范落实后复核。** 新表必须有理由，优先给现有表补字段。Instruments版本持久化仍待实现；多空账户比单表已实现、已部署（5512582），是新增原始表的明确例外。

| 层 | 当前保留策略 |
| --- | --- |
| 原始行情及质量日志 | 7 天，包括成交、K 线、资金费、OI、盘口、强平、标记价/指数价、多空比及标记价/指数价 K 线等 |
| P0 行情汇总 | 60 天，包括 `candles_5m`、`candles_1h`、`candles_1d` 等独立从明细计算的汇总 |
| `market_features_1m` | 180 天（`scripts/migrate_feature_retention_180d.sql`）。先写 provisional，分钟时间戳满 6 分钟后可标记 final |
| `market_features_status_1h` | 截面用的状态感知小时汇总，无自动过期策略 |
| `feature_hourly` | 永久小时特征归档。M2 每小时 12 分 10 秒 UTC 写入，供小时信号及周期检测使用 |
| 周期特征库 | 周期、分段画像、自身分钟快照及 BTC/ETH 共享分钟均无自动过期策略。见 [周期特征库](CYCLE_LIBRARY.md) |

旧的 `market_features_5m`、`market_features_1h`、`market_features_1d` 已于 2026-11-18 退役。保留的 K 线汇总继续服务行情 API。阶段与见顶信号由小时和分钟数据驱动，旧日线计算已退出调度。

- **已实现：** 后台按缺口回填最近 7 天已确认 1m K 线，持续修复 K 线和成交缺口，不是回填 60 天。K 线聚合自动刷新最近 6 天，最早一天回填不保证自动进入聚合。trade_repaired_minutes 为修复元数据，不是市场数据源。
- **已实现：** Mark/Index 每分钟两次批量 REST（mark-price?instType=SWAP、index-tickers?quoteCcy=USDT），不增加 WS 频道。
- **已实现（相关运行栈）：** Python 3.12、LangChain 1.x、React Signal Terminal；分析任务 asyncio，定时计算 APScheduler，Claude 协议经 httpx。历史容量、工期与示例不构成当前验收保证，部署入口见 [README](../README.md)。

> 下列分级、样例和路线图保留早期设计口径。实际运行与保留策略以上文和 [README](../README.md) 为准。

## 历史设计目录

- [OKX 采集清单与清洗规范](#okx-采集清单与清洗规范)
- [数据优先级定义](#数据优先级定义)
- [P0 核心数据](#p0-核心数据)
- [P1 辅助数据](#p1-辅助数据)
- [P2 可选数据](#p2-可选数据)
- [数据清洗标准](#数据清洗标准)
- [数据质量监控](#数据质量监控)
- [存储架构](#存储架构)
- [实施路线图](#实施路线图)

---

## 数据优先级定义

数据质量是整个系统的根基。特征识别、机会发现等上层功能完全依赖于底层数据的准确性和完整性。

### 优先级说明

- **P0 (Critical)**：必须采集的研究目标；覆盖率与可靠性需按来源验证，不能宣称当前全部已实现或 100% 可靠
- **P1 (High)**：重要辅助数据，提升分析准确性，缺失会降低系统价值
- **P2 (Nice to Have)**：当前暂不采集，后续按研究价值与成本评估

---

## P0 核心数据

### 1. Instruments (合约信息)

**数据来源**：
- REST API: `GET /api/v5/public/instruments?instType=SWAP`
- WebSocket: `public/instruments`

**采集范围**：
- 所有 USDT 永续合约 (`*-USDT-SWAP`)
- 现货暂不采集，不设排期

**数据字段**：
```json
{
  "instId": "BTC-USDT-SWAP",
  "instType": "SWAP",
  "ctVal": "0.01",           // 合约面值
  "ctMult": "1",             // 合约乘数
  "tickSz": "0.1",           // 价格精度
  "lotSz": "1",              // 下单数量精度
  "minSz": "1",              // 最小下单量
  "state": "live",           // 合约状态
  "listTime": "1609344000000",
  "expTime": ""
}
```

**核心用途**：
- 合约精度计算（价格、数量）
- 合约上下架监控
- 现货-永续配对（暂不采集）
- CVD 计算时的单位转换

**采集频率**：
- 初始化：启动时全量加载
- 增量更新：每 5 分钟刷新一次
- WebSocket 监听合约状态变化

**质量检查**：
```python
def validate_instrument(inst: dict) -> bool:
    """合约信息完整性检查"""
    required_fields = ['instId', 'instType', 'ctVal', 'tickSz', 'lotSz', 'state']
    
    # 字段完整性
    if not all(f in inst for f in required_fields):
        return False
    
    # 数值有效性
    if float(inst['ctVal']) <= 0:
        return False
    if float(inst['tickSz']) <= 0:
        return False
    
    # 状态有效性
    if inst['state'] not in ['live', 'suspend', 'preopen']:
        return False
    
    return True
```

---

### 2. K线 (Candles / OHLCV)

**数据来源**：
- REST API: `GET /api/v5/market/candles`
- WebSocket: `candle1m`, `candle5m`, `candle1H`, `candle1D`

**采集范围**：
- 永续合约：所有 USDT-SWAP
- 现货：暂不采集

**数据字段**：
```json
{
  "ts": "1698674400000",     // 时间戳（毫秒）
  "o": "67500.0",            // 开盘价
  "h": "67650.5",            // 最高价
  "l": "67480.2",            // 最低价
  "c": "67620.8",            // 收盘价
  "vol": "15.32",            // 成交量（合约张数）
  "volCcy": "1035482.5",     // 成交量（计价货币）
  "volCcyQuote": "1035482.5" // 成交额
}
```

**核心用途**：
- 价格涨跌事件识别
- 涨跌幅榜单计算
- 技术指标计算（MA、BOLL、RSI 等）
- 特征提取的基础数据

**采集频率**：
- 实时：1 分钟 K 线（WebSocket）
- 历史回填：最近 7 天已确认的 1m K 线；持续自动修复 K 线和成交缺口

**质量检查**：
```python
def validate_candle(candle: dict, symbol: str, interval: str) -> bool:
    """K 线数据质量检查"""
    try:
        o, h, l, c = float(candle['o']), float(candle['h']), float(candle['l']), float(candle['c'])
        vol = float(candle['vol'])
        ts = int(candle['ts'])
        
        # 价格逻辑一致性
        if not (l <= o <= h and l <= c <= h):
            logger.warning(f"Invalid OHLC logic: {symbol} {candle}")
            return False
        
        # 价格合理性（不能为零或负数）
        if o <= 0 or h <= 0 or l <= 0 or c <= 0:
            logger.error(f"Invalid price values: {symbol} {candle}")
            return False
        
        # 成交量非负
        if vol < 0:
            logger.error(f"Negative volume: {symbol} {candle}")
            return False
        
        # 时间戳合理性（不能是未来时间）
        now_ms = int(datetime.utcnow().timestamp() * 1000)
        if ts > now_ms:
            logger.warning(f"Future timestamp: {symbol} {ts}")
            return False
        
        # K 线周期对齐检查
        expected_interval_ms = {
            '1m': 60000,
            '5m': 300000,
            '1H': 3600000,
            '1D': 86400000
        }
        if interval in expected_interval_ms:
            if ts % expected_interval_ms[interval] != 0:
                logger.warning(f"Misaligned timestamp: {symbol} {ts} for {interval}")
                return False
        
        return True
    except (ValueError, KeyError) as e:
        logger.error(f"Candle validation error: {symbol} {e}")
        return False
```

**去重策略**：
```python
# 使用 (symbol, interval, timestamp) 作为唯一键
unique_key = f"{symbol}:{interval}:{timestamp}"

# PostgreSQL 唯一约束
CREATE UNIQUE INDEX idx_candles_unique 
ON candles (symbol, interval, time);
```

---

### 3. Trades (逐笔成交)

**数据来源**：
- WebSocket: `trades`
- WebSocket: `trades-all` (包含 Taker 方向)

**采集范围**：
- 永续合约：所有 USDT-SWAP
- 现货：暂不采集

**数据字段**：
```json
{
  "instId": "BTC-USDT-SWAP",
  "tradeId": "123456789",
  "px": "67500.5",          // 成交价格
  "sz": "1.5",              // 成交数量（合约张数）
  "side": "buy",            // Taker 方向：buy/sell
  "ts": "1698674401234"     // 时间戳（毫秒）
}
```

**核心用途**：
- **Delta 计算**：买卖方向的逐笔成交差
- **CVD (Cumulative Volume Delta)**：累计成交量差
- 成交结构分析（大单、散单）
- 成交密集区识别

**采集频率**：
- 实时 WebSocket 推送
- 高频数据，需要高效处理

**质量检查**：
```python
def validate_trade(trade: dict, symbol: str) -> bool:
    """交易数据质量检查"""
    try:
        price = float(trade['px'])
        size = float(trade['sz'])
        trade_id = str(trade['tradeId'])
        side = trade['side']
        ts = int(trade['ts'])
        
        # 价格合理性
        if price <= 0:
            logger.error(f"Invalid trade price: {symbol} {price}")
            return False
        
        # 数量合理性
        if size <= 0:
            logger.error(f"Invalid trade size: {symbol} {size}")
            return False
        
        # 方向有效性
        if side not in ['buy', 'sell']:
            logger.error(f"Invalid trade side: {symbol} {side}")
            return False
        
        # Trade ID 非空
        if not trade_id:
            logger.error(f"Missing trade ID: {symbol}")
            return False
        
        # 时间戳合理性
        now_ms = int(datetime.utcnow().timestamp() * 1000)
        if ts > now_ms + 5000:  # 允许 5 秒时钟偏差
            logger.warning(f"Future trade timestamp: {symbol} {ts}")
            return False
        
        # 时效性检查（延迟不超过 10 秒）
        latency_ms = now_ms - ts
        if latency_ms > 10000:
            logger.warning(f"High trade latency: {symbol} {latency_ms}ms")
            # 不拒绝，只警告
        
        return True
    except (ValueError, KeyError) as e:
        logger.error(f"Trade validation error: {symbol} {e}")
        return False
```

**去重策略**：默认的 legacy 模式按事件时间分桶，以 `symbol:trade_id` 作为缓存标识。已提交的内存去重缓存最多保留 `buffer_max_size` 条，Redis 去重键的 TTL 为 1 小时。batch 模式在内存中按合约保留最近接收的成交 ID。数据库最终按主键 `(time, exchange, symbol, trade_id)` 去重，表上没有 `(symbol, trade_id)` 唯一索引。

**CVD 计算（已实现口径；下方为历史示意）**：USD CVD 按 UTC 自然日累计 `价格 × 合约数量 × 合约面值` 的买卖差额，每日 0 点重置；缺口标记待实现，跨日窗口应累加 `delta_usd`。
```python
def calculate_cvd(trades: List[Trade]) -> float:
    """
    计算累计成交量差（Cumulative Volume Delta）
    
    买单为正，卖单为负
    """
    cvd = 0.0
    for trade in trades:
        volume = trade.price * trade.size * trade.contract_value  # 转换为 USD 金额
        if trade.side == 'buy':
            cvd += volume
        else:
            cvd -= volume
    return cvd
```

---

### 4. Open Interest (持仓量)

**数据来源**：
- WebSocket `open-interest` 实时流（已实现）；不改用 REST，REST 端点仅作接口背景。
- WebSocket: `open-interest`

**采集范围**：
- 所有 USDT 永续合约

**数据字段**：
```json
{
  "instId": "BTC-USDT-SWAP",
  "oi": "123456.78",         // 持仓量（合约张数）
  "oiCcy": "1234.5678",      // 持仓量（币）
  "ts": "1698674401000"
}
```

**核心用途**：
- 杠杆仓位变化监控
- 市场情绪判断（OI 上升 + 价格上涨 = 看多；OI 上升 + 价格下跌 = 看空）
- 挤空/杀多预警（OI 快速下降）

**采集频率**：
- WebSocket 实时推送（通常每秒更新）
- REST API 补充（每 30 秒）

**质量检查**：
```python
def validate_open_interest(oi_data: dict, symbol: str) -> bool:
    """持仓量数据质量检查"""
    try:
        oi = float(oi_data['oi'])
        ts = int(oi_data['ts'])
        
        # 持仓量非负
        if oi < 0:
            logger.error(f"Negative OI: {symbol} {oi}")
            return False
        
        # 时间戳合理性
        now_ms = int(datetime.utcnow().timestamp() * 1000)
        if ts > now_ms + 5000:
            logger.warning(f"Future OI timestamp: {symbol} {ts}")
            return False
        
        # 突变检测（OI 不应该瞬间变化超过 50%）
        last_oi = get_last_oi(symbol)
        if last_oi and abs(oi - last_oi) / last_oi > 0.5:
            logger.warning(f"OI spike detected: {symbol} {last_oi} -> {oi}")
            # 不拒绝，只标记异常
        
        return True
    except (ValueError, KeyError) as e:
        logger.error(f"OI validation error: {symbol} {e}")
        return False
```

---

### 5. Funding Rate (资金费率)

**数据来源**：
- REST API: `GET /api/v5/public/funding-rate`
- WebSocket: `funding-rate`

**采集范围**：
- 所有 USDT 永续合约

**数据字段**：
```json
{
  "instId": "BTC-USDT-SWAP",
  "fundingRate": "0.0001",         // 当前资金费率
  "nextFundingRate": "0.00012",    // 预测的下期费率
  "fundingTime": "1698681600000",  // 下次结算时间
  "ts": "1698674401000"
}
```

**核心用途**：
- 资金费率拥挤程度分析
- 极端费率预警（>0.1% 或 <-0.1%）
- 套利机会识别（现货-永续 Basis 为 暂不采集）

**采集频率**：
- WebSocket 实时推送（费率变化时）
- REST API 补充（每 1 分钟）

**质量检查**：
```python
def validate_funding_rate(funding: dict, symbol: str) -> bool:
    """资金费率数据质量检查"""
    try:
        rate = float(funding['fundingRate'])
        next_rate = float(funding.get('nextFundingRate', rate))
        funding_time = int(funding['fundingTime'])
        ts = int(funding['ts'])
        
        # 费率合理性（通常在 -0.375% 到 0.375% 之间）
        if abs(rate) > 0.00375:
            logger.warning(f"Extreme funding rate: {symbol} {rate}")
            # 不拒绝，因为极端市场可能出现
        
        # 下次结算时间必须是未来
        now_ms = int(datetime.utcnow().timestamp() * 1000)
        if funding_time <= now_ms:
            logger.warning(f"Past funding time: {symbol} {funding_time}")
            return False
        
        # 不假定 8 小时间隔；按各合约返回的结算时间与状态校验（完整字段待实现）
        
        return True
    except (ValueError, KeyError) as e:
        logger.error(f"Funding rate validation error: {symbol} {e}")
        return False
```

---

### 6. Mark Price / Index Price (标记价格 / 指数价格)

**数据来源**：
- REST API: `GET /api/v5/public/mark-price?instType=SWAP`
- REST API: `GET /api/v5/market/index-tickers?quoteCcy=USDT`
- 不订阅 Mark / Index WebSocket 频道

**采集范围**：
- 永续合约的标记价格
- 对应的指数价格

**数据字段**：
```json
{
  "instId": "BTC-USDT-SWAP",
  "markPx": "67520.5",       // 标记价格（用于清算）
  "indexPx": "67518.3",      // 指数价格（现货加权平均）
  "ts": "1698674401000"
}
```

**核心用途**：
- **基差特征（已实现、已部署，c0b14f3；使用同分钟已确认K线收盘价）**：`basis_mark_index_bps = (标记价格 - 指数价格) / 指数价格 × 10000`；指数价格不能当作所采集的现货价格。
- 价格偏离监控
- 套利机会识别

**采集频率**：
- REST 每分钟采样一次（全部合约总计两次请求，按当前订阅集合过滤）

**质量检查**：
```python
def validate_mark_index_price(data: dict, symbol: str) -> bool:
    """标记/指数价格质量检查"""
    try:
        mark_px = float(data['markPx'])
        index_px = float(data['indexPx'])
        ts = int(data['ts'])
        
        # 价格合理性
        if mark_px <= 0 or index_px <= 0:
            logger.error(f"Invalid mark/index price: {symbol} mark={mark_px} index={index_px}")
            return False
        
        # Basis 合理性（通常不超过 ±1%）
        basis_percent = abs(mark_px - index_px) / index_px * 100
        if basis_percent > 1.0:
            logger.warning(f"Large basis: {symbol} {basis_percent:.2f}%")
            # 不拒绝，极端市场可能出现
        
        # 时间戳合理性
        now_ms = int(datetime.utcnow().timestamp() * 1000)
        if ts > now_ms + 5000:
            logger.warning(f"Future timestamp: {symbol} {ts}")
            return False
        
        return True
    except (ValueError, KeyError) as e:
        logger.error(f"Mark/Index price validation error: {symbol} {e}")
        return False
```

---

### 7. Order Book L2 (二档盘口)

**数据来源**：
- WebSocket: `books` (增量推送)
- WebSocket: `books5` / `books-l2-tbt` (快照)

**采集范围**：
- 永续合约：所有 USDT-SWAP
- 现货：暂不采集

**数据字段**：
```json
{
  "asks": [
    ["67521.0", "1.5", "0", "2"],  // [价格, 数量, 已弃用, 订单数]
    ["67522.0", "2.3", "0", "5"]
  ],
  "bids": [
    ["67520.0", "1.2", "0", "3"],
    ["67519.0", "3.1", "0", "7"]
  ],
  "ts": "1698674401234",
  "seqId": 123456789
}
```

**核心用途**：
- **OBI (Order Book Imbalance)**：买卖盘失衡度
- 流动性监控
- 盘口深度分析
- 大单挂单识别

**采集频率**：
- WebSocket 增量推送（高频）
- 每 60 秒存储一次快照到数据库

**质量检查**：
```python
def validate_orderbook(book: dict, symbol: str) -> bool:
    """订单簿质量检查"""
    try:
        asks = book['asks']
        bids = book['bids']
        ts = int(book['ts'])
        seq_id = int(book['seqId'])
        
        # 买卖盘非空
        if not asks or not bids:
            logger.warning(f"Empty orderbook: {symbol}")
            return False
        
        # 价格排序检查
        # Asks 应该递增
        for i in range(len(asks) - 1):
            if float(asks[i][0]) >= float(asks[i+1][0]):
                logger.error(f"Invalid ask order: {symbol} {asks[i]} >= {asks[i+1]}")
                return False
        
        # Bids 应该递减
        for i in range(len(bids) - 1):
            if float(bids[i][0]) <= float(bids[i+1][0]):
                logger.error(f"Invalid bid order: {symbol} {bids[i]} <= {bids[i+1]}")
                return False
        
        # 买卖价格不能交叉
        best_ask = float(asks[0][0])
        best_bid = float(bids[0][0])
        if best_bid >= best_ask:
            logger.error(f"Crossed book: {symbol} bid={best_bid} >= ask={best_ask}")
            return False
        
        # 数量非负
        for ask in asks:
            if float(ask[1]) < 0:
                logger.error(f"Negative ask size: {symbol} {ask}")
                return False
        for bid in bids:
            if float(bid[1]) < 0:
                logger.error(f"Negative bid size: {symbol} {bid}")
                return False
        
        # 序列号连续性检查
        last_seq = get_last_seq(symbol)
        if last_seq and seq_id != last_seq + 1:
            logger.warning(f"Sequence gap: {symbol} {last_seq} -> {seq_id}")
            # 需要重新订阅获取快照
        
        return True
    except (ValueError, KeyError, IndexError) as e:
        logger.error(f"Orderbook validation error: {symbol} {e}")
        return False
```

**OBI 计算（已实现前 10 档 USD 深度；下方为公式示意）**：收盘前采样及10bps深度、OBI特征已实现、已部署（96d24da / 7305f9b）；非所有品种同瞬间快照；分母为零返回 null。
```python
def calculate_obi(orderbook: dict, contract_size: float, depth: int = 10) -> float | None:
    """
    计算订单簿失衡度（Order Book Imbalance）
    
    OBI = (bid_volume - ask_volume) / (bid_volume + ask_volume)
    
    返回值范围: [-1, 1]
    - 正值：买盘占优
    - 负值：卖盘占优
    """
    asks = orderbook['asks'][:depth]
    bids = orderbook['bids'][:depth]
    
    ask_volume = sum(float(ask[0]) * float(ask[1]) * contract_size for ask in asks)
    bid_volume = sum(float(bid[0]) * float(bid[1]) * contract_size for bid in bids)
    
    if ask_volume + bid_volume == 0:
        return None
    
    obi = (bid_volume - ask_volume) / (bid_volume + ask_volume)
    return obi
```

---

### 8. Liquidation (清算/爆仓)

**数据来源**：
- Public WebSocket: `liquidation-orders` (`instType=SWAP`)，仅保留订阅的加密合约。
- REST: 启动回补及每轮结束后 300 秒追补（每请求间隔 0.5 秒）。
- OKX WebSocket 会在数小时后重推已成交的清算。事件时间早于收到时间减去 `liquidation_replay_seconds`（默认 600 秒），或早于该合约 WS 高水位超过 `out_of_order_tolerance_ms`（默认 2000 毫秒），视为回放：仍按原主键写入，但跳过 `quality.check`。同一毫秒的第二笔不是回放。只有更新的事件时间才推进高水位。高水位只留在进程内存里，合约退出订阅时删除，重启后为空。采集状态 `liquidation_ws_replays` 给出累计 `total` 和最近 60 秒的 `last_minute`。REST 回补不参与这条规则，也不推动 WS 高水位。
- [实现、去重与特征修订说明](COLLECTOR_LATENCY.md)

**采集范围**：
- 所有 USDT 永续合约

**数据字段**：
```json
{
  "instId": "BTC-USDT-SWAP",
  "details": [
    {
      "side": "sell",           // 订单方向：buy/sell；sell 平多，buy 平空
      "bkPx": "67000.0",        // 破产价格
      "sz": "1.5",              // 清算数量
      "bkLoss": "150.0",        // 亏损金额
      "ts": "1698674401234"
    }
  ]
}
```

**核心用途**：
- 强平活动监控
- **Squeeze 研究**：短时间大量清算 = 挤空/杀多
- 市场拥挤度预警

**采集频率**：
- WebSocket 实时推送

**质量检查**：
```python
def validate_liquidation(liq: dict, symbol: str) -> bool:
    """清算数据质量检查"""
    try:
        details = liq['details']
        
        for detail in details:
            side = detail['side']
            price = float(detail['bkPx'])
            size = float(detail['sz'])
            loss = float(detail['bkLoss'])
            ts = int(detail['ts'])
            
            # 方向有效性
            if side not in ['buy', 'sell']:
                logger.error(f"Invalid liquidation side: {symbol} {side}")
                return False
            
            # 价格、数量、亏损非负
            if price <= 0 or size <= 0 or loss < 0:
                logger.error(f"Invalid liquidation values: {symbol} {detail}")
                return False
            
            # 时间戳合理性
            now_ms = int(datetime.utcnow().timestamp() * 1000)
            if ts > now_ms + 5000:
                logger.warning(f"Future liquidation timestamp: {symbol} {ts}")
                return False
        
        return True
    except (ValueError, KeyError) as e:
        logger.error(f"Liquidation validation error: {symbol} {e}")
        return False
```

**Squeeze 检测（待实现，以下为历史示意）**：
```python
def detect_squeeze(symbol: str, window_minutes: int = 5) -> dict:
    """
    检测挤空/杀多事件
    
    标准：
    - 5 分钟内清算量 > 正常水平的 10 倍
    - 单方向清算占比 > 80%
    """
    # 查询最近 5 分钟的清算数据
    recent_liqs = get_liquidations(symbol, minutes=window_minutes)
    
    long_liq_volume = sum(l.size for l in recent_liqs if l.side == 'sell')
    short_liq_volume = sum(l.size for l in recent_liqs if l.side == 'buy')
    total_liq_volume = long_liq_volume + short_liq_volume
    
    if total_liq_volume == 0:
        return {'squeeze_detected': False}
    
    # 计算单方向占比
    long_ratio = long_liq_volume / total_liq_volume
    short_ratio = short_liq_volume / total_liq_volume
    
    # 获取正常水平（过去 24 小时平均）
    normal_volume = get_average_liquidation_volume(symbol, hours=24)
    
    squeeze_detected = False
    squeeze_type = None
    intensity = 0.0
    
    if total_liq_volume > normal_volume * 10:
        if short_ratio > 0.8:
            squeeze_detected = True
            squeeze_type = 'short_squeeze'  # 挤空
            intensity = short_ratio
        elif long_ratio > 0.8:
            squeeze_detected = True
            squeeze_type = 'long_liquidation'  # 杀多
            intensity = long_ratio
    
    return {
        'squeeze_detected': squeeze_detected,
        'squeeze_type': squeeze_type,
        'intensity': intensity,
        'total_volume': total_liq_volume,
        'long_volume': long_liq_volume,
        'short_volume': short_liq_volume
    }
```

---

### 多空账户比（P0，采集与分钟特征已实现、已部署）

多空账户比、Funding与OI是核心信号。账户比的采集、单表存储**已实现、已部署**（5512582）；分钟特征接入**已实现、已部署**（d93a8da）。现有liquidation_long_short_ratio是清算金额比，不能代替账户比。

使用两个独立metric：all_accounts来自`GET /api/v5/rubik/stat/contracts/long-short-account-ratio-contract`，top_accounts来自同路径`-top-trader`。大户为按仓位价值前5%的交易者，但响应ratio是账户数量比，不能解释为仓位金额比。period=5m，响应[ts,ratio]，limit默认/最大100，文档最新1440条指可检索记录量；此次不做深分页。官方限额为5请求/2秒/IP+Instrument ID；新owner独立全局约4.76/s，两metric合并每instrument每轮仅两次，留出真实余量。

long_short_ratios的PK为(time,symbol,metric,period,receipt_timestamp)，另有NUMERIC ratio与receipt_timestamp，7天保留、1天chunk及恢复水位索引。有限正ratio才接受，异常按原因计数，不钳值；同槽相对内存缓存末值改变才新增receipt版本，一轮最多一个INSERT；重启空缓存可同值重插，不查询比值缓存，不经Redis latest或feature失效路径。LONG_SHORT_ENABLED默认true，部署值由用户决定。

首次空库取12个点（约一小时），重启从已落库水位计算请求量，正常每次重叠少量点，最多100个点（时间标签跨度8小时15分）；API有记录时可自行补回约8小时内停机缺口，超过窗口不能声称完整恢复。不存在独立backfill。请求前及批量提交前均使用现有wait_for_background反压。失败的symbol/metric本轮不重试，下一轮再取；详情与实测见[LONG_SHORT.md](LONG_SHORT.md)。

**时间与下游对齐：** 不再以2026-11-05“约96秒旧”的单次样本当发布时间保证。此次连续观测记录首次出现与同ts修订，值在ts时可能尚不可知，当前槽还会改变。持久化保存已观测改值的版本及接收时间，不冒充最终bar。下一步feature在close C取receipt_timestamp<=C的最新版本，并用届时设定的STALE期限；不能只按ts把新见历史/修订前填。receipt是网络时间，整轮提交更晚。分钟状态、STALE阈值及feature接入留待下一步；此次没有calculator或feature列变更。

## P1 辅助数据

### 9. Tickers (行情快照)

**数据来源**：
- REST API: `GET /api/v5/market/tickers?instType=SWAP`
- WebSocket: `tickers`

**采集范围**：
- OKX USDT 永续合约

**数据字段**：
```json
{
  "instId": "BTC-USDT-SWAP",
  "last": "67520.5",         // 最新价
  "lastSz": "1.5",           // 最新成交量
  "askPx": "67521.0",        // 卖一价
  "askSz": "2.3",            // 卖一量
  "bidPx": "67520.0",        // 买一价
  "bidSz": "1.8",            // 买一量
  "open24h": "65000.0",      // 24h 开盘价
  "high24h": "68000.0",      // 24h 最高
  "low24h": "64500.0",       // 24h 最低
  "vol24h": "123456.78",     // 24h 成交量
  "volCcy24h": "8345678.9",  // 24h 成交额
  "ts": "1698674401234"
}
```

**核心用途**：
- 最新报价快速查询
- 24h 涨跌幅排名校验（与自己计算的结果对比）
- 监控面板展示

**采集频率**：
- REST API：每 10 秒
- WebSocket：实时推送


---

## P2 可选数据

### 11. 完整 L2 历史增量

**数据来源**：
- WebSocket: `books-l2-tbt` (tick-by-tick)

**采集范围**：
- 按需选定市场（流动性好、波动大的币种）

**核心用途**：
- 秒级盘口重放
- 高频策略研究
- 市场微观结构分析

**存储策略**：
- 由于数据量巨大，只保留关键时刻的完整记录
- 平时只保留快照（每分钟）

---

## 数据清洗标准

### 清洗流程

```
原始数据 → 标准化 → 格式与逻辑校验 → 去重 → 时效与覆盖检查 → 可靠性判断与质量标记 → 分钟对齐和特征计算 → 存储
```

### 清洗规则汇总

| 检查项 | 标准 | 处理方式 |
|--------|------|----------|
| 字段完整性 | 必填字段不能缺失 | 拒绝，记录错误日志 |
| 数据类型 | 数值字段必须可转换 | 拒绝，记录错误日志 |
| 价格合理性 | 价格 > 0，OHLC 逻辑正确 | 拒绝，记录错误日志 |
| 数量合理性 | 数量 >= 0 | 拒绝，记录错误日志 |
| 时间戳合理性 | 不能是未来时间 | 拒绝，记录错误日志 |
| 时效性 | 延迟 < 10 秒 | 超过 10 秒标记 `stale`，但不拒绝 |
| 乱序容忍 | 时间戳回退 < 2 秒 | 接受但标记 `out_of_order` |
| 去重 | 唯一键冲突 | 拒绝，增加去重计数器 |
| 序列号连续性（分钟状态待实现） | 检查 WebSocket 序列缺口 | 分钟行标记 INVALID 并关联恢复流程待实现，不能视为现有能力 |
| 突变检测 | OI/价格变化 < 50% | 标记 `spike`，发送告警 |
| Basis 合理性 | 标记价格与指数价格偏离绝对值 > 1%；现货暂不采集 | 基础采样 `large_basis` 标记已实现（`backend/collector/completeness.py:94`）；分钟基差特征已实现、已部署（c0b14f3），使用同分钟已确认K线 |
| 资金费率极值 | abs(funding_rate) < 0.375% | 超过标记 `extreme_funding` |

### 数据标记（Flags）

以下为历史标记设计；当前分钟行逐来源状态已实现、已部署，具体枚举见MARKET_FEATURES.md；下方位标记草案不等于现有状态列，book序列INVALID仍待实现：

```python
class DataQualityFlags:
    CLEAN = 0x00            # 完全干净
    STALE = 0x01            # 陈旧（延迟 > 10s）
    OUT_OF_ORDER = 0x02     # 乱序
    SPIKE = 0x04            # 突变
    LARGE_BASIS = 0x08      # Basis 异常
    EXTREME_FUNDING = 0x10  # 资金费率极端
    PARTIAL_DATA = 0x20     # 数据不完整但可用
```

存储时记录：
```sql
CREATE TABLE trades (
    ...
    quality_flags INTEGER DEFAULT 0,
    latency_ms INTEGER,
    ...
);
```

---

## 数据质量监控

### 实时监控指标

```python
class DataQualityMetrics:
    """数据质量实时指标"""
    
    def __init__(self):
        self.metrics = {
            'trades': {
                'received_count': 0,
                'rejected_count': 0,
                'duplicate_count': 0,
                'stale_count': 0,
                'avg_latency_ms': 0.0,
                'last_update_time': None
            },
            'candles': {...},
            'orderbook': {...},
            'funding': {...},
            'oi': {...},
            'liquidations': {...}
        }
    
    def record_trade(self, trade: dict, is_valid: bool, latency_ms: float):
        """记录交易数据指标"""
        self.metrics['trades']['received_count'] += 1
        if not is_valid:
            self.metrics['trades']['rejected_count'] += 1
        if latency_ms > 10000:
            self.metrics['trades']['stale_count'] += 1
        
        # 更新平均延迟（指数移动平均）
        alpha = 0.1
        current_avg = self.metrics['trades']['avg_latency_ms']
        self.metrics['trades']['avg_latency_ms'] = alpha * latency_ms + (1 - alpha) * current_avg
        
        self.metrics['trades']['last_update_time'] = datetime.utcnow()
    
    def get_quality_score(self, data_type: str) -> float:
        """
        计算数据质量评分（0-1）
        
        评分标准：
        - 拒绝率 < 1%: 1.0
        - 拒绝率 1-5%: 0.8
        - 拒绝率 5-10%: 0.5
        - 拒绝率 > 10%: 0.0
        """
        m = self.metrics[data_type]
        if m['received_count'] == 0:
            return 0.0
        
        reject_rate = m['rejected_count'] / m['received_count']
        
        if reject_rate < 0.01:
            return 1.0
        elif reject_rate < 0.05:
            return 0.8
        elif reject_rate < 0.10:
            return 0.5
        else:
            return 0.0
```

### 质量告警

```python
class QualityAlerts:
    """数据质量告警"""
    
    def check_alerts(self, metrics: DataQualityMetrics):
        """检查并发送告警"""
        
        for data_type, m in metrics.metrics.items():
            # 告警 1：数据停止更新
            if m['last_update_time']:
                gap = (datetime.utcnow() - m['last_update_time']).total_seconds()
                if gap > 60:  # 超过 1 分钟无更新
                    self.send_alert(
                        level='ERROR',
                        message=f"{data_type} 数据停止更新 {gap:.0f} 秒"
                    )
            
            # 告警 2：拒绝率过高
            if m['received_count'] > 100:
                reject_rate = m['rejected_count'] / m['received_count']
                if reject_rate > 0.10:
                    self.send_alert(
                        level='ERROR',
                        message=f"{data_type} 数据拒绝率过高: {reject_rate:.2%}"
                    )
            
            # 告警 3：延迟过高
            if data_type == 'trades' and m['avg_latency_ms'] > 5000:
                self.send_alert(
                    level='WARNING',
                    message=f"交易数据平均延迟过高: {m['avg_latency_ms']:.0f}ms"
                )
    
    def send_alert(self, level: str, message: str):
        """发送告警（邮件、Webhook、日志）"""
        logger.log(level, message)
        # TODO: 发送到告警系统（PagerDuty、钉钉、Slack 等）
```

---

## 存储架构

### 分层存储

以下为历史分层示意；实际保留策略及复核要求以上方权威节为准。

```
┌─────────────────────────────────────────────────────────┐
│  L1: Redis (实时层)                                      │
│  - 最新价格、最新交易、最新 OI                            │
│  - TTL: 1 小时                                           │
│  - 用途: API 快速查询、去重缓存                          │
└─────────────────────────────────────────────────────────┘
                        ↓
┌─────────────────────────────────────────────────────────┐
│  L2: TimescaleDB (历史层 - 详细数据)                     │
│  - Trades（逐笔成交）                                    │
│  - 1分钟 K 线                                            │
│  - Order Book 快照（每分钟）                             │
│  - 清算数据                                              │
│  - 原始保留期: 7 天                                      │
└─────────────────────────────────────────────────────────┘
                        ↓
┌─────────────────────────────────────────────────────────┐
│  L3: TimescaleDB (历史层 - 聚合数据)                     │
│  - 5分钟/15分钟/1小时/1天 K 线                           │
│  - 每日持仓量汇总                                        │
│  - 每日资金费率汇总                                      │
│  - P0 汇总保留期: 60 天（待清单和规范落实后复核）                               │
└─────────────────────────────────────────────────────────┘
                        ↓
┌─────────────────────────────────────────────────────────┐
│  L4: 特征案例库（永久）                                  │
│  - 从 L2/L3 提取的特征案例                               │
│  - 用户标注数据                                          │
│  - 特征向量                                              │
│  - 保留期: 永久                                          │
└─────────────────────────────────────────────────────────┘
```

### 数据表设计

以下为历史字段草案（待实现），不用于新增同名表；以现有表补字段为优先，实际结构见 scripts/init_db.sql：

```sql
-- 增强的 trades 表
CREATE TABLE trades (
    time TIMESTAMPTZ NOT NULL,
    exchange VARCHAR(20) NOT NULL,
    symbol VARCHAR(50) NOT NULL,
    trade_id VARCHAR(100) NOT NULL,
    price NUMERIC(20, 8) NOT NULL,
    quantity NUMERIC(20, 8) NOT NULL,
    side VARCHAR(10) NOT NULL,
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    
    -- 质量字段
    quality_flags INTEGER DEFAULT 0,
    latency_ms INTEGER,
    
    PRIMARY KEY (time, exchange, symbol, trade_id)
);

SELECT create_hypertable('trades', 'time');
CREATE INDEX idx_trades_symbol_time ON trades (symbol, time DESC);
```

---

## 实施路线图

### Phase 1: P0 数据基础设施（4-6 周）

**Week 1-2: 核心框架**
- [ ] Cryptofeed 集成和封装
- [ ] 数据验证框架
- [ ] Redis + TimescaleDB 连接层
- [ ] 基础监控和日志

**Week 3-4: P0 数据采集（前 4 项）**
- [ ] Instruments 发现和订阅
- [ ] K 线实时采集和历史回填
- [ ] Trades 采集和 CVD 计算
- [ ] Open Interest 采集
- [x] P0 多空账户比采集与一张小型基础表（采集5512582、feature d93a8da均已实现、已部署）

**Week 5-6: P0 数据采集（后 4 项）**
- [ ] Funding Rate 采集
- [ ] Mark/Index Price 采集
- [ ] Order Book L2 采集和 OBI 计算
- [ ] Liquidation 采集和 Squeeze 检测

### Phase 2: 数据质量保障（2-3 周）

**Week 7-8: 质量监控**
- [ ] 质量指标收集
- [ ] 告警系统
- [ ] 数据质量 Dashboard（Grafana）
- [ ] 压力测试和优化

**Week 9: 稳定性验证**
- [ ] 7x24 运行测试
- [ ] 故障恢复测试
- [ ] 性能调优

### Phase 3: P1 辅助数据（1-2 周）

**Week 10-11:**
- [ ] Tickers 采集
- [ ] 数据完整性校验

### Phase 4: 上层应用（在数据稳定后）

**Week 12+:**
- [ ] 涨跌幅榜单功能
- [ ] 特征分析功能
- [ ] 机会发现功能

---

## 总结

### 核心原则

1. **数据质量第一**：没有高质量的数据，上层功能都是空中楼阁
2. **P0 优先级绝对**：落实采集清单、来源覆盖与清洗规范；不能以优先级代替可靠性证明
3. **清洗比采集更重要**：每条数据都经过严格验证
4. **监控不可缺**：实时监控数据质量，快速发现问题
5. **分层存储**：实时层 + 历史层 + 特征层

### 验收标准（M1 完成）

- [ ] P0 数据全部采集，质量评分 > 0.95
- [ ] 7x24 小时稳定运行，无重大故障
- [ ] 验收以 `market_features_1m` 的最终特征行为准：收线后约 7 分钟内定稿、与基础数据核对一致、每分钟每个合约一行（待验收）。原始数据 lag 的 5 秒（P99）目标仅用于监控，不作验收标准。
- [ ] 数据拒绝率 < 1%
- [ ] 数据去重率 > 99.9%
- [ ] WebSocket 断线自动重连，数据无缺口
- [ ] 质量监控 Dashboard 可用
- [ ] 告警系统工作正常

只有在这个基础上，才能开始构建特征识别、机会发现等上层功能。

---

**文档版本**: v1.0.0  
**创建时间**: 2024-10-30  
**维护者**: SentinelPerp 开发团队
