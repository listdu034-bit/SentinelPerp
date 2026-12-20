# SentinelPerp

SentinelPerp 采集和研究 OKX 的加密货币 USDT 永续合约。合约从交易所动态发现，运营记录约有 289 个，实际数量随目录变化。现货暂未接入。控制台提供行情、异动、特征库、机会观察及 OKX 账户交易功能。

## 架构

```text
OKX 公开行情（REST / WebSocket）
  ├─ backend：合约发现、采集、修复、分钟特征计算
  ├─ trades-0 / trades-1：成交分片采集
  └─ books：盘口采样
          │
          ├─ TimescaleDB：原始数据 → 分钟特征 → 小时归档、信号及周期
          └─ Redis：实时数据与缓存
                 │
                 └─ api：FastAPI（REST / WebSocket）与 M2 调度
                          │
                          └─ frontend：nginx 代理与 React 控制台
```

默认由 `backend` 进程采集盘口与成交。独立盘口需配置 `BOOK_SAMPLER_PROCESS=separate`，成交分片使用 Compose 的 `trades` profile 及 [分片配置](docs/TRADE_SHARDS.md)。

采集与 API 都会访问 TimescaleDB 和 Redis。API 的 M2 调度还负责分钟维护、小时归档和信号。账户交易经 API 访问 OKX 私有接口。

## 数据保留

| 层 | 代表表 | 保留 |
| --- | --- | --- |
| 原始行情 | `trades`、`candles`、`orderbook_snapshots`、`long_short_ratios` 等 | 7 天 |
| 原始行情汇总 | `candles_5m`、`candles_1h`、`candles_1d` 及其他 P0 汇总 | 60 天 |
| 分钟特征 | `market_features_1m` | 180 天。先写 provisional，分钟时间戳满 6 分钟后可标记 final |
| 小时截面汇总 | `market_features_status_1h` | 无自动过期策略 |
| 小时特征归档 | `feature_hourly` | 永久，无自动过期策略 |
| 上涨周期及快照 | `library_cycles`（仅上涨周期）、分钟快照及引用表 | 永久，无自动过期策略 |

旧的 `market_features_5m`、`market_features_1h`、`market_features_1d` 特征连续聚合已于 2026-11-18 退役。K 线和其他 P0 行情汇总仍保留。参见 [数据架构](docs/DATA_ARCHITECTURE.md)。

## 信号与研究

- 阶段在每小时 14 分 10 秒计算，按需叠加最近 5 分钟的价格，并保存起爆周期。[阶段](docs/PHASES.md)
- 见顶红灯在每分钟第 45 秒计算滚动条件并更新亮灯事件。[见顶红灯](docs/TOP_WARNING.md)
- 见顶观察在每分钟第 50 秒记录模拟信号，满 24 小时后按路径评分，仅供观察。[见顶观察](docs/TOP_WATCH.md)
- 周期特征库在每小时第 16 分保存上涨周期（起涨→见顶→下跌），可在特征库页面查看。[周期特征库](docs/CYCLE_LIBRARY.md)
- 多空候选池（无上限，Jev 看前 12）与 Jev v3 / OKX 实盘自动交易（最多 5 仓、总权益均分 1/5、1–20x 逐仓杠杆、仅止损离场）详见 [线上规则总表](docs/RULES.md) 与 [Jev 文档](docs/JEV.md)。
- 旧手动案例库、案例共识、异动任务与小时机会模型打分已退役，历史表只读保留；阶段历史接口 `GET /api/opportunity-model/phases/{symbol}` 保持在线。

阶段、红灯和见顶观察均由小时或分钟数据驱动。旧 OKX 日线阶段和红灯任务已退出调度，历史表保留。

## 控制台

| 分组 | 页面 |
| --- | --- |
| 市场 | 交易台 `/desk`（登录后默认首页）、截面 `/screener`、榜单 `/rankings`、合约 `/markets/:symbol` |
| 分析 | 特征库 `/library`、候选池与计分板 `/picks` |
| 交易 | 账户 `/account` |
| 系统 | 系统状态 `/status`、数据质量 `/quality`、设置 `/settings` |

旧的 `/feature-analysis?symbol=...`、`/movers`、`/library/cases*` 书签会自动重定向到新页面。

自动交易仅支持 OKX 实盘（模拟盘已移除）：最多持有 5 仓（单次 Jev 决策至多 2 笔），每仓保证金按总权益 ÷ 5（上限为可用余额 97%，余额不足以 95% 重试一次），支持 1–20x 用户可调逐仓杠杆（安全参考多 ≤ 7x / 空 ≤ 4x），仅挂止损（多 −10% + 见顶离场 + 48h；空 min(前高, +20%) + 48h）。交易默认关闭，开启实盘自动交易或实盘手动操作均需显式确认。通过控制台设置录入 OKX API 凭据，仅授予所需权限，禁止提现权限。参见 [线上规则总表](docs/RULES.md)、[Jev 文档](docs/JEV.md)、[交易](docs/TRADING.md) 和 [账户接入](docs/EXCHANGE_ACCOUNTS.md)。

## 快速启动

在独立开发环境准备 Docker Compose。以仓库提供的 `.env.example` 配置模板创建本地配置，设置独立数据库密码及匹配的 `DATABASE_URL`、登录用户名 `API_AUTH_USERNAME`、独立的 `API_AUTH_PASSWORD` 和至少 32 字符的 `API_JWT_SECRET`。详见 [安全配置](docs/SECURITY_CONFIG.md)。

```sh
docker compose up -d --build
docker compose ps
```

在浏览器访问 `http://localhost:8080`。API 默认仅绑定本机 8000 端口，可用 `GET /health/detailed` 检查数据库和 Redis。启用 `API_DOCS_ENABLED=true` 后可访问 `/docs`。全新数据卷由 Compose 执行初始化 SQL，已有数据卷需要显式迁移。

## 测试与部署

GitHub Actions 的重型测试对 `feat/**`、`fix/**` 与 `ci/**` 的推送触发，也支持手动触发。测试结果写到 `ci-results` 分支。生产主机禁止运行全量套件、测试构建或测试栈。

部署前审查适用的 `scripts/migrate_*.sql` 与配套回滚脚本并备份数据库。给待替换镜像保留 `rollback-YYYY-MM-DD[x]` 标签，只重建变更的服务。工作日 13:30–21:00 UTC 避免重启采集进程。回滚时恢复相应服务镜像，按变更计划执行 SQL 回滚并检查健康状态及采集进度。

## 文档索引

### 接口、安全与账户

- [API.md](docs/API.md) · 控制台 REST、WebSocket 与健康检查
- [M2_API.md](docs/M2_API.md) · 分钟特征、分析、信号和周期接口
- [authentication.md](docs/authentication.md) · 登录会话和鉴权
- [LOGIN_SIGNAL.md](docs/LOGIN_SIGNAL.md) · Signal Terminal 登录页设计与验收
- [SECURITY_CONFIG.md](docs/SECURITY_CONFIG.md) · 部署配置与安全边界
- [EXCHANGE_ACCOUNTS.md](docs/EXCHANGE_ACCOUNTS.md) · 交易所凭据与账户查询
- [TRADING.md](docs/TRADING.md) · OKX 实盘自动交易与密钥权限

### 信号、分析与研究

- [ANALYSIS_RULES.md](docs/ANALYSIS_RULES.md) · 规则优先的解释与快照
- [CASE_LIBRARY.md](docs/CASE_LIBRARY.md) · 旧案例库的快照和接口
- [CONSENSUS.md](docs/CONSENSUS.md) · 案例共识条件
- [CYCLE_LIBRARY.md](docs/CYCLE_LIBRARY.md) · 永久上涨周期、分段画像和回填
- [DEEPSEEK_PROVIDER.md](docs/DEEPSEEK_PROVIDER.md) · DeepSeek 提供商接入
- [OPPORTUNITIES.md](docs/OPPORTUNITIES.md) · 机会标签、小时排名和对照口径
- [PHASES.md](docs/PHASES.md) · 小时阶段、分钟叠加和起爆周期
- [STRATEGY_BACKTEST.md](docs/STRATEGY_BACKTEST.md) · 共识策略回测
- [TOP_WARNING.md](docs/TOP_WARNING.md) · 滚动见顶红灯和事件
- [TOP_WATCH.md](docs/TOP_WATCH.md) · 见顶观察与 24 小时评分

### 采集、特征与质量

- [BASIS_FEATURE.md](docs/BASIS_FEATURE.md) · 分钟标记价与指数价基差
- [BOOK_BAND_DEPTH.md](docs/BOOK_BAND_DEPTH.md) · 每分钟盘口价格带深度
- [BOOK_HEDGE.md](docs/BOOK_HEDGE.md) · 盘口 REST 请求的并行补发
- [BOOK_PROCESS.md](docs/BOOK_PROCESS.md) · 独立盘口采样进程
- [BOOK_REST_CLOSE.md](docs/BOOK_REST_CLOSE.md) · 分钟收盘前盘口采样
- [BOOK_SWEEP_DIAGNOSTICS.md](docs/BOOK_SWEEP_DIAGNOSTICS.md) · 盘口轮询诊断
- [BOOK_WRITE_LANE.md](docs/BOOK_WRITE_LANE.md) · 盘口数据独立写入通道
- [COLLECTOR_LATENCY.md](docs/COLLECTOR_LATENCY.md) · 采集延迟与诊断
- [CVD_INVALIDATION.md](docs/CVD_INVALIDATION.md) · 迟到成交引起的 CVD 修订
- [CVD_ROLLUP.md](docs/CVD_ROLLUP.md) · 成交写入与分钟 CVD 汇总
- [DATA_ARCHITECTURE.md](docs/DATA_ARCHITECTURE.md) · 数据源、清洗、分层和保留期
- [DISCOVERY_WATCHDOG.md](docs/DISCOVERY_WATCHDOG.md) · 合约发现看门狗
- [FEATURE_AGGREGATES.md](docs/FEATURE_AGGREGATES.md) · 旧连续聚合退役记录
- [FINAL_ROW_AUDIT.md](docs/FINAL_ROW_AUDIT.md) · final 行审计
- [LONG_SHORT.md](docs/LONG_SHORT.md) · 多空比采集和原始存储
- [MARKET_FEATURES.md](docs/MARKET_FEATURES.md) · 分钟特征与来源口径
- [MARK_INDEX_CANDLES.md](docs/MARK_INDEX_CANDLES.md) · 标记价和指数价分钟 K 线
- [OBI_10BPS_FEATURE.md](docs/OBI_10BPS_FEATURE.md) · ±10 bps 深度与盘口失衡
- [QUALITY_SIGNAL.md](docs/QUALITY_SIGNAL.md) · 数据质量控制台
- [RECENT_INVALIDATION_LANE.md](docs/RECENT_INVALIDATION_LANE.md) · 近期特征失效和重算优先级
- [REFERENCE_SYMBOLS.md](docs/REFERENCE_SYMBOLS.md) · 参考币采集模式
- [SOURCE_STATUS.md](docs/SOURCE_STATUS.md) · 特征来源状态
- [TRADE_BATCH_INGEST.md](docs/TRADE_BATCH_INGEST.md) · 批量成交写入
- [TRADE_REPAIR_REACH.md](docs/TRADE_REPAIR_REACH.md) · 成交修复范围
- [TRADE_SHARDS.md](docs/TRADE_SHARDS.md) · 成交分片进程
- [WRITER_OVERLOAD.md](docs/WRITER_OVERLOAD.md) · 写入过载修复与验收记录

### 开发与历史设计

- [DEVELOPMENT.md](docs/DEVELOPMENT.md) · 早期开发规划与实现差异
- [FEATURE_ANALYSIS_WORKFLOW.md](docs/FEATURE_ANALYSIS_WORKFLOW.md) · 特征分析工作流历史规划
- [FEATURE_RECOGNITION.md](docs/FEATURE_RECOGNITION.md) · 特征识别历史设计
- [M2_DEVELOPMENT_PLAN.md](docs/M2_DEVELOPMENT_PLAN.md) · M2 历史开发计划
- [PROJECT_OUTLINE.md](docs/PROJECT_OUTLINE.md) · 项目早期架构与规划
- [TABLE_RESET_LOOP.md](docs/TABLE_RESET_LOOP.md) · 控制台表格分页重置修复记录
