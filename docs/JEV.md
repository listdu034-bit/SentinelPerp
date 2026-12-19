# Jev v3 多空影子评估、X2/E1a 离场与 OKX 实盘自动执行

SentinelPerp 采用**进场 / 离场分离**的两段式架构（决策 39、40 分支 A）：
1. **统一 8 槽进场池（Entry）**：规则引擎每分钟维护最多 **8 个多空共用槽位**（`backend/opportunities/slots.py`，空单上限 4），每槽方向由规则固定（多 = `S1`/`S4`，空 = `T4`）并带来源标签（`feature`/`case`/`both`）。TypeSafe AI System One（`Jev`，schema **`jev-v3`**）作为影子对照评估全部多空槽位，同时每轮必记 `rule_top2_picks` 与 `random_picks`。
2. **仅止损持仓离场（Exit）**：实盘自动交易执行器（`backend/trading/executor.py` `AutoTrader`，仅 `env='live'`，`LIVE_LOCK = 420229`）按 **X2（多）** 与 **E1a（空）** 离场，交易所**仅挂止损、无止盈**（`tp_px = NULL`，`attachAlgoOrds` 不含 `tpTriggerPx`，算法历史查 `ordType='conditional'`）：
   - **多单**：`SL = entry × 0.90` 向入场价取整（CEILING，止损距离 ≤ 10%）+ 每分钟见顶信号市价离场 + 48h。
   - **空单**：提交前检查 `last_price < ref_high`（否则跳过 `above_ref_high`），`SL = min(ref_high, price × 1.20)` 向下取整且须 `> price` + 48h（不触发见顶信号离场）。

## 1. Jev 接口协议（`schema_version = "jev-v3"`）

- **模块**：`backend/opportunities/chooser.py`（`Chooser` 协议、`NullChooser`、`JevChooser`）。
- **端点**：`POST https://api.typesafe.ai/v1/systemone`（原生 `httpx.AsyncClient`，无额外 SDK 依赖）。
- **认证**：`Authorization: Bearer <JEV_API_KEY>`。
- **超时与重试**：硬超时 **5 秒**，`follow_redirects=False`，**不重试**。
- **锁与事务边界**：`pick_slots` 调度任务（每分钟第 54 秒，`cycle_watch` 之后）在 DB 锁内完成槽位更新、影子离场观测落盘与结果回填；**彻底释放 DB 锁与连接后**才发起 Jev HTTP 请求，随后再开短连接写入 `jev_decisions`。
- **数据边界**：`state.slots` 仅包含统一池多空候选市场与槽位快照（含 `direction`、`source`、多头 `rise_pct`、空头 `ref_high`/`stop`），**绝不发送**账户余额、持仓明细、UID 或交易所密钥。

### 请求格式（`jev-v3`，多空统一池）

选择键格式为 `symbol:direction`（例如 `ALT-USDT-SWAP:long`、`FIL-USDT-SWAP:short`），方向由槽位固定、Jev 绝不可翻转方向。问题包含：
- `best`（`choice`）：在各槽位固定方向下选择最佳净正收益入场或 `"none"`；
- `pnet_k`（`noul`）：第 `k` 个槽位在我方真实离场规则（多 = X2，空 = E1a）下 48h 扣 0.30% 费后净收益为正的概率（彻底移除旧 `+10% TP / -5% SL` 措辞）。

### 响应校验与门槛（防 `SENT 0.09` 弱选）

1. **严格 Pydantic 校验**：`model` 非空，`answers.best.choice` 必为已提交 `symbol:direction` 或 `"none"`，有限 `confidence ∈ [0, 1]`，无未知概率键，每个槽位均须返回 `pnet_k.noul ∈ [0, 1]`。
2. **明确空仓**：`best.choice == "none"` 直接空仓（`status = "none"`，`picks = []`）。
3. **三重门槛**：仅当 `prob > probabilities.get("none", 0.0)` **且** `prob >= 0.20` **且** `pnet >= 0.50` 时方可入选（按 `prob` 降序最多 2 笔、单币不重；方向严格取自槽位）。
4. **故障默认空仓（Fail-Closed）**：未配置 Key（`NullChooser` → `no_key`）、HTTP 401/422/429/529 或其他 `>= 400`、超时、JSON/Schema 错误一律记为空仓，但 **`rule_top2_picks` 与 `random_picks` 仍照常写入决策行**。
5. **熔断器**：连续 **3 次**错误熔断 **5 分钟**（`status = "circuit_open"`），冷却后首次成功自动复位。

## 2. 持仓离场监控（`backend/opportunities/exit_signals.py` + `executor.py`）

- **执行频率**：存在活跃实盘自动持仓时，每分钟在 `pick_slots` 任务结束后触发 `AutoTrader.tick_jev(pool)` 执行 `reconcile()`。
- **离场优先级**（位于交易所 `TP10 / SL5` 之后、`48h` 到期之前）：
  1. `top_watch`（见顶观察）
  2. `lit`（红灯）
  3. `t1_blowoff`（T1 爆空尖顶）
  4. `t4_long_crowd`（T4 多头拥挤见顶）
  5. `t3_broke`（T3 平台破位，`clear_reason = 'broke'`）
  6. `t2_post_short`（T2 空头拥挤·加仓）
  7. `hint_avoid`（别碰）
  8. `past_top`（已过顶）
  - **`t3_platform`（高位平台未破位）仅为交易台「下单」面板黄色警告徽章，不触发市价平仓。**
- **防陈旧信号误平**：严格要求 **`event_at > opened_at`**，开仓前已存在的历史信号绝不平掉新开仓位。
- **双平仓保护**：发送市价平仓前先查 `positions_history`（`_close_from_history(..., present=True)`），若交易所 TP/SL 已在轮询间隙成交，则直接回写平仓结果而不重复发送平仓单，杜绝意外反向开空；失败沿用 15 分钟重试退避（`close_confirmed_at`）。
- **落盘字段**：`trade_bot_trades.exit_reason = 'signal'`、`exit_signal`、`exit_signal_at`；`_trigger_fields` 不再用算法单覆盖已确认的 `'signal'` 原因。

## 3. v3 影子回放（X2 / E1a）与多空分列计分板

所有 `schema_version = 'jev-v3'` 决策行（`Jev`、`rule_top2`、`random2` 三臂）均从同一 **`entry_bar_time = floor_minute(decided_at) + 1m`** 的 **final** `market_features_1m` 价格起步，满 `date_trunc('hour', entry_bar_time, 'UTC') + 49h 15m` 后按 `LIMIT 2`/tick（`force_custom_plan`）写入 `v3_outcomes` JSONB：

- **多单**：复用 `slots.simulate_long_x2`（`−10% SL`、首个因果见顶离场、`48h`、无 TP、0.30% 费、多头资金费、同小时山寨基准超额）。
- **空单**：复用 `cycle_watch.score_paper_short_e1a`（冻结 `ref_high`、`SL = min(ref_high, entry × 1.20)`、`48h`、无 TP、0.30% 费、做空资金费、同小时山寨做空基准超额）。
- **`rule_top2` 基线优先级**：(a) 空单 `source='both'`（`T4 双确认`）> (b) Tier 1（`S1` 多 / `T4` 空）> (c) Tier 2（早段 `S4` 多），组内按 `strength` 降序、`symbol` 升序，最多 2 笔、单币不重。
- **计分板严格隔离与虚拟成交去重**：`scoreboard.v3` 仅统计 `schema_version = 'jev-v3'` 行（绝不混入旧 `jev-v2` 行），按 `(decided_at, id)` 顺序逐臂独立去重：同一 `(symbol, direction)` 仅在上一笔虚拟成交平仓（`exit_at`，旧行缺省回退 `entry_bar_time + 48h`）且距上次入场满 **24 小时**冷却后才计为新成交（`censored` 首笔同样阻塞重复 48h；`skipped_entry_ge_high` 未开仓、不阻塞后续重复且不计入 `raw_n`）；`t4_both` 仅从去重后的 `rule_top2` 空单中提取。各臂展示去重后 `n`、`D 天`（独立入场 UTC 天数）与小字 `去重前 N`（全部非跳过原始选中数，恒有 `n ≤ raw_n`），仅当 `n ≥ 30` **且** `D ≥ 10` 才解除 `样本不足`；旧版 `jev-v2` 展示处统一标注 `旧版 v2（未去重）`。

## 4. 独立加密密钥与实盘护栏

- **独立密钥槽位**：加密存储于 `AI_SETTINGS_DIR/jev_config.enc`（与 DeepSeek `ai_config.enc` 隔离，清除写 `jev_config.disabled`），接口均带 `Cache-Control: no-store` 且仅返回末 4 位掩码（`••••••••xxxx`）。
- **OKX 实盘专用（`env = 'live'`，模拟盘代码已移除）**：`trade_bot_settings.jev_enabled` 默认 **`FALSE`**，`order_source` 默认 **`'jev'`**（可选 `'rule_top2'`），开启需输入确认口令并校验绑定 IP 的交易密钥；最多 **2 仓**、同一 `(symbol, direction)` **24 小时冷却**与 3% 权益日停（含浮亏）跨 `jev`/`rule_top2` 合并计算，绝不换仓。
