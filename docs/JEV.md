# Jev 做多筛选器（8 槽位选 2 仓）、离场监控与模拟自动下单

SentinelPerp 采用**进场 / 离场分离**的两段式架构：
1. **做多进场（Entry）**：规则引擎每分钟维护最多 **8 个做多进场槽位**（`backend/opportunities/slots.py`，仅 `S1 慢逼空` 与 `r1` 做多；全部见顶/做空规则不进槽位，且带活跃离场信号禁入），由 TypeSafe AI System One（`Jev`，schema **`jev-v2-long`**）从中筛选至多 **2 笔多头候选**。
2. **持仓离场（Exit）**：交易机器人（`backend/trading/executor.py`）每分钟监控已持仓多单，在交易所硬括号（TP +10% / SL −5% / 48h）之内，当任一见顶离场信号在 `opened_at` 之后触发时市价平仓，并记录 `exit_reason = 'signal'` 与 `exit_signal`。

## 1. Jev 接口协议（`schema_version = "jev-v2-long"`）

- **模块**：`backend/opportunities/chooser.py`（`Chooser` 协议、`NullChooser`、`JevChooser`）。
- **端点**：`POST https://api.typesafe.ai/v1/systemone`（原生 `httpx.AsyncClient`，无额外 SDK 依赖）。
- **认证**：`Authorization: Bearer <JEV_API_KEY>`。
- **超时与重试**：硬超时 **5 秒**，`follow_redirects=False`，**不重试**。
- **锁与事务边界**：`pick_slots` 调度任务（每分钟第 54 秒，`cycle_watch` 之后）在 DB 锁内完成槽位更新、影子离场观测落盘与结果回填；**彻底释放 DB 锁与连接后**才发起 Jev HTTP 请求，随后再开短连接写入 `jev_decisions`。
- **数据边界**：`state.slots` 仅包含做多候选市场与槽位快照，**绝不发送**账户余额、持仓明细、UID 或交易所密钥。

### 请求格式（`jev-v2-long`，仅做多）

```json
{
  "model": "jev-latest",
  "state": {
    "schema_version": "jev-v2-long",
    "direction": "long",
    "open_slots_available": 2,
    "slots": [
      {
        "slot_num": 1,
        "symbol": "ALT-USDT-SWAP",
        "direction": "long",
        "rule_tier": 1,
        "rule_sources": ["s1_slow"],
        "rule_tags": ["逼空·慢(BICO型)"],
        "strength": 1.85,
        "price": 0.461,
        "price_at_enter": 0.442,
        "vol_24h_usd": 5200000.0,
        "funding": -0.0012,
        "ls": 0.82,
        "tp": 1.18,
        "time_in_slot_min": 42.0
      }
    ]
  },
  "questions": {
    "best": {
      "type": "choice",
      "instructions": "Choose the single best risk-adjusted OKX perpetual LONG entry...",
      "criteria": {
        "ALT-USDT-SWAP": "ALT-USDT-SWAP LONG tier=1 (...)",
        "none": "no trade"
      }
    },
    "tp_1": {
      "type": "noul",
      "instructions": "probability LONG entry on ALT-USDT-SWAP hits +10% TP before -5% SL within 48h"
    }
  }
}
```

### 响应校验与安全护栏

1. **严格 Pydantic 校验**：`model` 非空，`answers.best.choice` 必为已提交做多合约或 `"none"`，有限 `confidence ∈ [0, 1]`，每个槽位均须返回 `tp_i.noul ∈ [0, 1]`。
2. **明确空仓**：`best.choice == "none"` 直接空仓（`status = "none"`，`picks = []`）。
3. **概率门槛**：仅 `tp_i >= 0.42` 的多头槽位可入选（按 `best.probabilities` 降序取最多 2 个不同合约）。
4. **故障默认空仓（Fail-Closed）**：未配置 Key（`NullChooser` → `no_key`）、HTTP 401/422/429/529 或其他 `>= 400`、超时、JSON/Schema 错误一律记为空仓。
5. **熔断器**：连续 **3 次**错误熔断 **5 分钟**（`status = "circuit_open"`），冷却后首次成功自动复位。

## 2. 持仓离场监控（`backend/opportunities/exit_signals.py` + `executor.py`）

- **执行频率**：存在活跃 Jev 持仓时，每分钟在 `pick_slots` 任务结束后触发 `DemoTrader.tick_jev(..., env="demo")` 执行 `reconcile()`。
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

## 3. 三路因果影子对照与计分板

所有 `jev_decisions` 候选（`Jev ≤ 2`、按 `decision_id` 确定性随机的 `random-2`、规则分层 `rule-top-2`）均从同一 **`entry_bar_time = floor_minute(decided_at) + 1m`** 的 **final** `market_features_1m` 价格起步，扣除 **0.30%** 双边费用，满 48h + 10m 缓冲后计算三种对照（分钟覆盖 `< 95%` 标记 `censored = true` 剔除）：

1. **`bracket_only`**：纯 `TP10 / SL5 / 48h`（衡量 Jev 选币进场质量 vs `random-2` & `rule-top-2`）。
2. **`signal_exit`**：`TP10 / SL5 / 48h` 与首个因果离场信号（`event_at > entry_bar_time`，按 **`exit_bar_time = floor_minute(event_at) + 1m`** 的 final 收盘价成交）取最早（衡量离场信号是否优于纯括号）。
3. **`signal_exit_uncapped`**：`SL5` + 因果离场信号 + `48h`（**不设 `+10%` 止盈上限**，检验放跑逼空利润至见顶离场的效果）。

为保证即时计算的 `hint_avoid` / `past_top` 在影子回放中同样零前视，`pick_slots` 每分钟将当前开放影子与持仓币种的 `hint_avoid`/`past_top` 触发落盘至 `jev_exit_observations`，其余信号直接从持久化事件表（`top_watch_signals`、`top_warning_events`、`cycle_type_events`）按时间戳严格过滤读取。

- **晋升门槛**：影子计分板展示 `n`、`胜率 / 38%`、`随机2`、`规则前2` 及 `信号离场 vs 仅括号`（含 `无上限`），需满足 `n >= 30`、`胜率 > 38%` 且高于 `random-2` 方记为 `gate_passed = true`。

## 4. 独立加密密钥与模拟自动下单隔离

- **独立密钥槽位**：加密存储于 `AI_SETTINGS_DIR/jev_config.enc`（与 DeepSeek `ai_config.enc` 隔离，清除写 `jev_config.disabled`），接口均带 `Cache-Control: no-store` 且仅返回末 4 位掩码（`••••••••xxxx`）。
- **模拟盘专用**：`trade_bot_settings.jev_enabled` 默认 **`FALSE`**，界面标注 **`模拟自动下单（未验证）`**，严格仅允许 `env = 'demo'`，最多 **2 仓**、同一 `(symbol, direction)` **24 小时冷却**、不因槽位排名变化而换仓。
