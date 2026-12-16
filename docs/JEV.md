# Jev 筛选器（8 槽位选 2 仓）与模拟自动下单

SentinelPerp 使用 TypeSafe AI System One（`Jev`）作为第二阶段决策器：从规则引擎维护的 **8 个实时联合规则槽位**（`backend/opportunities/slots.py`）中选出至多 **2 笔**合约交易候选，并在用户显式开启时经由 **OKX 模拟盘**执行（默认关闭，标注 **模拟自动下单（未验证）**）。

## 1. 架构与接口协议

- **模块**：`backend/opportunities/chooser.py`（`Chooser` 协议、`NullChooser`、`JevChooser`）。
- **端点**：`POST https://api.typesafe.ai/v1/systemone`（原生 `httpx.AsyncClient`，无额外 SDK 依赖）。
- **认证**：`Authorization: Bearer <JEV_API_KEY>`。
- **超时与重试**：硬超时 **5 秒**，`follow_redirects=False`，**不重试**。
- **锁与事务边界**：`pick_slots` 调度任务（每分钟第 54 秒，`cycle_watch` 之后）先在 DB 事务/咨询锁内完成 8 槽位更新与结果回填；**彻底释放 DB 锁与连接后**才发起 Jev HTTP 请求，随后再开短连接落盘 `jev_decisions`。
- **数据边界**：请求体 `state.slots` 仅包含市场与槽位快照（合约名、方向、规则分层/标签、价格、24h 成交额、资金费、多空比、回撤、驻留分钟数），**绝不发送**账户余额、持仓明细、UID 或交易所密钥。

### 请求格式（`schema_version = "jev-v1"`）

```json
{
  "model": "jev-latest",
  "state": {
    "schema_version": "jev-v1",
    "open_slots_available": 2,
    "slots": [
      {
        "slot_num": 1,
        "key": "ALT-USDT-SWAP:long",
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
        "drawdown_from_high": null,
        "time_in_slot_min": 42.0
      }
    ]
  },
  "questions": {
    "best": {
      "type": "choice",
      "instructions": "Choose the single best risk-adjusted OKX perpetual trade...",
      "criteria": {
        "ALT-USDT-SWAP:long": "ALT-USDT-SWAP long tier=1 (...)",
        "none": "no trade"
      }
    },
    "tp_1": {
      "type": "noul",
      "instructions": "probability price hits +10% before -5% within 48h for this direction (ALT-USDT-SWAP:long)"
    }
  }
}
```

### 响应校验与安全护栏

1. **严格 Pydantic 校验**：`model` 非空，`answers.best` 包含合法 `choice`（必为已提交槽位键或 `"none"`）、有限 `confidence ∈ [0, 1]` 与合法 `probabilities`，每个槽位均须返回 `tp_i.noul ∈ [0, 1]`。
2. **明确空仓**：`best.choice == "none"` 直接空仓（`status = "none"`，`picks = []`）。
3. **概率门槛**：只有满足 `tp_i >= 0.42` 的槽位才会入选（按 `best.probabilities` 降序取最多 2 个不同合约；不足 2 个则只取达标者，全不达标则空仓）。
4. **故障默认空仓（Fail-Closed）**：未配置 Key（`NullChooser` → `no_key`）、HTTP 401/422/429/529 或其他 `>= 400`、超时、JSON/Schema 错误一律记为空仓，绝不静默降级为盲目下单。
5. **熔断器**：连续 **3 次**错误触发熔断 **5 分钟**（`status = "circuit_open"`），期间不发起外部请求；冷却后首次成功自动复位。

## 2. 调用节奏与审计记录

- **触发条件**（`should_run_chooser`）：
  1. 8 个实时槽位成员发生变化（`trigger_reason = "slot_change"`）；或
  2. 当前模拟盘持仓 `< 2` 且距上次决策已满 **15 分钟**（`trigger_reason = "periodic"`）。
  3. 槽位为空时不调用。
- **审计表 `jev_decisions`**：每次决策完整记录 `decided_at`、`trigger_reason`、`schema_version`、`model_id`、`chooser_kind`、`status`、`error`、`input_hash`、`request_json`、`raw_response_json`、`latency_ms`、`entry_bar_time`、`slots_json`，以及三组对照候选：
  - `picks`：Jev 选中（≤ 2 笔）
  - `random_picks`：按 `decision_id` 确定性随机抽取的 `random-2`
  - `rule_top2_picks`：按规则分层与强度排序的 `rule-top-2`

## 3. 因果回填与影子计分板

- 满 48h + 10m 缓冲后，由同一分钟任务（每次最多回填 5 条）按 `entry_bar_time = floor_minute(decided_at) + 1m` 的 **final** `market_features_1m` 价格，统一计算 `jev`、`random-2`、`rule-top-2` 的 `tp10` 命中数与 `24h` 毛收益（分钟覆盖 `< 95%` 标记 `censored = true` 并在统计中剔除）。
- **晋升门槛**：影子计分板公开展示 `n`、命中率与 38% 门槛（TP +10% / SL −5% 的无偏盈亏平衡为 33.3%，计入费用缓冲后设 38%），以及对比 `random-2` 与 `rule-top-2` 的实时表现。需同时满足 `n >= 30`、胜率 `> 38%` 且高于 `random-2` 方为达标（`gate_passed = true`）。

## 4. 独立加密密钥与模拟自动下单隔离

- **独立密钥槽位**：Jev Key 加密保存在 `AI_SETTINGS_DIR/jev_config.enc`（与 DeepSeek/OpenAI/Claude 的 `ai_config.enc` 完全隔离，共用 `fernet.key` 但互不覆盖；清除时写 `jev_config.disabled` 屏蔽环境变量回退）。
- **脱敏与禁缓存**：`/api/settings/jev-config*` 均带 `Cache-Control: no-store`，仅返回末 4 位掩码（`••••••••xxxx`），密钥绝不写入日志。
- **模拟盘专用机器人**：`DemoTrader.tick_jev(..., env="demo")` 与旧 `consensus_signals` 解耦，仅消费最新 `jev_decisions`：
  - 独立开关 `trade_bot_settings.jev_enabled` 默认 **`FALSE`**，界面明确标注 **`模拟自动下单（未验证）`**；
  - 硬性限制 `env = 'demo'`（任何非 `demo` 调用直接返回，绝不触碰实盘密钥）；
  - 最大持仓 **2 仓**（TP +10% / SL −5% / 48h 到期平仓，复用 `daily_loss_pct` 日内止损）；
  - 同一 `(symbol, direction)` **24 小时冷却**；
  - **不因槽位排名变化而换仓**，已开仓位由止盈/止损/48h 时间出场自然结束；
  - 交易台「下单」面板同时展示每笔持仓与近 5 笔平仓的**真实行情收益**与**模拟盘盈亏**，空仓时明确区分 `空仓观望 · Jev 未接入` / `空仓观望 · 未达标` / `空仓观望 · 自动下单关闭`。
