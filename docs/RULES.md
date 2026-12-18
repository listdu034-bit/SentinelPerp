# 线上规则总表（去重唯一基准）

本表是 SentinelPerp 全部线上标注、进场槽位、离场监控与纸面观察规则的**唯一权威清单**（每条规则仅占一行）。核心分工：**统一 8 进场槽位（多空同池，做空上限 4）**汇总做多涨法（Tier 1 `S1` / Tier 2 早段未拥挤 `S4`）与新鲜活跃 `T4` 做空（纯纸面不下单，不进入 Jev），每槽标注来源（`特征` / `案例` / `双确认`）；**离场规则（全部见顶信号）**仍严格禁入做多槽位，专门交给交易 Agent 每分钟监控已持仓多单并在触发时市价平仓；**纸面做空观察**继续作为 `2027-01-25` 前向评估口径，绝不下单。

## 一、进场规则（Entry — 统一 8 进场槽位 · 空最多 4）

| 规则名 | 模块 | 因果定义（仅用 `<= now` 数据） | 状态 | 决策文档 |
| --- | --- | --- | --- | --- |
| S1 慢逼空 `s1_slow` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点（`<= 3h` 或 `>= 0.85 × high`），`hours_up > 6h` + `funding_sq`（加权 `< -5 bps` 或单小时 `<= -10 bps`）+ 期间 `ls_min < 1.0` + 币本位 `oi_chg >= +30%` + `short_liq > long_liq`；同步记入 `cycle_type_events` (`kind='rise'`)；槽位 Tier 1（标签 `S1 慢逼空`） | live | decisions/21, 22, 24, 25, 28, 32 |
| S4 加仓拉升·未拥挤 `s4_build`（早段） | `backend/opportunities/cycle_watch.py`、`backend/opportunities/slots.py` | 活跃 `cycle_type_events` (`kind='rise'`, `type='s4_build'`)，且同时满足**早段未拥挤**：`rise_so_far = live_price / cycle.start_price - 1 < 50%`（缺 `start_price` 不可入槽）+ 实时有效散户多空比 `account_ls < 1.2`；槽位 Tier 2（标签 `S4 加仓拉升·未拥挤`） | live | decisions/21, 24, 28, 32 |
| 统一 8 进场槽位 `pick_slots`（多空同池，空最多 4） | `backend/opportunities/slots.py` | 每分钟 `cycle_watch` 后运行：**多空共用 8 个固定槽位（`slot_index 1..8`，`MAX_SHORT_IN_POOL = 4`）**，无空位时绝不跨方向驱逐已持仓槽位；部署首个 tick 自动原地重排旧分池冲突编号（仅 `UPDATE slot_index`，不写假进出事件；防御性超 8 槽溢出按 `rank_drop` 移出）。空槽优先级：**`both` 双确认 T4（空） > Tier 1 = `s1_slow`（多）与未双确认 `t4_long_crowd`（空）**（同层按方向内排序确定性交替） > **Tier 2 = 早段未拥挤 `s4_build`（多）**，不足 8 个留空；每槽在 `snapshot.source` 标记来源（`'feature' | 'case' | 'both'` → UI `特征`/`案例`/`双确认`）。**案例相似联动（决策 38）**：新 `T4` 候选评一次写入 `case_signals`（带 savepoint + 3s 超时隔离与小时级负缓存），触发 `fire=true` 升级 `source='both'`（`双确认`）并排在未触发 `T4` 之前；`fire=false` 保持 `source='feature'` 并附 `case_disagree=true`（徽章 `案例分歧`，**不拦截**）；多头候选评一次仅附提示 `case_hint='support'|'unsupport'`（`案例支持`/`案例不支持`），不改 `source` 与优先级；**纯案例无特征规则绝不进槽**。**做多侧**：仅 `s1_slow` / 早段 `< +50%` 且 `LS < 1.2` 的 `s4_build`，绝不接 `r1`/`s2_rocket`/`s3_retail_long`；硬禁（BTC/ETH、`< $1M`、`> 10m`、`别碰`、`红灯`、`已过顶`、活跃离场信号 `T1`/`T2`/`T3 broke`/`T4`/`top_watch ≤ 1h`）+ 2m 确认，失效记 `'ineligible'`、硬禁记 `'banned'`；49h15m 后按 **X2 实盘口径**（`−10% SL` / 见顶离场 / `48h` / 0.30% 费 / 多头资金费 / 全山寨基准）结算并保留 `24h`/`TP10·SL5`。**做空侧**：仅部署后活跃 `t4_long_crowd`（`<= 12h`、单事件至多一次、`price < ref_high`、非 BTC/ETH、新鲜 `<= 10m`、量 `>= $1M`、无活跃 `squeeze pump`、资金费 `> -5 bps`、非 `hint_avoid`，不复检实时 LS）+ 2m 确认；冻结 `ref_high` 与 `stop = min(ref_high, entry × 1.20)`，触及 `squeeze_pump`（`'banned'`）、`price >= stop`（`'ineligible'` + `'new_high'`/`'stop_20pct'`）或 `48h`（`'time_48h'`）移出；49h15m 后按 **E1a**（0.30% 费、做空资金费、`+20% SL / 48h` 山寨做空基准）结算，日志按方向和来源（`by_source`）严格拆分绝不混算；两侧各自 `n < 30` 标 `观察中 · 样本不足`，复查 **2027-01-25** | live / paper | decisions/25, 28, 29, 37, 38 |
| Jev v3 影子评估与模拟盘联调 `jev_chooser` | `backend/opportunities/chooser.py`、`backend/trading/executor.py` | Schema `jev-v3`（多空统一池，方向由槽位固定绝不翻转，选择键 `symbol:direction`）：发送全部多空槽位（含 `source`、多头 `rise_pct`、空头 `ref_high`/`stop`），逐槽询问 `pnet_k`（48h 扣 0.30% 费后净正概率，按我方真实离场规则：多 = X2，空 = E1a，无 `+10% TP / -5% SL` 口径）；门槛 `prob > none` 且 `prob >= 0.20` 且 `pnet >= 0.50`（最多 2 笔、单币不重）。每条决策均记录 `rule_top2_picks`（优先级：(a) `T4 双确认` 空单 > (b) Tier 1 `S1`/`T4` > (c) Tier 2 早段 `S4`，组内按强度降序）与 `random_picks`，即使 Jev `no_key`/`none`/`error`/`circuit_open` 仍完整记录。影子回放满 `floor_hour(entry_bar_time) + 49h15m`（`LIMIT 2`/tick）后复用 `simulate_long_x2`（多）与 `score_paper_short_e1a`（空）写入 `v3_outcomes`，计分板按方向（多 / 空）与臂（Jev / 规则前 2 / 随机 2，空侧另列 `T4 双确认`）严格拆分且绝不混入旧 `jev-v2` 行（`n < 30` 标 `样本不足`）。OKX **模拟盘专用**（`env='demo'`，默认关闭，标注 `模拟盘联调（策略未验证）`）：支持 `order_source ∈ {'rule_top2', 'jev'}`（默认 `rule_top2`），多空均可开仓、仅挂止损（无交易所止盈）：多 `SL = entry × 0.90` 向入场价取整（回撤 ≤ 10%）+ 见顶离场 + 48h；空开仓前要求 `price < ref_high`（否则跳过 `above_ref_high`），`SL = min(ref_high, price × 1.20)` 向下取整且须 `> price` + 48h（无见顶离场）；最多 2 仓、24h 冷却与日停均跨自动来源合并计算 | shadow / demo-off | decisions/25, 37, 38, 39, 40 |

## 二、离场规则（Exit — 见顶信号，仅管理已持仓多单，禁入槽位）

离场监控在 `backend/trading/executor.py` 每分钟运行（按 `backend/opportunities/exit_signals.py` 统一口径），仅在交易所 `TP10 / SL5` 之后、`48h` 到期之前生效；严格要求信号时间 **`event_at > opened_at`**（防刚开仓即被旧信号误平），平仓前复用 `positions_history` 双平仓保护防反向开空。

**离场优先级**：`top_watch > 红灯 (lit) > T1 爆空尖顶 > T4 多头拥挤回落 > T3 平台破位 (broke) > T2 顶后空头拥挤 > 别碰 (hint_avoid) > 已过顶 (past_top)`。

| 规则名 | 模块 | 因果定义（仅用 `<= now` 数据） | 离场动作 | 决策文档 |
| --- | --- | --- | --- | --- |
| 见顶观察 `top_watch` | `backend/opportunities/top_watch.py` | 分钟级放量急涨与爆仓/盘口见顶信号（优先级 1）；同时作为 1h 入槽禁令 | 触发市价离场 (`exit_reason='signal'`) | decisions/03, 25 |
| 红灯 `lit` | `backend/opportunities/top_warning_live.py` | 开放周期或 30 日低点翻倍拉升，现价 `>= 0.70 × high`，散户多空比从低点翻倍且 `>= 1.0`，大户持仓比回落至 `<= 0.70 × tp_max`（排除 BTC/ETH；优先级 2） | 触发市价离场 + 禁入槽位 | decisions/11, 15, 25 |
| T1 爆空尖顶 `t1_blowoff` | `backend/opportunities/cycle_watch.py` | 开放上涨周期当前高点 `H` 成交额 `>= 3 × vol_P0` + `short_liq > long_liq`，且 `0 <= elapsed_h <= 6h` 内现价 `<= 0.90 × H`（优先级 3） | 触发市价离场 + 禁入槽位 | decisions/23, 24, 25, 32 |
| T4 多头拥挤回落 `t4_long_crowd` | `backend/opportunities/cycle_watch.py` | `h_H` 散户多空比 `>= 1.2` 且资金费 `>= 0`，`now >= h_H + 1h`，严格自 `h_H` 之后 `long_liq > short_liq`，现价 `<= 0.95 × H`（优先级 4） | 触发市价离场 + 禁入槽位 | decisions/23, 24, 25, 32 |
| T3 平台派发 / T3 平台破位 `t3_platform` / `t3_broke` | `backend/opportunities/cycle_watch.py` | `elapsed_h >= 12h` + `h_H` 非高潮 + 高点后维持 `>= 0.90 × H` + 币本位 `oi_chg <= +10%`；破 `0.90 × H` 时按 `clear_reason = 'broke'` 清除（优先级 5） | 平台期仅**警告徽章**；`broke` 触发市价离场 + 1h 禁入 | decisions/23, 24, 25, 32 |
| T2 顶后空头拥挤 `t2_post_short` | `backend/opportunities/cycle_watch.py` | `elapsed_h >= 3h` + 现价 `< 0.85 × H` + 高点后有效资金费分钟 `>= 30` 且加权 `< -5 bps` + 币本位 `oi_chg(H→now) >= -10%`（优先级 6） | 触发市价离场 + 禁入槽位 | decisions/23, 24, 25, 32 |
| 别碰 `hint_avoid` | `backend/api/routes/desk.py`、`backend/opportunities/picks.py` | `past_top` + 最新资金费率 `<= -0.0010` + 有效散户多空比 `>= 1.2`（排除 BTC/ETH；优先级 7） | 触发市价离场 + 双向禁选 | decisions/12, 13, 25 |
| 已过顶 `past_top` | `backend/opportunities/top_warning_live.py` | 曾触发翻倍拉升但现价 `< 0.70 × ref_high`（与红灯互斥；优先级 8） | 触发市价离场 + 禁入槽位 | decisions/11, 15, 25 |

## 三、纸面做空观察、涨法标注与对照组（不进槽位，不下单）

| 规则名 | 模块 | 因果定义（仅用 `<= now` 数据） | 状态 | 决策文档 |
| --- | --- | --- | --- | --- |
| 前瞻纸面做空 `T4+E1a` (主) / `T2+E1a,E1b` (对照) | `backend/opportunities/cycle_watch.py` | 基于部署后新增 `cycle_type_events`（历史行标 `pre_deploy` 排除）：复用 `entry_bar_time = floor_minute(first_at) + 1m` 最终收盘价（若 `entry >= ref_high` 跳过记 `skipped_entry_ge_high`）；**E1a** 在 1m 最终行上按 `stop = min(ref_high, entry × 1.20)`（触及分钟高点按止损价成交）或 `48h` 最终收盘平仓，无 TP，扣 `0.30%` 费用并按 `00/08/16 UTC` 计 `sum_short_funding` 资金费（做空收正费率），覆盖率 `< 95%` 删失；同期山寨对照取 `feature_hourly` `+20% SL / 48h`；`T2` 另在小时栏位记录 **E1b** 逼空反抽离场对照列；满 `floor_hour(entry_bar_time) + 49h 15m` 结算（`LIMIT 2`/tick），复查 **2027-01-25**（`n < 30` 标 `样本不足`），继续在 `/picks`「纸面做空观察」卡片作为前向权威评估口径展示（`T4` 另以独立 4 槽做空观察视图展示于交易台与 `/picks`，不进 8 做多槽位、不进 Jev、绝不下单） | forward paper | decisions/27, 37 |
| 因果案例锚点与相似打分 `case_anchors` / `case_signals` | `backend/library/case_anchors.py` | 每小时第 18 分钟（咨询锁 `LOCK = 420228`，`8s` 超时）基于已发布小时（`<= h`）在非 BTC/ETH 上涨周期上生成做多锚点（`trigger_at + {0,6,12,24,36,48}h`、近高点 `>= 0.85 × H` 且 `evaluate_squeeze_phase` 无顶型）与做空锚点（收盘首次从 `> 0.95 × H` 跌至 `<= 0.95 × H`，每 `(cycle_id, ref_high_at)` 一次，保留假顶）；满 `anchor_hour + 49h 15m <= now` 按实盘 `1m_live` X2/E1a 标注成熟入池（历史回填标 `hourly_backfill`，报告与 UI 严格拆分）。锁定打分规则（严禁自动调参）：`k = 15`、成熟池 `>= 30` 周期、至少 4 项共有特征、百分位仅由成熟池计算、排除同周期与 72h 同币、每周期仅取最近 1 个邻居；触发条件 `win_share >= 0.60` 且 `mean_net > +1.0%` 且 `mean_excess > 0`。纯案例仅写影子日志，绝不单独进槽；复查 **2027-01-25** | shadow / T4 confirm | decisions/38 |
| 火箭回落 `rocket_fade` | `backend/opportunities/cycle_watch.py` | 仅基于已发布小时（`hour <= latest_pub`）：主锚点停顿 3h、`running_high >= 1.3 × base30`、`hours_up <= 3h` 或 `rise >= 50%`；资金费 `< -5 bps` 记 `blocked = true`；跟踪 72h/20%SL 与 48h 做空收益及随机对照 | paper short | decisions/06, 07, 25 |
| 选币做空日志 `r1` (short) | `backend/opportunities/picks.py` | `past_top` + 周期或 7d 内高点 + 资金费 `> -5 bps` + 无活跃逼空 + 非别碰；仅记录在 `/picks` 归档，不进 8 做多槽位 | paper short | decisions/16, 22, 25 |
| S2 火箭拉升 `s2_rocket` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点，`hours_up <= 6h` + `rise >= +30%` + `short_liq > long_liq` + 币本位 `oi_chg < +15%` + 挤压确认 + 有限资金费；仅标注分型（空头侧由 `rocket_fade` 纸面跟踪），绝不进槽位 | live label | decisions/21, 22, 24, 28, 32 |
| S3 负费率·散户偏多 `s3_retail_long` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点，`funding_sq` + `ls_min >= 1.0` 且非 `s2_rocket`；仅作 `s1-slow` 纸面对照组，绝不进槽位 | control / journal | decisions/21, 22, 25, 28, 32 |
| S4 加仓拉升 `s4_build`（全量事件） | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点，`not funding_sq` + 币本位 `oi_chg(start→now) >= +15%` + `hours_up > 6h`；交易台「选中」面板弱展示，仅在满足早段（`< +50%`）且未拥挤（`LS < 1.2`）时进入槽位 Tier 2（见第一表） | live / paper | decisions/21, 24, 28, 32 |
| 逼空中·禁空 `pump (NULL)` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点且 `funding_sq` 成立、但不满足 S1/S2/S3 的保守禁空行（`squeeze_type IS NULL`） | live guard | decisions/07, 11, 22 |
| 空头拥挤 `fall` | `backend/opportunities/cycle_watch.py` | 开放上涨周期过顶后（`> 3h` 且 `< 0.85 × high`），高点后累计 `>= 30` 有效分钟资金费均值 `< -5 bps`（满足 T2 时标子类型 `t2_post_short`） | live guard | decisions/11, 15, 24 |
| 假设轨道 `s1-slow` / `s3-retail-long` | `backend/opportunities/picks.py` | `/picks` 归档中的做多纸面对照轨道，复查 ~2027-01-15 | journal | decisions/21, 22 |

## 四、已停用历史轨道（只读保留、存量继续回填至 48h）

| 规则名 | 模块 | 停用说明 | 状态 | 决策文档 |
| --- | --- | --- | --- | --- |
| 选币定时任务 `coin_picks`（`r1` / `s1-slow` / `s3-retail-long`） | `backend/opportunities/picks.py`、`backend/features/runtime.py` | 2026-12-18 停用（由统一 8 槽位 / 纸面做空 / 案例相似替代）：`COIN_PICKS_ENABLED` 默认 `false`（不调度 `coin_picks`）；`/picks` 全部历史轨道标 `已停用 · 2026-12-18` 只读保留，环境变量设 `true` 重启 API 可恢复调度 | stopped | decisions/16, 28, 36, 41 |
| 异动定时任务 `movers` | `backend/movers/live.py`、`backend/features/runtime.py` | 2026-12-18 停用（原 `/movers` 页面已下线，无实时页面或槽位消费 `mover_events`）：`MOVERS_ENABLED` 默认 `false`（不调度 `movers`），环境变量设 `true` 重启 API 可恢复调度 | stopped | decisions/31, 41 |
| 选币做多日志 `r1` (long) / `up-v1` | `backend/opportunities/picks.py`、`backend/features/runtime.py` | 上涨模型于 2026-12-17 停用：`OPPORTUNITY_SCORE_ENABLED` 默认 `false`（不调度 `opportunity_score`），`r1` 停止生成做多新行且不再发布 `opportunities:r1_long_eligible:v1`；保留表/存量历史，环境变量设 `true` 重启 API 可回滚调度 | stopped | decisions/16, 28, 36 |
| 假设轨道 `h1-funding` | `backend/opportunities/picks.py` | 原单指标负资金费规则，2026-12-16 停用 | stopped | decisions/18, 20 |
| 假设轨道 `h2-squeeze` | `backend/opportunities/picks.py` | 原混杂 S1/S3 的 pump 逼空轨道，2026-12-16 停用并入 `s1-slow` / `s3-retail-long` | stopped | decisions/18, 22 |
| 假设轨道 `h3-bico` | `backend/opportunities/picks.py` | 原 BICO 子集（缺 OI 与爆仓项），2026-12-16 停用并入 `s1-slow` | stopped | decisions/18, 22 |

## 五、日志降噪策略（决策 41）

- **APScheduler**：`apscheduler`、`apscheduler.scheduler`、`apscheduler.executors.default` 设为 `WARNING`（仅保留异常与漏跑告警）。
- **Uvicorn 访问日志**：`uvicorn.access` 挂载 `PollingAccessLogFilter`，丢弃 2xx/304 的轮询 `GET`（`/api/desk`、`/api/desk/live/*`、`/api/desk/chart/*`、`/api/picks/*`、`/api/exchanges/*/bot/jev`、`/api/v1/market`、`/api/status*`、`/api/v1/status*`、`/health`），保留所有 `>= 400`、非 `GET` 写操作、其它路径及 `SlowRequestMiddleware` 慢请求告警。
- **后台周期任务**：`pipeline_hours_warm` 仅在 `refreshed > 0` 或 `failed > 0` 时写 INFO；`feature_tick_summary` 正常情况下每 15 分钟写一次 INFO，出现任意异常（超时、未完成、脏队列或积压非零、`oldest_pending` 非空）立即输出。
- **采集进程状态日志**：`collector` / `books` / `trades` 保持每 5 秒写入 Redis 心跳不变，状态字典 INFO 日志经 `StatusLogThrottle` 限频为每 60 秒一次或关键状态/错误/重连字段变化时立即输出（随下次采集进程重启生效）。

## 规则交叠与优先级说明（S1–S4 × T1–T4）

- **顶型互斥优先级**：同一开放周期的当前最高点 `H` 按 **`T1 > T2 > T3 > T4`** 取唯一实时顶型，并在任意新高出现时全部清除（`clear_reason = 'new_high'`）重新评估；`T3` 跌破 `0.90 × H` 时按 `'broke'` 清除；周期结束按 `'cycle_end'` 清除。
- **交易台单徽章原则**：同一币种在「选中」面板最多渲染一条状态横幅：**`别碰 (hint_avoid) > 见顶形态 (T1–T4) > 逼空拉升 (S1–S3/NULL) > 空头拥挤 (fall) > 加仓拉升 (S4 弱标签)`**；当 `T1`/`T3`/`T4` 在近高点与涨法并存时，仅显示见顶形态徽章，并将先期涨法与联合数值放入悬浮 `title`。
- **进场 vs 离场彻底分离**：任何活跃离场信号（`top_watch` ≤ 1h、`红灯`、`T1`/`T2`/`T4`、`T3 broke` ≤ 1h、`别碰`、`past_top`）都会立即禁止该币进入或留在做多槽位，彻底避免「上一分钟进场、下一分钟离场」的自相矛盾。
- **统一命名与特征库「规则」总览（`/library?tab=rules`，决策 32）**：后端规则注册表 `backend/library/rules_registry.py` 为全站唯一命名来源——涨法：`S1 慢逼空`、`S2 火箭拉升`、`S3 负费率·散户偏多`、`S4 加仓拉升`、`S5 普通上涨`；见顶：`T1 爆空尖顶`、`T2 顶后空头拥挤`、`T3 平台派发`（破位为 `T3 平台破位`）、`T4 多头拥挤回落`、`T5 其他/混合见顶`；下跌：`F1 一泻到底`、`F2 阶梯阴跌`、`F3 逼空反抽`、`F4 浅跌横盘`、`F5 快浅回调`。`library_cycles` 上的事后 `rise_type` / `top_type` / `st_type_basis` 仅用于特征库事后解剖与筛选，**严禁**任何实时任务（`cycle_watch`、`slots`、`exit_signals`、`chooser`、`picks`、`desk`）读取。
