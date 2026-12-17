# 线上规则总表（去重唯一基准）

本表是 SentinelPerp 全部线上标注、进场槽位、离场监控与纸面观察规则的**唯一权威清单**（每条规则仅占一行）。核心分工：**做多进场规则**进入 8 做多槽位与 Jev 筛选；**独立 4 做空槽位**仅接收新鲜活跃 `T4` 做空观察（纯纸面不下单，不与 8 做多槽混用，不进入 Jev）；**离场规则（全部见顶信号）**仍严格禁入做多槽位，专门交给交易 Agent 每分钟监控已持仓多单并在触发时市价平仓；**纸面做空观察**继续作为 `2027-01-25` 前向评估口径，绝不下单。

## 一、进场规则（Entry — 8 做多槽位 + 独立 4 做空观察槽）

| 规则名 | 模块 | 因果定义（仅用 `<= now` 数据） | 状态 | 决策文档 |
| --- | --- | --- | --- | --- |
| S1 慢逼空 `s1_slow` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点（`<= 3h` 或 `>= 0.85 × high`），`hours_up > 6h` + `funding_sq`（加权 `< -5 bps` 或单小时 `<= -10 bps`）+ 期间 `ls_min < 1.0` + 币本位 `oi_chg >= +30%` + `short_liq > long_liq`；同步记入 `cycle_type_events` (`kind='rise'`)；槽位 Tier 1（标签 `S1 慢逼空`） | live | decisions/21, 22, 24, 25, 28, 32 |
| S4 加仓拉升·未拥挤 `s4_build`（早段） | `backend/opportunities/cycle_watch.py`、`backend/opportunities/slots.py` | 活跃 `cycle_type_events` (`kind='rise'`, `type='s4_build'`)，且同时满足**早段未拥挤**：`rise_so_far = live_price / cycle.start_price - 1 < 50%`（缺 `start_price` 不可入槽）+ 实时有效散户多空比 `account_ls < 1.2`；槽位 Tier 2（标签 `S4 加仓拉升·未拥挤`） | live | decisions/21, 24, 28, 32 |
| 8 做多进场槽位 `pick_slots` | `backend/opportunities/slots.py` | 每分钟 `cycle_watch` 后运行：**仅**汇总特征库涨法 Tier 1 `s1_slow`（活跃涨法事件或逼空 pump）与 Tier 2 `s4_build`（早段 `< +50%` 且散户多空比 `< 1.2`）；**不再**接入 `r1` / `up-v1` 模型，绝不接入 `s2_rocket`、`s3_retail_long` 及任何见顶/做空规则。排序：Tier 1 优先于 Tier 2，同层按 `rise_so_far` 从小到大、并列按 `first_at` 从早到晚，最多 8 个、不足留空。执行硬禁（BTC/ETH、`< $1M` 量、`> 5m` 陈旧、`别碰`、`红灯`、`已过顶`、以及任何活跃离场信号 `T1`/`T2`/`T3 broke`/`T4`/`top_watch ≤ 1h`）+ 连续 2 分钟入槽确认；移出仅在类型清除或 Tier 2 早段/未拥挤条件失效时记 `exit_reason='ineligible'`（`snapshot.exit_detail` 记录具体原因），或硬禁/离场信号触发时记 `'banned'`（移除 `rank_drop` 滞回，枚举值仅兼容旧行）；`n < 30` 标注 `观察中 · 样本不足`。同时保留既有 `24h` / `TP10·SL5` 结算列，并在部署后新增 **X2 实盘口径**前瞻计分（历史存量标 `pre_deploy` 排除；`runtime.py` 将未结算槽位币种并入 `obs_syms` 持久化 `hint_avoid`/`past_top`）：复用 `entry_bar_time`/`entry_price`，**−10% 止损**（分钟低点，同分钟先于见顶信号判定）、最早因果见顶信号（`event_at > entry_bar_time`，按 `floor_minute(event_at)+1m` 最终收盘成交）、**48h 上限**、无止盈、0.30% 费用、`00/08/16 UTC` 多头资金费（`= -sum_short_funding`，收负付正）、覆盖率 `< 95%` 删失；满 `floor_hour(entry_bar_time)+49h 15m` 后按 `LIMIT 2`/tick 结算（`force_custom_plan`、`statement_timeout = '8s'`），同期基准 `x2_alt_net` 取 `feature_hourly` 全山寨 `−10%止损/48h`（无见顶离场），复查 **2027-01-25**（`n < 30` 标 `样本不足`） | live / paper | decisions/25, 28, 29 |
| 4 做空进场槽位 `pick_slots` (`direction='short'`) | `backend/opportunities/slots.py` | 独立于 8 做多槽位的最多 4 槽做空池（`slot_index 1..4`、`direction='short'`，多空互不挤占；`T4` 币种仍严格禁入做多槽位）。**仅**接收部署后活跃未清除的 `t4_long_crowd`（排除 `pre_deploy`、不接 `T2`），满足 `now - first_at <= 4h`、单事件至多入槽一次（按 `t4_event_id` 与 `(cycle_id, ref_high_at)` 去重）、现价 `< ref_high`、非 BTC/ETH、分钟新鲜 `<= 10m`、24h 成交量 `>= $1M`、无活跃 `squeeze pump`、实时资金费率 `> -0.0005`（`> -5 bps`）且非 `hint_avoid`（**不**复检实时散户多空比 `LS`），连续 2 分钟确认入槽并在 `snapshot` 冻结 `ref_high` 与 `stop = min(ref_high, entry × 1.20)`。移出沿用 `exit_reason` CHECK 约束（`'banned'`/`'ineligible'`）并将具体原因写入 `snapshot.exit_detail`：`squeeze_pump`（`'banned'`）、`price >= stop`（`'ineligible'` + `'new_high'`/`'stop_20pct'`）或满 48h（`'ineligible'` + `'time_48h'`）。49h15m 后复用 `cycle_watch.py` **E1a** 计分器（0.30% 费用、做空资金费、`+20% SL / 48h` 山寨做空基准；`stop` 映射为 `x2_exit_reason='sl'`、`x2_exit_signal='e1a_stop'`），日志按方向严格拆分绝不与做多 X2 混算；不进入 Jev 筛选，纯纸面不下单，标注 `观察中 · 样本不足` | paper / observe | decisions/37 |
| Jev 做多筛选与模拟下单 `jev_chooser` | `backend/opportunities/chooser.py`、`backend/trading/executor.py` | Schema `jev-v2-long`（仅做多，严格忽略做空槽位）：做多槽位变更或持仓 `< 2` 且满 15m 触发（DB 锁外原生 `httpx` 5s 超时、3 错熔断 5m、故障空仓），在 8 做多槽位中选最多 2 笔且须 `tp >= 0.42`；影子计分板按最终 1m 价格（扣 0.30% 费用）三路对比 `bracket_only` / `signal_exit` / `signal_exit_uncapped` 及 `random-2` / `rule-top-2`（均仅做多）；OKX 模拟盘开关 `jev_enabled` 默认 **OFF**（`模拟自动下单（未验证）`），最多 2 仓、24h 冷却、不换仓 | shadow / demo-off | decisions/25, 37 |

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
| 选币做多日志 `r1` (long) / `up-v1` | `backend/opportunities/picks.py`、`backend/features/runtime.py` | 上涨模型于 2026-12-17 停用：`OPPORTUNITY_SCORE_ENABLED` 默认 `false`（不调度 `opportunity_score`），`r1` 停止生成做多新行且不再发布 `opportunities:r1_long_eligible:v1`；保留表/存量历史并继续回填至 48h，环境变量设 `true` 重启 API 可回滚调度 | stopped | decisions/16, 28, 36 |
| 假设轨道 `h1-funding` | `backend/opportunities/picks.py` | 原单指标负资金费规则，2026-12-16 停用 | stopped | decisions/18, 20 |
| 假设轨道 `h2-squeeze` | `backend/opportunities/picks.py` | 原混杂 S1/S3 的 pump 逼空轨道，2026-12-16 停用并入 `s1-slow` / `s3-retail-long` | stopped | decisions/18, 22 |
| 假设轨道 `h3-bico` | `backend/opportunities/picks.py` | 原 BICO 子集（缺 OI 与爆仓项），2026-12-16 停用并入 `s1-slow` | stopped | decisions/18, 22 |

## 规则交叠与优先级说明（S1–S4 × T1–T4）

- **顶型互斥优先级**：同一开放周期的当前最高点 `H` 按 **`T1 > T2 > T3 > T4`** 取唯一实时顶型，并在任意新高出现时全部清除（`clear_reason = 'new_high'`）重新评估；`T3` 跌破 `0.90 × H` 时按 `'broke'` 清除；周期结束按 `'cycle_end'` 清除。
- **交易台单徽章原则**：同一币种在「选中」面板最多渲染一条状态横幅：**`别碰 (hint_avoid) > 见顶形态 (T1–T4) > 逼空拉升 (S1–S3/NULL) > 空头拥挤 (fall) > 加仓拉升 (S4 弱标签)`**；当 `T1`/`T3`/`T4` 在近高点与涨法并存时，仅显示见顶形态徽章，并将先期涨法与联合数值放入悬浮 `title`。
- **进场 vs 离场彻底分离**：任何活跃离场信号（`top_watch` ≤ 1h、`红灯`、`T1`/`T2`/`T4`、`T3 broke` ≤ 1h、`别碰`、`past_top`）都会立即禁止该币进入或留在做多槽位，彻底避免「上一分钟进场、下一分钟离场」的自相矛盾。
- **统一命名与特征库「规则」总览（`/library?tab=rules`，决策 32）**：后端规则注册表 `backend/library/rules_registry.py` 为全站唯一命名来源——涨法：`S1 慢逼空`、`S2 火箭拉升`、`S3 负费率·散户偏多`、`S4 加仓拉升`、`S5 普通上涨`；见顶：`T1 爆空尖顶`、`T2 顶后空头拥挤`、`T3 平台派发`（破位为 `T3 平台破位`）、`T4 多头拥挤回落`、`T5 其他/混合见顶`；下跌：`F1 一泻到底`、`F2 阶梯阴跌`、`F3 逼空反抽`、`F4 浅跌横盘`、`F5 快浅回调`。`library_cycles` 上的事后 `rise_type` / `top_type` / `st_type_basis` 仅用于特征库事后解剖与筛选，**严禁**任何实时任务（`cycle_watch`、`slots`、`exit_signals`、`chooser`、`picks`、`desk`）读取。
