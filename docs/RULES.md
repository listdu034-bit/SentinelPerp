# 线上规则总表（去重唯一基准）

本表是 SentinelPerp 全部线上标注、候选池进场、离场监控与纸面观察规则的**唯一权威清单**（每条规则仅占一行）。核心分工：**无上限多空候选池（`pick_slots`）**汇总做多涨法（Tier 1 `S1` / Tier 2 早段未拥挤 `S4`）与新鲜活跃 `T4` 做空（`<= 12h`），每条候选标注来源（`特征` / `案例` / `双确认`）；Jev v3 每次从排除已持仓实盘币种后的前 **12** 个可交易候选（`JEV_POOL_CAP = 12`）中至多选 **2** 笔（`JEV_MAX_PICKS = 2`），实盘自动交易仅支持 OKX 实盘（模拟盘已移除），最多持有 **5** 仓（`JEV_MAX_POSITIONS = 5`），每仓保证金按总权益均分 `total_eq / 5`（受可用余额 `97%` 上限约束，余额不足时以 `95%` 仓位重试一次），杠杆 `1–20x` 用户可调（安全参考多 ≤ 7x / 空 ≤ 4x）；**离场规则（全部见顶信号）**严格禁入做多候选，由执行器每分钟监控已持仓多单并在触发时市价平仓；**纸面做空观察**继续作为 `2027-01-25` 前向评估口径。

## 一、进场规则（Entry — 无上限候选池 · Jev 看前 12）

| 规则名 | 模块 | 因果定义（仅用 `<= now` 数据） | 状态 | 决策文档 |
| --- | --- | --- | --- | --- |
| S1 慢逼空 `s1_slow` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点（`<= 3h` 或 `>= 0.85 × high`），`hours_up > 6h` + `funding_sq`（加权 `< -5 bps` 或单小时 `<= -10 bps`）+ 期间 `ls_min < 1.0` + 币本位 `oi_chg >= +30%` + `short_liq > long_liq`；同步记入 `cycle_type_events` (`kind='rise'`)；候选 Tier 1（标签 `S1 慢逼空`） | live | decisions/21, 22, 24, 25, 28, 32 |
| S4 加仓拉升·未拥挤 `s4_build`（早段） | `backend/opportunities/cycle_watch.py`、`backend/opportunities/slots.py` | 活跃 `cycle_type_events` (`kind='rise'`, `type='s4_build'`)，且同时满足**早段未拥挤**：`rise_so_far = live_price / cycle.start_price - 1 < 50%`（缺 `start_price` 不可入池）+ 实时有效散户多空比 `account_ls < 1.2`；候选 Tier 2（标签 `S4 加仓拉升·未拥挤`） | live | decisions/21, 24, 28, 32 |
| 多空候选池 `pick_slots`（无上限 · Jev 看前 12） | `backend/opportunities/slots.py` | 每分钟 `cycle_watch` 后（第 54 秒，锁 `LOCK = 420227`）运行：**多空同池、无总槽位与空单数量硬上限**，全部合格候选按优先级排序并持续跟踪，不再因数量上限跨方向挤出；Jev 与交易台按排除已持仓实盘币种与不可交易合约后的前 **12** 名（`JEV_POOL_CAP = 12`）截断展示/送评。排序优先级：**`both` 双确认 T4（空） > Tier 1 = `s1_slow`（多）与未双确认 `t4_long_crowd`（空）**（同层按方向内排序确定性交替） > **Tier 2 = 早段未拥挤 `s4_build`（多）**；每条候选在 `snapshot.source` 标记来源（`'feature' | 'case' | 'both'` → UI `特征`/`案例`/`双确认`）。**案例相似联动（决策 38）**：新 `T4` 候选评一次写入 `case_signals`（带 savepoint + `3s` 超时隔离与小时级负缓存），触发 `fire=true` 升级 `source='both'`（`双确认`）并排在未触发 `T4` 之前；`fire=false` 保持 `source='feature'` 并附 `case_disagree=true`（徽章 `案例分歧`，**不拦截**）；多头候选评一次仅附提示 `case_hint='support'|'unsupport'`（`案例支持`/`案例不支持`），不改 `source` 与优先级；**纯案例无特征规则绝不入池**。**做多侧**：仅 `s1_slow` / 早段 `< +50%` 且 `LS < 1.2` 的 `s4_build`，绝不接 `s2_rocket`/`s3_retail_long`；硬禁（BTC/ETH、`< $1M`、`> 10m`、`别碰`、`红灯`、`已过顶`、活跃离场信号 `T1`/`T2`/`T3 broke`/`T4`/`top_watch ≤ 1h`）+ 2m 确认（`ENTER_CONSECUTIVE_MINUTES = 2`），失效记 `'ineligible'`、硬禁记 `'banned'`；49h15m 后按 **X2 实盘口径**（`−10% SL` / 见顶离场 / `48h` / 0.30% 费 / 多头资金费 / 全山寨基准）结算并保留 `24h`/`TP10·SL5`。**做空侧**：仅部署后活跃 `t4_long_crowd`（新鲜度 **`<= 12h`** `SHORT_T4_FRESHNESS`、单事件至多一次、`price < ref_high`、非 BTC/ETH、数据新鲜 `<= 10m`、量 `>= $1M`、无活跃 `squeeze pump`、资金费 `> -5 bps`、非 `hint_avoid`，不复检实时 LS）+ 2m 确认；冻结 `ref_high` 与 `stop = min(ref_high, entry × 1.20)`（即取前高与 `+20%` 中更紧者），触及 `squeeze_pump`（`'banned'`）、`price >= stop`（`'ineligible'` + `'new_high'`/`'stop_20pct'`）或 `48h`（`'time_48h'`）移出；49h15m 后按 **E1a**（0.30% 费、做空资金费、`+20% SL / 48h` 山寨做空基准）结算，日志按方向和来源（`by_source`）严格拆分绝不混算；两侧各自 `n < 30` 标 `观察中 · 样本不足`，复查 **2027-01-25** | live / paper | decisions/25, 28, 29, 37, 38, 45 |
| Jev v3 影子评估与实盘自动交易 `jev_chooser` | `backend/opportunities/chooser.py`、`backend/trading/executor.py` | Schema `jev-v3`（多空统一候选池，方向由候选固定绝不翻转，选择键 `symbol:direction`）：每轮在排除已持仓实盘币种与不可交易合约后取前 **12** 个候选（`JEV_POOL_CAP = 12`）发送给 Jev（超时 `10s`，含 `source`、多头 `rise_pct`、空头 `ref_high`/`stop`），逐项询问 `pnet_k`（48h 扣 0.30% 费后净正概率，按我方真实离场规则：多 = X2，空 = E1a）；门槛 `prob > none` 且 `prob >= 0.20` 且 `pnet >= 0.50`（**单次决策最多选 2 笔** `JEV_MAX_PICKS = 2`、单币不重）。每条决策均记录 `rule_top2_picks` 与 `random_picks`，即使 Jev `no_key`/`none`/`error`/`circuit_open` 仍完整记录。影子回放满 `floor_hour(entry_bar_time) + 49h15m`（`LIMIT 2`/tick）后复用 `simulate_long_x2`（多）与 `score_paper_short_e1a`（空）写入 `v3_outcomes`，计分板按方向与臂严格拆分。**OKX 实盘自动执行（`AutoTrader`，仅 `env='live'`，`LIVE_LOCK = 420229`，已彻底移除模拟盘代码与路由）**：支持 `order_source ∈ {'jev', 'rule_top2'}`（默认 `jev`）、多空分开关与独立多空 `1x–20x` 逐仓杠杆（`long_leverage`/`short_leverage`，`auto_leverage` 同步 `long_leverage`，按合约 `inst.lever` 自动截断；安全参考多 `≤ 7x` / 空 `≤ 4x`）；**可配置最多持仓** `jev_max_positions`（`1..5`，默认 `5`，单次 Jev 决策仍最多 2 笔）；每仓保证金按总权益均分 **`min(total_eq / jev_max_positions, avail_usdt × 0.97 / (1 + effective_lever × 0.002))`**（无固定 100U 上限）；若 OKX 返回余额不足错误码（`51008`/`51004`/`51131`），先查持仓幂等后再以 **`95%`** 张数（`LIVE_RETRY_SIZE_FACTOR = 0.95`）用新 `clOrdId` 重试一次；下单前执行**实时盘口深度闸门**（公开 `books?sz=50`，2s 超时；若 `spread_bps > 50` 或吃单 VWAP `impact_bps > 50` 或 50 档吃不满则 `skip_reason='thin_book'` 不下单、30 分钟内从 Jev 候选列表排除、不计冷却；拉取失败/空盘口 fail-open 记录 `book_unavailable`，所有入场记录 `entry_spread_bps`/`entry_impact_bps`）；交易所**仅挂止损、无止盈**：多 `SL = entry × 0.90`（`−10%`）+ 见顶信号离场 + `48h`；空下单前校验 `price < ref_high`、`SL = min(ref_high, price × 1.20)`（前高与 `+20%` 取更紧者）+ `48h`；可配置冷却 `cooldown_hours`（`1..168h`，默认 `24h`）与日停 `daily_loss_pct`（`1%..20%`，默认 `3%` 权益，含浮亏）跨自动来源合并计算；运行中提高任一风险参数需输入确认口令，降低无需口令 | live / shadow | decisions/25, 37, 38, 39, 40, 44, 45, 47 |

## 二、离场规则（Exit — 见顶信号，仅管理已持仓多单，禁入做多候选）

离场监控在 `backend/trading/executor.py` 每分钟运行（按 `backend/opportunities/exit_signals.py` 统一口径），在交易所止损（多 `−10%` SL）未触发且 `48h` 到期之前生效；严格要求信号时间 **`event_at > opened_at`**（防刚开仓即被旧信号误平），平仓前复用 `positions_history` 双平仓保护防反向开空。

**离场优先级**：`top_watch > 红灯 (lit) > T1 爆空尖顶 > T4 多头拥挤回落 > T3 平台破位 (broke) > T2 顶后空头拥挤 > 别碰 (hint_avoid) > 已过顶 (past_top)`。

| 规则名 | 模块 | 因果定义（仅用 `<= now` 数据） | 离场动作 | 决策文档 |
| --- | --- | --- | --- | --- |
| 见顶观察 `top_watch` | `backend/opportunities/top_watch.py` | 分钟级放量急涨与爆仓/盘口见顶信号（优先级 1）；同时作为 1h 入池禁令 | 触发市价离场 (`exit_reason='signal'`) | decisions/03, 25 |
| 红灯 `lit` | `backend/opportunities/top_warning_live.py` | 开放周期或 30 日低点翻倍拉升，现价 `>= 0.70 × high`，散户多空比从低点翻倍且 `>= 1.0`，大户持仓比回落至 `<= 0.70 × tp_max`（排除 BTC/ETH；优先级 2） | 触发市价离场 + 禁入做多候选 | decisions/11, 15, 25 |
| T1 爆空尖顶 `t1_blowoff` | `backend/opportunities/cycle_watch.py` | 开放上涨周期当前高点 `H` 成交额 `>= 3 × vol_P0` + `short_liq > long_liq`，且 `0 <= elapsed_h <= 6h` 内现价 `<= 0.90 × H`（优先级 3） | 触发市价离场 + 禁入做多候选 | decisions/23, 24, 25, 32 |
| T4 多头拥挤回落 `t4_long_crowd` | `backend/opportunities/cycle_watch.py` | `h_H` 散户多空比 `>= 1.2` 且资金费 `>= 0`，`now >= h_H + 1h`，严格自 `h_H` 之后 `long_liq > short_liq`，现价 `<= 0.95 × H`（优先级 4） | 触发市价离场 + 禁入做多候选 | decisions/23, 24, 25, 32 |
| T3 平台派发 / T3 平台破位 `t3_platform` / `t3_broke` | `backend/opportunities/cycle_watch.py` | `elapsed_h >= 12h` + `h_H` 非高潮 + 高点后维持 `>= 0.90 × H` + 币本位 `oi_chg <= +10%`；破 `0.90 × H` 时按 `clear_reason = 'broke'` 清除（优先级 5） | 平台期仅**警告徽章**；`broke` 触发市价离场 + 1h 禁入 | decisions/23, 24, 25, 32 |
| T2 顶后空头拥挤 `t2_post_short` | `backend/opportunities/cycle_watch.py` | `elapsed_h >= 3h` + 现价 `< 0.85 × H` + 高点后有效资金费分钟 `>= 30` 且加权 `< -5 bps` + 币本位 `oi_chg(H→now) >= -10%`（优先级 6） | 触发市价离场 + 禁入做多候选 | decisions/23, 24, 25, 32 |
| 别碰 `hint_avoid` | `backend/api/routes/desk.py`、`backend/opportunities/common.py` | `past_top` + 最新资金费率 `<= -0.0010` + 有效散户多空比 `>= 1.2`（排除 BTC/ETH；优先级 7） | 触发市价离场 + 双向禁选 | decisions/12, 13, 25 |
| 已过顶 `past_top` | `backend/opportunities/top_warning_live.py` | 曾触发翻倍拉升但现价 `< 0.70 × ref_high`（与红灯互斥；优先级 8） | 触发市价离场 + 禁入做多候选 | decisions/11, 15, 25 |

## 三、纸面做空观察、涨法标注与对照组

| 规则名 | 模块 | 因果定义（仅用 `<= now` 数据） | 状态 | 决策文档 |
| --- | --- | --- | --- | --- |
| 前瞻纸面做空 `T4+E1a` (主) / `T2+E1a,E1b` (对照) | `backend/opportunities/cycle_watch.py` | 基于部署后新增 `cycle_type_events`（历史行标 `pre_deploy` 排除）：复用 `entry_bar_time = floor_minute(first_at) + 1m` 最终收盘价（若 `entry >= ref_high` 跳过记 `skipped_entry_ge_high`）；**E1a** 在 1m 最终行上按 `stop = min(ref_high, entry × 1.20)`（触及分钟高点按止损价成交）或 `48h` 最终收盘平仓，无 TP，扣 `0.30%` 费用并按 `00/08/16 UTC` 计 `sum_short_funding` 资金费（做空收正费率），覆盖率 `< 95%` 删失；同期山寨对照取 `feature_hourly` `+20% SL / 48h`；`T2` 另在小时栏位记录 **E1b** 逼空反抽离场对照列；满 `floor_hour(entry_bar_time) + 49h 15m` 结算（`LIMIT 2`/tick），复查 **2027-01-25**（`n < 30` 标 `样本不足`），继续在 `/picks`「纸面做空观察」卡片作为前向权威评估口径展示；同时活跃 `T4`（`<= 12h`）作为做空候选进入多空候选池与 Jev v3 | forward paper / live short candidate | decisions/27, 37, 45 |
| 因果案例锚点与相似打分 `case_anchors` / `case_signals` | `backend/library/case_anchors.py` | 每小时第 18 分钟（咨询锁 `LOCK = 420228`，`8s` 超时）基于已发布小时（`<= h`）在非 BTC/ETH 上涨周期上生成做多锚点（`trigger_at + {0,6,12,24,36,48}h`、近高点 `>= 0.85 × H` 且 `evaluate_squeeze_phase` 无顶型）与做空锚点（收盘首次从 `> 0.95 × H` 跌至 `<= 0.95 × H`，每 `(cycle_id, ref_high_at)` 一次，保留假顶）；满 `anchor_hour + 49h 15m <= now` 按实盘 `1m_live` X2/E1a 标注成熟入池（历史回填标 `hourly_backfill`，报告与 UI 严格拆分）。锁定打分规则（严禁自动调参）：`k = 15`、成熟池 `>= 30` 周期、至少 4 项共有特征、百分位仅由成熟池计算、排除同周期与 72h 同币、每周期仅取最近 1 个邻居；触发条件 `win_share >= 0.60` 且 `mean_net > +1.0%` 且 `mean_excess > 0`。纯案例仅写影子日志，绝不单独入池；复查 **2027-01-25** | shadow / T4 confirm | decisions/38 |
| 火箭回落 `rocket_fade` | `backend/opportunities/cycle_watch.py` | 仅基于已发布小时（`hour <= latest_pub`）：主锚点停顿 3h、`running_high >= 1.3 × base30`、`hours_up <= 3h` 或 `rise >= 50%`；资金费 `< -5 bps` 记 `blocked = true`；跟踪 72h/20%SL 与 48h 做空收益及随机对照 | paper short | decisions/06, 07, 25 |
| S2 火箭拉升 `s2_rocket` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点，`hours_up <= 6h` + `rise >= +30%` + `short_liq > long_liq` + 币本位 `oi_chg < +15%` + 挤压确认 + 有限资金费；仅标注分型（空头侧由 `rocket_fade` 纸面跟踪），绝不入候选池 | live label | decisions/21, 22, 24, 28, 32 |
| S3 负费率·散户偏多 `s3_retail_long` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点，`funding_sq` + `ls_min >= 1.0` 且非 `s2_rocket`；仅作对照组标注，绝不入候选池 | control / label | decisions/21, 22, 25, 28, 32 |
| S4 加仓拉升 `s4_build`（全量事件） | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点，`not funding_sq` + 币本位 `oi_chg(start→now) >= +15%` + `hours_up > 6h`；仅在满足早段（`< +50%`）且未拥挤（`LS < 1.2`）时进入候选池 Tier 2（见第一表） | live / paper | decisions/21, 24, 28, 32 |
| 逼空中·禁空 `pump (NULL)` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点且 `funding_sq` 成立、但不满足 S1/S2/S3 的保守禁空行（`squeeze_type IS NULL`） | live guard | decisions/07, 11, 22 |
| 空头拥挤 `fall` | `backend/opportunities/cycle_watch.py` | 开放上涨周期过顶后（`> 3h` 且 `< 0.85 × high`），高点后累计 `>= 30` 有效分钟资金费均值 `< -5 bps`（满足 T2 时标子类型 `t2_post_short`） | live guard | decisions/11, 15, 24 |

## 四、已退役历史轨道与任务（数据库表与历史行只读保留）

| 规则名 | 说明 | 状态 | 决策文档 |
| --- | --- | --- | --- |
| 选币定时任务 `coin_picks`（`r1` / `s1-slow` / `s3-retail-long` / `h1–h3`） | 2026-12-18 停用并移除调度代码（由多空候选池 / 纸面做空 / 案例相似替代），`coin_picks` 历史表保留供 `/picks` 只读归档 | retired | decisions/16, 28, 36, 41, 47 |
| 异动检测与旧手动案例/共识任务（`movers` / `mover_cases` / `consensus`） | 原 `/movers`、`/library/cases` 与案例共识调度代码已移除（路由重定向至 `/library`），历史表只读保留 | retired | decisions/31, 41, 47 |
| 小时机会模型打分 `opportunity_score`（`up-v1` / `move-v1`） | 2026-12-17 停用并移除打分与回测代码，仅保留 `GET /api/opportunity-model/phases/{symbol}` 与历史表 | retired | decisions/16, 28, 36, 47 |

## 五、日志降噪策略（决策 41）

- **APScheduler**：`apscheduler`、`apscheduler.scheduler`、`apscheduler.executors.default` 设为 `WARNING`（仅保留异常与漏跑告警）。
- **Uvicorn 访问日志**：`uvicorn.access` 挂载 `PollingAccessLogFilter`，丢弃 2xx/304 的轮询 `GET`（`/api/desk`、`/api/desk/live/*`、`/api/desk/chart/*`、`/api/picks/*`、`/api/exchanges/*/bot/live-auto`、`/api/v1/market`、`/api/status*`、`/api/v1/status*`、`/health`），保留所有 `>= 400`、非 `GET` 写操作、其它路径及 `SlowRequestMiddleware` 慢请求告警。
- **后台周期任务**：`pipeline_hours_warm` 仅在 `refreshed > 0` 或 `failed > 0` 时写 INFO；`feature_tick_summary` 正常情况下每 15 分钟写一次 INFO，出现任意异常（超时、未完成、脏队列或积压非零、`oldest_pending` 非空）立即输出。
- **采集进程状态日志**：`collector` / `books` / `trades` 保持每 5 秒写入 Redis 心跳不变，状态字典 INFO 日志经 `StatusLogThrottle` 限频为每 60 秒一次或关键状态/错误/重连字段变化时立即输出（随下次采集进程重启生效）。

## 规则交叠与优先级说明（S1–S4 × T1–T4）

- **顶型互斥优先级**：同一开放周期的当前最高点 `H` 按 **`T1 > T2 > T3 > T4`** 取唯一实时顶型，并在任意新高出现时全部清除（`clear_reason = 'new_high'`）重新评估；`T3` 跌破 `0.90 × H` 时按 `'broke'` 清除；周期结束按 `'cycle_end'` 清除。
- **交易台单徽章原则**：同一币种在「选中」面板最多渲染一条状态横幅：**`别碰 (hint_avoid) > 见顶形态 (T1–T4) > 逼空拉升 (S1–S3/NULL) > 空头拥挤 (fall) > 加仓拉升 (S4 弱标签)`**；当 `T1`/`T3`/`T4` 在近高点与涨法并存时，仅显示见顶形态徽章，并将先期涨法与联合数值放入悬浮 `title`。
- **进场 vs 离场彻底分离**：任何活跃离场信号（`top_watch` ≤ 1h、`红灯`、`T1`/`T2`/`T4`、`T3 broke` ≤ 1h、`别碰`、`past_top`）都会立即禁止该币进入或留在做多槽位，彻底避免「上一分钟进场、下一分钟离场」的自相矛盾。
- **统一命名与特征库「规则」总览（`/library?tab=rules`，决策 32）**：后端规则注册表 `backend/library/rules_registry.py` 为全站唯一命名来源——涨法：`S1 慢逼空`、`S2 火箭拉升`、`S3 负费率·散户偏多`、`S4 加仓拉升`、`S5 普通上涨`；见顶：`T1 爆空尖顶`、`T2 顶后空头拥挤`、`T3 平台派发`（破位为 `T3 平台破位`）、`T4 多头拥挤回落`、`T5 其他/混合见顶`；下跌：`F1 一泻到底`、`F2 阶梯阴跌`、`F3 逼空反抽`、`F4 浅跌横盘`、`F5 快浅回调`。`library_cycles` 上的事后 `rise_type` / `top_type` / `st_type_basis` 仅用于特征库事后解剖与筛选，**严禁**任何实时任务（`cycle_watch`、`slots`、`exit_signals`、`chooser`、`desk`）读取。

## Source of truth（代码常量索引）

- 候选池与入池门槛：`backend/opportunities/slots.py:JEV_POOL_CAP` (`12`)、`ENTER_CONSECUTIVE_MINUTES` (`2`)、`MIN_VOL_24H_USD` (`1_000_000.0`)、`S4_MAX_RISE` (`0.50`)、`S4_MAX_RETAIL_LS` (`1.2`)、`SHORT_T4_FRESHNESS` (`12h`)、`SHORT_MAX_STOP_PCT` (`0.20`)、`X2_SL_PCT` (`0.10`)、`X2_HOLD` (`48h`)、`X2_ROUND_TRIP_FEE` (`0.003`)
- Jev 决策与影子回放：`backend/opportunities/chooser.py:SCHEMA_VERSION` (`"jev-v3"`)、`JEV_TIMEOUT_SECONDS` (`10.0`)、`JEV_MIN_PROB_GATE` (`0.20`)、`JEV_PNET_GATE` (`0.50`)、`JEV_MAX_PICKS` (`2`)、`DEFAULT_MAX_POSITIONS` (`5`)、`V3_DEDUP_COOLDOWN` (`24h`)、`CIRCUIT_FAILURE_THRESHOLD` (`3`)、`CIRCUIT_COOLDOWN_SECONDS` (`300.0`)
- 实盘自动交易与风控：`backend/trading/executor.py:LIVE_LOCK` (`420229`)、`JEV_MAX_POSITIONS` (`5`)、`JEV_COOLDOWN_HOURS` (`24`)、`LIVE_MIN_LEVERAGE` (`1`)、`LIVE_MAX_LEVERAGE` (`20`)、`LIVE_SAFE_LEVERAGE` (`{"long": 7, "short": 4}`)、`LIVE_AVAILABLE_HEADROOM` (`0.97`)、`LIVE_MARGIN_FEE_BUFFER_RATE` (`0.002`)、`LIVE_RETRY_SIZE_FACTOR` (`0.95`)、`INSUFFICIENT_BALANCE_CODES` (`{"51008", "51004", "51131"}`)
- 止损与持仓上限：`backend/trading/sizing.py:X2_LONG_SL_MULT` (`0.90`)、`E1A_SHORT_SL_MULT` (`1.20`)；`backend/library/bracket.py:HOLD` (`48h`)
- 离场信号与新鲜度：`backend/opportunities/exit_signals.py:EXIT_PRECEDENCE`、`ENTRY_BAN_WINDOW` (`1h`)、`SLOT_MINUTE_FRESHNESS` (`10m`)；`backend/opportunities/common.py:AVOID_MAX_FUNDING_RATE` (`-0.0010`)、`AVOID_MIN_RETAIL_LS` (`1.2`)、`SHORT_MIN_FUNDING_RATE` (`-0.0005`)
