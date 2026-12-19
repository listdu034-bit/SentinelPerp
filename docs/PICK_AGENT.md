# 选币 Agent（Step 1：仅记录，不下单；2026-12-18 起默认停用）

选币 Agent（`backend/opportunities/picks.py`）原每 15 分钟运行一次（API 调度器任务 `coin_picks`，在每小时第 `5, 20, 35, 50` 分钟第 `20` 秒执行，独立事务咨询锁 `LOCK = 420226`，`max_instances = 1`，`coalesce = True`）。自 **2026-12-18（决策 41）** 起，因 `r1`、`s1-slow`、`s3-retail-long` 已由统一 8 槽位、纸面做空与因果案例相似替代，`COIN_PICKS_ENABLED` 默认设为 `false`（不再调度 `coin_picks`，可通过环境变量设为 `true` 恢复）；`/picks` 历史轨道全部标为 `已停用 · 2026-12-18` 只读保留。

部署前应用 `scripts/migrate_coin_picks.sql` 与 `scripts/migrate_pick_hypotheses.sql`（对应回滚 `scripts/rollback_pick_hypotheses.sql`、`scripts/rollback_coin_picks.sql`），维护 `coin_pick_runs` 与 `coin_picks` 两张表。

## 规则集 `r1`（2026-12-16 起）

全部候选均**排除主流币 `BTC-USDT-SWAP` 与 `ETH-USDT-SWAP`**，并使用轻量直接 SQL 查询（不调用 `read_desk()`，`SET LOCAL statement_timeout = '4s'`）：

### 硬性禁用（绝不违背）
- **别碰**（与交易台 `is_hint_avoid` 同规则：新鲜 `past_top` + 最新资金费率 `<= -0.0010` + 有效散户多空比 `>= 1.2`）：双向禁选。
- **逼空中 / 空头拥挤**（`cycle_watch_squeeze` 存在 `off_at IS NULL` 的 `pump` 或 `fall`）：禁做空。
- **见顶红灯亮或已过顶**（`top_warning_live` 新鲜状态为 `lit` 或 `past_top`）：禁做多。
- **数据新鲜度**：最新分钟特征超过 5 分钟未更新则跳过该合约。

### 候选与排序
- **做多（`long`）**：已于 **2026-12-17** 随上涨模型停用（`OPPORTUNITY_SCORE_ENABLED=false` 默认不调度 `opportunity_score`，`r1` 不再读取 `opportunity_predictions` 或生成新做多记录，也不再发布 `opportunities:r1_long_eligible:v1`；`/picks` 继续展示历史记录并标注「上涨模型已停用 · 2026-12-17」，存量记录继续由 `_fill_outcomes` 回填至 48h）。
- **做空（`short`）**：取 `top_warning_live` 新鲜 `past_top`（`<= 5m`）且通过硬性禁用的合约，额外要求：
  1. 活跃回落：`reference_high` 来源为 `'cycle'`（进行中上涨周期）或 `high_at >= now - 7d`（排除长期僵尸过顶币）；
  2. 最新分钟资金费率 `funding_rate > -0.0005`（非拥挤）。
  按相对参照高点的回撤幅度 `1 - price / ref_high` 降序排序。
- **去重与上限**：同一 `(symbol, direction)` 在 24 小时内最多入选一次；每轮每个方向最多新增 5 个。

## 防前视与收益计量规则

所有收益均为**毛收益**（不含手续费与资金费率），统一由同一调度任务在锁定事务内渐进回填（`SET LOCAL statement_timeout = '8s'`，每轮最多 20 条，批量 `symbol = ANY($1)`）：

- **入场价**：选出快照的 provisional 价格仅存入 `price_at_pick` 用于展示；计分入场时间严格设为 `entry_bar_time = floor_minute(picked_at) + 1m`，入场价 `entry_price` 仅取 `entry_bar_time` 的 **final** `market_features_1m.price_close`。若超过 15 分钟仍无 final 行则记为 `censored = true` 并完结。
- **阶段收益（`ret_1h`、`ret_4h`、`ret_24h`）**：在各窗口到期并留出 10 分钟 final 缓冲后，取 `[target - 5m, target]` 内最新有效 final 收盘价按方向带符号计算（做空下跌为正）。
- **24 小时最大顺/逆行（`mfe_24h` / `mae_24h`）**：严格在 `time > entry_bar_time` 至 `+24h` 的 final 分钟上计算，`mfe_24h >= 0`、`mae_24h <= 0`。
- **48 小时首触（`first_touch`）**：严格在 `time > entry_bar_time` 至 `+48h` 内检查 `+10%`（`tp10`）与 `-5%`（`sl5`）；同一分钟同时触及记为 `both`（保守按未胜出计）；48 小时内均未触及记为 `none`。到达 48 小时窗口后写入 `filled_at`。
- **覆盖率门槛**：每个计分窗口要求 final 分钟覆盖率 `>= 95%`，不足则该项保持 `null` 并置 `censored = true`（绝不静默标为 `none`）。
- **山寨基准（`alt_ret_24h` 与 `excess_24h`）**：在每个不同的 `entry_bar_time` 仅计算一次（只扫描 `entry_bar_time` 与 `[+23h55m, +24h]` 两个端点窗口，排除 BTC/ETH，缺失终点时回退至断流前最后有效 final 收盘价并记录 `alt_n` / `alt_missing`），再按 pick 方向赋予符号（做空取负），从而保证 `excess_24h = ret_24h - alt_ret_24h` 在多空两侧口径一致。

## AI 理由生成

新入选记录提交事务并**释放数据库锁与连接之后**，再异步调用 DeepSeek（复用现有配置，并发 `Semaphore(2)`，单次超时 15 秒，`max_retries = 0`，总预算 45 秒，每轮最多 10 次）。输入仅包含快照与规则标签，输出 1–2 句不超过 120 字的简体中文说明，**无法修改选币结果、方向或排名**。未配置 DeepSeek Key 时记为 `ai_status = 'skipped'`，调用失败记为 `'failed'` 且不影响选币记录。

## 假设记录

基于研究 17 与研究 21/22 的联合形态解剖（详见规则总表 [RULES.md](RULES.md)），为消除 `h2-squeeze`/`h3-bico` 与 `cycle_watch` 之间的重复定义，同一调度任务每 15 分钟直接消费 `cycle_watch_squeeze` 的因果分型，在 `coin_picks` 中并行记录两条活跃**影子假设轨道**（均仅做多、`direction = 'long'`，绝不参与 `r1` 选币、不计入 `r1` 汇总、不触发下单）：

- **`s1-slow`（假设 · 慢逼空(BICO型)）**：直接读取 `cycle_watch_squeeze` 中活跃 `kind = 'pump'` 且 `squeeze_type = 's1_slow'`（`hours_up > 6h` + `funding_sq` + `ls_min < 1.0` + 币本位 `oi_chg >= +30%` + `short_liq > long_liq`）的合约，按 `funding_bps_last` 越负越靠前排序（`score = -funding_bps_last`）。
- **`s3-retail-long`（假设 · 负费率对照（非散户逼空））**：直接读取 `cycle_watch_squeeze` 中活跃 `kind = 'pump'` 且 `squeeze_type = 's3_retail_long'`（`funding_sq` + `ls_min >= 1.0` 且非 S2）的合约，作为与 `s1-slow` 对比的实盘对照组（检验联合慢逼空 vs 单看负费率）。
- **`s2_rocket`（逼空·火箭）不建选币轨道**：其做空侧已由预登记的 `rocket_fade` 跟踪，仅在交易台标注分型。
- **已停用历史轨道（只读保留、存量继续回填至 48h，不计入交易台 `hypothesis_count`）**：
  - `h2-squeeze`（已停用，并入 S1/S3）：原直接复制 `cycle_watch` pump 逼空且混杂 S1/S3，2026-12-16 去重停用；
  - `h3-bico`（已停用，并入 S1/S3）：原 BICO 子态缺少 OI 与爆仓维度，2026-12-16 去重停用并入 `s1-slow`；
  - `h1-funding`（已停用）：原单指标负资金费规则，2026-12-16 停用。

### 与正式规则 `r1` 的隔离
- **独立去重与唯一键**：`coin_picks` 唯一键为 `(symbol, direction, rules_version, picked_at)`，24 小时去重按 `(symbol, direction, rules_version)` 各自独立，每条活跃轨道每轮最多新增 5 个；同一合约可同时出现在 `r1` 与活跃假设轨道。`coin_pick_runs` 每轮仍只写一条（统计 `r1` 数量）。
- **`r1` 做空禁用覆盖全部活跃逼空行**：任意活跃 `cycle_watch_squeeze` 记录（`kind = 'pump'` 任意分型 `s1_slow`/`s2_rocket`/`s3_retail_long`/`NULL`，或 `kind = 'fall'`）均禁止 `r1` 做空。
- **不施加 `r1` 禁用，仅落盘观察字段**：假设轨道只做基本技术过滤（排除 BTC/ETH、分钟数据 `<= 5m`、价格 `> 0`、开放周期），不因红灯/别碰拦截；在 `snapshot` 中写入 `cycle_id`、`squeeze_type`、`metrics`、`is_lit`、`is_past_top`、`hint_avoid`，便于事后分层复盘并按每个 `cycle_id` 首次入选去重评估。
- **不调用 AI**：假设记录写入时直接设 `ai_status = 'skipped'`，不调用 DeepSeek，不额外消耗 API 预算。
- **共用防前视计分**：与 `r1` 共用 `_fill_outcomes`，统一回填最终入场价、`ret_1h/4h/24h`、`alt_ret_24h`、`excess_24h`、`mfe_24h/mae_24h` 与 48 小时 `first_touch`（含已停用轨道存量记录）。
- **API 严格按轨道隔离**：`/api/picks/current` 与 `/api/picks/history` 仅接受单个合法 `track`（`r1`、`s1-slow`、`s3-retail-long`、`h2-squeeze`、`h3-bico`、`h1-funding`，不支持 `all`），`tracks` 带 `active` 标记，不同轨道的统计绝不混算。

## 统一 8 进场槽位（多空同池 · 空最多 4）与 Jev v3 / 规则前 2 模拟盘联调（2026-12 起）

在保留原有 `coin_picks` 15 分钟日志与 `/picks` 历史归档页的基础上，分钟级 **统一 8 进场槽位池**（`backend/opportunities/slots.py`，任务 `pick_slots`，每分钟第 54 秒在 `cycle_watch` 之后执行，咨询锁 `LOCK = 420227`，决策 38）与 **Jev v3 多空影子评估器**（`backend/opportunities/chooser.py`，schema `jev-v3`，决策 39/40）协同运行：

- **统一 8 槽池（`slot_index 1..8`, `MAX_SHORT_IN_POOL = 4`）**：
  - **多空共享 8 个固定槽位**：做多（`direction='long'`）可使用全部 8 槽，做空（`direction='short'`）池内上限 4 槽；不足 8 个留空。已持仓槽位绝不因另一方向新候选而被驱逐。
  - **空槽优先级**：`both`（`双确认`）T4（空）优先于未双确认 T4 与常规 Tier 1；Tier 1 = `s1_slow`（多）与未双确认 `t4_long_crowd`（空），同层内保持各方向原有排序并确定性交替；Tier 2 = 早段未拥挤 `s4_build`（多）。
  - **来源与案例相似联动（决策 38）**：每槽标记 `snapshot.source`（`'feature' | 'case' | 'both'` → UI `特征`/`案例`/`双确认`）。新 `T4` 候选由 `backend/library/case_anchors.py:score_slot_candidates` 评一次并落盘 `case_signals`（`query_kind='t4_candidate'`）：触发 `fire=true` 升级为 `source='both'`（`双确认`）并排在未触发 `T4` 之前；`fire=false` 保持 `source='feature'` 并展示 `案例分歧` 徽章（不拦截入槽）；未达池门槛（`< 30` 周期）保持 `特征`。多头候选按 `(cycle_id, rule)` 评一次（`query_kind='long_candidate'`），仅附小提示 `案例支持` / `案例不支持`（`snapshot.case_hint`），不改 `source` 与优先级。**纯案例信号（无特征规则）绝不进槽**，仅记录在影子表 `case_signals` 中，通过 `/picks`「案例相似（影子）」卡片（`GET /api/picks/case-signals`）按 `1m_live` 与 `hourly_backfill` 严格拆分展示，复查日期 `2027-01-25`。
  - **平滑部署切换**：合并旧分池的首个 tick 若出现冲突 `slot_index`，原地 `UPDATE pick_slot_events SET slot_index = $2` 重排至空闲位而不写假进出事件；若防御性超出 8 条则保留最早 8 条，溢出按 `exit_reason='rank_drop'`（`pool_merge_overflow`）关闭。
  - **进离场分离与计分隔离**：做多与做空各自保留原有入/出槽门槛与前瞻计分（做多 X2 / 做空 E1a），按方向和来源（`by_source`）严格拆分绝不混算；Jev v3 同时评估统一池内多空候选（方向固定由规则决定），每轮均记录 `rule_top2_picks` 与 `random_picks`，OKX 实盘自动执行器（`AutoTrader`，仅 `env='live'`）默认 `order_source='jev'`（可选 `'rule_top2'`），多空仅挂止损（无止盈）。
- **数据库迁移**：部署前应用 `scripts/migrate_pick_slots.sql`、`scripts/migrate_slot_x2.sql`、`scripts/migrate_jev_v3.sql` 与 `scripts/migrate_case_anchors.sql`（对应回滚 `scripts/rollback_case_anchors.sql`、`scripts/rollback_jev_v3.sql` 等），因果案例锚点一次性历史回填使用 `scripts/backfill_case_anchors.py`（默认 dry-run，加 `--apply` 写入）。
- **交易台、账户页与 `/picks` 面板**：交易台「选币」面板与 `/picks`「实时进场槽位」卡片均展示统一的 8 格看板 **「◆ 进场槽位 · 多空共 8 个 · 空最多 4」**（计数器 `多 n · 空 m / 8`，做多绿格、做空红格、带来源徽章 `特征`/`案例`/`双确认` 及案例提示 `案例分歧`/`案例支持`/`案例不支持`）；`/picks` 展示「Jev v3 影子计分板」（按方向与臂分列，空侧含 `T4 双确认`）、「案例相似（影子）」卡片（按 `1m_live` 与 `hourly_backfill` 拆分）并保留「纸面做空观察」作为 `2027-01-25` 前向权威评估口径；账户页（模拟盘）展示「模拟盘自动下单」卡片（下单来源 `规则前 2（默认）` / `Jev`、`模拟盘联调（策略未验证）` 与 X2/E1a 离场说明）。
- **历史归档入口**：`/picks` 从顶部主导航移出，保留为路由并在交易台「选币」面板底部提供静默链接 `历史归档 →`，原有数据库历史与轨道回填完全不受影响。
- **Jev v3 协议、X2/E1a 离场、影子计分板与实盘护栏**：详见 [JEV.md](JEV.md) 与 [RULES.md](RULES.md)。

## 复核节点

- **正式规则 `r1`**：约 **2 周后（2026-12-30 前后）** 根据 24 小时胜率、相对山寨超额收益 `excess_24h` 与 48 小时 `tp10/sl5/both/none` 分布评估表现，再决定是否迭代规则或进入模拟盘验证。
- **假设轨道 `s1-slow` / `s3-retail-long`（含停用轨道历史对照）**：约 **~2027-01-15** 复查样本量、按 `cycle_id` 首次入选去重后的 24 小时超额收益与 48 小时首触分布，决定晋升正式规则、调整门槛或下线。
