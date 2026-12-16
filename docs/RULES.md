# 线上规则总表（去重唯一基准）

本表是 SentinelPerp 全部线上标注、纸面信号、实时槽位与选币日志规则的**唯一权威清单**（每条规则仅占一行）。新增或迭代规则前须先核对本表，避免多模块重复实现或把单指标包装为多条规则。除明确标注的 Jev 模拟盘自动下单（默认关闭、`未验证`，仅限 OKX 模拟盘）外，其余规则均为**只记录/展示，绝不自动下单**。

| 规则名 | 模块 | 因果定义（仅用 `<= now` 数据） | 状态 | 决策文档 |
| --- | --- | --- | --- | --- |
| 红灯 `lit` | `backend/opportunities/top_warning_live.py` | 开放周期或 30 日低点翻倍拉升，价格距参照高点 `>= 0.70 × high`，散户多空比从低点翻倍且 `>= 1.0`，大户持仓比从高点回落至 `<= 0.70 × tp_max`（排除 BTC/ETH） | live | decisions/11, 15 |
| 已过顶 `past_top` | `backend/opportunities/top_warning_live.py` | 曾触发翻倍拉升但现价 `< 0.70 × ref_high`（与红灯互斥） | live | decisions/11, 15 |
| 别碰 `hint_avoid` | `backend/api/routes/desk.py`、`backend/opportunities/picks.py` | `past_top` + 最新资金费率 `<= -0.0010` + 有效散户多空比 `>= 1.2`（排除 BTC/ETH）；交易台紫色提示，`r1` 双向禁用 | live | decisions/12, 13 |
| 逼空·慢(BICO型) `s1_slow` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点（`<= 3h` 或 `>= 0.85 × high`），`hours_up > 6h` + `funding_sq`（加权 `< -5 bps` 或单小时 `<= -10 bps`）+ 期间 `ls_min < 1.0` + 币本位 `oi_chg >= +30%` + `short_liq > long_liq`；同步记入 `cycle_type_events` (`kind='rise'`) | live | decisions/21, 22, 24 |
| 逼空·火箭 `s2_rocket` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点，`hours_up <= 6h` + `rise >= +30%` + `short_liq > long_liq` + 币本位 `oi_chg < +15%` + 挤压确认（`funding_sq` 或 `ls_min < 1.0` 或 `ls_now < ls_start`）+ 有限资金费；同步记入 `cycle_type_events` (`kind='rise'`)（空头侧由 `rocket_fade` 跟踪，不另建选币轨道） | live | decisions/21, 22, 24 |
| 负费率·散户偏多 `s3_retail_long` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点，`funding_sq` + `ls_min >= 1.0` 且非 `s2_rocket`（非散户逼空对照组）；同步记入 `cycle_type_events` (`kind='rise'`) | live | decisions/21, 22, 24 |
| 加仓拉升 `s4_build` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点，`not funding_sq` + 币本位 `oi_chg(start→now) >= +15%` + `hours_up > 6h`；仅记入 `cycle_type_events` (`kind='rise'`)，**不建逼空行、不影响 `r1` 禁空、不占星图颜色**，仅在交易台「选中」面板弱展示；其余涨法（S5）记为 `NULL` | live / paper | decisions/21, 24 |
| 逼空中·禁空 `pump (NULL)` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点且 `funding_sq` 成立、但不满足 S1/S2/S3 的保守禁空行（`squeeze_type IS NULL`） | live | decisions/07, 11, 22 |
| 空头拥挤 `fall` | `backend/opportunities/cycle_watch.py` | 开放上涨周期过顶后（`> 3h` 且 `< 0.85 × high`），高点后累计 `>= 30` 有效分钟资金费均值 `< -5 bps`（`squeeze_type IS NULL`；若同时满足 T2 则于 `metrics.top_type = 't2_post_short'` 标注子类型） | live | decisions/11, 15, 24 |
| 爆空尖顶 `t1_blowoff` | `backend/opportunities/cycle_watch.py` | 开放上涨周期以当前最高点 `H`（小时 `h_H`）为基准，任一新高即重置；`h_H` 成交额 `>= 3 × vol_P0`（启动前 7d 小时均量，按 `(cycle_id, start_at)` 缓存）+ `h_H` `short_liq > long_liq`，且 `0 <= elapsed_h <= 6h` 内现价 `<= 0.90 × H`；记入 `cycle_type_events` (`kind='top'`)，优先级最高 | live / paper | decisions/23, 24 |
| 空头拥挤·加仓 `t2_post_short` | `backend/opportunities/cycle_watch.py` | `elapsed_h >= 3h` + 现价 `< 0.85 × H` + 高点后有效资金费分钟 `>= 30` 且加权 `< -5 bps` + 币本位 `oi_chg(H→now) >= -10%`；作为 `fall` 子类型不另建逼空行，并记入 `cycle_type_events` (`kind='top'`) | live / paper | decisions/23, 24 |
| 高位平台(派发中) `t3_platform` | `backend/opportunities/cycle_watch.py` | `elapsed_h >= 12h` + `h_H` 非高潮（`not climax`）+ `h_H` 之后所有低点与现价 `>= 0.90 × H` + 币本位 `oi_chg(H→now) <= +10%`；破 `0.90 × H` 时按 `clear_reason = 'broke'` 清除，创新高按 `'new_high'` 清除 | live / paper | decisions/23, 24 |
| 多头拥挤见顶 `t4_long_crowd` | `backend/opportunities/cycle_watch.py` | `h_H` 散户多空比 `>= 1.2` 且资金费 `>= 0`，`now >= h_H + 1h`，严格自 `h_H` 之后 `long_liq > short_liq`（双边为 0 不触发），现价 `<= 0.95 × H`；记入 `cycle_type_events` (`kind='top'`) | live / paper | decisions/23, 24 |
| 见顶观察 `top_watch` | `backend/opportunities/top_watch.py` | 分钟级放量急涨与爆仓/盘口见顶纸面信号，跟踪 24h 做空收益 | paper | decisions/03 |
| 火箭回落 `rocket_fade` | `backend/opportunities/cycle_watch.py` | 仅基于已发布小时（`hour <= latest_pub`）：主锚点停顿 3h、`running_high >= 1.3 × base30`、`hours_up <= 3h` 或 `rise >= 50%`；若锚点资金费 `< -5 bps` 记 `blocked = true`；跟踪 72h/20%SL 与 48h 做空收益及随机对照 | paper | decisions/06, 07 |
| 选币正式规则 `r1` | `backend/opportunities/picks.py` | 多：活跃 `up` 模型前 10 且无红灯/`past_top`/别碰；空：`past_top` + 周期或 7d 内高点 + 资金费 `> -5 bps` + 无任何活跃 `cycle_watch_squeeze`（`pump`/`fall` 任意类型）+ 非别碰；每方向 24h 去重上限 5 | journal | decisions/16, 22 |
| 假设轨道 `s1-slow` | `backend/opportunities/picks.py` | 做多；直接消费 `cycle_watch_squeeze` 中活跃 `kind = 'pump'` 且 `squeeze_type = 's1_slow'`；不调 AI，记 `cycle_id` / `metrics` / `is_lit`；复查 ~2027-01-15 | journal | decisions/21, 22 |
| 假设轨道 `s3-retail-long` | `backend/opportunities/picks.py` | 做多对照组；直接消费 `cycle_watch_squeeze` 中活跃 `kind = 'pump'` 且 `squeeze_type = 's3_retail_long'`，与 `s1-slow` 正面对比联合形态 vs 单看负费率；不调 AI；复查 ~2027-01-15 | journal | decisions/21, 22 |
| 假设轨道 `h1-funding` | `backend/opportunities/picks.py` | 原单指标规则（开放周期未过顶 + 60m 资金费 `< -5 bps`），因违背联合形态原则于 2026-12-16 停用；存量继续回填并只读保留 | stopped | decisions/18, 20 |
| 假设轨道 `h2-squeeze` | `backend/opportunities/picks.py` | 原复制 `cycle_watch` pump 逼空做多（混杂 S1 与 S3），2026-12-16 停用并入 `s1-slow` / `s3-retail-long`；存量继续回填并只读保留 | stopped | decisions/18, 22 |
| 假设轨道 `h3-bico` | `backend/opportunities/picks.py` | 原 BICO 逼空子集（缺 OI 与爆仓项），2026-12-16 停用并入 `s1-slow`；存量继续回填并只读保留 | stopped | decisions/18, 22 |
| 8 实时选币槽位 `pick_slots` | `backend/opportunities/slots.py` | 每分钟 `cycle_watch` 后运行：汇总 `r1`（20m 内）、`s1_slow`、`t1_blowoff`、`t4_long_crowd`、`rocket_fade`，执行全部硬禁（BTC/ETH、`< $1M` 量、`> 5m` 陈旧、`别碰`、活跃逼空禁空、`lit`/`past_top` 禁多）+ 滞回（连续 2 分钟进前 8 入槽；排名 `> 12` 且驻留 `>= 5m` 移出；触发硬禁立即移出），空槽留白；`n < 30` 标注 `观察中 · 样本不足` | live / paper | decisions/25 |
| Jev 筛选器与模拟下单 `jev_chooser` | `backend/opportunities/chooser.py`、`backend/trading/executor.py` | 槽位变更或持仓 `< 2` 且满 15m 触发（DB 锁外原生 `httpx` 5s 超时、3 错熔断 5m、故障空仓），在 8 槽位中选最多 2 笔且须 `tp >= 0.42`；记录 `jev_decisions` + `random-2` / `rule-top-2` 因果对照；OKX 模拟盘机器人 `jev_enabled` 默认 **OFF**（`模拟自动下单（未验证）`），最多 2 仓、24h 冷却、不换仓 | shadow / demo-off | decisions/25 |

## 规则交叠与优先级说明（S1–S4 × T1–T4）

- **顶型互斥优先级**：同一开放周期的当前最高点 `H` 按 **`T1 > T2 > T3 > T4`** 取唯一实时顶型，并在任意新高出现时全部清除（`clear_reason = 'new_high'`）重新评估；`T3` 跌破 `0.90 × H` 时按 `'broke'` 清除；周期结束按 `'cycle_end'` 清除。
- **交易台单徽章原则**：同一币种在「选中」面板最多渲染一条状态横幅：**`别碰 (hint_avoid) > 见顶形态 (T1–T4) > 逼空拉升 (S1–S3/NULL) > 空头拥挤 (fall) > 加仓拉升 (S4 弱标签)`**；当 `T1`/`T3`/`T4` 在近高点与涨法并存时，仅显示见顶形态徽章，并将先期涨法与联合数值放入悬浮 `title`。
- **与旧规则边界不重复**：
  - `T1 爆空尖顶`（小时级高潮结构标签，等 6h 内回撤 ≥ 10%）≠ `top_watch`（分钟级早期反转纸面信号）≠ `rocket_fade`（已发布小时停顿 3h 的预登记纸面做空），三者各自保留。
  - `T2 空头拥挤·加仓`严格要求 `< 0.85 × H`，作为 `cycle_watch_squeeze` `kind = 'fall'` 的子类型写入其 `metrics.top_type`，不新建第二条逼空行，也不改变 `别碰` 规则。
  - `T3 高位平台(派发中)`（非高潮 12h 横盘未破 90%H）≠ `红灯`（翻倍拉升后的散户接盘/大户减仓信号）；`past_top`（−30%）继续作为通用过顶状态。
  - `rocket_fade` 与 `picks`（`r1`、`s1-slow`、`s3-retail-long`）暂不消费 `T1–T4` 或 `S4`，待 `cycle_type_events` 积累约 3–4 周因果结果（`ret_24h`、`ret_72h`、`max_drop_*`、`new_high_72h`）后再复核。
