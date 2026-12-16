# 线上规则总表（去重唯一基准）

本表是 SentinelPerp 全部线上标注、纸面信号与选币日志规则的**唯一权威清单**（每条规则仅占一行）。新增或迭代规则前须先核对本表，避免多模块重复实现或把单指标包装为多条规则。本表所有规则均为**只记录/展示，绝不自动下单**。

| 规则名 | 模块 | 因果定义（仅用 `<= now` 数据） | 状态 | 决策文档 |
| --- | --- | --- | --- | --- |
| 红灯 `lit` | `backend/opportunities/top_warning_live.py` | 开放周期或 30 日低点翻倍拉升，价格距参照高点 `>= 0.70 × high`，散户多空比从低点翻倍且 `>= 1.0`，大户持仓比从高点回落至 `<= 0.70 × tp_max`（排除 BTC/ETH） | live | decisions/11, 15 |
| 已过顶 `past_top` | `backend/opportunities/top_warning_live.py` | 曾触发翻倍拉升但现价 `< 0.70 × ref_high`（与红灯互斥） | live | decisions/11, 15 |
| 别碰 `hint_avoid` | `backend/api/routes/desk.py`、`backend/opportunities/picks.py` | `past_top` + 最新资金费率 `<= -0.0010` + 有效散户多空比 `>= 1.2`（排除 BTC/ETH）；交易台紫色提示，`r1` 双向禁用 | live | decisions/12, 13 |
| 逼空·慢(BICO型) `s1_slow` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点（`<= 3h` 或 `>= 0.85 × high`），`hours_up > 6h` + `funding_sq`（加权 `< -5 bps` 或单小时 `<= -10 bps`）+ 期间 `ls_min < 1.0` + 币本位 `oi_chg >= +30%` + `short_liq > long_liq` | live | decisions/21, 22 |
| 逼空·火箭 `s2_rocket` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点，`hours_up <= 6h` + `rise >= +30%` + `short_liq > long_liq` + 币本位 `oi_chg < +15%` + 挤压确认（`funding_sq` 或 `ls_min < 1.0` 或 `ls_now < ls_start`）+ 有限资金费（空头侧由 `rocket_fade` 跟踪，不另建选币轨道） | live | decisions/21, 22 |
| 负费率·散户偏多 `s3_retail_long` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点，`funding_sq` + `ls_min >= 1.0` 且非 `s2_rocket`（非散户逼空对照组） | live | decisions/21, 22 |
| 逼空中·禁空 `pump (NULL)` | `backend/opportunities/cycle_watch.py` | 开放上涨周期近高点且 `funding_sq` 成立、但不满足 S1/S2/S3 的保守禁空行（`squeeze_type IS NULL`） | live | decisions/07, 11, 22 |
| 空头拥挤 `fall` | `backend/opportunities/cycle_watch.py` | 开放上涨周期过顶后（`> 3h` 且 `< 0.85 × high`），高点后累计 `>= 30` 有效分钟资金费均值 `< -5 bps`（`squeeze_type IS NULL`） | live | decisions/11, 15 |
| 见顶观察 `top_watch` | `backend/opportunities/top_watch.py` | 分钟级放量急涨与爆仓/盘口见顶纸面信号，跟踪 24h 做空收益 | paper | decisions/03 |
| 火箭回落 `rocket_fade` | `backend/opportunities/cycle_watch.py` | 仅基于已发布小时（`hour <= latest_pub`）：主锚点停顿 3h、`running_high >= 1.3 × base30`、`hours_up <= 3h` 或 `rise >= 50%`；若锚点资金费 `< -5 bps` 记 `blocked = true`；跟踪 72h/20%SL 与 48h 做空收益及随机对照 | paper | decisions/06, 07 |
| 选币正式规则 `r1` | `backend/opportunities/picks.py` | 多：活跃 `up` 模型前 10 且无红灯/`past_top`/别碰；空：`past_top` + 周期或 7d 内高点 + 资金费 `> -5 bps` + 无任何活跃 `cycle_watch_squeeze`（`pump`/`fall` 任意类型）+ 非别碰；每方向 24h 去重上限 5 | journal | decisions/16, 22 |
| 假设轨道 `s1-slow` | `backend/opportunities/picks.py` | 做多；直接消费 `cycle_watch_squeeze` 中活跃 `kind = 'pump'` 且 `squeeze_type = 's1_slow'`；不调 AI，记 `cycle_id` / `metrics` / `is_lit`；复查 ~2027-01-15 | journal | decisions/21, 22 |
| 假设轨道 `s3-retail-long` | `backend/opportunities/picks.py` | 做多对照组；直接消费 `cycle_watch_squeeze` 中活跃 `kind = 'pump'` 且 `squeeze_type = 's3_retail_long'`，与 `s1-slow` 正面对比联合形态 vs 单看负费率；不调 AI；复查 ~2027-01-15 | journal | decisions/21, 22 |
| 假设轨道 `h1-funding` | `backend/opportunities/picks.py` | 原单指标规则（开放周期未过顶 + 60m 资金费 `< -5 bps`），因违背联合形态原则于 2026-12-16 停用；存量继续回填并只读保留 | stopped | decisions/18, 20 |
| 假设轨道 `h2-squeeze` | `backend/opportunities/picks.py` | 原复制 `cycle_watch` pump 逼空做多（混杂 S1 与 S3），2026-12-16 停用并入 `s1-slow` / `s3-retail-long`；存量继续回填并只读保留 | stopped | decisions/18, 22 |
| 假设轨道 `h3-bico` | `backend/opportunities/picks.py` | 原 BICO 逼空子集（缺 OI 与爆仓项），2026-12-16 停用并入 `s1-slow`；存量继续回填并只读保留 | stopped | decisions/18, 22 |
