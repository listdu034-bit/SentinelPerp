# 选币 Agent（Step 1：仅记录，不下单）

选币 Agent（`backend/opportunities/picks.py`）每 15 分钟运行一次（API 调度器任务 `coin_picks`，在每小时第 `5, 20, 35, 50` 分钟第 `20` 秒执行，独立事务咨询锁 `LOCK = 420226`，`max_instances = 1`，`coalesce = True`），按版本化规则自动选出山寨合约多空候选并写入实盘跟踪日志，**仅记录，不下单**，不连接任何实盘或模拟交易机器人。

部署前应用 `scripts/migrate_coin_picks.sql`（回滚 `scripts/rollback_coin_picks.sql`），维护 `coin_pick_runs` 与 `coin_picks` 两张表。

## 规则集 `r1`（2026-12-16 起）

全部候选均**排除主流币 `BTC-USDT-SWAP` 与 `ETH-USDT-SWAP`**，并使用轻量直接 SQL 查询（不调用 `read_desk()`，`SET LOCAL statement_timeout = '4s'`）：

### 硬性禁用（绝不违背）
- **别碰**（与交易台 `is_hint_avoid` 同规则：新鲜 `past_top` + 最新资金费率 `<= -0.0010` + 有效散户多空比 `>= 1.2`）：双向禁选。
- **逼空中 / 空头拥挤**（`cycle_watch_squeeze` 存在 `off_at IS NULL` 的 `pump` 或 `fall`）：禁做空。
- **见顶红灯亮或已过顶**（`top_warning_live` 新鲜状态为 `lit` 或 `past_top`）：禁做多。
- **数据新鲜度**：最新分钟特征超过 5 分钟未更新则跳过该合约。

### 候选与排序
- **做多（`long`）**：取 `opportunity_predictions` 中最新活跃 `up` 模型排名前 10（`rank <= 10`），要求该小时收盘时间满足 `hour + 1h <= now` 且 `hour + 1h >= now - 2h`（防前视与过期），通过硬性禁用；按上涨概率 `score` 降序排序。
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

## 复核节点

约 **2 周后（2026-12-30 前后）** 根据 24 小时胜率、相对山寨超额收益 `excess_24h` 与 48 小时 `tp10/sl5/both/none` 分布评估规则 `r1` 表现，再决定是否迭代规则或进入模拟盘验证。
