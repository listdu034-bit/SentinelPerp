# 见顶红灯

机会页「见顶红灯」（`/opportunities?kind=top`）跟踪拉升后散户多空比升高、大户持仓比回落的合约。规则在 `backend/opportunities/top_warning_live.py`，API 的 M2 调度器每分钟第 45 秒运行。

## 滚动规则（rule v2.1，2026-12-16 起）

- 用 `feature_hourly` 的近 30×24 小时最低价作为参照，并合并最近 2 小时分钟低点以覆盖小时归档尚未写入的时段，同时记录达到该低点的最新时间 `low30_at`。最新分钟收盘价须达到低点的 2 倍（`2× low30` 涨幅门槛保持不变）。
- **统一参照高点（rule v2.1，2026-12-16）**：由共享模块 `backend/opportunities/reference_high.py` 统一计算参照高点 `ref_high`，供见顶红灯（`past_top`）、周期逼空（`cycle_watch`）与交易台「距高点」共用：
  - 若合约存在有效进行中上涨周期（`library_cycles`：`direction = 'up' AND status = 'open' AND end_at IS NULL AND coalesce(end_reason, '') <> 'unverified' AND trigger_at <= now`，每分钟查询，不放入小时历史缓存），取该周期 `start_at` 以来的最高价（`feature_hourly` 已发布小时 `hour <= latest_pub` 与 `market_features_1m` 未发布小时 `time >= greatest(start_at, latest_pub + 1h) AND time <= now` 的 `coalesce(price_high, price_close)`）；
  - 否则（含 `complete`/`abandoned`/`unverified` 或无开放周期）回退到 30 天低点 `low30_at` 之后的最高价（小时 `high` 与最近 2 小时分钟 `price_high`）。
  - 当 `ref_high >= 2 × low30` 且 `price < 0.70 × ref_high` 时记为 `past_top`（「已过顶」），永不亮灯，并计入 `unlit_since` 使已亮灯事件在 60 分钟后关闭。已记录的历史事件保持不变。部署前应用 `scripts/migrate_top_warning_past_top.sql`（回滚 `scripts/rollback_top_warning_past_top.sql`）。
- 近 11×24 小时的小时归档中，散户账户多空比和大户持仓比各需至少 192 个有效正值，分别取最小值和最大值作为参照。
- 最新分钟的散户账户多空比须同时达到 1.0 和历史低点的 2 倍，大户持仓比须降至历史高点的 70% 或以下。两项同时满足为 `lit`，只满足一项为 `half`。已拉升但条件缺失或皆未满足为 `pump`。价格或低点缺失为 `unknown`，涨幅不足为 `none`。分钟价格最多使用最近 5 分钟的行，比值要求来源状态为 `VALID`。

## 事件与接口

`top_warning_live` 保存各合约最新状态，`top_warning_events` 保存亮灯事件。每个合约最多有一个未关闭事件，连续 60 分钟未亮才关闭。旧日线任务已退出调度，`top_warning_days` 和 `top_warning_runs` 保留。

底层读取模块 `backend/opportunities/top_warning_read.py` 供 `/api/desk` 交易台及槽位/离场监控消费（原 `/opportunities?kind=top` 页面及 `GET /api/opportunity-model/top-warnings` 已于 2026-12-17 下线，后台定时任务照常运行）。独立的试运行信号见 [见顶观察](TOP_WATCH.md)。
