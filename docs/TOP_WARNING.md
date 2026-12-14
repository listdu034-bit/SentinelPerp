# 见顶红灯

机会页「见顶红灯」（`/opportunities?kind=top`）跟踪拉升后散户多空比升高、大户持仓比回落的合约。规则在 `backend/opportunities/top_warning_live.py`，API 的 M2 调度器每分钟第 45 秒运行。

## 滚动规则

- 用 `feature_hourly` 的近 30×24 小时最低价作为参照，并合并最近分钟低点以覆盖小时归档尚未写入的时段。最新分钟收盘价须达到低点的 2 倍。
- 近 11×24 小时的小时归档中，散户账户多空比和大户持仓比各需至少 192 个有效正值，分别取最小值和最大值作为参照。
- 最新分钟的散户账户多空比须同时达到 1.0 和历史低点的 2 倍，大户持仓比须降至历史高点的 70% 或以下。两项同时满足为 `lit`，只满足一项为 `half`。已拉升但条件缺失或皆未满足为 `pump`。价格或低点缺失为 `unknown`，涨幅不足为 `none`。分钟价格最多使用最近 5 分钟的行，比值要求来源状态为 `VALID`。

## 事件与接口

`top_warning_live` 保存各合约最新状态，`top_warning_events` 保存亮灯事件。每个合约最多有一个未关闭事件，连续 60 分钟未亮才关闭。旧日线任务已退出调度，`top_warning_days` 和 `top_warning_runs` 保留。

`GET /api/opportunity-model/top-warnings` 需登录，Redis 缓存 30 秒。返回运行状态、当前亮灯 `lit`、待观察 `watch` 和历史事件 `history`。历史的 1、3、7 天涨跌在到期且有对应价格时显示。独立的试运行信号见 [见顶观察](TOP_WATCH.md)。
