# 实时选币（数据表、接口与交易台面板）

交易台 `/desk` 右侧以「实时选币」面板替代原「行情」面板，用于展示每 5 分钟库比对选币服务的结果。**只选币，不下单**（扫描服务本身由后续任务接入）。

## 数据库表（`bn` schema）

迁移脚本：`scripts/migrate_live_picks.sql`（幂等，配套 `scripts/rollback_live_picks.sql`，并同步写入 `scripts/init_db.sql`）。

- `bn.live_pick_scans`：每轮扫描记录，主键 `bar_time`，记录 `decided_at`、`library_version`、`code_commit`、`coins_scanned`、`skipped`、`qualified`、`near_misses`（最多 5 个最接近但未合格的币）、`duration_ms`、`status`（`ok` / `late` / `failed`）和 `error`。
- `bn.live_picks`：每次选中的币及状态，主键 `id`，包含 `symbol`、`decision_bar`、`entry_bar`、`entry_price`（下一根收盘前为 `NULL`）、`median_distance`、`threshold`、`closeness`、`has_spot`、`missing`、最像 9 段 `neighbours`、叠加走势 `path`、`state`（`pending` / `holding` / `left`）、`counts`、`last_checked_bar`、`last_price`、`exit_bar`、`exit_price`、`exit_reason`（`wrong_buy` / `sell_top_fall` / `split` / `extended`）。带 `UNIQUE (symbol, decision_bar)` 与部分唯一索引（同一币同时最多一条 `state <> 'left'`）。
- `bn.live_pick_checks`：持有期间每 5 分钟复查记录，复合主键 `(pick_id, bar_time)`，外键级联删除。

## 只读接口

与交易台其他接口共用 Bearer 鉴权，响应头 `Cache-Control: no-store`，查询超时 2 秒，短时 Redis 缓存 10 秒。数据表缺失或不可用时返回 `503`（绝不伪装为空列表）。

- `GET /api/desk/picks`：返回 `status`（`never_ran` / `stale` / `failed` / `late` / `empty` / `ok`，超过 12 分钟时 `stale` 优先）、`stale`（最近一轮超过 12 分钟为 `true` 并附 `scan_age_seconds` / `scan_age_minutes`）、`latest_scan`、`scan_picks`、`open_picks`、最近 10 条 `recent_left` 和 `near_misses`。每条选币的 `change_pct`（百分点，例如 `6.4` 表示 `+6.4%`）按 `bn.market_features_5m` 近 2 小时内最新 5 分钟收盘价相对 `entry_price` 计算（近 2 小时无数据时回退 `last_price`）。
- `GET /api/desk/picks/{id}`：返回单条选币摘要、最像 9 段 `neighbours`、叠加曲线 `path`（`{live, best, now_index}`）和复查历史 `checks`；不存在返回 `404`。

## 交易台面板

- 顶部搜索框支持搜索 `data.stars` 中的任意合约（显示币名、价格、24h 涨跌和前往 `/markets/<symbol>` 的「详情」链接），点击同步高亮星图。
- 列表按「这一轮选中 / 已经选中，还在跟 / 刚走的」分组；无人合格时展示「这一轮没有合格的」及「最接近的，还不能买」和缺了什么条件。每行展示币名、状态词（`选中`、`拿着`、`买错，走`、`卖`、`走`）、9 格相似段色块（含无障碍文字说明）及一句白话说明。
- 点击任意选币行在当前行下方横跨全宽展开「选币详情」（手机端紧跟列表下方），展示叠加走势图与 9 段历史参考及其后续涨跌，可关闭。
- 状态如实提示：`还没开始选币`、`选币停了 N 分钟`、`这一轮数据没到齐，没有选`、`这一轮选币出错`、`读取失败`；时间统一显示北京时间，底部固定提示「只选币，不下单」。
