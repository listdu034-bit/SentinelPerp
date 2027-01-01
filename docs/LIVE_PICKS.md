# 实时选币（数据表、接口与交易台面板）

交易台 `/desk` 右侧以「实时选币」面板替代原「行情」面板，用于展示每 5 分钟库比对选币服务的结果。**只选币，不下单**（扫描服务本身由后续任务接入）。

## 数据库表（`bn` schema）

迁移脚本：`scripts/migrate_live_picks.sql`（幂等，配套 `scripts/rollback_live_picks.sql`，并同步写入 `scripts/init_db.sql`）。

- `bn.live_pick_scans`：每轮扫描记录，主键 `bar_time`，记录 `decided_at`、`library_version`、`code_commit`、`coins_scanned`、`skipped`、`qualified`、`near_misses`（最多 5 个最接近但未合格的币）、`duration_ms`、`status`（`ok` / `late` / `failed` / `not_scanned`）和 `error`。
- `bn.live_picks`：每次选中的币及状态，主键 `id`，包含 `symbol`、`decision_bar`、`entry_bar`、`entry_price`（下一根收盘前为 `NULL`）、`pending_missed_bars`、`exit_signal_bar`、`median_distance`、`threshold`、`closeness`、`has_spot`、`missing`、最像 9 段 `neighbours`、叠加走势 `path`、`state`（`pending` / `holding` / `left`）、`counts`、`last_checked_bar`、`last_price`、`exit_bar`、`exit_price`、`exit_reason`（`wrong_buy` / `sell_top_fall` / `split` / `extended` / `entry_missing`）。带 `UNIQUE (symbol, decision_bar)` 与部分唯一索引（同一币同时最多一条 `state <> 'left'`）。
- `bn.live_pick_checks`：持有期间每 5 分钟复查记录，复合主键 `(pick_id, bar_time)`，外键级联删除。
- `bn.live_pick_symbol_state`：按币种持久化离场后的复买状态（`last_exit_bar`、`seen_not_buy_since_exit`），重启不丢失；缺数、重缺段或迟到轮次不会把该标记置为真。

## 只读接口

与交易台其他接口共用 Bearer 鉴权，响应头 `Cache-Control: no-store`，查询超时 2 秒，短时 Redis 缓存 10 秒。数据表缺失或不可用时返回 `503`（绝不伪装为空列表）。

- `GET /api/desk/picks`：返回 `status`（`never_ran` / `stale` / `failed` / `late` / `empty` / `ok`，超过 12 分钟时 `stale` 优先）、`stale`（最近一轮超过 12 分钟为 `true` 并附 `scan_age_seconds` / `scan_age_minutes`）、`latest_scan`、`scan_picks`、`open_picks`、最近 10 条 `recent_left` 和 `near_misses`。每条选币的 `change_pct`（百分点，例如 `6.4` 表示 `+6.4%`）按 `bn.market_features_5m` 近 2 小时内最新 5 分钟收盘价相对 `entry_price` 计算（近 2 小时无数据时回退 `last_price`）。
- `GET /api/desk/picks/{id}`：返回单条选币摘要、最像 9 段 `neighbours`、叠加曲线 `path`（`{live, best, now_index}`）和复查历史 `checks`；不存在返回 `404`。

## 交易台面板

- 顶部搜索框支持搜索 `data.stars` 中的任意合约（显示币名、价格、24h 涨跌和前往 `/markets/<symbol>` 的「详情」链接），点击同步高亮星图。
- 列表按「这一轮选中 / 已经选中，还在跟 / 刚走的」分组；无人合格时展示「这一轮没有合格的」及「最接近的，还不能买」和缺了什么条件。每行展示币名、状态词（`选中`、`拿着`、`买错，走`、`卖`、`走`）、9 格相似段色块（含无障碍文字说明）及一句白话说明。
- 点击任意选币行在当前行下方横跨全宽展开「选币详情」（手机端紧跟列表下方），展示叠加走势图与 9 段历史参考及其后续涨跌，可关闭。
- 状态如实提示：`还没开始选币`、`选币停了 N 分钟`、`这一轮数据没到齐，没有选`、`这一轮选币出错`、`读取失败`；时间统一显示北京时间，底部固定提示「只选币，不下单」。

## 运行、首次启动与回滚

选币扫描服务为独立容器 `bn-picks`（`docker/picks.Dockerfile`，`profiles: ["binance"]`，独立命名卷 `bn-picks-cache`，内存上限 `6g`、CPU `4` 核、低优先级 `nice -n 10`）。**不挂交易所密钥、不引交易/交易所代码、不对外开端口**，通过数据库会话级咨询锁（`BN_PICKS_LOCK = 420305`）保证单实例运行，并通过心跳文件 `/app/cache/library_match/heartbeat.json` 执行 Docker 健康检查（首次启动宽限 `start_period: 600s`，覆盖约 2–3 秒/天×历史天数的首次建库、首次流式参考库构建与首次 Numba 编译扫描；正常运行后超过 12 分钟未完成扫描判定为不健康）。

- **启动服务**：先确认 `scripts/migrate_live_picks.sql` 已应用，建议带入当前 `GIT_COMMIT` 构建参数以便在扫描与选币记录中追溯代码版本，随后启动服务：
  ```bash
  GIT_COMMIT=$(git rev-parse --short HEAD) docker compose --profile binance up -d --build bn-picks
  ```
- **首次启动**：
  1. 按天从 `bn.market_features_5m` 顺序拉取历史 5 分钟数据（单天单查询、显式时间范围、`statement_timeout = 30s`、逐天停顿），通过向量化 NumPy 批量清洗写入派生缓存并仅在派生缓存中修正历史 OI 时间标签（`[2026-11-16 00:00, 2026-12-21 00:00)` UTC），以按天分片文件（`days/<YYYY-MM-DD>/`）落盘到 `bn-picks-cache` 卷；此后每 5 分钟仅重读最近 2 小时、只原子写回实际发生变更的当天分片（避免全库重写），历史更早修订则在每日构建参考库前由低优先级子进程按天增量巡检（首次全量，之后仅拉取 `updated_at > last_revision_sweep_at` 且仅在整轮巡检完成后推进水位线），扫描与构建的落盘写入通过文件锁（`flock`）与写前重读合并防止元数据与币种表互相覆盖。
  2. 从 `bn.library_cycles`、`bn.library_cycle_reports` 与 `bn.feature_hourly` 流式逐条写入当日不可变参考库 mmap 文件及 `manifest.json`（含 `rule_version`，规则号不符时启动自动重建；构建与扫描共用同一双窗口核心通道完整度门槛：48 小时 577 根与近 8 小时 96 根均须有效根数 ≥ 90%，覆盖价格、`oi`、`volume_usd`、`funding_rate`、`basis_avg/last`、三项多空比，实盘有现货对时亦须 `spot_volume_usd` ≥ 90%，历史参考在现货上线前保留无现货回退；构建与扫描并行总内存低于 `6g` 上限）；此后每日北京时间 00:05 在独立低优先级子进程（`nice -n 19`）构建新版本，构建前校验存储 `generation` 一致性，构建失败时保留旧版本并记录错误（最多重试 3 次、每次间隔 30 分钟，仍失败则等次日）。历史版本仅保留最新 2 个及当前在用版本的大数组 `.npy`，所有版本的 `manifest.json` 与 `items.json` 永久保留。
  3. 之后每 5 分钟在 K 线收盘 + 295 秒起仅等待价格覆盖率达到 90%（最多再等 60 秒；不等待轮询比率入库，选中记录的 `missing` 字段会标明决策时各比率最近连续缺了几根）；处于 `candles_only` / `reference` 采集模式（如 `HYPE`、`ZEC`、`BTC`、`ETH`）或核心通道不足 90%（`incomplete:<kinds>`）的币列入 `skipped` 并说明原因，不计入缺失、覆盖率分母或复买非买观察。若扫描期间已有更新一根到达就绪时刻，扫描结束后立即顺延扫描该最新一根（仍使用该根自身的决策时刻 `bar_time + 595s`）。停机恢复后漏掉的 5 分钟记为 `not_scanned`，待成交/待离场记录从本地存储回查触发后 3 根内首个有数据的收盘价成交（若入场 K 线冻结基准窗口不达标或 3 根均缺失则记为 `entry_missing` 不入场），持有中记录只对最新一根做判断（参考续段同样要求核心通道 ≥ 90%，持仓币仅在价格/OI/成交额/资金费率/基差缺失超过 10% 且超过 1 根时暂停判断记 `incomplete_post:<kinds>` 并记录错误日志，未发布的多空比不阻塞离场判断）；若扫描过程抛错，会通过独立连接写入 `status = 'failed'` 与简短错误信息，咨询锁连接断开时进程立即退出由 Docker 自动拉起。每轮输出一行结构化日志（币数、合格数、耗时、RSS、库版本）。
- **回滚**：直接停止 `bn-picks` 容器即可，不影响行情采集与交易台其他功能：
  ```bash
  docker compose --profile binance stop bn-picks
  ```
  停止 12 分钟后，交易台「实时选币」面板会自动提示「选币停了 N 分钟」；若需连同数据表一起回滚，须先停止 `bn-picks` 与回退接口代码，再执行 `scripts/rollback_live_picks.sql`。
