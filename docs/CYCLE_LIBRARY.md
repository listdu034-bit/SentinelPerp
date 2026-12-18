# 周期特征库

`/library` 提供「已完成」与「进行中（`?tab=open`）」两个标签页。「已完成」按见顶时间倒序列出完整的上涨、见顶、下跌周期，每篇文档包含小时行情、五阶段数据表、下跌形态标签与 AI 复盘；「进行中」列出尚未结束的上涨周期并每 30 秒刷新，行内点击币种跳转至 `/markets/:symbol` 合约详情页。原 `/movers` 页面已退役并重定向至 `/library?tab=open`（后台 `mover_events` 表与任务继续保留供排序与报告消费）。

小时任务以过去 30 天至少 600 个有效收盘价的均值作为基线。收盘首次从阈值以下跨到基线的 1.3 倍或前 24 小时最低价的 1.2 倍时，沿用该低点作为起涨锚。每次创新高都更新顶点并重置回落追踪。见顶后，收盘回到起涨价或更低即完成，或者在回吐至少一半涨幅后连续 72 小时未创新低时，以该低点作为终点。见顶后 30 天未回吐一半时，周期归为 `abandoned`。

> 与 [阶段与起爆周期](PHASES.md) 的区别：本库的 `library_cycles` 仅存永久上涨周期，额外包含「24 小时低点 1.2 倍」触发条件与「回到起涨价 / 回吐一半后 72 小时未创新低」完成规则，用于周期归档、类型统计、历史匹配与 AI 复盘；机会页「阶段」的 `phase_cycles` 仅按 30 天均价 1.3 倍起爆、回落至 1.1 倍基线或满 30 天结束，用于实时阶段跟踪。

阶段表按蓄势、起爆、拉升、见顶、下跌排列。蓄势最多覆盖起涨前七天。阶段数据使用永久分钟快照和小时归档，强平缺失按零计算。小时归档根据有效的主动成交总额和净额计算买卖比。各阶段及 `pump` 的 OI 变化（`oi_change_pct`）统一按币本位持仓量（分钟行取 `oi_usd / nullif(price_close, 0)`，小时行取 `oi_usd / nullif(close, 0)`）计算，避免价格上涨推高美元口径 OI，同时避免分钟合约张数与小时币本位混用。价格图包括跌完后的 24 小时。

除展示用的五个阶段外，`library_cycles.profile` 在同一次查询里额外计算整段拉升汇总 `pump`，完整周期与开放周期统一使用左闭右开窗口 `[start_at, top_at + 1h)`（`measures` 与 `edges` 对 `pump` 均使用 `time < hi`，覆盖包含最高价的整小时而不带入下一小时；五个展示阶段保持原有边界语义）。引入 `pump` 是因为短脉冲行情在触发后 1–2 小时内见顶时，展示用的 `rise` 段会塌缩为零长度或仅 1–2 小时，导致 OI、散户多空比、强平额与量比失真，使快速拉升被误归为 `other` 并向匹配池注入假零点。`pump` 仅用于类型判定和历史匹配；五阶段表格、页面布局与 AI 复盘提示词（`cycle-v4`）保持不变，且 AI 复盘跳过 `pump`。

## 迁移与回放

在已经应用 `scripts/migrate_cycle_library.sql` 的数据库执行 `scripts/migrate_complete_cycles.sql`。迁移会把旧规则生成的周期标记为待回放的 `abandoned`，保留旧周期及旧案例关联。回放先产出三种状态的计数、分钟快照估算和 AI 成本估算，再按确认后的计划应用：

```sh
python -m backend.library.cycles_backfill
python -m backend.library.cycles_backfill --apply
```

回放逐合约扫描可用小时历史，按批提交，可在中断后重跑。有原始 final 分钟可用时，补齐每个完整周期起涨前七天范围内缺失的小时归档。旧案例跳转到关联的完整周期，没有完整周期时跳转到 `/library`。回滚 SQL 为 `scripts/rollback_complete_cycles.sql`。

每个完整周期在 `library_cycle_analyses` 排队。独立任务每分钟触发一次，持锁逐条生成，直到队列暂空或已运行约 45 秒。已开始的请求沿用 DeepSeek 超时设置，失败后退避重试。排队和生成期间会显示已完成的旧版分析，直到新分析生成。文档上的「重新生成」和「重试」使用同一队列。

部署新版提示词后，在应用环境执行 `python -m backend.library.cycle_analysis --requeue-older`。命令使用 `DATABASE_URL`，只将按更早版本生成的已完成周期分析重新排队，并输出版本和数量。重复执行可安全跳过已排队的分析。旧正文在替换完成前仍可阅读。

上线 `pump` 窗口后，可用以下命令为存量周期补算 `profile.pump`（范围限定为 `direction='up' AND status IN ('complete','open')`，跳过 `abandoned`）：

```sh
python -m backend.library.cycle_pump_refresh
python -m backend.library.cycle_pump_refresh --apply --batch 25
```

默认只做只读预演（dry-run），连接设置 60 秒 `statement_timeout` 与只读事务模式，不写入任何数据，输出扫描总数、缺少 `pump` 的数量，以及按 `CYCLE_TYPE_SQL` 计算的旧类型到新类型迁移计数。加 `--apply` 后按 `--batch` 分批提交，每批一个事务并在事务内获取 `pg_advisory_xact_lock(420223)`（与小时周期任务共用同一把锁），仅更新 `library_cycles.profile` 与 `updated_at`，不改动 `library_cycle_analyses`。已包含 `pump` 的周期会自动跳过，中断后可直接重跑续算。

## 类型与统计

类型由完整上涨周期的整段拉升窗口 `profile.pump` 决定，按以下顺序匹配：

| 类型 | 规则 |
| --- | --- |
| 轧空型 `squeeze` | 散户多空比期末低于期初，且空头强平额大于多头强平额 |
| 新资金型 `new_money` | 未满足轧空型条件，且持仓量增加至少 20% |
| 其他 `other` | 其余情况，含数据缺失导致两条规则均未满足 |

`GET /library/cycles` 的每条记录和周期详情都返回 `type`。列表可用 `?type=squeeze`、`?rise_type=s1_slow`、`?top_type=t4_long_crowd`、`?fall_type=f2_stairstep` 等值与币种搜索组合，分页总数按所有筛选条件共同统计（`rise_type` 与 `top_type` 筛选基于 `library_cycles` 事后标签，保证与「规则」tab 分母一致且自动排除 BTC/ETH）。

## 下跌形态标签（F1–F5）与 S → T → F 链路

已完成上涨周期在 `library_cycles` 上额外持久化 `fall_type`、`fall_type_basis` 与 `fall_metrics`（迁移脚本 `scripts/migrate_fall_labels.sql`，回滚脚本 `scripts/rollback_fall_labels.sql`）。周期在 `backend/library/cycles.py:finish_snapshot()` 首次进入 `status = 'complete'` 且 `fall_type IS NULL` 时，单周期查询 `feature_hourly` 在 `[extreme_at, low_at]` 的小时行（设 `SET LOCAL statement_timeout = '4s'` 与 `force_custom_plan`）并自动打标；`low_at IS NULL` 或 `low_at <= extreme_at` 时安全跳过并保持 `NULL`。

按见顶到最低点 `(extreme_at, low_at]` 的小时低点做顺时追踪，每次创更低点且此前反弹幅度 `b_high / trough - 1 >= 8%` 记为一次反抽；**逼空反抽**仅在严格反抽上升窗口 `(trough_h, b_high_h]` 内评估（不包含高点回落至新低期间），满足「空头爆仓 > 多头爆仓，且（最低资金费率 < -5 bps 或散户多空比低于起跳点）」。当下跌段有效特征小时覆盖率 `< 50%` 时标记 `fall_type_basis = 'price_only'` 并跳过 `F3`；否则为 `'full'`。判定优先级为 **`F3 > F1 > F2 > F4 > F5`**：

| 代码 | 名称 | 判定条件 |
| --- | --- | --- |
| `f3_squeeze_bounce` | F3 逼空反抽 | `basis = 'full'` 且存在 `>= 15%` 的逼空反抽 |
| `f1_waterfall` | F1 一泻到底 | 跌幅 `>= 30%`、用时 `<= 24h`、且无 `>= 8%` 反抽 |
| `f2_stairstep` | F2 阶梯阴跌 | 跌幅 `>= 25%`，且用时 `> 24h` 或存在 `>= 8%` 非逼空反抽 |
| `f4_sideways` | F4 浅跌横盘 | 跌幅 `< 25%` 且用时 `>= 48h` |
| `f5_other` | F5 快浅回调 | 其余已完成下跌 |

`fall_metrics` 为固定 8 键紧凑 JSON：`bounces_ge8`、`squeeze_bounces`、`max_bounce_pct`、`leg1_depth_pct`、`leg1_hours`、`fall_funding_bps`、`oi_chg_pct`（币本位 `oi_usd / close`）、`short_carry_pct`（`sum(funding_avg) / 8 * 100`）。

列表与详情接口还通过只读 `LEFT JOIN LATERAL` 按 `cycle_id` 关联 `cycle_type_events`，优先返回实时 `rise_type` / `top_type`（标注 `rise_type_source = 'live'` / `top_type_source = 'live'`，其中 `t3_platform` 且 `clear_reason = 'broke'` 展示为「T3 平台破位」）；当该周期无实时事件（如 2026-12-15 之前已完成的历史周期）时，自动回退至 `library_cycles` 上的事后标签（标注 `'hindsight'`，且 `top_clear_reason = NULL`），在详情页分别标以「实时」或「事后」徽章。

## 事后涨法/见顶归类（S1–S5 / T1–T5）与「规则」tab（`/library?tab=rules`）

已完成上涨周期（排除 `BTC-USDT-SWAP` 与 `ETH-USDT-SWAP`）在 `library_cycles` 上额外持久化事后标签 `rise_type`、`top_type` 与 `st_type_basis`（迁移脚本 `scripts/migrate_st_labels.sql`，回滚脚本 `scripts/rollback_st_labels.sql`）。在 `backend/library/cycles.py:finish_snapshot()` 进入 `status = 'complete'` 且 `st_type_basis IS NULL` 时调用 `backend/library/st_labels.py:compute_and_store_st_labels()`（4s 超时 + `force_custom_plan`）：

- **零泄漏红线**：`library_cycles.rise_type` 与 `library_cycles.top_type` 仅在 `status = 'complete'` 后写入，**严禁**被 `cycle_watch`、`slots`、`exit_signals`、`chooser`、`picks` 或 `desk` 读取（所有实时任务仅读 `cycle_type_events`）。
- **数据不足隔离（`st_type_basis`）**：要求起涨前 7 天 `P0` 至少有 `100` 根有效 `volume_usd` 小时柱、拉升段 `[start_at, extreme_at]` 有效特征小时覆盖率 `>= 50%`、拉升段有效资金费分钟 `>= 30` 且存在 `extreme_at` 小时柱；不满足时记 `st_type_basis = 'insufficient'`、`rise_type = NULL`、`top_type = NULL`，**绝不**将缺数据行归入 `s5_other` / `t5_other`。
- **涨法 `S1–S5`**：直接复用 `backend/opportunities/cycle_watch.py` 的 `classify_squeeze_type` 与 `classify_rise_type`（优先级 `s2_rocket > s1_slow > s3_retail_long > s4_build > s5_other`），币本位 OI（`oi_usd / close`），`ls_start` 取 `P0` 末值（缺则取拉升首值）并纳入 `ls_min`。
- **见顶 `T1–T5`**：基于 `P0 = [start_at - 7d, start_at)`、`T = [top, top+1h)`、`A1 = [top+1h, top+7h)`、`A2 = [top+7h, top+25h)`、`A12 = [top+1h, top+13h)`，按 `t1_blowoff > t2_post_short > t3_platform > t4_long_crowd > t5_other` 判定，包含三项决策 24 修正：`T2` 增加 `min_low(A1+A2) < 0.85 × H`；`T3` 增加 `not climax` 与币本位 `oi_chg(T→A12) <= +10%`；`T4` 严格使用 `long_liq(A1+A2) > short_liq(A1+A2)` 与 `min_low(A1+A2) <= 0.95 × H`；`t5_other` 统一命名「T5 其他/混合见顶」。
- **历史回填**：`scripts/backfill_st_labels.py`（默认 dry-run，加 `--apply` 写入，按 `--batch-size` 分批并 `--sleep` 限速，幂等跳过已有 `st_type_basis` 的记录）。
- **「规则」tab（`GET /api/library/cycles/rules`）**：声明于 `/{cycle_id}` 之前，`readonly=True` + `4s` 超时，Redis 缓存 `api:library:cycles:rules:v1`（60 秒）。返回顶部提醒横幅（`规则均处于前瞻验证期，模拟自动下单已关闭`）、分母与数据不足排除数，以及按 `涨法 S1–S5 → 见顶 T1–T5 → 下跌 F1–F5` 排列的三层诚实卡片（① 规则条件与当前角色；② `事后归类 · 仅看结构，非下单依据` 历史统计与筛选链接；③ `前瞻实测 · 2026-12-16 起` 槽位 X2 / 火箭回落 / 纸面做空 / 实时事件统计，`n < 30` 标 `样本不足`，绝不展示已烧掉的历史回测收益）。

历史已完成周期下跌形态的一次性回填脚本为 `scripts/backfill_fall_labels.py`（默认 dry-run，加 `--apply` 写入，按 `--batch-size` 分批并在周期之间休眠 `--sleep`，幂等跳过已打标记录，输出各 `fall_type` 与 `fall_type_basis` 计数）。

`GET /library/cycles/stats` 以全部完整上涨周期为样本，返回涨跌幅和用时的中位数、跌回起涨价的比例，以及按涨幅（低于 50%、50% 至不足 100%、100% 以上）和类型的分组。比例单位为百分比，无样本时的中位数和比例为 `null`。响应还包含正在跟踪、其中见顶超过 72 小时、已放弃的周期数及统计时间（页面中「还在跟踪 N 个」直接切换至 `/library?tab=open`）。统计查询为只读，设有 5 秒语句超时。

## 进行中上涨周期（`GET /api/library/cycles/open`）

「进行中」标签页消费 `GET /api/library/cycles/open`（声明于 `/{cycle_id}` 之前，避免路径参数 422 冲突）：

- **样本范围**：`library_cycles` 中 `direction = 'up' AND status = 'open' AND end_at IS NULL AND coalesce(end_reason, '') <> 'unverified'`，排除 `BTC-USDT-SWAP` 与 `ETH-USDT-SWAP`，按 `trigger_at DESC, id DESC` 排序。
- **实时价格与运行高点**：从 `market_features_1m` 近 10 分钟内取各合约最新有效 `price_close`，运行高点 `running_high = max(extreme_price, current_price, active_ref_high)`，计算起涨至今涨幅 `rise_now_pct`、距高点回撤 `drawdown_from_high_pct <= 0` 与触发至今小时数 `hours_since_trigger`。
- **实时 `S → T` 链路与离场信号**：按 `cycle_id` 批量查询 `cycle_type_events`，保留周期最高优先级 `rise_type`（即使在见顶触发后已清除，以便同时展示 `S → T`）与活跃 `top_type`（或 1 小时内 `clear_reason = 'broke'` 的 `T3 平台破位`）；并复用 `evaluate_live_exit_signals(..., lookback=1h)` 过滤 `event_at >= trigger_at` 后按 `top_watch > lit > T1 > T4 > T3 broke > T2 > hint_avoid > past_top` 选出最高优先级离场徽章及 `t3_platform_warning`。
- **缓存与查询保护**：整份未筛选结果缓存在 Redis `api:library:cycles:open:v1`（TTL 30 秒，Redis 不可用时降级直查），可选 `?symbol=` 在内存中过滤；数据库读取运行在 `readonly=True` 事务中，设置 `SET LOCAL statement_timeout = '4s'` 与 `SET LOCAL plan_cache_mode = force_custom_plan`。
- **链接规范**：`GET /api/library/cycles/{cycle_id}` 仅服务已完成周期（开放周期返回 404），因此「进行中」列表与移动端卡片均链接至 `/markets/:symbol`。

## 异动中的历史匹配

小时任务在开放上涨周期的见顶时间距资料水位七天以内、且小时评估前进时更新五阶段画像及 `pump` 汇总。开放周期的下跌阶段统计到最新已评估的小时，`pump` 使用 `[start_at, top_at + 1h)` 覆盖包含当前最高价的已收盘小时。最近三个已收盘小时内创新高的周期在异动页显示「上涨中」。

匹配以全部已完成上涨周期的六项特征（量比、OI 变化、散户多空比变化、强平对数比均取自 `profile.pump`）分布计算百分位，然后对至少四个共有特征取均方根距离。每次更新保存最多三个最近的周期，排除与当前周期时间重叠的同币种周期。`GET /library/cycles/{cycle_id}/match` 返回开放周期最近一次保存的匹配和同涨幅段统计。

部署时应用 `scripts/migrate_cycle_matches.sql`。以下只读查询取最终见顶后第一条已保存的比较，统计绝对误差中位数和实际跌幅落在预测值 ±10 个百分点内的比例。预测下跌用时通过当时保存的匹配 ID 还原。

```sql
WITH first_match AS (
    SELECT DISTINCT ON (c.id) m.*, c.fall_pct AS actual_fall_pct,
           c.hours_down AS actual_hours_down
    FROM library_cycles c
    JOIN library_cycle_matches m ON m.cycle_id = c.id AND m.hour > c.top_at
    WHERE c.status = 'complete' AND c.direction = 'up'
      AND m.similar_median_fall_pct IS NOT NULL
    ORDER BY c.id, m.hour
), errors AS (
    SELECT abs(f.actual_fall_pct - f.similar_median_fall_pct) AS fall_error,
           abs(f.actual_hours_down - predicted.hours_down) AS hours_error
    FROM first_match f
    CROSS JOIN LATERAL (
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY c.hours_down) AS hours_down
        FROM jsonb_to_recordset(f.matches) AS m(id bigint)
        JOIN library_cycles c ON c.id = m.id
    ) predicted
)
SELECT count(fall_error) AS comparable_cycles,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY fall_error) AS median_fall_error_points,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_error) AS median_hours_error,
       100.0 * count(*) FILTER (WHERE fall_error <= 10)
           / nullif(count(fall_error), 0) AS within_10_points_pct
FROM errors;
```

## 周期纸面观察（逼空中·禁空 / 火箭回落）

`backend/opportunities/cycle_watch.py` 运行两项纯纸面观察任务（绝不下单，不引用任何交易或模拟盘模块），由 M2 调度每分钟第 52 秒持事务咨询锁 `LOCK = 420225`（`SET LOCAL statement_timeout = '8s'`）执行。仅覆盖非 `unverified` 的上涨周期，排除 `BTC-USDT-SWAP` 与 `ETH-USDT-SWAP`。小时栏位 `h` 仅在 `h + 1h + 13m <= now` 时可用，避免任何前视偏差；当最新已发布小时与 `library_cycles` 水位未变化时跳过 `feature_hourly` 扫描，仅处理待成交与到期结算。

部署前应用 `scripts/migrate_cycle_watch.sql`、`scripts/migrate_cycle_watch_kind.sql`、`scripts/migrate_squeeze_types.sql`、`scripts/migrate_cycle_type_events.sql` 与 `scripts/migrate_paper_short.sql`（对应回滚脚本 `scripts/rollback_paper_short.sql`、`scripts/rollback_cycle_type_events.sql`、`scripts/rollback_squeeze_types.sql`、`scripts/rollback_cycle_watch_kind.sql`、`scripts/rollback_cycle_watch.sql`），维护三张表：

1. **逼空分型 S1/S2/S3 与空头拥挤（`cycle_watch_squeeze`，rule v3，2026-12-16 起，见 [RULES.md](RULES.md)）**：
   - 范围：当前仍为 `open`（`end_at IS NULL` 且 `trigger_at <= now`）的上涨周期，每分钟在已发布小时（`feature_hourly`，`hour <= latest_pub`）之上严格叠加未发布小时的分钟聚合（`market_features_1m`，`time >= latest_pub + 1h AND time <= now`，零重叠防重算），并与见顶红灯、交易台「距高点」共用 `backend/opportunities/reference_high.py` 的参照高点，按当前相对阶段互斥拆分为 `kind = 'pump'` 与 `kind = 'fall'`（唯一键 `(cycle_id, kind, on_at)`，每 `(cycle_id, kind)` 最多一条活跃记录）：
   - **高点附近（`kind = 'pump'`）**：满足 `floor_hour(now) - high_hour <= 3h` 或最新收盘价 `>= 0.85 × running_high`，且存在有限拉升期资金费率。严格基于 `[start_at, now]` 因果指标（`funding_sq` = 加权 `< -5 bps` 或单小时 `<= -10 bps`、`ls_start`/`ls_min`/`ls_now`、币本位 `oi_chg_pct`、`short_liq_usd > long_liq_usd`、`hours_up`、`rise_pct`），按 **`s2_rocket` → `s1_slow` → `s3_retail_long` → `NULL`** 优先级原地更新 `squeeze_type` 与 `metrics` JSONB（活跃期间类型演化直接原地更新，不刷屏开关行）：
     - **`s2_rocket`（逼空·火箭）**：`hours_up <= 6h` + `rise_pct >= +30%` + `short_liq > long_liq` + `oi_chg_pct < +15%` + 挤压确认（`funding_sq` 或 `ls_min < 1.0` 或 `ls_now < ls_start`）。
     - **`s1_slow`（逼空·慢(BICO型)）**：`hours_up > 6h` + `funding_sq` + `ls_min < 1.0` + `oi_chg_pct >= +30%` + `short_liq > long_liq`。
     - **`s3_retail_long`（负费率·散户偏多）**：`funding_sq` + `ls_min >= 1.0` 且非 `s2_rocket`（对照组，非散户逼空）。
     - **`NULL`（逼空中·禁空）**：满足 `funding_sq` 但不归入上述三类的保守防御行（不再产生部分标签 `S1?`）。
     - 满足 `funding_sq` 或 `s2_rocket` 且资金费有限时激活 `kind = 'pump'`，同时关闭同周期任何活跃 `fall` 记录。
   - **过顶回落（`kind = 'fall'`）**：`floor_hour(now) - high_hour > 3h` 且最新收盘价 `< 0.85 × running_high` 时关闭活跃 `pump` 记录，并评估描述性标签 `kind = 'fall'`（严格在 `(high_hour, floor_hour(now)]` 且高点后累计至少 30 个有效 `funding_minutes` 的加权资金费均值 `< -5 bps` → 「空头拥挤 · 禁追空」，`squeeze_type = NULL`；若同时满足 `T2` 条件则在 `metrics` JSONB 中附加 `"top_type": "t2_post_short"` 与顶后指标）。
   - 同步记录最新 `account_ls_last` 与 `basis_avg`（仅记录，不作为条件）。条件不满足或周期结束/放弃时写入 `off_at`。活跃标记在 `/desk` 交易台展示。`rocket_fade` 完全隔离，仅使用已发布小时（`hour <= latest_pub`）且 `blocked` 保持仅按已发布小时资金费 `< -5 bps` 判定。

2. **实时涨法与顶型事件日志（纸面，`cycle_type_events`，2026-12-16 起，见 [RULES.md](RULES.md)）**：
   - 在每分钟 `_scan_squeeze` 中同步评估开放上涨周期的完整涨法（`S1–S4`，其中 `s4_build` 为 `not funding_sq` + `oi_chg >= +15%` + `hours_up > 6h`，绝不写 `cycle_watch_squeeze` 也不改 `r1` 禁空；S5 记为 `NULL`；做多槽位仅消费 Tier 1 `s1_slow` 与早段未拥挤 Tier 2 `s4_build`（已涨 `< +50%` 且有效散户多空比 `< 1.2`），详见 [RULES.md](RULES.md)）与当前运行高点 `H`（小时 `h_H`）之后的暂定顶型（`T1 > T2 > T3 > T4`：爆空尖顶 `t1_blowoff`、空头拥挤·加仓 `t2_post_short`、高位平台 `t3_platform`、多头拥挤见顶 `t4_long_crowd`）。启动前 7 天小时均量 `vol_P0` 按 `(cycle_id, start_at)` 缓存在调度器 `state["vol_p0"]` 中，避免每分钟重复扫 7 天 `feature_hourly`。
   - **防抖唯一约束**：顶型受 `UNIQUE (cycle_id, kind, type, ref_high_at)` 约束（每个运行高点小时每种顶型最多一条，仅在出现真正新高后重置并按 `clear_reason = 'new_high'` 清除旧顶型；`t3_platform` 跌破 `0.90 × H` 按 `'broke'` 清除；周期关闭按 `'cycle_end'` 清除）；涨法受部分唯一索引 `UNIQUE (cycle_id, type) WHERE kind = 'rise'` 约束，避免反复刷屏。
   - **因果最终分钟回填**：`entry_bar_time = floor_minute(first_at) + 1m`，每分钟最多回填 `LIMIT 5` 条（复用 `SET LOCAL statement_timeout = '8s'`），仅读取 `is_final = TRUE` 的 `market_features_1m` 行且严格要求 `time > entry_bar_time`；按 `>= 95%` 覆盖率检验（不足或入场价超过 15m 缺失则记 `censored = TRUE`），记录 `entry_price`、`ret_24h`、`ret_72h`、`max_drop_24h`、`max_drop_72h` 与 `new_high_72h`（72h 内 `max(price_high) > ref_high`，用于衡量实时顶型误报率）。
   - **前瞻纸面做空日志（`short_*` 列，决策 27，复查 2027-01-25，绝不进槽位不下模拟单）**：仅覆盖部署后新增的 `t4_long_crowd`（主）与 `t2_post_short`（对照，迁移时历史行标 `short_exit_reason = 'pre_deploy'` 排除），独立于 72h `filled_at` 生命周期（部分索引 `WHERE short_filled_at IS NULL AND kind = 'top' AND type IN ('t4_long_crowd', 't2_post_short')`）。当 `floor_hour(entry_bar_time) + 49h 15m <= now` 时在 `SET LOCAL plan_cache_mode = force_custom_plan` 下按 `LIMIT 2`/tick 结算：复用 `entry_bar_time`/`entry_price`（若 `entry_price >= ref_high` 记 `skipped_entry_ge_high`）；**E1a** 在严格 `time > entry_bar_time` 的最终 1m 行上按 `stop = min(ref_high, entry × 1.20)`（触及 `price_high >= stop` 按止损价成交）或 `48h` 最终收盘平仓（无 TP），复用 `sum_short_funding()` 按 `00/08/16 UTC` 计资金费（做空收正费率）、扣 `0.30%` 费用，覆盖率 `< 95%` 记 `short_censored = TRUE`；同期山寨对照 `short_alt_net` 取 `feature_hourly` `+20% SL / 48h`（排除 BTC/ETH）；`t2_post_short` 另在小时栏位评估 **E1b** 逼空反抽离场（`short_e1b_net` / `short_e1b_reason`）。汇总通过 `GET /api/picks/paper-short` 在 `/picks`「纸面做空观察」卡片展示（`n < 30` 标 `样本不足`）。

3. **火箭回落（纸面，`cycle_watch_rocket`）**：
   - 仅实时写入：候选为近 8 天内触发、尚无记录的上涨周期；主锚点 `T = h + 1h` 沿用连续 3 个已收盘小时未创新高且 `T >= trigger_at + 1h` 的定义。仅当 `T + 16m <= now <= T + 30m` 时写入，部署或停机遗漏的锚点不回补。
   - 预登记入围条件：`base30 IS NOT NULL` 且 `running_high >= 1.3 × base30`，同时满足 `hours_up <= 3` 或 `rise_pct >= 50`。若锚点时 `funding_bps < -5`，标记 `blocked = true`（仍按同等规则成交与计分以便对照；UI 主统计仅计 `blocked = false`）。
   - 纸面成交：默认取 `fill_bar_time = T + 17m` 分钟收盘价（`fill_at = T + 18m`）；若暂缺则等待至 `T + 30m`，届时回退到 `[T+17m, T+30m]` 内首个有效分钟收盘并更新 `fill_bar_time` / `fill_at`，仍无则记 `no_fill`。成交瞬间用 `random.Random(f"rocket:{cycle_id}")` 冻结 10 个同期有有效收盘价的随机对照币（排除自身及 BTC/ETH）。
   - 预登记 1× 做空收益（双边成本 `0.30%`，路径严格取 `time > fill_bar_time`；`00:00/08:00/16:00 UTC` 资金费取 `[settle - 5m, settle]` 最新有效值，做空收取 `+funding_rate`，缺失计 0 并计数）：
     - `x1`：任一分钟 `price_high >= 1.20 × price` 止损（`-0.20 - 0.003 + funding`），否则在 `fill_at + 72h` 收盘平仓；
     - `x2`：`fill_at + 48h` 收盘平仓，收益下限 `-95%`（随机对照同样适用 `-95%` 下限）。
     - 按各出场区间独立检查 95% 分钟覆盖率，不足则该出场删失；两项均删失时行状态记为 `censored`。满 `fill_at + 72h + 5m` 后结算，每轮最多结算 2 条，合并一次分钟查询读取信号与对照币，绝不重算。

底层读取模块 `backend/opportunities/cycle_watch_read.py` 供 `/api/desk`（交易台与纸面统计）消费（原独立页面接口 `/api/opportunity-model/cycle-watch` 与 `/api/movers` 已下线，后台观察任务照常运行）。

## 因果案例锚点库与相似打分（`case_anchors` / `case_signals`，决策 38）

为避免事后「完整周期」画像的前视偏差，`backend/library/case_anchors.py` 在 `library_cycles`（非 `unverified`、排除 BTC/ETH 的上涨周期）之上维护两张因果表（迁移 `scripts/migrate_case_anchors.sql`，回滚 `scripts/rollback_case_anchors.sql`），由 M2 调度在每小时第 `18` 分钟（紧随 `cycle_library` 第 `16` 分钟）持事务咨询锁 `LOCK = 420228`（`SET LOCAL statement_timeout = '8s'`、`force_custom_plan`）运行：

- **因果锚点（`case_anchors`）**：
  - **做多锚点**：在 `trigger_at + {0, 6, 12, 24, 36, 48}h` 且收盘价 `>= 0.85 × running_high`、真实 `evaluate_squeeze_phase` 无顶型时生成（部分唯一索引 `(cycle_id, anchor_kind) WHERE side = 'long'`）。
  - **做空锚点（`drop95`）**：收盘价从 `> 0.95 × running_high` 首次跌至 `<= 0.95 × running_high` 时生成，每个 `(cycle_id, ref_high_at)` 至多一次（部分唯一索引 `(cycle_id, ref_high_at) WHERE side = 'short'`）；若后续再创新高并再次回落，旧的假顶锚点完整保留不删除。
  - **严格因果特征**：仅使用 `hour <= anchor_hour` 的 `feature_hourly` 计算 `rise`、`lhrs`、`oi_chg`（币本位 `oi_usd / close`）、`fund_bps`（24h 均值）、`ls`、`liq`（`log1p(sl) - log1p(ll)`），做空另含 `dd = close / ref_high - 1`。
  - **成熟门控与标注口径**：锚点仅在 `anchor_hour + 49h 15m <= now` 后进入可用池；线上小时任务按 `label_basis = '1m_live'` 复用 `slots.simulate_long_x2`（做多）与 `cycle_watch.score_paper_short_e1a`（做空）结算；一次性历史回填脚本 `scripts/backfill_case_anchors.py`（默认 dry-run，加 `--apply` 写入，起始 `2026-11-05`，`ON CONFLICT DO NOTHING` 幂等）按 `label_basis = 'hourly_backfill'` 结算，报告与 `/picks` 界面始终严格拆分两种口径。
- **锁定相似打分（`case_signals`）**：`k = 15`、同侧成熟池 `>= 30` 个不同周期、至少 `4` 个共有特征、特征百分位仅由成熟池计算、排除同周期及 72h 内同币种、每周期只取最近 1 个邻居；触发条件固定为 `win_share >= 0.60 AND mean_net > +1.0% AND mean_excess > 0`（严禁自动调参）。纯案例信号只做影子记录，绝不单独进槽；槽位联动仅用于 `T4` 做空双确认（`source = 'both'` 提权 / 否则标 `案例分歧` 不拦截）与做多提示（`案例支持` / `案例不支持` 不改优先级）。

## 交易台描述性提醒（已过顶 · 散户接盘 · 别碰）

`/desk` 在读取接口内实时计算单币提醒 `hint_avoid`（不新增数据表、迁移或后台任务，不写入信号流，绝不下单），同时满足以下四项条件时触发：

1. 排除主流币 `BTC-USDT-SWAP` 与 `ETH-USDT-SWAP`；
2. 见顶红灯最新状态为 `past_top`（距 `updated_at` 不超过 5 分钟）；
3. 最新分钟资金费率 `funding_rate <= -0.0010`（`<= -0.10%`）；
4. 最新有效散户多空比 `account_ls_ratio >= 1.2`（`account_ls_status = 'VALID'`）。

- **界面展示**：顶栏统计「别碰」计数；全市场星图优先级为 `红灯亮 > 见顶形态(T1–T4, 非别碰) > 逼空中(S1/S2/S3) > 别碰 > 空头拥挤 > 见顶观察 > 拉升中 > 其他`（`S4` 不占星图颜色），默认选中优先级保持 `红灯亮 > 逼空中 > 别碰 > 空头拥挤 > 上涨模型 > 星图`，悬浮提示列出该币活跃标签；选中面板严格单徽章（`别碰 > 见顶形态 T1–T4 > 逼空 S1–S3/NULL > 空头拥挤 > S4 弱标签`），并将「已过顶 · 散户接盘 · 别碰」与「空头拥挤」合并为单条紫色提示框，不再叠加两张横幅。
- **统计依据（非预登记）**：2026-11 至 2026-12 共观察到 15 次事件（10 个币种），其中 12 次具备完整 72 小时路径，11/12 在 3 天后价格更低，72 小时涨跌幅中位数约 −13.2%，正资金费无法抵消跌幅。样本量小，仅作描述性提醒（别追空，也别抄底）。
- **复核日期**：约 **2026-12-31**（或新增约 20 条样本后），结合前瞻观察结果决定保留、调整或移除。
