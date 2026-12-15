# 周期特征库

`/library` 按见顶时间倒序列出完整的上涨、见顶、下跌周期。每篇文档包含小时行情、五阶段数据表和 AI 复盘。异动行及详情用事件第一次触发的时间关联同一合约的上涨周期。触发落在起涨至见顶小时的范围内时，显示「上涨中」「下跌中」或「已入库」。「已入库」链接到周期文档。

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

`GET /library/cycles` 的每条记录和周期详情都返回 `type`。列表可用 `?type=squeeze` 等值与币种搜索组合，分页总数按两项共同筛选。

`GET /library/cycles/stats` 以全部完整上涨周期为样本，返回涨跌幅和用时的中位数、跌回起涨价的比例，以及按涨幅（低于 50%、50% 至不足 100%、100% 以上）和类型的分组。比例单位为百分比，无样本时的中位数和比例为 `null`。响应还包含正在跟踪、其中见顶超过 72 小时、已放弃的周期数及统计时间。统计查询为只读，设有 5 秒语句超时。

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
