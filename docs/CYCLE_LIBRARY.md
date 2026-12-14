# 周期特征库

周期特征库从 `feature_hourly` 自动提取上涨和下跌周期。API 的 M2 调度器在每小时第 16 分运行 `backend/library/cycles.py`。检测器按时序读取实际存在的小时，基线为过去 30×24 小时至少 600 个有效收盘价的均值。

## 旧案例链接

自 2026-12-14 起，`/library/cases`、`/library/cases/new` 和 `/library/new` 跳转至 `/library`。旧案例详情链接 `/library/cases/:id` 和 `/library/:uuid` 通过 `GET /api/library/cycles/by-case/{case_id}` 查找已关联的周期。接口返回 `{"id": <周期 ID>}` 时打开周期详情，返回 404 时打开周期列表。异动页的「查看周期」按币种筛选上涨周期。

## 双向规则

| 方向 | 触发条件（由未达到跨至达到任一阈值） | 起点与极值 |
| --- | --- | --- |
| `up` | 收盘达到基线的 1.3 倍，或此前 24 小时最低价的 1.2 倍 | 以前 24 小时最低价为起点，追踪最高价 |
| `down` | 收盘降至基线的 0.7 倍，或此前 24 小时最高价的 0.8 倍 | 以前 24 小时最高价为起点，追踪最低价 |

同合约同方向最多有一个进行中周期。从起点到极值不超过 24 小时为 `fast`，超过为 `multi`。小时收盘回吐至少 90% 的起点至极值位移时以 `retrace` 结束，距极值 7 天未更新时以 `stale` 结束。收盘触发和小时高低点各有自己的用途。

## 分段和画像

- `pre` 为起点前 24 小时。上涨用 `rise1`、`rise2`、`top`，下跌用 `drop1`、`drop2`、`bottom`。极值前最后最多一小时为顶或底，其余按起点与极值的中点分段，短周期的第一段可为空。
- `after` 是极值后最多一小时。`fall` 或 `rebound` 是从极值到周期结束或当前数据截止的尾段，包含 `after`。
- 分段保存覆盖分钟数、价格及 OI 变化、买卖额比、每分钟成交额及相对 `pre` 的倍数、资金费、散户及大户多空比、OBI、长短方向强平额、基差及 BTC/ETH 价格变化。没有有效分母或观测时保留空值。
- 画像在快照窗口内从 `library_cycle_minutes` 读取周期合约的分钟数据，从 `library_reference_minutes` 读取 BTC/ETH 分钟数据。BTC/ETH 自身周期的分钟也从共享表读取。对超出快照的长尾段，使用 `feature_hourly` 中完整且与快照不重叠的小时桶。
- 每段的 `snapshot_minutes` 和 `hourly_minutes` 分别记录两种来源覆盖的分钟数，`minutes` 是两者之和。小时归档没有买卖额明细，`buy_sell_ratio` 仅使用快照分钟，`buy_sell_ratio_source` 为 `snapshot_minutes`。

## 永久存储与回填

| 表 | 内容 |
| --- | --- |
| `library_cycles` | 双向周期、来源、状态、画像及快照水位 |
| `library_cycle_minutes` | 从起点前 24 小时起的自身 final 分钟快照，最多复制至极值后 48 小时，受结束和数据水位限制 |
| `library_reference_minutes` | BTC/ETH 的 final 分钟按合约与时间共享去重，按周期快照窗口复制。BTC/ETH 自身的周期也使用共享表 |
| `library_cycle_legacy_cases` | 周期与旧案例的关联 |

这些表无自动过期策略。分钟快照的尾段最多延伸至极值后 48 小时，画像可通过小时归档覆盖更长的周期。小时任务按各周期已复制的快照水位追加 final 分钟，常规增量在最近约 2 小时内按合约批量复制。新周期、漏跑或极值推远快照上限时，按需补复制较早的分钟。复制后从库内快照和小时归档重算画像。

先应用 `scripts/migrate_cycle_library.sql`，并确认小时归档具备所需历史。用已配置数据库连接的应用环境执行回填，默认输出计划和估算，经核对后加 `--apply`：

```sh
python -m backend.library.cycles_backfill
python -m backend.library.cycles_backfill --apply
```

回填扫描小时历史并匹配或采纳旧案例。应用时只读取所需快照窗口内的原始分钟，先复制快照，再从库内快照和小时归档计算画像。每批最多处理 25 个周期，单独持有小时任务共用的事务锁，批次提交后释放。如果中断，重新运行同一条 `--apply` 命令即可继续，已提交的批次会保留，周期和快照不会重复插入。接口用 `minutes_missing` 标识周期合约的分钟快照缺失。

## API 与后续

接口需登录，响应使用私有缓存，最长 60 秒。旧 [案例特征库](CASE_LIBRARY.md) 继续承载人工案例、异动案例、AI 分析和共识。新页面接入后再退役旧流程。

| GET | 返回 |
| --- | --- |
| `/api/library/cycles` | 周期及画像摘要，可按 `direction`、`kind`、`status` 筛选，`limit` 默认 50、范围 1–200，`offset` 默认 0 |
| `/api/library/cycles/summary` | 有画像周期数和各分段的中位数及比较统计，可按 `direction`、`kind` 筛选 |
| `/api/library/cycles/{cycle_id}` | 完整画像、分段时间与小时序列，未找到返回 404 |
