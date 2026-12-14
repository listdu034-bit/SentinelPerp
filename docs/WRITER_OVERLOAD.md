# 写入过载修复与验收（2026-11-05）

> 以下为写入过载的历史验收记录。文中 CI 和部署状态对应当时的记录。

本工作树未提交，未修改生产目录或生产 Compose 项目，未输出 `.env`。
开始时间为 14:53:34 UTC，测试栈于 15:03:43 UTC 启动，满足前十分钟不启动 Docker。
测试只使用独立项目 `writer-overload-test`，TimescaleDB 上限 512MiB / 0.5 CPU，
Redis 上限 128MiB / 0.15 CPU；使用已有镜像，无 OKX 网络流量。

## 已测量的原因

SQL 微基准（289 个 symbol，同一小型数据库；吞吐包含模型构建）：

| 版本 | 批次 | 及时数据，行/秒 | 迟到数据，行/秒 |
|---|---:|---:|---:|
| 原版 | 100 | 2572 | 1229 |
| 原版 | 1000 | 4202 | 2856 |
| 修复版 | 100 | 2703 | 2143 |
| 修复版 | 1000 | 3774 | 2949 |

迟到登记的额外工作确实存在：原版 100 行批次的迟到吞吐比及时数据低 52%。
相同批次下，集合式登记将迟到吞吐提高 74%；改用 1000 行又提高约 38%。
原版大批次仍执行每 symbol 一次的登记查询；修复后每个批次至多执行一次集合 SQL。
例如在此 SQL 基准输入 1800 行/秒时，原版及时态有约 772 行/秒余量，
迟到态却净积压约 571 行/秒；这支持跨过迟到阈值后吞吐下降、积压继续增长的反馈机制。
这仍是基于实测服务率的推断，不能单独证明生产存在严格的双稳态。

| 修复规模 | 原版持锁 | 修复版持锁 | 改善 |
|---|---:|---:|---:|
| 2,000 行 | 979ms | 151ms | 6.5 倍 |
| 20,000 行 | 8898ms | 1207ms | 7.4 倍 |

REST 仍在锁外执行。删除、集合插入、修复墓碑合为一个数据修改 CTE，
仅 9 个绑定参数；相同 ID 的旧行替换已在真实数据库验证。
20,000 行依然有约 1.2 秒数据库工作，因此仍需高水位暂停修复，不能只靠加速 SQL。

## 内存机制

cryptofeed 的默认端点将 `max_queue`、`max_size` 都设为 `None`。
阻塞消费的本机 WebSocket 实验中，旧版 12 秒缓存 22,199 个 8KiB 帧，
RSS 从 42MiB（第 1 秒）增长到 218.7MiB；限制后 RSS 稳定为 25.4MiB、13 帧。
`max_queue=4` 是流控水位，单次 transport read 可超出该帧数，不能解释成绝对四帧。

两个实际 OKX 端点均设置 `max_queue=4`、`max_size=1MiB`，将压力传回 TCP。
原有准入信号量限制为 10,000 个任务；持久化 future、去重 pending、发布顺序 future
受该信号量约束。数据库队列上限 10,000；本地 committed 去重缓存上限 10,000；
交易发布队列、latest 缓存也各有 10,000 的上限，发布在后台分批并有超时。
因此修复网络缓冲后，积压不再产生随时间无限增长的 Python 消息列表。
这些上限基于默认配置；不能把单个连接的内存实测直接视为全量订阅的精确 RSS 预测。

## 实现与发布

- `backend/features/invalidation.py`：三组数组绑定、按 symbol 聚合并合并失效范围；保持在源数据事务内。
- `backend/collector/completeness.py`：REST 分页、扫描及写入前检查反压；分钟替换使用一个 SQL。
- `backend/storage/timescale_client.py`：队列达到 50% 暂停历史任务，降到 20% 恢复，使用滞回防抖。
- `backend/collector/cryptofeed_wrapper.py`：限制网络接收缓冲，在 `collector_status.write_backpressure` 报告暂停、次数、队列深度及容量。
- `backend/config/settings.py`、`.env.example`：默认批次 1000，增加高低水位配置。源数据 SQL 仍按最多 1000 行且不超过 32767 个绑定参数分块；失效登记仅 3 个数组参数。
- 测试与 `scripts/overload/`：事务回滚、集合登记、20,000 行修复、暂停/恢复、低流量 flush deadline、参数边界及可重复回放。

不需要新数据库迁移。Review 1 后部署顺序调整为：新代码先显式关闭
`TRADE_REPAIR_ENABLED`、`CANDLE_REPAIR_ENABLED`、`MARK_INDEX_ENABLED` 和
`CANDLE_BACKFILL_ENABLED`，验证 live-only。真实 `.env` 的 `BATCH_SIZE` 会覆盖
代码默认 1000；已有 100 不会自动改变。先保留明确的基线值，若需改为 1000，
单独发布测量，不与恢复某个后台功能混在一次发布中。
随后每次发布只恢复一项：mark/index、近期 candle repair、trade repair、最后
七天 backfill。每一步观察队列/pending、延迟、内存、失效积压和最终特征一致性，
只通过该项的开关回退。仅重建 collector，盘口不换进程、不改 REST；本任务未部署。
完整开关语义与状态字段见 `docs/COLLECTOR_LATENCY.md`。

## 验证与数据位置

`pytest`：266 passed、0 skipped；真实一次性 TimescaleDB + Redis，105.22 秒。
`ruff check`、`ruff format --check`、`git diff --check` 均通过。
原始数据在 gitignored 的 `data/writer-overload/` 下，复现命令见
[`scripts/overload/README.md`](../scripts/overload/README.md)。

最终一致性查询（只检查本次合成回放范围；实际脚本使用本轮 symbol 数组作精确范围）：

```sql
SELECT count(*) AS mismatches
FROM market_features_1m f
LEFT JOIN LATERAL (
    SELECT coalesce(sum(t.trade_count), 0) AS base_trade_count
    FROM trades t
    WHERE t.symbol = f.symbol
      AND t.time >= f.time
      AND t.time < f.time + interval '1 minute'
) base ON true
WHERE f.is_final
  AND f.symbol = ANY($1::text[])
  AND f.trade_count IS DISTINCT FROM base.base_trade_count;
```

脚本另断言最终行数等于 289、32 次修复完成、失效积压清空，再断言上述差异为零，
避免空结果、模型校验失败或修复被采集起点挡住造成假阳性。
首轮含小写合成 symbol 的诊断日志单独保留，不计入最终验收对照。

## 三分钟突发的有效对照

289 个 symbol，每秒 1200 行持续 180 秒，随后每秒 400 行持续 30 秒，
合计 228,000 笔交易；均存在特征失效积压，并完成 32 次 2000 行的分钟修复。
通过本机 WebSocket 输入，保留源发送时的 receipt 时间，计入网络缓冲滞留。

| 指标 | 原版 | 修复版 |
|---|---:|---:|
| 突发阶段实际写入均值 | 519 行/秒 | 1179 行/秒（受 1200 输入限制） |
| 最大数据库队列 | 9900 | 2482 |
| 最大准入任务数 | 10000 | 4243 |
| 提交延迟 p99 的采样峰值 | 242.09 秒 | 3.70 秒 |
| 突发结束到全部排空 | 261.73 秒 | 30.89 秒 |
| 正常尾流中提交延迟全部回到 2 秒内 | 30 秒尾流内未观察到 | 4.78 秒 |
| 回放进程 RSS 高水位 | 240.11MiB | 195.79MiB |
| 最终特征行数 / 成交数不一致 | 289 / 0 | 289 / 0 |
| 修复完成 / 失败 | 32 / 0 | 32 / 0 |
| Redis 发布丢弃 | 0 | 0 |

两轮均没有重启 collector 回放进程。修复版的全部排空时间含固定 30 秒正常尾流；
旧版在尾流结束时仍有积压，因此不能将排空时间偷换为活跃新消息的延迟恢复时间。
原版 book 工作约占墙钟 34.6%，修复版约 23.6%；生成器按 CPU 时间片执行真实
`OKX._book`，并非固定的真实盘口帧到达率，所以这些结果不能直接外推生产盘口容量。

健康回放中，发布队列峰值从 200 到 1000，Redis 批处理任务峰值从 2 到 4，
待分批 Redis future 峰值从 159 到 1120；去重 committed 缓存仍封顶 10000。
没有证据需要修改实时发布或 Redis 去重实现，因此二者保持原逻辑。

测试栈最初 Redis 容器上限 64MiB，原版有效对照正常结束；后续曾因 allocator/
管道工作内存余量不足被 OOM 杀死。该故障轮单独保留，不计入正常对照。
测试 Redis 调至 128MiB 后重跑修复版，缓存 maxmemory 40MiB 与 CPU 配额未变，
发布和去重均零故障。生产 Redis 配置及实现没有修改。

## 满队列、恢复与剩余余量

另做了初次 dequeue 人为停顿的过载实验，真实队列达到 10,000，准入任务与
去重 pending 同为 10,000。长时内存样本在第 8.6–177.9 秒保持满队列，
RSS 仅从 208.33 到 208.71MiB。此轮恢复时发现本机客户端误用默认 ping 超时，
因此其恢复结果不计入验收，只作为内存诊断；真实 OKX 端点的 ping_timeout 本来就是 None。
复现脚本已直接复用真实端点选项，并用终止消息等待客户端消费完毕后关闭连接，
避免测试服务器的关闭超时截断有界缓冲。

修正后的独立满载恢复轮：第 6.8–57.0 秒队列保持 10,000，RSS 恒为 216.91MiB；
全轮 RSS 峰值 221.59MiB。反压期间修复完成数停在 1，解除阻塞后自动恢复并完成
32 次，暂停次数 1、最终 paused=false、queue_size=0；最终 289 行特征零差异。
没有重启回放进程，Redis 去重及发布零故障。早先长轮另观察到暂停时 10 次修复
完成数保持不变。低流量 flush deadline 的独立测试也通过；凑批截止时间未被改动。

在数据库队列持续高于 4000、历史修复暂停的窗口里，带合成盘口负载的服务率约
956 行/秒（第 65–90 秒），无盘口为 1276 行/秒（另一轮第 10–30 秒），去掉盘口
提升约 33%。无盘口轮也完成 32 次修复、289 行最终特征零差异，并自动恢复。
因此按常态 400 行/秒保守计算，满载状态约有 **556 行/秒余量，总容量约 2.4 倍常态**。
健康状态另已验证能承受 1200 行/秒的三分钟突发，但不能把该结果解释为在 10,000
个准入任务始终占满时仍能持续处理 1200 行/秒；深积压下事件循环开销更高。

盘口仍限制更高突发，且并非唯一瓶颈：无盘口的完整管道也低于纯 SQL 微基准。
本任务没有迁移盘口进程或改为 REST。上述余量只对这一 CPU/内存受限的小栈与
合成 20 档更新有效；生产的完整 JSON 解码、全量订阅、极端帧大小和真实 book
到达率未验证，不能把这里的容量或 RSS 直接承诺给生产。

清理前再次以真实 SQL 检查四个有效轮次，共 **1156 行最终特征，0 行成交数差异**。
调整一次性 Redis 容器上限后，两个真实 Redis 集成测试补跑成功（2 passed，1.46 秒）。
一次性 Compose 项目及匿名数据卷已移除，原始 JSONL、测试日志和最终 SQL 验证结果
保存在 `data/writer-overload/`，无代码提交。

## Writer review 1：独立开关、反压与 pong（本轮新增）

三个新开关全部默认 true，仅控制自动 owner：`TRADE_REPAIR_ENABLED`、
`CANDLE_REPAIR_ENABLED`、`MARK_INDEX_ENABLED`；原有 `CANDLE_BACKFILL_ENABLED`
继续独立控制旧窗口扫描。四项全关时不创建完整性后台任务，避免已禁用任务提前
完成触发 collector 的 FIRST_COMPLETED 退出。近期修复关闭时，历史扫描仍只扫
原来的旧窗口，不接管近两小时。状态位在 `collector_status.completeness_enabled`。

本轮三项测量均不连接 OKX，不运行高 CPU 盘口回放：

1. **反压漏判复现**：使用真实 wrapper、去重 pending、数据库 writer/future，
   以轻量内存 sink 代替数据库 SQL，并在每 100 个任务间休眠 20ms。
   去重准入阻塞时 queue=0、pending_writes=10000、dedup.pending=10000、已提交=0；
   提交后阻塞时 queue=0、pending_writes=10000、dedup.pending=10000、已提交=10000。
   原来只看 queue 的水位在两处都为 0，均漏判。现在采用 max(queue,pending_writes)，
   两阶段都 paused=true；解除阻塞后 queue/pending/dedup 全为 0，paused=false。
   不求和，避免把同一工作重复计算。原来 50% 暂停、20% 恢复的滞回保留。
2. **40 秒停读与本地超时**：本机 WebSocket、4KiB 帧、有限发送速率，复用真实端点
   的 max_queue=4、max_size=1MiB、ping_interval=10s、ping_timeout=None。
   缓冲为 5 帧；实际配置保持连接，pong 延迟 39.08s，684 帧全部消费。
   将客户端超时改为 20s（关闭宽限为 1s）的对照在 31.01s 关闭，1011 ping timeout。
   因此 max_queue 的确可延迟控制帧，停读超过本地超时可造成重连和缺口；当前本地
   ping_timeout=None 消除了这个特定的本地截止，但不消除对端限制。
3. **对端截止与可确认的边界**：客户端继续用 ping_timeout=None，仅模拟对端设为
   20s 超时，对端在 31.01s 关闭；由于本地停读，客户端直到约 40.04s 恢复读取才发现。
   这证明对端策略仍能断开有界缓冲连接，不能证明 OKX 使用这个策略。未向实际 OKX
   施加持续反压，无法确认它会保持多久、会不会主动断开或出现数据缺口。

补充进程验证：实际 collector 生命周期、真实 wrapper 与清算 owner，外部 I/O 用
本地替身；四项全关时完整性 REST=0、完整性数据库/锁访问=0，实时交易提交=1、
品种发现=1、清算 REST=1。环境解析和 16 种 owner 组合分别覆盖每项开关的独立性。

部署顺序以 `docs/COLLECTOR_LATENCY.md` 的独立开关流程为准：新代码先四项全关，
保留明确的批次基线，然后每次发布只恢复一项并测量。真实 `.env` 的 BATCH_SIZE
覆盖代码默认；改批次也应作为独立测量步骤。本轮没有部署、提交或触碰生产。

`__pycache__/` 已受现有全局 ignore 规则覆盖；确认 scripts/overload 下没有已跟踪
的 pyc 文件。新复现脚本为 review_pressure.py、review_socket.py；原始结果仍在
`data/writer-overload/`，低 CPU 集成测试用 compose.review.yml 将 DB/Redis 配额
分别降为 0.25 / 0.10 核，测试进程以 nice=15 运行。

回查上轮真实 SQL/Redis 故障诊断回放（不作为正常吞吐基准）：第 62.7 秒，queue=2000、
pending_writes=10000、dedup.pending=10000，旧闸门实际报告 paused=false。
这补充确认 queue-only 信号确实会漏判；本轮两个 queue=0 的可控复现则分别定位
到了去重准入及提交后阶段，不依赖再次制造 Redis 故障。

本轮最终检查：真实一次性 TimescaleDB + Redis 上 **289 passed、0 skipped**，
114.80 秒；ruff check、ruff format --check、git diff --check 全部通过。
测试栈容器、网络及临时数据已清理；未提交代码，未操作生产。
