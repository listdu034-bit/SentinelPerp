# 成交修复覆盖范围与大分钟（2026-11-06）

> 以下为成交修复的历史实验记录。文中 CI 和部署状态对应当时的记录。

本工作树未部署、未提交；未访问 `/root/SentinelPerp`、生产 Compose 项目或生产数据库。
先读 `WRITER_OVERLOAD.md` 和 `CVD_ROLLUP.md`。无全链路突发负载，无新虚拟环境或
缓存；复用 baseline-2026-11-04/.venv。所有 Python 测试、测量和 Docker 命令以
nice=15 运行。独立 `trade-reach-test`，DB 0.25 CPU / 512MiB，Redis 0.10 CPU /
128MiB，沿用已有镜像。绝对耗时包含同机竞争，不能视作生产 SLA。

## 行为与文件

- `backend/config/settings.py`、`.env.example`：默认回溯 72 小时，校验 `0 < hours < 168`，
  严格早于七天原始数据保留边界；续扫暂停 10 秒；启动小时扫描最短暂停 1 秒。
- `backend/collector/completeness.py`：扫描和 attempts 裁剪共享移动回溯边界；扫描不早于
  已有采集起点。用满预算或仍有可重试工作时短暂停，空扫描或仅遇到排除分钟时长暂停。
  扫描失败也长暂停，K 线周期不变。分页上限 1000；确定性超限立即排除，计入
  `trade_repair_page_limit_excluded` 并记录 symbol、分钟和页数，普通错误仍跨 sweep 最多三次。
  保留原有成交量精确校验、反压和 REST 优先级。
- REST 分页仅保留五字段 tuple，按 ID 去重且毫秒同时间戳按 ID 翻页；写入阶段转换为五个
  列数组，不构造十万个 Pydantic Trade，也不保留完整 OKX 字典。复用 `Positive` 的
  TypeAdapter 校验 price/quantity 严格大于零且有限，同时要求 side 为 buy/sell、ID 为
  非空字符串；整分钟通过校验后才开启包括采集起点读取在内的事务。生产只接收 Execution，
  REST 与测试通过同一个 `Execution.from_okx` 转换。一个分钟只需一个失效依赖
  事件，失效范围算法不变。1000 页含边界探测页，因此恰好十万行但尚未越过起点也会安全
  报超限，绝不将截断结果替换进数据库。
- `backend/storage/timescale_client.py`：写入与修复先持共享品种锁，再持互斥的品种/分钟锁；
  CVD 回填保留互斥品种锁。批量写入先按数值排序取得全部品种锁，再按数值排序取得全部
  分钟锁，hash 冲突也排序去重。原始替换、墓碑、rollup 重建与 invalidation 仍在同一事务。
- 回归：`tests/test_trade_reach.py`、`tests/test_completeness_integration.py`；
  复现：`scripts/overload/trade_reach_bench.py`；运行说明见 overload README。
  现有特征公式及特征 schema 未改动。其他 24h 设置属于特征启动恢复、API 窗口等，未改。

## 70,000 行真实数据库修复与并发批次

以下锁、内存和扫描性能数字来自 review 前的测量；review1 补字段校验后未重跑负载测量。

每轮新 symbol：先写一个聚合成交和 volume=70000 的 candle，REST 替身提供 70000 个
单笔执行（包含旧 ID），原有特征行使失效登记实际执行。测量从成功取得修复互斥锁至
事务提交；随后立刻发起两个品种的实时批次，其中一个与修复相同、时间是当前分钟。
批次时间包含其数据库处理与锁等待。两轮顺序执行，不与测试或其他基准同时运行。

| 版本 | 修复互斥锁至提交 | 并发实时混合批次 |
|---|---:|---:|
| HEAD 原版 | 7.032s | 7.106s |
| 修改后 | 8.233s | 0.656s |

原版超过约 3 秒，故实现分钟锁。修复 SQL 本身仍需数秒，改动解决的是跨分钟的实时阻塞，
没有声称加快大事务。两轮 raw 和 rollup 成交数均为 70000，失效登记均为 1；新集成测试
在修复锁内停顿，证明当前分钟混合批次能完成，同分钟迟到批次必须等待，提交后被墓碑
排除，且原有 backfill 互斥品种锁不能同时取得。既有精确 rollup、回滚、重叠回填和倒序
多品种并发回归继续覆盖事务正确性。修复同一历史分钟的迟到实时批次仍会等待；不同分钟
若同时登记同一品种 invalidation，也可能在该短行更新上串行。

## 内存

合成十万行分页达到上限：tracemalloc Python 峰值 **19.55MiB**，进程 RSS 高水位
**97.98MiB**。每页含额外无用字段，持久保留仅五字段。另以十万 compact executions
走真实 `repair_trade` 的列转换、Decimal 校验、依赖事件和绑定构造（SQL sink）测得
Python 峰值 **41.87MiB**，RSS **137.50MiB**。RSS 包含解释器、库和 tracemalloc 开销，
不是 collector 总内存预测；SQL sink 不测 libpq 编码内存。真实 70000 行数据库轮的 RSS
高水位：原版 **178.54MiB**、修改后 **101.72MiB**（此轮 REST 替身仍保留字典，较实际
compact 分页多占内存）。分页与列数组都有固定行数上界，不随积压时间增长。

最后另外以 **100000 个 compact executions** 替代 REST，完整执行真实数据库修复与
并发实时批次（未启用 tracemalloc）：RSS 高水位 **110.51MiB**，修复分钟锁至提交
**10.471 秒**、实时混合批次 **1.161 秒**。raw 和 rollup 均确认 100000 笔，失效登记 1。
该轮直接提供完整分钟以覆盖十万行列绑定/数据库编码的内存上界，不声称实际 REST
十万行能在 1000 页内完成起点探测。

## 启动扫描成本与节流

真实 hypertable、索引、NUMERIC 字段，289 symbols，200000 trades 均布一小时，堆按
symbol 交错；17340 根 candle，真实 `short_trade_minutes(...,201)` 查询。三轮顺序耗时
**4.019 / 1.353 / 1.883 秒**，中位 **1.883 秒/小时窗口**。这是生产约 800k 行/小时的
四分之一，按行数线性规划外推为 **16.076 / 5.412 / 7.532 秒**，中位约 **7.53 秒/查询**。
首轮冷缓存较慢；真实生产堆布局、缓存、计划可能不同，外推不是实测 800k。

72 小时的最近窗口加历史小时扫描约 71 次查询；以 72 个小时查询保守估算，中位外推
连续执行约 9 分钟数据库工作，不能无节流连续运行。现在每个完成的历史窗口在释放事务后
暂停 `max(TRADE_REPAIR_SCAN_PAUSE_SECONDS, 上次缺口查询耗时)`，约不超过 50% 的
查询 duty cycle；每轮查询之前继续 `wait_for_live`。若窗口留有工作，则由 10 秒续扫暂停
让出资源。`trade_gap_query_seconds` 报告最近查询耗时。没有修改生产数据库限额或参数。

## 速率、减速与发布

给定现场 200 分钟修复约需 300 秒，原版 300 秒后再扫约 1200 symbol-minutes/h；
现在 `200 * 3600 / (300 + 10)` 约 **2323 symbol-minutes/h**。289 品种一小时的 17340
缺口约需 **7.5 小时**，原来约 14.5 小时；这些仅按现场均值估计。大 BTC/ETH 分钟数百页，
共享五次/秒 REST pacer、其他 REST owner、扫描节流和 live 反压均会降低实际速率。

减速首选增大 `TRADE_REPAIR_CONTINUE_INTERVAL_SECONDS`（300 恢复原暂停），减少
`TRADE_REPAIR_MINUTES_PER_SWEEP` 或增大 `TRADE_REPAIR_SCAN_PAUSE_SECONDS`。
`TRADE_REPAIR_ENABLED=false` 完全关闭自动成交修复。`REPAIR_RECENT_INTERVAL_SECONDS`
也会影响 K 线修复，避免用它只调成交。配置改动只需 recreate collector 容器，
不需要 image build。修改环境后运行 `docker compose up -d --no-deps backend`；如需
显式重建容器可加 `--force-recreate`。

无新增迁移。生产只有一个 collector（backend）容器，Compose recreate 会先停止旧
容器（60 秒 stop grace），再启动新容器，不会混跑旧新锁协议。发布时先关闭成交修复，
用单容器替换整体更新 writer/repair，确认 live-only 的队列、延迟及 rollup 正确，再单独
开启成交修复，观察排除计数、实际修复率、反压和特征失效积压。**禁止另起第二个实时
writer/旧 collector**；如有容器外 writer，必须先停止并排空。CVD 若尚未部署，仍先遵循
CVD_ROLLUP.md 原有迁移与一致性验收顺序。回退时同样先关闭修复并整体替换 writer/repair；
回退 CVD 功能本身须遵守其 readiness 回退顺序。此处仅提供发布顺序，未执行生产操作。

运行 `scripts/backfill_cvd_rollup.py` 期间，**必须关闭成交修复**
（`TRADE_REPAIR_ENABLED=false`），并先等待在途修复事务结束。PostgreSQL 公平排队：
修复持有共享品种锁时，回填申请的互斥品种锁会排队，随后实时 writer 的共享锁也会排在
它后面；因此即使实时分钟不同，同品种所在的整个批次也可能被约 10 秒的大修复拖住。
从脚本启动到全部切片、重启续跑结束都保持修复关闭，脚本退出后再开启。已有并发正确性
测试不代表允许在生产同时运行这两个后台任务。

## 实际 OKX 与未验证项

仅一次尝试读取 BTC-USDT-SWAP 的 2026-11-05 15:30 UTC 分钟，计划请求间隔至少 550ms，
第一页即 HTTP 403，成功页 **0**、实际行数**未知**；未重试、未访问另一个分钟。
Review 1 确认该次拒绝与客户端请求头有关，普通 curl 从本机可返回 200；本轮遵照要求
没有再请求 OKX。

用户补充实测：从本机以约 **1.5 请求/秒**读取 **BTC-USDT-SWAP，2026-11-05
15:26 UTC** 分钟；它是当日 **14:00–16:12 UTC** 区间内 BTC candle 成交量最大的分钟。
共 **544 页、54309 行**，成交量合计 **370226.41**，与 candle volume **精确相等**。
因此 **1000 页上限足以覆盖该实测分钟**；这不代表所有分钟都能在上限内完成。
以上数据由用户提供，本轮未另行请求 OKX。

生产部署、生产端锁/扫描成本、真实十万行 HTTP 分页与
长期运行未验证。无全路径负载突发。

原始日志在 gitignored `data/trade-reach/`；最终测试与清理结果见下方。


## 首轮验证与清理（review 前）

真实独立 TimescaleDB + Redis：**313 passed、0 skipped**，188.90 秒。
`TEST_DATABASE_URL`、`TEST_M2_DATABASE_URL` 均指向一次性数据库，Redis 亦为独立服务。
首次全套遗漏 M2 专用变量导致 2 skipped，补齐后整套重跑；以上为 review 前结果。
`ruff check .`、`ruff format --check .`、`git diff --check` 全部通过。
测试及测量顺序执行，全部结束后仅对 `trade-reach-test` 执行 `down -v`，清除容器、
网络和匿名数据卷。HEAD 仍为 77cbd86；没有提交或部署。


## Review 1 修复

恢复 `Trade` 的字段约束：price/quantity 使用缓存的 `TypeAdapter(Positive)`，包含
`gt=0` 和 `allow_inf_nan=False`；side 限 buy/sell，trade_id 为非空字符串。整分钟验证
完成后才读取 collection floor、开启替换事务，坏行不会先开启数据库事务。未创建
十万个 Trade 模型。生产只接受 Execution，删除字典测试兼容分支；原有替身统一经过
`Execution.from_okx`。新增零/负数、错误 side、空 ID、NaN/sNaN、正负 Infinity
共 14 个坏行回归，断言没有打开事务、只计一次失败。

补充公平锁队列对 live 的影响，要求 CVD backfill 脚本期间关闭成交修复；更新单 collector
recreate（60 秒 grace、配置无需 image build）的部署说明，保留禁止第二个 writer 的约束。
未再请求 OKX；用户随后提供的实际分钟测量已填入上文。本轮没有重复负载测量或全链路突发。

Review1 最终验证：真实独立 TimescaleDB + Redis 上 **327 passed、0 skipped**，
200.05 秒；`ruff check .`、`ruff format --check .`、`git diff --check` 全部通过。
独立项目 `trade-reach-review1-test`，DB 0.25 CPU / 512MiB、Redis 0.10 CPU / 128MiB，
测试进程 nice=15，复用既有 venv。日志：`data/trade-reach/pytest-review1.log`。
测试后以该项目的 `down -v` 清理容器、网络和匿名数据卷；未操作生产、未提交。


## 后续：近期积压滑出窗口（fix/trade-repair-stranded，Review 2）

近期查询固定为 `end - 2h` 到 `end`，起点按 lookback 裁剪，保持最新分钟优先。
`undrained_since` 初始为 None，记录近期仍有 pending（overflow 或可重试失败）或用满
预算时最早的 recent_start。近期排空且标记早于当前 recent_start 时，只需回查从标记到
recent_start 这段曾未排空期间滑出窗口的区间，**不再上移 startup_cursor**。

新增一对初始为 None 的字段，保存唯一的待回查范围：

- 检测 escape 时，`escaped_cursor = recent_start`，
  `escaped_floor = min(原 escaped_floor 或 undrained_since, undrained_since)`。
  排空时无论是否 escape 都清空 undrained_since。
- 每轮先近期，再 escaped，最后 startup，共用默认 200 的总预算。escaped 从新到旧按
  最多一小时切片，起点为 `max(lower_bound, escaped_floor, escaped_cursor - 1h)`。
  仍有工作时保留当前范围到下一轮；片内排空才向下移动游标，沿用原有 scan pause。
- 到达 `max(lower_bound, escaped_floor)` 后同时清空两个字段。即使整个范围已过
  lookback/采集起点边界，也直接清空，不发零长度查询，不会陷入循环。
- startup_cursor 恢复单向向过去推进；其原有小时扫描不变。原有 SQL 的 trades/candles
  `time >= start AND time < end` 谓词不变。近期查询最多两小时，两种切片最多一小时。

回查成本现在与 **实际滑出区间长度**成比例，约每个逃逸小时一次查询，不保证其中真有
短分钟。十分钟 overflow 后只多一个十分钟查询，不扫描更老的干净小时；15:29 的情形
只检查它实际失去覆盖的那几小时。按已测 **5–20 秒/查询**的量级，保守规划为
`ceil(逃逸小时数) × 5–20 秒` 的累计查询工作，再加已有逐片暂停、REST 和 live 反压。
不足一小时的片可能更便宜；预算耗尽、失败重试或新范围合并可能重复切片，另计成本。
这是既有量级的估算，本轮没有数据库实测。

已逐项检查并用离线回归覆盖：

- **跨分钟排空**：所有模拟排空都推进时钟。预算 2、积压 3，十分钟后排空时恰好增加
  一个十分钟查询，startup_cursor 不变；单次可重试失败五分钟后成功也只多一个小查询。
- **14:38**：积压大于预算，14:38 滑出两小时后，先在 escaped 中修复，再处理更老
  startup 分钟；escaped 严格止于 escaped_floor，不继续扫更老干净小时。
- **异常**：已设置 undrained_since 后，近期查询抛异常不会清掉标记；下一轮推进时钟
  后仍可生成逃逸范围并修复。
- **escaped 内重试**：失败时保留 cursor/floor；第三次失败排除后切片可完成并清空范围，
  后续只有近期查询，不反复回查。近期内第三次失败也只导致一次小区间检查。
- **中途合并新 escape**：优先处理新近期突发。新的 escape 将 escaped_cursor 上移到
  新 recent_start，escaped_floor 保留较老最小值；允许重查部分片，两个 escape 之间
  的分钟不会漏掉，不突破预算，startup_cursor 不会被上移。
- **长范围和过期范围**：旧 floor 早于 lower_bound 时，切片仍止于 lower_bound；
  每次历史查询最多一小时。整个 range 过期时无额外查询且直接结束。
- **返回值**：仅有逃逸状态、扫描干净区间或只剩排除分钟不会制造 10 秒续扫。
  原有预算耗尽判断不变；恰好用满但实际已清空时仍可能先短暂停一次，下一轮只检查
  期间滑出的微小范围，随后长休眠，不会扫描整段历史或自行循环。
- **重启**：进程内的 undrained/escaped 状态丢失是安全的。新进程的 startup_cursor 从
  当前近期起点开始往过去扫描，在 lookback 内经过这些已滑出当前两小时的分钟；
  当前两小时仍由近期查询覆盖。attempts 也按现有设计重置。
- 保留空异常消息回退 `error=str(error) or type(error).__name__`，指标名不变。

没有修改修复写入、两级锁、pacing、反压或设置。本轮仅运行 nice=15 离线测试及检查，
未启动容器、未进行数据库或 OKX 实跑、未操作生产、未提交。数据库验证等待用户授权。


Review2 验证：捕获 Review1 版本动态加载后，十分钟 overflow 和单次失败后成功两项
新回归均失败（**2 failed**）；修复后 stranded 与既有 trade_reach 离线测试合计
**42 passed**。清除所有测试数据库/Redis 环境变量后，完整离线 pytest
**299 passed、39 skipped**，70.64 秒；39 项集成测试按限制未运行。
`ruff check .`、`ruff format --check .`、`git diff --check` 全部通过，测试和 Ruff
均以 nice=15 执行。日志在 gitignored
`data/trade-stranded/{review2-regression,offline-review2}.log`。未提交。

## stranded 数据库验证（US session 结束后获准）

没有再改动已通过 Review2 的实现或测试设计。使用独立 Compose 项目
`trade-stranded-db-test`，实际 inspect 确认 DB **0.25 CPU / 512MiB**、Redis
**0.10 CPU / 128MiB**。复用 baseline-2026-11-04/.venv，测试和测量均 nice=15，
顺序执行；没有 OKX 请求、生产操作、新 venv 或 `/tmp` 缓存。

完整 pytest 设置三个测试连接变量指向一次性服务，结果 **338 passed、0 skipped**，
210.52 秒。`ruff check .`、`ruff format --check .`、`git diff --check` 全部通过。

仅一次成对测量：在同一一次性数据库中分批、带暂停生成 **120000 笔成交 / 32 symbols /
48 小时 / 两个日分块**，以及 **92160 根 minute candles** 和对应 rollup。ANALYZE 后，
复用 `short_trade_minutes` 原查询和正常绑定（LIMIT 201），直接加上
`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`；10 分钟和 1 小时窗口各执行一次。
预载 collection floors，未强制索引或修改规划器参数。复现脚本为
`scripts/overload/trade_stranded_plan.py`，操作约束见 overload README。

- **10 分钟**（2026-11-05 00:10–00:20 UTC）：trades 的
  `_hyper_1_23_chunk_trades_time_idx` **Index Scan** 读取 **417 行**；candles 的
  `_hyper_2_25_chunk_idx_candles_symbol_time` **Index Scan** 每次 10 行、32 loops。
- **1 小时**（2026-11-05 00:00–01:00 UTC）：同样两个 **Index Scan**，成交读取
  **2500 行**；candles 每次 60 行、32 loops。两份计划的这两个 Index Cond 都明确包含
  `time >= 窗口起点 AND time < 窗口终点`，只访问对应日分块，无 trades/candles Seq Scan。

两次执行耗时分别 **5.539ms / 32.396ms**；成交扫描节点 shared hit/read blocks
分别 **8/3、39/10**。这是每小时约 2500 笔的合成数据，用来验证时间范围进入索引条件，
不是生产约 800k 笔/小时的延迟预测。本轮未验证生产规模执行计划、生产查询耗时、
真实 OKX 或部署效果。

测试与测量命令的 EXIT trap 已执行本项目 `down -v`；容器、网络和匿名数据卷清理完毕，
再次按项目 label 检查无残留容器。pytest 与测量进程均退出 0，未提交。
日志在 gitignored `data/trade-stranded/`：`db-pytest.log`、`db-plan.jsonl`、
`db-plan.stderr`（空）、`db-cleanup.log`。
