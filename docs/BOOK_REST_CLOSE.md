# 分钟收盘前的 REST 盘口（preclose）

当前实现已部署：收盘前REST采样96d24da，Collector当前为a022fe7（2026-11-10，架构审查生产观测）。live2 的收盘后方案曾通过技术验收，但会把收盘后的状态标成前一分钟，
用于预测/回测会产生 look-ahead，现已被本方案取代。本文末尾保留的旧验收仅是历史，
不代表当前调度规则。生产观测（2026-11-10，架构审查）：a022fe7部署后19小时盘口行丢失率0.03%，不代表零缺口或最终特征验收通过。

## 时间与接受规则

每个 UTC 收盘 C：冷阶段在 C−24秒唤醒；非热集合品种按近期成交额从低到高采样，
让较活跃者更靠近收盘。热阶段在固定 C−2.5秒开始，BTC、ETH（若活跃）最先，
其后按排名补齐20个；未完成的冷请求在热请求派发后继续。冷热集合和活跃品种在每轮
开始固定，排名/品种变化从下一轮生效，不在同一分钟重复或跨阶段搬动。

常量集中在 book_rest.py。OKX官方文档 Get order book（用户2026-11-07核实，
[来源](https://www.okx.com/docs-v5/en/)）：**40请求/2秒，按IP限速**，50011为限流响应。
原51ms只有39/2秒、97.5%额度，且授予预算后HTTP协程晚运行可产生37ms实际间隔。
现在 REQUEST_INTERVAL=1/15（约66.7ms），名义30次/2s，保留相对40/2s的余量。
下一槽位从上一个计划槽位 + interval 推进，不再从实际醒来/消费时刻重新加间隔，
避免每轮事件循环迟到累积成73–121ms的请求间隔。

短暂迟到允许追赶，但最多保留 min(0.2秒, 3×interval) 的欠账；超过该界限时
计划直接重定锚到当前时间，不偿还长停顿欠账。0.5s/3s停顿后从15/s重新开始。
实际发送门另保存最多32个时间戳：任意含端点的滚动2s窗口内最多32次，包括
hedge；满额等最旧发送离开窗口，额外1ms边界余量避免浮点/调用边界误差。
预约不记入滚动发送计数，避免同一请求被预约与消费重复扣减。
RestClient 在无await的HTTP入口确认发送时戳；许可后若发生同步停顿，记录移到
真实入口，并重新检查C。超过0.2s的入口迟到会丢弃旧欠账，避免误记早发或补发。

BookPacer.reserve() 只预约；HTTP调用经 acquire() 消费该task自己的 prepaid
票据、重新检查 cooldown、滚动窗口和 C 截止。无票据的直接 acquire 同样受
实际发送门限制。从最终门到HTTP调用没有await；过期票据仍记not_reached，
不会越过C发送。hedge 显式清除继承票据，再单独 reserve/consume，不复用原票据。

backoff()及cooldown_until不变。观察到新cooldown后，两个计划均至少从冷却结束
重新开始，冷却前的欠账不回补；发送窗口历史不清空，即使短冷却也不能绕过32上限。
books-full 同一个类使用1.1s间隔及同样的0.2s上限；普通books和full分别独立预算。
BOOK_HEDGE_ENABLED 当前默认false（settings和.env.example），生产已部署pacer且hedge关闭；
开启hedge是后续独立步骤；部署时需确认已有.env未显式覆盖为true。保持24s/2.5s、HOT_COUNT=20、每阶段MAX_IN_FLIGHT=16、
C+5 drain及15s timeout不变，修复/蜡烛的5/s预算不变。

269个冷请求的名义启动跨度约17.87s；若289个连续冷请求则约19.2s，含首槽预算
约19.3s。真实冷阶段结束还包含最后响应时间。热阶段仍固定C−2.5s，20次启动
约1.3s，末次约C−1.2s。测试在生产24s/2.5s常量下注入每轮15ms阻塞，
修复版off/on均289行；旧413e398仅195/194。录制重放与滚动窗口证据见
`data/book-pacer-drift/REPORT.md`。

调度器先等预约预算，再按当时阶段选择品种，RestClient 经实际发送门消费该次预约，不把冷请求排在
限速器里挡住热阶段。实际请求协程在调用HTTP前再次检查 time<close；到C不再派发
新请求或重试。每个失败品种最多重试一次，而且只能在C前派发，热重试优先于剩余冷请求。
只允许已经在途的响应排空到C+5秒，随后取消；正常结束远早于下一轮C+36秒唤醒，无重叠。

接受的每行保持 time=C−1微秒，book_timestamp 保存真实OKX ts，receipt_timestamp
保存实际接收时间，最多20档，沿用现有校验和writer。**book_timestamp>C一律拒绝**，
计为after_close；有限但较旧的ts仍接纳并保留真实年龄，rows_before_close统计严格早于C
的接纳行。即便响应在C后到达，只要在5秒排空内且ts<=C，仍可接纳。
**标在一分钟内的新盘口行绝不包含该分钟收盘后的状态。** 不重标分钟、不搬用旧盘口，
失败不造行、不填0、不回退；每品种每分钟至多一行。

HTTP429/OKX50011继续使专用预算至少冷却2秒。产品中该冷却作用于冷、热及重试所有book请求，已预约但尚未发送的任务也不能跳过。每品种仍至多重试一次，无重试风暴；若冷却超出收盘，未发送任务记not_reached，已发失败记failures，不越界补抓。rate_limits累加在book_rest状态中。验收脚本遵守
用户更严格的规则，见到限流/IP限制立即停止整个独立栈。

## 启动、排名和错过唤醒

第一轮取启动后的下一个UTC收盘；若启动已进入C−24到C之间，则立即加入该轮，
只做剩余时间允许的工作，而非等下一分钟或冒用过去的分钟。若没有排名，保留原BTC/ETH
优先的默认顺序；冷品种按未知排名的稳定反序处理，不假装已有成交额顺序，也不等排名
而丢掉当前窗口。下一轮会采用已刷新的排名。

排名来源不变：market_features_1m 最近一小时sum(volume_usd)，启动读取，此后至多
每小时刷新一次，失败保留原排名。BTC/ETH固定获得热阶段最大滑移余量，其余18席按
此来源排序；正常BTC/ETH本就在真实Top20，验收将记录是否与播种排名一致。
品种加入/退出热集合、上市/退市从下一轮快照生效；当前轮的已发请求不被重新归类。

冷热分组变化的正常接收间隔最多约84秒（加5秒排空也小于120秒），不触发静默误报。

minutes_missed现在统计完全没有发出任何请求的目标分钟：唤醒时C已过而跳过的分钟，
或轮次虽开始但因stall/预算截止一个请求都未发出的分钟。部分完成不计这里，未完成的
symbol-minute由failures和not_reached精确反映；服务启动前的历史分钟不计采集遗漏。
进程若停顿跨过一个或多个C，直接跳到下一个尚未关闭的目标，绝不补发过期分钟。

## 特征与质量监控

calculator仍按time选目标分钟：外层2分钟查询范围及
`AND (time >= $3 - interval '1 minute' OR book_timestamp IS NULL)`均不改。
新REST行有book_timestamp，前一轮REST行不能补当前缺失分钟；拒绝后的当前分钟盘口
字段为NULL。历史NULL行及WS回退保持旧两分钟回看，保证历史重算兼容；未修改公式。
先前live1/live2均为已清理的独立数据库，未在生产留下收盘后REST行。

QualityMonitor仍用book_timestamp算receipt−source，不用人为的C−1微秒标签；冷采样
提前24秒不会被误算成24秒传输延迟，因为source与receipt都在收盘前。旧ts或极慢响应
仍会按现有5秒延迟/15秒陈旧规则记录问题，**不会因此删除有效的preclose行**；逐来源
STALE字段仍未实现。120秒静默阈值保持不变，正常一分钟一次不会误报。

## 状态、订阅与迁移

状态字段不变，仅新增after_close（按失败尝试计数）和not_reached（截止前没有首次请求
的品种数）。failures为最终缺失symbol-minute；失败轮只输出一次book_sweep_incomplete，
failure_reasons按轮重置，含HTTP状态/OKX code、timeout、validation、after_close、
not_reached、deadline、transport。deadline指在途排空超时，不是对迟到旧ts的拒绝。
rows为writer接纳数；正常退出等待持久化完成后才发布Redis latest，存储错误仍使采集器退出。

默认ORDERBOOK_REST_ENABLED=true不订阅L2_BOOK；false恢复旧WS采样。未修改WS路径、
文本ping/pong、连接布局、Redis/status发布。289品种仍为12条公共+3条业务连接。
collector:status缓存TTL120秒，API缓存30秒，状态序列化/Redis异常只告警不停止monitor。
小时盘口聚合输入变为每分钟一行；integrity只检查品种范围，原invalidation依赖范围仍安全。

迁移不变：scripts/migrate_book_close.sql 为nullable元数据列、幂等、2秒lock_timeout，
旧行保持NULL。**迁移必须先于collector新writer与API重启**，因为查询也直接引用该列。
发布仅替换单collector，不并跑新旧writer；其余repair/backfill独立开关遵守既有文档。
回退只需ORDERBOOK_REST_ENABLED=false并重启单collector；保留列，不DROP或删旧行。

## 历史验收计划（2026-11-07，结果见下一节）

先在一次性低配额栈运行完整pytest零跳过，再运行ruff check、ruff format --check、
git diff --check，清理后才允许创建live3栈。live3遵守live2相同配额、30秒生产lag与
任何限流即停、导出先于分析、分析失败保留数据、30分钟硬上限、最后down -v。
报告和原始导出置于gitignored data/book-rest-live3/。以下结果为当轮历史验证；当前部署状态见本文开头。

## Preclose本轮结果（2026-11-07）

完整一次性数据库测试381 passed、0 skipped；ruff check、ruff format --check（99文件）、
git diff --check通过。假时钟与真实SQL已覆盖两阶段、晚到旧ts、收盘拒绝和缺失NULL。

live3计划04:41–04:51 UTC，在04:43:40.306收到books端点HMSTR-USDT-SWAP的OKX50011，
立即停止并down -v，无重试/重跑。只完成两个正式目标分钟，各提交289行；after_close和
not_reached在这两轮为0。正式十分钟分布、CPU两表对照及最终特征对照未完成，不能称为
preclose实盘验收通过。预热CSV保留289行，source>close为0，所有有符号分位数均为负。

保留轮次的实际调用窗口上限20/1秒、39/2秒，但发现预算票据授予后任务切换使个别实际
调用间隔短于51ms（正式轮次最小约37ms）的风险；未据此断定50011原因。按用户停止条件
未继续修改或试探。完整中止证据与限制见gitignored data/book-rest-live3/REPORT.md。

## 以下为被取代的收盘后方案的历史验收

## 首轮离线验证（Review 1 前）

复用 baseline-2026-11-04/.venv，全部以 nice=15、一次一个文件运行：

- tests/test_book_rest.py：19 passed。
- tests/test_collector.py：28 passed（显式开启旧流以验证回退）。
- tests/test_api.py：28 passed。
- tests/test_writer_review.py：23 passed（原 live-only 用例显式关闭新增 REST owner）。

合计 98 passed、0 skipped，均使用内存替身或 mock transport。
`git diff --check` 通过；只做了代码格式整理，指定的 ruff check / format --check
仍按任务留待后续授权。数据库迁移未执行，全套数据库/Redis、真实端点限额文档、
十分钟实盘、观测时间分位数与 CPU 对比均未验证。


## Review 1：静默连接与保活机制

本地安装的 Cryptofeed 2.5.0：`WebsocketEndpoint` 默认协议层 ping_interval=10、
ping_timeout=None；`WSAsyncConn.read()` 只在读到应用消息后更新 last_message。
协议层控制 pong 在 websockets 内部处理，不会从应用 read() 产出，因而不刷新该时间。
`ConnectionHandler._watcher()` 默认每 30 秒检查一次，当距 last_message 超过
feed_timeout_seconds（本项目默认 30 秒）便关闭 socket，随后 handler 自动重连。
所以移除高频 books 后，只有静默品种、资金费率或非 owner 清算占位订阅的公共连接
确实可能反复触发本地重连，已有协议层 ping 不能消除这一风险。

每个公共/业务连接现在有一个独立 text keepalive owner：每 10 秒检查最近应用消息，
静默至少 10 秒或尚未收到消息就发送文本 `ping`（5 秒发送预算）。收到文本 `pong`
时 WSAsyncConn.read 已更新 last_message，PublicOKX 直接消费 pong，避免父类将它当
JSON 解码失败。忙碌连接不额外发送文本 ping。保留原 watchdog，不用发送时间伪造
接收时间；对端不再回复时仍会超时重连。连首次订阅确认都未收到的连接也有初始超时保护。
重连 subscribe 时取消并等待旧 owner，再创建新 owner；shutdown 取消并等待所有 owner。
发送失败记录 feed_keepalive_failed 并关闭 socket，让原连接处理器接管重连。

用户提到的 OKX 服务端“静默 30 秒关闭”规则，在仓库与当前库源码中没有权威文本，
本轮禁止 OKX 调用，未在线核实。应用层 10 秒文本保活同时针对该可能规则；实盘仍需
统计 reconnect 日志，验证服务端响应与夜间稳定性。主线程持续阻塞或网络反压仍可能
延后 ping/pong，保活不能保证在这些情况下连接永不被关闭。


## Review 1 离线验证

复用既有 venv，nice=15，逐文件执行，无数据库、Redis、Docker 或 OKX 连接：

- tests/test_book_rest.py：32 passed（包括旧 ts 接纳/计数、未来 ts 拒绝、按轮原因、
  NULL 历史查询分支、状态写入异常隔离、文本 pong 真实库读取、保活生命周期及 watchdog）。
- tests/test_collector.py：28 passed，确认旧流快照 book_timestamp 为 NULL。
- tests/test_latency_liquidation.py：16 passed。
- tests/test_completeness.py：11 passed。

合计 87 passed、0 skipped；git diff --check 通过。迁移未执行，实际数据库历史重算、
实盘服务端保活响应与重连次数仍待用户授权后验证。没有提交或部署。


## 数据库验收（2026-11-06，用户另行授权）

独立 Compose 项目 `book-rest-db-test`，复用已有镜像和 baseline-2026-11-04/.venv。
实际容器配置：TimescaleDB NanoCpus=250000000、Memory=536870912（0.25 CPU/512MiB）；
Redis NanoCpus=100000000、Memory=134217728（0.10 CPU/128MiB），maxmemory=40MiB。
测试进程及检查命令均由 nice=15 启动，顺序执行，无基准测试。
Python 启动钩子拦截测试及子进程的非 loopback DNS/TCP 访问，没有 OKX 请求或实盘运行。

新增 `tests/test_book_rest_integration.py`，在同一独立集群中另建临时数据库，
完整执行 **main `08eee58` 的 init_db.sql**（不是手工仿造旧表），
再执行 migrate_m2.sql，确认没有 book_timestamp；预置盘口行，再启动旧格式并发 writer。

- 旧 writer 长事务保持 INSERT 锁时，迁移按 SQL 的 `lock_timeout='2s'` 抛出
  LockNotAvailableError；客户端总耗时 **2.051 秒**（含调度和 CPU 配额开销）。
  超时后列不存在、没有残留排队锁；显式 ROLLBACK 后连接可继续 SELECT。
- 同一旧 writer 仍运行时，释放长事务，迁移成功（客户端 **56.8ms**）；
  再执行成功、无新增变更（**18.9ms**）。此时间仅为功能验收观测，不是性能基准。
  writer 共提交 **3 行，0 错误**，包括两次迁移后继续成功的省略新增列 INSERT。
- 预置旧行所有原字段不变，book_timestamp 为 NULL；新模型经过真实批量 writer 写入，
  包括早于收盘的来源时间，真实 book_timestamp 均保留。
- 用真实 MarketFeatureCalculator 与 SQL 验证：上一分钟的 NULL 旧行仍被两分钟回看选中；
  上一分钟的非 NULL REST 行被排除；目标分钟 REST 行被选中，下一分钟不沿用。
  同样盘口的旧/新特征数值一致，缺失盘口 OBI/spread 为 NULL。

最终完整 `pytest`：**360 passed、0 skipped，204.48 秒**（5 个既有依赖/分页警告）。
`ruff check .`、`ruff format --check .`（97 文件）和 `git diff --check` 全部通过。
最初测试栈的 internal 网络端口映射及初始化临时服务健康判定问题已修正；最终结果来自
全新独立栈的完整重跑。临时迁移数据库已删除，Compose 已执行 `down -v`，移除容器、
网络及数据卷；未操作生产服务、未部署、未提交。

日志与测量保存在 gitignored `data/book-rest-db/`：pytest.log、migration.json、
resources.log、ruff-check.log、ruff-format.log、diff-check.log、cleanup.log；
run.sh 和 compose.yml 保存本轮复现配置。没有在 /tmp 创建 venv 或缓存。
生产迁移、生产历史重算、OKX 服务端保活规则、10 分钟实盘观测分位数、重连次数及
CPU秒/成交对照仍未验证，等待用户分别授权。
