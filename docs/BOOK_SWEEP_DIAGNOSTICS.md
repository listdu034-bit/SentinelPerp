# 盘口 sweep 诊断（仅观测）

没有修改采样窗口、路由、限速、15s HTTP timeout、C+5s drain、重试、
写入优先级、模型、时间戳或已有计数。未访问 OKX 和生产。

## 状态与日志

`collector:status.loop_health` 每个 monitor 周期（默认 5s）更新一次：

- loop_lag：100ms ticker 实际醒来与预期醒来的差值，单位秒。
  count、p50_seconds、p95_seconds、max_seconds；over_100ms / over_500ms /
  over_1s 为严格大于阈值的次数。停顿后按当前时间重新定锚，不追赶补 tick。
- process_cpu_percent：process_time 增量 / monotonic 增量 × 100；
  100% 表示一个核心，包括该进程的其他线程。interval_seconds 为实际周期。

状态读取不重置采样；monitor 周期推进才重置，因此 Redis 与日志读取同一周期。
每个 Samples 最多保留最近 2048 个值，分位数取最近样本的 nearest rank；
count、max 和阈值次数覆盖整个对应周期。空样本的分位数为 NULL，count=0。

`book_rest.diagnostics` 只持有最新 sweep，含 close、loop_lag_max_seconds、
pending_writes，及 endpoints.books / endpoints.books-full。每端点有：

- timings.dispatch_delay：dispatcher 在限速 grant 后选定交易对，至
  RestClient 消耗请求端限速票据后进入 HTTP read 的耗时。包括任务调度、
  prepaid 再检查和 cooldown 等待；不是 TCP 发包的内核时间戳。
- timings.headers：同一 HTTP read 起点到 aiohttp on_request_end，即响应头
  已收到。包含建连接、DNS/TLS、网络、服务端和事件循环延迟。
- timings.body：同一起点到 `HTTPAsyncConn.read()` 成功返回完整 body，
  再做 JSON 解析，不使用 chunk 回调，不包括盘口聚合和发布。
  HTTPAsyncConn 若因非 200 状态在 read 内抛错，即使底层读过 body，也不生成
  成功的 body 样本。无法得到 headers 时 count=0，不填假 0。
- timings.http_incomplete：HTTP read 未成功返回时，异常/取消前已持续的时间；
  包括首个 chunk 后继续挂起和 read 内 HTTP 状态错误，不能当成成功的 body 延迟。
  挂起请求可以有 headers、没有 body。
- timings.admission_wait：publish_rest_book 入口到 database.submit 成功返回，
  包括 semaphore、quality 检查、队列 admission 的等待。
- timings.enqueue_to_commit：成功 admission 后到 durability future 被观察为完成；
  timings.publish_to_commit 包含 admission 前的等待。两者都在 Redis 发布前记。
  这是 asyncio 观察到的持久完成时间，仍包含回调调度延迟，不是数据库服务端时钟。
- writes_waited_backpressure：入口 semaphore locked 或提交前 queue full 的行数。
  write_failures：durability 之前失败/取消的行数，不把 Redis 失败算成提交失败。
- reasons：本 sweep 按端点的原因计数。not_reached 与原逻辑一样按未尝试交易对
  计数；其他请求错误可按尝试计数，deadline 是原 drain 截止时仍 pending 且
  已尝试的交易对数。原因不互斥，原有全局计数和 warning failure_reasons 不变。

`book_sweep_incomplete` 增加顶层 loop_lag_max_seconds 和 diagnostics。
即使 ticker 的 callback 还没醒来，结束时也会计入当前欠下的 wake delay。
迟到持久写入在该轮全部结束后发一条 `book_sweep_writes_drained`，带原 close
和该轮统计；不保存无界历史、不逐行日志，不把旧轮写入混入新轮。

## not_reached 到底等在哪里

not_reached = sweep 结束仍 pending、且 attempts 中没有该交易对。
既可能完全没出队，也可能已选择/建立 task，但在真正发送前票据过期，
attempts 被原逻辑减回零。它不表示 OKX 返回了某个错误。

会耗掉发送前窗口的 await 有：dispatcher 的 pacer.acquire / sleep，
以及等 phase 内在途任务完成的 asyncio.wait；任务调度本身也可能晚。
实际消费者还要 acquire prepaid 的锁并遵守 next_send/cooldown，到 C 会放弃。
仅凭 not_reached 不能断定其中哪个 await 是瓶颈。

HTTP 前没有直接等待共享 writer 或 Redis：只是限速与 HTTP 客户端。
但 task 在 HTTP 之后还 await publish_rest_book，直到 semaphore、quality 和
queue admission 完成才退出；它持续占着该 phase 的在途容量。满载的共享
写入槽位/队列因此能让 dispatcher 等旧 task，间接令后续请求 not_reached。
逐笔成交解析与回调也共享同一事件循环，可直接延迟 dispatch 和 HTTP 回调。
Redis 在持久完成后 set_latest，之后才释放共享 slot，所以 Redis 慢也能
间接占满槽位，最终阻塞后续响应的 admission。

盘口没有等待 background_paused 的专门 gate，但与逐笔成交共用 slots 和 DB queue。
拥塞可令盘口晚于特征首算，甚至晚于 C+6m final 提交；已入队写入不受 HTTP
截止取消。现有通用失效队列处理迟到数据，本任务没有添加或修改队列。

## 如何判断与开销

HTTP 观测都依赖 asyncio，不能凭这些数值单独分离网络与 loop 饥饿。
应同时看 CPU、lag、dispatch delay、headers/body 和 admission；同一 warning
提供 sweep 内 lag max，便于交叉核对，不自动作故障归因或改变请求策略。

离线 nice=15：按 289 请求+写入/min、600 tick/min、26 次状态编码/min
测诊断函数，再对比实际 5s idle 与开启 ticker 的进程 CPU，合计观测约
0.20% 单核心。包含有界分位数和 JSON 编码，不包含正常业务计算；
不是对生产外部阻塞日志 sink 或任意业务负载的保证。
脚本、数值和测试结果见 data/book-sweep-diagnostics/。
