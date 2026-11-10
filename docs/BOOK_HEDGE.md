# 盘口请求 hedge

状态：已实现（96a2fb5、413e398），随Collector a022fe7镜像已部署；BOOK_HEDGE_ENABLED默认false，生产关闭（2026-11-10，架构审查生产观测）。

仅在原请求实际进入 HTTP read 后，超过阈值仍未收到响应头，且原请求尚未结束时，
尝试发一个同 symbol、同端点、同 sz 的 replacement。已收到 headers 但 body 慢
不触发 hedge。先通过原有模型及 book_timestamp<=C 校验的响应获胜；只获胜者
进入原 band 状态更新及 publish_rest_book 写入路径，每轮每 symbol 最多一行。
原始交易所时间戳及行的 C−1µs 归属不变。

| 配置 | 默认值 | 含义 |
| --- | --- | --- |
| BOOK_HEDGE_ENABLED | false | false 时不创建 hedge session，使用原有直接请求路径 |
| BOOK_HEDGE_AFTER_SECONDS | 1.0 | books 无响应头阈值，秒 |
| BOOK_HEDGE_MAX_PER_SWEEP | 30 | books 每 sweep hedge 上限，0 禁用该端点 replacement |
| BOOK_FULL_HEDGE_AFTER_SECONDS | 2.5 | books-full 无响应头阈值，秒；固定最多 2 个 hedge/sweep |

## 限速、连接与队列

两个端点分别有持久独立的 hedge HTTPAsyncConn/ClientSession/TCPConnector，
与各自原请求 session 的连接池隔离，不能复用那条正在卡住的原连接。
hedge connector 的 keepalive_timeout=180s，正常 session 仍保留库的原有默认值。
没有 force_close、没有每次 hedge 创建 session；远端关闭连接仍会导致重连。

hedge 与原请求（含失败重试）共享同一个端点 BookPacer：books 合计名义 15/s、硬上限32/2s，
full 使用 1.1 秒名义槽位；pacer允许最多0.2s短追赶并有滚动窗口上限。所有发送仍消耗独立 grant 和原 prepaid
截止检查；排队时到 C 就放弃，C 后不启动。每 symbol/sweep 最多预留一次 hedge，
预留数包含等票据者，宁可少发，也不超过 30/2 上限。

采用现有限速锁的 FIFO：已有等待者先行，hedge 在尚未派发的冷队列之前取得
下一次机会；不增加新的抢占调度器。hot/cold 选择规则不变，已排队的 hedge
也可能先于后续 hot 票据。理由是补救更早发起的卡顿请求，额外普通预算最多
30 个（2 秒名义发送预算），而不是将救援请求放在整个冷队列尾部。

dispatcher 不再等待逐请求 handoff，enabled/disabled 每次派发使用相同的
pacer acquire 和 sleep(0)。原 fetch 通过 Python 3.12 eager_start 在 attempt
当前迭代内同步执行到第一次 I/O 挂起，先按原规则消费票据，不额外跳一轮事件循环；
不修改全局 task factory。hedge 仍是独立 task，显式清除继承票据后另取 grant。
原请求的剩余 I/O 由每 sweep 的集合统一持有、在原 C+5 外层 timeout 下 drain，
最终取消并 await 剩余任务；不增加逐请求 joiner 或 dispatcher await。

旧 handoff 原意是防止普通 create_task 启动原请求时，让下一次 dispatcher 预约
抢先占 pacer 锁；但它把 dispatcher 串行化。现在用同步启动段保留票据顺序保证，
不再让 dispatcher 等孩子。模型、限速、时间戳、失败计数、hedge预算和写入路径不变。

15ms 每轮同步阻塞的真实 busy-loop 回归，289 个 0.2s 响应：测试窗口明确设为
40s、hot lead 4s，让 disabled 能完成；生产仍用 24s/2.5s，没有扩大窗口。
96a2fb5 的 disabled=289、enabled=285，测试确实失败；修复版两者=289。
该测试不声称生产 24s 窗口能承受每一轮持续 15ms 阻塞；录制重放有额外忙循环对照。

## 失败、重试及 drain

原有 15s timeout、最多一次原请求失败重试和 C+5s drain 均保留。
原请求早失败时立即走原重试，不等 hedge 阈值。若 hedge 已在进行，则等两路
都失败后再进入原重试；同 symbol 的重试不能再 hedge。最坏是两次原请求
加一次 replacement，均受同一 pacer、C 截止和 sweep hedge 预算约束。
HTTP/校验失败仍进入原有端点失败及原因计数；pending 失败仍按交易对统计。

原请求先胜会取消 hedge；hedge 先胜则忽略原响应，但让它在原 timeout/drain
范围内读完，以便复用连接并准确统计是否真的救回行。它不能重复写入，也不能
改变 band 自适应状态。这样有尾延迟时，sweep 总耗时可能仍到 C+5，而行已经
提前发布；不能把所有 hedge wins 都宣称为原本会丢的行。

## 每轮计数

status.hedges（也在 diagnostics.hedges 及 sweep warning）按 books/full 分组：

- started：实际发送的 hedge；只是等预算且后来放弃的不算。
- won：replacement 第一个返回可用响应。
- original_won_after_hedge：hedge 已实际发送，但原请求先返回可用响应。
- failed：已发送 hedge 的 HTTP 或响应校验失败；被原胜者取消不算失败。
- rows_saved：该轮已发布 hedge 胜者，且原请求未在原 15s/C+5 边界内返回
  可用响应（失败、超时或 drain 取消）。原请求后来及时返回的 hedge win 不计。
- original_timeouts：hedge 通道启用时，原请求走到 15s TimeoutError 的次数，
  即使 replacement 已经胜出也统计。disabled 时沿用旧 timeout 原因统计。

## 离线验证

289 合约 probe 原响应及录制延迟，加 ETH 7s、ZEC 13s 两个 hot 请求的
headers 停顿；合成响应保留请求发起时的源状态，模拟响应已生成但 TCP 重传。
真实 asyncio 延迟及临时 DB（0.25CPU/512MiB），nice=15：

| 模式 | 行数 | sweep 秒 | 最后一行发布秒 | 额外请求 | loop CPU 秒 |
| --- | ---: | ---: | ---: | ---: | ---: |
| off | 288 | 29.004 | 28.536 | 0 | 1.658 |
| on | 289 | 29.003 | 23.261 | 2 | 1.788 |

两次 hedge wins，只有 13s 那路真的救回一行；7s 原响应可在 C+5 内完成。
所有获选 book_timestamp<=C，所有请求起点<C，源状态只在 fake exchange 中
按录制年龄映射，真实 collector 没有重写源时间。上表总时长保留原请求 drain。

真实 loopback 三个 60s 窗口各一个 7s 原连接停顿：原请求新 TCP 数 1/1/1，
hedge 新 TCP 数 1/0/0，三个 hedge 共用一个独立连接（额外 TCP 平均 0.33/min，
预热后 0/min）。测试服务器 keepalive=240s；真实服务端可以主动关闭连接，
这些数字不是 OKX 的实盘承诺。未请求 OKX 或访问生产。

原始记录与复现脚本在 data/book-hedge/{replay,connections}.{json,py}。
回滚本策略只需 BOOK_HEDGE_ENABLED=false，无 schema 或历史回填。
