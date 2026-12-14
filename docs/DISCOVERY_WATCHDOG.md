# 合约发现 watchdog

> 以下为看门狗修复的原交付记录。文中 CI 和部署状态对应当时的记录。

代码已实现，未运行本机测试，未部署；验证留待 CI。部署需要重启 collector，
由用户在 CI 后安排。本次没有访问生产或 OKX。

## 代码阅读结论

- `InstrumentDiscovery.refresh_subscriptions` 原来没有整体发现期限，
  `load_markets(reload=True)` 会等待 CCXT 的加载任务；其内部请求又等待共享 pacer。
  仓库并未保存事故现场的 coroutine 栈，不能认定生产挂在某个具体 await。
- 本机磁盘环境可读的 CCXT `async_support/base/exchange.py` 的 `load_markets`
  在 `CancelledError` 和普通异常时都会清空 `markets_loading` 并重置
  `reloading_markets`。这不支持“取消后必然残留 future”的断言，也不证明生产
  镜像中的依赖或当时状态相同。发现失败后仍按任务要求重建 exchange。
- `RestClient.get` 原有 HTTP 读取/JSON 解析的 15 秒期限，但之前的
  `pacer.acquire` 不在这个期限内。元数据请求不是整个 await 都没有超时。
- 原 `setup_feeds` 的锁等待和 `asyncio.to_thread(_build_feed, ...)` 无整体期限。
  后者内部可能使用同步 symbol mapping；取消 await 不会终止已经运行的线程。
  线程空闲证据不能定位 coroutine 正在等待哪里。
- `_stop_feed` 的任务回收和 `feed.shutdown` 也没有整体期限；不能排除切换停在
  这里。新实现对此只告警，不在旧 feed 已停后取消切换。

## 行为与观测

`INSTRUMENT_REFRESH_TIMEOUT_SECONDS` 默认 60，必须大于 0。发现及现有网络重试
共用一个期限；最终异常/超时记录 discover 阶段失败，关闭并重建 CCXT 对象，
保留同一个 pacer 及其限流/冷却状态。旧客户端关闭最多等待 5 秒（且不超过
发现期限），关闭失败另行告警。失败后的下一周期仍按原 300 秒间隔执行。
首次刷新仍由 collector 启动流程显式等待，失败仍会导致启动失败。

feed 准备的锁等待、元数据请求、构建共用另一个同值期限。准备失败不停止旧
feed，释放本次持有的锁；等锁超时不会释放其他调用者持有的锁。原筛选规则及
变更时全量重建订阅不变。monitor 也调用相同入口；重建失败记录日志后继续
监测，锁内再读取当前订阅集合，避免等锁期间发生变更后重建过期集合。

切换用独立 task + shield；外层取消会延迟到切换完成，持锁期间不会并发关闭
feed；重复取消同样不会打断切换。切换超过 30 秒记录 `instrument_switch_slow`，
不强制中止。它不是零间断切换，也不保证同步代码阻塞或 feed 自身异常时仍能
启动成功；永久卡在关闭中会持续等待并已告警。

每轮 `instrument_refresh` 包含 catalog/subscribed 数量、增删列表、耗时和
unchanged/applied/failed。阶段失败另有 `instrument_refresh_failed` 日志。
`connection_status().discovery` 包含最近尝试/成功、最新成功发现的 catalog、实际
wrapper 订阅数、待增删列表及完整计数、累计失败/超时、最近错误和最近变更。
状态中的增删列表最多 20 项；`*_count` 保留完整数量。无新目录时保留旧目录，
不把失败当成空目录退订。成功刷新清除 last_error，累计计数保留。

book REST 每轮 `ordered_symbols`、多空比每轮 `round`、标记/指数 K 线每轮
`fetch_live`、completeness 每次 `candle_gaps` 都重新调用 `lambda: wrapper.symbols`。
未发现需要重启才更新的固定集合，本次不改变这些消费者。

## 验证代码（未执行）

`tests/test_discovery_watchdog.py` 覆盖发现超时/普通异常后的客户端重建与 pacer
保留、下一轮恢复、prepare 的元数据/构建/锁等待超时、旧 feed 保留、重复取消
下的完整切换、慢切换告警、monitor 恢复、状态差集与列表上限、三种刷新结果
日志，以及四个消费者在加合约后的实际调用。既有 collector 启动替身补齐
status 方法。所有测试、构建、Docker、npm 均未在本机运行。
