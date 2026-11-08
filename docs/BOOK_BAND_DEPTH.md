# 每分钟盘口价格带采集

默认 `BOOK_DEPTH_SZ=400`，普通盘口仍使用独立的 15/s 限速器；
`ORDERBOOK_REST_ENABLED` 的含义不变。全响应计算价格带后丢弃，
数据库 `bids`/`asks` 仍只保留同一响应的前 20 档。特征和 calculator 不变。

## 数学与缺失

`mid=(best_bid+best_ask)/2`。对 5、10、25 bps，买侧包含
`price >= mid*(1-bps/10000)`，卖侧包含 `price <= mid*(1+bps/10000)`。
原始字符串经 Decimal 运算，结果存 NUMERIC，避免浮点改变边界归属或累加值。
covered_bps 向下截取四位小数；mid 和带内累加值保持精确。
`*_qty_px_*bps` 的单位是合约张数 × 价格，不乘 contractSize。

返回档数少于请求档数即该侧已穷尽：`*_exhausted=true`、
`*_covered_bps=NULL`，所有价格带均完整。这样不需要虚构有限的无穷大哨兵；
历史行的 exhausted 也是 NULL，可与已穷尽区分。
未穷尽时 covered_bps 为末档至 mid 的距离。覆盖不足的单侧带值为 NULL；
覆盖完整但带内没有挂单才为 0。先按 main 的 OrderBookSnapshot 模型规则校验
原始 top20：空侧、交叉、非法价格/数量、无序/重复档位等仍拒绝并按原规则重试，
不会进入 band_invalid 或传递给 calculator；没有 REST 校验豁免路径。

仅模型校验通过后，全深度响应仍无效时，新增 band、mid、covered、exhausted
列全部为 NULL，depth_source 正常保留；band_invalid 按原因计数，不因此重试。
此时可能的原因包括：level_count（响应档数超过请求值）、nonfinite /
nonpositive（第 21 档及以后价格或数量非法）、unordered（深部无序或重复）、
malformed（深部档位格式无法解析）。one_sided / crossed 不可能在模型通过后出现。
calculator 没有改动；单边行由模型挡住，不能进入其计算路径。

## 自适应与时间

普通响应不能完整覆盖两侧 10bps 时，下分钟起切换 books-full，初始 1000 档；
随后采用覆盖所需档数的 1.5 倍（至少 1000、最多 5000），不足时按请求量扩张。
直接根据 full 响应的 required_10 判断：覆盖完整且所需档数 × 1.5 不超过
BOOK_DEPTH_SZ 时，下分钟恢复普通端点；否则继续 full。不再安排小时探测，
因此不会因主动探测制造一个覆盖不足的分钟。每个交易对每轮固定一个端点，
覆盖不足不会在同轮额外调用 full；原有失败重试仍在原端点。

full 有独立 1.1 秒间隔限速器，最多 2 个在途请求。按 full 数量提前调度，
最早 C−24s，预留 4 秒响应余量。超过窗口容量时报告未采集，不发收盘后请求。
两端点都拒绝原始 book_timestamp > C；不改写交易所时间戳。
行的原有分钟归属 time=C−1µs 保持不变。

状态中 `last_depth_sources`、`not_covered_10bps`（含缺失交易对）、
`endpoint_requests`、`endpoint_failures`、`endpoint_rate_limits`、
`phase_seconds` 对应最近一轮。原有累计计数保留。

## 升级和回滚顺序

先执行 `scripts/migrate_book_band_depth.sql`，再部署新 writer。
十二列全部 nullable、无默认值；旧 writer 显式列 INSERT 可继续工作。
迁移及回滚可重复执行，事务内 lock_timeout=2s；锁冲突时整笔回滚，择时重试。

仅采集策略回滚：设置 `BOOK_DEPTH_SZ=20`、`BOOK_FULL_ENABLED=false`，
保留新列。若要删除列，先停止新 writer 并部署旧代码，再执行
`scripts/rollback_book_band_depth.sql`。不要让仍写新列的进程运行于旧 schema。

离线验证、真实 JSONB 行大小和压缩 chunk 迁移证据见
`data/book-band-depth/REPORT.md`。未执行实盘请求。
