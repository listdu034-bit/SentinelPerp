# 多空账户比：采集与原始存储

代码已实现，尚未部署。此次没有feature列或calculator变更，没有修改WS、book或repair的行为。新增owner只在collector生命周期内启动/取消，LONG_SHORT_ENABLED默认true，生产取值由用户决定。

## 接口与原始值

使用[OKX官方文档](https://www.okx.com/docs-v5/en/)的两个账户比接口：

- `/api/v5/rubik/stat/contracts/long-short-account-ratio-contract` → all_accounts。
- 同路径加`-top-trader` → top_accounts。

大户是按仓位价值排序前5%的交易者，但**这里的ratio是账户数量比，不是仓位价值比**。period=5m，响应data每行为[ts毫秒字符串,ratio字符串]。limit默认100、最大100；文档“最新1440条”不是一页1440条。两metric均实测limit=1/5/100/101分别返回1/5/100/100行，101被服务器截到100。此次不增加深分页，不验证更多period或更深历史。

## 时间戳、可用时间与修订

连续观测脚本在data/long-short/timing/，对BTC、ETH和安静品种PROVE两种metric低速轮询，原始响应立即落盘。15秒一轮、6个请求串行间隔至少0.6秒，量级0.4请求/秒。启动时已存在的点左删失，不能用启动receipt估计发布时间；报告分别保存新槽last_absent与first_seen，以区间表示首次发布的不确定性。

实测发现同ts值在时间槽内反复变化，且存在ts+300秒之后改值。ts确认为按300秒对齐的时间槽标签；新槽后几十秒出现、随后继续变化，符合槽起点加槽内更新的模式（实测推断）。单凭轮询不能严格证明内部统计窗口起止，官方只写timestamp；不得把它解释成在ts已最终闭合且已知的bar，也没有何时永久不再修订的保证。完成观测跨度1253.088秒（20分53秒），504次轮询，4个新槽×3品种×2metric=24个首次出现记录，first_seen−ts为7.882至39.454秒。共有21个键发生219次改值；详细首次出现/修订表在data/long-short/timing/REPORT.md及analysis.json。启动已存在的点不计首次发布时间。

**值在ts时可能未知，同ts会变，source_ts不能代表可交易的已知时刻。** 表保存本系统每次取回且与该槽缓存末值不同的观测版本；不是最终五分钟bar表，也不声称记录两次请求之间未观测到的全部更新。下一步feature在close C对候选槽必须取`receipt_timestamp <= C`的最新版本（`ORDER BY receipt_timestamp DESC LIMIT 1`），不能只按ts选取；再应用届时确定的STALE期限。首次启动或恢复补回的旧槽值同样只能从其receipt起使用，不能前填到过去。

receipt是网络观测时间，整轮批量提交会更晚；严格数据库可查询时点仍须结合轮次提交审计，不能将receipt称为DB提交时间。此次不实现feature列、calculator或STALE阈值。

## 表与写入

long_short_ratios：time TIMESTAMPTZ、symbol TEXT、metric TEXT、period TEXT、ratio NUMERIC、receipt_timestamp TIMESTAMPTZ。PK(time,symbol,metric,period,receipt_timestamp)，metric只允许all_accounts/top_accounts，period当前固定5m，NUMERIC保留响应的十进制值而非float重算。应用与SQL拒绝非有限或不大于0的ratio，不钳值；逐行计ratio/shape/timestamp/future_ts原因，空响应计empty，HTTP/OKX错误保留代码。

Timescale hypertable按1天chunk、保留7天，另建(symbol,metric,period,time DESC)恢复水位索引。一轮结束后，将与近期槽内存缓存末值不同的有效点用UNNEST数组一次INSERT、一个事务写入；全部同值时不发空INSERT。ON CONFLICT DO NOTHING只去重完全相同的五列主键，同槽新receipt下的改值形成新版本。缓存按(time,symbol,metric,period)保存最近取回槽的最后已提交ratio，并在成功提交后才更新，失败不提前抑制重试；无再查询比值。重启缓存为空，以新receipt重复写入同值是无害的新观测，不增加数据库查询。直接通过数据库事务，不经Redis latest、不进live writer队列、不调feature invalidation，也不更新其他来源。

## 轮次、限速与恢复

启动先立即恢复一轮，其后对齐每个五分钟UTC边界后60秒。探针四个新槽首次看到为ts+7.882至39.454秒，60秒给额外余量；该时刻并不意味着槽已最终定稿，只是采一个当时可见原值。这是15秒轮询下的上界观测，不是固定发布SLA；仍可能有更慢或缺失。轮次若受反压或请求延迟拖过下个槽，串行等当前轮结束后跳到下个未来槽，不补发突发请求。

独立LongShortPacer约4.76/s全局，4个在途worker；每instrument每轮只有两次调用，两metric合并也远低于官方5请求/2秒/IP+Instrument ID。锁内按实际调用前monotonic重设下一时刻，不发补偿突发；50011/429沿现有RestClient触发本pacer共享2秒退避，失败本轮不重试、下一轮再请求。实盘探针在首个限流/IP信号立即退出，不运行产品退避后的后续请求。

每轮在请求前与最终INSERT前调用既有database.wait_for_background，实时写入反压时暂停历史工作，不阻塞WS的writer队列。状态通过既有collector:status的long_short块提供：rounds、实际插入版本rows、duplicates（缓存同值跳过及主键重复）、requests、failures、failures_by_reason、last_round_seconds、rate_limits。failures是请求/坏行原因事件的总数，不是唯一symbol数；缺失symbol/metric和原因在实盘报告逐轮列出。

空库首次取12个点，标签跨度55分钟（约一小时），289合约两metric最多6936行。重启按索引读已落库水位，正常轮次用内存水位：limit=min(100,max(2,ceil((now-last)/300)+2))，通常3至4个点重叠去重，约1734至2312个接收行；每轮至少有新槽的578个点，旧槽改值还会新增版本；基于已有实盘响应的量估算见下文。新/重新活跃的symbol单独读取水位，停用的symbol清理内存状态。

上限100点标签跨度8小时15分，在API返回完整连续记录时，可自行填回约8小时的停机缺口；最大接收57800行/轮。更久、API没有提供的点或历史空洞不能声称全覆盖；空库不另做八小时全量backfill。水位只在批量事务提交后更新，提交失败下轮仍按原水位恢复。不单独维护缺口审计；保留取回时已见到的改值版本，不恢复未观测到的中间修订。

## 验证与部署

离线及真实DB测试覆盖两个metric、有限正值、未知形状、时戳边界、共享退避、抓取前及提交前反压、绝对轮次、重启缺口恢复、幂等迁移、变化新增版本、同值抑制、重启重插、receipt as-of及无feature失效。Review1全套结果见末节；此前全套451 passed、零跳过；ruff check与format --check（104个文件）及git diff --check通过。证据在data/long-short/tests/，验收使用DB0.25CPU/512MiB、Redis0.10CPU/128MiB及宿主nice=15，已down -v。

部署先执行scripts/migrate_long_short.sql（单事务lock_timeout=2s，可重复），确认表、恢复索引和7天retention job存在，再构建/启动新collector并按用户决定设置LONG_SHORT_ENABLED。旧collector/API不读取新表，无需为新增原始表停API。init_db.sql包含相同建表，fresh install原流程不变。关闭flag会停用新owner，其余路径照常运行。未执行生产部署、写入或提交。

## 连续时间观测与上轮实盘结果（Review1存储变更前）

两段实测均已完成，原始证据分别在data/long-short/timing/与data/long-short/live/。全合约部分使用一次性collector1CPU/1.5GiB、DB0.25CPU/512MiB、Redis0.10CPU/128MiB；复用现有WS盘口配置避免叠加生产REST book预算。先预热至少2分钟、同进程5分钟基线，再启用新owner至少15分钟。只读生产BTC成交延迟，一旦>30秒或首次429/50011/IP限制立即停止和down -v；正常结束先导出CSV和校验，再分析，最后清理。CPU/内存差同时受两个阶段市场流量影响，不作为纯因果成本。


时间观测UTC为08:31:16.672至08:52:09.759，跨度1253.088秒；504次请求、4个新槽×6序列=24个首次出现记录。first_seen−ts为7.882至39.454秒。21个键累计219次改值，其中14个键有24次ts+300秒后的改值，最晚ts+351.848秒。启动已存在的点左删失，最后一个槽尚未完成全部后续观察，不据此声称存在固定最终确认延迟。时间探针检查生产延迟20次，最高3.027秒，因随15秒轮询调度，最大检查间隔75.293秒；正式全合约监督26次，最大间隔60.506秒、延迟最高2.874秒，均未触发30秒阈值。

PROVE按较低美元量作为安静品种，并非保证少消息。后续公开ticker与合约面值核验：24h合约量×面值×当时last的粗估金额约16.97万美元，BTC约51.03亿美元（非逐笔精确美元成交额）；同实盘窗口trades表实际为PROVE 4526条/8904次执行，BTC 7832条/15853次执行。因此不将PROVE描述为无成交品种，ticker原文在timing/parameters-and-quiet.json。

正式同进程基线08:56–09:01 UTC为300.003秒；新owner从09:01至09:18:15.723 UTC，1035.719秒。09:16目标停止边界已进入第四轮，等待该轮提交后才停止，未截断取消整批。A/B探针将main的LONG_SHORT_ENABLED设false，再在基线结束后手动启动相同生产LongShortCollector.run和独立RestClient/pacer，复用同一collector/database；用于同进程阶段比较，不是生产flag变更。

| 轮次 | 新行 all/top | 请求 | HTTP发起/s | 全局滚动2秒 | 单instrument滚动2秒 | owner耗时秒 |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 3468/3468 | 578 | 4.053 | 10 | 2 | 145.120 |
| 2 | 289/289 | 578 | 4.401 | 10 | 2 | 132.272 |
| 3 | 289/289 | 578 | 4.323 | 10 | 2 | 134.107 |
| 4 | 289/289 | 578 | 4.271 | 10 | 2 | 135.617 |

每轮289合约×两metric均有目标槽的有效行；缺失symbol/metric及原因清单均为空。合计8670行（4335/metric），重复5202条，失败0，rate_limits=0，无429/50011/IP信号。2312次实际HTTP发起逐条落盘，全局2秒峰值10、所有instrument两metric合并峰值2，最小间隔204.179ms；全程平均2.233/s包含轮间空闲，逐轮约4.05至4.40/s。实盘报告的轮次时长另含探针的提交后计数查询，略高于产品last_round_seconds。

| 阶段 | CPU秒 | CPU秒/秒 | trade回调 | CPU秒/千回调 | memory.current采样峰值 |
|---|---:|---:|---:|---:|---:|
| 基线 | 127.804 | 0.42601 | 47934 | 2.6663 | 357.39MiB |
| 新owner启用 | 489.084 | 0.47222 | 204986 | 2.3859 | 358.49MiB |

观测CPU均值增加0.04621 CPU核、内存采样峰值差1.10MiB，内核全程memory.peak=360.13MiB。两阶段trade回调速率约159.78/s与197.92/s，市场负载不同，不能将此差值全部归因于新owner，更不能以每千回调下降宣称提速。全程逐次入队队列峰值1490，原15分钟窗口逐次入队pending峰值4167、反压暂停0；文本ping/pong329/329。忙时、全合约八小时补缺与长期资源上界未验证，不做容量承诺。

所有CSV先导出，8670条ratio与5612个symbol-minute交易汇总行均非空，manifest字节数和SHA256已复核；随后分析成功，最后down -v。项目ps及volume列表为空。完整报告为live/REPORT.md，逐instrument速率与缺失明细为live/summary.json，原始CSV为live/exports/。最终ruff/diff复核通过；无生产写入或提交。


## Review 1：观测版本与行数估算

表尚未发布，直接修改init_db.sql与migrate_long_short.sql的PK，不提供旧四列主键的升级路径。轮询路径、五分钟边界+60秒、限速、反压、恢复与其他行为不变；此次不运行实盘，不复用旧实盘数字声称测量了新存储的CPU/内存。

离线回放data/long-short/live/ratio-responses.jsonl（全部既有请求，无新OKX调用），按新逻辑处理相同的13872个有效取回点：

| 轮次 | 取回点 | 新写观测版本 | 同值跳过 |
|---|---:|---:|---:|
| 1（空缓存） | 6936 | 6936 | 0 |
| 2 | 2312 | 856 | 1456 |
| 3 | 2312 | 806 | 1506 |
| 4 | 2312 | 814 | 1498 |

合计9412行，比旧单槽存储8670行多保留742个修订观测。后三轮平均825.333行/轮，288轮/天约237696行/天；含一次首轮启动历史的首日约243807行。按此稳态7天约1663872行；这是原四轮回放的投影，不是新版本实盘结果或固定容量保证。重启缓存为空、缓存外历史点重新取回时可再插同值的新receipt版本，会增加行数但不破坏as-of；不为消除它们加查询。每pair缓存最多最近取回的100个槽，正常取回约4个槽，停用symbol会清缓存。

同槽取值示意（仅说明下一步规则，本次未接feature）：

```sql
SELECT ratio, receipt_timestamp
FROM long_short_ratios
WHERE time = $1 AND symbol = $2 AND metric = $3 AND period = '5m'
  AND receipt_timestamp <= $4  -- close C
ORDER BY receipt_timestamp DESC
LIMIT 1;
```

选出的来源槽还须经过下一步确定的陈旧期限。晚收到的历史点、晚收到的修订，不得仅凭旧ts进入更早close；网络已见与整轮已提交仍须区分。

Review1完整pytest：453 passed，零跳过，201.09秒。新增单测覆盖同值跳过、改值/改回各留版本、重启重插、缓存淘汰和提交失败不更新缓存；真实DB测试覆盖同槽多版本、receipt截止边界、重启同值新receipt插入及原功能。ruff check、format --check（104个文件）和git diff --check通过。一次性DB/Redis已down -v，项目ps和卷列表为空。证据在data/long-short/review1/；没有生产操作、实盘或提交。
