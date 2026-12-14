# 多空比：采集与原始存储

> 以下为采集与补丁的历次交付记录。文中 CI 和部署状态对应当时的记录。

采集已于main 5512582部署。以下采集与实盘记录保留历史证据；分钟特征已实现、已部署（d93a8da；API/Features为7305f9b；生产观测（2026-11-10，架构审查）），见末节。没有修改WS、book或repair的行为。新增owner只在collector生命周期内启动/取消，LONG_SHORT_ENABLED默认true，生产取值由用户决定。

## 接口与原始值

[OKX Rubik](https://www.okx.com/docs-v5/en/) 的三个指标使用以下界面名称。端点均以 `/api/v5/rubik/stat/contracts/` 开头。

| 界面名称 | OKX 端点 | 计算方式 | 字段 |
| --- | --- | --- | --- |
| 散户多空比（人数） | `long-short-account-ratio-contract` | 全部账户的做多人数 ÷ 做空人数 | `account_ls_*`、`ls_end`、`ls_chg24`、`top_warning.ls` |
| 大户多空比（人数） | `long-short-account-ratio-contract-top-trader` | 大户的做多人数 ÷ 做空人数 | `top_account_ls_*`、`top_ls_end`、`tls_chg24` |
| 大户持仓比（金额） | `long-short-position-ratio-contract-top-trader` | 大户的多单金额 ÷ 空单金额 | `top_position_ls_*`、`top_warning.tp` |

分钟采集使用表中的三个接口，原始指标键依次为 `all_accounts`、`top_accounts`、`top_positions`。2026-12-13 的探针确认大户持仓比返回相同的 5 分钟槽、按新到旧排列的 `[ts, ratio]`，约 3 分钟内发布，支持相同的 begin/end/limit 参数。

「大户多空比（人数）」的大户指按仓位价值排序前 5% 的交易者。period=5m，响应data每行为[ts毫秒字符串,ratio字符串]。limit默认100、最大100；文档“最新1440条”不是一页1440条。两metric均实测limit=1/5/100/101分别返回1/5/100/100行，101被服务器截到100。此次不增加深分页，不验证更多period或更深历史。

## 时间戳、可用时间与修订

连续观测脚本在data/long-short/timing/，对BTC、ETH和安静品种PROVE两种metric低速轮询，原始响应立即落盘。15秒一轮、6个请求串行间隔至少0.6秒，量级0.4请求/秒。启动时已存在的点左删失，不能用启动receipt估计发布时间；报告分别保存新槽last_absent与first_seen，以区间表示首次发布的不确定性。

实测发现同ts值在时间槽内反复变化，且存在ts+300秒之后改值。ts确认为按300秒对齐的时间槽标签；新槽后几十秒出现、随后继续变化，符合槽起点加槽内更新的模式（实测推断）。单凭轮询不能严格证明内部统计窗口起止，官方只写timestamp；不得把它解释成在ts已最终闭合且已知的bar，也没有何时永久不再修订的保证。完成观测跨度1253.088秒（20分53秒），504次轮询，4个新槽×3品种×2metric=24个首次出现记录，first_seen−ts为7.882至39.454秒。共有21个键发生219次改值；详细首次出现/修订表在data/long-short/timing/REPORT.md及analysis.json。启动已存在的点不计首次发布时间。

**值在ts时可能未知，同ts会变，source_ts不能代表可交易的已知时刻。** 表保存本系统每次取回且与该槽缓存末值不同的观测版本；不是最终五分钟bar表，也不声称记录两次请求之间未观测到的全部更新。下一步feature在close C对候选槽必须取`receipt_timestamp <= C`的最新版本（`ORDER BY receipt_timestamp DESC LIMIT 1`），不能只按ts选取；再应用届时确定的STALE期限。首次启动或恢复补回的旧槽值同样只能从其receipt起使用，不能前填到过去。

receipt是网络观测时间，整轮批量提交会更晚；严格数据库可查询时点仍须结合轮次提交审计，不能将receipt称为DB提交时间。此次不实现feature列、calculator或STALE阈值。

## 表与写入

long_short_ratios：time TIMESTAMPTZ、symbol TEXT、metric TEXT、period TEXT、ratio NUMERIC、receipt_timestamp TIMESTAMPTZ。PK(time,symbol,metric,period,receipt_timestamp)，metric只允许all_accounts/top_accounts/top_positions，period当前固定5m，NUMERIC保留响应的十进制值而非float重算。应用与SQL拒绝非有限或不大于0的ratio，不钳值；逐行计ratio/shape/timestamp/future_ts原因，空响应计empty，HTTP/OKX错误保留代码。

Timescale hypertable按1天chunk、保留7天，另建(symbol,metric,period,time DESC)恢复水位索引。主采与可选补采各自结束后，将与近期槽内存缓存末值不同的有效点用UNNEST数组一次INSERT、一个事务写入；全部同值时不发空INSERT。ON CONFLICT DO NOTHING只去重完全相同的五列主键，同槽新receipt下的改值形成新版本。缓存按(time,symbol,metric,period)保存最近取回槽的最后已提交ratio，并在成功提交后才更新，失败不提前抑制重试；无再查询比值。重启缓存为空，以新receipt重复写入同值是无害的新观测，不增加数据库查询。直接通过数据库事务，不经Redis latest、不进live writer队列，也不更新其他来源；仅超过5分钟的迟提交走下文既有feature失效路径，正常提交不产生失效。

## 轮次、限速与恢复

启动先立即恢复一轮，其后对齐每个五分钟UTC边界后60秒。探针四个新槽首次看到为ts+7.882至39.454秒，60秒给额外余量；该时刻并不意味着槽已最终定稿，只是采一个当时可见原值。这是15秒轮询下的上界观测，不是固定发布SLA；仍可能有更慢或缺失。轮次若因请求或存储延迟拖过下个到期点，结束后立即启动最新已到期槽；不会先睡到未来槽，也不逐槽补跑过期轮次。HTTP 仍经原 pacer，不补发限速积分。

独立LongShortPacer约4.76/s全局，4个在途worker；主采、补采均按指标分组，每组按合约排序。289 个合约 × 3 个指标 × 0.21 秒 = 182.07 秒预算，从槽 +60 秒起约在 +242 秒完成，距补采请求截止（槽 +280 秒）约有 38 秒。全组相邻指标对同一合约相隔约 289 × 0.21 = 60.69 秒。每合约每轮主采至多 3 次、补采至多 3 次。共享 pacer 对任意合约的滚动 2 秒窗口限制为 5 次，覆盖候选稀疏及迟启动。补采仍受截止时间约束，约 38 秒可发约 180 个请求，无法在本轮补齐全市场缺失。锁内按实际调用前monotonic重设下一时刻，不发补偿突发；50011/429沿现有RestClient触发本pacer共享2秒退避，这些限流失败本轮不重试；transport/HTTP 5xx/empty和迟发布候选允许下文有界补采一次。实盘探针在首个限流/IP信号立即退出，不运行产品退避后的后续请求。

多空比是实时来源，读取水位、请求和最终 INSERT 均不调用 database.wait_for_background；小批量写入使用独立 pool 事务。真正的 completeness 修复和 mark/index 历史任务仍保留既有后台闸门。状态通过既有collector:status的long_short块提供：rounds、实际插入版本rows、duplicates（缓存同值跳过及主键重复）、requests、failures、failures_by_reason、last_round_seconds、rate_limits。failures是请求/坏行原因事件的总数，不是唯一symbol数；缺失symbol/metric和原因在实盘报告逐轮列出。

空库首次取12个点，标签跨度55分钟（约一小时），289合约三个指标最多10404行。重启按索引读已落库水位，正常轮次用内存水位：limit=min(100,max(2,ceil((now-last)/300)+2))，通常3至4个点重叠去重，约2601至3468个接收行；当新槽齐全时每轮有867个新槽观测，旧槽改值还会新增版本；基于已有实盘响应的量估算见下文。新/重新活跃的symbol单独读取水位，停用的symbol清理内存状态。

上限100点标签跨度8小时15分，在API返回完整连续记录时，可自行填回约8小时的停机缺口；主采最多接收86700行/轮。更久、API没有提供的点或历史空洞不能声称全覆盖；空库不另做八小时全量backfill。水位只在批量事务提交后更新，提交失败下轮仍按原水位恢复。不单独维护缺口审计；保留取回时已见到的改值版本，不恢复未观测到的中间修订。

## 验证与部署

离线及真实DB测试覆盖两个metric、有限正值、未知形状、时戳边界、共享退避、抓取前及提交前反压、绝对轮次、重启缺口恢复、幂等迁移、变化新增版本、同值抑制、重启重插、receipt as-of及正常提交无feature失效。Review1全套结果见末节；此前全套451 passed、零跳过；ruff check与format --check（104个文件）及git diff --check通过。证据在data/long-short/tests/，验收使用DB0.25CPU/512MiB、Redis0.10CPU/128MiB及宿主nice=15，已down -v。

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


## 分钟特征

三个指标分别写入 `account_ls_*`、`top_account_ls_*`、`top_position_ls_*`。每组有 nullable 的 ratio（double precision）、status（文本）和 time（timestamptz，来源槽 ts）。状态为 VALID、STALE、MISSING 或 NOT_COLLECTED（仅采集 K 线时）。历史行新增列保留 NULL，无回填。状态页和分析来源使用「大户持仓比（金额）」。

在原repeatable-read事务内多一条查询，同时处理三个指标：

```sql
SELECT DISTINCT ON (metric) metric,time,ratio,receipt_timestamp
FROM long_short_ratios
WHERE symbol=$1 AND period='5m'
  AND metric IN ('all_accounts','top_accounts','top_positions')
  AND time <= $2 AND time > $3 AND receipt_timestamp <= $2
ORDER BY metric,time DESC,receipt_timestamp DESC;
-- $2=close C，$3=C-30分钟；先最大来源ts，再最大已知receipt。
```

新槽即使ts<=C，若首次receipt>C也不能用；旧槽receipt>C的修订同样不影响C。没有候选为MISSING（值/时间NULL）；候选C−ts>600秒为STALE（值NULL、时间保留）；恰好600秒VALID。ACCOUNT_LS_MAX_AGE_SECONDS=600，依据用户提供生产测量：最新已知槽的年龄约60–485秒，另留115秒余量。旧slot超过30分钟不再查询，区分MISSING与STALE有明确边界，不无限前填。

coverage、quality、source_flags、age_seconds及原有全部数值公式保持原样；五分钟账户比不参与五个分钟来源的分母、位或最大年龄。原业务每次10条来源/写入查询变为11条，另有原readiness缓存查询；新增仅一条，三个指标共用现有idx_long_short_latest，未加索引或额外查询。

### 定稿与迟提交修订

分钟起点M、收盘C=M+1分钟。正常runtime仍选择M<=floor(now)−7分钟的未final行，calculator仍在C+6分钟后标final。这个6分钟规则与迟提交阈值共享常量：FEATURE_FINAL_DELAY=6分钟，LONG_SHORT_LATE_COMMIT_DELAY=FEATURE_FINAL_DELAY−1分钟=5分钟；不再依赖“整轮约3分钟提交”的实测假设。

原始观测INSERT后、同一事务提交前，以新的当前时间判断实际插入的行；now−receipt>5分钟才走既有invalidate()/affected_range()。每行范围为minute(receipt)到min(ts+30分钟,最新已闭合分钟)，无有效范围则跳过；同symbol多行合并为一个范围，并与已有market_features_1m行相交，整批只发一条集合式失效语句。未插入的冲突/缓存重复不触发失效；正常<=5分钟（含边界）没有失效SQL或额外重算。mark_index_prices仍排除。

失效标记与原始观测原子提交，失败时两者均回滚、比值缓存不提前更新。既有runtime会消费这些持久化失效范围，包含已经final的行，仍按receipt<=C重新计算；收盘后收到的修订不会泄漏到C。迟到提交即使跨过C+6分钟，也会驱动最终行修正，处理完成后与相同已提交观测的新算一致。final不是禁止修订，失效队列未处理前可暂时保留旧值；不再因无期限反压导致永久偏离重算结果。

### 大户持仓比迁移

`migrate_top_position_ratio.sql` 在一个事务内替换原始表 CHECK 并添加三个 nullable 特征列。原始表的 CHECK 会验证现有行，新增特征列无默认值及回填。两张表的 DDL 都需要 ACCESS EXCLUSIVE 锁，`SET LOCAL lock_timeout = '2s'` 限制每次获取锁的等待时间，验证扫描时间另计。超时会使事务失败并回滚。回退先锁住原始表，再删除 `top_positions`、恢复原 CHECK 并删除特征列。

### 原账户比迁移、连续聚合与旧API

scripts/migrate_long_short_features.sql单事务、lock_timeout=2s，仅加六个nullable列，无默认值、无历史更新/验证扫描，重复执行安全；rollback_long_short_features.sql同样幂等删六列，保留原始观测与其他特征。fresh install仍init_db.sql→migrate_m2.sql；前者补现有M2元数据、后者定义完整新表。

一次性库使用5512582实际init_db.sql与migrate_m2.sql建立三个M2连续聚合，验证持续旧列写入、2秒锁超时后重试、迁移/回退各两次、已有聚合仍可查询。生产提供的cagg id16是内部标识；一次性库id由自身分配，验证对应依赖结构，不操作生产。

旧API为74fc47b/image797ef0a878ee：SELECT *加extra=forbid会拒绝新增六列，即使都是NULL。验证会直接用该真实镜像、禁用网络读取一次性SELECT *的JSON，升级后应拒绝、删列后应通过。上线使用短暂停机：构建新API镜像→docker compose stop api（停止其中feature scheduler/drain写入）→执行升级脚本并确认六列→docker compose up -d --no-deps api启动新镜像。collector继续采集，不读新特征列。

回退：先停止API及feature写入→执行rollback_long_short_features.sql→把api镜像设回797ef0a878ee（74fc47b）→docker compose up -d --no-deps api。不能先启动严格旧API再留着新增列，也不能让新calculator在删列后继续写。此次未执行生产迁移、API发布或回退。

验收：459 passed，零跳过，214.17秒；ruff check通过，format --check确认106个文件，git diff --check通过。纯函数逐项比较六个新字段以外的全部字段，覆盖600/601秒及单metric缺失；真实SQL覆盖晚收到的修订、晚首次出现的新槽回退、先ts后receipt排序、30分钟严格边界，以及三个连续聚合下的迁移/回退。真实旧API镜像797ef0a878ee确认为extra=forbid，六列存在时拒绝SELECT *，回退后接受。

首次全套仅旧盘口迁移夹具失败：该夹具从早于多空采集的schema建库，缺少新计算器所依赖的原始long_short_ratios表。已在其计算器验收前应用既有原始表迁移，复验全套通过；没有改盘口行为。证据位于data/long-short-features/（first/保留首轮失败日志，migration-api.json为镜像/聚合证明）。一次性栈与卷已down -v；没有实盘、生产查询、部署或提交。


### Review 1 定稿修订验收

仅增加迟提交失效及共享6/5分钟常量，未改查询、指标、阈值、轮次、限速、迁移或前端。单测覆盖6分钟延迟的精确范围、2分钟及恰好5分钟不标记、过期范围为空，以及同symbol合并成一条语句。一次性DB证明：先生成final且MISSING的分钟，随后延迟插入receipt<=close的观测，产生失效范围，真实M2Runtime.feature_tick处理后仍final且与fresh calculate逐字段一致；失效失败会同时回滚原始INSERT。定向验证9项通过，包含真实runtime与事务回滚证明；全套只运行一次，461 passed、1 failed、零跳过，212.21秒。唯一失败是既有恢复测试在收集时记录STAMP、执行时跨5分钟边界导致请求量断言漂移；固定该用例的时钟后，相关两个单测文件40项全部通过。后端行为未因该测试修正而更改，按本次要求没有重复全套。ruff check、format --check和git diff --check通过。证据在data/long-short-features/review1/；一次性栈和卷已down -v，无生产操作、实盘或提交。


## 迟发布桶补采（2026-11-18，代码待 CI 验证）

任务书生产证据：完整 final 行没有缺行，但「散户多空比（人数）」和「大户多空比（人数）」的 STALE 行增加。
AAVE 的 04:15 桶在 04:16:02 尚未发布，到下一轮 04:21:02 才取得，导致
04:20 分钟收盘时只知道 04:10 桶，年龄 660 秒。该证据由任务书提供，本次没有
生产查询或 OKX 请求，不把本地编写的测试当作实盘结果。

每轮开始固定预期桶为 floor((round_start_epoch−60)/300)×300，即最近一个已到
+60 秒轮询时点的 UTC 槽。两 metric 共用此时槽规则，不依赖少数合约提前发布
或多数响应刚好滞后的情况；启动时仍立即恢复，不改变绝对五分钟轮询日程。
主采顺序、4 并发、动态 limit 与 0.21 秒全局 pacer 均保留。

仅将主采中最新有效桶早于预期槽的 pair，以及 transport、HTTP 5xx、empty
响应列为候选。HTTP 429、OKX 50011 不补采，其他非重试错误或纯坏形状不新增
重试。主采先通过既有 persist 原子提交；然后在 slot+60+90 秒之后，且主采
已经结束时，对候选各尝试一次。已更新 pair 不请求，候选为空不等待。

补采复用同一个 RestClient/LongShortPacer，服从其 429/50011 共享退避。
两种 metric 每个 instrument 一轮最多四次请求（主采两次、补采两次），即使
两段相接也低于文档中的每 IP+instrument 5 次/2 秒；没有新增独立限速预算。
到 next_slot−20 秒停止发起补采，同时取消仍在 pacer 或 HTTP 中的补采
任务，不留排队请求越过截止点。已完成响应再用同一个 persist 批量路径提交，
最多使用剩余 20 秒；若提交超时，事务回滚并沿既有 storage 失败路径上报。
主采本身的行为和期限保持原样。

receipt_timestamp 仍为每次实际收到响应的 UTC 时间，主采和补采不共用伪造的
提前 receipt。persist 的重复抑制、版本水位、提交后缓存更新和原子特征失效
语义不变。ACCOUNT_LS_MAX_AGE_SECONDS 仍为 600；calculator 的 time<=close
且 receipt<=close 过滤不变，补采不能修复成在 receipt 之前就已知的新观测。

三个累计计数随 collector:status.long_short 与 long_short_round 日志暴露：
catchup_requests 为进入 RestClient.get 的补采尝试数（包括截止时仍在等 pacer
的取消尝试）；catchup_recovered 为补采响应含预期槽或更新槽的 pair 数；
catchup_still_missing 为每轮候选中最终未取得预期槽的 pair 数，含预算未到达
的候选。取得响应不等同于提交，落库成功仍看 rows，存储失败沿原路径统计。
/status/pipeline 的后端字段白名单同步放行这三项；旧 collector 对应字段为
null，不新增前端显示或修改系统状态判定。

新增测试代码覆盖时槽规则、真实 receipt、已有桶跳过、transport/5xx/empty、
429/50011、不重复补采、共享 pacer 退避、截止与排队取消、累计计数及日志，
并用 CI 数据库的真实 as-of 查询验证 receipt 前分钟仍 STALE、之后重算 VALID。
既有单测固定时钟，避免测试运行时间跨槽后误触补采等待。本机按要求没有运行
任何测试、构建、npm 或 Docker，没有访问生产或 OKX。

无迁移。collector 发布需用户明确批准，在美盘 13:30–21:00 UTC 以外、约每分
:08–:10 秒重启；当前未部署。若要通过 /status/pipeline 查看新增字段，API 的
白名单改动也需随正常发布生效，前端无需改动。


## 实时通道与超时轮次调度（2026-11-22，代码待 CI 验证，未部署）

本节对应 task-long-short-live.md 提供的 11-21 事故证据；本次没有查询生产
或 OKX。旧后台闸门在交易写入压力下冻结多空比整轮，而旧 run 在超时后直接
睡到未来到期点，跳过已到期轮次。现删除本 collector 的所有后台闸门等待，
不修改共享闸门阈值、交易反压、completeness 或 mark/index 修复代码。

run 记住已启动的槽，只在更新槽已经到期时立即启动；否则等到上次槽 +360 秒，
醒来再次检查墙钟，避免提前醒来或时钟回拨时重复启动。round 记录实际启动槽，
用于兜住调度检查和 round 取时之间恰好跨过到期边界的情况。多槽超时只加入
最新已到期槽，不逐槽补发；既有全局 0.21 秒 pacer、4 并发及每 instrument
每轮最多四次调用保持不变。

13:35 轮次于 13:41:10 结束时，13:40 槽已于 13:41:00 到期，立即启动。
round 仍从启动墙钟派生 expected=13:40、catchup_at=13:42:30、stop=13:44:40；
补采时间已过时 sleep(0)，截止已过则不补采；截止中的 pacer/HTTP 仍会取消，
已收到的数据仍通过原子批量路径提交。计算器、600 秒期限、receipt<=end
无前视规则以及 invalidate 均未修改。

long_short_round 日志与 collector:status.long_short 保留原字段，并增加：
slot（UTC ISO）、start_delay_seconds（实际启动减槽 +60 秒）、round_seconds
（monotonic 耗时）、overrun（结束墙钟严格晚于下一槽 +60 秒），以及累计
slots_started_late（启动延迟严格大于 LATE_START_TOLERANCE_SECONDS=5 秒的轮次数，
忽略正常唤醒抖动；start_delay_seconds 仍保留未经容差处理的原始延迟）。
last_round_seconds 仍保留。未扩展 API 白名单或修改前端。

测试代码覆盖：永久 paused 的数据库下 289×2 pair 主采及一次补采、两批提交，
使用 3 秒 timeout（旧代码会在闸门处挂起并超时失败）；11-21 的 13:35→13:40
虚拟时钟重放；无提前启动、提前醒来及启动时跨边界不重复；迟启动时补采立即
到期/接近截止/已到截止；诊断值与原日志一致。旧的两项“应暂停多空比”断言
已改为“不得暂停”。新增 Completeness 真 gate 方法等待测试；保留既有
test_mark_index_candles.py::test_history_still_waits_for_write_pressure 覆盖
mark/index 历史仍等待写压力。

本机仅源码阅读、Python AST 语法解析、行长检查和 git diff --check；未运行
测试、构建、npm/npx、pytest 或 Docker。CI 需运行 test_long_short*.py 及
相关后台闸门测试。无迁移；collector 部署需用户批准，计划在下一次重启
（11-23 周一 21:00 UTC 后），本次不执行部署或推送。


审查修正：迟启动累计计数加入命名的 5 秒容差。新增参数化测试覆盖 0.05 秒
抖动不计数、恰好 5 秒不计数、10 秒计数，并断言原始延迟始终保留。
测试代码已编写，本机未运行测试或构建。
