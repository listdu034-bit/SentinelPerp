# M2 后端 API 与运行指南

FastAPI 的 M2 模块提供特征计算、异步市场分析、案例库、周期库、容器管理与机会信号。
接口前缀为 `/api`，基础行情接口前缀为 `/api/v1`。需设置 `API_DOCS_ENABLED=true`（默认关闭）才能访问文档。交互文档：`/docs`；完整机器可读契约：`/openapi.json`。
时间均须带时区，开始时间包含、结束时间不包含；推荐使用 UTC `Z`。

## 安装与迁移

```bash
pip install -r requirements-dev.txt
# 新建数据库：Compose 初始化时按顺序执行 init_db.sql 和 migrate_m2.sql。
docker compose build timescaledb api backend
docker compose up -d
```

数据库镜像在 TimescaleDB 2.17.2 / PostgreSQL 15 上编译固定版本 pgvector 0.8.0。
Python pgvector 包不包含服务器扩展，必须使用此镜像或在数据库服务器安装相同扩展。
**已有数据卷不会自动执行初始化脚本**。升级时先备份数据库、构建镜像，
重建数据库容器以载入扩展文件，再执行迁移（不要删除数据卷）：

```bash
docker compose build timescaledb api backend
docker compose up -d timescaledb
# 使用容器内的 PostgreSQL 用户与数据库配置，不打印数据库密码。
docker compose exec -T timescaledb sh -c \
  'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < scripts/migrate_m2.sql
docker compose up -d api backend
```

迁移按事务执行，可重复运行；应用不自动迁移。`market_features_1m` 保留 180 天（已有库需执行 `scripts/migrate_feature_retention_180d.sql`）。
全新库不再创建旧的 `market_features_5m`、`market_features_1h`、`market_features_1d`；
已有库需执行 `migrate_drop_feature_aggregates.sql` 才会删除它们和刷新任务。
截面小时汇总使用 `market_features_status_1h`。永久小时归档 `feature_hourly`
向阶段、见顶信号与周期库提供输入。旧聚合的历史迁移记录见
[特征聚合退役](FEATURE_AGGREGATES.md)。

## 阶段、见顶信号与周期特征库

以下为需要 Bearer 会话的 GET 接口。

| 路径 | 返回与限制 |
| --- | --- |
| `/api/opportunity-model/top-warnings` | 滚动红灯 `lit`、观察 `watch`、事件 `history` 与 `run`。`bar_open` 为 null，`bar_close` 为最近写入时间。状态为 `waiting`、`ok` 或 `stale`，缓存 30 秒 |
| `/api/opportunity-model/top-watch` | 近 30 天模拟信号与评分汇总，缓存 60 秒 |
| `/api/opportunity-model/phases` | 最新可用的小时行、`bar_open`、`run`、分钟阶段计数 `counts` 与确认阶段计数 `confirmed_counts`，缓存 60 秒 |
| `/api/opportunity-model/phases/{symbol}` | 小时阶段历史，`days` 为 30–60、默认 60。按北京时间日期界定起点，最新行附分钟估计，未知合约返回 404，缓存 60 秒 |
| `/api/opportunity-model/cycles` | 阶段起爆周期及筛选后的全量摘要，支持 `status=open\|closed`、`doubled`、`limit=1–1000`（默认 1000），缓存 60 秒 |
| `/api/library/cycles` | 永久双向周期列表及画像摘要，支持 `direction`、`kind`、`status`、`limit`、`offset` |
| `/api/library/cycles/summary` | 周期画像分段统计，支持 `direction`、`kind` |
| `/api/library/cycles/{cycle_id}` | 周期完整画像、时间段与小时序列，未找到返回 404 |

规则和字段见 [阶段](PHASES.md)、[见顶红灯](TOP_WARNING.md)、[见顶观察](TOP_WATCH.md) 和 [周期特征库](CYCLE_LIBRARY.md)。


## 撤销 oi_direction：部署与回退

**已撤销（`feat/retire-oi-direction`）。**
保留OI、OI USD、delta、change_pct、volume_ratio和来源状态，移除解释性多空方向标签。
完整历史重建公式见[市场特征定义](MARKET_FEATURES.md#open-interest)。

已有数据库的顺序必须为：**停止旧API（同时停止其分钟计算器） → 运行
`scripts/migrate_retire_oi_direction.sql` → 启动新API**。
该脚本单事务、lock_timeout=2s、DROP COLUMN IF EXISTS，可重复运行；锁超时则保持API停止，
事务回滚后重试，不在锁等待时并跑旧writer。旧代码的具名INSERT包含被删除列，
在新schema上会以UndefinedColumn失败，因此不能先迁移再停旧API。
新代码具名INSERT在旧schema上可写，新行该列为NULL；不会回填或覆盖旧行已有的标签。
特征接口和AI样本都按当前分钟模型字段筛选，旧schema上的SELECT *也不会泄漏旧标签。
AI样本筛选在DROP后对该列不再必要，但保留为模型契约边界，不改变数值或采样数量。

回退：**停止新API → 执行 `scripts/rollback_retire_oi_direction.sql` → 启动旧API**。
回退仅幂等ADD COLUMN TEXT，旧图像随后可写；不会恢复旧标签值。
脚本中有注释掉的精确CASE回填示例，必须单独按UTC时间范围分批执行；
约210万行的UPDATE很重，不属于回退操作，也不自动运行。

新建栈按以下依赖顺序执行SQL（本次不改变部署自动化）：

```text
init_db.sql → migrate_m2.sql → migrate_mark_index_prices.sql
→ migrate_trade_repair.sql → migrate_liquidations_unique.sql
→ migrate_feature_invalidations.sql → migrate_invalidation_pending_since.sql
→ migrate_book_close.sql → migrate_source_status.sql → migrate_long_short.sql
→ migrate_long_short_features.sql → migrate_mark_index_candles.sql
→ migrate_basis_feature.sql → migrate_book_band_depth.sql
→ migrate_obi_10bps_feature.sql → migrate_cvd_rollup.sql
→ migrate_retire_oi_direction.sql
```

新建栈的migrate_m2.sql不再创建该列；追加全部迁移、重复执行撤销迁移后均不应存在该列。

## Basis / OBI 历史补评估

**已执行（2026-11-11）**。以下记录为架构审查人员完成的生产操作；本次文档任务未访问生产。
遵循[CVD一次性工具约定](CVD_ROLLUP.md)：临时`api`容器、`scripts`只读挂载，
不把脚本复制进镜像，也不必重建正在运行的API容器。**临时容器使用的api镜像必须从
main `f2acb3f`构建**，因为脚本导入新的basis_features/read_book_source。
Compose的api服务通过`env_file: .env`及显式`environment.DATABASE_URL`传入数据库连接。
镜像WORKDIR=/app、USER=sentinel；已检查仓库scripts目录0755、相关脚本0644，
容器用户可读只读挂载。面值文件导出到临时容器/tmp后经stdout保存到宿主机，chmod0644，
再单文件只读挂载，避免要求sentinel写入宿主机目录。

面值来自`scripts.dump_contract_sizes.py`的一次公共SWAP instruments请求，与runtime
使用同一目录过滤和CCXT contractSize。导出步骤由操作人员执行；回填脚本本身只读
离线JSON，不调用OKX，缺失或非法面值会报错并回滚当前批次。输出不打印连接串或驱动异常详情。

以下保留**操作人员命令示例，本次文档任务未执行**，从仓库根目录依次运行；实际dry run范围与结果见下方执行记录。
先build，再导出，再dry run；检查差异后才执行最后两条apply命令。
start包含、end不包含，必须带时区且对齐分钟；默认60分钟一批、批间1秒。
OBI dry run延长至16:15以包含大量已填充行，检查equivalence；apply仍只处理原窗口。

```bash
# 1. 只构建新分支API镜像，不启动/替换生产API
docker compose build api
# 2. 导出面值（一次公共请求），宿主机JSON须允许容器用户读取
docker compose run --rm --no-deps -T -v "$PWD/scripts:/app/scripts:ro" api sh -c 'nice -n 15 python -m scripts.dump_contract_sizes --output /tmp/contract-sizes.json && cat /tmp/contract-sizes.json' > "$PWD/contract-sizes.json"
chmod 0644 "$PWD/contract-sizes.json"
# 3. basis dry run
docker compose run --rm --no-deps -T -v "$PWD/scripts:/app/scripts:ro" api nice -n 15 python -m scripts.backfill_basis_obi --feature basis --start 2026-11-05T06:58:00Z --end 2026-11-08T04:45:00Z
# 4. OBI dry run，包含已填充区间
docker compose run --rm --no-deps -T -v "$PWD/scripts:/app/scripts:ro" -v "$PWD/contract-sizes.json:/app/contract-sizes.json:ro" api nice -n 15 python -m scripts.backfill_basis_obi --feature obi --start 2026-11-08T12:33:00Z --end 2026-11-08T16:15:00Z --contract-sizes /app/contract-sizes.json
# 5. 审查dry run结果并确认后，分别apply
docker compose run --rm --no-deps -T -v "$PWD/scripts:/app/scripts:ro" api nice -n 15 python -m scripts.backfill_basis_obi --feature basis --start 2026-11-05T06:58:00Z --end 2026-11-08T04:45:00Z --apply
docker compose run --rm --no-deps -T -v "$PWD/scripts:/app/scripts:ro" -v "$PWD/contract-sizes.json:/app/contract-sizes.json:ro" api nice -n 15 python -m scripts.backfill_basis_obi --feature obi --start 2026-11-08T12:33:00Z --end 2026-11-08T15:15:00Z --contract-sizes /app/contract-sizes.json --apply
```

只对NULL状态行更新这组四列，revision_count恰好+1，is_final及其他列不动；
已有非NULL状态行即使与重算不同也不改，结果报告供人工审查。重跑同范围更新0行。
锁超时每批最多3次重试，失败批次事务完整回滚，进程非零退出；可从同范围重跑恢复。
OBI apply硬性限制为2026-11-08 12:33–15:15 UTC；dry run允许start不早于12:33且end不晚于当前时刻，可检查更晚已填充行。更早20档数据不推导±10bps，保持NULL未评估。
basis复用已确认同分钟K线及修订规则。连续聚合不含这八列，无需刷新。
原始源数据7天保留，最早范围预计2026-11-13 03:00 UTC失效；本次已于2026-11-11 05:07 UTC前完成，满足当日13:30 UTC前的执行计划。

### 生产执行记录（2026-11-11 UTC）

**已执行（2026-11-11）**。由架构审查人员执行并核对生产；main `f2acb3f` 的API镜像于04:41重建并重启。本次文档任务未访问生产。

写入前dry run：

| 检查 | 范围 `[start,end)`（UTC） | 一致 | 不同 |
|---|---|---:|---:|
| basis已填充日 | 2026-11-08 05:00–2026-11-09 05:00 | 416,160（全部比较行） | 0 |
| basis回填范围内已填充行 | 2026-11-05 06:58–2026-11-08 04:45 | 9,534 | 0 |
| OBI | 2026-11-08 12:33–2026-11-09 00:33 | 163,073 | 0 |

实际apply：

| 特征 | 范围 `[start,end)`（UTC） | 执行时间（UTC） | 写入行数与状态 | 锁超时 |
|---|---|---|---|---:|
| basis | 2026-11-05 06:58–2026-11-08 04:45 | 04:47–05:05，1,091秒 | 1,200,162，全部VALID | 0 |
| OBI | 2026-11-08 12:33–15:15 | 05:06–05:07 | 45,007：VALID 44,575，ZERO 432（0.96%；live ZERO约1.2%） | 0 |

执行后核对：全表`basis_status`为NULL的行数为0；`obi_10bps_status`为NULL仍有1,344,938行，
仅分布于2026-11-05 06:58至2026-11-08 12:32。这些行是**未评估**：来源没有±10bps带深度、
只有20档快照，因此有意保留NULL，不作推导。
回填行的`revision_count`增加1；识别依据为对应时间范围及该特征status在运行前为NULL。
合约面值来自一次`dump_contract_sizes`导出，共289个品种，文件保存在仓库外。

## 配置与生命周期

参见根目录 `.env.example`。所有接口都要求 JWT Bearer 认证，登录有效期为 24 小时。
没有有效 AI 配置时，特征计算与查询仍可运行，创建分析返回 503。
AI 设置支持 OpenAI 和 Claude 协议，保存后无需重启；Claude 可分析但不支持本项目的向量接口。
没有 OpenAI 协议配置时，创建案例、向量搜索返回 503，机会扫描跳过。
保存配置优先于 `OPENAI_API_KEY` 环境变量回退；删除标记会禁用回退。
分析使用保存的模型；环境回退模型为 `OPENAI_ANALYSIS_MODEL`，向量模型为 `OPENAI_EMBEDDING_MODEL`。
加密存储与密钥优先级见 [API 设置说明](API.md#ai-provider-settings)。
Embeddings 固定为 1536 维；更换模型后旧模型向量不会参与新模型搜索，需重新保存案例。

APScheduler 3.x 在 FastAPI lifespan 启动，UTC 每分钟第 10 秒计算两分钟前的已结束分钟，
为采集器刷盘和迟到数据预留时间。每五分钟第 10 秒扫描活跃合约；
合约目录和面值来自 M1 的 CCXT / OKX discovery，按 `INSTRUMENT_REFRESH_SECONDS` 缓存。
每类调度任务最多一个实例，合并错过的触发；数据库事务咨询锁避免多个 API 进程同时扫描。
建议一个 API worker；池应至少三个连接（两个调度锁连接，另一个处理工作）。
`M2_SCHEDULER_ENABLED=false` 可关闭这两类调度任务，分析任务恢复仍会运行。

分析请求先写数据库，再用 asyncio 处理。状态为 `pending → running → completed / failed`。
队列有界，执行并发有界，超时、模型拒绝、解析失败、越界时间线都记为 failed。
运行任务持有数据库租约；每 30 秒恢复 pending 或租约过期的任务，原子认领避免重复执行。
进程正常关闭时停止调度、取消并收集运行任务，任务错误不包含上游密钥或连接串。
强制退出的任务在租约到期后恢复；外部 API 调用本身不能保证仅收费一次。
案例和分析记录持久保存，未提供自动清理；应根据业务存储预算进行管理。

## 特征定义

所有金额为美元近似值（USDT 按 1 USD），线性合约成交和盘口金额为 `price × quantity × contractSize`。
OI 原始单位为合约张数；`oi_usd = oi × contractSize × close`。
所有零分母比例返回 null，不返回 Infinity。数据缺失不冒充零。

| 类别 | 字段与算法 |
| --- | --- |
| 价格 | OHLC、volume；price_change_pct = (close/open−1)×100；amplitude_pct = (high−low)/open×100；volatility 为连续最多 60 根收盘价的对数收益率总体标准差×100，至少三个连续观测，否则 null |
| 资金流 | buy_volume_usd、sell_volume_usd、delta_usd；cvd 为 UTC 当日开始到该分钟结束的有符号美元成交累计；trade_count 使用原始合并成交计数；buy_sell_ratio=buy/sell |
| OI | 使用分钟结束前最近 5 分钟内观测；oi_delta / oi_change_pct 相对分钟开始之前最近 5 分钟观测；oi_volume_ratio=OI 张数/分钟成交张数 |
| 资金费率 | 最近 9 小时内最新 funding_rate；funding_trend 为其与窗口内上一条观测的差，单位为费率小数，不是百分比 |
| 盘口 | 最近 2 分钟内快照；前 10 档美元深度；obi=(bid−ask)/(bid+ask)，范围 [-1,1]；spread_bps=(ask1−bid1)/mid×10000 |
| 清算 | 执行 sell 对应多头清算，buy 对应空头清算；liq_imbalance=(short−long)/(short+long)；liquidation_intensity=清算金额/成交金额；liquidation_long_short_ratio=long/short |
| 质量 | coverage=可用源位数/7；source_flags 的 bit0..6 为 candle、trade、OI、funding、book、liquidation、spot。M1 无 spot 源，该位不置位；空清算窗口不能证明源健康，也不置位 |

`age_seconds` 为分钟结束时最旧的可用源观测年龄。
新鲜度分数在 `<60 / <300 / <600 / ≥600` 秒时分别为 `1 / .8 / .5 / .2`。
质量为 `.5×coverage + .3×freshness + .2×anomaly_score`；分钟内若有 M1 error 级 quality_logs，anomaly_score=0，否则为 1。
因此完整且新鲜的六个 M1 源可以超过 .9，但不能承诺每个分钟都达到 .9；缺失源如实降低评分。
`is_final=false` 表示本版本没有不可再修订保证，重复计算会更新同一主键并增加 revision_count。
CVD 仅覆盖数据库仍保留的当日成交；采集缺口会影响数值，不能视为交易所完整历史。
现货价、basis 和 8h 费率归一化依赖 M1 尚无的数据，不生成推测值。

## GET /api/features/{symbol}

symbol 示例：`BTC-USDT-SWAP`。返回 `MarketFeature1Min[]`，按分钟倒序，无数据返回 `[]`。

| 参数 | 默认 / 限制 |
| --- | --- |
| start_time, end_time | 可选，带时区；同时提供时 start < end |
| limit | 1000，1..10000 |
| min_quality | 0，0..1 |
| only_final | false；当前无 final 保证，true 时通常返回空数组 |

```bash
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/features/BTC-USDT-SWAP?limit=60&min_quality=0.7'
```

## POST /api/analysis/create

返回 202 和 `AnalysisTask`（包含 UUID `id`、symbol、时间范围、状态、result、error、创建/更新时间）。
窗口必须为整分钟、1 分钟至 24 小时，结束时间不得在未来。
最多读取 1440 根特征，并向模型发送最多 120 个均匀间隔样本；完整数值摘要保存在内部供案例向量化使用。

```json
{"symbol":"BTC-USDT-SWAP","start_time":"2026-10-30T00:00:00Z","end_time":"2026-10-30T01:00:00Z"}
```

## GET /api/analysis/{task_id}

返回上述任务，不存在返回 404。完成时 `result` 包含：

```json
{
  "summary":"OI 与资金流共同支持积累阶段假设",
  "stages":[{"stage":"accumulation","start_time":"2026-10-30T00:00:00Z","end_time":"2026-10-30T01:00:00Z","confidence":0.7,"evidence":"持仓增加，价格区间收窄"}],
  "turning_points":[{"time":"2026-10-30T00:45:00Z","kind":"breakout","reason":"资金流与价格同步增强"}]
}
```

stage：`accumulation / markup / distribution / markdown / unknown`。
turning point kind：`breakout / reversal / acceleration / exhaustion`。
阶段须在请求窗口内、按时间排序且不重叠；转折点须在半开窗口内；置信度为 0..1。
失败时 result 为 null，error 为不含上游细节的提示；队列满返回 429。

## POST /api/cases

返回 201。只能保存已完成分析，特征快照和分析由服务器读取，不接受客户端伪造。
先调用 Embeddings，再在一个事务中写案例与向量；失败不会留下半个案例。

```json
{"task_id":"00000000-0000-0000-0000-000000000001","title":"放量积累案例","container_id":null,"outcome":null}
```

title 长度 1..200；container_id 可选；outcome 为 `success / failure / null`，是人工历史结果标注。
返回 id、task_id、container_id、symbol、title、outcome、created_at。
不存在的任务或容器返回 422。

## GET /api/cases/search

必填：symbol、start_time、end_time；窗口须带时区、整分钟对齐，长度 1 分钟至 24 小时；搜索路由不检查结束时间是否在未来。
可选：`limit=10`（1..100）、`min_similarity=.7`（0..1）、container_id。
使用窗口各数值特征的均值形成 `market-window-v1` 规范 JSON，经 OpenAI Embeddings 转为 1536 维向量。
历史和实时窗口共用同一表示；缺失指标明确为 null。
查询按 pgvector cosine distance 排序，并按模型、表示版本、容器和最小相似度筛选。
该版本是基础统计摘要，会丢失分钟顺序；相似度不代表模式识别准确率。

返回 `CaseMatch[]`，每项包含 id、symbol、title、container_id、analysis、outcome、similarity。
相似度是 `1 − cosine_distance`，无匹配为 `[]`；查询窗口没有特征返回 404。

## 容器管理

- `POST /api/containers`：`{"name":"积累","description":"OI 增加且价格横盘"}`，返回 201 和容器。
- `GET /api/containers?limit=100`：最新容器列表，limit 1..1000。
- `PUT /api/containers/{id}`：同创建请求，替换名称和描述。
- `DELETE /api/containers/{id}`：返回 204；已有案例 container_id 置 null，不删除案例。

容器包含 id、name、description、created_at。名称唯一，冲突返回 409，未知 id 返回 404。
容器用于人工分类与搜索过滤，本版本不实现规则 DSL 或自动归类。

## GET /api/opportunity-model/ranking

参数：`kind=up`（`up` 或 `move`）、`hour` 可省略、`limit=30`（`30` 或 `all`）。
`hour` 必须是带时区、对齐到整点的时间；省略时用该 kind 激活模型最近一个有评分的小时。
`kind`、`hour`、`limit` 不合法返回 422，消息分别为「kind 只接受 up 或 move。」、「hour 必须是对齐到整点的 UTC 时间。」、「limit 只接受 30 或 all。」。

返回该小时的排名。字段包括 `hour`、`prev_hour`、`next_hour`（同一模型版本已评分小时的前后邻，两端为 null）、`model`（version、kind、trained_from、trained_until，以及指标里的 fold_start、fold_end）、`next_score_at`（严格晚于现在的下一个 :13:30 UTC）、`ranked`、`already_moving`、`bands`、`base`、`rows`。
没有激活模型时 `model` 为 null，该小时没有评分时 `hour` 为 null，两种都是 200。
`rows` 按 rank 升序：rank、symbol、score、other_rank（另一种 kind 的激活模型在同一小时的排名）、r24、range24、closes（T−23…T 共 24 根）、rank_hist、contributions、mover。
contributions 是 jsonb 文本解码后的列表；旧行没有 `value` 时该项为 null。rank 大于 30 的贡献为 null。
r24 是 close(T) / close(T−24h) − 1。range24 是 (T−24h, T] 24 根里最高价 / 最低价 − 1。缺桶则为 null。
mover 是 `opened_at` 落在 [T+1h−7d, T+1h) 内、按打开时间最新的一条异动。
`limit=30` 只返回 rank ≤ 30；`all` 不设上限。`ranked` 与 `already_moving` 不受 limit 影响。
排名按 `(kind, hour, limit)` 缓存。已过去的小时 1 小时，最近一小时 60 秒。

## GET /api/opportunity-model/symbols/{symbol}

参数：`kind`、`hour`，规则与排名相同。该小时没有这个合约的评分，或没有激活模型，返回 404，消息「这个小时没有该合约的评分。」。非法 symbol 返回 422。

返回 rank、other_rank、score、contributions、band（该名次所在档的回测和 base）、两种 kind 的 24 小时 rank_hist、movers（`opened_at` 在 [T−7d, T+24h] 内）、bars（`feature_hourly` 的 close/high/low，范围 T−47h…T+24h，未来桶只在已有行时出现）、outcome（已回填时含 max_up、max_down、up20、down20、up_first、filled_at）。

## GET /api/opportunity-model/lookback

参数：`kind`、`hour`。`hour` 省略时等于该模型最近评分小时减 24 小时，即使那个小时本身没有评分。

返回 hour、prev_hour、next_hour、rows、movers、counts。
rows 是该小时 rank ≤ 10 的合约：rank、symbol、max_up、max_down、up20、down20、up_first、change_24h（close(T+24h) / close(T) − 1，缺桶为 null）、hit、pending。
`up` 的 hit 是 up_first，`move` 的 hit 是 up20 或 down20。`outcome_at` 为空时这些结果列为 null，且 pending 为 true。
movers 是现在之前 7 天内、且不早于该模型第一次评分小时的异动。best_rank 是 [opened_at−24h, opened_at−1h] 内的最好排名，没排过名为 null。lead_hours 是第一次进入前 10 名到打开时刻的小时数。
counts 是 total、best_le_10、best_11_30、worse_or_never。按 best_rank 升序，null 在最后，其次 opened_at、symbol。

## 错误与验证

沿用 M1 错误包装：`{"error":{"code":422,"message":"Invalid request",...}}`。
不合法 symbol、无时区时间、窗口范围、UUID 和数值参数返回 422。
依赖连接错误 / OpenAI API 错误返回 503；队列满 429；未找到记录 404。
分析开始后发生的模型错误通过任务 failed 状态体现，不改变已返回的 202。
接口沿用 M1 部署边界；本版本使用单操作员 JWT 认证，未实现多用户权限或多租户隔离。

## 测试

```bash
python -m pytest -q
ruff check backend tests
# 仅对独立、可写入的测试数据库执行；不得指向生产库。
TEST_M2_DATABASE_URL=postgresql://... python -m pytest tests/test_m2_integration.py -q
```

单元测试不访问外部 AI；模型和 Embeddings 用确定性替身。
集成测试执行真实迁移和 pgvector 操作，验证 SQL 兼容性、金额换算、任务与案例持久化、相似度排序和级联关系。

## GET /api/analysis

返回 AnalysisTask[]，按 created_at 倒序；limit 默认 100，范围 1–500。跳过无法解码的历史记录。

## 接口状态码对照

下表依据 `backend/api/routes/m2.py` 和 `backend/api/routes/opportunity_model.py`；除 DELETE 外，未特别标注的成功响应为 200。
全部接口未认证返回 401，认证 Redis 不可用返回 503；参数或请求体校验失败返回 422，
依赖故障通常返回 503，未处理的其他异常为 500。

| 方法与路径 | 参数或请求体 | 成功 / 路由特有错误 |
| --- | --- | --- |
| GET /api/features/{symbol} | symbol；可选 start_time、end_time；limit=1000 (1..10000)、min_quality=0 (0..1)、only_final=false | 200，数组 |
| POST /api/analysis/create | symbol、start_time、end_time | 202；队列满 429；AI 未配置/停止接收 503；未来结束时间 422 |
| GET /api/analysis | limit=100 (1..500) | 200，数组 |
| GET /api/analysis/{task_id} | UUID | 200；不存在 404 |
| POST /api/cases | task_id UUID、title (1..200)、container_id 可空 UUID、outcome success/failure/null | 201；未配置向量 503；向量超时 504；任务未完成/不存在、缺快照或容器不存在 422 |
| GET /api/cases/search | 必填 symbol、start_time、end_time；limit=10 (1..100)、min_similarity=0.7 (0..1)、可选 container_id UUID | 200，数组；未配置向量 503；窗口无特征 404；向量超时 504 |
| POST /api/containers | name (1..100)、description="" (最多 2000) | 201；名称冲突 409 |
| GET /api/containers | limit=100 (1..1000) | 200，数组 |
| PUT /api/containers/{container_id} | UUID；请求体同创建（替换） | 200；不存在 404；名称冲突 409 |
| DELETE /api/containers/{container_id} | UUID | 204，无响应体；不存在 404 |
| GET /api/opportunity-model/ranking | kind=up、hour 可省略、limit=30 | 200；kind/hour/limit 非法 422 |
| GET /api/opportunity-model/symbols/{symbol} | symbol；kind、hour 同排名 | 200；该小时无评分 404；非法 symbol 422 |
| GET /api/opportunity-model/lookback | kind=up、hour 可省略 | 200；kind/hour 非法 422 |

所有 symbol 遵循 `^[A-Z0-9]+-USDT-SWAP$`，最多 80 字符。分析、案例、容器请求体
拒绝额外字段，评分和标签尚不支持。分析创建检查未来结束时间，搜索只验证窗口长度和分钟对齐。

## 跨品种截面（第一步已部署；第二步代码已实现、轻量数据库验证通过，性能与全量待验证、未部署）

`GET /api/features/cross-section` 使用现有M2认证（未认证401），返回按symbol排序的数组。
参数`time`可选：带时区、分钟对齐、不在未来；省略时选择(now−30min,now]内
至少一行final的最新分钟，较新provisional不参与选择，无候选404。
`windows`默认`15m,1h,6h,24h,72h`，与rolling共用解析；非法time/windows返回422。
显式time无任何读取行时返回200及`[]`；T缺行但历史范围有行的品种仍在响应中。

每行总有time/symbol/is_final。所选窗口均有price/oi/bid_depth_10bps/ask_depth_10bps
变化百分比及_status，规则与rolling相同。15m/1h/6h/24h/72h均有trade/liq和、有效分钟数和组状态；
24h另有oi_acceleration_24h及状态。未选字段省略；模型仍不包含funding分位。
一次最多两条SELECT，默认时间另加一条；无逐品种查询。
短窗口读原始分钟；长窗口完整且结束≤settle_from(now)所在小时边界的小时读
还须位于水位线wm之前才读market_features_status_1h，其他区间读原始分钟。同一SQL用UNION ALL合并partial，
按symbol汇总；Python只读取汇总行及稀疏端点。稳态原始扫描仅含必要分离边缘；未物化时可回退至全窗口。
组和是float8双精度SQL sum，与rolling的精确Decimal和可能有末位差异，
且不保证跨物理行顺序逐bit稳定；NULL、计数与状态仍一致。
这样可避免共享2核主机上密集行解码及逐品种Decimal计算长期阻塞API事件循环。
is_final现在检查完整[T−maxW,T]；小时all_final与原始all_final合并，
尚未settled的原始存在分钟必须齐全，缺口沿用60分钟补洞期规则。左端点不计入和。
有效分钟必须恰为W才返回VALID和数值，部分有效为INCOMPLETE，无有效为MISSING，后两者值NULL。
有效零状态贡献计数且和为0；NULL/NaN/±Infinity以组内联合有限性检查排除。

新连续聚合按bucket/symbol含present_minutes、all_final、trade_valid_minutes、liq_valid_minutes
及六个float8组和，materialized_only=true。迁移WITH NO DATA，另用按UTC天独立CALL的回填脚本。
刷新策略4天回看、结束偏移1小时、每5分钟；[H,H+1h)在H+2h可刷新。
本次实际从小时段读取的、已经物化的约2小时前分钟修订，在下次刷新后反映（正常节奏≤5分钟）；超过4天的历史回填
需手工刷新对应范围。视图只读物化表；同一聚合SQL中从continuous_agg查
mat_hypertable_id，以_timescaledb_functions.cagg_watermark(integer)和to_timestamp(bigint)
取得wm，小时段截断为[first,max(first,min(last,wm)))，其余全部回退raw。
从未刷新时全部raw；刷新任务停摆时未物化区间仍正确计算但变慢；已物化历史修订仍受刷新滞后影响。目录与函数为固定版本
TimescaleDB 2.17.2的内部接口，升级必须复核；不匹配时测试/查询明确失败，不静默全读raw。
rolling不受聚合滞后影响。默认group索引保留，未加保留策略。

```http
GET /api/features/cross-section?time=2026-11-11T05:00:00Z&windows=24h,72h
Authorization: Bearer <access_token>
```

响应行结构示例（以下省略其他端点字段展示）：

```json
[{
  "time": "2026-11-11T05:00:00Z", "symbol": "BTC-USDT-SWAP", "is_final": true,
  "price_change_pct_24h": 1.25, "price_change_pct_24h_status": "VALID",
  "oi_acceleration_24h": 0.5, "oi_acceleration_24h_status": "VALID",
  "volume_usd_24h": 1234567.89, "trade_valid_minutes_24h": 1440,
  "trade_status_24h": "VALID", "long_liq_usd_72h": null,
  "liq_valid_minutes_72h": 4300, "liq_status_72h": "INCOMPLETE"
}]
```

完整字段、小时汇总列定义、迁移/回填/回退及成本表（本次实测待21:00 UTC后执行）见[市场特征定义](MARKET_FEATURES.md#跨品种截面按读计算第一步)。


## 滚动与截面端点的 LOW_BASE（部署后生效）

适用于 `GET /api/features/{symbol}/rolling` 及 `GET /api/features/cross-section`
的 `bid_depth_10bps_change_pct_{w}` / `ask_depth_10bps_change_pct_{w}`。
状态按以下顺序匹配，仅 VALID 返回百分比数值：

1. ENDPOINT_MISSING：任一端点行缺失。
2. ENDPOINT_STALE：任一来源为 STALE。
3. ENDPOINT_INVALID：来源不是 VALID 或值为 NULL/非有限数。
4. ZERO_BASE：基期为 0。
5. LOW_BASE：深度基期为正、低于配置门槛。
6. VALID。

配置 `depth_change_min_base_usd`（环境变量 `DEPTH_CHANGE_MIN_BASE_USD`）默认
1000 USD，必须为有限正数。只检查各侧各窗口的 **T−W 基期端点**：
`0 < base < threshold` 返回 `LOW_BASE`，变化值为 NULL，不能当作 0 或截断百分比。
基期恰为阈值可 VALID；基期 0 仍为 ZERO_BASE；终值薄不受门槛限制，例如
$50,000 → $200 仍为 VALID（−99.6%）。价格和 OI 的变化规则不变。

rolling 与 SQL 截面路径共用稀疏端点计算函数，并从 API Settings 传入同一门槛；
不增加 SQL 查询或修改小时汇总。市场截面表格/Inspector 与合约详情滚动矩阵显示
“基数小”，tooltip 为“T−W 端点 10bps 深度低于 $1,000，百分比无意义”。
当前 API 不暴露门槛，前端解释使用默认常量；自定义门槛时前端常量需同步。
LOW_BASE 和其他非 VALID 状态一样不参与排序数值、统计和热力着色，排序置于有效值之后；
compact 的不完整窗口及其 sibling 规则不变。案例表示未消费这些滚动深度字段。

此修改尚未部署、测试留待 CI；**从部署时起生效**，会改变薄合约哪些变化值可判为 VALID。
这些都是按读计算指标，不改变已存分钟数据，不需要迁移或历史回填。

生产观测（2026-11-15，289 合约、24 个整点的 1h 买侧变化）：10bps 单侧深度
中位数约 $870，5% 的行低于 $6，1% 为 0。极小正基数把百分比放大为噪声，
$1,000 是本次采用的分界：

| 基期深度 | n | 绝对变化中位数 % | p99 % | 最大 % | 绝对变化 >100% 占比 |
| --- | --- | --- | --- | --- | --- |
| < $100 | 860 | 643 | 442,856 | 22,133,709 | 71% |
| $100–1k | 2,630 | 75 | 1,266 | 5,894 | 27% |
| $1k–10k | 2,275 | 45 | 323 | 1,510 | 8% |
| $10k–100k | 511 | 28 | 211 | 341 | 5% |
| ≥ $100k | 211 | 19 | 179 | 208 | 2% |
