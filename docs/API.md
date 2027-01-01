# SentinelPerp console API

## Run

Copy `.env.example` to `.env` and replace both password placeholders, then run:

```sh
docker compose up -d --build
curl http://localhost:8000/health/detailed
```

Requires `API_DOCS_ENABLED=true` (disabled by default). Swagger: <http://localhost:8000/docs>; ReDoc: <http://localhost:8000/redoc>.
Prometheus scrapes `GET /metrics` (request totals, latency, in-progress requests;
error rates can be calculated from status-labelled totals). `GET /health` is
liveness; `GET /health/detailed` returns 503 when either dependency is unhealthy.
Startup requires both dependencies; shutdown closes pools and subscriptions.
Business endpoints require JWT Bearer authentication; see [authentication](authentication.md).
Compose binds API 8000 and PostgreSQL to loopback, publishes frontend 8080 externally,
and does not publish Redis. Public access must use an HTTPS/WSS proxy in front of 8080.
`/metrics` requires a Bearer token, which expires after 24 hours. Anonymous Prometheus
scrapes return 401; the long-term scrape authentication scheme is not yet decided.

For local development set DATABASE_URL/REDIS_URL to host-accessible addresses:

```sh
pip install -r requirements-dev.txt
uvicorn backend.api.main:app --reload
```

`API_CORS_ORIGINS` is a JSON array, default `["http://localhost:3000","http://localhost:5173","http://localhost:8080"]`
in Settings; `.env.example` additionally includes the 127.0.0.1 development origins.
WebSocket browser origins use the same allowlist. No-Origin native clients are
supported. CORS allows GET, POST, PUT and DELETE with preflight, credentials and all headers. HTTP requests are limited to 100 per
minute per client IP per API process using slowapi; excess requests return 429.
Only trust forwarded client IP headers from a configured, trusted reverse proxy.

## REST conventions

The `/api/v1` paginated histories return the fastapi-pagination envelope
(M2 collections instead return arrays; see [M2 API](M2_API.md)):

```json
{"items": [], "total": 0, "page": 1, "size": 50, "pages": 0}
```

`page` starts at 1. `size` defaults to 50 and is limited to 1000. Trades also
accept `limit` as a compatibility alias for `size`; when both are provided,
`limit` takes precedence. All values are validated. Filters use timezone-aware
ISO 8601 `start_time` (inclusive) and `end_time` (exclusive). Histories sort by
time descending. Empty histories return 200 with an empty page. Decimal market
values are JSON numbers and timestamps are ISO 8601. Quality logs originate
from OKX and expose that exchange default because storage has no exchange column.

```sh
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/v1/instruments?symbol=BTC&page=1&size=50'
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/v1/trades/BTC-USDT-SWAP?limit=100&start_time=2026-11-01T00:00:00Z'
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/v1/candles/BTC-USDT-SWAP?interval=1h'
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/v1/funding/BTC-USDT-SWAP'
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/v1/mark-index/BTC-USDT-SWAP?size=100'
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/v1/open-interest/BTC-USDT-SWAP'
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/v1/liquidations/BTC-USDT-SWAP?side=sell'
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/v1/quality/logs?symbol=BTC-USDT-SWAP&severity=error&issue_type=gap'
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/v1/quality/summary'
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/v1/status'
```

`instruments` is the active OKX linear USDT perpetual catalog obtained through
existing CCXT discovery, cached in Redis for 300 seconds. Search is a
case-insensitive symbol substring. Funding, open interest and liquidations
support the same time filters and pagination as trades. Quality summary accepts
time filters and returns `by_symbol` and `by_issue_type` counts.

Candles accept `1m`, `5m`, `1h`, `1d`. `1m` uses raw candles; other intervals
use `candles_5m`, `candles_1h`, `candles_1d`. Raw retention is 7 days; aggregate
retention is 60 days. Continuous aggregates follow the existing refresh policy,
so the current unfinished or not-yet-refreshed bucket may be absent.

分钟特征表 `market_features_1m` 保留 180 天。状态感知的
`market_features_status_1h` 为截面提供小时汇总，`feature_hourly` 为信号和周期提供
永久小时归档。旧的 `market_features_5m`、`market_features_1h`、
`market_features_1d` 已退役。参见 [数据架构](DATA_ARCHITECTURE.md)。

Status is cached for 30 seconds and reports exact retained row counts/latest
timestamps, Redis keys/memory, hypertable sizes including chunks, DB connection
count, and a 24h quality score. Score is
`100 * max(0, 1 - quality_incidents / max(1, trade_rows))`, an operational
indicator rather than an exchange completeness guarantee. Exact counts may be
costly at scale; caching limits repeated queries.

Validation errors return 422, dependency failures 503, unexpected failures 500.
Error bodies use `{"error":{"code":422,"message":"..."}}`; validation errors
also include field locations. Internal errors and connection credentials are
not exposed. slowapi's 429 response uses its native error message format.

## Market rankings

`GET /api/v1/market` and `GET /api/v1/market/snapshot` are aliases handled by
one function. Both require a Bearer token and return 200 with a 24-hour market
ranking snapshot, without pagination or query parameters:

```sh
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/v1/market'
curl -H 'Authorization: Bearer <access_token>' 'http://localhost:8000/api/v1/market/snapshot'
```

The response contains `type: "market"`, `time`, `gainers`, `losers` and `status`.
Each ranking entry contains `symbol`, `change_percent` and `ranking` (`gainer`
or `loser`). Each side includes up to 20 symbols, ordered by percentage change
(descending for gainers, ascending for losers), with symbol as the tie breaker.
Changes use the first observed open and last close of raw 1m candles within the
last 24 hours: `100 * (last_close / first_open - 1)`. These are observed candle
changes rather than exchange ticker changes; incomplete histories cover partial
windows. With no qualifying candles both arrays are empty. Rankings are cached
for 30 seconds; `status` is obtained through the system status helper on each request.

## Live WebSockets

Trades: `/ws/trades/BTC-USDT-SWAP,ETH-USDT-SWAP` (maximum 50 distinct symbols).
After `subscribed`, messages are `{"type":"trade","data":{...}}`.
Redis channels are `events:trade:{symbol}`. The collector's Lua operation
publishes after the durability acknowledgement when it updates latest state.
All subscribers receive the same live event; stale events do not move latest
state backwards or publish. Pub/sub is live-only and does not replay history.

Market: `/ws/market` immediately sends a snapshot, then receives Redis
`market:overview` broadcasts every 30 seconds. Each snapshot includes up to 10
highest and 10 lowest observed 24h candle open-to-close percentage changes,
plus cached system status. Rankings describe available candles, not exchange
ticker 24h changes; short histories represent partial windows.

```js
const socket = new WebSocket('ws://localhost:8000/ws/trades/BTC-USDT-SWAP');
socket.onopen = () => socket.send(JSON.stringify({type: 'authenticate', token: '<access_token>'}));
socket.onmessage = ({data}) => {
  const event = JSON.parse(data);
  if (event.type === 'ping') socket.send(JSON.stringify({type: 'pong'}));
  else console.log(event);
};
```

The server sends an application ping every 30 seconds and requires pong within
10 seconds. Client pings also receive pong. Slow sends time out after 10 seconds.
Disconnects cancel producers and release subscriptions. Redis outages emit
`reconnecting` and trigger resubscription; missed data must be fetched by REST.
Authenticate within 5 seconds of connection. Close code 1008 means authentication
failed: stop reconnecting with that token. Code 1013 means authentication is
temporarily unavailable and can be retried (see [authentication](authentication.md)).
Clients should reconnect with exponential backoff after transport disconnects,
resubscribe, and backfill REST from their last observed timestamp, deduplicating
by exchange/symbol/trade_id/time. The server cannot reconnect a closed client.

## Verification

```sh
pytest -q
ruff check backend tests
# Dedicated, initialized test services only:
TEST_DATABASE_URL=postgresql://... TEST_REDIS_URL=redis://... pytest -q
```

The opt-in API integration test inserts uniquely named test symbols, refreshes
candle aggregates, checks every resource and real Redis-to-WebSocket delivery,
and removes its raw data and API caches. Run only against dedicated test
services because aggregate refresh and shared API cache changes affect the
selected database/Redis instance.

### AI provider settings

Authenticated settings endpoints use the existing bearer session. Open **AI 设置**
(`/settings`), select OpenAI or Claude protocol, enter the API key and optional
custom Base URL, then choose a model from the list or enter a model ID manually.
Fetch models and test the draft before saving. The status card shows the saved
configuration; a successful save applies to subsequent analysis requests.

`POST /api/settings/ai-config` accepts:

```json
{
  "provider": "openai",
  "api_key": "sk-your-api-key",
  "base_url": "https://api.openai.com/v1",
  "model": "gpt-4o-mini"
}
```

- `provider`: `openai` or `claude`; this selects the wire protocol, including for third party services.
- An empty/omitted `base_url` uses the protocol default. Claude defaults to
  `https://api.anthropic.com`; its requests append `/v1/messages`.
- `GET /api/settings/ai-config/status` returns configuration state, protocol,
  model, Base URL, AI availability and a masked key; it never returns the secret.
- `DELETE /api/settings/ai-config` removes saved credentials and persistently
  disables the environment fallback until a new configuration is saved.
- `POST /api/settings/ai-config/test` accepts the same body and makes a minimal
  generation request with the selected model. This may incur provider charges.
- `GET /api/settings/ai-config/models` fetches models for the saved configuration.
  `POST` at the same path accepts the draft body without saving it. Keys are
  never placed in query parameters.
- OpenAI models come from `{base_url}/models`; on failure the response contains
  `source: "fallback"` and a warning alongside common models. Claude returns
  a predefined list with `source: "predefined"`; custom model IDs remain usable.

Configuration JSON is Fernet encrypted at `/app/settings/ai_config.enc`.
`AI_SETTINGS_DIR` overrides the directory. `_cipher` uses an existing `fernet.key` before `SETTINGS_ENCRYPTION_KEY`;
without the file it uses a nonempty environment key, otherwise it generates `fernet.key`.
Set the environment key before the first production save. Merely setting it on a
deployment with `fernet.key` does not switch keys. Keep the effective key private and back it
up with the encrypted file; Docker Compose shares a persistent `api-settings`
volume. Legacy candidates are `OPENAI_KEY_FILE`, `AI_SETTINGS_DIR/openai_key.enc`, and
`AI_SETTINGS_DIR/openai-key.enc`. On legacy reads a nonempty environment key is
used directly, otherwise `_cipher` is used; this differs from the active-config
file-first precedence. Migration removes legacy files after saving the new file.
Do not change keys blindly; see [migration steps and risks](SECURITY_CONFIG.md#ai-配置加密与密钥迁移).
`OPENAI_API_KEY` remains a fallback when no file or deletion marker exists.
Claude supports analysis but does not provide the embedding endpoint used by
case storage and similarity search; those features require OpenAI protocol.

Legacy reads with `SETTINGS_ENCRYPTION_KEY` use that environment key; after migration,
active configuration reads follow the file-first `_cipher` priority above. Migration also recognizes
`openai-key.enc`, including the existing `api-settings` Compose volume. An
encrypted empty legacy key migrates to a persistent disabled marker. The
`load_openai_key` startup entry point remains available during integration.

AI settings success codes are 200 except DELETE (204). Invalid bodies return 422;
GET models without saved/effective configuration returns 400. Connection-test
HTTP errors and timeouts return 502. Model-list fetch errors return 200 with
fallback models and a warning. All settings routes require authentication.
Keys must contain 8–4096 printable non-whitespace ASCII characters; model names
are nonempty, at most 200 characters. Base URLs accept HTTP(S) without credentials,
query or fragment; production provider connections should use HTTPS.

### 市场快照的价格与成交量

`GET /api/v1/market`、`GET /api/v1/market/snapshot` 以及市场 WebSocket 的
`gainers` / `losers` 行包含 `last_price`（最近收盘价）与 `volume_24h`
（最近 24 小时成交量，单位为**合约张数**，不是美元）。两字段为 JSON 数字或
`null`，与 `change_percent` 使用相同的 24 小时 K 线查询。缓存版本为
`api:market:v4`。

## Minute mark/index history

Authenticated `GET /api/v1/mark-index/{symbol}` uses the history pagination and timezone-aware range filters above. It returns the UTC sampled minute, `mark_price`, nullable `index_price`, native `mark_timestamp`/nullable `index_timestamp`, and `receipt_timestamp`. There is one row per exchange/symbol/minute, retained seven days. It uses two bulk REST calls per minute, not additional WebSocket channels.

## 阶段与周期特征库

以下为需要 Bearer 会话的 GET 接口（2026-12-17 清理低价值页面后，`GET /api/features/cross-section`、`GET /api/movers` / `/api/movers/summary` / `/api/movers/{event_id}` 及 11 个仅服务旧页面的 `/api/opportunity-model/*` 只读接口已下线；`mover_events` 表与后台定时任务继续运行供选币排序与报告消费，`/api/desk`、`/api/picks/*` 与 `/api/library/cycles/open` 正常服务；保留 `GET /api/opportunity-model/phases/{symbol}` 供 `/markets/:symbol` 合约详情页使用）。

| 路径 | 返回与限制 |
| --- | --- |
| `/api/opportunity-model/phases/{symbol}` | 小时阶段历史，`days` 为 30–60、默认 60。按北京时间日期界定起点，最新行附分钟估计，未知合约返回 404，缓存 60 秒 |
| `/api/library/cycles` | 已完成上涨周期列表，支持 `symbol`、`type`、`rise_type`（`s1_slow`–`s5_other`）、`top_type`（`t1_blowoff`–`t5_other`）、`fall_type`（`f1_waterfall`–`f5_other`）、`limit`、`offset`；`rise_type`/`top_type` 筛选作用于 `library_cycles` 事后列；返回字段含 `rise_type`/`rise_type_source`（`live` 优先、缺失回退 `hindsight`）、`top_type`/`top_type_source`、`top_clear_reason`（仅实时）、`st_type_basis`、`fall_type`、`fall_type_basis`、`fall_metrics` |
| `/api/library/cycles/stats` | 已完成上涨周期汇总统计（按涨幅与类型分组），只读 5 秒超时 |
| `/api/library/cycles/open` | 进行中上涨周期列表（按 `trigger_at` 倒序，排除 BTC/ETH），支持内存 `symbol` 子串过滤；Redis 缓存 30 秒（`api:library:cycles:open:v1`，异常自动降级直查），只读事务 + `statement_timeout = '4s'` + `force_custom_plan`；附实时 1m 价格、起涨至今涨幅、距运行高点回撤、触发至今小时数、实时 `rise_type` / `top_type`（含 1h 内 `T3 平台破位`）及最高优先级活跃离场信号与 `t3_platform_warning` |
| `/api/library/cycles/rules` | 特征库「规则」总览（声明于 `/{cycle_id}` 之前），Redis 缓存 60 秒（`api:library:cycles:rules:v1`），只读事务 + `statement_timeout = '4s'`；返回提示横幅、非 BTC/ETH 分母（含 `st_full`/`st_insufficient`/`fall_labeled`）与 `涨法 S1–S5 → 见顶 T1–T5 → 下跌 F1–F5` 三层卡片（中文条件与角色、事后库统计与筛选参数、前瞻实测槽位 X2 / 火箭回落 / 纸面做空 / 实时事件统计与复查日期） |
| `/api/library/cycles/{cycle_id}` | 周期完整画像、时间段、小时序列、下跌形态标签与指标及 `rise_type`/`rise_type_source`、`top_type`/`top_type_source`、`top_clear_reason`、`st_type_basis`、`hindsight_rise_type`/`hindsight_top_type`，未找到返回 404 |

规则和字段见 [阶段](PHASES.md)、[见顶红灯](TOP_WARNING.md)、[见顶观察](TOP_WATCH.md) 和 [周期特征库](CYCLE_LIBRARY.md)。

## 交易台

| Method | Path | Authentication | Redis TTL |
| --- | --- | --- | --- |
| GET | `/api/desk` | Bearer session | 10 s (`api:desk:v14`, 慢路径 `api:desk:slow:v2` 60 s) |
| GET | `/api/desk/live/{symbol}` | Bearer session | 2 s (`api:desk:live:v1:{symbol}`) |
| GET | `/api/desk/chart/{symbol}?bar=1H` | Bearer session | 60 s per symbol and interval |
| GET | `/api/desk/picks` | Bearer session | 10 s (`api:desk:picks:v1`), `Cache-Control: no-store`, `status` (`ok`/`empty`/`late`/`failed`/`stale`/`never_ran`), 5m close bounded to 2h |
| GET | `/api/desk/picks/{id}` | Bearer session | 10 s (`api:desk:picks:detail:v1:{id}`), `Cache-Control: no-store` |

`GET /api/desk` 返回全市场快照，包含 `header`、`generated_at`、`market_minute_at`、`slow_cached_at`、`stars`、`extra_coins`、`feed`、`heat_mode`、`heat_end`、`heat` 与 `paper`。每颗星图合约包含实时 `rise_type` / `rise_metrics`（`s1_slow`、`s2_rocket`、`s3_retail_long`、`s4_build`）与 `top_type` / `top_metrics`（`t1_blowoff`、`t2_post_short`、`t3_platform`、`t4_long_crowd`，源自 `cycle_type_events` 活跃行并按 `T1 > T2 > T3 > T4` 取优）。分钟统计、过顶状态、爆仓热力与爆仓突发直接读取最新分钟行（含 provisional，`time >= now - 5m`），不再等待 `is_final`；`heat_end` 对齐最新分钟。较重的小时上下文（7 天成交量中位数、开放周期、30/60 天纸面统计、小时阶段基线）独立缓存 60 秒，快路径缓存 10 秒。

`GET /api/desk/live/{symbol}` 对选中合约执行单行索引查询（`SET LOCAL statement_timeout = '2s'`），校验合约名并限制回看窗口：最新成交价来自 `trades`（15 分钟内，缺失时回退到 30 分钟内最新 `market_features_1m.price_close`），资金费率来自 `funding_rates`（30 分钟内），散户多空比与大户持仓比来自 `long_short_ratios`（`period = '5m'`，30 分钟内），均附带时间戳与秒级延迟；接口不返回原始 `open_interest`（避免合约张数口径混淆，持仓量继续使用分钟级币本位值）。

### 交易台数据新鲜度

| 板块 / 指标 | 数据源 | 后端缓存 | 前端轮询（后台标签暂停） | 典型延迟 |
| --- | --- | --- | --- | --- |
| 选中币价格、最新资金费 | `trades`、`funding_rates` | 2 s | 5 s | 2–5 秒 |
| 选中币散户多空比 / 大户持仓比 | `long_short_ratios` (`5m`) | 2 s | 5 s | ≤ 5 分钟（源周期 5m） |
| 全市场星图、持仓量（币）、爆仓热力、别碰 | `market_features_1m`（含 provisional）、`top_warning_live` | 10 s | 15 s | 1–2 分钟 |
| 逼空中 / 空头拥挤状态 | `feature_hourly`（≤ 已发布小时）+ `market_features_1m` 部分小时叠加 | 10 s（每分钟更新） | 15 s | 1–2 分钟 |
| 24h 涨幅基线、7 天量比、开放周期、纸面统计 | `feature_hourly`、`library_cycles`、`top_watch`/`rocket` | 60 s | 15 s | 小时 / 1 分钟级 |

`GET /api/desk/chart/{symbol}` remains available as a backend endpoint (`1H`, `4H`, `1D`; invalid intervals or symbol formats return 422), though `/desk` no longer renders or polls the candle chart panel (per-contract charts live on `/markets/:symbol`).

Hosted CI records fixture payload sizes and TimescaleDB query plans in `backend/desk-query-plans.json` on the `ci-results` branch.

## 选币日志（仅记录，不下单）

| Method | Path | Authentication | Redis TTL |
| --- | --- | --- | --- |
| GET | `/api/picks/current?track=r1\|s1-slow\|s3-retail-long\|h2-squeeze\|h3-bico\|h1-funding` | Bearer session | 30 s (`api:picks:current:v4:{track}`) |
| GET | `/api/picks/history?days=7\|14\|30&track=r1\|s1-slow\|s3-retail-long\|h2-squeeze\|h3-bico\|h1-funding` | Bearer session | None |
| GET | `/api/picks/paper-short` | Bearer session | 60 s (`api:picks:paper_short:v1`) |
| GET | `/api/picks/slot-journal` | Bearer session | 60 s (`api:picks:slot_journal:v3`) |
| GET | `/api/picks/case-signals` | Bearer session | 60 s (`api:picks:case_signals:v1`) |

- `track` 默认 `r1`；仅接受 `r1`、`s1-slow`、`s3-retail-long` 及已停用只读轨道 `h2-squeeze`、`h3-bico`、`h1-funding`（不提供 `all`，其他值返回 422）。不同轨道严格按 `rules_version = track` 过滤，统计绝不混算。
- `GET /api/picks/current` 返回 `{ generated_at, rules_version, last_run_at, last_run_status, picks, tracks, hypothesis_count }`，列出该轨道近 24 小时入选记录（按 `picked_at` 倒序，最多 30 条）；`tracks` 为可选轨道元信息列表（含 `active` 标记，停用轨道排在末尾）；`hypothesis_count` 仅统计近 24 小时**活跃**假设轨道（`s1-slow`、`s3-retail-long`，排除已停用轨道）的记录总数。
- `GET /api/picks/history?days=7|14|30&track=...`（非法 `days` 或 `track` 返回 422）返回 `{ days, summary: { all, long, short }, picks, tracks }`（最多 500 条），`summary` 包含 `n`、`n_24h`、`hit_rate_24h`、`avg_ret_24h`、`avg_excess_24h`、`tp10`、`sl5`、`both`、`none`、`censored`。详细规则、假设轨道与去重总表见 [选币 Agent](PICK_AGENT.md) 与 [线上规则总表](RULES.md)。
- `GET /api/picks/paper-short` 返回前瞻纸面做空观察汇总 `{ review_date, min_n, groups }`（排除迁移前 `pre_deploy` 行），包含 `t4`（`T4 多头拥挤 (主)`）、`t2_e1a`（`T2 空头拥挤 (对照 · E1a)`）、`t2_e1b`（`T2 空头拥挤 (对照 · E1b)`）三组，每组给出 `n`、`win_rate`、`mean_net`、`mean_excess`、`censored`、`skipped`、`pending`、`sample_insufficient` 与 `badge`（`n < 30` 时为 `样本不足`）；复查日期 `2027-01-25`，不进 8 槽位也不下单。
- `GET /api/picks/slot-journal` 返回按方向与来源严格拆分的槽位日志汇总 `{ review_date, min_n, x2, short_e1a, by_source, legacy_24h }`：`x2` 与 `legacy_24h` 仅统计做多槽位（`direction='long'`，`x2` 排除 `pre_deploy`，`baseline_label` = `同小时山寨基准（−10%止损/48h，无见顶离场）`）；`short_e1a` 独立统计做空 T4 槽位（`direction='short'`，复用 `cycle_watch` E1a 计分器与 `+20%止损/48h` 山寨做空基准，绝不与做多混算）；`by_source` 按 `feature`/`case`/`both` 分别拆分 `long_x2` 与 `short_e1a`，复查日期 `2027-01-25`。
- `GET /api/picks/case-signals` 返回因果案例相似打分影子汇总 `{ review_date, min_n, k, min_pool_cycles, long, short }`，每侧提供 `scored_n`、`fires_n` 及严格拆分的 `live_1m`（`1m_live` 实盘前瞻）与 `hourly_backfill`（历史回填）成熟触发统计（`matured_fires_n`、`win_rate`、`mean_net`、`mean_excess`、`sample_insufficient`、`badge`，`n < 30` 标 `样本不足`），复查日期 `2027-01-25`。

## 候选池、Jev 密钥与 OKX 实盘自动交易

| Method | Path | Authentication | Notes |
| --- | --- | --- | --- |
| GET | `/api/picks/slots` | Bearer session | 10 s Redis 缓存（`api:picks:slots:v5`）；返回候选池 `slots`（含 `direction`、`source`、`case_disagree`、`case_hint`、`jev_visible`、`not_listed`）、Jev `jev-v3` 最新选择与按多/空分列的 v3 影子计分板（`scoreboard.v3`） |
| GET | `/api/settings/jev-config/status` | Bearer session | `Cache-Control: no-store`；返回 Jev Key 配置状态与末 4 位掩码（独立于 DeepSeek） |
| POST | `/api/settings/jev-config` | Bearer session | `Cache-Control: no-store`；加密保存 Jev API Key 至 `jev_config.enc` |
| DELETE | `/api/settings/jev-config` | Bearer session | `Cache-Control: no-store`；204 清除 Jev Key 并写入 `jev_config.disabled` |
| GET | `/api/exchanges/okx/bot/live-auto` | Bearer session | 仅支持 OKX 实盘（`env='live'`）；返回 `armed`、多空方向开关、`order_source`（`'jev' \| 'rule_top2'`，默认 `'jev'`）、`long_leverage` / `short_leverage`（各 `1..20`，`auto_leverage` 同步 `long_leverage` 兼容旧版）、`max_leverage`（`20`）、`safe_leverage`（`{"long": 7, "short": 4}`）、`sizing_mode`（`"equal_split"`）、`jev_max_positions` / `max_positions`（`1..5`，默认 `5`）、`daily_loss_pct`（`0.01..0.20`，默认 `0.03`）、`cooldown_hours`（`1..168`，默认 `24`）、`pct` / `max_notional_usdt`（兼容字段，实盘下单忽略，无 100U 上限）、最多 5 仓实盘持仓（仅止损 `sl_px`，多单实时离场信号状态）与近 10 笔已平仓记录（原 `/bot`、`/bot/jev` 模拟盘接口与手动交易接口已移除并返回 404；`env=demo` 在密钥/账户接口返回 422） |
| PUT | `/api/exchanges/okx/bot/live-auto` | Bearer session | 切换实盘自动交易开关、多空方向、`order_source`、`long_leverage` / `short_leverage`（`1..20`）、`jev_max_positions`（`1..5`）、`daily_loss_pct`（`0.01..0.20`）、`cooldown_hours`（`1..168`）与兼容字段 `pct`（开启或运行中提高风险——新增方向/切换来源/提高任一杠杆/提高持仓数/提高日亏上限/缩短冷却——需确认口令 `开启实盘自动交易`；降低风险无需口令） |
| POST | `/api/exchanges/okx/bot/live-auto/stop` | Bearer session | 立即停止实盘自动交易（`disarm_reason='user_stop'`），保留交易所端已有止损单与平仓对账 |

详见 [JEV.md](JEV.md) 与 [PICK_AGENT.md](PICK_AGENT.md)。
