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

Feature storage is separate: `market_features_1m` retains 60 days. After the
retirement migration, the only feature aggregate is the status-aware
`market_features_status_1h` used by cross-section sums, with no retention policy.
The status-blind `market_features_5m` / `_1h` / `_1d` are retired; no API reads
them. There is currently no feature archive beyond 60 days. Any future archive
must include per-source valid-minute counts and aggregate values only from valid
rows. See [feature aggregate retirement](FEATURE_AGGREGATES.md).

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

## GET `/api/opportunity-model/top-warnings`

需要登录，Redis 缓存 5 分钟。返回 `bar_open`、`bar_close`（带时区的时间，首轮前为 null）及 `run`（`status`、`finished_at`、`next_at`）。状态为 `waiting`、`running`、`ok`、`partial`、`failed` 或 `stale`。下一时间为已安排的重试或下一次每日计算。

- `lit` 为最近 3 根日线的红灯，按日期倒序；含 `symbol`、北京时间收盘 `date`、`first`、`close`、涨幅 `rise`、`ls_min`、`ls`、`ls_multiple`、`tp_max`、`tp`、回落比例 `tp_drop`，以及从亮灯收盘至最近两天内最新已收盘分钟特征价的涨跌 `since`，没有价格时为 null。
- `watch` 为最新日线满足拉升但未亮灯的合约；含 `symbol`、`date`、`close`、`rise`、`retail` 和 `top`。每个条件包含 `current`、`needed`、`met`，缺比值时用 null。
- `history` 为最近 60 根日线的首次红灯；含 `symbol`、`date`、`close`、`change_1d`、`change_3d`、`change_7d`。到期前或缺对应分钟价时，收益为 null。

涨跌幅和回落比例用小数表示。详见 [见顶红灯](TOP_WARNING.md)。

## GET `/api/opportunity-model/phases`

Requires a Bearer session. Cached in Redis for 600 seconds. Returns `bar_open`
(the latest stored Beijing daily bar), `run` (latest attempt with its bar, start,
finish and status), `counts` (including `insufficient`), and `rows` ordered by symbol.
Before the first run, the bar and run are null and the rows are empty.

Each row has `symbol`, `bar_open`, `status`, `phase` and its joint numbers.
Phases are `range` (未起爆), `launch`, `rally`, `pullback` and `decline`.
Rows with insufficient observations have a null phase. Multiples (`price_x`,
`vol_x`) and fractions (`drawdown`, `oi_vs_launch`, `oi_vs_peak`,
`fund_1d`, `fund_14d`) are numeric. The legacy fields `range30`, `vshrink`,
and `oi30` are null.
`oi_usd` is in USD. `ls` and `tp` are account and top-trader position
ratios, and the `_pre` fields refer to the bar before launch. Cycle details
include `base`, `launch_bar`, `day_in_cycle`, `peak_bar`, `peak_close`,
`days_since_peak` and `doubled`. Missing or inapplicable numbers are null.
Daily bars open at 16:00 UTC. Realized funding is summed over the half-open
daily interval. The scheduler attempts collection at 16:25, 16:55 and 17:40 UTC.
History accumulates through the daily job, which keeps the latest 60 daily bars.

## GET `/api/opportunity-model/phases/{symbol}`

Requires a Bearer session. Cached in Redis for 600 seconds per symbol and
`days`. The `days` query parameter accepts 30–60 and defaults to 60.
Returns `symbol` and up to `days` stored `rows`, newest first, with the same row schema as
the list endpoint. Known contracts without phase history return empty rows.
Unknown contracts return 404.

## GET `/api/opportunity-model/cycles`

Requires a Bearer session. Cached in Redis for 600 seconds per filter and
limit. Optional filters are `status=open|closed` and `doubled=true|false`;
`limit` accepts 1–1000 and defaults to 1000. Returns `rows` in descending
launch order and `summary` over all matching cycles before the limit.

Each row includes the symbol, launch and peak bars, base, peak close and
multiple, days to peak (0 for a peak on launch day), first pullback and decline bars,
maximum drawdown, end bar and reason (`base` or `time`), status, doubled flag,
and days in cycle. Open cycles have null end fields. Cycles are derived from
retained phase history and leave the library when their launch bar expires.
The `l_`, `p_`, and `d_` fields contain the launch, peak, and first-decline
snapshots. Missing or insufficient snapshots have null fields.

The summary has `count`, `doubled`, `open`, `median_days_to_peak`,
`median_peak_x`, and `history_from` (the oldest stored phase bar across all
symbols). Medians are null for an empty result.

## 交易台

| Method | Path | Authentication | Redis TTL |
| --- | --- | --- | --- |
| GET | `/api/desk` | Bearer session | 30 s (`api:desk:v3`) |
| GET | `/api/desk/chart/{symbol}?bar=1H` | Bearer session | 60 s per symbol and interval |

`GET /api/desk` returns `header` (contract count, latest final minute, bot setting and pipeline health inputs), `watch`, `radar`, `up`, `up_hour`, `backtest`, `bot`, `log`, `coins` and `curve`. The latest stats come from the newest final row per symbol in the five-minute lookback. Ratios, funding and OI with a source status other than `VALID` are null. Funding and returns are decimal fractions and OI and demo PnL are in USD and USDT respectively. Timestamps are timezone-aware and the desk displays them in Beijing time. Desk `watch`, `up` and `radar` items include a nullable `phase` row from the latest phase bar, matched by symbol.

`bot.signals` reuses the bot trade summary for all recorded signals settled against real market data. `curve` starts at zero and sums those signal returns in signal order. Per-coin results and the log use real-market replay for filled orders and signal settlement for skipped or failed orders. The log has at most 20 records.

The chart accepts `1H`, `4H`, and `1D`. Invalid intervals or symbol formats return 422. A valid symbol without data returns empty buckets and markers. The response has `symbol`, `bar`, `buckets`, `watch_line` and `markers`. Buckets use UTC-aligned intervals and contain up to 56 slots with prices aggregated from final minutes. Missing buckets and strip values are null. The watch line uses twice the 30-day low from the warning snapshot. Markers show demo entries and real-market replay exits. The exit marker includes `real_kind` (`tp`, `sl`, or `time`).

Hosted CI records fixture payload sizes and TimescaleDB query plans in `backend/desk-query-plans.json` on the `ci-results` branch.
