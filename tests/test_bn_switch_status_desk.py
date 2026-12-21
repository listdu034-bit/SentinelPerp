"""Pure unit tests for Binance switch status, pipeline, desk, and cache prefixing.

Zero cryptofeed imports (runs in both `full` CI job and `bn_test.sh`), zero DB/network.
"""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.api import pipeline, quality_overview
from backend.api.dependencies import get_db, get_redis
from backend.api.routes import desk, library_cycles, picks, quality, status
from backend.api.schemas import PipelineStatusResponse
from backend.binance.features import LIVE_HOURLY_START, LIVE_MINUTE_START
from backend.features.quality_state import QUEUE_QUERIES
from backend.opportunities.cycle_watch_read import RocketTally
from backend.opportunities.slots import PICK_SLOTS_REDIS_KEY
from backend.opportunities.top_watch_read import Tally as TopWatchTally
from backend.opportunities.top_watch_read import TopWatch

NOW = datetime(2026, 12, 21, 14, 12, 0, tzinfo=timezone.utc)
FINAL = NOW - timedelta(minutes=7)
LATEST = NOW - timedelta(minutes=1)


class FakeRedis:
    def __init__(
        self, values: dict[str, str] | None = None, ttls: dict[str, int] | None = None
    ):
        self.values: dict[str, str] = dict(values or {})
        self.ttls: dict[str, int] = dict(ttls or {})
        self.get_calls: list[str] = []
        self.set_calls: list[tuple[str, int | None]] = []
        self.lrange_calls: list[str] = []
        self.published: list[tuple[str, str]] = []
        self.fail_get: Exception | None = None

    async def get(self, key: str):
        self.get_calls.append(key)
        if self.fail_get is not None:
            raise self.fail_get
        return self.values.get(key)

    async def set(self, key: str, value: str, *, ex: int | None = None):
        self.set_calls.append((key, ex))
        self.values[key] = value
        return True

    async def pttl(self, key: str):
        if key not in self.values:
            return -2
        return self.ttls.get(key, 55000)

    async def lrange(self, key: str, start: int, end: int):
        self.lrange_calls.append(key)
        return []

    async def info(self, section: str = "memory"):
        return {"used_memory": 4096}

    async def dbsize(self):
        return len(self.values)

    async def publish(self, channel: str, payload: str):
        self.published.append((channel, payload))


def _bn_collector_status() -> dict:
    ts = (NOW - timedelta(seconds=3)).timestamp()
    return {
        "owner": True,
        "active_symbols": 512,
        "observation_symbols": ["MEME-USDT-SWAP"],
        "connections": {
            "klines-0": {
                "group": "klines",
                "open": True,
                "received": 1200,
                "last_message": ts,
            },
            "mark-0": {
                "group": "mark",
                "open": True,
                "received": 900,
                "last_message": ts,
            },
            "liquidations-0": {
                "group": "liquidations",
                "open": True,
                "received": 0,
                "last_message": None,
            },
        },
        "liquidation_silence_warning": False,
        "datasets": {
            "kline_1m": {
                "last_closed_minute": LATEST.isoformat(),
                "rows": 51200,
                "dropped": 0,
                "dropped_failed": 0,
                "missing_last_minute": 0,
            },
            "mark_1m": {
                "last_closed_minute": LATEST.isoformat(),
                "rows": 51100,
                "dropped": 0,
                "dropped_failed": 0,
                "missing_last_minute": 1,
            },
            "book": {
                "last_closed_minute": LATEST.isoformat(),
                "rows": 51000,
                "dropped": 0,
                "dropped_failed": 0,
                "missing_last_round": 2,
                "skipped_rounds": 0,
                "skipped_weight": 0,
                "round_seconds": 14.2,
            },
            "ratios": {
                "last_closed_minute": LATEST.isoformat(),
                "rows": 10000,
                "dropped": 0,
                "dropped_failed": 0,
                "failed_last_round": 0,
                "left_out": 3,
            },
        },
        "used_weight_1m": 320,
        "last_error": None,
        "last_error_at": None,
    }


def _bn_features_status(
    *, last_error: str | None = None, last_error_at: str | None = None
) -> dict:
    return {
        "last_minute": LATEST.isoformat(),
        "final_minute": FINAL.isoformat(),
        "coins": 512,
        "seconds_per_tick": 4.25,
        "backlog_minutes": 0,
        "oi_stale_event_coins": 1,
        "last_error": last_error,
        "last_error_at": last_error_at,
    }


def _pipeline_records(
    *, stamp: datetime | None = None, size: int = 512, tls_not_collected: bool = True
):
    rows = []
    for key in pipeline.SOURCES:
        if key == "liq":
            st = "OBSERVED"
        elif key == "tls" and tls_not_collected:
            st = "NOT_COLLECTED"
        else:
            st = "VALID"
        row = dict(
            source=key,
            status=st,
            count=size,
            final_count=size,
            quality_sum=float(size),
            quality_count=size,
            symbols=512,
        )
        if stamp is not None:
            row["time"] = stamp
        rows.append(row)
    return rows


def _make_live_db(*, minute_price: float | None = 99.5, funding: float | None = 0.0001):
    queries: list[str] = []

    class _DB:
        @asynccontextmanager
        async def transaction(self, **kwargs):
            yield self

        async def execute(self, sql, *args, **kwargs):
            queries.append(sql)

        async def fetchrow(self, sql, *args, **kwargs):
            queries.append(sql)
            if sql == desk.LIVE_TRADE_SQL:
                raise AssertionError("Binance live coin must NEVER query trades")
            if sql == desk.LIVE_MINUTE_PRICE_SQL:
                return (
                    {"price": minute_price, "time": NOW - timedelta(minutes=1)}
                    if minute_price is not None
                    else None
                )
            if sql == desk.LIVE_FUNDING_SQL:
                return (
                    {"funding_rate": funding, "time": NOW - timedelta(minutes=2)}
                    if funding is not None
                    else None
                )
            if sql == desk.LIVE_LS_SQL:
                return None
            return None

    return _DB(), queries


async def test_read_live_coin_binance_quotes_candles_only_and_fallbacks():
    quote_time = NOW - timedelta(seconds=4)
    redis = FakeRedis(
        {
            desk.BINANCE_QUOTES_KEY: json.dumps(
                {
                    "updated_at": NOW.isoformat(),
                    "quotes": {
                        "BTC-USDT-SWAP": [88500.25, quote_time.isoformat()],
                        "MEME-USDT-SWAP": [0.01234, quote_time.isoformat()],
                    },
                }
            )
        }
    )

    # 1) Normal coin gets live quote from Redis with price_source="trade"
    db, queries = _make_live_db(minute_price=88400.0)
    res = await desk.read_live_coin(
        db, "BTC-USDT-SWAP", NOW, redis=redis, venue="binance"
    )
    assert res.price == 88500.25
    assert res.price_at == quote_time
    assert res.price_age_seconds == 4
    assert res.price_source == "trade"
    assert res.funding == 0.0001
    assert desk.LIVE_TRADE_SQL not in queries
    assert desk.LIVE_MINUTE_PRICE_SQL not in queries

    # 2) candles_only observation coin ALSO gets live quote with price_source="trade"
    db_obs, _ = _make_live_db(minute_price=None, funding=None)
    res_obs = await desk.read_live_coin(
        db_obs, "MEME-USDT-SWAP", NOW, redis=redis, venue="binance"
    )
    assert res_obs.price == 0.01234
    assert res_obs.price_source == "trade"
    assert res_obs.funding is None

    # 3) Missing symbol in quotes -> falls back to LIVE_MINUTE_PRICE_SQL ("minute")
    db_miss, queries_miss = _make_live_db(minute_price=42.5)
    res_miss = await desk.read_live_coin(
        db_miss, "ETH-USDT-SWAP", NOW, redis=redis, venue="binance"
    )
    assert res_miss.price == 42.5
    assert res_miss.price_source == "minute"
    assert desk.LIVE_MINUTE_PRICE_SQL in queries_miss

    # 4) Stale quote (>15m old) -> falls back to minute close
    stale_time = NOW - timedelta(minutes=16)
    stale_redis = FakeRedis(
        {
            desk.BINANCE_QUOTES_KEY: json.dumps(
                {
                    "updated_at": stale_time.isoformat(),
                    "quotes": {"BTC-USDT-SWAP": [80000.0, stale_time.isoformat()]},
                }
            )
        }
    )
    db_stale, _ = _make_live_db(minute_price=88450.0)
    res_stale = await desk.read_live_coin(
        db_stale, "BTC-USDT-SWAP", NOW, redis=stale_redis, venue="binance"
    )
    assert res_stale.price == 88450.0
    assert res_stale.price_source == "minute"

    # 5) Redis down -> falls back to minute close without raising
    down_redis = FakeRedis()
    down_redis.fail_get = OSError("redis unavailable")
    db_down, _ = _make_live_db(minute_price=88410.0)
    res_down = await desk.read_live_coin(
        db_down, "BTC-USDT-SWAP", NOW, redis=down_redis, venue="binance"
    )
    assert res_down.price == 88410.0
    assert res_down.price_source == "minute"


async def test_known_symbol_parameterizes_exchange_and_prefixes_instruments_cache():
    assert "exchange = $4" in desk.KNOWN_SYMBOL_SQL
    assert "exchange = $4 AND time >= $2" in desk.KNOWN_SYMBOL_SQL
    assert "SELECT 1 FROM feature_hourly WHERE symbol = $1" in desk.KNOWN_SYMBOL_SQL
    assert "'OKX'" not in desk.KNOWN_SYMBOL_SQL

    seen_args: list[tuple] = []

    class _DB:
        @asynccontextmanager
        async def transaction(self, **kwargs):
            yield self

        async def execute(self, sql, *args, **kwargs):
            return None

        async def fetchval(self, sql, *args, **kwargs):
            seen_args.append(args)
            return True

    for venue, expected_exch, expected_key in (
        ("binance", "BINANCE", "binance:api:instruments"),
        ("okx", "OKX", "api:instruments"),
    ):
        req = SimpleNamespace(
            app=SimpleNamespace(
                state=SimpleNamespace(settings=SimpleNamespace(venue=venue))
            )
        )
        redis = FakeRedis()
        ok = await desk._is_known_symbol(req, _DB(), redis, "BTC-USDT-SWAP", NOW)
        assert ok is True
        assert redis.get_calls == [expected_key]
        assert len(seen_args[-1]) == 4
        assert seen_args[-1][3] == expected_exch


async def test_pipeline_status_binance_healthy_without_okx_and_tls_not_collected():
    bn_status = _bn_collector_status()
    feat_status = _bn_features_status(
        last_error="transient oi lag",
        last_error_at=(NOW - timedelta(minutes=2)).isoformat(),
    )
    redis = FakeRedis(
        {
            pipeline.BINANCE_STATUS_KEY: json.dumps(bn_status),
            pipeline.BINANCE_FEATURES_STATUS_KEY: json.dumps(feat_status),
        },
        ttls={
            pipeline.BINANCE_STATUS_KEY: 56_000,  # age = 4s
            pipeline.BINANCE_FEATURES_STATUS_KEY: 165_000,  # age = 15s
        },
    )

    async def _fetch(sql, start, end, *, timeout):
        if sql == pipeline.WINDOW_SQL:
            return _pipeline_records(stamp=FINAL, tls_not_collected=True)
        return _pipeline_records(size=512 * 60, tls_not_collected=True)

    db = SimpleNamespace(
        fetchrow=AsyncMock(
            return_value={
                "latest_minute": LATEST,
                "latest_final_minute": FINAL,
                "provisional_rows": 512 * 6,
            }
        ),
        fetch=AsyncMock(side_effect=_fetch),
    )

    result = await pipeline.pipeline_status(db, redis, NOW, venue="binance")
    assert result.venue == "binance"
    assert result.degraded is False
    assert result.expected_symbols == 512
    assert result.collector is not None
    assert result.collector.instruments == 512
    assert result.collector.heartbeat_age_seconds == pytest.approx(4.0)
    assert result.collector.trade_shards is None
    assert result.collector.book_process is None
    assert result.collector.write == {
        "paused": False,
        "pause_count": 0,
        "dropped": 0,
        "dropped_failed": 0,
    }
    assert result.collector.book_rest["not_reached"] == 2
    assert result.collector.long_short["catchup_still_missing"] == 3
    assert result.collector.datasets["kline_1m"]["missing_last_minute"] == 0
    assert result.collector.features["coins"] == 512
    assert result.collector.features["feature_delay_seconds"] == pytest.approx(60.0)
    assert result.collector.last_error == "transient oi lag"
    assert "collector:status" not in redis.get_calls

    # tls=NOT_COLLECTED must NOT count as non_valid
    assert result.sources["tls"] == {"NOT_COLLECTED": 512}
    assert result.minutes[-1].non_valid["tls"] == 0
    assert all(h.non_valid["tls"] == 0 for h in result.hours)

    # Venue-prefixed cache keys used for both snapshot and hourly keys
    written_keys = [k for k, _ in redis.set_calls]
    assert "binance:api:status:pipeline:v2" in written_keys
    assert any(k.startswith("binance:api:status:pipeline:hour:") for k in written_keys)
    assert "api:status:pipeline:v2" not in written_keys


async def test_system_status_and_market_snapshot_schema_filter_and_cache_prefix():
    redis = FakeRedis(
        {
            pipeline.BINANCE_STATUS_KEY: json.dumps(_bn_collector_status()),
            pipeline.BINANCE_FEATURES_STATUS_KEY: json.dumps(_bn_features_status()),
        }
    )
    db = SimpleNamespace(
        fetch=AsyncMock(
            return_value=[
                {"name": "candles", "count": 50000, "bytes": 16384},
                {"name": "market_features_1m", "count": 48000, "bytes": 32768},
                {"name": "trades", "count": 0, "bytes": 0},
            ]
        ),
        fetchval=AsyncMock(return_value=4),
    )

    res_bn = await status.system_status(db, redis, venue="binance")
    assert "degraded" not in res_bn.database
    assert res_bn.collector["venue"] == "binance"
    assert res_bn.collector["active_symbols"] == 512
    assert res_bn.collector["features"]["coins"] == 512
    assert "trade_shards" not in res_bn.collector
    assert "collector:status" not in redis.get_calls
    assert res_bn.collection["candles"]["count"] == 50000
    assert res_bn.collection["trades"]["count"] == 0

    # Verify SQL filters chunks by hypertable_schema and resolves schema via to_regclass
    sql_bn, names_bn, rels_bn = db.fetch.call_args.args
    assert "to_regclass(t.target_rel)" in sql_bn
    assert "ch.hypertable_schema = t.schema AND ch.hypertable_name = t.rel" in sql_bn
    bn_map = dict(zip(names_bn, rels_bn))
    assert bn_map["candles"] == "public.bn_kline_1m"
    assert bn_map["market_features_1m"] == "bn.market_features_1m"
    assert bn_map["quality_logs"] == "bn.quality_logs"
    assert bn_map["trades"] == "bn.trades"
    assert bn_map["long_short_ratios"] == "public.bn_ratios_5m"
    assert bn_map["feature_hourly"] == "bn.feature_hourly"
    assert redis.set_calls[-1][0] == "binance:api:status:v3"

    # OKX path resolves all tables in public and keeps unprefixed cache key
    redis_okx = FakeRedis()
    db_okx = SimpleNamespace(
        fetch=AsyncMock(return_value=[]),
        fetchval=AsyncMock(return_value=2),
    )
    await status.system_status(db_okx, redis_okx, venue="okx")
    _, names_okx, rels_okx = db_okx.fetch.call_args.args
    assert all(rel == f"public.{name}" for name, rel in zip(names_okx, rels_okx))
    assert redis_okx.set_calls[-1][0] == "api:status:v3"

    # market_snapshot prefixes cache key on Binance, unprefixed on OKX
    @asynccontextmanager
    async def _tx():
        yield

    db_mkt = SimpleNamespace(
        transaction=_tx,
        execute=AsyncMock(),
        fetch=AsyncMock(return_value=[]),
        fetchval=AsyncMock(return_value=3),
    )
    await status.market_snapshot(db_mkt, redis, venue="binance")
    assert "binance:api:market:v4" in redis.values
    await status.market_snapshot(db_mkt, redis_okx, venue="okx")
    assert "api:market:v4" in redis_okx.values


async def test_read_desk_binance_metadata_and_fresh_start_empty_data(monkeypatch):
    async def _fake_pipeline(db, redis, now, *, venue="okx"):
        return PipelineStatusResponse(time=now, venue=venue)

    async def _fake_warnings(db, now, *, include_history):
        return SimpleNamespace(lit=[], watch=[], history=[])

    async def _fake_phase_rows(db, now):
        return []

    async def _fake_attach_live(db, rows, now):
        return None

    async def _fake_rockets(db, now):
        empty = RocketTally(
            n=0,
            scored=0,
            mean_x1=None,
            mean_x2=None,
            mean_rand_x1=None,
            mean_rand_x2=None,
            win_share_x1=None,
        )
        return [], empty, empty

    async def _fake_top_watch(db, now):
        return TopWatch(
            signals=[],
            tally=TopWatchTally(
                n=0,
                resolved=0,
                win=0,
                lose=0,
                neither=0,
                mean_short_return_24h=None,
            ),
        )

    async def _fake_empty_list(*args, **kwargs):
        return []

    async def _fake_empty_dict(*args, **kwargs):
        return {}

    monkeypatch.setattr(desk, "pipeline_status", _fake_pipeline)
    monkeypatch.setattr(desk, "read_top_warnings", _fake_warnings)
    monkeypatch.setattr(desk, "latest_phase_rows", _fake_phase_rows)
    monkeypatch.setattr(desk, "attach_live", _fake_attach_live)
    monkeypatch.setattr(desk, "read_rockets", _fake_rockets)
    monkeypatch.setattr(desk, "read_top_watch", _fake_top_watch)
    monkeypatch.setattr(desk, "read_active_squeeze", _fake_empty_list)
    monkeypatch.setattr(desk, "read_active_cycle_types", _fake_empty_list)
    monkeypatch.setattr(desk, "read_open_cycle_highs", _fake_empty_dict)

    class _EmptyDB:
        def __init__(self, bot_row=None, first_hour=None):
            self._bot_row = bot_row
            self._first_hour = first_hour
            self.fetchval_calls = 0

        @asynccontextmanager
        async def transaction(self, **kwargs):
            yield self

        async def execute(self, sql, *args, **kwargs):
            return None

        async def fetch(self, sql, *args, **kwargs):
            return []

        async def fetchrow(self, sql, *args, **kwargs):
            return self._bot_row

        async def fetchval(self, sql, *args, **kwargs):
            self.fetchval_calls += 1
            return self._first_hour

    armed_bot = {
        "jev_enabled": True,
        "allow_long": True,
        "allow_short": True,
        "disarm_reason": None,
    }
    redis = FakeRedis()
    res = await desk.read_desk(_EmptyDB(armed_bot), redis, NOW, venue="binance")
    assert res.header.venue == "binance"
    assert res.header.data_since == "2026-12-21T08:42:00Z"
    assert res.header.history_hours == round(
        (NOW - LIVE_MINUTE_START).total_seconds() / 3600.0, 1
    )
    assert res.header.trading_disabled_reason == "当前数据源为币安，OKX 下单已停用"
    assert res.header.bot_state == "paused"
    assert res.header.bot_enabled is False
    assert res.header.bot_paused is True
    assert res.header.bot_directions is None
    assert res.header.bot_disarm_reason is None
    assert res.stars == []
    assert res.feed == []
    assert res.heat == []
    assert res.default_symbol is None
    assert "binance:api:desk:slow:v2" in redis.values

    # OKX defaults keep optional metadata None, unprefixed cache key, and live bot state
    redis_okx = FakeRedis()
    res_okx = await desk.read_desk(_EmptyDB(armed_bot), redis_okx, NOW, venue="okx")
    assert res_okx.header.venue == "okx"
    assert res_okx.header.data_since is None
    assert res_okx.header.history_hours is None
    assert res_okx.header.trading_disabled_reason is None
    assert res_okx.header.bot_state == "running"
    assert res_okx.header.bot_enabled is True
    assert res_okx.header.bot_paused is False
    assert res_okx.header.bot_directions == "多空"
    assert "api:desk:slow:v2" in redis_okx.values

    # Pre-publish first_hour == LIVE_HOURLY_START still reports LIVE_MINUTE_START
    redis_live_only = FakeRedis()
    res_live = await desk.read_desk(
        _EmptyDB(armed_bot, first_hour=LIVE_HOURLY_START),
        redis_live_only,
        NOW,
        venue="binance",
    )
    assert res_live.header.data_since == "2026-12-21T08:42:00Z"
    assert res_live.header.history_hours == round(
        (NOW - LIVE_MINUTE_START).total_seconds() / 3600.0, 1
    )

    # Published archive history: data_since/history_hours come from min(hour) & cache!
    archive_start = datetime(2026, 11, 5, 0, 0, tzinfo=timezone.utc)
    redis_pub = FakeRedis()
    db_pub = _EmptyDB(armed_bot, first_hour=archive_start)
    res_pub1 = await desk.read_desk(db_pub, redis_pub, NOW, venue="binance")
    assert res_pub1.header.data_since == "2026-11-05T00:00:00Z"
    assert res_pub1.header.history_hours == round(
        (NOW - archive_start).total_seconds() / 3600.0, 1
    )
    assert db_pub.fetchval_calls == 1
    # Second call uses cached SlowSnapshot without re-querying min(hour)
    res_pub2 = await desk.read_desk(db_pub, redis_pub, NOW, venue="binance")
    assert res_pub2.header.data_since == "2026-11-05T00:00:00Z"
    assert db_pub.fetchval_calls == 1


async def test_quality_overview_binance_skips_okx_integrity_and_prefixes_keys():
    redis = FakeRedis()
    empty_queue = {
        "feature": {
            "symbols": 0,
            "minutes": 0,
            "oldest_minute": None,
            "oldest_pending_since": None,
        },
        "basis": {"rows": 0, "oldest": None},
        "cvd": {"rows": 0, "oldest_day": None},
        "liquidation": {"rows": 0, "oldest_pending_since": None},
    }

    async def _fetchrow(sql, *, timeout):
        key = next(k for k, q in QUEUE_QUERIES.items() if sql == q)
        return empty_queue[key]

    db = SimpleNamespace(
        fetchrow=AsyncMock(side_effect=_fetchrow),
        fetchval=AsyncMock(return_value=0),
        fetch=AsyncMock(return_value=[]),
    )

    res = await quality_overview.quality_overview(db, redis, NOW, venue="binance")
    assert res.degraded is False
    assert res.integrity.runs == []
    assert res.integrity.latest is None
    assert redis.lrange_calls == ["binance:integrity:runs"]
    assert "integrity:runs" not in redis.lrange_calls
    written = [k for k, _ in redis.set_calls]
    assert "binance:api:quality:overview:v2" in written
    assert any(k.startswith("binance:api:quality:hour:") for k in written)


def test_picks_library_quality_routes_use_venue_prefixed_redis_keys(monkeypatch):
    app = FastAPI()
    app.state.settings = SimpleNamespace(venue="binance", jev_config=lambda: None)
    app.include_router(picks.router, prefix="/api")
    app.include_router(library_cycles.router, prefix="/api")
    app.include_router(quality.router, prefix="/api/v1")

    redis = FakeRedis()
    db = SimpleNamespace(
        fetchrow=AsyncMock(return_value=None), fetch=AsyncMock(return_value=[])
    )
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_redis] = lambda: redis

    monkeypatch.setattr(
        picks,
        "read_paper_short_summary",
        AsyncMock(
            return_value=picks.PaperShortSummary(
                review_date="2026-12-21", min_n=10, groups=[]
            )
        ),
    )
    monkeypatch.setattr(
        picks,
        "read_case_signals_summary",
        AsyncMock(
            return_value=picks.CaseSignalsSummary(
                review_date="2026-12-21",
                min_n=10,
                k=5,
                min_pool_cycles=5,
                long={
                    "side": "long",
                    "scored_n": 0,
                    "fires_n": 0,
                    "live_1m": {"matured_fires_n": 0, "sample_insufficient": True},
                    "hourly_backfill": {
                        "matured_fires_n": 0,
                        "sample_insufficient": True,
                    },
                },
                short={
                    "side": "short",
                    "scored_n": 0,
                    "fires_n": 0,
                    "live_1m": {"matured_fires_n": 0, "sample_insufficient": True},
                    "hourly_backfill": {
                        "matured_fires_n": 0,
                        "sample_insufficient": True,
                    },
                },
            )
        ),
    )
    monkeypatch.setattr(
        picks, "read_jev_scoreboard", AsyncMock(return_value=picks.ShadowScoreboard())
    )
    monkeypatch.setattr(
        library_cycles,
        "read_open_cycles",
        AsyncMock(return_value={"cycles": [], "total": 0}),
    )
    monkeypatch.setattr(
        library_cycles, "read_library_rules", AsyncMock(return_value={"rules": []})
    )

    with TestClient(app) as client:
        assert client.get("/api/picks/paper-short").status_code == 200
        assert client.get("/api/picks/case-signals").status_code == 200
        slots_resp = client.get("/api/picks/slots")
        assert slots_resp.status_code == 200
        assert slots_resp.json()["venue"] == "binance"
        assert slots_resp.json()["trading_disabled"] is True
        assert client.get("/api/library/cycles/open").status_code == 200
        rules_resp = client.get("/api/library/cycles/rules")
        assert rules_resp.status_code == 200
        assert rules_resp.json()["venue"] == "binance"

    assert f"binance:{picks.PAPER_SHORT_CACHE_KEY}" in redis.values
    assert f"binance:{picks.CASE_SIGNALS_CACHE_KEY}" in redis.values
    assert f"binance:{picks.SLOTS_CACHE_KEY}" in redis.values
    assert f"binance:{PICK_SLOTS_REDIS_KEY}" in redis.get_calls
    assert f"binance:{library_cycles.OPEN_CYCLES_CACHE_KEY}" in redis.values
    assert f"binance:{library_cycles.LIBRARY_RULES_CACHE_KEY}" in redis.values


async def test_websocket_market_passes_venue_to_market_snapshot(monkeypatch):
    from backend.api import websocket as ws_mod

    seen: list[dict] = []

    async def _fake_snapshot(db, redis, **kwargs):
        seen.append(kwargs)
        return {"type": "market", "gainers": [], "losers": [], "status": {}}

    monkeypatch.setattr(ws_mod, "market_snapshot", _fake_snapshot)

    @asynccontextmanager
    async def _acquire():
        yield SimpleNamespace()

    redis = FakeRedis()
    app = SimpleNamespace(
        state=SimpleNamespace(
            settings=SimpleNamespace(venue="binance"),
            database=SimpleNamespace(pool=SimpleNamespace(acquire=_acquire)),
            redis=SimpleNamespace(connection=lambda: redis),
        )
    )

    async def _stop_after_one(_sec):
        raise SystemExit

    monkeypatch.setattr(ws_mod.asyncio, "sleep", _stop_after_one)
    with pytest.raises(SystemExit):
        await ws_mod.market_publisher(app)

    assert seen == [{"venue": "binance"}]
    assert redis.published[0][0] == "binance:market:overview"
