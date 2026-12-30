"""Desk HTTP contracts, observer helpers, and persisted TimescaleDB reads."""

import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import asyncpg
import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.main import create_app
from backend.api.pipeline import CACHE_KEY
from backend.api.routes import desk
from backend.api.schemas import PipelineStatusResponse
from backend.config.settings import Settings
from backend.library.open_cycles import derive_open_cycle_stage

START = datetime(2026, 12, 13, 2, tzinfo=timezone.utc)
NOW = START + timedelta(hours=3)
SYMBOL = "DESKTEST-USDT-SWAP"
OTHER_SYMBOL = "DESKOTHER-USDT-SWAP"


class MemoryCache:
    def __init__(self):
        self.values = {}
        self.ttls = {}

    async def get(self, key):
        return self.values.get(key)

    async def set(self, key, value, ex):
        self.values[key] = value
        self.ttls[key] = ex


def _empty_desk_response(
    now: datetime,
    *,
    bot_state: desk.BotState = "paused",
    bot_directions: desk.BotDirections | None = None,
    bot_disarm_reason: str | None = None,
) -> desk.DeskResponse:
    running = bot_state == "running"
    return desk.DeskResponse(
        header=desk.Header(
            contracts=0,
            latest_final_minute=None,
            bot_enabled=running,
            bot_paused=not running,
            bot_state=bot_state,
            bot_directions=bot_directions,
            bot_disarm_reason=bot_disarm_reason,
            pipeline=PipelineStatusResponse(time=now),
        ),
        default_symbol=None,
        stars=[],
        extra_coins={},
        heat_mode="top_liq",
        heat_end=now - timedelta(minutes=3),
        heat=[],
    )


def test_desk_http(monkeypatch):
    app = FastAPI()
    app.include_router(desk.router, prefix="/api", dependencies=[Depends(current_user)])
    cache = MemoryCache()
    app.dependency_overrides[get_db] = lambda: None
    app.dependency_overrides[get_redis] = lambda: cache
    seen_calls = []

    async def snapshot(db, redis, now):
        seen_calls.append(now)
        return _empty_desk_response(now)

    async def chart(db, symbol, bar, now):
        return desk.ChartResponse(
            symbol=symbol,
            bar=bar,
            buckets=[],
        )

    live_calls = []

    async def live_probe(db, symbol, now):
        live_calls.append(symbol)
        return desk.LiveCoinResponse(
            symbol=symbol,
            as_of=now,
            price=100.0,
            price_at=now - timedelta(seconds=3),
            price_age_seconds=3,
            price_source="trade",
        )

    monkeypatch.setattr(desk, "read_desk", snapshot)
    monkeypatch.setattr(desk, "read_chart", chart)
    monkeypatch.setattr(desk, "read_live_coin", live_probe)

    with TestClient(app) as client:
        assert client.get("/api/desk").status_code == 401
        path = "/api/desk/chart/UNKNOWN-USDT-SWAP"
        assert client.get(path).status_code == 401
        assert client.get("/api/desk/live/BTC-USDT-SWAP").status_code == 401
        app.dependency_overrides[current_user] = lambda: {"username": "operator"}
        cache.values["api:instruments"] = json.dumps([{"symbol": "BTC-USDT-SWAP"}])
        response = client.get("/api/desk")
        assert response.status_code == 200
        body = response.json()
        assert body["header"]["bot_paused"] is True
        assert body["header"]["bot_enabled"] is False
        assert body["header"]["bot_state"] == "paused"
        assert body["header"]["bot_directions"] is None
        assert body["header"]["bot_disarm_reason"] is None
        assert body["stars"] == []
        assert "feed" not in body
        assert "paper" not in body
        assert client.get("/api/desk").json() == body
        assert len(seen_calls) == 1
        assert client.get(path, params={"bar": "1m"}).status_code == 422
        response = client.get(path, params={"bar": "4H"})
        assert response.status_code == 200
        assert response.json()["bar"] == "4H"
        assert response.json()["buckets"] == []
        assert "phase_portrait" not in response.json()
        assert "watch_line" not in response.json()
        assert client.get("/api/desk/live/bad").status_code == 422
        assert client.get("/api/desk/live/UNKNOWN-USDT-SWAP").status_code == 404
        live_res = client.get("/api/desk/live/BTC-USDT-SWAP")
        assert live_res.status_code == 200
        assert live_res.json()["price"] == 100.0
        assert live_res.json()["price_source"] == "trade"
        assert "oi" not in live_res.json()
        assert client.get("/api/desk/live/BTC-USDT-SWAP").json() == live_res.json()
        assert live_calls == ["BTC-USDT-SWAP"]
        assert cache.ttls == {
            desk.DESK_CACHE_KEY: 10,
            desk.DESK_STALE_CACHE_KEY: desk.DESK_STALE_CACHE_TTL,
            "api:desk:chart:v5:UNKNOWN-USDT-SWAP:4H": 60,
            "api:desk:live:v1:BTC-USDT-SWAP": 2,
        }


def _clear_inprogress_metric() -> None:
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


def test_desk_http_stale_fallback_and_503(monkeypatch):
    """Serve stale snapshot on timeout/statement-timeout; 503 only when none exists."""

    @asynccontextmanager
    async def _noop_lifespan(_app):
        yield

    cache = MemoryCache()
    mode = {"behavior": "timeout"}

    async def fake_read_desk(db, redis, now, *, venue="okx"):
        if mode["behavior"] == "timeout":
            raise TimeoutError("desk query timed out")
        if mode["behavior"] == "canceled":
            raise asyncpg.QueryCanceledError(
                "canceling statement due to statement timeout"
            )
        resp = _empty_desk_response(now)
        return resp.model_copy(
            update={
                "default_symbol": "BTC-USDT-SWAP",
                "header": resp.header.model_copy(update={"venue": venue}),
            }
        )

    monkeypatch.setattr(desk, "read_desk", fake_read_desk)

    try:
        _clear_inprogress_metric()
        app = create_app(Settings(_env_file=None))
        app.router.lifespan_context = _noop_lifespan
        app.dependency_overrides[get_db] = lambda: None
        app.dependency_overrides[get_redis] = lambda: cache
        app.dependency_overrides[current_user] = lambda: {"username": "operator"}

        with TestClient(app, raise_server_exceptions=False) as client:
            # 1) Cold timeout with no stale snapshot -> 503
            res_503 = client.get("/api/desk")
            assert res_503.status_code == 503

            # 2) Successful read populates both fresh (10s) and stale (15m) keys
            mode["behavior"] = "ok"
            res_ok = client.get("/api/desk")
            assert res_ok.status_code == 200
            body_ok = res_ok.json()
            assert body_ok["stale"] is False
            assert body_ok["default_symbol"] == "BTC-USDT-SWAP"
            assert cache.ttls[desk.DESK_CACHE_KEY] == desk.DESK_CACHE_TTL
            assert cache.ttls[desk.DESK_STALE_CACHE_KEY] == desk.DESK_STALE_CACHE_TTL

            # 3) Expire fresh key; TimeoutError -> 200 stale snapshot
            cache.values.pop(desk.DESK_CACHE_KEY)
            mode["behavior"] = "timeout"
            res_stale = client.get("/api/desk")
            assert res_stale.status_code == 200
            body_stale = res_stale.json()
            assert body_stale["stale"] is True
            assert body_stale["default_symbol"] == "BTC-USDT-SWAP"

            # 4) Postgres statement_timeout (QueryCanceledError) -> 200 stale snapshot
            mode["behavior"] = "canceled"
            res_canceled = client.get("/api/desk")
            assert res_canceled.status_code == 200
            assert res_canceled.json()["stale"] is True

            # 5) Recovery restores stale=False
            mode["behavior"] = "ok"
            res_recovered = client.get("/api/desk")
            assert res_recovered.status_code == 200
            assert res_recovered.json()["stale"] is False

        # 6) Binance venue isolates stale snapshot under binance: prefix
        _clear_inprogress_metric()
        app_bn = create_app(Settings(_env_file=None, venue="binance"))
        app_bn.router.lifespan_context = _noop_lifespan
        app_bn.dependency_overrides[get_db] = lambda: None
        app_bn.dependency_overrides[get_redis] = lambda: cache
        app_bn.dependency_overrides[current_user] = lambda: {"username": "operator"}
        with TestClient(app_bn, raise_server_exceptions=False) as client_bn:
            # OKX stale snapshot must not leak to binance
            mode["behavior"] = "timeout"
            assert client_bn.get("/api/desk").status_code == 503
            mode["behavior"] = "ok"
            assert client_bn.get("/api/desk").status_code == 200
            bn_fresh = f"binance:{desk.DESK_CACHE_KEY}"
            bn_stale = f"binance:{desk.DESK_STALE_CACHE_KEY}"
            assert bn_fresh in cache.values and bn_stale in cache.values
            cache.values.pop(bn_fresh)
            mode["behavior"] = "timeout"
            res_bn_stale = client_bn.get("/api/desk")
            assert res_bn_stale.status_code == 200
            assert res_bn_stale.json()["stale"] is True
            assert res_bn_stale.json()["header"]["venue"] == "binance"
    finally:
        _clear_inprogress_metric()


async def test_warmup_desk_cache_and_lower_bound(monkeypatch):
    """Startup warm-up populates fresh+stale keys with 60s timeout and never raises."""
    assert desk.DESK_WARMUP_TIMEOUT_SECONDS == 60
    assert desk.signal_live_stats_lower_bound([], NOW) == NOW - desk.SIGNAL_LOOKBACK
    assert desk.signal_live_stats_lower_bound(
        [NOW - timedelta(hours=3), NOW - timedelta(hours=1)], NOW
    ) == NOW - timedelta(hours=3)
    assert (
        desk.signal_live_stats_lower_bound([NOW - timedelta(days=20)], NOW)
        == NOW - desk.SIGNAL_LOOKBACK
    )
    # Tail start: min(floor_hour(now) - 1h, max_hourly + 1h), clamped >= min_t
    end_h = NOW.replace(minute=0, second=0, microsecond=0)
    assert desk.signal_live_stats_tail_start(
        NOW, end_h - timedelta(hours=1), NOW - timedelta(hours=6)
    ) == end_h - timedelta(hours=1)
    assert desk.signal_live_stats_tail_start(
        NOW, end_h - timedelta(hours=4), NOW - timedelta(hours=6)
    ) == end_h - timedelta(hours=3)
    assert (
        desk.signal_live_stats_tail_start(NOW, None, NOW - timedelta(hours=3))
        == NOW - timedelta(hours=3)
    )
    assert desk.signal_live_stats_tail_start(
        NOW, end_h - timedelta(hours=1), NOW - timedelta(minutes=20)
    ) == NOW - timedelta(minutes=20)

    calls: list[tuple[str, int]] = []
    cache = MemoryCache()

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield object()

    class FakeRedisClient:
        def connection(self):
            return cache

    async def fake_read_desk(
        db, redis, now, *, venue="okx", statement_timeout_seconds=4
    ):
        calls.append((venue, statement_timeout_seconds))
        return _empty_desk_response(now)

    monkeypatch.setattr(desk, "read_desk", fake_read_desk)

    app_bn = SimpleNamespace(
        state=SimpleNamespace(
            settings=Settings(_env_file=None, venue="binance"),
            database=SimpleNamespace(pool=FakePool()),
            redis=FakeRedisClient(),
        )
    )
    ok = await desk.warmup_desk_cache(app_bn)
    assert ok is True
    assert calls == [("binance", desk.DESK_WARMUP_TIMEOUT_SECONDS)]
    assert cache.ttls[f"binance:{desk.DESK_CACHE_KEY}"] == desk.DESK_CACHE_TTL
    assert (
        cache.ttls[f"binance:{desk.DESK_STALE_CACHE_KEY}"] == desk.DESK_STALE_CACHE_TTL
    )

    async def failing_read_desk(*args, **kwargs):
        raise TimeoutError("cold db timeout")

    monkeypatch.setattr(desk, "read_desk", failing_read_desk)
    assert await desk.warmup_desk_cache(app_bn) is False


def test_choose_default_symbol():
    btc = desk.StarCoin(symbol="BTC-USDT-SWAP", vol_x=1.2)
    high_vol = desk.StarCoin(symbol="HIGH-USDT-SWAP", vol_x=5.0)
    low_vol = desk.StarCoin(symbol="LOW-USDT-SWAP", vol_x=2.0)
    no_vol = desk.StarCoin(symbol="NOVOL-USDT-SWAP")

    assert desk.choose_default_symbol([low_vol, btc, high_vol]) == "BTC-USDT-SWAP"
    assert desk.choose_default_symbol([low_vol, high_vol, no_vol]) == "HIGH-USDT-SWAP"
    assert desk.choose_default_symbol([no_vol]) == "NOVOL-USDT-SWAP"
    assert desk.choose_default_symbol([]) is None


def test_market_breadth_tags_and_signal_records():
    """Unit tests for breadth exclusion, open-cycle stage tags, and R1/R2 signals."""
    stars = [
        desk.StarCoin(symbol="BTC-USDT-SWAP", change_24h=0.05),
        desk.StarCoin(symbol="ETH-USDT-SWAP", change_24h=-0.02),
        desk.StarCoin(symbol="CO-USDT-SWAP", change_24h=0.90),
        desk.StarCoin(symbol="UP1-USDT-SWAP", change_24h=0.30),
        desk.StarCoin(symbol="UP2-USDT-SWAP", change_24h=0.10),
        desk.StarCoin(symbol="DN1-USDT-SWAP", change_24h=-0.20),
        desk.StarCoin(symbol="NONE-USDT-SWAP", change_24h=None),
    ]
    up, down, med, btc = desk.compute_market_breadth(stars, {"CO-USDT-SWAP"})
    assert up == 2
    assert down == 1
    assert med == pytest.approx(0.10)
    assert btc == pytest.approx(0.05)

    assert desk.compute_market_breadth([], set()) == (0, 0, None, None)

    assert derive_open_cycle_stage({"rise_now_pct": 18.0}) == "起涨"
    assert derive_open_cycle_stage({"rise_now_pct": 35.0}) == "主升"
    assert derive_open_cycle_stage({"rise_type": "s1_squeeze"}) == "主升"
    assert derive_open_cycle_stage({"top_type": "t1_blowoff"}) == "见顶"
    assert derive_open_cycle_stage({"exit_signal": "exit_s1"}) == "见顶"
    assert derive_open_cycle_stage({"t3_platform_warning": True}) == "见顶"
    assert (
        derive_open_cycle_stage({"top_type": "t1", "drawdown_from_high_pct": -12.5})
        == "回落"
    )

    assert desk.build_coin_tags(
        "UP1-USDT-SWAP",
        open_cycle_stages={"UP1-USDT-SWAP": "主升"},
        r1_symbols_24h={"UP1-USDT-SWAP"},
        r2_symbols_24h=set(),
    ) == ["cycle:主升", "r1"]
    assert desk.build_coin_tags(
        "DN1-USDT-SWAP",
        open_cycle_stages={},
        r1_symbols_24h=set(),
        r2_symbols_24h={"DN1-USDT-SWAP"},
    ) == ["r2"]
    assert desk.build_coin_tags(
        "R3C-USDT-SWAP",
        open_cycle_stages={"R3C-USDT-SWAP": "起涨"},
        r1_symbols_24h=set(),
        r2_symbols_24h=set(),
        r3_symbols_24h={"R3C-USDT-SWAP"},
    ) == ["cycle:起涨", "r3"]

    t_r1 = NOW - timedelta(hours=3, minutes=30)
    t_r2 = NOW - timedelta(hours=10)
    sig_rows = [
        {
            "id": 101,
            "signal": "A",
            "symbol": "UP1-USDT-SWAP",
            "t": t_r1,
            "trigger_price": 1.0,
            "paired_entry_price": 1.02,
            "paired_exit_reason": None,
            "paired_done_at": None,
        },
        {
            "id": 102,
            "signal": "B",
            "symbol": "DN1-USDT-SWAP",
            "t": t_r2,
            "trigger_price": 2.0,
            "paired_entry_price": None,
            "paired_exit_reason": None,
            "paired_done_at": None,
        },
        {
            "id": 103,
            "signal": "A",
            "symbol": "UP2-USDT-SWAP",
            "t": NOW - timedelta(hours=20),
            "trigger_price": 10.0,
            "paired_entry_price": 10.1,
            "paired_exit_reason": "r2_exit",
            "paired_done_at": NOW - timedelta(hours=4),
        },
        {
            "id": 104,
            "signal": "A",
            "symbol": "UP3-USDT-SWAP",
            "t": NOW - timedelta(hours=2),
            "trigger_price": 5.0,
            "paired_entry_price": None,
            "paired_exit_reason": None,
            "paired_done_at": None,
        },
        {
            "id": 105,
            "signal": "A",
            "symbol": "UP4-USDT-SWAP",
            "t": NOW - timedelta(hours=8),
            "trigger_price": 3.0,
            "paired_entry_price": 3.05,
            "paired_exit_reason": "stopped_by_user",
            "paired_done_at": NOW - timedelta(hours=1),
        },
        {
            "id": 106,
            "signal": "C",
            "symbol": "R3A-USDT-SWAP",
            "t": NOW - timedelta(hours=4),
            "trigger_price": 2.0,
            "paired_entry_price": None,
            "paired_exit_reason": None,
            "paired_done_at": None,
            "snapshot": json.dumps({"version_a": True, "vol24": 3_000_000.0}),
        },
        {
            "id": 107,
            "signal": "C",
            "symbol": "R3B-USDT-SWAP",
            "t": NOW - timedelta(hours=1),
            "trigger_price": 4.0,
            "paired_entry_price": None,
            "paired_exit_reason": None,
            "paired_done_at": None,
            "snapshot": {"version_a": False, "vol24": 800_000.0},
        },
    ]
    stats_by_id = {
        101: {"latest_price": 1.25, "max_high": 1.40, "min_low": 0.95},
        102: {"latest_price": 1.80, "max_high": 2.10, "min_low": 1.70},
        104: {"latest_price": 5.50, "max_high": 5.80, "min_low": 4.90},
        106: {"latest_price": 2.30, "max_high": 2.50, "min_low": 1.90},
    }
    recs = desk.build_signal_records(sig_rows, stats_by_id, NOW)
    assert len(recs) == 7
    assert recs[0].rule == "R1"
    assert recs[0].rule_label == "R1 做多进场"
    assert recs[0].now_pct == pytest.approx(0.25)
    assert recs[0].max_pct == pytest.approx(0.40)
    assert recs[0].min_pct == pytest.approx(-0.05)
    assert recs[0].hours_elapsed == pytest.approx(3.5)
    assert recs[0].paper_status == "open"
    assert recs[0].paper_exit_reason is None

    assert recs[1].rule == "R2"
    assert recs[1].rule_label == "R2 做多离场"
    assert recs[1].now_pct == pytest.approx(-0.10)
    assert recs[1].max_pct == pytest.approx(0.05)
    assert recs[1].min_pct == pytest.approx(-0.15)
    assert recs[1].paper_status is None

    assert recs[2].paper_status == "closed"
    assert recs[2].paper_exit_reason == "r2_exit"
    assert recs[2].now_pct is None

    # R1 without paper trade has no paper_status (not "pending"), keeps live stats
    assert recs[3].rule == "R1"
    assert recs[3].paper_status is None
    assert recs[3].paper_exit_reason is None
    assert recs[3].now_pct == pytest.approx(0.10)

    # R1 stopped by user keeps closed status + stopped_by_user exit reason
    assert recs[4].rule == "R1"
    assert recs[4].paper_status == "closed"
    assert recs[4].paper_exit_reason == "stopped_by_user"
    assert recs[4].version_a is None

    # R3 records include live stats + A/B version_a flag and no paper status
    assert recs[5].rule == "R3"
    assert recs[5].rule_label == "R3 溢价转空"
    assert recs[5].version_a is True
    assert recs[5].paper_status is None
    assert recs[5].now_pct == pytest.approx(0.15)
    assert recs[5].max_pct == pytest.approx(0.25)
    assert recs[5].min_pct == pytest.approx(-0.05)

    assert recs[6].rule == "R3"
    assert recs[6].version_a is False
    assert recs[6].paper_status is None

    many = [
        {
            "id": i,
            "signal": "A",
            "symbol": f"C{i}-USDT-SWAP",
            "t": NOW - timedelta(minutes=i),
            "trigger_price": 1.0,
        }
        for i in range(45)
    ]
    assert len(desk.build_signal_records(many, {}, NOW)) == desk.SIGNAL_MAX_ROWS


def test_build_heat_rows_bounds():
    start = NOW - timedelta(minutes=32)
    rows = [
        {"symbol": "A-USDT-SWAP", "time": start - timedelta(minutes=1), "total_liq": 9},
        {"symbol": "A-USDT-SWAP", "time": start, "total_liq": 500.0},
        {
            "symbol": "A-USDT-SWAP",
            "time": start + timedelta(minutes=29),
            "total_liq": 250,
        },
        {
            "symbol": "A-USDT-SWAP",
            "time": start + timedelta(minutes=30),
            "total_liq": 999,
        },
    ]
    result = desk._build_heat_rows(["A-USDT-SWAP", "B-USDT-SWAP"], rows, start)
    assert len(result) == 2
    assert len(result[0].cells) == 30
    assert result[0].cells[0] == 500.0
    assert result[0].cells[29] == 250.0
    assert result[0].total == pytest.approx(750.0)
    assert result[1].total == 0.0


def test_derive_bot_header_status_three_states():
    # Missing row or disabled without disarm_reason -> paused
    assert desk.derive_bot_header_status(None) == ("paused", None, None)
    assert desk.derive_bot_header_status(
        {
            "jev_enabled": False,
            "allow_long": True,
            "allow_short": True,
            "disarm_reason": None,
        }
    ) == ("paused", "多空", None)
    assert desk.derive_bot_header_status(
        {
            "jev_enabled": False,
            "allow_long": True,
            "allow_short": False,
            "disarm_reason": "user_stop",
        }
    ) == ("paused", "只做多", None)
    # Armed without any side enabled -> paused
    assert desk.derive_bot_header_status(
        {
            "jev_enabled": True,
            "allow_long": False,
            "allow_short": False,
            "disarm_reason": None,
        }
    ) == ("paused", None, None)

    # Running with both / long-only / short-only
    assert desk.derive_bot_header_status(
        {
            "jev_enabled": True,
            "allow_long": True,
            "allow_short": True,
            "disarm_reason": None,
        }
    ) == ("running", "多空", None)
    assert desk.derive_bot_header_status(
        {
            "jev_enabled": True,
            "allow_long": True,
            "allow_short": False,
            "disarm_reason": None,
        }
    ) == ("running", "只做多", None)
    assert desk.derive_bot_header_status(
        {
            "jev_enabled": True,
            "allow_long": False,
            "allow_short": True,
            "disarm_reason": None,
        }
    ) == ("running", "只做空", None)

    # Disarmed (circuit breakers / key issues, even if jev_enabled were True)
    for reason in ("daily_stop", "exchange_errors", "key_invalid", "custom_err"):
        assert desk.derive_bot_header_status(
            {
                "jev_enabled": False,
                "allow_long": True,
                "allow_short": True,
                "disarm_reason": reason,
            }
        ) == ("disarmed", "多空", reason)
    assert desk.derive_bot_header_status(
        {
            "jev_enabled": True,
            "allow_long": True,
            "allow_short": True,
            "disarm_reason": "daily_stop",
        }
    ) == ("disarmed", "多空", "daily_stop")

    # Header payload serializes all 3 states with bot_paused = not running
    for state, dirs, reason, exp_paused in (
        ("running", "多空", None, False),
        ("paused", None, None, True),
        ("disarmed", "多空", "daily_stop", True),
    ):
        resp = _empty_desk_response(
            NOW, bot_state=state, bot_directions=dirs, bot_disarm_reason=reason
        )
        hdr = resp.header.model_dump()
        assert hdr["bot_state"] == state
        assert hdr["bot_directions"] == dirs
        assert hdr["bot_disarm_reason"] == reason
        assert hdr["bot_paused"] is exp_paused
        assert hdr["bot_enabled"] is (not exp_paused)


async def seed_features(db):
    heat_end = (NOW - timedelta(minutes=3)).replace(second=0, microsecond=0)
    await db.execute(
        """
        INSERT INTO market_features_1m
          (time, symbol, price_open, price_high, price_low, price_close,
           account_ls_ratio, account_ls_status, top_position_ls_ratio,
           top_position_ls_status, funding_rate, funding_status,
           oi_usd, oi_status, short_liq_usd, long_liq_usd,
           coverage, quality, age_seconds, source_flags, is_final)
        VALUES
          ($1, $5, 10, 13, 8, 12,
              0.9, 'VALID', 1.1, 'VALID', -0.001, 'VALID',
              100, 'VALID', 0, 0, 1,1,0,0,true),
          ($1::timestamptz + interval '59 minutes', $5, 12, 14, 11, 13,
              4, 'STALE', 1.4, 'VALID', -0.002, 'VALID',
              200, 'VALID', 0, 0, 1,1,0,0,true),
          ($2, $5, 20, 24, 19, 23,
              1.2, 'VALID', 0.9, 'VALID', -0.003, 'VALID',
              300, 'VALID', 0, 0, 1,1,0,0,true),
          ($6, $5, 22, 24, 21, 23.5,
              1.25, 'VALID', 0.85, 'VALID', -0.0025, 'VALID',
              350, 'VALID', 0, 0, 1,1,0,0,true),
          ($3, $5, 23, 25, 21, 24,
              4, 'STALE', 0.8, 'VALID', -0.0025, 'VALID',
              480, 'VALID', 0, 0, 1,1,0,0,true),
          ($4, $5, 23, 25, 21, 24,
              4, 'STALE', 0.8, 'VALID', -0.0030, 'VALID',
              480, 'VALID', 1500, 100, 1,1,0,0,false),
          ($3, $7, 5, 6, 4.8, 5.5,
              1.4, 'VALID', 0.7, 'VALID', 0.0001, 'VALID',
              550, 'VALID', 0, 0, 1,1,0,0,true),
          ($3, 'BTC-USDT-SWAP', 99, 101, 98, 100,
              1.6, 'VALID', 0.8, 'VALID', -0.0020, 'VALID',
              10000, 'VALID', 0, 0, 1,1,0,0,true)
        """,
        START,
        START + timedelta(hours=2),
        NOW - timedelta(minutes=1),
        NOW,
        SYMBOL,
        heat_end,
        OTHER_SYMBOL,
    )
    await db.execute(
        """
        INSERT INTO market_features_1m
          (time, symbol, price_close, coverage, quality, age_seconds,
           source_flags, is_final)
        SELECT stamp, 'DESKFIXTURE' || n || '-USDT-SWAP', 10, 1, 1, 0, 0, true
        FROM generate_series($1::timestamptz - interval '6 hours', $1,
                             interval '1 minute') AS stamp
        CROSS JOIN generate_series(1, 288) AS n
        """,
        NOW - timedelta(minutes=1),
    )


async def seed_hourly_and_bot(db):
    end_hour = NOW.replace(minute=0, second=0, microsecond=0)
    # 24h prior price = 12 (cur 24 => +100%), 7d median vol = 100, latest = 300.
    rows = [
        (end_hour - timedelta(hours=48), SYMBOL, 10, 10, 11, 9, 100.0, 100.0, -0.0005),
        (end_hour - timedelta(hours=24), SYMBOL, 11, 12, 13, 11, 100.0, 120.0, -0.0004),
        (START, SYMBOL, 10, 12, 13, 10, 100.0, 120.0, -0.0010),
        (START + timedelta(hours=1), SYMBOL, 12, 20, 21, 12, 200.0, 300.0, -0.0020),
        (START + timedelta(hours=2), SYMBOL, 20, 23, 24, 19, 300.0, 460.0, -0.0025),
        (
            end_hour - timedelta(hours=24),
            OTHER_SYMBOL,
            11,
            11,
            12,
            10,
            80.0,
            90.0,
            0.0,
        ),
        (
            end_hour - timedelta(hours=24),
            "BTC-USDT-SWAP",
            80,
            80,
            82,
            79,
            500.0,
            900.0,
            0.0,
        ),
        (
            end_hour - timedelta(hours=24),
            "DESKFIXTURE3-USDT-SWAP",
            5,
            5,
            6,
            4,
            100.0,
            100.0,
            -0.0015,
        ),
        (START, "DESKFIXTURE3-USDT-SWAP", 5, 10, 20, 4, 100.0, 100.0, -0.0015),
    ]
    for hr, sym, op, cl, hi, lo, vol, oi, fund in rows:
        await db.execute(
            """
            INSERT INTO feature_hourly
              (hour, symbol, open, close, high, low, volume_usd, oi_usd,
               funding_avg, long_liq_usd, short_liq_usd, minutes, final_minutes,
               trade_minutes, oi_minutes, funding_minutes, basis_minutes, obi_minutes)
            VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9,
                0, 0, 60, 60, 60, 60, 60, 60, 60
            )
            """,
            hr,
            sym,
            op,
            cl,
            hi,
            lo,
            vol,
            oi,
            fund,
        )
    await db.execute(
        """
        INSERT INTO trade_bot_settings (
            exchange, env, jev_enabled, allow_long, allow_short, disarm_reason
        )
        VALUES ('okx', 'live', true, true, true, NULL)
        ON CONFLICT (exchange, env) DO UPDATE SET
            jev_enabled = EXCLUDED.jev_enabled,
            allow_long = EXCLUDED.allow_long,
            allow_short = EXCLUDED.allow_short,
            disarm_reason = EXCLUDED.disarm_reason
        """
    )


@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="CI Timescale required"
)
async def test_desk_queries(monkeypatch):
    db = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    tx = db.transaction(isolation="repeatable_read")
    await tx.start()
    try:
        await seed_features(db)
        await seed_hourly_and_bot(db)
        await db.execute(
            """
            INSERT INTO public.collection_modes (symbol, mode, valid_from, note)
            VALUES ('DESKFIXTURE3-USDT-SWAP', 'candles_only', $1, 'desk test')
            """,
            NOW - timedelta(days=2),
        )
        await db.execute(
            """
            INSERT INTO library_cycles (
                symbol, direction, kind, status,
                start_at, start_price, trigger_at,
                extreme_at, extreme_price, evaluated_at,
                move_pct, sources
            ) VALUES (
                $1, 'up', 'fast', 'open',
                $2, 10.0, $3,
                $3, 24.0, $3,
                1.4, ARRAY['detector']
            )
            """,
            SYMBOL,
            START,
            START + timedelta(hours=1),
        )
        await db.execute(
            """
            INSERT INTO trades
              (time, exchange, symbol, receipt_timestamp, trade_id, price,
               quantity, side)
            VALUES ($1, 'OKX', $2, $1, 'desk-live-1', 24.5, 10, 'buy')
            """,
            NOW - timedelta(seconds=4),
            SYMBOL,
        )
        await db.execute(
            """
            INSERT INTO funding_rates
              (time, exchange, symbol, receipt_timestamp, funding_rate)
            VALUES ($1, 'OKX', $2, $1, -0.0032)
            """,
            NOW - timedelta(seconds=6),
            SYMBOL,
        )
        await db.execute(
            """
            INSERT INTO long_short_ratios
              (time, symbol, metric, period, ratio, receipt_timestamp)
            VALUES
              ($1, $2, 'all_accounts', '5m', 1.45, $1),
              ($1, $2, 'top_positions', '5m', 0.78, $1)
            """,
            NOW - timedelta(minutes=2),
            SYMBOL,
        )
        cache = MemoryCache()
        latest = NOW - timedelta(minutes=1)
        await cache.set(
            CACHE_KEY,
            PipelineStatusResponse(
                time=NOW, latest_minute=NOW, latest_final_minute=latest
            ).model_dump_json(),
            ex=30,
        )
        data = await desk.read_desk(db, cache, NOW)
        assert cache.ttls[desk.DESK_SLOW_CACHE_KEY] == 60
        assert data.generated_at == NOW
        assert data.market_minute_at == NOW
        assert data.slow_cached_at == NOW
        assert data.heat_end == NOW
        assert data.header.contracts == 291
        assert data.header.breadth_up == 1
        assert data.header.breadth_down == 1
        assert data.header.breadth_median_24h == pytest.approx(0.25)
        assert data.header.btc_change_24h == pytest.approx(0.25)
        assert data.header.bot_state == "running"
        assert data.header.bot_directions == "多空"
        assert data.header.bot_disarm_reason is None
        assert data.header.bot_paused is False
        assert data.header.bot_enabled is True
        assert data.default_symbol == "BTC-USDT-SWAP"

        stars = {row.symbol: row for row in data.stars}
        sym_star = stars[SYMBOL]
        # Reads provisional newest minute (-0.0030 at NOW) instead of older final.
        assert sym_star.funding == pytest.approx(-0.0030)
        assert sym_star.change_24h == pytest.approx(1.0)
        assert sym_star.vol_x == pytest.approx(3.0)
        assert sym_star.price == pytest.approx(24.0)
        assert sym_star.oi == pytest.approx(480.0)
        assert sym_star.oi_coins == pytest.approx(20.0)
        assert sym_star.ls is None
        assert sym_star.tp == pytest.approx(0.8)
        assert "cycle:主升" in sym_star.tags

        # Verify SIGNAL_LIVE_STATS_SQL returns identical results to legacy SQL
        # (without constant lower bound) and excludes older chunks at plan time.
        old_stamp = NOW - timedelta(days=12)
        await db.execute(
            """
            INSERT INTO market_features_1m
              (time, symbol, price_open, price_high, price_low, price_close,
               coverage, quality, age_seconds, source_flags, is_final)
            VALUES ($1, $2, 1, 999, 0.1, 1, 1, 1, 0, 0, true)
            """,
            old_stamp,
            SYMBOL,
        )
        old_chunks = {
            r["chunk_name"]
            for r in await db.fetch(
                """
                SELECT chunk_name
                FROM timescaledb_information.chunks
                WHERE hypertable_name = 'market_features_1m'
                  AND range_end <= $1
                """,
                START,
            )
        }
        assert old_chunks, "expected an older daily chunk for chunk-exclusion check"

        legacy_signal_stats_sql = """
        WITH evs AS (
            SELECT id, symbol, t
            FROM unnest($1::bigint[], $2::text[], $3::timestamptz[])
                 AS u(id, symbol, t)
        )
        SELECT e.id, s.latest_price, s.max_high, s.min_low
        FROM evs e
        LEFT JOIN LATERAL (
            SELECT
                last(m.price_close, m.time) FILTER (
                    WHERE m.price_close IS NOT NULL AND m.price_close > 0
                ) AS latest_price,
                max(coalesce(m.price_high, m.price_close)) FILTER (
                    WHERE coalesce(m.price_high, m.price_close) > 0
                ) AS max_high,
                min(coalesce(m.price_low, m.price_close)) FILTER (
                    WHERE coalesce(m.price_low, m.price_close) > 0
                ) AS min_low
            FROM market_features_1m m
            WHERE m.symbol = e.symbol
              AND m.time > e.t
              AND m.time <= $4::timestamptz
        ) s ON TRUE
        """
        sig_ids = [7001, 7002, 7003, 7004]
        sig_syms = [SYMBOL, SYMBOL, OTHER_SYMBOL, "NOPE-USDT-SWAP"]
        sig_times = [START, START + timedelta(hours=2), START, START]
        sig_min_t = desk.signal_live_stats_lower_bound(sig_times, NOW)
        sig_max_h = await db.fetchval(
            desk.SIGNAL_HOURLY_MAX_SQL,
            sorted(set(sig_syms)),
            START,
            NOW.replace(minute=0, second=0, microsecond=0),
        )
        sig_tail_start = desk.signal_live_stats_tail_start(NOW, sig_max_h, sig_min_t)
        await db.execute(desk.FORCE_CUSTOM_PLAN_SQL)
        live_sig_rows = await desk.fetch_signal_live_stats(
            db, sig_ids, sig_syms, sig_times, NOW
        )
        legacy_sig_rows = await db.fetch(
            legacy_signal_stats_sql,
            sig_ids,
            sig_syms,
            sig_times,
            NOW,
        )
        assert [dict(r) for r in live_sig_rows] == [dict(r) for r in legacy_sig_rows]
        assert live_sig_rows[0]["latest_price"] == pytest.approx(24.0)
        assert live_sig_rows[0]["max_high"] == pytest.approx(25.0)
        assert live_sig_rows[0]["min_low"] == pytest.approx(11.0)
        sig_plan = json.loads(
            await db.fetchval(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + desk.SIGNAL_LIVE_STATS_SQL,
                sig_ids,
                sig_syms,
                sig_times,
                NOW,
                sig_min_t,
                sig_tail_start,
            )
        )
        assert sig_plan and sig_plan[0]["Plan"]

        def _plan_relations(node: dict) -> set[str]:
            rels = set()
            if "Relation Name" in node:
                rels.add(str(node["Relation Name"]))
            for child in node.get("Plans") or ():
                rels |= _plan_relations(child)
            return rels

        planned_rels = _plan_relations(sig_plan[0]["Plan"])
        assert "feature_hourly" in planned_rels
        assert planned_rels.isdisjoint(old_chunks), (
            f"old chunks were not pruned: {planned_rels & old_chunks}"
        )

        # Verify zero gap when feature_hourly is 3h behind (unrolled hours 02:00/03:00
        # hold a unique peak 42.0 and trough 6.5 that MUST be captured via 1m tail).
        lag_sym = "DESKLAG-USDT-SWAP"
        lag_t0 = NOW - timedelta(hours=6)
        lag_1m = [
            (lag_t0 + timedelta(minutes=30), 10.0, 12.0, 9.0, 11.0),
            (lag_t0 + timedelta(hours=1, minutes=20), 11.0, 15.0, 8.0, 14.0),
            (lag_t0 + timedelta(hours=2, minutes=20), 14.0, 18.0, 10.0, 16.0),
            (lag_t0 + timedelta(hours=3, minutes=20), 16.0, 42.0, 6.5, 35.0),
            (lag_t0 + timedelta(hours=4, minutes=20), 35.0, 36.0, 11.0, 29.0),
            (lag_t0 + timedelta(hours=5, minutes=30), 29.0, 30.0, 12.0, 22.0),
        ]
        for ts, op, hi, lo, cl in lag_1m:
            await db.execute(
                """
                INSERT INTO market_features_1m
                  (time, symbol, price_open, price_high, price_low, price_close,
                   coverage, quality, age_seconds, source_flags, is_final)
                VALUES ($1, $2, $3, $4, $5, $6, 1, 1, 0, 0, true)
                """,
                ts,
                lag_sym,
                op,
                hi,
                lo,
                cl,
            )
        # Only roll hours +1h and +2h into feature_hourly (3h behind NOW - 1h!)
        for hr, op, cl, hi, lo in (
            (lag_t0 + timedelta(hours=1), 11.0, 14.0, 15.0, 8.0),
            (lag_t0 + timedelta(hours=2), 14.0, 16.0, 18.0, 10.0),
        ):
            await db.execute(
                """
                INSERT INTO feature_hourly
                  (hour, symbol, open, close, high, low, volume_usd, oi_usd,
                   funding_avg, long_liq_usd, short_liq_usd, minutes, final_minutes,
                   trade_minutes, oi_minutes, funding_minutes, basis_minutes,
                   obi_minutes)
                VALUES (
                    $1, $2, $3, $4, $5, $6, 100.0, 100.0, 0.0,
                    0, 0, 60, 60, 60, 60, 60, 60, 60
                )
                """,
                hr,
                lag_sym,
                op,
                cl,
                hi,
                lo,
            )
        lag_ids = [8001, 8002, 8003]
        lag_syms = [lag_sym, lag_sym, lag_sym]
        lag_times = [
            lag_t0 + timedelta(minutes=15),
            lag_t0 + timedelta(hours=2, minutes=15),
            lag_t0 + timedelta(hours=5),
        ]
        lag_new = await desk.fetch_signal_live_stats(
            db, lag_ids, lag_syms, lag_times, NOW
        )
        lag_old = await db.fetch(
            legacy_signal_stats_sql, lag_ids, lag_syms, lag_times, NOW
        )
        assert [dict(r) for r in lag_new] == [dict(r) for r in lag_old]
        assert lag_new[0]["max_high"] == pytest.approx(42.0)
        assert lag_new[0]["min_low"] == pytest.approx(6.5)
        assert lag_new[0]["latest_price"] == pytest.approx(22.0)
        assert lag_new[1]["max_high"] == pytest.approx(42.0)
        assert lag_new[1]["min_low"] == pytest.approx(6.5)
        assert lag_new[2]["max_high"] == pytest.approx(30.0)
        assert lag_new[2]["min_low"] == pytest.approx(12.0)

        # Heat uses top_liq single-CTE query.
        assert data.heat_mode == "top_liq"
        assert [row.symbol for row in data.heat] == [SYMBOL]
        assert len(data.heat[0].cells) == 30
        assert data.heat[0].cells[-1] == pytest.approx(1600.0)
        assert data.heat[0].total == pytest.approx(1600.0)

        class FixedTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return NOW

        monkeypatch.setattr(desk, "datetime", FixedTime)
        app = FastAPI()
        app.include_router(desk.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db
        app.dependency_overrides[get_redis] = lambda: cache
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.get("/api/desk")
            assert response.status_code == 200
            assert response.json()["default_symbol"] == "BTC-USDT-SWAP"

            live_sym = await client.get(f"/api/desk/live/{SYMBOL}")
            assert live_sym.status_code == 200
            live_body = live_sym.json()
            assert live_body["price"] == pytest.approx(24.5)
            assert live_body["price_source"] == "trade"
            assert live_body["price_age_seconds"] == 4
            assert live_body["funding"] == pytest.approx(-0.0032)
            assert live_body["funding_age_seconds"] == 6
            assert live_body["ls"] == pytest.approx(1.45)
            assert live_body["tp"] == pytest.approx(0.78)
            assert live_body["ls_age_seconds"] == 120
            assert "oi" not in live_body

            # Illiquid coin with no trade in 15m falls back to latest 1m close.
            live_other = await client.get(f"/api/desk/live/{OTHER_SYMBOL}")
            assert live_other.status_code == 200
            assert live_other.json()["price"] == pytest.approx(5.5)
            assert live_other.json()["price_source"] == "minute"

            # Unknown symbol returns 404.
            missing = await client.get("/api/desk/live/NOPE-USDT-SWAP")
            assert missing.status_code == 404

        stats_map = await desk.latest_stats(db, NOW)
        assert stats_map[SYMBOL].price == 24
        assert stats_map[SYMBOL].funding == pytest.approx(-0.0030)
        assert stats_map[SYMBOL].ls is None

        chart = await desk.read_chart(db, SYMBOL, "1H", NOW)
        assert [row.close for row in chart.buckets] == [13, None, 24]
        assert [row.oi for row in chart.buckets] == [200, None, 480]
        assert chart.buckets[0].oi_coins == pytest.approx(200 / 13)
        assert chart.buckets[0].funding == pytest.approx(-0.0015)
        assert chart.buckets[-1].oi_coins == pytest.approx(480 / 24)
        assert (chart.buckets[0].open, chart.buckets[0].high, chart.buckets[0].low) == (
            10,
            14,
            8,
        )

        coarse_4h = await desk.read_chart(db, SYMBOL, "4H", NOW)
        assert len(coarse_4h.buckets) <= 2
        assert coarse_4h.buckets[-1].close == 24

        daily = await desk.read_chart(db, SYMBOL, "1D", NOW)
        assert daily.buckets
        assert daily.buckets[-1].close == 23
        assert daily.buckets[-1].oi_coins == pytest.approx(460 / 23)

        empty = await desk.read_chart(db, "UNKNOWN-USDT-SWAP", "1H", NOW)
        assert not empty.buckets

        await db.execute(
            "UPDATE trade_bot_settings SET jev_enabled = false, "
            "disarm_reason = 'daily_stop' WHERE exchange = 'okx' AND env = 'live'"
        )
        fallback = await desk.read_desk(db, cache, NOW)
        assert fallback.header.bot_state == "disarmed"
        assert fallback.header.bot_disarm_reason == "daily_stop"
        assert fallback.header.bot_paused is True
        assert fallback.header.bot_enabled is False
        assert fallback.heat_mode == "top_liq"
        assert [row.symbol for row in fallback.heat] == [SYMBOL]
        assert fallback.heat[0].total == pytest.approx(1600.0)

        artifacts = os.environ.get("CI_ARTIFACTS")
        if artifacts:
            await db.execute("ANALYZE market_features_1m")
            await db.execute("ANALYZE feature_hourly")
            heat_end = NOW.replace(second=0, microsecond=0)
            heat_start = heat_end - timedelta(minutes=29)
            end_hour = NOW.replace(minute=0, second=0, microsecond=0)
            plans = {}
            for name, sql, args in (
                ("latest_minute", desk.MINUTE_STATS_SQL, (NOW,)),
                (
                    "hourly_context",
                    desk.HOURLY_CONTEXT_SQL,
                    (end_hour - timedelta(days=7), end_hour),
                ),
                ("liq_heat_top16", desk.LIQ_HEAT_TOP16_SQL, (heat_start, heat_end)),
                (
                    "live_trade",
                    desk.LIVE_TRADE_SQL,
                    (SYMBOL, NOW - timedelta(minutes=15), NOW),
                ),
                (
                    "live_funding",
                    desk.LIVE_FUNDING_SQL,
                    (SYMBOL, NOW - timedelta(minutes=30), NOW),
                ),
                (
                    "live_ls",
                    desk.LIVE_LS_SQL,
                    (SYMBOL, "all_accounts", NOW - timedelta(minutes=30), NOW),
                ),
                (
                    "chart_1h",
                    desk.CHART_MINUTE_SQL,
                    (SYMBOL, desk.STEPS["1H"], NOW - timedelta(hours=36), NOW),
                ),
                (
                    "chart_1d",
                    desk.CHART_DAILY_SQL,
                    (SYMBOL, NOW - timedelta(days=36), NOW),
                ),
                (
                    "candles_only_modes",
                    desk.CANDLES_ONLY_MODES_SQL,
                    (NOW,),
                ),
                (
                    "signal_live_stats",
                    desk.SIGNAL_LIVE_STATS_SQL,
                    (
                        [7001],
                        [SYMBOL],
                        [START],
                        NOW,
                        desk.signal_live_stats_lower_bound([START], NOW),
                        sig_tail_start,
                    ),
                ),
            ):
                plan = await db.fetchval(
                    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, *args
                )
                plans[name] = json.loads(plan)
            evidence = {
                "response_bytes": {
                    "desk": len(data.model_dump_json().encode()),
                    "chart_1h": len(chart.model_dump_json().encode()),
                },
                "plans": plans,
            }
            (Path(artifacts) / "desk-query-plans.json").write_text(
                json.dumps(evidence, indent=2) + "\n"
            )
    finally:
        await tx.rollback()
        await db.close()
