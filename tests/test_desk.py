"""Desk HTTP contracts, observer helpers, and persisted TimescaleDB reads."""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import asyncpg
import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.pipeline import CACHE_KEY
from backend.api.routes import desk
from backend.api.schemas import PipelineStatusResponse
from backend.opportunities.cycle_watch_read import ActiveSqueeze, RocketSignal
from backend.opportunities.phase_read import LIVE_MINUTE_SQL
from backend.opportunities.top_warning_read import Lit
from backend.opportunities.top_watch_read import Signal as TopWatchSignal

START = datetime(2026, 12, 13, 2, tzinfo=timezone.utc)
NOW = START + timedelta(hours=3)
SYMBOL = "DESKTEST-USDT-SWAP"
LIT_SYMBOL = "DESKLIT-USDT-SWAP"
CLOSED_SQ_SYMBOL = "DESKCLOSED-USDT-SWAP"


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
            open_up_cycles=0,
            squeeze_count=0,
            lit_count=0,
            top_watch_24h_count=0,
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
        feed=[],
        heat_mode="top_liq",
        heat_end=now - timedelta(minutes=3),
        heat=[],
        paper=desk.PaperResults(
            top_watch=desk.TopWatchPaper(
                window_days=30,
                n=0,
                settled=0,
                win=0,
                lose=0,
                neither=0,
                mean_short_return_24h=None,
            ),
            rocket=desk.RocketPaper(
                window_days=60,
                n=0,
                settled=0,
                blocked_n=0,
                mean_x1=None,
                mean_x2=None,
                mean_rand_x1=None,
                mean_rand_x2=None,
                win_share_x1=None,
            ),
        ),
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

    async def warnings(db, now, *, include_history):
        assert not include_history
        return SimpleNamespace(lit=[], watch=[])

    async def chart(db, symbol, bar, now, watch_line):
        return desk.ChartResponse(
            symbol=symbol,
            bar=bar,
            buckets=[],
            watch_line=watch_line,
            phase_portrait=None,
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
    monkeypatch.setattr(desk, "read_top_warnings", warnings)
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
        assert body["feed"] == []
        assert client.get("/api/desk").json() == body
        assert len(seen_calls) == 1
        assert client.get(path, params={"bar": "1m"}).status_code == 422
        response = client.get(path, params={"bar": "4H"})
        assert response.status_code == 200
        assert response.json()["bar"] == "4H"
        assert response.json()["buckets"] == []
        assert response.json()["phase_portrait"] is None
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
            "api:desk:v14": 10,
            "api:desk:chart:v4:UNKNOWN-USDT-SWAP:4H": 60,
            "api:desk:live:v1:BTC-USDT-SWAP": 2,
        }


def test_is_hint_avoid_edges():
    assert desk.is_hint_avoid(
        "ALT-USDT-SWAP", is_past_top=True, funding=-0.0010, ls=1.2
    )
    assert desk.is_hint_avoid(
        "ALT-USDT-SWAP", is_past_top=True, funding=-0.0025, ls=1.85
    )
    assert not desk.is_hint_avoid(
        "ALT-USDT-SWAP", is_past_top=False, funding=-0.0025, ls=1.85
    )
    assert not desk.is_hint_avoid(
        "ALT-USDT-SWAP", is_past_top=True, funding=-0.00099, ls=1.85
    )
    assert not desk.is_hint_avoid(
        "ALT-USDT-SWAP", is_past_top=True, funding=-0.0015, ls=1.19
    )
    assert not desk.is_hint_avoid(
        "ALT-USDT-SWAP", is_past_top=True, funding=None, ls=1.5
    )
    assert not desk.is_hint_avoid(
        "ALT-USDT-SWAP", is_past_top=True, funding=-0.0015, ls=None
    )
    assert not desk.is_hint_avoid(
        "BTC-USDT-SWAP", is_past_top=True, funding=-0.0025, ls=1.85
    )
    assert not desk.is_hint_avoid(
        "ETH-USDT-SWAP", is_past_top=True, funding=-0.0025, ls=1.85
    )


def test_star_color_priority():
    assert (
        desk.star_color_band(
            is_lit=True,
            is_pump_squeeze=True,
            is_avoid=True,
            is_fall_squeeze=True,
            has_top_watch_24h=True,
            live_phase="rally",
        )
        == "lit"
    )
    assert (
        desk.star_color_band(
            is_lit=False,
            top_type="t1_blowoff",
            is_pump_squeeze=True,
            is_avoid=False,
            is_fall_squeeze=True,
            has_top_watch_24h=True,
            live_phase="rally",
        )
        == "top_signal"
    )
    # Lit and avoid keep precedence over top_signal.
    assert (
        desk.star_color_band(
            is_lit=True,
            top_type="t1_blowoff",
            is_pump_squeeze=False,
            is_avoid=False,
            is_fall_squeeze=False,
            has_top_watch_24h=False,
            live_phase="rally",
        )
        == "lit"
    )
    assert (
        desk.star_color_band(
            is_lit=False,
            top_type="t2_post_short",
            is_pump_squeeze=False,
            is_avoid=True,
            is_fall_squeeze=True,
            has_top_watch_24h=False,
            live_phase="decline",
        )
        == "avoid"
    )
    assert (
        desk.star_color_band(
            is_lit=False,
            is_pump_squeeze=True,
            is_avoid=True,
            is_fall_squeeze=True,
            has_top_watch_24h=True,
            live_phase="launch",
        )
        == "squeeze"
    )
    assert (
        desk.star_color_band(
            is_lit=False,
            is_pump_squeeze=True,
            pump_squeeze_type="s2_rocket",
            is_avoid=True,
            is_fall_squeeze=True,
            has_top_watch_24h=True,
            live_phase="launch",
        )
        == "squeeze_rocket"
    )
    assert (
        desk.star_color_band(
            is_lit=False,
            is_pump_squeeze=True,
            pump_squeeze_type="s3_retail_long",
            is_avoid=True,
            is_fall_squeeze=True,
            has_top_watch_24h=True,
            live_phase="launch",
        )
        == "squeeze_s3"
    )
    assert (
        desk.star_color_band(
            is_lit=False,
            is_pump_squeeze=False,
            is_avoid=True,
            is_fall_squeeze=True,
            has_top_watch_24h=True,
            live_phase="decline",
        )
        == "avoid"
    )
    assert (
        desk.star_color_band(
            is_lit=False,
            is_pump_squeeze=False,
            is_avoid=False,
            is_fall_squeeze=True,
            has_top_watch_24h=True,
            live_phase="rally",
        )
        == "squeeze_fall"
    )
    assert (
        desk.star_color_band(
            is_lit=False,
            is_pump_squeeze=False,
            is_fall_squeeze=False,
            has_top_watch_24h=True,
            live_phase="rally",
        )
        == "top_watch"
    )
    assert (
        desk.star_color_band(
            is_lit=False,
            is_pump_squeeze=False,
            is_fall_squeeze=False,
            has_top_watch_24h=False,
            live_phase="launch",
        )
        == "rally"
    )
    assert (
        desk.star_color_band(
            is_lit=False,
            is_pump_squeeze=False,
            is_fall_squeeze=False,
            has_top_watch_24h=False,
            live_phase="rally",
        )
        == "rally"
    )
    for phase in ("range", "pullback", "decline", "ended", "unknown"):
        assert (
            desk.star_color_band(
                is_lit=False,
                is_pump_squeeze=False,
                is_fall_squeeze=False,
                has_top_watch_24h=False,
                live_phase=phase,
            )
            == "other"
        )


def test_choose_default_symbol():
    lit_item = Lit(
        symbol="LIT-USDT-SWAP",
        date="2026-12-13",
        close=1.0,
        lit_at=NOW,
        first=True,
        rise=1.2,
        ls_min=0.3,
        ls=1.1,
        ls_multiple=3.6,
        tp_max=1.6,
        tp=1.0,
        tp_drop=0.375,
        since=0.0,
    )
    sq_a = ActiveSqueeze(
        id=1,
        symbol="SQA-USDT-SWAP",
        cycle_id=10,
        kind="pump",
        on_at=NOW,
        funding_bps=-12.0,
        retail_ls=1.1,
        basis_bps=-5.0,
    )
    sq_b = ActiveSqueeze(
        id=2,
        symbol="SQB-USDT-SWAP",
        cycle_id=11,
        kind="pump",
        on_at=NOW,
        funding_bps=-45.0,
        retail_ls=1.3,
        basis_bps=-15.0,
    )
    sq_fall = ActiveSqueeze(
        id=3,
        symbol="FALL-USDT-SWAP",
        cycle_id=12,
        kind="fall",
        on_at=NOW,
        funding_bps=-60.0,
        retail_ls=1.4,
        basis_bps=-20.0,
    )
    stars = [desk.StarCoin(symbol="STAR-USDT-SWAP")]
    avoid_stars = [
        desk.StarCoin(symbol="AVOID1-USDT-SWAP", hint_avoid=True, funding=-0.0012),
        desk.StarCoin(symbol="AVOID2-USDT-SWAP", hint_avoid=True, funding=-0.0035),
    ]
    assert (
        desk.choose_default_symbol(
            lit=[lit_item],
            pump_squeeze=[sq_a, sq_b],
            avoid_coins=avoid_stars,
            fall_squeeze=[sq_fall],
            stars=avoid_stars + stars,
        )
        == "LIT-USDT-SWAP"
    )
    assert (
        desk.choose_default_symbol(
            lit=[],
            pump_squeeze=[sq_a, sq_b],
            avoid_coins=avoid_stars,
            fall_squeeze=[sq_fall],
            stars=avoid_stars + stars,
        )
        == "SQB-USDT-SWAP"
    )
    assert (
        desk.choose_default_symbol(
            lit=[],
            pump_squeeze=[],
            avoid_coins=avoid_stars,
            fall_squeeze=[sq_fall],
            stars=avoid_stars + stars,
        )
        == "AVOID2-USDT-SWAP"
    )
    assert (
        desk.choose_default_symbol(
            lit=[],
            pump_squeeze=[],
            fall_squeeze=[sq_fall],
            stars=stars,
        )
        == "FALL-USDT-SWAP"
    )
    # Up model stopped: fallback goes straight from fall_squeeze to stars.
    assert (
        desk.choose_default_symbol(
            lit=[], pump_squeeze=[], fall_squeeze=[], stars=stars
        )
        == "STAR-USDT-SWAP"
    )
    assert (
        desk.choose_default_symbol(lit=[], pump_squeeze=[], fall_squeeze=[], stars=[])
        is None
    )


def test_desk_old_cache_with_rank_and_ranks_deserializes_and_no_read_latest_up():
    # Advisor check 2: cached payloads from before the deploy with `rank` / `ranks`
    # MUST deserialize cleanly without raising validation errors.
    coin = desk.StarCoin.model_validate({"symbol": "OLD-USDT-SWAP", "rank": 3})
    assert coin.symbol == "OLD-USDT-SWAP"
    assert coin.rank == 3
    coin_new = desk.StarCoin.model_validate({"symbol": "NEW-USDT-SWAP"})
    assert coin_new.rank is None

    old_slow_json = json.dumps(
        {
            "cached_at": NOW.isoformat(),
            "hourly_ctx": {},
            "open_cycles": {},
            "top_watch": {
                "signals": [],
                "tally": {
                    "n": 0,
                    "resolved": 0,
                    "win": 0,
                    "lose": 0,
                    "neither": 0,
                    "mean_short_return_24h": None,
                },
            },
            "rockets": [],
            "rocket_tally": {
                "n": 0,
                "scored": 0,
                "mean_x1": None,
                "mean_x2": None,
                "mean_rand_x1": None,
                "mean_rand_x2": None,
                "win_share_x1": None,
            },
            "rocket_blocked_tally": {
                "n": 0,
                "scored": 0,
                "mean_x1": None,
                "mean_x2": None,
                "mean_rand_x1": None,
                "mean_rand_x2": None,
                "win_share_x1": None,
            },
            "ranks": [{"symbol": "UP1-USDT-SWAP", "rank": 1}],
            "phase_base": [],
        }
    )
    parsed = desk.SlowSnapshot.model_validate_json(old_slow_json)
    assert parsed.ranks[0].symbol == "UP1-USDT-SWAP"
    assert parsed.ranks[0].rank == 1
    assert not hasattr(desk, "read_latest_up")


def test_build_feed_ordering_kinds_and_short_sign():
    warning_events = [
        {
            "symbol": "A-USDT-SWAP",
            "lit_at": NOW - timedelta(hours=4),
            "cleared_at": NOW - timedelta(hours=3),
            "price": 1.0,
            "ls": 1.2,
            "tp": 0.9,
            "ls_min": 0.4,
            "tp_max": 1.5,
        }
    ]
    tw_signals = [
        TopWatchSignal(
            id=1,
            symbol="B-USDT-SWAP",
            signal_at=NOW - timedelta(hours=2),
            price=1.0,
            climax_at=NOW - timedelta(hours=2, minutes=10),
            rise=0.8,
            vol_x=15.0,
            sl60=2000,
            ll60=100,
            buy5=100,
            sell5=200,
            obi5=-0.1,
            long5=10,
            short5=20,
            high_since_start=1.1,
            resolved_at=NOW - timedelta(hours=1),
            result="win",
            ret_24h=-0.12,
            max_up=0.02,
            max_down=-0.15,
        ),
        TopWatchSignal(
            id=2,
            symbol="OLD-USDT-SWAP",
            signal_at=NOW - timedelta(days=8),
            price=1.0,
            climax_at=NOW - timedelta(days=8),
            rise=0.5,
            vol_x=10.0,
            sl60=1000,
            ll60=100,
            buy5=100,
            sell5=100,
            obi5=0.0,
            long5=0,
            short5=0,
            high_since_start=1.0,
            resolved_at=None,
            result=None,
            ret_24h=None,
            max_up=None,
            max_down=None,
        ),
    ]
    squeeze_events = [
        {
            "id": 7,
            "symbol": "C-USDT-SWAP",
            "cycle_id": 70,
            "on_at": NOW - timedelta(hours=5),
            "off_at": NOW - timedelta(minutes=30),
            "funding_bps_on": -35.0,
            "retail_ls_on": 1.4,
            "basis_bps_on": -12.0,
            "funding_bps_last": -2.0,
            "retail_ls_last": 1.1,
            "basis_bps_last": -1.0,
        }
    ]
    rockets = [
        RocketSignal(
            id=10,
            cycle_id=100,
            symbol="D-USDT-SWAP",
            anchor_at=NOW - timedelta(minutes=20),
            fill_at=None,
            price=None,
            rise_pct=65.0,
            hours_up=12.0,
            funding_bps=-10.0,
            retail_ls=1.2,
            oi_change_pct=30.0,
            blocked=True,
            status="pending",
            x1_ret=None,
            x1_exit_at=None,
            x1_reason=None,
            x1_censored=False,
            x2_ret=None,
            x2_censored=False,
            max_up_72h=None,
            max_down_72h=None,
            rand_x1_ret=None,
            rand_x2_ret=None,
            rand_forced=None,
            scored_at=None,
        ),
        RocketSignal(
            id=11,
            cycle_id=101,
            symbol="E-USDT-SWAP",
            anchor_at=NOW - timedelta(days=3),
            fill_at=NOW - timedelta(days=3),
            price=2.0,
            rise_pct=88.0,
            hours_up=10.0,
            funding_bps=1.0,
            retail_ls=0.9,
            oi_change_pct=25.0,
            blocked=False,
            status="scored",
            x1_ret=0.145,
            x1_exit_at=NOW - timedelta(minutes=15),
            x1_reason="time",
            x1_censored=False,
            x2_ret=0.11,
            x2_censored=False,
            max_up_72h=0.05,
            max_down_72h=-0.2,
            rand_x1_ret=0.02,
            rand_x2_ret=0.01,
            rand_forced=0,
            scored_at=NOW - timedelta(minutes=15),
        ),
    ]
    liq_bursts = [
        {
            "time": NOW - timedelta(minutes=5),
            "symbol": "C-USDT-SWAP",
            "short_liq": 2100.0,
            "long_liq": 100.0,
        }
    ]
    feed = desk._build_feed(
        now=NOW,
        warning_events=warning_events,
        top_watch_signals=tw_signals,
        squeeze_events=squeeze_events,
        rockets=rockets,
        liq_bursts=liq_bursts,
    )
    assert [item.time for item in feed] == sorted(
        (item.time for item in feed), reverse=True
    )
    kinds = {item.kind for item in feed}
    assert kinds == {
        "liq_burst",
        "rocket",
        "rocket_blocked",
        "squeeze_off",
        "squeeze_on",
        "top_watch",
        "cleared",
        "lit",
    }
    assert all(item.symbol != "OLD-USDT-SWAP" for item in feed)
    tw_row = next(item for item in feed if item.kind == "top_watch")
    assert "+12.0%" in tw_row.fact
    rk_blocked = next(item for item in feed if item.kind == "rocket_blocked")
    assert "拦截" in rk_blocked.fact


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
        LIT_SYMBOL,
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
    await db.execute(
        """
        UPDATE market_features_1m
        SET account_ls_ratio = CASE symbol
                WHEN 'DESKFIXTURE3-USDT-SWAP' THEN 1.4
                ELSE 1.6 END,
            account_ls_status = CASE symbol
                WHEN 'DESKFIXTURE5-USDT-SWAP' THEN 'STALE'
                ELSE 'VALID' END,
            funding_rate = CASE symbol
                WHEN 'DESKFIXTURE3-USDT-SWAP' THEN -0.0015
                ELSE -0.0020 END,
            funding_status = 'VALID'
        WHERE time = $1
          AND symbol IN (
              'DESKFIXTURE3-USDT-SWAP',
              'DESKFIXTURE4-USDT-SWAP',
              'DESKFIXTURE5-USDT-SWAP'
          )
        """,
        NOW - timedelta(minutes=1),
    )


async def seed_hourly_and_cycles(db):
    end_hour = NOW.replace(minute=0, second=0, microsecond=0)
    # 24h prior price = 12 (cur 24 => +100%), 7d median vol = 100, latest = 300.
    rows = [
        (end_hour - timedelta(hours=48), SYMBOL, 10, 10, 11, 9, 100.0, 100.0, -0.0005),
        (end_hour - timedelta(hours=24), SYMBOL, 11, 12, 13, 11, 100.0, 120.0, -0.0004),
        (START, SYMBOL, 10, 12, 13, 10, 100.0, 120.0, -0.0010),
        (START + timedelta(hours=1), SYMBOL, 12, 20, 21, 12, 200.0, 300.0, -0.0020),
        (START + timedelta(hours=2), SYMBOL, 20, 23, 24, 19, 300.0, 460.0, -0.0025),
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
    cycle_id = await db.fetchval(
        """
        INSERT INTO library_cycles
          (symbol, direction, kind, status, start_at, start_price,
           trigger_at, extreme_at, extreme_price, move_pct, sources)
        VALUES ($1, 'up', 'fast', 'open', $2, 12.0, $3, $4, 24.0, 1.0,
                ARRAY['detector'])
        RETURNING id
        """,
        SYMBOL,
        START,
        START + timedelta(hours=1),
        START + timedelta(hours=1),
    )
    return cycle_id


async def seed_market_signals(db, cycle_id):
    bar = NOW - timedelta(hours=1)
    await db.execute(
        """
        INSERT INTO top_warning_live
          (symbol, state, price, low30, ls, ls_min, tp, tp_max, minute_at, updated_at)
        VALUES
          ($1, 'pump', 24, 9, 0.327, 0.226, 1.427, 1.5, $2, $2),
          ($3, 'lit', 5.5, 2.0, 1.4, 0.4, 0.7, 1.5, $2, $2),
          ('DESKFIXTURE2-USDT-SWAP', 'past_top', 10, 4, 1.5, 0.4, 0.7, 1.5, $2, $2),
          ('DESKFIXTURE3-USDT-SWAP', 'past_top', 10, 4, 1.4, 0.4, 0.7, 1.5, $2, $2),
          ('DESKFIXTURE4-USDT-SWAP', 'past_top', 10, 4, 1.6, 0.4, 0.7, 1.5, $4, $4),
          ('DESKFIXTURE5-USDT-SWAP', 'past_top', 10, 4, 1.6, 0.4, 0.7, 1.5, $2, $2),
          ('BTC-USDT-SWAP', 'past_top', 100, 40, 1.6, 0.4, 0.7, 1.5, $2, $2)
        """,
        SYMBOL,
        NOW,
        LIT_SYMBOL,
        NOW - timedelta(minutes=6),
    )
    await db.execute(
        """
        INSERT INTO top_warning_events
          (symbol, lit_at, cleared_at, price, ls, tp, low30, ls_min, tp_max)
        VALUES ($1, $2, NULL, 5.5, 1.4, 0.7, 2.0, 0.4, 1.5),
               ($3, $4, $5, 10.0, 1.2, 0.8, 4.0, 0.5, 1.4)
        """,
        LIT_SYMBOL,
        NOW - timedelta(minutes=25),
        "DESKCLEARED-USDT-SWAP",
        NOW - timedelta(hours=4),
        NOW - timedelta(hours=3),
    )
    await db.execute(
        """
        INSERT INTO phase_hours
          (hour, symbol, status, phase, fetched_at, launch_bar, base,
           peak_close, base_next, above, fund_1d, fund_14d)
        VALUES ($1, $2, 'ready', 'rally', $3, $1, 23, 56, 23, true, .0001, .0002),
               ($1, 'DESKFIXTURE1-USDT-SWAP', 'ready', 'range', $3,
                NULL, NULL, NULL, 7, false, NULL, NULL)
        """,
        bar,
        SYMBOL,
        NOW,
    )
    await db.execute("UPDATE opportunity_models SET active=false WHERE kind='up'")
    await db.execute(
        """
        INSERT INTO opportunity_models
          (version, kind, label, features, weights, intercept, mean, sd, trained_from,
           trained_until, calibration, metrics, active)
        VALUES ('desk-fixture', 'up', 'Desk', '[]', '[]', 0, '[]', '[]', $1, $1, '{}',
                '{"precision":{"10":{"rate":0.12,"base":0.021}}}', true)
        """,
        START,
    )
    await db.execute(
        """
        INSERT INTO opportunity_predictions
          (hour, symbol, model_version, kind, rank, score, eligible, already_moving)
        VALUES ($1, 'DESKFIXTURE1-USDT-SWAP', 'desk-fixture', 'up', 1, 0.7, true, false)
        """,
        START,
    )
    await db.execute(
        """
        INSERT INTO cycle_watch_squeeze
          (cycle_id, kind, symbol, on_at, off_at, funding_bps_on, retail_ls_on,
           basis_bps_on, funding_bps_last, retail_ls_last, basis_bps_last, updated_at)
        VALUES
          ($1, 'pump', $2, $3, NULL, -41.0, 1.37, -10.0, -41.0, 1.37, -10.0, $4),
          ($1 + 1000, 'pump', $5, $6, $7, -25.0, 1.1, -5.0, -3.0, 1.0, -1.0, $4),
          ($1 + 1001, 'fall', 'DESKFIXTURE2-USDT-SWAP', $3, NULL, -50.0, 1.4, -12.0,
           -55.0, 1.5, -14.0, $4)
        """,
        cycle_id,
        SYMBOL,
        NOW - timedelta(hours=1),
        NOW,
        CLOSED_SQ_SYMBOL,
        NOW - timedelta(hours=6),
        NOW - timedelta(hours=2),
    )
    await db.execute(
        """
        INSERT INTO cycle_watch_rocket
          (cycle_id, symbol, anchor_at, fill_at, price, start_at, start_price,
           running_high, high_hour, rise_pct, hours_up, base30, funding_bps,
           retail_ls, oi_change_pct, blocked, status, x1_ret, x1_reason,
           x2_ret, rand_x1_ret, rand_x2_ret, scored_at)
        VALUES
          ($1, $2, $3, NULL, NULL, $4, 12.0, 24.0, $5, 100.0, 12.0, 10.0, -41.0,
           1.37, 40.0, true, 'pending', NULL, NULL, NULL, NULL, NULL, NULL),
          ($1 + 2000, 'DESKROCKET-USDT-SWAP', $6, $6, 2.0, $6, 1.0, 2.0, $6,
           80.0, 14.0, 1.0, 2.0, 0.9, 30.0, false, 'scored', 0.14, 'time',
           0.11, 0.02, 0.01, $7)
        """,
        cycle_id,
        SYMBOL,
        NOW - timedelta(minutes=20),
        START,
        START + timedelta(hours=1),
        NOW - timedelta(days=4),
        NOW - timedelta(minutes=15),
    )
    await db.execute(
        """
        INSERT INTO top_watch_signals
          (symbol, signal_at, price, climax_at, rise, vol_x, sl60, ll60,
           buy5, sell5, obi5, long5, short5, high_since_start,
           resolved_at, result, ret_24h, max_up, max_down)
        VALUES
          ($1, $2, 24.0, $2, 0.9, 25.0, 5000, 100, 100, 200, -0.2, 10, 50, 25.0,
           NULL, NULL, NULL, NULL, NULL),
          ('DESKTW-USDT-SWAP', $3, 10.0, $3, 0.6, 12.0, 3000, 100, 100, 200, -0.1,
           10, 20, 10.5, $4, 'win', -0.15, 0.02, -0.20)
        """,
        SYMBOL,
        NOW - timedelta(hours=2),
        NOW - timedelta(days=2),
        NOW - timedelta(days=1),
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
        cycle_id = await seed_hourly_and_cycles(db)
        await seed_market_signals(db, cycle_id)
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
        assert data.header.open_up_cycles >= 1
        assert data.header.squeeze_count == 1
        assert data.header.fall_squeeze_count == 1
        assert data.header.avoid_count == 1
        assert data.header.lit_count == 1
        assert data.header.top_watch_24h_count == 1
        assert data.header.bot_state == "running"
        assert data.header.bot_directions == "多空"
        assert data.header.bot_disarm_reason is None
        assert data.header.bot_paused is False
        assert data.header.bot_enabled is True
        assert data.default_symbol == LIT_SYMBOL

        stars = {row.symbol: row for row in data.stars}
        sym_star = stars[SYMBOL]
        assert sym_star.color_band == "squeeze"
        assert sym_star.squeeze_kind == "pump"
        assert sym_star.live_phase == "ended"
        assert sym_star.squeeze_funding_bps == pytest.approx(-41.0)
        assert sym_star.pump_funding_bps == pytest.approx(-15.0)
        # Reads provisional newest minute (-0.0030 at NOW) instead of older final.
        assert sym_star.funding == pytest.approx(-0.0030)
        assert sym_star.change_24h == pytest.approx(1.0)
        assert sym_star.cycle_rise == pytest.approx(1.0)
        from backend.opportunities.reference_high import read_reference_highs

        refs = await read_reference_highs(db, NOW, [SYMBOL, "DESKFIXTURE3-USDT-SWAP"])
        assert refs[SYMBOL].source == "cycle"
        # Unpublished minute price_high (25) beats stale library_cycles.top_price (24).
        assert refs[SYMBOL].high == pytest.approx(25.0)
        assert sym_star.high_source == "cycle"
        assert sym_star.drawdown_from_high == pytest.approx(
            sym_star.price / refs[SYMBOL].high - 1.0
        )
        f3 = stars["DESKFIXTURE3-USDT-SWAP"]
        assert f3.high_source == "low30"
        assert f3.drawdown_from_high == pytest.approx(
            f3.price / refs["DESKFIXTURE3-USDT-SWAP"].high - 1.0
        )
        # cur_oi_coins = 480 / 24 = 20, start_oi_coins = 120 / 12 = 10 => 2.0x
        assert sym_star.oi_coins_multiple == pytest.approx(2.0)
        assert sym_star.vol_x == pytest.approx(3.0)
        assert sym_star.top_watch_at is not None
        assert stars[LIT_SYMBOL].color_band == "lit"
        assert stars[LIT_SYMBOL].is_lit is True
        assert stars["DESKFIXTURE2-USDT-SWAP"].color_band == "squeeze_fall"
        assert stars["DESKFIXTURE2-USDT-SWAP"].squeeze_kind == "fall"
        assert stars["DESKFIXTURE2-USDT-SWAP"].is_past_top is True
        assert stars["DESKFIXTURE2-USDT-SWAP"].hint_avoid is False
        assert stars["DESKFIXTURE3-USDT-SWAP"].is_past_top is True
        assert stars["DESKFIXTURE3-USDT-SWAP"].hint_avoid is True
        assert stars["DESKFIXTURE3-USDT-SWAP"].color_band == "avoid"
        assert stars["DESKFIXTURE4-USDT-SWAP"].is_past_top is False
        assert stars["DESKFIXTURE4-USDT-SWAP"].hint_avoid is False
        assert stars["DESKFIXTURE5-USDT-SWAP"].is_past_top is True
        assert stars["DESKFIXTURE5-USDT-SWAP"].ls is None
        assert stars["DESKFIXTURE5-USDT-SWAP"].hint_avoid is False
        assert stars["BTC-USDT-SWAP"].is_past_top is True
        assert stars["BTC-USDT-SWAP"].hint_avoid is False
        assert stars["DESKFIXTURE1-USDT-SWAP"].live_phase == "launch"
        assert stars["DESKFIXTURE1-USDT-SWAP"].color_band == "rally"

        # Arbitrary feed symbol not in stats is present in extra_coins for selection.
        assert CLOSED_SQ_SYMBOL in data.extra_coins

        feed_kinds = {item.kind for item in data.feed}
        assert {
            "lit",
            "cleared",
            "top_watch",
            "squeeze_on",
            "squeeze_off",
            "fall_on",
            "rocket",
            "rocket_blocked",
            "liq_burst",
        } <= feed_kinds
        assert [item.time for item in data.feed] == sorted(
            (item.time for item in data.feed), reverse=True
        )

        # Heat orders pump squeezes first then fall squeezes (deduped).
        assert data.heat_mode == "squeeze"
        assert [row.symbol for row in data.heat] == [SYMBOL, "DESKFIXTURE2-USDT-SWAP"]
        assert len(data.heat[0].cells) == 30
        assert data.heat[0].cells[-1] == pytest.approx(1600.0)
        assert data.heat[0].total == pytest.approx(1600.0)

        # Paper results: top_watch short return NOT double-negated (-(-0.15) == +0.15).
        assert data.paper.top_watch.window_days == 30
        assert data.paper.top_watch.n == 2
        assert data.paper.top_watch.settled == 1
        assert data.paper.top_watch.win == 1
        assert data.paper.top_watch.mean_short_return_24h == pytest.approx(0.15)
        assert data.paper.rocket.window_days == 60
        assert data.paper.rocket.n == 1
        assert data.paper.rocket.settled == 1
        assert data.paper.rocket.blocked_n == 1
        assert data.paper.rocket.mean_x1 == pytest.approx(0.14)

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
            assert response.json()["default_symbol"] == LIT_SYMBOL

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
            live_lit = await client.get(f"/api/desk/live/{LIT_SYMBOL}")
            assert live_lit.status_code == 200
            assert live_lit.json()["price"] == pytest.approx(5.5)
            assert live_lit.json()["price_source"] == "minute"

            # Unknown symbol returns 404.
            missing = await client.get("/api/desk/live/NOPE-USDT-SWAP")
            assert missing.status_code == 404

        stats_map = await desk.latest_stats(db, NOW)
        assert stats_map[SYMBOL].price == 24
        assert stats_map[SYMBOL].funding == pytest.approx(-0.0030)
        assert stats_map[SYMBOL].ls is None
        assert not await db.fetch(LIVE_MINUTE_SQL, NOW + timedelta(minutes=6))

        chart = await desk.read_chart(db, SYMBOL, "1H", NOW, 18)
        assert chart.watch_line == 18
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
        assert chart.phase_portrait is not None
        assert chart.phase_portrait.status == "open"
        assert [pt.segment for pt in chart.phase_portrait.points] == [
            "pre",
            "rise",
            "after_top",
        ]

        coarse_4h = await desk.read_chart(db, SYMBOL, "4H", NOW, None)
        assert len(coarse_4h.buckets) <= 2
        assert coarse_4h.buckets[-1].close == 24

        daily = await desk.read_chart(db, SYMBOL, "1D", NOW, None)
        assert daily.buckets
        assert daily.buckets[-1].close == 23
        assert daily.buckets[-1].oi_coins == pytest.approx(460 / 23)

        empty = await desk.read_chart(db, "UNKNOWN-USDT-SWAP", "1H", NOW, None)
        assert not empty.buckets
        assert empty.phase_portrait is None

        # When no active squeeze exists, heat falls back to top_liq single-CTE query.
        # Also verify active cycle_type_events flow into StarCoin with T1 > T4
        # precedence and no star-map color for S4.
        await db.execute(
            """INSERT INTO cycle_type_events
               (symbol, cycle_id, kind, type, first_at, price_at,
                ref_high, ref_high_at, entry_bar_time, metrics)
               VALUES
               ($1, 9901, 'top', 't4_long_crowd', $2, 23.0, 25.0, $3, $4,
                '{"elapsed_h":2.0,"ls_at_h":1.4}'::jsonb),
               ($1, 9901, 'top', 't1_blowoff', $2, 22.0, 25.0, $3, $4,
                '{"elapsed_h":2.0,"vol_ratio":4.1}'::jsonb),
               ('DESKFIXTURE1-USDT-SWAP', 9902, 'rise', 's4_build', $2, 2.0,
                2.1, $3, $4, '{"hours_up":10,"oi_chg_pct":28}'::jsonb)""",
            SYMBOL,
            NOW - timedelta(minutes=5),
            NOW - timedelta(hours=2),
            NOW - timedelta(minutes=4),
        )
        await db.execute(
            "UPDATE cycle_watch_squeeze SET off_at = $1 WHERE off_at IS NULL",
            NOW - timedelta(minutes=1),
        )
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
        fb_stars = {row.symbol: row for row in fallback.stars}
        assert fb_stars[SYMBOL].top_type == "t1_blowoff"
        assert fb_stars[SYMBOL].top_metrics == {"elapsed_h": 2.0, "vol_ratio": 4.1}
        assert fb_stars[SYMBOL].color_band == "top_signal"
        assert fb_stars["DESKFIXTURE1-USDT-SWAP"].rise_type == "s4_build"
        assert fb_stars["DESKFIXTURE1-USDT-SWAP"].top_type is None
        assert fb_stars["DESKFIXTURE1-USDT-SWAP"].color_band == "rally"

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
                ("phase_live_minute", LIVE_MINUTE_SQL, (NOW,)),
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
