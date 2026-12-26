"""Tests for Binance read-only balance client, snapshots, API, AI panel & host ops."""

from __future__ import annotations

import importlib.util
import json
import os
import sys
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import asyncpg
import ccxt.async_support as ccxt
import httpx
import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from pydantic import SecretStr

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.desk_ai import (
    AI_STATUS_CLAUDE_KEY,
    AI_STATUS_GEMINI_KEY,
    DEEPSEEK_BALANCE_CACHE_KEY,
    DEEPSEEK_BALANCE_CACHE_TTL,
    fetch_deepseek_status,
    parse_claude_redis_status,
    parse_gemini_redis_status,
    read_desk_ai_status,
)
from backend.api.desk_balance import (
    BALANCE_STATUS_REDIS_KEY,
    BalancePoint,
    capture_binance_balance_snapshot,
    compute_balance_change,
    downsample_balance_points,
    read_desk_balance,
)
from backend.api.routes import desk, exchange
from backend.config.key_store import AIConfig, KeyStore
from backend.exchange.binance_client import (
    BinanceReadOnlyClient,
    parse_binance_futures_balance,
)
from backend.exchange.contracts import ExchangeError, ExchangeUnavailable
from backend.exchange.key_store import ExchangeKeyStore, SavedExchangeKeys
from backend.exchange.registry import EXCHANGES

NOW = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
REPO_ROOT = Path(__file__).resolve().parents[1]
OPS_DIR = REPO_ROOT / "ops" / "ai_status"
PUBLISHER_PATH = OPS_DIR / "publish_ai_status.py"


class FakeRedis:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}
        self.ttls: dict[str, int] = {}

    async def get(self, key: str):
        return self.values.get(key)

    async def set(self, key: str, value: str, ex: int | None = None):
        self.values[key] = value
        if ex is not None:
            self.ttls[key] = ex

    async def delete(self, key: str):
        self.values.pop(key, None)


def _make_settings(tmp_path: Path, *, ai_cfg: AIConfig | None = None):
    store = KeyStore(directory=tmp_path)
    if ai_cfg is not None:
        store.save(ai_cfg)

    class _Settings:
        def ai_store(self):
            return store

        def ai_config(self):
            return store.load()

    return _Settings(), store


def _save_bn_keys(store: KeyStore) -> None:
    ExchangeKeyStore(store).save(
        "binance",
        "live",
        SavedExchangeKeys(
            keys={
                "api_key": SecretStr("bn-readonly-key-9876"),
                "secret_key": SecretStr("bn-readonly-secret-xyz"),
            },
            perm="read_only",
            ip=None,
            label="USDⓈ-M 只读",
            uid=None,
            saved_at=NOW,
        ),
    )


async def test_binance_readonly_client_ccxt_stub_and_no_order_methods():
    assert EXCHANGES["binance"].supported is True
    for forbidden in (
        "create_order",
        "place_order",
        "cancel_order",
        "close_position",
        "set_leverage",
    ):
        assert not hasattr(BinanceReadOnlyClient, forbidden)

    closed = False
    seen_cfg: dict = {}

    class _StubUsdm:
        def __init__(self, cfg):
            seen_cfg.update(cfg)

        async def fetch_balance(self):
            return {
                "info": {
                    "totalWalletBalance": "10000.50",
                    "totalUnrealizedProfit": "245.25",
                    "totalMarginBalance": "10245.75",
                    "availableBalance": "8100.00",
                },
                "USDT": {"total": 10000.50, "free": 8100.00},
            }

        async def close(self):
            nonlocal closed
            closed = True

    keys = {
        "api_key": SecretStr("test-bn-key-1234"),
        "secret_key": SecretStr("test-bn-secret"),
    }
    client = BinanceReadOnlyClient(keys, "live", exchange_factory=_StubUsdm)
    snap = await client.fetch_futures_balance()
    assert closed is True
    assert seen_cfg["apiKey"] == "test-bn-key-1234"
    assert seen_cfg["options"]["defaultType"] == "future"
    assert snap == {
        "wallet": pytest.approx(10000.50),
        "upl": pytest.approx(245.25),
        "equity": pytest.approx(10245.75),
        "available": pytest.approx(8100.00),
    }

    # Fallback when info lacks totals -> uses USDT summary
    fallback = parse_binance_futures_balance(
        {"info": {}, "USDT": {"total": 500.0, "free": 420.0}}
    )
    assert fallback == {
        "wallet": 500.0,
        "upl": None,
        "equity": 500.0,
        "available": 420.0,
    }

    # Auth and network errors map cleanly and always close the ccxt instance
    closed_err = False

    class _AuthFailUsdm:
        def __init__(self, cfg):
            del cfg

        async def fetch_balance(self):
            raise ccxt.AuthenticationError("invalid api-key")

        async def close(self):
            nonlocal closed_err
            closed_err = True

    bad_client = BinanceReadOnlyClient(keys, "live", exchange_factory=_AuthFailUsdm)
    with pytest.raises(ExchangeError) as exc_info:
        await bad_client.fetch_futures_balance()
    assert exc_info.value.auth_error is True
    assert closed_err is True

    class _NetFailUsdm:
        def __init__(self, cfg):
            del cfg

        async def fetch_balance(self):
            raise ccxt.NetworkError("timeout")

        async def close(self):
            return None

    net_client = BinanceReadOnlyClient(keys, "live", exchange_factory=_NetFailUsdm)
    with pytest.raises(ExchangeUnavailable):
        await net_client.fetch_futures_balance()


def test_exchange_route_accepts_binance_readonly_keys(tmp_path, monkeypatch):
    settings, _ = _make_settings(tmp_path)
    app = FastAPI()
    app.state.settings = settings
    app.include_router(exchange.router, prefix="/api")
    app.dependency_overrides[current_user] = lambda: {"username": "operator"}

    class _OkClient:
        async def account_config(self):
            return {
                "uid": None,
                "acct_lv": None,
                "pos_mode": None,
                "perm": "read_only",
                "ip": None,
                "label": "USDⓈ-M 只读",
            }

    monkeypatch.setitem(
        EXCHANGES,
        "binance",
        replace(EXCHANGES["binance"], factory=lambda _s, _k, _e: _OkClient()),
    )

    with TestClient(app) as client:
        res = client.put(
            "/api/exchanges/binance/keys/live",
            json={"api_key": "bn-key-4321", "secret_key": "bn-secret-9999"},
        )
        assert res.status_code == 200
        body = res.json()
        assert body["configured"] is True
        assert body["masked_api_key"] == "••••4321"
        assert body["perm"] == "read_only"

        listed = client.get("/api/exchanges").json()
        bn_row = next(r for r in listed if r["id"] == "binance")
        assert bn_row["supported"] is True
        assert bn_row["status"]["live"]["configured"] is True

        del_res = client.delete("/api/exchanges/binance/keys/live")
        assert del_res.status_code == 204


async def test_balance_snapshot_job_and_read_api_ranges(tmp_path):
    settings, store = _make_settings(tmp_path)
    redis = FakeRedis()

    # 1) Unconfigured -> job is a no-op, API returns "未填写币安密钥"
    no_key_res = await capture_binance_balance_snapshot(settings, None, redis, now=NOW)
    assert no_key_res == {"status": "no_keys"}
    unconf = await read_desk_balance(settings, None, redis, "24h", now=NOW)
    assert unconf.configured is False
    assert unconf.status == "未填写币安密钥"
    assert unconf.points == []

    # 2) Save keys and run snapshot job with a fake DB + stub client
    _save_bn_keys(store)
    stored_rows: list[dict] = []

    class _FakeDB:
        @asynccontextmanager
        async def transaction(self, **_kw):
            yield self

        async def execute(self, sql, *args, **_kw):
            if "INSERT INTO bn.account_balance_snapshots" in sql:
                t, ex, env, w, u, eq, av = args
                stored_rows.append(
                    {
                        "time": t,
                        "exchange": ex,
                        "env": env,
                        "wallet": w,
                        "upl": u,
                        "equity": eq,
                        "available": av,
                    }
                )

        async def fetchval(self, sql, *_a, **_kw):
            if "to_regclass" in sql:
                return True
            return None

        async def fetch(self, _sql, _ex, _env, start, end, **_kw):
            return [
                r
                for r in sorted(stored_rows, key=lambda x: x["time"])
                if start <= r["time"] <= end
            ]

        async def fetchrow(self, _sql, *_a, **_kw):
            return (
                sorted(stored_rows, key=lambda x: x["time"])[-1]
                if stored_rows
                else None
            )

    db = _FakeDB()

    class _SnapClient:
        def __init__(self, equity: float):
            self._eq = equity

        async def fetch_futures_balance(self):
            return {
                "wallet": self._eq - 10.0,
                "upl": 10.0,
                "equity": self._eq,
                "available": self._eq - 100.0,
            }

    # Seed snapshots at -10d, -3d, -6h, and NOW
    for delta, eq in (
        (timedelta(days=10), 9000.0),
        (timedelta(days=3), 9500.0),
        (timedelta(hours=6), 10000.0),
        (timedelta(0), 10200.0),
    ):
        r = await capture_binance_balance_snapshot(
            settings,
            db,
            redis,
            now=NOW - delta,
            client_factory=lambda _s, _k, _e, v=eq: _SnapClient(v),
        )
        assert r["status"] == "ok"

    b24 = await read_desk_balance(settings, db, redis, "24h", now=NOW)
    assert b24.configured is True
    assert b24.status == "ok"
    assert len(b24.points) == 2
    assert b24.latest is not None and b24.latest.equity == pytest.approx(10200.0)
    assert b24.change_usdt == pytest.approx(200.0)
    assert b24.change_pct == pytest.approx(0.02)

    b7 = await read_desk_balance(settings, db, redis, "7d", now=NOW)
    assert len(b7.points) == 3
    assert b7.change_usdt == pytest.approx(700.0)

    b30 = await read_desk_balance(settings, db, redis, "30d", now=NOW)
    assert len(b30.points) == 4
    assert b30.change_usdt == pytest.approx(1200.0)

    # 3) Fetch error never crashes; records error status in Redis and surfaces in API
    class _FailingClient:
        async def fetch_futures_balance(self):
            raise ExchangeUnavailable("币安暂不可达：NetworkError")

    err_res = await capture_binance_balance_snapshot(
        settings,
        db,
        redis,
        now=NOW + timedelta(minutes=5),
        client_factory=lambda _s, _k, _e: _FailingClient(),
    )
    assert err_res["status"] == "error"
    assert BALANCE_STATUS_REDIS_KEY in redis.values
    b_err = await read_desk_balance(settings, db, redis, "24h", now=NOW)
    assert b_err.status.startswith("读取失败:")
    assert "NetworkError" in b_err.status

    # Downsampling helper preserves endpoints and enforces cap
    many = [
        BalancePoint(time=NOW - timedelta(minutes=5 * i), equity=1000.0 + i)
        for i in range(400)
    ]
    ds = downsample_balance_points(many, max_points=50)
    assert len(ds) == 50
    assert ds[0] == many[0] and ds[-1] == many[-1]
    assert compute_balance_change([], None) == (None, None)


async def test_ai_status_redis_parsing_and_deepseek_balance_mocked(tmp_path):
    # 1) Claude Redis status parsing (running, rate_limited, day rollover, stale)
    empty_c = parse_claude_redis_status(None, now=NOW)
    assert empty_c.state == "offline"
    assert empty_c.quota_text == "额度无法直接查询"

    raw_c = json.dumps(
        {
            "state": "rate_limited",
            "calls_date": "2026-12-26",
            "calls_today": 17,
            "last_call_at": "2026-12-26T09:50:00+00:00",
            "last_success_at": "2026-12-26T09:45:00+00:00",
            "last_limit_at": "2026-12-26T09:50:00+00:00",
            "last_limit_reset": "resets 12pm (UTC)",
            "models": {
                "writer": "claude-opus-5-5",
                "auditor": "claude-sonnet-5-5",
            },
            "updated_at": "2026-12-26T09:55:00+00:00",
        }
    )
    parsed_c = parse_claude_redis_status(raw_c, now=NOW)
    assert parsed_c.state == "rate_limited"
    assert parsed_c.calls_today == 17
    assert parsed_c.last_limit_reset == "resets 12pm (UTC)"
    assert parsed_c.quota_text == "额度无法直接查询"
    assert parsed_c.models == ["写: claude-opus-5-5", "审: claude-sonnet-5-5"]

    # Next day resets calls_today to 0 and marks stale heartbeat
    stale_c = parse_claude_redis_status(raw_c, now=NOW + timedelta(days=1))
    assert stale_c.calls_today == 0
    assert stale_c.state == "offline"

    # 2) Gemini Redis status parsing
    raw_g = json.dumps(
        {
            "agents": [
                {"name": "advisor", "status": "working"},
                {"name": "writer2", "status": "idle"},
                {"name": "writer3", "status": "offline"},
                {"name": "antigravity", "status": "idle"},
            ],
            "updated_at": "2026-12-26T09:59:00+00:00",
        }
    )
    parsed_g = parse_gemini_redis_status(raw_g, now=NOW)
    assert parsed_g.state == "running"
    assert parsed_g.state_label == "1/4 工作中"
    assert parsed_g.quota_text == "额度无法直接查询"
    assert [a.name for a in parsed_g.agents] == [
        "advisor",
        "writer2",
        "writer3",
        "antigravity",
    ]
    stale_g = parse_gemini_redis_status(raw_g, now=NOW + timedelta(minutes=10))
    assert stale_g.state == "offline"
    assert all(a.status == "offline" for a in stale_g.agents)

    # 3) DeepSeek balance: unconfigured vs mocked HTTP + 10 min cache + secret safety
    redis = FakeRedis()
    ds_none = await fetch_deepseek_status(None, redis, now=NOW)
    assert ds_none.state == "unconfigured"
    assert ds_none.quota_text == "未配置"

    secret_val = "sk-deepseek-super-secret-token-999"
    ds_cfg = AIConfig(
        provider="deepseek", api_key=SecretStr(secret_val), model="deepseek-v4-pro"
    )
    hits = 0

    def _respond(req: httpx.Request) -> httpx.Response:
        nonlocal hits
        hits += 1
        assert str(req.url) == "https://api.deepseek.com/user/balance"
        assert req.headers["Authorization"] == f"Bearer {secret_val}"
        return httpx.Response(
            200,
            json={
                "is_available": True,
                "balance_infos": [{"currency": "CNY", "total_balance": "48.50"}],
            },
        )

    transport = httpx.MockTransport(_respond)
    ds_ok = await fetch_deepseek_status(ds_cfg, redis, now=NOW, transport=transport)
    assert hits == 1
    assert ds_ok.state == "configured"
    assert ds_ok.balance == pytest.approx(48.50)
    assert ds_ok.currency == "CNY"
    assert ds_ok.quota_text == "48.50 CNY"
    assert redis.ttls[DEEPSEEK_BALANCE_CACHE_KEY] == DEEPSEEK_BALANCE_CACHE_TTL

    # Second call served from 10 min Redis cache without another HTTP hit
    ds_cached = await fetch_deepseek_status(ds_cfg, redis, now=NOW, transport=transport)
    assert hits == 1
    assert ds_cached.quota_text == "48.50 CNY"

    # Full read_desk_ai_status aggregates all 3 providers and never leaks secret
    settings, _ = _make_settings(tmp_path, ai_cfg=ds_cfg)
    redis.values[AI_STATUS_CLAUDE_KEY] = raw_c
    redis.values[AI_STATUS_GEMINI_KEY] = raw_g
    full = await read_desk_ai_status(settings, redis, now=NOW, transport=transport)
    assert [p.id for p in full.providers] == ["claude", "gemini", "deepseek"]
    assert secret_val not in full.model_dump_json()


def test_desk_balance_and_ai_http_routes(tmp_path, monkeypatch):
    settings, _ = _make_settings(tmp_path)
    app = FastAPI()
    app.state.settings = settings
    app.include_router(desk.router, prefix="/api", dependencies=[Depends(current_user)])
    redis = FakeRedis()
    app.dependency_overrides[get_db] = lambda: None
    app.dependency_overrides[get_redis] = lambda: redis

    with TestClient(app) as client:
        assert client.get("/api/desk/balance").status_code == 401
        assert client.get("/api/desk/ai-status").status_code == 401

        app.dependency_overrides[current_user] = lambda: {"username": "operator"}
        bad_range = client.get("/api/desk/balance", params={"range": "99d"})
        assert bad_range.status_code == 422
        bal = client.get("/api/desk/balance", params={"range": "7d"})
        assert bal.status_code == 200
        assert bal.json()["status"] == "未填写币安密钥"
        assert bal.json()["range"] == "7d"

        ai_res = client.get("/api/desk/ai-status")
        assert ai_res.status_code == 200
        ids = [p["id"] for p in ai_res.json()["providers"]]
        assert ids == ["claude", "gemini", "deepseek"]


def test_host_ai_status_publisher_log_parser_and_units(tmp_path):
    spec = importlib.util.spec_from_file_location(
        "publish_ai_status_mod", PUBLISHER_PATH
    )
    assert spec is not None and spec.loader is not None
    pub = importlib.util.module_from_spec(spec)
    sys.modules["publish_ai_status_mod"] = pub
    spec.loader.exec_module(pub)

    assert (
        pub.extract_reset_text("You've hit your 5-hour limit · resets 12pm (UTC)")
        == "resets 12pm (UTC)"
    )
    assert pub.extract_reset_text("plain error") is None

    log_lines = [
        "2026-12-25T23:55:00Z [claude_cycle_review_helper] start cycle_id=1 "
        "symbol=OLD-USDT-SWAP attempt=1 stage=cycle_review model=claude-opus-5-5",
        "2026-12-25T23:56:00Z [claude_cycle_review_helper] done cycle_id=1 "
        "symbol=OLD-USDT-SWAP stage=cycle_review verdict=keep",
        "2026-12-26T08:05:00Z [claude_cycle_review] started compose=/c batch=3 "
        "parallel=2 timeout=600s model=claude-opus-5-5",
        "2026-12-26T08:06:01Z [claude_cycle_review_helper] start cycle_id=524 "
        "symbol=BARD-USDT-SWAP attempt=1 stage=report_write model=claude-opus-5-5",
        "2026-12-26T08:07:52Z [claude_cycle_review_helper] done cycle_id=524 "
        "symbol=BARD-USDT-SWAP stage=report_write verdict=None",
        "2026-12-26T08:08:09Z [claude_cycle_review_helper] start cycle_id=524 "
        "symbol=BARD-USDT-SWAP attempt=1 stage=report_audit model=claude-sonnet-5-5",
        "2026-12-26T08:08:27Z [claude_cycle_review_helper] done cycle_id=524 "
        "symbol=BARD-USDT-SWAP stage=report_audit verdict=pass",
        "2026-12-26T09:08:32Z [claude_cycle_review_helper] start lessons_synthesis",
        "2026-12-26T09:08:56Z [claude_cycle_review_helper] "
        "done lessons_synthesis proposed=1",
        "2026-12-26T09:15:00Z [claude_cycle_review_helper] subscription_limit "
        "cycle_id=525 symbol=FOO-USDT-SWAP detail=You've hit your 5-hour limit · "
        "resets 12pm (UTC)",
        "2026-12-26T09:15:02Z [claude_cycle_review] subscription usage/rate limit "
        "hit; backing off 1800s",
    ]

    limited = pub.parse_claude_log(log_lines, now=NOW, service_active=True)
    assert limited["state"] == "rate_limited"
    assert limited["calls_date"] == "2026-12-26"
    assert limited["calls_today"] == 3
    assert limited["success_today"] == 3
    assert limited["last_call_at"] == "2026-12-26T09:08:32+00:00"
    assert limited["last_success_at"] == "2026-12-26T09:08:56+00:00"
    assert limited["last_limit_at"] == "2026-12-26T09:15:02+00:00"
    assert limited["last_limit_reset"] == "resets 12pm (UTC)"
    assert limited["models"] == {
        "review": "claude-opus-5-5",
        "writer": "claude-opus-5-5",
        "auditor": "claude-sonnet-5-5",
    }

    # Verify compatibility with backend desk_ai parser
    parsed_api = parse_claude_redis_status(json.dumps(limited), now=NOW)
    assert parsed_api.state == "rate_limited"
    assert parsed_api.calls_today == 3
    assert parsed_api.last_limit_reset == "resets 12pm (UTC)"

    # Subsequent idle sleep switches state to sleeping while preserving limit info
    sleeping = pub.parse_claude_log(
        [
            *log_lines,
            "2026-12-26T09:46:00Z [claude_cycle_review] no eligible cycles; "
            "sleeping 600s",
        ],
        now=NOW,
        service_active=True,
    )
    assert sleeping["state"] == "sleeping"
    assert sleeping["last_limit_reset"] == "resets 12pm (UTC)"

    # Stopped systemd service overrides log state
    stopped = pub.parse_claude_log(log_lines, now=NOW, service_active=False)
    assert stopped["state"] == "stopped"

    # Tail reader works on real file and handles missing files gracefully
    sample_log = tmp_path / "claude_cycle_review.log"
    sample_log.write_text("\n".join(log_lines) + "\n", encoding="utf-8")
    tail = pub.read_log_tail_lines(str(sample_log))
    assert len(tail) == len(log_lines)
    assert pub.read_log_tail_lines(str(tmp_path / "missing.log")) == []

    assert pub.parse_herdr_agent("advisor", '{"agent_status": "working"}', 0) == {
        "name": "advisor",
        "status": "working",
    }
    assert pub.parse_herdr_agent("writer2", "agent_status: idle\n", 0) == {
        "name": "writer2",
        "status": "idle",
    }
    assert pub.parse_herdr_agent("writer3", "", 1) == {
        "name": "writer3",
        "status": "offline",
    }

    gem = pub.build_gemini_status(
        [
            {"name": "advisor", "status": "working"},
            {"name": "writer2", "status": "blocked"},
            {"name": "writer3", "status": "offline"},
        ],
        now=NOW,
    )
    assert gem["working_count"] == 1
    assert gem["blocked_count"] == 1
    assert gem["online_count"] == 2

    service_unit = (OPS_DIR / "ai-status-publisher.service").read_text(encoding="utf-8")
    timer_unit = (OPS_DIR / "ai-status-publisher.timer").read_text(encoding="utf-8")
    assert "--mode both" in service_unit
    assert "/root/ops-tools/logs/claude_cycle_review.log" in service_unit
    assert "OnCalendar=*:*:00" in timer_unit


@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="CI Timescale required"
)
async def test_db_account_balance_snapshots_roundtrip(tmp_path):
    """Real TimescaleDB integration test for bn.account_balance_snapshots."""
    settings, store = _make_settings(tmp_path)
    _save_bn_keys(store)
    redis = FakeRedis()
    conn = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    tx = conn.transaction()
    await tx.start()
    try:

        class _StubClient:
            def __init__(self, eq: float):
                self._eq = eq

            async def fetch_futures_balance(self):
                return {
                    "wallet": self._eq - 5.0,
                    "upl": 5.0,
                    "equity": self._eq,
                    "available": self._eq - 20.0,
                }

        for delta, eq in (
            (timedelta(hours=2), 2000.0),
            (timedelta(0), 2150.0),
        ):
            r = await capture_binance_balance_snapshot(
                settings,
                conn,
                redis,
                now=NOW - delta,
                client_factory=lambda _s, _k, _e, v=eq: _StubClient(v),
            )
            assert r["status"] == "ok"

        res = await read_desk_balance(settings, conn, redis, "24h", now=NOW)
        assert res.status == "ok"
        assert res.configured is True
        assert len(res.points) >= 2
        assert res.latest is not None
        assert res.latest.equity == pytest.approx(2150.0)
        assert res.change_usdt == pytest.approx(150.0)
    finally:
        await tx.rollback()
        await conn.close()
