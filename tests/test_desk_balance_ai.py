"""Tests for Binance read-only balance client, snapshots, API, AI panel & host ops."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import sys
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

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
    BALANCE_EXCHANGES,
    BALANCE_STATUS_REDIS_PREFIX,
    _fetch_okx_balance,
    build_points_with_gaps,
    capture_all_balance_snapshots,
    choose_bucket_seconds,
    clear_exchange_balance_status,
    compute_exchange_windows,
    compute_total_balance_change,
    read_desk_balance,
    sanitize_balance_error,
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


def _save_okx_keys(
    store: KeyStore,
    *,
    uid: str = "99887766",
    ip: str = "203.0.113.42",
) -> SavedExchangeKeys:
    rec = SavedExchangeKeys(
        keys={
            "api_key": SecretStr("okx-live-key-112233445566"),
            "secret_key": SecretStr("okx-live-secret-abcdef123456"),
            "passphrase": SecretStr("okx-pass-supersecret"),
        },
        perm="read_only",
        ip=ip,
        label="OKX 只读",
        uid=uid,
        saved_at=NOW,
    )
    ExchangeKeyStore(store).save("okx", "live", rec)
    return rec


def _make_fake_balance_db(stored_rows: list[dict]):
    """In-memory DB implementing the exact 3 SQL queries of desk_balance.py."""

    class _FakeBalanceDB:
        @asynccontextmanager
        async def transaction(self, **_kw):
            yield self

        async def execute(self, sql, *args, **_kw):
            if "INSERT INTO bn.account_balance_snapshots" in sql:
                t, ex, env, w, u, eq, av = args
                for idx, r in enumerate(stored_rows):
                    if r["exchange"] == ex and r["env"] == env and r["time"] == t:
                        stored_rows[idx] = {
                            "time": t,
                            "exchange": ex,
                            "env": env,
                            "wallet": w,
                            "upl": u,
                            "equity": eq,
                            "available": av,
                        }
                        return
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

        async def fetch(self, sql, *args, **_kw):
            if "LEFT JOIN LATERAL" in sql and "last_s.equity AS last_equity" in sql:
                ex_list = args[0]
                out = []
                for ex in ex_list:
                    rows = sorted(
                        (
                            r
                            for r in stored_rows
                            if r["exchange"] == ex
                            and r["env"] == "live"
                            and r["equity"] is not None
                        ),
                        key=lambda x: x["time"],
                    )
                    if not rows:
                        out.append(
                            {
                                "exchange": ex,
                                "first_time": None,
                                "last_time": None,
                                "last_equity": None,
                                "last_available": None,
                                "last_upl": None,
                                "last_wallet": None,
                            }
                        )
                    else:
                        first_r, last_r = rows[0], rows[-1]
                        out.append(
                            {
                                "exchange": ex,
                                "first_time": first_r["time"],
                                "last_time": last_r["time"],
                                "last_equity": last_r["equity"],
                                "last_available": last_r["available"],
                                "last_upl": last_r["upl"],
                                "last_wallet": last_r["wallet"],
                            }
                        )
                return out

            if "first_r.equity AS first_equity" in sql:
                w_ex, w_first, w_until, start, end = args
                out = []
                for ex, ft, ut in zip(w_ex, w_first, w_until, strict=True):
                    lo_t = max(start, ft)
                    hi_t = min(end, ut) if ut is not None else end
                    rows = sorted(
                        (
                            r
                            for r in stored_rows
                            if r["exchange"] == ex
                            and r["env"] == "live"
                            and r["equity"] is not None
                            and lo_t <= r["time"] <= hi_t
                        ),
                        key=lambda x: x["time"],
                    )
                    if not rows:
                        out.append(
                            {
                                "exchange": ex,
                                "first_equity": None,
                                "first_time": None,
                                "last_equity": None,
                                "last_time": None,
                            }
                        )
                    else:
                        out.append(
                            {
                                "exchange": ex,
                                "first_equity": rows[0]["equity"],
                                "first_time": rows[0]["time"],
                                "last_equity": rows[-1]["equity"],
                                "last_time": rows[-1]["time"],
                            }
                        )
                return out

            if "SELECT DISTINCT ON (bucket_idx)" in sql:
                w_ex, w_first, w_until, start, end, bucket_sec = args
                wins = list(zip(w_ex, w_first, w_until, strict=True))
                by_time: dict[datetime, list[dict]] = {}
                for ex, ft, ut in wins:
                    lo_t = max(start, ft)
                    hi_t = min(end, ut) if ut is not None else end
                    for r in stored_rows:
                        if (
                            r["exchange"] == ex
                            and r["env"] == "live"
                            and r["equity"] is not None
                            and lo_t <= r["time"] <= hi_t
                        ):
                            by_time.setdefault(r["time"], []).append(r)

                complete: list[dict] = []
                for t in sorted(by_time):
                    expected = sum(
                        1 for _, ft, ut in wins if ft <= t and (ut is None or t <= ut)
                    )
                    rows_t = by_time[t]
                    if expected > 0 and len(rows_t) == expected:
                        complete.append(
                            {
                                "time": t,
                                "equity": sum(r["equity"] for r in rows_t),
                                "available": (
                                    sum(r["available"] for r in rows_t)
                                    if all(r["available"] is not None for r in rows_t)
                                    else None
                                ),
                                "upl": (
                                    sum(r["upl"] for r in rows_t)
                                    if all(r["upl"] is not None for r in rows_t)
                                    else None
                                ),
                                "wallet": (
                                    sum(r["wallet"] for r in rows_t)
                                    if all(r["wallet"] is not None for r in rows_t)
                                    else None
                                ),
                            }
                        )
                if not complete:
                    return []
                lo_v = min(c["equity"] for c in complete)
                hi_v = max(c["equity"] for c in complete)
                buckets: dict[int, dict] = {}
                for c in complete:
                    b_idx = int(c["time"].timestamp() // bucket_sec)
                    prev = buckets.get(b_idx)
                    if prev is None or c["time"] > prev["time"]:
                        buckets[b_idx] = {
                            "bucket_idx": b_idx,
                            **c,
                            "lo": lo_v,
                            "hi": hi_v,
                        }
                return [buckets[k] for k in sorted(buckets)]
            raise AssertionError(f"Unhandled SQL: {sql}")

    return _FakeBalanceDB()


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

    class _NoopDB:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetch(self, *args, **kwargs):
            return []

        async def fetchval(self, *args, **kwargs):
            return None

        async def execute(self, *args, **kwargs):
            return None

    @asynccontextmanager
    async def _acquire(*, timeout=None):
        yield _NoopDB()

    app.state.database = SimpleNamespace(pool=SimpleNamespace(acquire=_acquire))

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


async def test_total_balance_multi_exchange_gaps_join_remove_thinning_and_secrets(
    tmp_path,
):
    settings, store = _make_settings(tmp_path)
    redis = FakeRedis()
    stored_rows: list[dict] = []
    db = _make_fake_balance_db(stored_rows)

    # 1) No keys -> no-op capture, API returns unconfigured with both exchanges listed
    no_key_res = await capture_all_balance_snapshots(settings, db, redis, now=NOW)
    assert no_key_res == {}
    unconf = await read_desk_balance(settings, db, redis, "24h", now=NOW)
    assert unconf.exchange == "all"
    assert unconf.configured is False
    assert unconf.points == []
    assert [e.id for e in unconf.exchanges] == [s.id for s in BALANCE_EXCHANGES]
    assert all(e.status == "unconfigured" for e in unconf.exchanges)

    # 2) Connect OKX only first: 2 minutes at T-20m (100) and T-19m (110)
    saved_okx = _save_okx_keys(store)
    for mins_ago, eq in ((20, 100.0), (19, 110.0)):
        res = await capture_all_balance_snapshots(
            settings,
            db,
            redis,
            now=NOW - timedelta(minutes=mins_ago),
            fetchers={
                "okx": lambda _s, _k, v=eq: _async_val(
                    {"equity": v, "available": v - 5, "upl": None, "wallet": None}
                )
            },
        )
        assert res["okx"]["status"] == "ok"

    # 3) Connect Binance later (at T-18m, equity=1000): NO fake +1000 profit!
    _save_bn_keys(store)
    res_both_1 = await capture_all_balance_snapshots(
        settings,
        db,
        redis,
        now=NOW - timedelta(minutes=18),
        fetchers={
            "okx": lambda _s, _k: _async_val(
                {"equity": 115.0, "available": 110.0, "upl": 2.0, "wallet": None}
            ),
            "binance": lambda _s, _k: _async_val(
                {"equity": 1000.0, "available": 900.0, "upl": 5.0, "wallet": 995.0}
            ),
        },
    )
    assert res_both_1["okx"]["status"] == "ok"
    assert res_both_1["binance"]["status"] == "ok"
    assert res_both_1["okx"]["time"] == res_both_1["binance"]["time"]

    # 4) At T-17m Binance fails with secrets/uid/ip in exception -> gap, NO partial dip,
    #    OKX still saved, secrets scrubbed from Redis & API!
    async def _fail_with_secrets(_s, _k):
        raise RuntimeError(
            "bad request key=okx-live-key-112233445566 uid=99887766 ip=203.0.113.42 "
            "secret=bn-readonly-secret-xyz"
        )

    res_gap = await capture_all_balance_snapshots(
        settings,
        db,
        redis,
        now=NOW - timedelta(minutes=17),
        fetchers={
            "okx": lambda _s, _k: _async_val(
                {"equity": 120.0, "available": 115.0, "upl": 3.0, "wallet": None}
            ),
            "binance": _fail_with_secrets,
        },
    )
    assert res_gap["okx"]["status"] == "ok"
    assert res_gap["binance"]["status"] == "error"
    raw_redis_err = redis.values[f"{BALANCE_STATUS_REDIS_PREFIX}binance"]
    for forbidden in (
        "bn-readonly-key-9876",
        "bn-readonly-secret-xyz",
        "okx-live-key-112233445566",
        "99887766",
        "203.0.113.42",
    ):
        assert forbidden not in raw_redis_err
    # Also verify sanitize_balance_error strips OKX secrets/uid/ip directly
    scrubbed = sanitize_balance_error(
        RuntimeError("fail okx-pass-supersecret uid=99887766 203.0.113.42"),
        saved=saved_okx,
    )
    for forbidden in ("okx-pass-supersecret", "99887766", "203.0.113.42"):
        assert forbidden not in scrubbed

    # While Binance fails at T-17m: latest keeps last COMPLETE total (1115 at T-18m)
    mid = await read_desk_balance(
        settings, db, redis, "24h", now=NOW - timedelta(minutes=17)
    )
    assert mid.latest is not None
    assert mid.latest.equity == pytest.approx(1115.0)
    assert mid.latest.time == NOW - timedelta(minutes=18)
    assert mid.status == "partial_error"
    bn_item = next(e for e in mid.exchanges if e.id == "binance")
    assert bn_item.status == "error"
    assert bn_item.time == NOW - timedelta(minutes=18)

    # 5) At T-16m both recover (OKX=125, Binance=1020 -> total=1145); T-17m is a GAP!
    res_rec = await capture_all_balance_snapshots(
        settings,
        db,
        redis,
        now=NOW - timedelta(minutes=16),
        fetchers={
            "okx": lambda _s, _k: _async_val(
                {"equity": 125.0, "available": 120.0, "upl": 4.0, "wallet": None}
            ),
            "binance": lambda _s, _k: _async_val(
                {"equity": 1020.0, "available": 920.0, "upl": 10.0, "wallet": 1010.0}
            ),
        },
    )
    assert res_rec["okx"]["status"] == "ok" and res_rec["binance"]["status"] == "ok"

    both_view = await read_desk_balance(
        settings, db, redis, "24h", now=NOW - timedelta(minutes=16)
    )
    assert both_view.status == "ok"
    # Points: T-20m(100), T-19m(110), T-18m(1115), GAP(None), T-16m(1145)
    equities = [p.equity for p in both_view.points]
    assert equities == [100.0, 110.0, 1115.0, None, 1145.0]
    assert both_view.latest is not None and both_view.latest.equity == pytest.approx(
        1145.0
    )
    # Change = (125-100) + (1020-1000) = +45 / (100+1000) = +45/1100 (NO fake +1000)
    assert both_view.change_usdt == pytest.approx(45.0)
    assert both_view.change_pct == pytest.approx(45.0 / 1100.0)

    # 6) Remove Binance key (> 15 min after its last snapshot at T-16m -> now = NOW)
    #    Total continues smoothly with OKX alone!
    ExchangeKeyStore(store).delete("binance", "live")
    res_okx_only = await capture_all_balance_snapshots(
        settings,
        db,
        redis,
        now=NOW,
        fetchers={
            "okx": lambda _s, _k: _async_val(
                {"equity": 130.0, "available": 125.0, "upl": 1.0, "wallet": None}
            )
        },
    )
    assert list(res_okx_only.keys()) == ["okx"]
    after_remove = await read_desk_balance(settings, db, redis, "24h", now=NOW)
    assert after_remove.latest is not None
    assert after_remove.latest.equity == pytest.approx(130.0)
    assert after_remove.latest.time == NOW
    # Change still has NO fake -1000 loss: OKX (130-100) + BN (1020-1000) = +50
    assert after_remove.change_usdt == pytest.approx(50.0)
    bn_after = next(e for e in after_remove.exchanges if e.id == "binance")
    assert bn_after.configured is False and bn_after.status == "unconfigured"

    # 7) Thinning preserves true lo/hi over full range (even mid-bucket extremes)
    thin_rows: list[dict] = []
    thin_db = _make_fake_balance_db(thin_rows)
    t_base = NOW - timedelta(hours=10)
    for m in range(601):  # 10 hours -> 24h uses 5-min buckets (~121 points <= 300)
        eq = 500.0
        if m == 2:
            eq = 250.0  # mid-bucket low (not last minute of bucket 0!)
        elif m == 3:
            eq = 999.0  # mid-bucket high (not last minute of bucket 0!)
        elif m == 600:
            eq = 610.0  # newest complete minute
        thin_rows.append(
            {
                "time": t_base + timedelta(minutes=m),
                "exchange": "okx",
                "env": "live",
                "wallet": None,
                "upl": None,
                "equity": eq,
                "available": eq,
            }
        )
    thinned = await read_desk_balance(settings, thin_db, redis, "24h", now=NOW)
    assert len(thinned.points) <= 300
    assert thinned.lo == pytest.approx(250.0)
    assert thinned.hi == pytest.approx(999.0)
    assert thinned.points[-1].time == NOW
    assert thinned.points[-1].equity == pytest.approx(610.0)

    # Pure helper edge checks & per-exchange status cache clearing
    assert compute_total_balance_change([]) == (None, None)
    assert (
        choose_bucket_seconds(
            "30d", earliest_in_range=NOW - timedelta(days=20), latest_in_range=NOW
        )
        == 9000
    )
    assert compute_exchange_windows({}, {}, now=NOW) == {}
    assert build_points_with_gaps([], bucket_seconds=60) == ([], None, None, None)
    redis.values[f"{BALANCE_STATUS_REDIS_PREFIX}okx"] = '{"ok":false}'
    await clear_exchange_balance_status(redis, "okx")
    assert f"{BALANCE_STATUS_REDIS_PREFIX}okx" not in redis.values


async def _async_val(val):
    return val


async def test_okx_balance_fetcher_is_strictly_readonly_and_maps_fields(monkeypatch):
    seen: dict = {}

    class _StubOkxAdapter:
        def __init__(self, url, keys, env, *, allow_live_writes=False, venue=None):
            seen["url"] = url
            seen["env"] = env
            seen["allow_live_writes"] = allow_live_writes
            seen["venue"] = venue

        async def balance(self):
            return {"total_eq": 1234.50, "avail_usdt": 1100.25, "upl": None}

    monkeypatch.setattr("backend.api.desk_balance.OkxAdapter", _StubOkxAdapter)
    snap = await _fetch_okx_balance(
        type("S", (), {"okx_rest_url": "https://www.okx.com"})(),
        {
            "api_key": SecretStr("k1"),
            "secret_key": SecretStr("s1"),
            "passphrase": SecretStr("p1"),
        },
    )
    assert seen == {
        "url": "https://www.okx.com",
        "env": "live",
        "allow_live_writes": False,
        "venue": "okx",
    }
    assert snap == {
        "equity": pytest.approx(1234.50),
        "available": pytest.approx(1100.25),
        "upl": None,
        "wallet": None,
    }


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
        assert bal.json()["exchange"] == "all"
        assert bal.json()["configured"] is False
        assert bal.json()["status"] == "未连接交易所"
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
    """Real TimescaleDB integration test for multi-exchange total & SQL bucketing."""
    settings, store = _make_settings(tmp_path)
    _save_okx_keys(store)
    _save_bn_keys(store)
    redis = FakeRedis()
    conn = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    tx = conn.transaction()
    await tx.start()
    try:
        # Minute T-2m: both OKX (100) + Binance (2000) -> total 2100
        r1 = await capture_all_balance_snapshots(
            settings,
            conn,
            redis,
            now=NOW - timedelta(minutes=2),
            fetchers={
                "okx": lambda _s, _k: _async_val(
                    {"equity": 100.0, "available": 90.0, "upl": None, "wallet": None}
                ),
                "binance": lambda _s, _k: _async_val(
                    {
                        "equity": 2000.0,
                        "available": 1900.0,
                        "upl": 5.0,
                        "wallet": 1995.0,
                    }
                ),
            },
        )
        assert r1["okx"]["status"] == "ok" and r1["binance"]["status"] == "ok"

        # Minute T-1m: Binance fails -> gap, NOT partial sum 110
        async def _boom(_s, _k):
            raise TimeoutError("timed out")

        r2 = await capture_all_balance_snapshots(
            settings,
            conn,
            redis,
            now=NOW - timedelta(minutes=1),
            fetchers={
                "okx": lambda _s, _k: _async_val(
                    {"equity": 110.0, "available": 100.0, "upl": None, "wallet": None}
                ),
                "binance": _boom,
            },
        )
        assert r2["okx"]["status"] == "ok" and r2["binance"]["status"] == "error"

        # Minute NOW: both OKX (120) + Binance (2150) -> total 2270
        r3 = await capture_all_balance_snapshots(
            settings,
            conn,
            redis,
            now=NOW,
            fetchers={
                "okx": lambda _s, _k: _async_val(
                    {"equity": 120.0, "available": 110.0, "upl": None, "wallet": None}
                ),
                "binance": lambda _s, _k: _async_val(
                    {
                        "equity": 2150.0,
                        "available": 2050.0,
                        "upl": 8.0,
                        "wallet": 2142.0,
                    }
                ),
            },
        )
        assert r3["okx"]["status"] == "ok" and r3["binance"]["status"] == "ok"

        res = await read_desk_balance(settings, conn, redis, "24h", now=NOW)
        assert res.exchange == "all"
        assert res.status == "ok"
        assert res.configured is True
        assert [p.equity for p in res.points] == [2100.0, None, 2270.0]
        assert res.latest is not None
        assert res.latest.equity == pytest.approx(2270.0)
        assert res.lo == pytest.approx(2100.0)
        assert res.hi == pytest.approx(2270.0)
        assert res.change_usdt == pytest.approx(170.0)
    finally:
        await tx.rollback()
        await conn.close()


async def test_capture_all_balance_snapshots_serialises_writes_with_concurrent_fetches(
    tmp_path,
):
    settings, store = _make_settings(tmp_path)
    _save_okx_keys(store)
    _save_bn_keys(store)
    redis = FakeRedis()

    writes: list[str] = []

    class _SingleConnNoOverlap:
        def __init__(self) -> None:
            self._busy = False

        @asynccontextmanager
        async def transaction(self):
            if self._busy:
                raise RuntimeError("another operation in progress")
            self._busy = True
            try:
                await asyncio.sleep(0)
                yield self
            finally:
                self._busy = False

        async def execute(self, sql, *args):
            if not self._busy:
                raise RuntimeError("expected active transaction")
            await asyncio.sleep(0)
            if "INSERT INTO bn.account_balance_snapshots" in sql:
                writes.append(str(args[1]))

        async def fetchval(self, sql, *args):
            del sql, args
            if not self._busy:
                raise RuntimeError("expected active transaction")
            await asyncio.sleep(0)
            return True

    started = 0
    both_started = asyncio.Event()

    async def _concurrent_fetch(equity: float):
        nonlocal started
        started += 1
        if started == 2:
            both_started.set()
        await asyncio.wait_for(both_started.wait(), timeout=1.0)
        return {"equity": equity, "available": equity, "upl": 0.0, "wallet": equity}

    conn = _SingleConnNoOverlap()
    res = await capture_all_balance_snapshots(
        settings,
        conn,
        redis,
        now=NOW,
        fetchers={
            "okx": lambda _s, _k: _concurrent_fetch(100.0),
            "binance": lambda _s, _k: _concurrent_fetch(2000.0),
        },
    )

    assert res["okx"]["status"] == "ok"
    assert res["binance"]["status"] == "ok"
    assert sorted(writes) == ["binance", "okx"]
