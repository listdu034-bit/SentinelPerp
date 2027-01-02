"""API, caching, state, and migration tests for V8 failed-rebound short picks."""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import asyncpg
import httpx
import pytest
from prometheus_client import REGISTRY

from backend.api.auth import current_user
from backend.api.dependencies import get_db, get_redis
from backend.api.desk_picks import (
    LATEST_5M_CLOSE_LOOKBACK,
    LATEST_5M_CLOSE_SQL,
    _fetch_latest_5m_closes,
)
from backend.api.main import create_app
from backend.config.settings import Settings

ROOT = Path(__file__).resolve().parents[1]
MIGRATE_V8_SQL = (ROOT / "scripts/migrate_short_v8.sql").read_text(encoding="utf-8")
ROLLBACK_V8_SQL = (ROOT / "scripts/rollback_short_v8.sql").read_text(encoding="utf-8")


class _MemoryRedis:
    def __init__(self) -> None:
        self.store: dict[str, str] = {}

    async def get(self, key: str) -> str | None:
        return self.store.get(key)

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        self.store[key] = value
        return True

    def clear(self) -> None:
        self.store.clear()


def _clear_inprogress_collector() -> None:
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


def _make_app(tmp_path, db, redis, *, authenticated: bool = True):
    _clear_inprogress_collector()
    app = create_app(
        Settings(
            _env_file=None,
            ai_settings_dir=str(tmp_path),
            m2_scheduler_enabled=False,
            venue="binance",
        )
    )
    if authenticated:
        app.dependency_overrides[current_user] = lambda: {"sub": "operator"}
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_redis] = lambda: redis
    return app


async def test_desk_picks_requires_auth(tmp_path):
    redis = _MemoryRedis()
    app = _make_app(tmp_path, None, redis, authenticated=False)
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            assert (await client.get("/api/desk/picks")).status_code == 401
            assert (await client.get("/api/desk/picks/1")).status_code == 401
    finally:
        _clear_inprogress_collector()


async def test_desk_picks_missing_tables_and_timeout_return_503_not_empty(tmp_path):
    redis = _MemoryRedis()

    class _MissingTablesDB:
        @asynccontextmanager
        async def transaction(self, **kwargs):
            yield self

        async def execute(self, sql, *args, **kwargs):
            return None

        async def fetchval(self, sql, *args, **kwargs):
            return False

    app = _make_app(tmp_path, _MissingTablesDB(), redis)
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            res_list = await client.get("/api/desk/picks")
            assert res_list.status_code == 503
            assert res_list.headers["cache-control"] == "no-store"
            assert "不可用" in res_list.json()["error"]["message"]

            res_detail = await client.get("/api/desk/picks/1")
            assert res_detail.status_code == 503
            assert redis.store == {}
    finally:
        _clear_inprogress_collector()

    class _TimeoutDB:
        @asynccontextmanager
        async def transaction(self, **kwargs):
            yield self

        async def execute(self, sql, *args, **kwargs):
            raise TimeoutError("statement timeout")

    app2 = _make_app(tmp_path, _TimeoutDB(), redis)
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app2),
            base_url="http://test",
        ) as client:
            assert (await client.get("/api/desk/picks")).status_code == 503
            assert (await client.get("/api/desk/picks/1")).status_code == 503
    finally:
        _clear_inprogress_collector()


async def test_latest_5m_close_query_passes_2h_lower_bound():
    captured: list[tuple[str, tuple]] = []

    class _CaptureDB:
        async def fetchval(self, sql, *args, **kwargs):
            return True

        async def fetch(self, sql, *args, **kwargs):
            captured.append((sql, args))
            return []

    fixed_now = datetime(2027, 1, 1, 14, 0, tzinfo=timezone.utc)
    result = await _fetch_latest_5m_closes(
        _CaptureDB(), ["BTC-USDT-SWAP"], now=fixed_now
    )
    assert result == {}
    assert len(captured) == 1
    sql, args = captured[0]
    assert "time >= $2" in sql
    assert sql == LATEST_5M_CLOSE_SQL
    assert args[1] == fixed_now - LATEST_5M_CLOSE_LOOKBACK


async def test_v8_migration_roundtrip_and_api_states(tmp_path):
    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        pytest.skip("DATABASE_URL not set")

    conn = await asyncpg.connect(dsn)
    test_syms = ["V8A-USDT-SWAP", "V8B-USDT-SWAP", "V8C-USDT-SWAP"]
    redis = _MemoryRedis()
    try:
        # 1) Clean roundtrip: migrate -> rollback -> re-migrate (idempotent)
        await conn.execute(MIGRATE_V8_SQL)
        await conn.execute("DELETE FROM bn.v8_trades")
        await conn.execute("DELETE FROM bn.v8_scans")
        await conn.execute(ROLLBACK_V8_SQL)
        assert await conn.fetchval("SELECT to_regclass('bn.v8_trades')") is None
        assert await conn.fetchval("SELECT to_regclass('bn.v8_scans')") is None
        assert await conn.fetchval("SELECT to_regclass('bn.v8_trades_backup')") is None
        await conn.execute(MIGRATE_V8_SQL)
        await conn.execute(MIGRATE_V8_SQL)

        app = _make_app(tmp_path, conn, redis)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            # 2) never_ran
            res_nr = await client.get("/api/desk/picks")
            assert res_nr.status_code == 200
            body_nr = res_nr.json()
            assert body_nr["status"] == "never_ran"
            assert body_nr["rule_version"] == 8
            assert body_nr["open_trades"] == []
            assert body_nr["scorecard"]["trades"] == 0

            # 3) Partial unique index: only one active trade per symbol
            now = datetime.now(tz=timezone.utc).replace(second=0, microsecond=0)
            bar_now = now - timedelta(minutes=5)
            bar_prev = bar_now - timedelta(hours=2)
            feats = {
                "rise_pct": 120.0,
                "oi_24h_pct": -8.2,
                "reason_text": "三天涨了 120%，反弹没过前高，持仓比昨天少 8%，又在净卖",
                "story_words": ["大涨后回落", "反弹未过前高"],
            }
            open_id = await conn.fetchval(
                """INSERT INTO bn.v8_trades (
                       symbol, state, decision_bar, decided_at, decision_close,
                       entry_bar, entry_price,
                       high_48h, high_48h_bar, low_72h, low_72h_bar,
                       pump_ratio, weak_k_bar, rebound_high, rebound_gap_pct,
                       shadow_rebound_high, entry_features,
                       last_checked_bar, last_price, max_close_held, min_close_held,
                       shadow_state
                   ) VALUES (
                       'V8A-USDT-SWAP', 'open', $1, $1, 100.0,
                       $2, 100.0,
                       115.0, $3, 52.0, $4,
                       2.21, $5, 106.0, 6.0,
                       108.0, $6::jsonb,
                       $7, 94.0, 101.0, 94.0,
                       'open'
                   ) RETURNING id""",
                bar_prev,
                bar_prev + timedelta(minutes=5),
                bar_prev - timedelta(hours=18),
                bar_prev - timedelta(hours=60),
                bar_prev - timedelta(hours=6),
                json.dumps(feats),
                bar_now,
            )

            with pytest.raises(asyncpg.UniqueViolationError):
                await conn.execute(
                    """INSERT INTO bn.v8_trades (
                           symbol, state, decision_bar, decided_at,
                           high_48h, high_48h_bar, low_72h, low_72h_bar,
                           pump_ratio, weak_k_bar, rebound_high, shadow_rebound_high
                       ) VALUES (
                           'V8A-USDT-SWAP', 'pending_entry', $1, $1,
                           120.0, $2, 52.0, $3,
                           2.30, $4, 108.0, 110.0
                       )""",
                    bar_now,
                    bar_prev - timedelta(hours=16),
                    bar_prev - timedelta(hours=58),
                    bar_prev - timedelta(hours=4),
                )

            # Insert closed resolved trade + scan with near miss
            closed_id = await conn.fetchval(
                """INSERT INTO bn.v8_trades (
                       symbol, state, decision_bar, decided_at, decision_close,
                       entry_bar, entry_price,
                       high_48h, high_48h_bar, low_72h, low_72h_bar,
                       pump_ratio, weak_k_bar, rebound_high, rebound_gap_pct,
                       shadow_rebound_high, entry_features,
                       exit_signal_bar, exit_reason, exit_bar, exit_price, hold_minutes,
                       gross_return_pct, fee_pct, funding_pct, funding_resolved,
                       funding_settlements, net_return_pct,
                       market_median_ratio, market_coin_count,
                       market_short_return_pct, excess_return_pct,
                       shadow_state
                   ) VALUES (
                       'V8B-USDT-SWAP', 'closed', $1, $1, 50.0,
                       $2, 50.0,
                       58.0, $3, 25.0, $4,
                       2.32, $5, 53.0, 6.0,
                       54.0, $6::jsonb,
                       $7, 'take_profit', $8, 46.0, 90,
                       8.0, 0.20, 0.05, TRUE,
                       $9::jsonb, 7.85,
                       0.99, 400,
                       0.80, 7.0,
                       'closed'
                   ) RETURNING id""",
                bar_prev - timedelta(hours=4),
                bar_prev - timedelta(hours=4) + timedelta(minutes=5),
                bar_prev - timedelta(hours=20),
                bar_prev - timedelta(hours=65),
                bar_prev - timedelta(hours=8),
                json.dumps(feats),
                bar_prev - timedelta(hours=2, minutes=30),
                bar_prev - timedelta(hours=2, minutes=25),
                json.dumps(
                    [
                        {
                            "time": (bar_prev - timedelta(hours=3)).isoformat(),
                            "rate": 0.0005,
                            "pct": 0.05,
                            "source": "bn_funding:Regular",
                        }
                    ]
                ),
            )

            await conn.execute(
                """INSERT INTO bn.v8_scans (
                       bar_time, decided_at, rule_version, status,
                       coins, prefiltered, entries, reason_counts, near_misses,
                       duration_ms
                   ) VALUES ($1, $2, 8, 'ok', 512, 4, 1, $3::jsonb, $4::jsonb, 350)""",
                bar_now,
                now,
                json.dumps({"pump_below_190": 495, "enter": 1}),
                json.dumps(
                    [
                        {
                            "symbol": "V8C-USDT-SWAP",
                            "pump_ratio": 2.05,
                            "rise_pct": 105.0,
                            "failed_conditions": ["oi_not_below_24h"],
                            "primary_reason": "oi_not_below_24h",
                        }
                    ]
                ),
            )

            redis.clear()
            res_ok = await client.get("/api/desk/picks")
            assert res_ok.status_code == 200
            body_ok = res_ok.json()
            assert body_ok["status"] == "ok"
            assert body_ok["latest_scan"]["coins"] == 512
            assert len(body_ok["open_trades"]) == 1
            assert body_ok["open_trades"][0]["id"] == open_id
            assert body_ok["open_trades"][0]["side"] == "short"
            assert body_ok["open_trades"][0]["result_pct"] == pytest.approx(5.8)
            assert len(body_ok["recent_closed"]) == 1
            assert body_ok["recent_closed"][0]["id"] == closed_id
            assert body_ok["near_misses"][0]["missing_text"] == "差：持仓还没低于昨天"
            assert body_ok["scorecard"]["trades"] == 1
            assert body_ok["scorecard"]["win_rate_pct"] == pytest.approx(100.0)

            # Detail endpoint
            res_det = await client.get(f"/api/desk/picks/{closed_id}")
            assert res_det.status_code == 200
            det = res_det.json()
            assert det["trade"]["id"] == closed_id
            assert len(det["trade"]["funding_settlements"]) == 1
            assert det["trade"]["funding_settlements"][0]["pct"] == pytest.approx(0.05)

            # Late / failed / stale statuses
            redis.clear()
            await conn.execute(
                "UPDATE bn.v8_scans SET status = 'late' WHERE bar_time = $1", bar_now
            )
            assert (await client.get("/api/desk/picks")).json()["status"] == "late"

            redis.clear()
            await conn.execute(
                "UPDATE bn.v8_scans SET status = 'failed', error = 'err' "
                "WHERE bar_time = $1",
                bar_now,
            )
            assert (await client.get("/api/desk/picks")).json()["status"] == "failed"

            redis.clear()
            await conn.execute(
                "UPDATE bn.v8_scans SET decided_at = $1 WHERE bar_time = $2",
                now - timedelta(minutes=18),
                bar_now,
            )
            stale_body = (await client.get("/api/desk/picks")).json()
            assert stale_body["status"] == "stale"
            assert stale_body["stale"] is True
    finally:
        await conn.execute(MIGRATE_V8_SQL)
        await conn.execute("DELETE FROM bn.v8_trades")
        await conn.execute("DELETE FROM bn.v8_scans")
        await conn.execute(
            "DELETE FROM bn.market_features_5m WHERE symbol = ANY($1::text[])",
            test_syms,
        )
        await conn.close()
        _clear_inprogress_collector()
