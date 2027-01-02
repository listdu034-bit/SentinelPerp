"""API, caching, state, and migration tests for live library-match picks."""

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
MIGRATE_SQL = (ROOT / "scripts/migrate_live_picks.sql").read_text(encoding="utf-8")
ROLLBACK_SQL = (ROOT / "scripts/rollback_live_picks.sql").read_text(encoding="utf-8")
MIGRATE_V6_SQL = (ROOT / "scripts/migrate_live_picks_v6.sql").read_text(
    encoding="utf-8"
)
ROLLBACK_V6_SQL = (ROOT / "scripts/rollback_live_picks_v6.sql").read_text(
    encoding="utf-8"
)
MIGRATE_V7_SQL = (ROOT / "scripts/migrate_live_picks_v7.sql").read_text(
    encoding="utf-8"
)
ROLLBACK_V7_SQL = (ROOT / "scripts/rollback_live_picks_v7.sql").read_text(
    encoding="utf-8"
)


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


def _sample_neighbours() -> list[dict]:
    classes = [
        ("rise", "EUL-USDT-SWAP", 11, 31.4, 18),
        ("rise", "BERA-USDT-SWAP", 12, 24.8, 12),
        ("rise", "VTHO-USDT-SWAP", 13, 19.2, 9),
        ("rise", "ZKC-USDT-SWAP", 14, 15.0, 14),
        ("rise", "RIVER-USDT-SWAP", 15, 22.1, 16),
        ("rise", "INIT-USDT-SWAP", 16, 11.5, 8),
        ("rise", "BMT-USDT-SWAP", 17, 17.6, 11),
        ("top", "ME-USDT-SWAP", 18, -9.4, 6),
        ("failed", "BARD-USDT-SWAP", None, -3.2, 24),
    ]
    return [
        {
            "rank": idx + 1,
            "symbol": sym,
            "cycle_id": cid,
            "class": cls,
            "ref_at": f"2026-11-{10 + idx:02d}T12:00:00Z",
            "leg": "主升" if cls == "rise" else "冲顶",
            "distance": round(0.42 + idx * 0.03, 3),
            "later": {"change_pct": pct, "hours": hrs},
        }
        for idx, (cls, sym, cid, pct, hrs) in enumerate(classes)
    ]


def _sample_path() -> dict:
    return {
        "live": [1.0, 1.01, 1.03, 1.05, 1.08],
        "best": [1.0, 1.02, 1.04, 1.06, 1.09, 1.15, 1.24],
        "now_index": 4,
    }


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
    assert args == (["BTC-USDT-SWAP"], fixed_now - LATEST_5M_CLOSE_LOOKBACK)


@pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"),
    reason="Requires disposable TimescaleDB",
)
async def test_live_picks_migration_roundtrip_and_api_states_db(tmp_path):
    conn = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    redis = _MemoryRedis()
    app = _make_app(tmp_path, conn, redis)
    test_syms = [
        "LPICKA-USDT-SWAP",
        "LPICKB-USDT-SWAP",
        "LPICKC-USDT-SWAP",
        "LPICKD-USDT-SWAP",
    ]
    try:
        # 1) Idempotent migrate -> rollback -> 503 check -> remigrate
        await conn.execute(MIGRATE_SQL)
        await conn.execute(MIGRATE_SQL)
        await conn.execute(ROLLBACK_SQL)
        assert await conn.fetchval("SELECT to_regclass('bn.live_picks')") is None

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            missing_res = await client.get("/api/desk/picks")
            assert missing_res.status_code == 503

        await conn.execute(MIGRATE_SQL)
        # Seed one pre-existing v3 pick BEFORE running v6 migration (Review 3 #1)
        await conn.execute("DELETE FROM bn.live_pick_checks")
        await conn.execute("DELETE FROM bn.live_picks")
        await conn.execute("DELETE FROM bn.live_pick_scans")
        old_bar = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
        await conn.execute(
            "INSERT INTO bn.live_picks(symbol, decision_bar, state) "
            "VALUES ('OLDV3-USDT-SWAP', $1, 'holding')",
            old_bar,
        )
        await conn.execute(MIGRATE_V6_SQL)
        await conn.execute(MIGRATE_V6_SQL)  # idempotent second run!
        old_rv = await conn.fetchval(
            "SELECT rule_version FROM bn.live_picks WHERE symbol = 'OLDV3-USDT-SWAP'"
        )
        assert old_rv == 3

        # Review 6 CI fix: NO v6 rows -> rollback creates NO backup tables!
        await conn.execute(ROLLBACK_V6_SQL)
        assert (
            await conn.fetchval("SELECT to_regclass('bn.live_picks_v6_backup')") is None
        )
        assert (
            await conn.fetchval("SELECT to_regclass('bn.live_pick_checks_v6_backup')")
            is None
        )
        await conn.execute(MIGRATE_V6_SQL)
        assert (
            await conn.fetchval(
                "SELECT rule_version FROM bn.live_picks "
                "WHERE symbol = 'OLDV3-USDT-SWAP'"
            )
            == 3
        )

        # WITH v6 rows -> rollback creates backups holding all rows, preserves
        # non-empty backup with UTC suffix on repeat, and base rollback refuses drop!
        await conn.execute(
            "INSERT INTO bn.live_picks(symbol, decision_bar, state, exit_reason) "
            "VALUES ('V6RB-USDT-SWAP', $1, 'left', 'wrong_buy_failed')",
            old_bar + timedelta(minutes=5),
        )
        await conn.execute(ROLLBACK_V6_SQL)
        assert await conn.fetchval("SELECT count(*) FROM bn.live_picks_v6_backup") >= 2
        assert (
            await conn.fetchval("SELECT to_regclass('bn.live_pick_checks_v6_backup')")
            is not None
        )
        # Second rollback with v6 rows archives prior non-empty backup with UTC suffix
        await conn.execute(MIGRATE_V6_SQL)
        await conn.execute(
            "INSERT INTO bn.live_picks(symbol, decision_bar, state, exit_reason) "
            "VALUES ('V6RB2-USDT-SWAP', $1, 'left', 'exit_unlike_all')",
            old_bar + timedelta(minutes=10),
        )
        await conn.execute(ROLLBACK_V6_SQL)
        archived_baks = await conn.fetch(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'bn' "
            "AND table_name LIKE 'live\\_picks\\_v6\\_backup\\_%' ESCAPE '\\'"
        )
        assert len(archived_baks) >= 1
        # Base full rollback MUST refuse to drop a non-empty backup table!
        with pytest.raises(asyncpg.RaiseError, match="non-empty backup"):
            await conn.execute(ROLLBACK_SQL)
        # ROLLBACK_SQL opens a BEGIN block; clear the aborted transaction state.
        await conn.execute("ROLLBACK")
        # Empty backup tables ARE cleanly dropped by full rollback
        for row in archived_baks:
            await conn.execute(f"DROP TABLE IF EXISTS bn.{row['table_name']}")
        await conn.execute("TRUNCATE bn.live_picks_v6_backup")
        await conn.execute(ROLLBACK_SQL)
        rem_baks = await conn.fetch(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'bn' "
            "AND table_name LIKE 'live\\_pick%v6\\_backup%' ESCAPE '\\'"
        )
        assert rem_baks == []
        await conn.execute(MIGRATE_SQL)
        await conn.execute(MIGRATE_V6_SQL)
        await conn.execute(MIGRATE_V7_SQL)
        await conn.execute(MIGRATE_V7_SQL)  # idempotent V7 migration!
        # V7 rollback on empty V7 DB leaves no backup tables
        await conn.execute(ROLLBACK_V7_SQL)
        assert await conn.fetchval("SELECT to_regclass('bn.live_pick_watches')") is None
        assert (
            await conn.fetchval("SELECT to_regclass('bn.live_picks_v7_backup')") is None
        )
        await conn.execute(MIGRATE_V7_SQL)
        assert (
            await conn.fetchval("SELECT to_regclass('bn.live_pick_watches')")
            is not None
        )
        await conn.execute("DELETE FROM bn.live_pick_watches")
        await conn.execute("DELETE FROM bn.live_pick_checks")
        await conn.execute("DELETE FROM bn.live_picks")
        await conn.execute("DELETE FROM bn.live_pick_scans")

        now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
        bar_now = now - timedelta(minutes=now.minute % 5)
        bar_prev = bar_now - timedelta(hours=3, minutes=10)

        # 2) Schema CHECKs and partial unique index
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn.live_pick_scans(bar_time, status) VALUES ($1, 'bogus')",
                bar_now,
            )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn.live_picks(symbol, decision_bar, state) "
                "VALUES ('LPICKA-USDT-SWAP', $1, 'bad')",
                bar_now,
            )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO bn.live_picks(symbol, decision_bar, state, exit_reason) "
                "VALUES ('LPICKA-USDT-SWAP', $1, 'left', 'unknown_reason')",
                bar_now,
            )

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            # 3) State: never_ran
            res_never = await client.get("/api/desk/picks")
            assert res_never.status_code == 200
            assert res_never.headers["cache-control"] == "no-store"
            body_never = res_never.json()
            assert body_never["status"] == "never_ran"
            assert body_never["latest_scan"] is None
            assert body_never["stale"] is False
            assert body_never["scan_age_seconds"] is None
            assert body_never["scan_picks"] == []

            assert (await client.get("/api/desk/picks/999999")).status_code == 404
            assert (await client.get("/api/desk/picks/0")).status_code == 404

            # 4) Seed newest 5m closes + fresh scan with picks, holding, and 12 left
            redis.clear()
            await conn.execute(
                "DELETE FROM bn.market_features_5m WHERE symbol = ANY($1::text[])",
                test_syms,
            )
            for sym, close_px in (
                ("LPICKA-USDT-SWAP", 2.15),
                ("LPICKB-USDT-SWAP", 106.4),
                ("LPICKC-USDT-SWAP", 97.9),
            ):
                await conn.execute(
                    "INSERT INTO bn.market_features_5m(symbol, time, close) "
                    "VALUES ($1, $2, $3)",
                    sym,
                    bar_now,
                    close_px,
                )

            await conn.execute(
                """INSERT INTO bn.live_pick_scans (
                       bar_time, decided_at, library_version, code_commit,
                       coins_scanned, skipped, qualified, near_misses,
                       duration_ms, status, error
                   ) VALUES ($1, $2, 'v2027-01-01', 'abc1234', 512, $3::jsonb,
                             1, '[]'::jsonb, 16400, 'ok', NULL)""",
                bar_now,
                now - timedelta(minutes=1),
                json.dumps([{"symbol": "NEW-USDT-SWAP", "reason": "short_history"}]),
            )

            neighbours = _sample_neighbours()
            path = _sample_path()
            counts = {"rise": 7, "failed": 1, "top_fall": 1, "k": 9}

            pending_id = await conn.fetchval(
                """INSERT INTO bn.live_picks (
                       symbol, decision_bar, decided_at, entry_bar, entry_price,
                       library_version, code_commit, median_distance, threshold,
                       closeness, has_spot, missing, neighbours, path, state, counts
                   ) VALUES (
                       'LPICKA-USDT-SWAP', $1, $2, NULL, NULL,
                       'v2027-01-01', 'abc1234', 0.48, 0.62, 0.774, TRUE,
                       '[]'::jsonb, $3::jsonb, $4::jsonb, 'pending', $5::jsonb
                   ) RETURNING id""",
                bar_now,
                now - timedelta(minutes=1),
                json.dumps(neighbours),
                json.dumps(path),
                json.dumps(counts),
            )

            # Partial unique index forbids a second active pick for LPICKA
            with pytest.raises(asyncpg.UniqueViolationError):
                await conn.execute(
                    "INSERT INTO bn.live_picks(symbol, decision_bar, state) "
                    "VALUES ('LPICKA-USDT-SWAP', $1, 'holding')",
                    bar_now - timedelta(minutes=5),
                )

            holding_id = await conn.fetchval(
                """INSERT INTO bn.live_picks (
                       symbol, decision_bar, decided_at, entry_bar, entry_price,
                       library_version, code_commit, median_distance, threshold,
                       closeness, has_spot, missing, neighbours, path, state,
                       counts, last_checked_bar, last_price
                   ) VALUES (
                       'LPICKB-USDT-SWAP', $1, $1, $2, 100.0,
                       'v2027-01-01', 'abc1234', 0.51, 0.62, 0.822, FALSE,
                       '["spot"]'::jsonb, $3::jsonb, $4::jsonb, 'holding',
                       $5::jsonb, $6, 105.0
                   ) RETURNING id""",
                bar_prev,
                bar_prev + timedelta(minutes=5),
                json.dumps(neighbours),
                json.dumps(path),
                json.dumps({"rise": 6, "failed": 2, "top_fall": 1, "k": 9}),
                bar_now,
            )

            await conn.execute(
                """INSERT INTO bn.live_pick_checks
                       (pick_id, bar_time, counts, action, price, neighbours)
                   VALUES ($1, $2, $3::jsonb, 'hold', 105.0, $4::jsonb)""",
                holding_id,
                bar_now,
                json.dumps({"rise": 6, "failed": 2, "top_fall": 1, "k": 9}),
                json.dumps(neighbours),
            )

            # Insert 12 left picks for LPICKC -> partial unique index allows all left,
            # API returns only the newest 10.
            reasons = ("wrong_buy", "sell_top_fall", "split", "extended")
            for idx in range(12):
                d_bar = bar_prev - timedelta(hours=24 - idx)
                e_bar = d_bar + timedelta(minutes=25)
                reason = reasons[idx % 4]
                await conn.execute(
                    """INSERT INTO bn.live_picks (
                           symbol, decision_bar, decided_at, entry_bar, entry_price,
                           state, counts, neighbours, exit_bar, exit_price, exit_reason
                       ) VALUES (
                           'LPICKC-USDT-SWAP', $1, $1, $2, 100.0,
                           'left', $3::jsonb, $4::jsonb, $5, 97.9, $6
                       )""",
                    d_bar,
                    d_bar + timedelta(minutes=5),
                    json.dumps({"rise": 2, "failed": 6, "top_fall": 1, "k": 9}),
                    json.dumps(neighbours),
                    e_bar,
                    reason,
                )

            res_ok = await client.get("/api/desk/picks")
            assert res_ok.status_code == 200
            body_ok = res_ok.json()
            assert body_ok["status"] == "ok"
            assert body_ok["stale"] is False
            assert body_ok["latest_scan"]["coins_scanned"] == 512
            assert body_ok["latest_scan"]["skipped_count"] == 1
            assert len(body_ok["scan_picks"]) == 1
            assert body_ok["scan_picks"][0]["id"] == pending_id
            assert body_ok["scan_picks"][0]["entry_price"] is None
            assert body_ok["scan_picks"][0]["change_pct"] is None
            assert len(body_ok["scan_picks"][0]["pips"]) == 9
            top_nb = body_ok["scan_picks"][0]["top_neighbour"]
            assert top_nb["symbol"] == "EUL-USDT-SWAP"

            assert len(body_ok["open_picks"]) == 2
            holding = next(p for p in body_ok["open_picks"] if p["id"] == holding_id)
            assert holding["latest_close"] == pytest.approx(106.4)
            assert holding["change_pct"] == pytest.approx(6.4)
            assert len(body_ok["recent_left"]) == 10
            assert body_ok["recent_left"][0]["exit_change_pct"] == pytest.approx(-2.1)
            assert body_ok["recent_left"][0]["change_pct"] == pytest.approx(-2.1)

            # Detail endpoint returns neighbours, path, and checks
            res_det = await client.get(f"/api/desk/picks/{holding_id}")
            assert res_det.status_code == 200
            assert res_det.headers["cache-control"] == "no-store"
            det = res_det.json()
            assert det["pick"]["id"] == holding_id
            assert det["pick"]["change_pct"] == pytest.approx(6.4)
            assert len(det["neighbours"]) == 9
            assert det["path"] == path
            assert len(det["checks"]) == 1
            assert det["checks"][0]["action"] == "hold"

            # 5) State: empty (nothing qualified) with near_misses
            redis.clear()
            bar_empty = bar_now + timedelta(minutes=5)
            await conn.execute(
                """INSERT INTO bn.live_pick_scans (
                       bar_time, decided_at, library_version, coins_scanned,
                       qualified, near_misses, status
                   ) VALUES ($1, $2, 'v2027-01-01', 512, 0, $3::jsonb, 'ok')""",
                bar_empty,
                now,
                json.dumps(
                    [
                        {
                            "symbol": "ME-USDT-SWAP",
                            "n_rise": 5,
                            "closeness": 0.91,
                            "missing": "只有 5 段接着涨，要 6 段",
                        }
                    ]
                ),
            )
            res_empty = await client.get("/api/desk/picks")
            assert res_empty.status_code == 200
            body_empty = res_empty.json()
            assert body_empty["status"] == "empty"
            assert body_empty["stale"] is False
            assert body_empty["scan_picks"] == []
            assert len(body_empty["near_misses"]) == 1
            assert body_empty["near_misses"][0]["missing"] == "只有 5 段接着涨，要 6 段"

            # 6) 5m close older than 2 hours is ignored; falls back to last_price
            redis.clear()
            await conn.execute(
                "DELETE FROM bn.market_features_5m WHERE symbol = 'LPICKB-USDT-SWAP'"
            )
            await conn.execute(
                "INSERT INTO bn.market_features_5m(symbol, time, close) "
                "VALUES ('LPICKB-USDT-SWAP', $1, 200.0)",
                bar_now - timedelta(hours=3),
            )
            res_old_5m = await client.get("/api/desk/picks")
            assert res_old_5m.status_code == 200
            holding_fb = next(
                p for p in res_old_5m.json()["open_picks"] if p["id"] == holding_id
            )
            assert holding_fb["latest_close"] == pytest.approx(105.0)
            assert holding_fb["latest_close_bar"] is None
            assert holding_fb["change_pct"] == pytest.approx(5.0)

            res_det_fb = await client.get(f"/api/desk/picks/{holding_id}")
            assert res_det_fb.status_code == 200
            assert res_det_fb.json()["pick"]["latest_close"] == pytest.approx(105.0)
            assert res_det_fb.json()["pick"]["change_pct"] == pytest.approx(5.0)

            # 7) State: late scan (fresh) returns status='late', never 'empty'
            redis.clear()
            bar_late = bar_empty + timedelta(minutes=5)
            await conn.execute(
                """INSERT INTO bn.live_pick_scans (
                       bar_time, decided_at, library_version, coins_scanned,
                       qualified, near_misses, status, error
                   ) VALUES ($1, $2, 'v2027-01-01', 0, 0, '[]'::jsonb, 'late', $3)""",
                bar_late,
                now,
                "5m features lagging",
            )
            res_late = await client.get("/api/desk/picks")
            assert res_late.status_code == 200
            body_late = res_late.json()
            assert body_late["status"] == "late"
            assert body_late["stale"] is False
            assert body_late["latest_scan"]["status"] == "late"

            # 8) State: failed scan (fresh) returns status='failed', never 'empty'
            redis.clear()
            await conn.execute(
                "UPDATE bn.live_pick_scans SET status = 'failed', error = $1 "
                "WHERE bar_time = $2",
                "db timeout",
                bar_late,
            )
            res_failed = await client.get("/api/desk/picks")
            assert res_failed.status_code == 200
            body_failed = res_failed.json()
            assert body_failed["status"] == "failed"
            assert body_failed["stale"] is False
            assert body_failed["latest_scan"]["status"] == "failed"

            # 9) State: stale (> 12 minutes) still wins over failed/late/empty
            redis.clear()
            await conn.execute(
                "UPDATE bn.live_pick_scans SET decided_at = $1 WHERE bar_time = $2",
                now - timedelta(minutes=18),
                bar_late,
            )
            res_stale = await client.get("/api/desk/picks")
            assert res_stale.status_code == 200
            body_stale = res_stale.json()
            assert body_stale["status"] == "stale"
            assert body_stale["stale"] is True
            assert body_stale["latest_scan"]["status"] == "failed"
            assert body_stale["scan_age_minutes"] >= 18
            assert body_stale["scan_age_seconds"] >= 18 * 60

        # Cascade delete removes checks when pick deleted
        await conn.execute("DELETE FROM bn.live_picks WHERE id = $1", holding_id)
        remaining_checks = await conn.fetchval(
            "SELECT count(*) FROM bn.live_pick_checks WHERE pick_id = $1", holding_id
        )
        assert remaining_checks == 0
    finally:
        await conn.execute(MIGRATE_SQL)
        await conn.execute(MIGRATE_V6_SQL)
        await conn.execute(MIGRATE_V7_SQL)
        await conn.execute("DELETE FROM bn.live_pick_watches")
        await conn.execute("DELETE FROM bn.live_pick_checks")
        await conn.execute("DELETE FROM bn.live_picks")
        await conn.execute("DELETE FROM bn.live_pick_scans")
        await conn.execute(
            "DELETE FROM bn.market_features_5m WHERE symbol = ANY($1::text[])",
            test_syms,
        )
        await conn.close()
        _clear_inprogress_collector()
