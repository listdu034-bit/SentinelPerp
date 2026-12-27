"""Unit and DB integration tests for GET /api/library/cycles/{cycle_id}/bars."""

from __future__ import annotations

import math
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from backend.api.dependencies import get_db
from backend.api.routes.library_cycles import router as library_cycles_router
from backend.library.cycle_bars import (
    BARS_1M_TIMEOUT_SQL,
    BARS_SQL_BY_TF,
    BARS_TIMEOUT_SQL,
    COLUMN_NAMES_1M,
    compute_display_window,
    read_cycle_bars,
    round_sig,
    round_usd,
)

UTC = timezone.utc
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)


# ---------------------------------------------------------------------------
# Pure unit tests: 30-day display window math
# ---------------------------------------------------------------------------


def test_window_short_cycle_pads_both_sides():
    data_start = datetime(2026, 10, 1, 0, 0, tzinfo=UTC)
    now = datetime(2026, 12, 23, 12, 34, 56, tzinfo=UTC)
    start_at = datetime(2026, 11, 20, 0, 0, tzinfo=UTC)
    low_at = datetime(2026, 11, 24, 0, 0, tzinfo=UTC)

    win_start, win_end, data_days = compute_display_window(
        start_at, low_at, data_start=data_start, now=now
    )
    assert win_start == start_at - timedelta(days=13)
    assert win_end == low_at + timedelta(days=13)
    assert win_end - win_start == timedelta(days=30)
    assert data_days == 30.0


def test_window_clamps_at_data_start_and_shifts_overflow_right():
    data_start = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    now = datetime(2026, 12, 23, 0, 0, tzinfo=UTC)
    start_at = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
    low_at = datetime(2026, 11, 9, 0, 0, tzinfo=UTC)

    win_start, win_end, data_days = compute_display_window(
        start_at, low_at, data_start=data_start, now=now
    )
    assert win_start == data_start
    assert win_end == data_start + timedelta(days=30)
    assert data_days == 30.0


def test_window_clamps_at_now_floored_and_shifts_overflow_left():
    data_start = datetime(2026, 10, 1, 0, 0, tzinfo=UTC)
    now = datetime(2026, 12, 23, 14, 25, 49, tzinfo=UTC)
    now_min = datetime(2026, 12, 23, 14, 25, 0, tzinfo=UTC)
    start_at = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)
    low_at = datetime(2026, 12, 21, 0, 0, tzinfo=UTC)

    win_start, win_end, data_days = compute_display_window(
        start_at, low_at, data_start=data_start, now=now
    )
    assert win_end == now_min
    assert win_start == now_min - timedelta(days=30)
    assert data_days == 30.0


def test_window_new_coin_under_30_days_returns_available_span():
    data_start = datetime(2026, 12, 13, 0, 0, tzinfo=UTC)
    now = datetime(2026, 12, 23, 0, 0, 30, tzinfo=UTC)
    start_at = datetime(2026, 12, 16, 0, 0, tzinfo=UTC)
    low_at = datetime(2026, 12, 19, 0, 0, tzinfo=UTC)

    win_start, win_end, data_days = compute_display_window(
        start_at, low_at, data_start=data_start, now=now
    )
    assert win_start == data_start
    assert win_end == datetime(2026, 12, 23, 0, 0, tzinfo=UTC)
    assert data_days == 10.0


def test_window_long_cycle_over_30_days_shows_full_span():
    data_start = datetime(2026, 10, 1, 0, 0, tzinfo=UTC)
    now = datetime(2026, 12, 23, 0, 0, tzinfo=UTC)
    start_at = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    low_at = datetime(2026, 12, 9, 0, 0, tzinfo=UTC)

    win_start, win_end, data_days = compute_display_window(
        start_at, low_at, data_start=data_start, now=now
    )
    assert win_start == start_at
    assert win_end == low_at
    assert data_days == 38.0


def test_window_open_cycle_uses_now_and_pads_left():
    data_start = datetime(2026, 10, 1, 0, 0, tzinfo=UTC)
    now = datetime(2026, 12, 23, 9, 15, 42, tzinfo=UTC)
    now_min = datetime(2026, 12, 23, 9, 15, 0, tzinfo=UTC)
    start_at = datetime(2026, 12, 21, 0, 0, tzinfo=UTC)

    win_start, win_end, data_days = compute_display_window(
        start_at, None, data_start=data_start, now=now
    )
    assert win_end == now_min
    assert win_start == now_min - timedelta(days=30)
    assert data_days == 30.0


def test_window_without_data_start_returns_zero_days():
    now = datetime(2026, 12, 23, 9, 15, 42, tzinfo=UTC)
    start_at = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    low_at = datetime(2026, 12, 12, 0, 0, tzinfo=UTC)

    win_start, win_end, data_days = compute_display_window(
        start_at, low_at, data_start=None, now=now
    )
    assert win_end <= datetime(2026, 12, 23, 9, 15, 0, tzinfo=UTC)
    assert win_start < win_end
    assert data_days == 0.0


def test_1m_rounding_helpers():
    # Prices: 8 significant digits
    assert round_sig(0.12345678912345678) == 0.12345679
    assert round_sig(12345.67891234) == 12345.679
    assert round_sig(0.000012345678912) == 1.2345679e-05
    assert round_sig(-0.123456789) == -0.12345679
    assert round_sig(0.0) == 0.0
    assert round_sig(None) is None
    assert round_sig(math.nan) is None
    assert round_sig(math.inf) is None

    # USD values: whole dollars (int)
    assert round_usd(1234.6) == 1235
    assert isinstance(round_usd(1234.6), int)
    assert round_usd(1234.4) == 1234
    assert round_usd(0.0) == 0
    assert round_usd(None) is None
    assert round_usd(math.nan) is None


@pytest.mark.parametrize(
    ("tf", "expected_timeout_sql"),
    [
        ("1m", BARS_1M_TIMEOUT_SQL),
        ("5m", BARS_TIMEOUT_SQL),
        ("15m", BARS_TIMEOUT_SQL),
        ("1h", BARS_TIMEOUT_SQL),
        ("1d", BARS_TIMEOUT_SQL),
    ],
)
async def test_read_cycle_bars_per_tf_statement_timeout(tf, expected_timeout_sql):
    executed: list[str] = []
    t0 = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)

    class _FakeDb:
        @asynccontextmanager
        async def transaction(self, *, readonly: bool = False):
            assert readonly is True
            yield

        async def execute(self, sql: str, *args):
            executed.append(sql)

        async def fetchrow(self, sql: str, *args):
            return {
                "id": 7,
                "symbol": "TEST-USDT-SWAP",
                "status": "complete",
                "start_at": t0,
                "top_at": t0 + HOUR,
                "low_at": t0 + 2 * HOUR,
                "end_at": t0 + 2 * HOUR,
            }

        async def fetchval(self, sql: str, *args):
            return t0

        async def fetch(self, sql: str, *args):
            row = {
                "t": int(t0.timestamp()),
                "o": 0.123456789123,
                "h": 0.12987654321,
                "l": 0.111111119,
                "c": 0.125555559,
                "volume_usd": 12345.67,
                "buy_volume_usd": 7000.12,
                "sell_volume_usd": 5345.55,
                "oi_usd": 987654.4,
                "funding_bps": 1.2345678,
                "account_ls": 1.123456,
                "top_position_ls": 1.567891,
                "top_account_ls": 1.43219,
                "long_liq_usd": 432.8,
                "short_liq_usd": 12.2,
                "is_final": True,
            }
            return [row]

    payload = await read_cycle_bars(_FakeDb(), 7, tf=tf, now=t0 + DAY)
    assert payload is not None
    assert executed == [expected_timeout_sql]
    if tf == "1m":
        assert tuple(payload["bars"].keys()) == COLUMN_NAMES_1M
        assert payload["bars"]["o"] == [0.12345679]
        assert payload["bars"]["volume_usd"] == [12346]
        assert payload["bars"]["oi_usd"] == [987654]
        assert payload["bars"]["long_liq_usd"] == [433]
        assert payload["bars"]["short_liq_usd"] == [12]
        assert payload["bars"]["top_account_ls"] == [1.4322]
        assert isinstance(payload["bars"]["volume_usd"][0], int)
    else:
        assert "buy_volume_usd" in payload["bars"]
        assert "top_account_ls" in payload["bars"]
        assert payload["bars"]["top_account_ls"] == [1.43219]
        assert "is_final" in payload["bars"]


def test_frontend_nginx_enables_gzip_and_keeps_ws_proxy():
    root = Path(__file__).resolve().parents[1]
    config = (root / "docker/frontend.nginx.conf").read_text()
    assert "gzip on;" in config
    assert "gzip_comp_level 5;" in config
    assert "gzip_min_length 1024;" in config
    assert "gzip_proxied any;" in config
    assert "gzip_vary on;" in config
    for mime in (
        "application/json",
        "application/javascript",
        "text/css",
        "image/svg+xml",
    ):
        assert mime in config
    ws_block = config.split("location /ws/ {", 1)[1].split("}\n", 1)[0]
    assert "proxy_set_header Upgrade $http_upgrade;" in ws_block
    assert 'proxy_set_header Connection "upgrade";' in ws_block


# ---------------------------------------------------------------------------
# DB integration + FastAPI route tests
# ---------------------------------------------------------------------------


def _make_app(conn, *, venue: str = "binance") -> FastAPI:
    app = FastAPI()
    app.state.settings = SimpleNamespace(
        venue=venue,
        is_binance_venue=(venue == "binance"),
    )
    app.include_router(library_cycles_router)

    async def _db_override():
        yield conn

    app.dependency_overrides[get_db] = _db_override
    return app


@pytest.fixture
async def bars_db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    symbols: list[str] = []
    cycle_ids: list[int] = []
    try:
        await conn.execute("SET search_path TO bn, public")
        yield conn, symbols, cycle_ids
    finally:
        await conn.execute("SET search_path TO bn, public")
        if cycle_ids:
            await conn.execute(
                "DELETE FROM bn.library_cycles WHERE id = ANY($1::bigint[])",
                cycle_ids,
            )
        if symbols:
            await conn.execute(
                "DELETE FROM bn.market_features_1m WHERE symbol = ANY($1::text[])",
                symbols,
            )
        await conn.close()


async def _insert_minute_rows(conn, rows: list[tuple]) -> None:
    await conn.executemany(
        """
        INSERT INTO bn.market_features_1m (
            time, symbol,
            price_open, price_high, price_low, price_close,
            volume_usd, buy_volume_usd, sell_volume_usd, trade_status,
            oi_usd, oi_status,
            funding_rate, funding_status,
            account_ls_ratio, account_ls_status,
            top_position_ls_ratio, top_position_ls_status,
            long_liq_usd, short_liq_usd, liq_status,
            coverage, quality, age_seconds, source_flags, is_final
        ) VALUES (
            $1, $2,
            $3, $4, $5, $6,
            $7, $8, $9, $10,
            $11, $12,
            $13, $14,
            $15, $16,
            $17, $18,
            $19, $20, $21,
            1.0, 1.0, 0, 0, $22
        )
        """,
        rows,
    )


async def _insert_cycle(
    conn,
    symbol: str,
    *,
    status: str,
    start_at: datetime,
    extreme_at: datetime,
    low_at: datetime | None,
    end_at: datetime | None,
) -> int:
    row = await conn.fetchrow(
        """
        INSERT INTO bn.library_cycles (
            symbol, direction, kind, status,
            start_at, start_price, trigger_at,
            extreme_at, extreme_price, low_at, low_price,
            end_at, end_reason, evaluated_at,
            move_pct, fall_pct, hours_up, hours_down,
            sources
        ) VALUES (
            $1, 'up', 'fast', $2,
            $3, 1.0, $4,
            $5, 1.8, $6, $7,
            $8, $9, $10,
            0.8, $11, 2.0, $12,
            ARRAY['detector']
        )
        RETURNING id
        """,
        symbol,
        status,
        start_at,
        start_at + HOUR,
        extreme_at,
        low_at,
        1.1 if low_at is not None else None,
        end_at,
        "round_trip" if status in ("complete", "rejected") else None,
        end_at or extreme_at,
        38.9 if status in ("complete", "rejected") else None,
        4.0 if status in ("complete", "rejected") else None,
    )
    return int(row["id"])


async def test_cycle_bars_aggregation_status_filtering_and_index_plan(bars_db):
    conn, symbols, cycle_ids = bars_db
    symbol = f"CBARS-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.append(symbol)

    # Day 1 (2026-12-20 23:00..23:20 UTC) and Day 2 (2026-12-21 00:00..00:10 UTC)
    # Tests: 1m raw, 15m buckets, 1h buckets, 1d 00:00 UTC boundary, status filtering
    t_d1 = datetime(2026, 12, 20, 23, 0, tzinfo=UTC)
    t_d2 = datetime(2026, 12, 21, 0, 0, tzinfo=UTC)
    minute_rows = [
        # Bucket 23:00-23:15: two VALID rows + one MISSING/STALE row
        (
            t_d1 + 0 * MINUTE,
            symbol,
            10.0,
            12.0,
            9.5,
            11.0,
            1000.0,
            600.0,
            400.0,
            "VALID",
            50000.0,
            "VALID",
            0.0001,
            "VALID",
            1.2,
            "VALID",
            1.5,
            "VALID",
            100.0,
            50.0,
            "OBSERVED",
            True,
        ),
        (
            t_d1 + 5 * MINUTE,
            symbol,
            11.0,
            15.0,
            10.5,
            14.0,
            2000.0,
            1100.0,
            900.0,
            "VALID",
            55000.0,
            "VALID",
            0.00025,
            "VALID",
            1.3,
            "VALID",
            1.6,
            "VALID",
            0.0,
            25.0,
            "OBSERVED",
            True,
        ),
        (
            t_d1 + 10 * MINUTE,
            symbol,
            14.0,
            14.5,
            13.0,
            13.5,
            9999.0,
            5000.0,
            4999.0,
            "MISSING",  # must be ignored
            99999.0,
            "STALE",  # must be ignored
            0.0099,
            "INVALID",  # must be ignored
            9.9,
            "MISSING",  # must be ignored
            8.8,
            "STALE",  # must be ignored
            0.0,
            0.0,
            "NONE_OBSERVED",
            False,  # last minute in bucket -> is_final = False
        ),
        # Bucket 23:15-23:30: pre-live NOT_COLLECTED liq -> liq columns must be NULL
        (
            t_d1 + 15 * MINUTE,
            symbol,
            13.5,
            14.0,
            12.0,
            12.5,
            500.0,
            200.0,
            300.0,
            "VALID",
            52000.0,
            "VALID",
            -0.0001,
            "VALID",
            1.1,
            "VALID",
            1.4,
            "VALID",
            777.0,
            888.0,
            "NOT_COLLECTED",
            True,
        ),
        # Day 2 (00:00 UTC boundary): separate 1d bucket
        (
            t_d2 + 0 * MINUTE,
            symbol,
            12.5,
            16.0,
            12.0,
            15.5,
            3000.0,
            1800.0,
            1200.0,
            "VALID",
            60000.0,
            "VALID",
            0.0003,
            "VALID",
            1.05,
            "VALID",
            1.7,
            "VALID",
            200.0,
            300.0,
            "OBSERVED",
            True,
        ),
    ]
    await _insert_minute_rows(conn, minute_rows)

    cid = await _insert_cycle(
        conn,
        symbol,
        status="complete",
        start_at=t_d1,
        extreme_at=t_d1 + 15 * MINUTE,
        low_at=t_d2,
        end_at=t_d2,
    )
    cycle_ids.append(cid)

    now = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)

    # 1m: raw rows with status filtering, chart-only columns, and rounded values
    res_1m = await read_cycle_bars(conn, cid, tf="1m", now=now)
    assert res_1m is not None
    assert res_1m["cycle_id"] == cid
    assert res_1m["symbol"] == symbol
    assert res_1m["tf"] == "1m"
    assert res_1m["count"] == 5
    b1m = res_1m["bars"]
    assert tuple(b1m.keys()) == COLUMN_NAMES_1M
    assert b1m["o"] == [10.0, 11.0, 14.0, 13.5, 12.5]
    # Minute 2 had MISSING/STALE/INVALID status -> filtered to None
    assert b1m["volume_usd"][2] is None
    assert b1m["oi_usd"][2] is None
    assert b1m["funding_bps"][2] is None
    assert b1m["account_ls"][2] is None
    assert b1m["top_position_ls"][2] is None
    assert b1m["long_liq_usd"][2] == 0
    assert isinstance(b1m["volume_usd"][0], int)
    # Minute 3 had NOT_COLLECTED liq -> None
    assert b1m["long_liq_usd"][3] is None
    assert b1m["short_liq_usd"][3] is None
    assert b1m["funding_bps"][0] == pytest.approx(1.0)
    assert b1m["funding_bps"][1] == pytest.approx(2.5)
    assert b1m["funding_bps"][3] == pytest.approx(-1.0)

    # 15m: 3 buckets (23:00, 23:15, 00:00)
    res_15m = await read_cycle_bars(conn, cid, tf="15m", now=now)
    assert res_15m is not None
    assert res_15m["count"] == 3
    b15 = res_15m["bars"]
    assert b15["t"] == [
        int(t_d1.timestamp()),
        int((t_d1 + 15 * MINUTE).timestamp()),
        int(t_d2.timestamp()),
    ]
    # Bucket 0 (23:00-23:15): OHLC from all 3 rows, VALID-only features,
    # and last minute is_final=False.
    assert b15["o"][0] == 10.0
    assert b15["h"][0] == 15.0
    assert b15["l"][0] == 9.5
    assert b15["c"][0] == 13.5
    assert b15["volume_usd"][0] == pytest.approx(3000.0)
    assert b15["buy_volume_usd"][0] == pytest.approx(1700.0)
    assert b15["sell_volume_usd"][0] == pytest.approx(1300.0)
    assert b15["oi_usd"][0] == pytest.approx(55000.0)
    assert b15["funding_bps"][0] == pytest.approx(2.5)
    assert b15["account_ls"][0] == pytest.approx(1.3)
    assert b15["top_position_ls"][0] == pytest.approx(1.6)
    assert b15["long_liq_usd"][0] == pytest.approx(100.0)
    assert b15["short_liq_usd"][0] == pytest.approx(75.0)
    assert b15["is_final"][0] is False
    # Bucket 1 (23:15): NOT_COLLECTED liq -> None
    assert b15["long_liq_usd"][1] is None
    assert b15["short_liq_usd"][1] is None
    assert b15["is_final"][1] is True

    # 1h: 2 buckets (23:00 and 00:00)
    res_1h = await read_cycle_bars(conn, cid, tf="1h", now=now)
    assert res_1h is not None
    assert res_1h["count"] == 2
    b1h = res_1h["bars"]
    assert b1h["t"] == [int(t_d1.timestamp()), int(t_d2.timestamp())]
    assert b1h["o"][0] == 10.0
    assert b1h["h"][0] == 15.0
    assert b1h["l"][0] == 9.5
    assert b1h["c"][0] == 12.5
    assert b1h["volume_usd"][0] == pytest.approx(3500.0)
    assert b1h["oi_usd"][0] == pytest.approx(52000.0)
    assert b1h["funding_bps"][0] == pytest.approx(-1.0)
    assert b1h["account_ls"][0] == pytest.approx(1.1)
    assert b1h["top_position_ls"][0] == pytest.approx(1.4)
    # 23:00 hour contains a NOT_COLLECTED row at 23:15 -> NULL
    assert b1h["long_liq_usd"][0] is None
    assert b1h["short_liq_usd"][0] is None
    assert b1h["is_final"][0] is True
    # 00:00 hour has OBSERVED liqs
    assert b1h["long_liq_usd"][1] == pytest.approx(200.0)
    assert b1h["short_liq_usd"][1] == pytest.approx(300.0)

    # 1d: aligned to 00:00 UTC -> 2026-12-20T00:00:00Z and 2026-12-21T00:00:00Z
    res_1d = await read_cycle_bars(conn, cid, tf="1d", now=now)
    assert res_1d is not None
    assert res_1d["count"] == 2
    assert res_1d["bars"]["t"] == [
        int(datetime(2026, 12, 20, 0, 0, tzinfo=UTC).timestamp()),
        int(datetime(2026, 12, 21, 0, 0, tzinfo=UTC).timestamp()),
    ]

    # EXPLAIN confirms an Index Scan on the hypertable chunks (no Seq Scan).
    async with conn.transaction(readonly=True):
        await conn.execute("SET LOCAL enable_seqscan = off")
        plan_rows = await conn.fetch(
            f"EXPLAIN {BARS_SQL_BY_TF['1m']}",
            symbol,
            t_d1 - DAY,
            t_d2 + DAY,
        )
    plan_text = "\n".join(r[0] for r in plan_rows)
    assert "market_features_1m" in plan_text
    assert "Index Scan" in plan_text or "Index Only Scan" in plan_text
    assert "Seq Scan" not in plan_text


async def test_cycle_bars_http_route_status_codes_and_open_cycle(bars_db):
    conn, symbols, cycle_ids = bars_db
    symbol = f"CBROUTE-{uuid4().hex[:6]}-USDT-SWAP"
    symbols.append(symbol)

    t0 = datetime(2026, 12, 21, 10, 0, tzinfo=UTC)
    await _insert_minute_rows(
        conn,
        [
            (
                t0,
                symbol,
                1.0,
                1.2,
                0.9,
                1.1,
                1000.0,
                550.0,
                450.0,
                "VALID",
                20000.0,
                "VALID",
                0.0001,
                "VALID",
                1.1,
                "VALID",
                1.2,
                "VALID",
                10.0,
                20.0,
                "OBSERVED",
                True,
            )
        ],
    )
    complete_id = await _insert_cycle(
        conn,
        symbol,
        status="complete",
        start_at=t0,
        extreme_at=t0 + HOUR,
        low_at=t0 + 2 * HOUR,
        end_at=t0 + 2 * HOUR,
    )
    open_id = await _insert_cycle(
        conn,
        symbol,
        status="open",
        start_at=t0 + 4 * HOUR,
        extreme_at=t0 + 5 * HOUR,
        low_at=None,
        end_at=None,
    )
    rejected_id = await _insert_cycle(
        conn,
        symbol,
        status="rejected",
        start_at=t0 - 10 * HOUR,
        extreme_at=t0 - 9 * HOUR,
        low_at=t0 - 8 * HOUR,
        end_at=t0 - 8 * HOUR,
    )
    cycle_ids.extend([complete_id, open_id, rejected_id])

    app_bn = _make_app(conn, venue="binance")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app_bn), base_url="http://test"
    ) as client:
        # Default tf=1h on complete cycle -> 200
        resp = await client.get(f"/library/cycles/{complete_id}/bars")
        assert resp.status_code == 200
        body = resp.json()
        assert body["tf"] == "1h"
        assert body["cycle_id"] == complete_id
        assert body["marks"]["start_at"] is not None
        assert body["marks"]["top_at"] is not None
        assert body["marks"]["low_at"] is not None
        assert body["count"] == 1

        # Open cycle -> 200 with low_at=None
        resp_open = await client.get(f"/library/cycles/{open_id}/bars?tf=15m")
        assert resp_open.status_code == 200
        open_body = resp_open.json()
        assert open_body["tf"] == "15m"
        assert open_body["marks"]["low_at"] is None

        # 5m reads bn.market_features_5m -> 200
        await conn.execute(
            """
            INSERT INTO bn.market_features_5m (
                symbol, time, open, high, low, close,
                volume_usd, buy_volume_usd, sell_volume_usd, trade_status,
                oi_usd, oi_status, funding_rate, funding_status,
                account_ls_ratio, account_ls_status,
                top_position_ls_ratio, top_position_ls_status,
                top_account_ls_ratio, top_account_ls_status,
                long_liq_usd, short_liq_usd, liq_status,
                minutes_final, ratios_complete
            ) VALUES (
                $1, $2, 10.0, 12.0, 9.5, 11.5,
                5000.0, 3000.0, 2000.0, 'VALID',
                42000.0, 'VALID', 0.0002, 'VALID',
                1.15, 'VALID', 1.35, 'VALID', 1.45, 'VALID',
                100.0, 50.0, 'OBSERVED', 5, TRUE
            )
            """,
            symbol,
            t0,
        )
        try:
            resp_5m = await client.get(f"/library/cycles/{complete_id}/bars?tf=5m")
            assert resp_5m.status_code == 200
            body_5m = resp_5m.json()
            assert body_5m["tf"] == "5m"
            assert body_5m["count"] == 1
            assert body_5m["bars"]["c"] == [11.5]
            assert body_5m["bars"]["top_account_ls"] == [1.45]
        finally:
            await conn.execute(
                "DELETE FROM bn.market_features_5m WHERE symbol = $1", symbol
            )

        # Bad tf -> 422
        assert (
            await client.get(f"/library/cycles/{complete_id}/bars?tf=3m")
        ).status_code == 422

        # Rejected or missing cycle -> 404
        assert (
            await client.get(f"/library/cycles/{rejected_id}/bars")
        ).status_code == 404
        assert (await client.get("/library/cycles/999999999/bars")).status_code == 404

    # Non-Binance venue -> 404
    app_okx = _make_app(conn, venue="okx")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app_okx), base_url="http://test"
    ) as client:
        assert (
            await client.get(f"/library/cycles/{complete_id}/bars")
        ).status_code == 404
