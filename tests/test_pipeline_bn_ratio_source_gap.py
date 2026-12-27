"""Unit and DB integration tests for Binance ratio source-gap pipeline split."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from backend.api import pipeline

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
REQUIRES_DB = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)

NOW = datetime(2026, 12, 21, 23, 45, tzinfo=timezone.utc)
FINAL = datetime(2026, 12, 21, 23, 40, tzinfo=timezone.utc)
LATEST = datetime(2026, 12, 21, 23, 44, tzinfo=timezone.utc)


class FakeRedis:
    def __init__(self, values: dict[str, str] | None = None):
        self.values: dict[str, str] = dict(values or {})
        self.set_calls: list[tuple[str, int | None]] = []

    async def get(self, key: str):
        return self.values.get(key)

    async def set(self, key: str, value: str, *, ex: int | None = None):
        self.set_calls.append((key, ex))
        self.values[key] = value
        return True

    async def pttl(self, key: str):
        return 55000 if key in self.values else -2


def _window_rows(
    *,
    stamp: datetime,
    size: int = 100,
    als_stale: int = 0,
    tps_stale: int = 0,
    extra_stale: list[tuple[datetime, str, int]] | None = None,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for key in pipeline.SOURCES:
        if key == "liq":
            status = "OBSERVED"
        elif key == "tls":
            status = "NOT_COLLECTED"
        else:
            status = "VALID"
        rows.append(
            {
                "time": stamp,
                "source": key,
                "status": status,
                "count": size,
                "final_count": size,
                "quality_sum": float(size),
                "quality_count": size,
                "symbols": size,
            }
        )
    if als_stale:
        rows.append(
            {
                "time": stamp,
                "source": "als",
                "status": "STALE",
                "count": als_stale,
                "final_count": als_stale,
                "quality_sum": float(als_stale),
                "quality_count": als_stale,
                "symbols": size,
            }
        )
    if tps_stale:
        rows.append(
            {
                "time": stamp,
                "source": "tps",
                "status": "STALE",
                "count": tps_stale,
                "final_count": tps_stale,
                "quality_sum": float(tps_stale),
                "quality_count": tps_stale,
                "symbols": size,
            }
        )
    for ts, source, cnt in extra_stale or ():
        rows.append(
            {
                "time": ts,
                "source": source,
                "status": "STALE",
                "count": cnt,
                "final_count": cnt,
                "quality_sum": float(cnt),
                "quality_count": cnt,
                "symbols": size,
            }
        )
    return rows


def _hour_rows(size: int = 60) -> list[dict[str, Any]]:
    return [
        {
            "source": key,
            "status": (
                "OBSERVED"
                if key == "liq"
                else "NOT_COLLECTED"
                if key == "tls"
                else "VALID"
            ),
            "count": size,
            "final_count": size,
            "quality_sum": float(size),
            "quality_count": size,
            "symbols": 1,
        }
        for key in pipeline.SOURCES
    ]


def _make_db(
    window_rows: list[dict[str, Any]],
    *,
    gap_rows: list[dict[str, Any]] | None = None,
    gap_error: Exception | None = None,
):
    gap_calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    async def _fetch(sql: str, *args: Any, **kwargs: Any):
        if sql == pipeline.WINDOW_SQL:
            return window_rows
        if sql == pipeline.BINANCE_RATIO_SOURCE_GAPS_SQL:
            gap_calls.append((args, kwargs))
            if gap_error is not None:
                raise gap_error
            return list(gap_rows or [])
        if sql == pipeline.HOUR_SQL:
            return _hour_rows()
        raise AssertionError(f"Unexpected SQL: {sql}")

    db = SimpleNamespace(
        fetchrow=AsyncMock(
            return_value={
                "latest_minute": LATEST,
                "latest_final_minute": FINAL,
                "provisional_rows": 4,
            }
        ),
        fetch=AsyncMock(side_effect=_fetch),
    )
    return db, gap_calls


# =========================================================================
# Pure unit tests (no DB required)
# =========================================================================


def test_source_gap_sql_has_bounded_predicates_and_deduplication():
    sql = pipeline.BINANCE_RATIO_SOURCE_GAPS_SQL
    assert "WITH stale AS MATERIALIZED" in sql
    assert "candidates AS MATERIALIZED" in sql
    assert "SELECT DISTINCT symbol, metric, ratio_time" in sql
    assert "public.bn_ratios_5m" in sql
    assert "global_account" in sql
    assert "top_position" in sql
    assert "top_account" in sql
    assert "r.time >= $3" in sql
    assert "r.time <= $4" in sql
    assert "INTERVAL '5 minutes'" in sql
    assert "INTERVAL '65 minutes'" in sql


async def test_fast_path_skips_source_gap_query_when_no_stale():
    db, gap_calls = _make_db(_window_rows(stamp=FINAL, size=50))
    redis = FakeRedis()

    result = await pipeline.pipeline_status(db, redis, NOW, venue="binance")

    assert gap_calls == []
    assert result.degraded is False
    assert result.sources is not None
    assert result.sources["als"] == {"VALID": 50}
    assert result.sources["tps"] == {"VALID": 50}
    assert "SOURCE_GAP" not in result.sources["als"]
    assert "SOURCE_GAP" not in result.sources["tps"]


async def test_okx_never_runs_source_gap_query_even_with_stale():
    db, gap_calls = _make_db(
        _window_rows(stamp=FINAL, size=50, als_stale=2, tps_stale=1)
    )
    redis = FakeRedis()

    result = await pipeline.pipeline_status(db, redis, NOW, venue="okx")

    assert gap_calls == []
    assert result.degraded is False
    assert result.sources is not None
    assert result.sources["als"] == {"VALID": 50, "STALE": 2}
    assert result.sources["tps"] == {"VALID": 50, "STALE": 1}
    assert "SOURCE_GAP" not in result.sources["als"]
    assert "SOURCE_GAP" not in result.sources["tps"]
    assert result.minutes is not None
    assert result.minutes[-1].non_valid["als"] == 2
    assert result.minutes[-1].non_valid["tps"] == 1


async def test_binance_source_gap_moves_stale_preserves_totals_and_updates_minutes():
    prev_min = FINAL - timedelta(minutes=1)
    rows = _window_rows(
        stamp=FINAL,
        size=100,
        als_stale=1,
        tps_stale=1,
        extra_stale=[
            (prev_min, "als", 1),
            (prev_min, "tps", 2),
        ],
    )
    gap_rows = [
        {"time": prev_min, "source": "als", "count": 1},
        {"time": FINAL, "source": "als", "count": 1},
        {"time": prev_min, "source": "tps", "count": 1},
    ]
    db, gap_calls = _make_db(rows, gap_rows=gap_rows)
    redis = FakeRedis()

    result = await pipeline.pipeline_status(db, redis, NOW, venue="binance")

    start = FINAL - timedelta(minutes=59)
    end = FINAL + timedelta(minutes=1)
    assert len(gap_calls) == 1
    args, kwargs = gap_calls[0]
    assert args == (
        start,
        end,
        start - timedelta(hours=2),
        end + timedelta(minutes=65),
    )
    assert kwargs == {"timeout": 1}

    assert result.degraded is False
    assert result.sources is not None
    # All 2 STALE rows of als moved -> STALE key removed; total strictly unchanged (102)
    assert result.sources["als"] == {"VALID": 100, "SOURCE_GAP": 2}
    assert sum(result.sources["als"].values()) == 102
    # 1 of 3 STALE rows of tps moved -> STALE: 2, SOURCE_GAP: 1; total unchanged (103)
    assert result.sources["tps"] == {"VALID": 100, "STALE": 2, "SOURCE_GAP": 1}
    assert sum(result.sources["tps"].values()) == 103

    assert result.minutes is not None
    by_time = {m.time: m for m in result.minutes}
    assert by_time[prev_min].non_valid["als"] == 0
    assert by_time[FINAL].non_valid["als"] == 0
    assert by_time[prev_min].non_valid["tps"] == 1
    assert by_time[FINAL].non_valid["tps"] == 1
    assert "binance:api:status:pipeline:v2" in redis.values


@pytest.mark.parametrize("error", [TimeoutError(), RuntimeError("db error")])
async def test_binance_source_gap_failure_falls_back_and_sets_degraded(
    error: Exception,
):
    rows = _window_rows(stamp=FINAL, size=10, als_stale=2, tps_stale=1)
    db, gap_calls = _make_db(rows, gap_error=error)
    redis = FakeRedis()

    result = await pipeline.pipeline_status(db, redis, NOW, venue="binance")

    assert len(gap_calls) == 1
    assert result.degraded is True
    assert result.window is not None
    assert result.sources is not None
    assert result.sources["als"] == {"VALID": 10, "STALE": 2}
    assert result.sources["tps"] == {"VALID": 10, "STALE": 1}
    assert "SOURCE_GAP" not in result.sources["als"]
    assert "SOURCE_GAP" not in result.sources["tps"]
    assert result.minutes is not None
    assert result.minutes[-1].non_valid["als"] == 2
    assert result.minutes[-1].non_valid["tps"] == 1
    # Degraded snapshots are never cached
    assert "binance:api:status:pipeline:v2" not in redis.values


def test_apply_binance_ratio_source_gaps_clamps_concurrent_overcount():
    start = FINAL - timedelta(minutes=59)
    values, _ = pipeline.window_snapshot(
        _window_rows(stamp=FINAL, size=10, als_stale=1), start
    )
    # Empty list is a no-op
    pipeline.apply_binance_ratio_source_gaps(values, [])
    assert values["sources"]["als"] == {"VALID": 10, "STALE": 1}

    # Overcount (3 > 1) and unrelated source are safely clamped/ignored
    pipeline.apply_binance_ratio_source_gaps(
        values,
        [
            {"time": FINAL, "source": "als", "count": 3},
            {"time": FINAL, "source": "trade", "count": 5},
        ],
    )
    assert values["sources"]["als"] == {"VALID": 10, "SOURCE_GAP": 1}
    assert sum(values["sources"]["als"].values()) == 11
    assert values["sources"]["trade"] == {"VALID": 10}
    assert values["minutes"][-1].non_valid["als"] == 0


# =========================================================================
# DB integration tests (require TEST_DATABASE_URL)
# =========================================================================


def _sym(tag: str) -> str:
    return f"SG{tag.upper()}{uuid4().hex[:6].upper()}-USDT-SWAP"


def _collect_scanned_chunks(plan_node: dict[str, Any]) -> set[str]:
    chunks: set[str] = set()
    rel = plan_node.get("Relation Name")
    if isinstance(rel, str) and rel.startswith("_hyper_"):
        chunks.add(rel)
    for child in plan_node.get("Plans", ()):
        chunks.update(_collect_scanned_chunks(child))
    return chunks


async def _chunk_ranges(
    conn: asyncpg.Connection, schema: str, table: str
) -> dict[str, tuple[datetime, datetime]]:
    rows = await conn.fetch(
        "SELECT chunk_name, range_start, range_end "
        "FROM timescaledb_information.chunks "
        "WHERE hypertable_schema = $1 AND hypertable_name = $2",
        schema,
        table,
    )
    return {str(r["chunk_name"]): (r["range_start"], r["range_end"]) for r in rows}


async def _insert_feature_row(
    conn: asyncpg.Connection,
    table: str,
    *,
    ts: datetime,
    symbol: str,
    als_status: str = "VALID",
    als_time: datetime | None = None,
    tps_status: str = "VALID",
    tps_time: datetime | None = None,
    is_final: bool = True,
) -> None:
    await conn.execute(
        f"INSERT INTO {table} ("
        "time, symbol, trade_status, book_status, obi_10bps_status, "
        "oi_status, funding_status, basis_status, liq_status, "
        "account_ls_status, top_account_ls_status, top_position_ls_status, "
        "account_ls_time, top_position_ls_time, "
        "coverage, quality, age_seconds, source_flags, is_final"
        ") VALUES ("
        "$1, $2, 'VALID', 'VALID', 'VALID', 'VALID', 'VALID', 'VALID', "
        "'OBSERVED', $3, 'NOT_COLLECTED', $4, $5, $6, 1.0, 1.0, 0, 31, $7"
        ")",
        ts,
        symbol,
        als_status,
        tps_status,
        als_time,
        tps_time,
        is_final,
    )


async def _insert_ratio(
    conn: asyncpg.Connection,
    *,
    ts: datetime,
    symbol: str,
    metric: str,
    receipt_offset: timedelta = timedelta(seconds=20),
) -> None:
    await conn.execute(
        "INSERT INTO public.bn_ratios_5m ("
        "time, symbol, metric, ratio, long_share, short_share, receipt_timestamp"
        ") VALUES ($1, $2, $3, 1.25, 0.55, 0.45, $4) ON CONFLICT DO NOTHING",
        ts,
        symbol,
        metric,
        ts + receipt_offset,
    )


@REQUIRES_DB
async def test_db_integration_binance_ratio_source_gap_classification():
    dsn = os.environ["TEST_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    # Isolated future day so no pre-existing CI DB rows collide with the 60m window.
    day = datetime(2027, 3, 15, 0, 0, tzinfo=timezone.utc)
    t_2320 = day + timedelta(hours=23, minutes=20)
    t_2325 = day + timedelta(hours=23, minutes=25)
    t_2330 = day + timedelta(hours=23, minutes=30)
    t_0025 = t_2320 + timedelta(minutes=65)  # exact boundary: (t, t + 60m]
    t_0030 = t_2320 + timedelta(minutes=70)  # outside (t, t + 60m]
    m_2337 = day + timedelta(hours=23, minutes=37)
    m_2338 = day + timedelta(hours=23, minutes=38)
    m_2340 = day + timedelta(hours=23, minutes=40)
    now = day + timedelta(hours=23, minutes=44)

    s_sun = _sym("SUN")
    s_trail = _sym("TRAIL")
    s_late = _sym("LATE")
    s_far = _sym("FAR")
    s_bound = _sym("BND")
    s_null = _sym("NULL")
    s_okx = _sym("OKX")
    bn_syms = [s_sun, s_trail, s_late, s_far, s_bound, s_null]

    try:
        for script in (
            "migrate_bn_oi_ratios.sql",
            "migrate_bn_features.sql",
            "migrate_bn_switch.sql",
        ):
            await conn.execute((SCRIPTS / script).read_text())

        # 1) SUN-like interior hole: 23:20 present, 23:25 missing, 23:30 present
        for metric in ("global_account", "top_position"):
            await _insert_ratio(conn, ts=t_2320, symbol=s_sun, metric=metric)
            await _insert_ratio(conn, ts=t_2330, symbol=s_sun, metric=metric)
        for m in (m_2337, m_2338):
            await _insert_feature_row(
                conn,
                "bn.market_features_1m",
                ts=m,
                symbol=s_sun,
                als_status="STALE",
                als_time=t_2320,
                tps_status="STALE",
                tps_time=t_2320,
            )

        # 2) Trailing hole: 23:20 present, 23:25 missing, NO later point -> stays STALE
        for metric in ("global_account", "top_position"):
            await _insert_ratio(conn, ts=t_2320, symbol=s_trail, metric=metric)
        await _insert_feature_row(
            conn,
            "bn.market_features_1m",
            ts=m_2337,
            symbol=s_trail,
            als_status="STALE",
            als_time=t_2320,
            tps_status="STALE",
            tps_time=t_2320,
        )

        # 3) Late-received point: 23:25 DOES exist in bn_ratios_5m -> stays STALE
        for metric in ("global_account", "top_position"):
            await _insert_ratio(conn, ts=t_2320, symbol=s_late, metric=metric)
            await _insert_ratio(
                conn,
                ts=t_2325,
                symbol=s_late,
                metric=metric,
                receipt_offset=timedelta(minutes=15),
            )
            await _insert_ratio(conn, ts=t_2330, symbol=s_late, metric=metric)
        await _insert_feature_row(
            conn,
            "bn.market_features_1m",
            ts=m_2337,
            symbol=s_late,
            als_status="STALE",
            als_time=t_2320,
            tps_status="STALE",
            tps_time=t_2320,
        )

        # 4) Later point > 60m after missing slot (00:30 > 00:25) -> stays STALE
        for metric in ("global_account", "top_position"):
            await _insert_ratio(conn, ts=t_2320, symbol=s_far, metric=metric)
            await _insert_ratio(conn, ts=t_0030, symbol=s_far, metric=metric)
        await _insert_feature_row(
            conn,
            "bn.market_features_1m",
            ts=m_2337,
            symbol=s_far,
            als_status="STALE",
            als_time=t_2320,
            tps_status="STALE",
            tps_time=t_2320,
        )

        # 5) Exact boundary: later point at t + 60m (00:25) for als only -> SOURCE_GAP
        await _insert_ratio(conn, ts=t_2320, symbol=s_bound, metric="global_account")
        await _insert_ratio(conn, ts=t_0025, symbol=s_bound, metric="global_account")
        await _insert_feature_row(
            conn,
            "bn.market_features_1m",
            ts=m_2337,
            symbol=s_bound,
            als_status="STALE",
            als_time=t_2320,
            tps_status="VALID",
            tps_time=t_2330,
        )

        # 6) NULL ratio_time with STALE status -> stays STALE
        await _insert_feature_row(
            conn,
            "bn.market_features_1m",
            ts=m_2337,
            symbol=s_null,
            als_status="STALE",
            als_time=None,
            tps_status="VALID",
            tps_time=t_2330,
        )

        # Anchor latest_final_minute at 23:40 with VALID rows
        for sym in bn_syms:
            await _insert_feature_row(
                conn,
                "bn.market_features_1m",
                ts=m_2340,
                symbol=sym,
                als_status="VALID",
                als_time=t_2330,
                tps_status="VALID",
                tps_time=t_2330,
            )

        await conn.execute("SET search_path TO bn, public")
        bn_result = await pipeline.pipeline_status(
            conn, FakeRedis(), now, venue="binance"
        )

        assert bn_result.degraded is False
        assert bn_result.latest_final_minute == m_2340
        assert bn_result.sources is not None
        assert bn_result.minutes is not None

        # Total rows seeded in [22:41, 23:41): 7 at 23:37/23:38 + 6 at 23:40 = 13 rows
        assert bn_result.window_rows == 13
        # als: 6 VALID + 3 SOURCE_GAP (s_sun x2, s_bound x1)
        #      + 4 STALE (trail, late, far, null)
        assert bn_result.sources["als"] == {
            "VALID": 6,
            "STALE": 4,
            "SOURCE_GAP": 3,
        }
        assert sum(bn_result.sources["als"].values()) == 13
        # tps: 8 VALID + 2 SOURCE_GAP (s_sun x2) + 3 STALE (trail, late, far)
        assert bn_result.sources["tps"] == {
            "VALID": 8,
            "STALE": 3,
            "SOURCE_GAP": 2,
        }
        assert sum(bn_result.sources["tps"].values()) == 13

        by_time = {m.time: m for m in bn_result.minutes}
        assert by_time[m_2337].non_valid["als"] == 4
        assert by_time[m_2338].non_valid["als"] == 0
        assert by_time[m_2337].non_valid["tps"] == 3
        assert by_time[m_2338].non_valid["tps"] == 0

        # OKX path uses public.market_features_1m and never emits SOURCE_GAP
        # even when a matching interior hole exists in public.bn_ratios_5m.
        await conn.execute("SET search_path TO public")
        for metric in ("global_account", "top_position"):
            await _insert_ratio(conn, ts=t_2320, symbol=s_okx, metric=metric)
            await _insert_ratio(conn, ts=t_2330, symbol=s_okx, metric=metric)
        await _insert_feature_row(
            conn,
            "public.market_features_1m",
            ts=m_2340,
            symbol=s_okx,
            als_status="STALE",
            als_time=t_2320,
            tps_status="STALE",
            tps_time=t_2320,
        )
        okx_result = await pipeline.pipeline_status(conn, FakeRedis(), now, venue="okx")
        assert okx_result.degraded is False
        assert okx_result.sources is not None
        assert okx_result.sources["als"] == {"STALE": 1}
        assert okx_result.sources["tps"] == {"STALE": 1}
        assert "SOURCE_GAP" not in okx_result.sources["als"]
        assert "SOURCE_GAP" not in okx_result.sources["tps"]
    finally:
        await conn.execute("SET search_path TO public")
        await conn.execute(
            "DELETE FROM bn.market_features_1m WHERE symbol = ANY($1::text[])",
            bn_syms,
        )
        await conn.execute(
            "DELETE FROM public.bn_ratios_5m WHERE symbol = ANY($1::text[])",
            [*bn_syms, s_okx],
        )
        await conn.execute(
            "DELETE FROM public.market_features_1m WHERE symbol = $1",
            s_okx,
        )
        await conn.close()


@REQUIRES_DB
async def test_db_integration_source_gap_query_explain_prunes_old_chunks():
    dsn = os.environ["TEST_DATABASE_URL"]
    conn = await asyncpg.connect(dsn)
    tag = uuid4().hex[:6].upper()
    syms = [f"EX{tag}{i:02d}-USDT-SWAP" for i in range(25)]
    hole_syms = syms[:2]

    day_old1 = datetime(2027, 4, 10, 0, 0, tzinfo=timezone.utc)
    day_old2 = datetime(2027, 4, 12, 0, 0, tzinfo=timezone.utc)
    day_cur = datetime(2027, 4, 15, 0, 0, tzinfo=timezone.utc)
    day_fut = datetime(2027, 4, 18, 0, 0, tzinfo=timezone.utc)

    start = day_cur + timedelta(hours=10, minutes=0)
    end = day_cur + timedelta(hours=11, minutes=0)
    ratio_start = start - timedelta(hours=2)
    ratio_end = end + timedelta(minutes=65)

    hole_prev = day_cur + timedelta(hours=10, minutes=20)
    hole_miss = day_cur + timedelta(hours=10, minutes=25)
    stale_mins = [
        day_cur + timedelta(hours=10, minutes=37),
        day_cur + timedelta(hours=10, minutes=38),
    ]

    try:
        for script in (
            "migrate_bn_oi_ratios.sql",
            "migrate_bn_features.sql",
            "migrate_bn_switch.sql",
        ):
            await conn.execute((SCRIPTS / script).read_text())

        # Seed older + future chunks in both hypertables so TimescaleDB has >= 4 chunks
        for other_day in (day_old1, day_old2, day_fut):
            await conn.execute(
                "INSERT INTO bn.market_features_1m ("
                "time, symbol, account_ls_status, top_position_ls_status, "
                "account_ls_time, top_position_ls_time, "
                "coverage, quality, age_seconds, source_flags, is_final"
                ") SELECT m, s, 'VALID', 'VALID', m, m, 1.0, 1.0, 0, 31, TRUE "
                "FROM unnest($1::text[]) s "
                "CROSS JOIN generate_series($2::timestamptz, $3::timestamptz, "
                "interval '10 minutes') m",
                syms,
                other_day + timedelta(hours=10),
                other_day + timedelta(hours=11),
            )
            for metric in ("global_account", "top_position"):
                await conn.execute(
                    "INSERT INTO public.bn_ratios_5m ("
                    "time, symbol, metric, ratio, long_share, short_share, "
                    "receipt_timestamp"
                    ") SELECT m, s, $2, 1.2, 0.55, 0.45, m + interval '15 seconds' "
                    "FROM unnest($1::text[]) s "
                    "CROSS JOIN generate_series($3::timestamptz, $4::timestamptz, "
                    "interval '5 minutes') m "
                    "ON CONFLICT DO NOTHING",
                    syms,
                    metric,
                    other_day + timedelta(hours=9),
                    other_day + timedelta(hours=12),
                )

        # Seed realistic 60m window (25 coins x 60 minutes = 1,500 rows) on day_cur
        await conn.execute(
            "INSERT INTO bn.market_features_1m ("
            "time, symbol, account_ls_status, top_position_ls_status, "
            "account_ls_time, top_position_ls_time, "
            "coverage, quality, age_seconds, source_flags, is_final"
            ") SELECT m, s, 'VALID', 'VALID', m, m, 1.0, 1.0, 0, 31, TRUE "
            "FROM unnest($1::text[]) s "
            "CROSS JOIN generate_series($2::timestamptz, $3::timestamptz, "
            "interval '1 minute') m",
            syms,
            start,
            end - timedelta(minutes=1),
        )
        # Seed 5m ratios on day_cur, omitting hole_miss (10:25) for hole_syms
        for metric in ("global_account", "top_position"):
            await conn.execute(
                "INSERT INTO public.bn_ratios_5m ("
                "time, symbol, metric, ratio, long_share, short_share, "
                "receipt_timestamp"
                ") SELECT m, s, $2, 1.2, 0.55, 0.45, m + interval '15 seconds' "
                "FROM unnest($1::text[]) s "
                "CROSS JOIN generate_series($3::timestamptz, $4::timestamptz, "
                "interval '5 minutes') m "
                "WHERE NOT (s = ANY($5::text[]) AND m = $6::timestamptz) "
                "ON CONFLICT DO NOTHING",
                syms,
                metric,
                day_cur + timedelta(hours=9),
                day_cur + timedelta(hours=12),
                hole_syms,
                hole_miss,
            )
        # Mark 2 coins x 2 minutes as STALE pointing at hole_prev (10:20)
        await conn.execute(
            "UPDATE bn.market_features_1m "
            "SET account_ls_status = 'STALE', account_ls_time = $3, "
            "    top_position_ls_status = 'STALE', top_position_ls_time = $3 "
            "WHERE symbol = ANY($1::text[]) AND time = ANY($2::timestamptz[])",
            hole_syms,
            stale_mins,
            hole_prev,
        )

        await conn.execute("ANALYZE bn.market_features_1m")
        await conn.execute("ANALYZE public.bn_ratios_5m")

        mf_chunks = await _chunk_ranges(conn, "bn", "market_features_1m")
        ratio_chunks = await _chunk_ranges(conn, "public", "bn_ratios_5m")
        assert len(mf_chunks) >= 4, mf_chunks
        assert len(ratio_chunks) >= 4, ratio_chunks

        await conn.execute("SET search_path TO bn, public")
        args = (start, end, ratio_start, ratio_end)

        async with conn.transaction(readonly=True):
            await conn.execute("SET LOCAL plan_cache_mode = force_custom_plan")
            raw_json = await conn.fetchval(
                f"EXPLAIN (FORMAT JSON) {pipeline.BINANCE_RATIO_SOURCE_GAPS_SQL}",
                *args,
            )
            explain_lines = await conn.fetch(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) "
                f"{pipeline.BINANCE_RATIO_SOURCE_GAPS_SQL}",
                *args,
            )

        doc = json.loads(raw_json) if isinstance(raw_json, str) else raw_json
        scanned = _collect_scanned_chunks(doc[0]["Plan"])
        scanned_mf = scanned & set(mf_chunks)
        scanned_ratio = scanned & set(ratio_chunks)

        assert 1 <= len(scanned_mf) < len(mf_chunks), (scanned_mf, mf_chunks)
        out_mf = [
            c for c in scanned_mf if mf_chunks[c][1] <= start or mf_chunks[c][0] >= end
        ]
        assert not out_mf, (out_mf, mf_chunks)

        assert 1 <= len(scanned_ratio) < len(ratio_chunks), (
            scanned_ratio,
            ratio_chunks,
        )
        out_ratio = [
            c
            for c in scanned_ratio
            if ratio_chunks[c][1] <= ratio_start or ratio_chunks[c][0] > ratio_end
        ]
        assert not out_ratio, (out_ratio, ratio_chunks)

        # Print and archive EXPLAIN ANALYZE plan so it is readable in CI artifacts
        plan_text = "\n".join(str(r[0]) for r in explain_lines)
        print(f"\n--- BINANCE_RATIO_SOURCE_GAPS_SQL EXPLAIN ---\n{plan_text}\n")
        if artifacts_dir := os.environ.get("CI_PYTEST_ARTIFACTS"):
            (Path(artifacts_dir) / "bn-ratio-source-gap-explain.txt").write_text(
                plan_text + "\n", encoding="utf-8"
            )
        assert "Execution Time:" in plan_text

        gap_rows = await conn.fetch(pipeline.BINANCE_RATIO_SOURCE_GAPS_SQL, *args)
        actual = {(r["time"], r["source"]): r["count"] for r in gap_rows}
        assert actual == {
            (stale_mins[0], "als"): 2,
            (stale_mins[0], "tps"): 2,
            (stale_mins[1], "als"): 2,
            (stale_mins[1], "tps"): 2,
        }
    finally:
        await conn.execute("SET search_path TO public")
        await conn.execute(
            "DELETE FROM bn.market_features_1m WHERE symbol = ANY($1::text[])",
            syms,
        )
        await conn.execute(
            "DELETE FROM public.bn_ratios_5m WHERE symbol = ANY($1::text[])",
            syms,
        )
        await conn.close()
