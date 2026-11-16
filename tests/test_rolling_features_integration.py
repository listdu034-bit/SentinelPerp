"""Compare prefix rolls to real SQL RANGE windows on disposable minute rows."""

import os
import random
from datetime import timedelta
from uuid import uuid4

import asyncpg
import pytest
from test_rolling_features import SYMBOL, T, minute

from backend.features.rolling import ENDPOINTS, LIQUIDATIONS, TRADES, WINDOWS, rolling

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Disposable M2 DB required"
)


async def test_random_sample_matches_sql_range_and_endpoint_cases():
    db = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    symbol = "ROLL" + uuid4().hex.upper() + SYMBOL
    rng = random.Random(991)
    rows = []
    for i in range(-4330, 21):
        # Leave the most recent 15m complete for non-NULL sum comparisons too.
        if i < -60 and rng.random() < 0.003:
            continue
        row = minute(i, symbol=symbol)
        row.update({key: rng.uniform(-20, 20) for key in TRADES})
        row.update({key: rng.uniform(0, 20) for key in LIQUIDATIONS})
        if i < -60:
            row["trade_status"] = rng.choices(
                ["VALID", "ZERO", "PARTIAL", None], weights=[995, 3, 1, 1]
            )[0]
            row["liq_status"] = rng.choices(
                ["OBSERVED", "NONE_OBSERVED", None], weights=[998, 1, 1]
            )[0]
        if i == -100:
            row["is_final"] = False
        rows.append(row)
    columns = list(rows[0])
    try:
        await db.copy_records_to_table(
            "market_features_1m",
            columns=[*columns, "coverage", "quality", "age_seconds", "source_flags"],
            records=[tuple(r[c] for c in columns) + (1, 1, 0, 31) for r in rows],
        )
        actual = {
            row.time: row.model_dump()
            for row in rolling(
                rows, WINDOWS, T, T + timedelta(minutes=20), T + timedelta(hours=2)
            )
        }
        # Independent SQL uses RANGE W-1m for the W discrete minute sum,
        # and RANGE Wm (including both ends) for finality.
        final_by_time = {stamp: True for stamp in actual}
        for w, label in WINDOWS.items():
            parts = ["time"]
            for group, metrics, state, valid, zero in (
                ("trade", TRADES, "trade_status", "VALID", "ZERO"),
                ("liq", LIQUIDATIONS, "liq_status", "OBSERVED", "NONE_OBSERVED"),
            ):
                condition = (
                    f"({state}='{zero}' OR ({state}='{valid}' AND "
                    + " AND ".join(f"{m} IS NOT NULL" for m in metrics)
                    + "))"
                )
                parts.append(
                    f"count(*) FILTER (WHERE {condition}) OVER win AS {group}_n"
                )
                for m in metrics:
                    parts.append(
                        f"sum(CASE WHEN {state}='{zero}' THEN 0 "
                        f"WHEN {condition} THEN {m} END) OVER win AS {m}"
                    )
            parts.append(
                "count(*) FILTER (WHERE CASE WHEN symbol IS NULL "
                "THEN time+interval '1 minute' > $5::timestamptz-interval '60 minutes' "
                "ELSE is_final IS DISTINCT FROM true END) OVER endpoints AS pending_n"
            )
            query = (
                "WITH source AS (SELECT g.time,f.symbol,f.is_final,f.trade_status,"
                "f.liq_status,"
                + ",".join("f." + m for m in (*TRADES, *LIQUIDATIONS))
                + " FROM generate_series($4::timestamptz,$3::timestamptz,"
                "interval '1 minute') g(time) LEFT JOIN market_features_1m f "
                "ON f.time=g.time AND f.symbol=$1) SELECT * FROM (SELECT "
                + ",".join(parts)
                + " FROM source WINDOW win AS "
                f"(ORDER BY time RANGE BETWEEN INTERVAL '{w - 1} minutes' PRECEDING "
                "AND CURRENT ROW), endpoints AS "
                f"(ORDER BY time RANGE BETWEEN INTERVAL '{w} minutes' PRECEDING "
                "AND CURRENT ROW)) q WHERE time >= $2 AND time <= $3"
            )
            expected = await db.fetch(
                query,
                symbol,
                T,
                T + timedelta(minutes=20),
                T - timedelta(minutes=4330),
                T + timedelta(hours=2),
            )
            for row in expected:
                final_by_time[row["time"]] &= row["pending_n"] == 0
            for row in rng.sample(list(expected), 7):
                got = actual[row["time"]]
                for group, metrics in (("trade", TRADES), ("liq", LIQUIDATIONS)):
                    n = row[f"{group}_n"]
                    assert got[f"{group}_valid_minutes_{label}"] == n
                    assert got[f"{group}_status_{label}"] == (
                        "VALID" if n == w else "INCOMPLETE" if n else "MISSING"
                    )
                    for m in metrics:
                        value = got[f"{m}_{label}"]
                        if n == w:
                            assert value == pytest.approx(row[m], abs=1e-9)
                        else:
                            assert value is None
            # Independently calculate endpoint statuses with SQL CASE.
            for metric, (field, state) in ENDPOINTS.items():
                stale = f"a.{state}='STALE' OR b.{state}='STALE'" if state else "false"
                invalid = (
                    f"a.{state} IS DISTINCT FROM 'VALID' OR "
                    f"b.{state} IS DISTINCT FROM 'VALID' OR "
                    if state
                    else ""
                ) + f"a.{field} IS NULL OR b.{field} IS NULL"
                low_base = (
                    f"WHEN b.{field} > 0 AND b.{field} < 1000 THEN 'LOW_BASE' "
                    if state == "book_status"
                    else ""
                )
                values = await db.fetch(
                    "SELECT a.time,CASE WHEN b.time IS NULL THEN 'ENDPOINT_MISSING' "
                    f"WHEN {stale} THEN 'ENDPOINT_STALE' WHEN {invalid} "
                    f"THEN 'ENDPOINT_INVALID' WHEN b.{field}=0 THEN 'ZERO_BASE' "
                    + low_base
                    + "ELSE 'VALID' END AS status, "
                    f"(a.{field}/NULLIF(b.{field},0)-1)*100 AS value "
                    "FROM market_features_1m a LEFT JOIN market_features_1m b "
                    "ON a.symbol=b.symbol AND b.time=a.time-$4::interval "
                    "WHERE a.symbol=$1 AND a.time >= $2 AND a.time <= $3",
                    symbol,
                    T,
                    T + timedelta(minutes=20),
                    timedelta(minutes=w),
                )
                for value in values:
                    got = actual[value["time"]]
                    assert got[f"{metric}_{label}_status"] == value["status"]
                    if value["status"] == "VALID":
                        assert got[f"{metric}_{label}"] == pytest.approx(value["value"])
                    else:
                        assert got[f"{metric}_{label}"] is None
        # Finality checks every minute including the oldest 72h endpoint.
        assert not any(row["is_final"] for row in actual.values())
        assert {t: row["is_final"] for t, row in actual.items()} == final_by_time
    finally:
        await db.execute("DELETE FROM market_features_1m WHERE symbol=$1", symbol)
        await db.close()
