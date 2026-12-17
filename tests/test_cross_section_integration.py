"""SQL cross-section equivalence against rolling calculations and finality."""

import os
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from test_rolling_features import T

from backend.features.cross_section import (
    POINT_QUERY,
    aggregate_query,
    read_bounds,
    settle_from,
)

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Disposable M2 DB required"
)


async def test_random_sql_groups_match_rolling_and_full_finality():
    """PG float8 sums may round; counts, NULL-ness, endpoints and finality may not."""
    import random

    from test_rolling_features import minute

    from backend.features.cross_section import cross_section
    from backend.features.rolling import LIQUIDATIONS, TRADES, WINDOWS, rolling

    rng = random.Random(7802)
    rows = []
    for n in range(12):
        for i in range(-4320, 1):
            if n >= 3 and rng.random() < 0.15:
                continue
            row = minute(
                i, symbol=f"EQ{n:02d}-USDT-SWAP", is_final=rng.random() > 0.002
            )
            row.update(
                price_close=100 + rng.random(),
                oi=200 + rng.random(),
                bid_depth_10bps_usd=300 + rng.random(),
                ask_depth_10bps_usd=400 + rng.random(),
            )
            if n == 0:
                row.update(bid_depth_10bps_usd=1000, ask_depth_10bps_usd=50000)
                if i == 0:
                    row["ask_depth_10bps_usd"] = 200
            elif n == 1:
                row.update(bid_depth_10bps_usd=999.99, ask_depth_10bps_usd=1000)
            for metric in (*TRADES, *LIQUIDATIONS):
                row[metric] = rng.uniform(-1, 100)
            if n == 1:
                row.update(trade_status="ZERO", liq_status="NONE_OBSERVED")
                for metric in (*TRADES, *LIQUIDATIONS):
                    row[metric] = rng.choice(
                        [None, float("nan"), float("inf"), -float("inf")]
                    )
            elif n >= 2:
                row.update(
                    trade_status=rng.choice(["VALID", "ZERO", None, "PARTIAL"]),
                    liq_status=rng.choice(
                        ["OBSERVED", "NONE_OBSERVED", None, "PARTIAL"]
                    ),
                    oi_status=rng.choice(["VALID", "STALE", None, "INVALID"]),
                    book_status=rng.choice(["VALID", "STALE", None, "INVALID"]),
                )
                for metric in (
                    *TRADES,
                    *LIQUIDATIONS,
                    "price_close",
                    "oi",
                    "bid_depth_10bps_usd",
                    "ask_depth_10bps_usd",
                ):
                    row[metric] = rng.choice(
                        [
                            row[metric],
                            row[metric],
                            None,
                            float("nan"),
                            float("inf"),
                            -float("inf"),
                            0,
                        ]
                    )
            rows.append(row)
    # Union of A/B and inclusive finality boundary, not just symbols present at T.
    rows.extend(
        [
            minute(-7, symbol="ONLY-AGG"),
            minute(-4320, symbol="ONLY-POINT"),
            minute(-360, symbol="LEFT-BOUNDARY", is_final=False),
        ]
    )
    rng.shuffle(rows)
    db = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"], command_timeout=900)
    schema = "cross_equivalence_" + uuid4().hex
    await db.execute(f'CREATE SCHEMA "{schema}"')
    try:
        await db.execute(f'SET search_path TO "{schema}",public')
        await db.execute(
            "CREATE TABLE market_features_1m "
            "(LIKE public.market_features_1m INCLUDING ALL)"
        )
        await db.execute("SELECT create_hypertable('market_features_1m','time')")
        await db.execute(Path("scripts/migrate_feature_status_1h.sql").read_text())
        columns = list(rows[0])
        await db.copy_records_to_table(
            "market_features_1m",
            columns=[*columns, "coverage", "quality", "age_seconds", "source_flags"],
            records=[tuple(r[k] for k in columns) + (1, 1, 0, 31) for r in rows],
        )
        for windows in ((15,), (1440, 4320), (15, 60, 360, 1440, 4320)):
            lower, points = read_bounds(T, windows)
            used_symbols = {
                r["symbol"]
                for r in rows
                if lower <= r["time"] <= T or r["time"] in points
            }
            for now in (
                T + timedelta(hours=2),
                T + timedelta(minutes=60),
                T + timedelta(minutes=60, microseconds=-1),
            ):
                aggregates = (
                    await db.fetch(aggregate_query(windows), T, lower, settle_from(now))
                    if windows
                    else []
                )
                endpoints = await db.fetch(POINT_QUERY, points)
                results = cross_section(aggregates, endpoints, windows, T, now)
                assert {r.symbol for r in results} == used_symbols
                thin = next(r for r in results if r.symbol == "EQ01-USDT-SWAP")
                drain = next(r for r in results if r.symbol == "EQ00-USDT-SWAP")
                for w in windows:
                    label = WINDOWS[w]
                    bid = f"bid_depth_10bps_change_pct_{label}"
                    ask = f"ask_depth_10bps_change_pct_{label}"
                    assert getattr(thin, bid + "_status") == "LOW_BASE"
                    assert getattr(thin, bid) is None
                    assert getattr(thin, ask + "_status") == "VALID"
                    assert getattr(drain, bid + "_status") == "VALID"
                    assert getattr(drain, ask + "_status") == "VALID"
                    assert getattr(drain, ask) == pytest.approx(-99.6)
                for result in results:
                    history = [r for r in rows if r["symbol"] == result.symbol]
                    reference = rolling(history, windows, T, T, now)[0].model_dump(
                        exclude_unset=True
                    )
                    actual = result.model_dump(exclude_unset=True)
                    sums = {
                        f"{metric}_{WINDOWS[w]}"
                        for metric in (*TRADES, *LIQUIDATIONS)
                        for w in windows
                        if w in windows
                    }
                    for key, value in actual.items():
                        if key == "is_final":
                            continue
                        expected = reference[key]
                        if key in sums:
                            assert (value is None) == (expected is None)
                            if value is not None:
                                assert abs(value - expected) <= 1e-12 * max(
                                    1, abs(expected)
                                ), (key, value, expected)
                        else:
                            assert value == expected, (key, value, expected)
                    by_time = {r["time"]: r for r in history}
                    inputs = {
                        lower + i * timedelta(minutes=1)
                        for i in range((T - lower) // timedelta(minutes=1) + 1)
                    } | set(points)
                    final = all(
                        by_time[t]["is_final"] is True
                        if t in by_time
                        else t < settle_from(now)
                        for t in inputs
                    )
                    assert result.is_final == final
        # Exact all-zero path despite NULL/NaN/Infinity underlying metrics.
        zero = next(r for r in results if r.symbol == "EQ01-USDT-SWAP")
        assert zero.trade_status_6h == "VALID" and zero.delta_usd_6h == 0
    finally:
        await db.execute("SET search_path TO public")
        await db.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await db.close()
