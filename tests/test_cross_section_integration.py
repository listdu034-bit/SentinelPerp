"""Real hypertable plan pruning, 289-symbol costs and default-time selection."""

import json
import os
import statistics
from datetime import timedelta
from pathlib import Path
from time import perf_counter, process_time
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI
from test_rolling_features import T

from backend.api.dependencies import get_db
from backend.api.routes import m2
from backend.config.settings import Settings
from backend.features.cross_section import (
    POINT_QUERY,
    aggregate_query,
    read_bounds,
    settle_from,
)

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Disposable M2 DB required"
)


async def test_289_symbols_72h_plans_latency_and_default_time(monkeypatch):
    db = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"], command_timeout=900)
    schema = "cross_section_" + uuid4().hex
    await db.execute(f'CREATE SCHEMA "{schema}"')
    try:
        # Same columns/indexes and default seven-day chunk interval as migrate_m2.
        # Private schema avoids global endpoint contamination and expensive DELETEs.
        await db.execute(f'SET search_path TO "{schema}",public')
        await db.execute(
            "CREATE TABLE market_features_1m "
            "(LIKE public.market_features_1m INCLUDING ALL)"
        )
        await db.execute("SELECT create_hypertable('market_features_1m','time')")
        await db.execute(Path("scripts/migrate_feature_status_1h.sql").read_text())
        await db.execute(
            "INSERT INTO market_features_1m "
            "(time,symbol,is_final,trade_status,liq_status,book_status,oi_status,"
            "price_close,oi,bid_depth_10bps_usd,ask_depth_10bps_usd,delta_usd,"
            "volume_usd,buy_volume_usd,sell_volume_usd,long_liq_usd,short_liq_usd,"
            "coverage,quality,age_seconds,source_flags) "
            "SELECT $1::timestamptz + i*interval '1 minute',"
            "'CS'||lpad(s::text,3,'0')||'-USDT-SWAP',true,"
            "'VALID','OBSERVED','VALID','VALID',100+i*.001,200+i*.002,"
            "300+i*.003,400+i*.004,0.1,0.3,0.2,0.1,0.01,0.02,1,1,0,31 "
            "FROM generate_series(-4801,0) i CROSS JOIN generate_series(1,289) s",
            T,
        )
        # Older populated chunk is deliberately irrelevant to both bounded reads.
        await db.execute(
            "INSERT INTO market_features_1m "
            "(time,symbol,is_final,coverage,quality,age_seconds,source_flags) "
            "VALUES ($1,'OLD-USDT-SWAP',false,1,1,0,0)",
            T - timedelta(days=20),
        )
        await db.execute("ANALYZE market_features_1m")
        backfill_days = []
        first_raw = await db.fetchval("SELECT min(time) FROM market_features_1m")
        day = first_raw.replace(hour=0, minute=0)
        stop = T - timedelta(hours=1)
        while day < stop:
            upper = min(day + timedelta(days=1), stop)
            start = perf_counter()
            await db.execute(
                "CALL refresh_continuous_aggregate("
                "'market_features_status_1h',$1::timestamptz,$2::timestamptz)",
                day,
                upper,
            )
            backfill_days.append(
                dict(day=day.isoformat(), ms=(perf_counter() - start) * 1000)
            )
            day = upper
        await db.execute(
            "UPDATE market_features_1m SET volume_usd=volume_usd WHERE time=$1",
            T - timedelta(hours=2),
        )
        start = perf_counter()
        await db.execute(
            "CALL refresh_continuous_aggregate("
            "'market_features_status_1h',$1::timestamptz,$2::timestamptz)",
            T - timedelta(days=4),
            T - timedelta(hours=1),
        )
        policy_refresh_ms = (perf_counter() - start) * 1000

        calls = []
        fetch_times = []
        fetch_ends = []
        compute_times = []
        compute_cpu_times = []
        calculate = m2.cross_section

        def timed_calculate(*args):
            start = perf_counter()
            cpu_start = process_time()
            result = calculate(*args)
            compute_times.append((perf_counter() - start) * 1000)
            compute_cpu_times.append((process_time() - cpu_start) * 1000)
            return result

        monkeypatch.setattr(m2, "cross_section", timed_calculate)

        class CountedDB:
            async def fetch(self, sql, *args):
                calls.append((sql, args))
                start = perf_counter()
                result = await db.fetch(sql, *args)
                finished = perf_counter()
                fetch_times.append((finished - start) * 1000)
                fetch_ends.append(finished)
                return result

            async def fetchval(self, sql, *args):
                calls.append((sql, args))
                return await db.fetchval(sql, *args)

        async def connection():
            yield CountedDB()

        app = FastAPI()
        app.state.settings = Settings(_env_file=None)
        app.include_router(m2.router, prefix="/api")
        app.dependency_overrides[get_db] = connection
        path = "/api/features/cross-section"
        params = {"time": T.isoformat()}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://test"
        ) as client:
            response = await client.get(path, params=params)  # warm
            assert response.status_code == 200, response.text
            assert len(calls) == 2
            body = response.json()
            assert len(body) == 289
            assert body[0]["symbol"] == "CS001-USDT-SWAP"
            assert body[-1]["symbol"] == "CS289-USDT-SWAP"
            assert body[0]["trade_status_6h"] == "VALID"
            assert body[0]["price_change_pct_72h_status"] == "VALID"
            assert all(row["is_final"] for row in body)
            times, python_times, post_fetch_times, db_times = [], [], [], []
            python_cpu_times = []
            for _ in range(3):
                calls.clear()
                fetch_times.clear()
                fetch_ends.clear()
                compute_times.clear()
                compute_cpu_times.clear()
                start = perf_counter()
                response = await client.get(path, params=params)
                completed = perf_counter()
                elapsed = (completed - start) * 1000
                times.append(elapsed)
                db_times.append(sum(fetch_times))
                python_times.append(compute_times[0])
                python_cpu_times.append(compute_cpu_times[0])
                post_fetch_times.append((completed - fetch_ends[-1]) * 1000)
                assert len(response.json()) == 289
                assert response.status_code == 200 and len(calls) == 2
            response_bytes = len(response.content)
            lower, points = read_bounds(T, (15, 60, 360, 1440, 4320))
            plans = {}
            scan_rows = {}

            def scan_details(node):
                return {
                    "chunk": node.get("Relation Name"),
                    "node_type": node["Node Type"],
                    "loops": node["Actual Loops"],
                    "rows": node["Actual Rows"],
                    "rows_removed_by_filter": node.get("Rows Removed by Filter", 0),
                    "buffers": {
                        "shared_hit": node.get("Shared Hit Blocks", 0),
                        "shared_read": node.get("Shared Read Blocks", 0),
                    },
                }

            for name, query, args in (
                (
                    "aggregate",
                    aggregate_query((15, 60, 360, 1440, 4320)),
                    (T, lower, settle_from(T + timedelta(hours=2))),
                ),
                ("points", POINT_QUERY, (points,)),
            ):
                plan = await db.fetchval(
                    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query, *args
                )
                plans[name] = json.loads(plan)
                nodes = []

                def walk(node):
                    nodes.append(node)
                    for child in node.get("Plans", []):
                        walk(child)

                walk(plans[name][0]["Plan"])
                assert any("Index" in node["Node Type"] for node in nodes)
                # Tiny hourly chunks may reasonably use a sequential scan.
                # Raw edge chunks must still use bounded index access.
                raw_chunks = {
                    r["chunk_name"]
                    for r in await db.fetch(
                        "SELECT chunk_name FROM timescaledb_information.chunks "
                        "WHERE hypertable_schema=$1 "
                        "AND hypertable_name='market_features_1m'",
                        schema,
                    )
                }
                materialized = await db.fetchrow(
                    "SELECT materialization_hypertable_schema AS schema,"
                    "materialization_hypertable_name AS name "
                    "FROM timescaledb_information.continuous_aggregates "
                    "WHERE view_schema=$1 AND view_name='market_features_status_1h'",
                    schema,
                )
                hourly_chunks = {
                    r["chunk_name"]
                    for r in await db.fetch(
                        "SELECT chunk_name FROM timescaledb_information.chunks "
                        "WHERE hypertable_schema=$1 AND hypertable_name=$2",
                        materialized["schema"],
                        materialized["name"],
                    )
                }
                # ChunkAppend may retain runtime-pruned raw scans in the plan.
                # A raw Seq Scan is allowed only when it was never executed.
                for node in nodes:
                    if (
                        node["Node Type"] == "Seq Scan"
                        and node.get("Relation Name") in raw_chunks
                    ):
                        assert node["Actual Loops"] == 0, scan_details(node)
                scan_rows[name] = {}
                for source, names in (("raw", raw_chunks), ("hourly", hourly_chunks)):
                    scans = [
                        n
                        for n in nodes
                        if n.get("Relation Name") in names and "Scan" in n["Node Type"]
                    ]
                    scan_rows[name][source] = dict(
                        returned=sum(
                            n["Actual Rows"] * n["Actual Loops"] for n in scans
                        ),
                        removed_by_filter=sum(
                            n.get("Rows Removed by Filter", 0) * n["Actual Loops"]
                            for n in scans
                        ),
                    )
                # Accept plan entries for the old chunk only if runtime pruning
                # prevented every execution and every shared-buffer access.
                old_chunk = await db.fetchval(
                    "SELECT chunk_name FROM timescaledb_information.chunks "
                    "WHERE hypertable_schema=$1 "
                    "AND hypertable_name='market_features_1m' "
                    "AND range_start <= $2 AND range_end > $2",
                    schema,
                    T - timedelta(days=20),
                )
                chunks = await db.fetch(
                    "SELECT show_chunks('market_features_1m')::text AS name"
                )
                assert old_chunk is not None
                assert any(row["name"].endswith(old_chunk) for row in chunks)
                for node in nodes:
                    if node.get("Relation Name") == old_chunk.split(".")[-1]:
                        shared_buffers = node.get("Shared Hit Blocks", 0) + node.get(
                            "Shared Read Blocks", 0
                        )
                        assert node["Actual Loops"] == 0 and shared_buffers == 0, (
                            scan_details(node)
                        )

            report = {
                "backfill_days": backfill_days,
                "policy_refresh_ms": policy_refresh_ms,
                "policy_refresh_work": "one eligible hour invalidated; 4-day range",
                "symbols": 289,
                "minutes_per_symbol": 4802,
                "input_rows": 289 * 4802,
                "warm_ms": times,
                "warm_median_ms": statistics.median(times),
                "fetch_decode_ms": db_times,
                "python_compute_ms": python_times,
                "python_compute_cpu_ms": python_cpu_times,
                "post_fetch_including_serialization_ms": post_fetch_times,
                "response_bytes": response_bytes,
                "transport": (
                    "in-process ASGI, real disposable DB; includes JSON serialization"
                ),
                "db_cpu": 0.25,
                "db_memory_mib": 512,
                "scan_rows": scan_rows,
                "plans": plans,
            }
            if os.getenv("CROSS_SECTION_REPORT"):
                Path(os.environ["CROSS_SECTION_REPORT"]).write_text(
                    json.dumps(report, indent=2) + "\n"
                )
            # Newer provisional minute must not displace newest final minute T.
            await db.execute(
                "INSERT INTO market_features_1m "
                "(time,symbol,is_final,coverage,quality,age_seconds,source_flags) "
                "VALUES ($1,'PROVISIONAL-USDT-SWAP',false,1,1,0,0)",
                T + timedelta(minutes=1),
            )

            class Clock:
                @classmethod
                def now(cls, tz=None):
                    return T + timedelta(minutes=10)

            monkeypatch.setattr(m2, "datetime", Clock)
            calls.clear()
            response = await client.get(path)
            assert response.status_code == 200 and len(calls) == 3
            assert {r["time"] for r in response.json()} == {
                T.isoformat().replace("+00:00", "Z")
            }

            # Lower default bound is strict, including exactly 30 minutes is wrong.
            class LaterClock:
                @classmethod
                def now(cls, tz=None):
                    return T + timedelta(minutes=30)

            monkeypatch.setattr(m2, "datetime", LaterClock)
            calls.clear()
            assert (await client.get(path)).status_code == 404
            assert len(calls) == 1
    finally:
        await db.execute("SET search_path TO public")
        await db.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await db.close()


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
