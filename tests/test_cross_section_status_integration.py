"""Small Timescale equivalence, watermark fallback and materialized revision lag."""

import json
import os
import random
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from test_rolling_features import T as BASE_TIME
from test_rolling_features import minute

from backend.features.cross_section import (
    POINT_QUERY,
    WATERMARK_QUERY,
    aggregate_query,
    cross_section,
    read_bounds,
    settle_from,
)
from backend.features.rolling import LIQUIDATIONS, TRADES, WINDOWS, rolling

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Disposable M2 DB required"
)
WINDOWS_ALL = (15, 60, 360, 1440, 4320)
# Put the watermark inside a daily chunk, so EXPLAIN cannot hide unnecessary
# real-time scans merely by excluding the next day at its midnight boundary.
T = BASE_TIME + timedelta(hours=12)


async def snapshot(db, stamp, now, windows=WINDOWS_ALL):
    lower, points = read_bounds(stamp, windows)
    summary = await db.fetch(aggregate_query(windows), stamp, lower, settle_from(now))
    endpoints = await db.fetch(POINT_QUERY, points)
    return cross_section(summary, endpoints, windows, stamp, now)


def equivalent(actual, expected):
    assert actual.keys() == expected.keys()
    sums = {f"{m}_{w}" for m in (*TRADES, *LIQUIDATIONS) for w in WINDOWS.values()}
    for key, value in actual.items():
        target = expected[key]
        if key in sums:
            assert (value is None) == (target is None), key
            if value is not None:
                assert abs(value - target) <= 1e-12 * max(1, abs(target)), key
        else:
            assert value == target, (key, value, target)


async def test_unaligned_realtime_materialized_equivalence_and_revision_lag():
    db = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"], command_timeout=120)
    schema = "status_eq_" + uuid4().hex
    await db.execute(f'CREATE SCHEMA "{schema}"')
    rng = random.Random(2472)
    rows = []
    # 82h, twelve symbols: full VALID, valid zeros despite bad payloads, random
    # gaps/statuses/non-finite fields, and provisional inputs in middle + edges.
    symbols = (
        "FULL",
        "ZERO",
        "RANDOM",
        "PROVISIONAL",
        *(f"RANDOM-{i}" for i in range(8)),
    )
    for symbol in symbols:
        for i in range(-4801, 121):
            if symbol.startswith("RANDOM") and rng.random() < 0.08:
                continue
            row = minute(
                i,
                symbol=symbol,
                time=T + timedelta(minutes=i),
                price_close=100 + rng.random(),
                oi=200 + rng.random(),
                bid_depth_10bps_usd=300 + rng.random(),
                ask_depth_10bps_usd=400 + rng.random(),
            )
            # Cover the threshold in every raw/hourly/watermark state.
            if symbol == "FULL":
                row.update(bid_depth_10bps_usd=1000, ask_depth_10bps_usd=50000)
                if i >= 0:
                    row["ask_depth_10bps_usd"] = 200
            elif symbol == "ZERO":
                row.update(bid_depth_10bps_usd=999.99, ask_depth_10bps_usd=1000)
            for metric in (*TRADES, *LIQUIDATIONS):
                row[metric] = rng.uniform(-2, 20)
            if symbol == "ZERO":
                row.update(trade_status="ZERO", liq_status="NONE_OBSERVED")
                for metric in (*TRADES, *LIQUIDATIONS):
                    row[metric] = rng.choice(
                        [None, float("nan"), float("inf"), -float("inf")]
                    )
            if symbol.startswith("RANDOM"):
                row.update(
                    trade_status=rng.choice(
                        ["VALID", "ZERO", "MISSING", "PARTIAL", None]
                    ),
                    liq_status=rng.choice(
                        ["OBSERVED", "NONE_OBSERVED", "MISSING", "PARTIAL", None]
                    ),
                    is_final=rng.random() > 0.003,
                )
                for metric in (*TRADES, *LIQUIDATIONS):
                    row[metric] = rng.choice(
                        [row[metric], None, float("nan"), float("inf"), -float("inf")]
                    )
            if symbol == "PROVISIONAL" and i in (-3000, -1000, -5):
                row["is_final"] = False
            rows.append(row)
    try:
        await db.execute(f'SET search_path TO "{schema}",public')
        await db.execute("SET TIME ZONE 'UTC'")
        await db.execute(
            "CREATE TABLE market_features_1m "
            "(LIKE public.market_features_1m INCLUDING ALL)"
        )
        await db.execute(
            "SELECT create_hypertable('market_features_1m','time',"
            "chunk_time_interval=>interval '1 day')"
        )
        migration = Path("scripts/migrate_feature_status_1h.sql").read_text()
        await db.execute(migration)
        await db.execute(migration)  # idempotence, no materialization
        columns = list(rows[0])
        await db.copy_records_to_table(
            "market_features_1m",
            columns=[*columns, "coverage", "quality", "age_seconds", "source_flags"],
            records=[tuple(r[k] for k in columns) + (1, 1, 0, 31) for r in rows],
        )
        references = {}
        for state in ("unrefreshed", "lagging", "steady"):
            if state != "unrefreshed":
                await db.execute(
                    "CALL refresh_continuous_aggregate("
                    "'market_features_status_1h',$1::timestamptz,$2::timestamptz)",
                    T - timedelta(days=4),
                    T - timedelta(hours=1) if state == "lagging" else T,
                )
            if state == "unrefreshed":
                assert await db.fetchval(
                    "SELECT wm = '4714-11-24 00:00:00+00 BC'::timestamptz FROM ("
                    + WATERMARK_QUERY
                    + ") w"
                )
            else:
                wm = await db.fetchval(WATERMARK_QUERY)
                assert wm == (T - timedelta(hours=1) if state == "lagging" else T)
            if os.getenv("CROSS_SECTION_STATUS_REPORT"):
                directory = Path(os.environ["CROSS_SECTION_STATUS_REPORT"])
                directory.mkdir(parents=True, exist_ok=True)
                stamp = T + timedelta(minutes=1)
                args = (
                    stamp,
                    read_bounds(stamp, WINDOWS_ALL)[0],
                    settle_from(stamp + timedelta(minutes=60)),
                )
                sql = aggregate_query(WINDOWS_ALL)
                plan = await db.fetch("EXPLAIN (ANALYZE, BUFFERS) " + sql, *args)
                (directory / f"explain-{state}.txt").write_text(
                    "\n".join(r[0] for r in plan) + "\n"
                )
                plan_json = await db.fetchval(
                    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, *args
                )
                (directory / f"explain-{state}.json").write_text(
                    json.dumps(json.loads(plan_json), indent=2) + "\n"
                )
                if state == "steady":
                    # With long windows only, the 24h middle ends exactly at wm=T.
                    # Also retain the default-window plan above (wm >= its last).
                    long_sql = aggregate_query((1440, 4320))
                    long_plan = await db.fetch(
                        "EXPLAIN (ANALYZE, BUFFERS) " + long_sql, *args
                    )
                    (directory / "explain-steady-wm-equals-last.txt").write_text(
                        "\n".join(r[0] for r in long_plan) + "\n"
                    )
                    long_json = await db.fetchval(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + long_sql, *args
                    )
                    (directory / "explain-steady-wm-equals-last.json").write_text(
                        json.dumps(json.loads(long_json), indent=2) + "\n"
                    )
                    chunk_names = {
                        r["chunk_name"]
                        for r in await db.fetch(
                            "SELECT chunk_name FROM timescaledb_information.chunks "
                            "WHERE hypertable_schema=$1 "
                            "AND hypertable_name='market_features_1m'",
                            schema,
                        )
                    }
                    scans = []

                    def walk(node):
                        if node.get("Relation Name") in chunk_names and node[
                            "Node Type"
                        ] in (
                            "Bitmap Heap Scan",
                            "Index Scan",
                            "Index Only Scan",
                            "Seq Scan",
                        ):
                            scans.append(node)
                        for child in node.get("Plans", []):
                            walk(child)

                    walk(json.loads(plan_json)[0]["Plan"])
                    assert not any("time_bucket" in n.get("Filter", "") for n in scans)
                    raw_returned = sum(
                        n["Actual Rows"] * n["Actual Loops"] for n in scans
                    )
                    raw_removed = sum(
                        n.get("Rows Removed by Filter", 0) * n["Actual Loops"]
                        for n in scans
                    )
                    # Independently enumerate input minutes outside the complete
                    # materialized middle hours; no future minute may be read.
                    expected_raw = 0
                    for row in rows:
                        t = row["time"]
                        if t == args[1]:
                            expected_raw += 1
                            continue
                        inner = 0
                        for w in WINDOWS_ALL:
                            left = stamp - timedelta(minutes=w - 1)
                            right = stamp - timedelta(minutes=inner - 1)
                            if left <= t < right:
                                if w <= 360:
                                    expected_raw += 1
                                else:
                                    first = (left + timedelta(minutes=59)).replace(
                                        minute=0
                                    )
                                    last = max(
                                        first,
                                        min(
                                            right.replace(minute=0),
                                            args[2].replace(minute=0),
                                            T,
                                        ),
                                    )
                                    expected_raw += not (first <= t < last)
                                break
                            inner = w
                    assert raw_returned == expected_raw
                    assert raw_removed == 0
                    (directory / "steady-raw-count.json").write_text(
                        json.dumps(
                            {
                                "raw_returned": raw_returned,
                                "raw_removed": raw_removed,
                                "expected_edge_rows": expected_raw,
                                "scan_nodes": len(scans),
                            },
                            indent=2,
                        )
                        + "\n"
                    )

            for offset in (0, 1, 59, 60):
                stamp = T + timedelta(minutes=offset)
                for delay in (
                    timedelta(minutes=60, microseconds=-1),
                    timedelta(minutes=60),
                    timedelta(minutes=60, microseconds=1),
                    timedelta(hours=2),
                ):
                    now = stamp + delay
                    for windows in ((15,), (4320,), (1440, 4320), WINDOWS_ALL):
                        result = await snapshot(db, stamp, now, windows)
                        for value in result:
                            key = (value.symbol, stamp, now, windows)
                            if key not in references:
                                history = [
                                    r for r in rows if r["symbol"] == value.symbol
                                ]
                                references[key] = rolling(
                                    history, windows, stamp, stamp, now
                                )[0].model_dump(exclude_unset=True)
                            # Exact funding percentile is rolling-only.
                            actual = value.model_dump(exclude_unset=True)
                            expected = references[key]
                            expected = {k: expected[k] for k in actual}
                            equivalent(actual, expected)
                            if value.symbol == "ZERO":
                                for w in windows:
                                    key = f"bid_depth_10bps_change_pct_{WINDOWS[w]}"
                                    assert actual[key + "_status"] == "LOW_BASE"
                                    assert actual[key] is None
        # One older materialized minute changes from usable to invalid. Raw
        # fallback does not re-read data below its materialization watermark.
        before = {r.symbol: r for r in await snapshot(db, T, T + timedelta(hours=2))}
        old = next(
            r
            for r in rows
            if r["symbol"] == "FULL" and r["time"] == T - timedelta(minutes=1000)
        )
        await db.execute(
            "UPDATE market_features_1m SET volume_usd=9999,trade_status='PARTIAL' "
            "WHERE symbol='FULL' AND time=$1",
            old["time"],
        )
        old.update(volume_usd=9999, trade_status="PARTIAL")
        stale = {r.symbol: r for r in await snapshot(db, T, T + timedelta(hours=2))}
        assert stale["FULL"].volume_usd_24h == before["FULL"].volume_usd_24h
        assert stale["FULL"].trade_valid_minutes_24h == 1440
        await db.execute(
            "CALL refresh_continuous_aggregate("
            "'market_features_status_1h',$1::timestamptz,$2::timestamptz)",
            old["time"].replace(minute=0),
            old["time"].replace(minute=0) + timedelta(hours=1),
        )
        revised = {r.symbol: r for r in await snapshot(db, T, T + timedelta(hours=2))}
        assert revised["FULL"].trade_valid_minutes_24h == 1439
        assert revised["FULL"].trade_status_24h == "INCOMPLETE"
        assert revised["FULL"].volume_usd_24h is None
        history = [r for r in rows if r["symbol"] == "FULL"]
        reference = rolling(history, WINDOWS_ALL, T, T, T + timedelta(hours=2))[0]
        actual = revised["FULL"].model_dump(exclude_unset=True)
        equivalent(actual, {k: reference.model_dump()[k] for k in actual})
        await db.execute(Path("scripts/rollback_feature_status_1h.sql").read_text())
        assert (
            await db.fetchval(
                "SELECT to_regclass($1)", f"{schema}.market_features_status_1h"
            )
            is None
        )
        await db.execute(
            "CREATE VIEW market_features_status_1h AS SELECT now() AS bucket"
        )
        with pytest.raises(
            asyncpg.InvalidTextRepresentationError, match="Expected one"
        ):
            await db.fetchval(WATERMARK_QUERY)
        await db.execute("DROP VIEW market_features_status_1h")
        await db.execute(migration)
    finally:
        await db.execute("SET search_path TO public")
        await db.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await db.close()


async def test_timescaledb_2172_watermark_contract():
    db = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    try:
        version = await db.fetchval(
            "SELECT extversion FROM pg_extension WHERE extname='timescaledb'"
        )
        assert version == "2.17.2", (
            "Revalidate internal watermark API on Timescale upgrade"
        )
        for signature, result in (
            ("_timescaledb_functions.cagg_watermark(integer)", "bigint"),
            ("_timescaledb_functions.to_timestamp(bigint)", "timestamp with time zone"),
        ):
            actual = await db.fetchval(
                "SELECT pg_get_function_result(to_regprocedure($1))", signature
            )
            assert actual == result, (
                f"Internal Timescale signature changed: {signature}"
            )
        count = await db.fetchval(
            "SELECT count(*) FROM _timescaledb_catalog.continuous_agg "
            "WHERE user_view_schema='public' "
            "AND user_view_name='market_features_status_1h'"
        )
        assert count == 1, "Expected the migrated continuous aggregate catalog entry"
        assert (
            await db.fetchval(
                "SELECT materialized_only "
                "FROM timescaledb_information.continuous_aggregates "
                "WHERE view_schema='public' AND view_name='market_features_status_1h'"
            )
            is True
        )
        # Python datetime cannot decode the minimum BC watermark. Execute the
        # actual contract but transfer only its textual representation.
        assert await db.fetchval("SELECT wm::text FROM (" + WATERMARK_QUERY + ") w")
    finally:
        await db.close()
