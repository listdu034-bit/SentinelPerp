"""Synthetic book states through SQL calculation, persistence and read-only audit."""

import json
import os
import subprocess
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from test_basis_feature_integration import database
from test_obi_10bps_feature import FIELDS

from backend.features.audit import run_audit
from backend.features.calculator import MarketFeatureCalculator

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable DB required"
)
ROOT = Path(__file__).parents[1]


async def test_states_persist_unchanged_legacy_fields_and_audit_evidence():
    db = await database()
    symbol = "OBI" + uuid4().hex.upper() + "-USDT-SWAP"
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        hours=2
    )
    # Actual main formula, run on the very same rows, without copying its math.
    ns = {"__name__": "obi_legacy_calculator"}
    exec(
        compile(
            subprocess.check_output(
                ["git", "show", "ef59268:backend/features/models.py"],
                cwd=ROOT,
                text=True,
            ),
            "ef59268:models.py",
            "exec",
        ),
        ns,
    )
    source = subprocess.check_output(
        ["git", "show", "ef59268:backend/features/calculator.py"], cwd=ROOT, text=True
    ).replace("from backend.features.models import MarketFeature1Min", "")
    exec(compile(source, "ef59268:calculator.py", "exec"), ns)
    legacy = ns["MarketFeatureCalculator"](db.pool)
    calc = MarketFeatureCalculator(db.pool)
    states = [
        "MISSING",
        "STALE",
        "NO_BAND",
        "INVALID",
        "UNCOVERED",
        "ZERO",
        "VALID",
        "BID_ZERO",
        "ASK_ZERO",
        "EXHAUSTED",
    ]
    try:
        for offset, state in enumerate(states):
            stamp = minute + timedelta(minutes=offset)
            end = stamp + timedelta(minutes=1)
            if state != "MISSING":
                source = None if state == "NO_BAND" else "books:400"
                mid = None if state in ("NO_BAND", "INVALID") else Decimal(100)
                bid = (
                    None
                    if state in ("NO_BAND", "INVALID", "UNCOVERED")
                    else Decimal(100)
                )
                ask = None if state in ("NO_BAND", "INVALID") else Decimal(200)
                if state in ("ZERO", "BID_ZERO"):
                    bid = Decimal(0)
                if state in ("ZERO", "ASK_ZERO"):
                    ask = Decimal(0)
                # Late receipt is evidence, never a substitute for event time.
                await db.pool.execute(
                    "INSERT INTO orderbook_snapshots(time,symbol,receipt_timestamp,"
                    "book_timestamp,bids,asks,depth_source,mid,bid_qty_px_10bps,"
                    "ask_qty_px_10bps,bid_exhausted,ask_exhausted) "
                    "VALUES($1,$2,$3,$4,'[[99,2]]','[[101,3]]',$5,$6,$7,$8,$9,$9)",
                    end - timedelta(microseconds=1),
                    symbol,
                    datetime.now(timezone.utc),
                    end - timedelta(seconds=31 if state == "STALE" else 1),
                    source,
                    mid,
                    bid,
                    ask,
                    state == "EXHAUSTED",
                )
            actual = await calc.calculate(symbol, stamp, Decimal(".1"))
            async with db.pool.acquire() as conn:
                async with conn.transaction(isolation="repeatable_read"):
                    expected = await legacy.read_feature(
                        conn, symbol, stamp, Decimal(".1"), None
                    )
            # Finality is assigned by calculate(), outside pure read_feature().
            expected.is_final = actual.is_final
            expected_values = {
                k: v
                for k, v in expected.model_dump(exclude=FIELDS).items()
                if k in type(actual).model_fields
            }
            # Normal full minutes retain the legacy CVD meaning with no override.
            expected_values["cvd_status"] = None
            expected_values.update(
                top_position_ls_ratio=None,
                top_position_ls_status="MISSING",
                top_position_ls_time=None,
            )
            assert actual.model_dump(exclude=FIELDS) == expected_values
            want = "VALID" if state in ("BID_ZERO", "ASK_ZERO", "EXHAUSTED") else state
            assert actual.obi_10bps_status == want
            stored = dict(
                await db.pool.fetchrow(
                    "SELECT * FROM market_features_1m WHERE symbol=$1 AND time=$2",
                    symbol,
                    stamp,
                )
            )
            for key in FIELDS:
                assert stored[key] == getattr(actual, key)
            if want in ("MISSING", "STALE", "NO_BAND", "INVALID", "UNCOVERED"):
                assert (
                    actual.obi_10bps
                    is actual.bid_depth_10bps_usd
                    is actual.ask_depth_10bps_usd
                    is None
                )
            elif want == "ZERO":
                assert actual.bid_depth_10bps_usd == actual.ask_depth_10bps_usd == 0
                assert actual.obi_10bps is None
            else:
                assert actual.bid_depth_10bps_usd == float(bid * Decimal(".1"))
                assert actual.ask_depth_10bps_usd == float(ask * Decimal(".1"))
                assert actual.obi_10bps == float((bid - ask) / (bid + ask))
        target = minute + timedelta(minutes=6)
        await db.pool.execute(
            "UPDATE market_features_1m SET obi_10bps_status='INVALID' "
            "WHERE symbol=$1 AND time=$2",
            symbol,
            target,
        )
        async with db.pool.acquire() as conn:
            report = await run_audit(
                conn,
                {symbol: Decimal(".1")},
                since=target,
                until=target + timedelta(minutes=1),
                sample=1,
                pause=0,
            )
        assert report["checked"] == report["different"] == 1
        difference = report["columns"]["obi_10bps_status"]["examples"][0]
        assert difference["stored"] == "INVALID" and difference["recomputed"] == "VALID"
        assert difference["causes"] == ["book"]
        assert difference["evidence"]["book"]["late_count"] >= 1
        out = ROOT / "data/obi-10bps-feature"
        out.mkdir(parents=True, exist_ok=True)
        (out / "audit.json").write_text(json.dumps(report, default=str, indent=2))
    finally:
        for table in (
            "orderbook_snapshots",
            "market_features_1m",
            "feature_invalidations",
            "feature_invalidations_recent",
        ):
            await db.pool.execute(f"DELETE FROM {table} WHERE symbol=$1", symbol)
        await db.close()


async def test_existing_writer_can_commit_book_after_final_and_invalidate():
    from backend.storage.models import OrderBookSnapshot

    db = await database()
    symbol = "LATEOBI" + uuid4().hex.upper() + "-USDT-SWAP"
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        hours=2
    )
    end = minute + timedelta(minutes=1)
    calc = MarketFeatureCalculator(db.pool)
    try:
        first = await calc.calculate(symbol, minute, Decimal(".1"))
        assert first.is_final and first.obi_10bps_status == "MISSING"
        await db.store(
            OrderBookSnapshot(
                time=end - timedelta(microseconds=1),
                symbol=symbol,
                receipt_timestamp=end,
                book_timestamp=end - timedelta(seconds=1),
                bids=[(99, 2)],
                asks=[(101, 3)],
                depth_source="books:400",
                mid=100,
                bid_qty_px_10bps=100,
                ask_qty_px_10bps=200,
            )
        )
        # A committed final feature is not a barrier to a later raw-book commit.
        stored = await db.pool.fetchrow(
            "SELECT * FROM market_features_1m WHERE symbol=$1", symbol
        )
        assert stored["is_final"] and stored["obi_10bps_status"] == "MISSING"
        dirty = await db.pool.fetchrow(
            "SELECT * FROM feature_invalidations_recent WHERE symbol=$1", symbol
        )
        assert dirty["first_minute"] <= minute <= dirty["last_minute"]
        second = await calc.calculate(symbol, minute, Decimal(".1"))
        assert second.is_final and second.obi_10bps_status == "VALID"
    finally:
        for table in (
            "orderbook_snapshots",
            "market_features_1m",
            "feature_invalidations",
            "feature_invalidations_recent",
        ):
            await db.pool.execute(f"DELETE FROM {table} WHERE symbol=$1", symbol)
        await db.close()
