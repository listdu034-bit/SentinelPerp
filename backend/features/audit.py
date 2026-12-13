"""Manual, sequential, read-only final-row audit. Never discovers instruments."""

import argparse
import asyncio
import json
import math
import os
import random
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import monotonic

import asyncpg

from backend.features.calculator import MarketFeatureCalculator
from backend.features.invalidation import FEATURE_FINAL_DELAY
from backend.features.models import MarketFeature1Min

REL_TOL = 1e-9
ABS_TOL = 1e-8
RAW_WINDOW = timedelta(days=7, hours=-1)


def differences(stored, fresh):
    """NULL, zero, strings and booleans retain their independent meanings."""
    result = {}
    for column in MarketFeature1Min.model_fields:
        if column == "revision_count":
            continue
        left, right = stored[column], fresh[column]
        if left is None or right is None:
            equal = left is right
        elif isinstance(left, float) or isinstance(right, float):
            # Exact zero never equals a nonzero value through tolerance.
            equal = left == right or (
                left != 0
                and right != 0
                and math.isclose(left, right, rel_tol=REL_TOL, abs_tol=ABS_TOL)
            )
        else:
            equal = left == right
        if not equal:
            result[column] = {"stored": left, "recomputed": right}
    return result


def audit_window(since, until, now):
    until = until or now - timedelta(minutes=30)
    since = since or until - timedelta(hours=24)
    # Full UTC day is needed for CVD, plus 9h for funding and 59m for candles.
    floor = now - RAW_WINDOW
    effective = max(since, floor, now - timedelta(days=7) + timedelta(hours=9))
    while effective.replace(hour=0, minute=0, second=0, microsecond=0) < (
        now - timedelta(days=7)
    ):
        effective = effective.replace(hour=0, minute=0, second=0, microsecond=0)
        effective += timedelta(days=1)
    return effective, until


class Queries:
    """SQL await time, including transport and excluding formulas."""

    def __init__(self, db):
        self.db = db
        self.count = 0
        self.seconds = 0.0

    async def call(self, method, *args):
        started = monotonic()
        self.count += 1
        try:
            return await getattr(self.db, method)(*args)
        finally:
            self.seconds += monotonic() - started

    async def fetch(self, *args):
        return await self.call("fetch", *args)

    async def fetchrow(self, *args):
        return await self.call("fetchrow", *args)

    async def fetchval(self, *args):
        return await self.call("fetchval", *args)


PENDING = (
    "CASE WHEN NOT f.is_final THEN 'not_final' "
    "WHEN EXISTS (SELECT 1 FROM feature_invalidations i WHERE i.symbol=f.symbol "
    "AND f.time BETWEEN i.first_minute AND i.last_minute) "
    "OR EXISTS (SELECT 1 FROM feature_invalidations_recent i "
    "WHERE i.symbol=f.symbol AND f.time BETWEEN i.first_minute AND i.last_minute) "
    "THEN 'feature_pending' "
    "WHEN EXISTS (SELECT 1 FROM basis_feature_invalidations b "
    "WHERE b.symbol=f.symbol AND b.time=f.time) THEN 'basis_pending' "
    "WHEN EXISTS (SELECT 1 FROM liquidation_feature_invalidations l "
    "WHERE l.symbol=f.symbol AND l.time=f.time) THEN 'liquidation_pending' END"
)

KEY_QUERY = (
    "SELECT f.*," + PENDING + " AS skip_reason "
    "FROM market_features_1m f WHERE time=$1 AND symbol=$2"
)


def sample_keys(symbols, since, until, seed, max_draws):
    """Seeded symbol/hour strata without a database or window-sized allocation."""
    symbols = sorted(set(symbols))
    start = since.replace(second=0, microsecond=0)
    if start < since:
        start += timedelta(minutes=1)
    stop = until.replace(second=0, microsecond=0)
    if stop < until:
        stop += timedelta(minutes=1)
    if not symbols or start >= stop:
        return
    hour = start.replace(minute=0)
    hours = math.ceil((stop - hour).total_seconds() / 3600)
    strata = len(symbols) * hours
    total = len(symbols) * int((stop - start).total_seconds() / 60)
    rng, seen = random.Random(seed), set()
    while len(seen) < min(total, max_draws):
        # Lazy Fisher-Yates permutation: O(draws) storage, no full strata list.
        swaps = {}
        for remaining in range(strata, 0, -1):
            slot = rng.randrange(remaining)
            index = swaps.get(slot, slot)
            swaps[slot] = swaps.get(remaining - 1, remaining - 1)
            symbol = symbols[index // hours]
            base = hour + timedelta(hours=index % hours)
            first, last = max(start, base), min(stop, base + timedelta(hours=1))
            available = [
                first + timedelta(minutes=i)
                for i in range(int((last - first).total_seconds() / 60))
                if (symbol, first + timedelta(minutes=i)) not in seen
            ]
            if not available:
                continue
            minute = rng.choice(available)
            seen.add((symbol, minute))
            yield {"symbol": symbol, "time": minute}
            if len(seen) >= min(total, max_draws):
                return


# Mirror source query dependency windows, including UTC-day CVD and lookbacks.
SOURCES = {
    "trades": ("trades", "minute", "time < $3"),
    "candles": ("candles", "candles", "time < $3 AND interval='1m'"),
    "book": (
        "orderbook_snapshots",
        "book",
        "time < $3 AND (time >= $3-interval '1 minute' OR book_timestamp IS NULL)",
    ),
    "oi": ("open_interest", "oi", "time < $3"),
    "funding": ("funding_rates", "funding", "time < $3"),
    "liquidations": ("liquidations", "minute", "time < $3"),
    "long_short": (
        "long_short_ratios",
        "long_short",
        "time <= $3 AND time > $2 AND receipt_timestamp <= $3 "
        "AND period='5m' AND metric IN ('all_accounts','top_accounts','top_positions')",
    ),
    "mark_index": ("mark_index_candles", "minute", "time=$2"),
    "quality_logs": ("quality_logs", "minute", "time < $3 AND severity='error'"),
}

# Only associate evidence with fields that can actually depend on that source.
DEPENDENCIES = {
    "trades": {
        "volume_usd",
        "buy_volume_usd",
        "sell_volume_usd",
        "delta_usd",
        "cvd",
        "cvd_status",
        "trade_count",
        "buy_sell_ratio",
        "avg_trade_size_usd",
        "trade_status",
        "coverage",
        "quality",
        "source_flags",
        "age_seconds",
        "liquidation_intensity",
    },
    "book": {
        "bid_depth_10bps_usd",
        "ask_depth_10bps_usd",
        "obi_10bps",
        "obi_10bps_status",
        "bid_depth_10",
        "ask_depth_10",
        "obi",
        "spread_bps",
        "book_status",
        "book_time",
        "coverage",
        "quality",
        "source_flags",
        "age_seconds",
    },
    "long_short": {
        prefix + suffix
        for prefix in ("account_ls", "top_account_ls", "top_position_ls")
        for suffix in ("_ratio", "_status", "_time")
    },
    "mark_index": {"mark_close", "index_close", "basis_mark_index_bps", "basis_status"},
    "quality_logs": {"quality"},
    "oi": {
        "oi",
        "oi_usd",
        "oi_delta",
        "oi_change_pct",
        "oi_volume_ratio",
        "oi_status",
        "oi_time",
        "coverage",
        "quality",
        "source_flags",
        "age_seconds",
    },
    "funding": {
        "funding_rate",
        "funding_trend",
        "funding_status",
        "funding_time",
        "coverage",
        "quality",
        "source_flags",
        "age_seconds",
    },
    "liquidations": {
        "long_liq_usd",
        "short_liq_usd",
        "liq_count",
        "liq_imbalance",
        "liquidation_intensity",
        "liquidation_long_short_ratio",
        "liq_status",
        "source_flags",
        "age_seconds",
    },
    "candles": {
        "price_open",
        "price_high",
        "price_low",
        "price_close",
        "volume",
        "price_change_pct",
        "volatility",
        "amplitude_pct",
        "oi_usd",
        "oi_volume_ratio",
        "trade_status",
        "coverage",
        "quality",
        "source_flags",
        "age_seconds",
    },
}


async def evidence(db, symbol, minute, commits, columns, timeout):
    end = minute + timedelta(minutes=1)
    cutoff = end + FEATURE_FINAL_DELAY
    lower = {
        "day": minute.replace(hour=0, minute=0),
        "candles": minute - timedelta(minutes=59),
        "book": end - timedelta(minutes=2),
        "oi": minute - timedelta(minutes=5),
        "funding": end - timedelta(hours=9),
        "long_short": end - timedelta(minutes=30),
        "minute": minute,
    }
    result = {}
    for name, (table, window, condition) in SOURCES.items():
        needed = set(columns)
        if name != "quality_logs" and "coverage" not in columns:
            needed.discard("quality")
        if not (needed & DEPENDENCIES[name]):
            continue
        if name == "trades" and "cvd" in columns:
            window = "day"
        commit = "pg_xact_commit_timestamp(xmin)" if commits else "NULL::timestamptz"
        receipt = "NULL::timestamptz" if name == "quality_logs" else "receipt_timestamp"
        predicate = (
            f"symbol=$1 AND time >= $2 AND {condition} AND time <= $3 "
            f"AND ({receipt} > $4 OR {commit} > $4)"
        )
        args = (symbol, lower[window], end, cutoff)
        try:
            # Nested transaction is a savepoint: cancellation must not poison
            # the row snapshot or discard another source's evidence.
            async with db.db.transaction():
                await db.fetchval(
                    "SELECT set_config('statement_timeout',$1,true)",
                    f"{max(1, int(timeout * 1000))}ms",
                )
                row = await db.fetchrow(
                    "SELECT count(*) AS late_count,min(time) AS first_source_time,"
                    "max(time) AS last_source_time,"
                    + f"max({receipt}) AS latest_receipt "
                    f"FROM {table} WHERE {predicate}",
                    *args,
                )
                if row["late_count"]:
                    examples = await db.fetch(
                        "SELECT time,received,committed,to_jsonb(x) AS source_row "
                        "FROM (SELECT t.*,"
                        + receipt
                        + " AS received,"
                        + commit
                        + f" AS committed FROM {table} t WHERE {predicate} "
                        "ORDER BY time LIMIT 5) x",
                        *args,
                    )
                    result[name] = {
                        **dict(row),
                        "window": window,
                        "latest_commit": max(
                            (r["committed"] for r in examples if r["committed"]),
                            default=None,
                        ),
                        "examples": [
                            {
                                **dict(r),
                                "source_row": json.loads(r["source_row"])
                                if isinstance(r["source_row"], str)
                                else r["source_row"],
                            }
                            for r in examples
                        ],
                    }
                # Restore the row's timeout on successful RELEASE too.
                await db.fetchval(
                    "SELECT set_config('statement_timeout',$1,true)",
                    f"{max(1, int(timeout * 1000))}ms",
                )
        except asyncpg.QueryCanceledError:
            result[name] = {"evidence_timeout": True, "window": window}
    return result


async def run_audit(
    connection,
    contract_sizes,
    *,
    since=None,
    until=None,
    sample=100,
    seed=0,
    symbols=None,
    max_seconds=60,
    pause=0.05,
    statement_timeout=2,
    now=None,
):
    """One caller-supplied connection; never writes, even for progress/evidence."""
    if sample < 1 or sample > 10000 or max_seconds <= 0 or pause < 0:
        raise ValueError("sample must be 1..10000, budget positive, pause nonnegative")
    if statement_timeout <= 0:
        raise ValueError("statement_timeout must be positive")
    now = now or datetime.now(timezone.utc)
    requested_since, requested_until = since, until
    since, until = audit_window(since, until, now)
    report = dict(
        requested_since=requested_since,
        requested_until=requested_until,
        retention_floor=now - RAW_WINDOW,
        cause_evidence="late-source candidates after scheduled C+6m, not causal proof",
        since=since,
        until=until,
        seed=seed,
        requested_sample=sample,
        checked=0,
        identical=0,
        different=0,
        skips={},
        columns={},
        differences=[],
        causes={},
        stopped="complete",
        float_relative_tolerance=REL_TOL,
        float_absolute_tolerance=ABS_TOL,
        ignored_columns={
            "revision_count": "recompute write counter, not a source value"
        },
        insert_evidence="unavailable",
        queries_per_row=[],
    )
    started = monotonic()
    db = Queries(connection)
    skips, causes = Counter(), Counter()
    calculator = MarketFeatureCalculator(None)

    async def setup():
        await db.fetchval(
            "SELECT set_config('statement_timeout',$1,true)",
            f"{max(1, int(statement_timeout * 1000))}ms",
        )

    try:
        async with asyncio.timeout(max_seconds):
            async with connection.transaction(
                isolation="repeatable_read", readonly=True
            ):
                await setup()
                commits = await db.fetchval("SHOW track_commit_timestamp") == "on"
                report["insert_evidence"] = (
                    "xmin commit timestamp when retained; receipt otherwise"
                    if commits
                    else "receipt only; insertion times not persisted"
                )
            report["sample_keys"] = []
            report["draw_limit"] = min(200000, sample * 20)
            selection_started = monotonic()
            candidates = sample_keys(
                symbols if symbols is not None else contract_sizes,
                since,
                until,
                seed,
                report["draw_limit"],
            )
            report["selection_seconds"] = monotonic() - selection_started
            for _ in range(report["draw_limit"]):
                selected_at = monotonic()
                key = next(candidates, None)
                report["selection_seconds"] += monotonic() - selected_at
                if key is None:
                    break
                report["sample_keys"].append(key)
                symbol, minute = key["symbol"], key["time"]
                if symbol not in contract_sizes:
                    skips["missing_contract_size"] += 1
                    continue
                before = db.count
                try:
                    async with connection.transaction(
                        isolation="repeatable_read",
                        readonly=True,
                    ):
                        await setup()
                        stored = await db.fetchrow(KEY_QUERY, minute, symbol)
                        if not stored or stored["skip_reason"]:
                            skips[
                                (stored or {}).get("skip_reason") or "row_absent"
                            ] += 1
                            continue
                        ready = await db.fetchval(
                            "SELECT ready_from FROM cvd_rollup_ready WHERE singleton"
                        )
                        fresh = await calculator.read_feature(
                            db,
                            symbol,
                            minute,
                            contract_sizes[symbol],
                            ready,
                        )
                        fresh.is_final = minute + timedelta(minutes=1) <= (
                            now - FEATURE_FINAL_DELAY
                        )
                        delta = differences(dict(stored), fresh.model_dump())
                        proof = (
                            await evidence(
                                db, symbol, minute, commits, delta, statement_timeout
                            )
                            if delta
                            else {}
                        )
                except asyncpg.QueryCanceledError:
                    skips["row_timeout"] += 1
                    continue
                # Only completed transactions contribute to checked/column totals.
                report["checked"] += 1
                report["queries_per_row"].append(db.count - before)
                if delta:
                    report["different"] += 1
                    row_causes = set()
                    for column, values in delta.items():
                        related = {
                            k: v for k, v in proof.items() if column in DEPENDENCIES[k]
                        }
                        # quality = coverage * anomaly multiplier. With unchanged
                        # coverage only the anomaly input can explain a change.
                        if column == "quality" and "coverage" not in delta:
                            related = {
                                k: v for k, v in related.items() if k == "quality_logs"
                            }
                        labels = sorted(
                            k
                            for k, v in related.items()
                            if not v.get("evidence_timeout")
                        ) or ["unknown"]
                        row_causes.update(labels)
                        item = dict(
                            symbol=symbol,
                            minute=minute,
                            **values,
                            causes=labels,
                            evidence=related,
                        )
                        column_report = report["columns"].setdefault(
                            column,
                            {"count": 0, "examples": []},
                        )
                        column_report["count"] += 1
                        if len(column_report["examples"]) < 5:
                            column_report["examples"].append(item)
                        delta[column] = item
                    causes.update(row_causes)
                    report["differences"].append(
                        dict(
                            symbol=symbol,
                            minute=minute,
                            columns=delta,
                        )
                    )
                else:
                    report["identical"] += 1
                if report["checked"] >= sample:
                    break
                if pause:
                    await asyncio.sleep(pause)
    except TimeoutError:
        report["stopped"] = "max_seconds"
    report["sampled"] = len(report.get("sample_keys", []))
    report.update(
        skips=dict(skips),
        causes=dict(causes),
        wall_seconds=monotonic() - started,
        db_seconds=db.seconds,
        queries=db.count,
        db_time_definition="SQL await time including transport; no transaction control",
    )
    return report


def timestamp(value):
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        raise argparse.ArgumentTypeError("timestamp must include timezone")
    return stamp.astimezone(timezone.utc)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--since", type=timestamp)
    parser.add_argument("--until", type=timestamp)
    parser.add_argument("--sample", type=int, default=100)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--symbols", help="comma-separated symbol IDs")
    parser.add_argument("--max-seconds", type=float, default=60)
    parser.add_argument("--pause", type=float, default=0.05)
    parser.add_argument("--statement-timeout", type=float, default=2)
    parser.add_argument(
        "--contract-sizes",
        type=Path,
        required=True,
        help="offline JSON object: symbol to positive contract size",
    )
    parser.add_argument("--output", type=Path, help="JSON file; otherwise stdout")
    args = parser.parse_args()
    sizes = json.loads(args.contract_sizes.read_text())
    if not isinstance(sizes, dict) or any(
        not math.isfinite(float(v)) or float(v) <= 0 for v in sizes.values()
    ):
        parser.error("contract sizes must be a JSON object of positive finite values")
    # Explicit DSN only: do not load application .env or start any runtime/client.
    dsn = os.environ.get("AUDIT_DATABASE_URL")
    if not dsn:
        parser.error("set AUDIT_DATABASE_URL explicitly (prefer a SELECT-only role)")
    db = await asyncpg.connect(
        dsn,
        server_settings={
            "default_transaction_read_only": "on",
            "application_name": "final_row_audit",
        },
        timeout=min(10, args.max_seconds),
    )
    try:
        report = await run_audit(
            db,
            sizes,
            since=args.since,
            until=args.until,
            sample=args.sample,
            seed=args.seed,
            symbols=args.symbols.split(",") if args.symbols else None,
            max_seconds=args.max_seconds,
            pause=args.pause,
            statement_timeout=args.statement_timeout,
        )
    finally:
        await db.close()
    payload = json.dumps(report, default=str, indent=2, allow_nan=False)
    if args.output:
        args.output.write_text(payload + "\n")
    else:
        print(payload)
    import sys

    print(
        f"checked={report['checked']} identical={report['identical']} "
        f"different={report['different']} stopped={report['stopped']} "
        f"db_seconds={report['db_seconds']:.3f} skips={report['skips']}",
        file=sys.stderr,
    )


if __name__ == "__main__":
    asyncio.run(main())
