"""Offline-source, guarded feature backfill; dry-run unless --apply is explicit."""

import argparse
import asyncio
import json
import math
import os
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import monotonic

import asyncpg

from backend.features.calculator import (
    BOOK_MAX_AGE_SECONDS,
    basis_features,
    book_band_features,
    read_book_source,
    source_status,
)

COLUMNS = {
    "basis": ("mark_close", "index_close", "basis_mark_index_bps", "basis_status"),
    "obi": (
        "bid_depth_10bps_usd",
        "ask_depth_10bps_usd",
        "obi_10bps",
        "obi_10bps_status",
    ),
}
OBI_START = datetime(2026, 11, 8, 12, 33, tzinfo=timezone.utc)
OBI_END = datetime(2026, 11, 8, 15, 15, tzinfo=timezone.utc)
MAX_RETRIES = 3  # Initial attempt plus at most three lock-timeout retries.
BASIS_BATCH_QUERY = (
    "SELECT c.time,c.symbol,c.source,c.close,EXISTS("
    "SELECT 1 FROM mark_index_candle_revisions r WHERE r.time=c.time "
    "AND r.symbol=c.symbol AND r.source=c.source) AS revised "
    "FROM mark_index_candles c WHERE c.time >= $1 AND c.time < $2 "
    "AND c.source IN ('mark','index')"
)


def validate(
    feature, start, end, batch_minutes, sleep_seconds, *, apply=False, now=None
):
    for stamp in (start, end):
        if stamp.tzinfo is None or stamp.utcoffset() is None:
            raise ValueError("start/end must include a timezone")
        if stamp.astimezone(timezone.utc).second or stamp.microsecond:
            raise ValueError("start/end must be minute-aligned")
    if feature not in COLUMNS or start >= end:
        raise ValueError("feature must be basis/obi and start must precede end")
    if batch_minutes < 1 or not math.isfinite(sleep_seconds) or sleep_seconds < 0:
        raise ValueError("positive batch minutes and finite nonnegative sleep required")
    if feature == "obi":
        if start < OBI_START:
            raise ValueError("obi requires start >= 2026-11-08 12:33 UTC")
        if apply and end > OBI_END:
            raise ValueError("obi --apply is restricted to 2026-11-08 12:33–15:15 UTC")
        if not apply and end > (now or datetime.now(timezone.utc)):
            raise ValueError("obi dry run requires end <= now")


async def basis_batch_sources(db, start, end):
    sources = {}
    for row in await db.fetch(BASIS_BATCH_QUERY, start, end):
        sources.setdefault((row["time"], row["symbol"]), {})[row["source"]] = dict(row)
    return sources


async def batch(db, feature, start, end, *, apply=False, contract_sizes=None):
    """READ COMMITTED permits a live winner to satisfy the guarded UPDATE first."""
    columns = COLUMNS[feature]
    status_column = columns[-1]
    stats = dict(
        rows_read=0,
        null_status_rows=0,
        identical=0,
        different=0,
        differing_keys=[],
        statuses={},
        rows_updated=0,
    )
    distribution = Counter()
    async with db.transaction(isolation="read_committed", readonly=not apply):
        await db.execute("SET LOCAL lock_timeout='2s'")
        rows = await db.fetch(
            f"SELECT time,symbol,{','.join(columns)} FROM market_features_1m "
            "WHERE time >= $1 AND time < $2 ORDER BY time,symbol",
            start,
            end,
        )
        sources = (
            await basis_batch_sources(db, start, end) if feature == "basis" else {}
        )
        for row in rows:
            stats["rows_read"] += 1
            key = (row["time"], row["symbol"])
            if feature == "basis":
                values = basis_features(sources.get(key, {}))
            else:
                size = (contract_sizes or {}).get(row["symbol"])
                if size is None or not math.isfinite(size) or size <= 0:
                    raise ValueError("Missing positive offline contract size")
                book = await read_book_source(db, row["symbol"], row["time"])
                status, _ = source_status(
                    book,
                    row["time"] + timedelta(minutes=1),
                    BOOK_MAX_AGE_SECONDS,
                    "book_timestamp",
                )
                values = book_band_features(book, status, size)
            if row[status_column] is not None:
                same = all(row[column] == values[column] for column in columns)
                stats["identical" if same else "different"] += 1
                if not same and len(stats["differing_keys"]) < 10:
                    stats["differing_keys"].append(
                        dict(time=row["time"].isoformat(), symbol=row["symbol"])
                    )
                continue
            stats["null_status_rows"] += 1
            distribution[values[status_column]] += 1
            if apply:
                assignments = ",".join(
                    f"{column}=${i + 3}" for i, column in enumerate(columns)
                )
                result = await db.execute(
                    f"UPDATE market_features_1m SET {assignments},"
                    "revision_count=revision_count+1 WHERE time=$1 AND symbol=$2 "
                    f"AND {status_column} IS NULL",
                    *key,
                    *(values[column] for column in columns),
                )
                stats["rows_updated"] += int(result.split()[-1])
    stats["statuses"] = dict(distribution)
    return stats


async def backfill(
    db,
    feature,
    start,
    end,
    *,
    apply=False,
    batch_minutes=60,
    sleep_seconds=1,
    contract_sizes=None,
    emit=print,
):
    validate(feature, start, end, batch_minutes, sleep_seconds, apply=apply)
    started = monotonic()
    summary = dict(
        feature=feature,
        apply=apply,
        rows_read=0,
        null_status_rows=0,
        identical=0,
        different=0,
        differing_keys=[],
        statuses={},
        rows_updated=0,
    )
    cursor = start.astimezone(timezone.utc)
    end = end.astimezone(timezone.utc)
    distribution = Counter()
    while cursor < end:
        stop = min(end, cursor + timedelta(minutes=batch_minutes))
        for attempt in range(MAX_RETRIES + 1):
            try:
                result = await batch(
                    db,
                    feature,
                    cursor,
                    stop,
                    apply=apply,
                    contract_sizes=contract_sizes,
                )
                break
            except asyncpg.LockNotAvailableError:
                emit(
                    json.dumps(
                        dict(
                            event="lock_timeout",
                            start=cursor.isoformat(),
                            end=stop.isoformat(),
                            attempt=attempt + 1,
                        )
                    )
                )
                if attempt == MAX_RETRIES:
                    raise
                await asyncio.sleep(sleep_seconds)
        for name in (
            "rows_read",
            "null_status_rows",
            "identical",
            "different",
            "rows_updated",
        ):
            summary[name] += result[name]
        distribution.update(result["statuses"])
        summary["differing_keys"].extend(
            result["differing_keys"][: 10 - len(summary["differing_keys"])]
        )
        emit(
            json.dumps(
                dict(
                    event="batch",
                    start=cursor.isoformat(),
                    end=stop.isoformat(),
                    **{k: v for k, v in result.items() if k != "differing_keys"},
                    elapsed_seconds=monotonic() - started,
                )
            ),
            flush=True,
        )
        cursor = stop
        if cursor < end:
            await asyncio.sleep(sleep_seconds)
    summary["statuses"] = dict(distribution)
    summary["elapsed_seconds"] = monotonic() - started
    emit(json.dumps(dict(event="total", **summary)), flush=True)
    return summary


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--feature", choices=COLUMNS, required=True)
    parser.add_argument("--start", type=datetime.fromisoformat, required=True)
    parser.add_argument("--end", type=datetime.fromisoformat, required=True)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--batch-minutes", type=int, default=60)
    parser.add_argument("--sleep-seconds", type=float, default=1)
    parser.add_argument(
        "--contract-sizes",
        type=Path,
        help="obi: offline runtime symbol/contractSize JSON",
    )
    args = parser.parse_args(argv)
    try:
        validate(
            args.feature,
            args.start,
            args.end,
            args.batch_minutes,
            args.sleep_seconds,
            apply=args.apply,
        )
        args.contract_sizes = (
            json.loads(args.contract_sizes.read_text()) if args.contract_sizes else {}
        )
        if args.feature == "obi":
            if not isinstance(args.contract_sizes, dict) or not args.contract_sizes:
                raise ValueError("obi requires --contract-sizes offline runtime JSON")
            try:
                args.contract_sizes = {
                    k: float(v) for k, v in args.contract_sizes.items()
                }
            except (ValueError, TypeError):
                raise ValueError(
                    "contract sizes must be positive finite numbers"
                ) from None
            if any(
                not math.isfinite(v) or v <= 0 for v in args.contract_sizes.values()
            ):
                raise ValueError("contract sizes must be positive and finite")
    except (ValueError, TypeError, OSError) as error:
        parser.error(str(error))
    return args


async def main(args):
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"],
        server_settings={"application_name": "backfill_basis_obi"},
    )
    try:
        await backfill(
            db,
            args.feature,
            args.start,
            args.end,
            apply=args.apply,
            batch_minutes=args.batch_minutes,
            sleep_seconds=args.sleep_seconds,
            contract_sizes=args.contract_sizes,
        )
    finally:
        await db.close()


if __name__ == "__main__":
    args = arguments()
    try:
        asyncio.run(main(args))
    except Exception as error:
        # Driver exceptions can contain DSNs; never print exception details.
        print(f"Backfill stopped: {type(error).__name__}", file=sys.stderr)
        raise SystemExit(1) from None
