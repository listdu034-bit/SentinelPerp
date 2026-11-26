"""Historical, minute-aligned collection intent, independent of source presence."""

from collections import defaultdict
from datetime import datetime, timedelta, timezone

QUERY = "SELECT symbol,mode,valid_from,valid_to,created_at,note FROM collection_modes"


def index_by_symbol(intervals):
    indexed = defaultdict(list)
    for row in intervals:
        indexed[row["symbol"]].append(row)
    return dict(indexed)


def reference(intervals, symbol, minute):
    if isinstance(intervals, dict):
        intervals = intervals.get(symbol, ())
    return any(
        row["symbol"] == symbol
        and row["valid_from"] <= minute
        and (row["valid_to"] is None or minute < row["valid_to"])
        for row in intervals
    )


def incomplete_day(intervals, symbol, minute):
    day = minute.astimezone(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    return any(
        row["symbol"] == symbol
        and row["valid_from"] <= minute
        and (row["valid_to"] is None or row["valid_to"] > day)
        for row in intervals
    )


def reference_floors(intervals, symbols, end):
    result = {}
    for row in intervals:
        symbol, start = row["symbol"], row["valid_from"]
        if symbol in symbols and start < end:
            result[symbol] = min(result.get(symbol, start), start)
    return result


def effective_minute(now):
    return now.astimezone(timezone.utc).replace(second=0, microsecond=0) + timedelta(
        minutes=3
    )


async def switch(db, symbol, mode, note, now=None):
    now = now or datetime.now(timezone.utc)
    effective = effective_minute(now)
    async with db.transaction():
        # Serialize even when no row exists yet, including concurrent first PUTs.
        await db.execute("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", symbol)
        rows = await db.fetch(
            QUERY + " WHERE symbol=$1 ORDER BY valid_from FOR UPDATE", symbol
        )
        opened = next((r for r in rows if r["valid_to"] is None), None)
        # Idempotence follows the requested (possibly pending) state.
        if (opened is not None) == (mode == "reference"):
            return dict(
                symbol=symbol,
                mode=mode,
                effective_minute=opened["valid_from"]
                if opened
                else (rows[-1]["valid_to"] if rows else now),
                changed=False,
            )
        # Opposite pending changes cannot be safely cancelled after pre-unsubscribe.
        if any(
            r["valid_from"] > now or (r["valid_to"] and r["valid_to"] > now)
            for r in rows
        ):
            raise ValueError("已有待生效切换，请等待生效后重试")
        if mode == "reference":
            await db.execute(
                "INSERT INTO collection_modes(symbol,mode,valid_from,note) "
                "VALUES($1,'reference',$2,$3)",
                symbol,
                effective,
                note,
            )
        else:
            await db.execute(
                "UPDATE collection_modes SET valid_to=$2 WHERE symbol=$1 "
                "AND valid_to IS NULL",
                symbol,
                effective,
            )
    return dict(symbol=symbol, mode=mode, effective_minute=effective, changed=True)
