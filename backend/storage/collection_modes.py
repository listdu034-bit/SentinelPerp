"""Historical, minute-aligned collection intent, independent of source presence."""

from collections import defaultdict
from datetime import datetime, timedelta, timezone

QUERY = "SELECT symbol,mode,valid_from,valid_to,created_at,note FROM collection_modes"
MODES = ("full", "reference", "candles_only")


def index_by_symbol(intervals):
    indexed = defaultdict(list)
    for row in intervals:
        indexed[row["symbol"]].append(row)
    return dict(indexed)


def _rows(intervals, symbol):
    if isinstance(intervals, dict):
        return intervals.get(symbol, ())
    return intervals


def _covers(row, symbol, minute):
    return (
        row["symbol"] == symbol
        and row["valid_from"] <= minute
        and (row["valid_to"] is None or minute < row["valid_to"])
    )


def mode_at(intervals, symbol, minute):
    """Covering mode, or None when the minute is fully collected."""
    for row in _rows(intervals, symbol):
        if _covers(row, symbol, minute):
            return row["mode"]
    return None


def reference(intervals, symbol, minute):
    """Trades are off for every stored mode, including candles_only.

    The mode column is ignored on purpose. Trade shards that have not been
    restarted still treat any covering interval as trades-off.
    """
    return any(_covers(row, symbol, minute) for row in _rows(intervals, symbol))


def candles_only(intervals, symbol, minute):
    return any(
        _covers(row, symbol, minute) and row.get("mode") == "candles_only"
        for row in _rows(intervals, symbol)
    )


def active_symbols(intervals, now, mode=None, lead=timedelta(seconds=60)):
    """Intervals already open, or opening within ``lead`` (pre-unsubscribe).

    A symbol resumes at ``valid_to``. The lead does not end the interval early.
    """
    if isinstance(intervals, dict):
        intervals = [row for rows in intervals.values() for row in rows]
    horizon = now + lead
    return [
        row
        for row in intervals
        if row["valid_from"] <= horizon
        and (row["valid_to"] is None or now < row["valid_to"])
        and (mode is None or row.get("mode") == mode)
    ]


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
    if mode not in MODES:
        raise ValueError(f"unknown collection mode: {mode}")
    now = now or datetime.now(timezone.utc)
    effective = effective_minute(now)
    async with db.transaction():
        # Serialize even when no row exists yet, including concurrent first PUTs.
        await db.execute("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", symbol)
        rows = await db.fetch(
            QUERY + " WHERE symbol=$1 ORDER BY valid_from FOR UPDATE", symbol
        )
        opened = next((r for r in rows if r["valid_to"] is None), None)
        current = opened["mode"] if opened is not None else "full"
        # Idempotence follows the requested (possibly pending) state.
        if current == mode:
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
        if opened is not None:
            await db.execute(
                "UPDATE collection_modes SET valid_to=$2 WHERE symbol=$1 "
                "AND valid_to IS NULL",
                symbol,
                effective,
            )
        if mode != "full":
            await db.execute(
                "INSERT INTO collection_modes(symbol,mode,valid_from,note) "
                "VALUES($1,$2,$3,$4)",
                symbol,
                mode,
                effective,
                note,
            )
    return dict(symbol=symbol, mode=mode, effective_minute=effective, changed=True)
