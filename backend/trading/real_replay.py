"""Compare a demo trade's bracket with stored real OKX minute candles."""

from datetime import timedelta
from decimal import Decimal

from backend.library.bracket import HOLD

MINUTE = timedelta(minutes=1)
TIME_EXIT_GRACE = timedelta(minutes=10)
FEES = Decimal("0.001")
TRADES = """
    SELECT id, symbol, side, opened_at, entry_px, tp_px, sl_px
    FROM trade_bot_trades
    WHERE exchange = 'okx' AND env = 'demo' AND opened_at > $1
        AND entry_px > 0 AND tp_px IS NOT NULL AND sl_px IS NOT NULL
        AND real_kind IS NULL
    ORDER BY updated_at, id LIMIT 20
"""
CANDLES = """
    SELECT time, high, low, close FROM candles
    WHERE exchange = 'OKX' AND interval = '1m' AND symbol = $1
        AND time >= $2 AND time <= $3
    ORDER BY time
"""


def _outcome(trade, candles, deadline, now):
    long = trade["side"] == "long"
    tp, sl = trade["tp_px"], trade["sl_px"]
    for candle in candles:
        if (long and candle["low"] <= sl) or (not long and candle["high"] >= sl):
            return "sl", sl, candle["time"]
        if (long and candle["high"] >= tp) or (not long and candle["low"] <= tp):
            return "tp", tp, candle["time"]
    if now >= deadline and candles:
        last = candles[-1]
        if (
            last["time"] == deadline.replace(second=0, microsecond=0)
            or now >= deadline + TIME_EXIT_GRACE
        ):
            return "time", last["close"], last["time"]
    return None, None, None


async def replay(db, now):
    for trade in await db.fetch(TRADES, now - timedelta(days=6)):
        opened = trade["opened_at"]
        first = opened.replace(second=0, microsecond=0) + MINUTE
        deadline = opened + timedelta(hours=HOLD)
        candles = await db.fetch(CANDLES, trade["symbol"], first, min(now, deadline))
        kind, price, at = _outcome(trade, candles, deadline, now)
        ret = None
        if kind is not None:
            direction = 1 if trade["side"] == "long" else -1
            entry = trade["entry_px"]
            ret = float(direction * (price - entry) / entry - FEES)
        # Rotate unresolved trades behind those that have waited longer for a check.
        await db.execute(
            """UPDATE trade_bot_trades SET real_kind = $2, real_px = $3, real_at = $4,
                      real_ret = $5, updated_at = $6
               WHERE id = $1 AND real_kind IS NULL""",
            trade["id"],
            kind,
            price,
            at,
            ret,
            now,
        )
