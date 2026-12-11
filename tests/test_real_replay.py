from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from backend.trading.real_replay import CANDLES, TRADES, replay

OPENED = datetime(2026, 12, 10, 12, tzinfo=UTC)
DEADLINE = OPENED + timedelta(hours=48)


@pytest.mark.parametrize(
    "side, high, low, at, now, kind, price, ret",
    [
        ("long", 110, 96, 1, 2, "tp", 110, 0.099),
        ("long", 109, 95, 1, 2, "sl", 95, -0.051),
        ("long", 110, 95, 1, 2, "sl", 95, -0.051),
        ("short", 104, 90, 1, 2, "tp", 90, 0.099),
        ("short", 105, 91, 1, 2, "sl", 105, -0.051),
        ("short", 105, 90, 1, 2, "sl", 105, -0.051),
        ("long", 104, 96, 2880, 2880, "time", 102, 0.019),
        ("long", 104, 96, 2879, 2889, None, None, None),
        ("long", 104, 96, 2879, 2890, "time", 102, 0.019),
        ("long", 104, 96, 1, 2, None, None, None),
    ],
)
async def test_replay(side, high, low, at, now, kind, price, ret):
    tp, sl = (110, 95) if side == "long" else (90, 105)
    trade = dict(
        id=1,
        symbol="TEST",
        side=side,
        opened_at=OPENED,
        entry_px=Decimal(100),
        tp_px=Decimal(tp),
        sl_px=Decimal(sl),
    )
    stamp = OPENED + timedelta(minutes=at)
    candle = dict(time=stamp, high=Decimal(high), low=Decimal(low), close=Decimal(102))
    db = AsyncMock()
    db.fetch.side_effect = [[trade], [candle]]
    now = OPENED + timedelta(minutes=now)
    await replay(db, now)
    assert db.fetch.call_args_list[0].args == (TRADES, now - timedelta(days=6))
    assert db.fetch.call_args.args == (
        CANDLES,
        "TEST",
        OPENED + timedelta(minutes=1),
        min(now, DEADLINE),
    )
    assert db.execute.call_args.args[1:] == (
        1,
        kind,
        Decimal(price) if price else None,
        stamp if kind else None,
        pytest.approx(ret) if ret is not None else None,
        now,
    )
