from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from backend.opportunities import top_warning_job as job
from backend.opportunities.top_warning import DAY, Candle, evaluate, latest_bar, pump

BAR = datetime(2026, 12, 11, 16, tzinfo=timezone.utc)
NOW = BAR + DAY + timedelta(minutes=15)
COIN = "SOL-USDT-SWAP"


def test_close_timestamp_and_inclusive_thresholds():
    retail = {BAR - i * DAY: 0.5 for i in range(1, 11)} | {BAR: 1}
    top = {BAR - i * DAY: 1 for i in range(1, 11)} | {BAR: 0.7, BAR + DAY: 9}
    before = BAR + DAY - timedelta(microseconds=1)
    assert latest_bar(before) == BAR - DAY
    assert evaluate(BAR, before, retail, top, set()).status == "insufficient"
    assert latest_bar(BAR + DAY) == BAR
    signal = evaluate(BAR, BAR + DAY, retail, top, set())
    assert (signal.ls, signal.tp, signal.tp_max) == (1, 0.7, 1)
    assert signal.first and signal.red
    assert evaluate(BAR, NOW, retail, top, {BAR - 10 * DAY}).first
    repeat = evaluate(BAR, NOW, retail, top, {BAR - 9 * DAY})
    assert repeat.red and not repeat.first


def test_independent_window_coverage_and_current_values():
    stamps = [BAR - i * DAY for i in range(11)]
    retail = dict.fromkeys(stamps[:8], 0.5) | {BAR: 1}
    top = dict.fromkeys([BAR, *stamps[4:]], 1) | {BAR: 0.7}
    assert evaluate(BAR, NOW, retail, top, set()).red
    del retail[stamps[7]]
    assert evaluate(BAR, NOW, retail, top, set()).status == "insufficient"
    del top[BAR]
    assert evaluate(BAR, NOW, dict.fromkeys(stamps, 2), top, set()).tp is None


def test_pump_excludes_current_low_and_requires_listing_age():
    candles = {BAR - i * DAY: Candle(2, 1) for i in range(1, 31)}
    candles[BAR] = Candle(2, 0.2)
    assert pump(BAR, BAR - 60 * DAY, candles) == (2, 1)
    assert pump(BAR, BAR - 60 * DAY + timedelta(seconds=1), candles) is None
    candles[BAR] = Candle(1.99, 0.2)
    assert pump(BAR, BAR - 60 * DAY, candles) is None


class Response:
    def __init__(self, status, code, data):
        self.status = status
        self.body = {"code": code, "data": data}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def raise_for_status(self):
        assert self.status == 200

    async def json(self):
        return self.body


def millis(stamp):
    return str(int(stamp.timestamp() * 1000))


def candle(stamp, close, confirm="1"):
    return [millis(stamp), "1", "2", "1", str(close), "0", "0", "0", confirm]


async def test_mocked_okx_backfill_batches_and_filters(monkeypatch):
    calls = []
    candles = [candle(BAR - i * DAY, 2 if i <= 69 else 1) for i in range(99)]
    candles += [candle(BAR + DAY, 10), candle(BAR, 99, "0")]
    retail = [
        [millis(BAR - i * DAY), "1" if i in (0, 60) else "0.5"] for i in range(79)
    ]
    top = [[millis(BAR - i * DAY), "0.7" if i in (0, 60) else "1"] for i in range(79)]

    class Session:
        def get(self, url, *, params, allow_redirects):
            assert not allow_redirects
            calls.append((url.split("/")[-1], params))
            if len(calls) == 1:
                return Response(429, None, [])
            if len(calls) == 2:
                return Response(200, "50011", [])
            data = {job.METRICS[0]: retail, job.METRICS[1]: top}.get(
                calls[-1][0], candles
            )
            return Response(200, "0", data)

    sleep = AsyncMock()
    monkeypatch.setattr(job.asyncio, "sleep", sleep)
    client = job.PublicOKX(Session(), "https://invalid.test")
    rows, _, counts, errors = await job.collect(
        client,
        {COIN: BAR - 200 * DAY, "BTC-USDT-SWAP": BAR - 200 * DAY},
        BAR,
        NOW,
        True,
        {},
    )
    assert not errors
    assert counts == (1, 60, 1)
    assert rows[-1][:4] == (BAR, COIN, 2, 1)
    assert rows[-1][-3:-1] == (True, True)
    assert calls[0] == (
        "history-candles",
        {"instId": COIN, "bar": "1D", "limit": "100"},
    )
    assert [call[0] for call in calls[-2:]] == list(job.METRICS)
    assert calls[-1][1] == {
        "instId": COIN,
        "period": "1D",
        "limit": "100",
        "begin": str(int(millis(BAR - 78 * DAY)) - 1),
        "end": str(int(millis(BAR)) + 1),
    }
    delays = [call.args[0] for call in sleep.await_args_list]
    assert delays[1] == pytest.approx(2, abs=0.1)
    assert delays[2] == pytest.approx(4, abs=0.1)


async def test_daily_skips_ratio_requests_without_a_pump():
    client = AsyncMock()
    client.candles.return_value = {BAR - i * DAY: Candle(1, 1) for i in range(31)}
    rows, non_pumps, counts, errors = await job.collect(
        client,
        {COIN: BAR - 100 * DAY},
        BAR,
        NOW,
        False,
        {},
    )
    client.candles.assert_awaited_once_with(COIN, False, NOW)
    client.ratios.assert_not_awaited()
    assert (rows, non_pumps, counts, errors) == ([], [(BAR, COIN)], (1, 0, 0), [])


@pytest.mark.parametrize("listing_age", [60, 98])
async def test_backfill_skips_prelisting_windows_but_reports_missing_candles(
    listing_age,
):
    client = AsyncMock()
    listed = BAR - listing_age * DAY
    candles = {BAR - i * DAY: Candle(1, 1) for i in range(listing_age + 1)}
    client.candles.return_value = candles

    rows, non_pumps, counts, errors = await job.collect(
        client,
        {COIN: listed},
        BAR,
        NOW,
        True,
        {},
    )
    assert not errors
    assert not rows
    assert counts == (1, 0, 0)
    assert non_pumps[-1] == (BAR, COIN)
    assert all(stamp - 30 * DAY >= listed for stamp, _ in non_pumps)

    del candles[BAR - 30 * DAY]
    _, _, _, errors = await job.collect(client, {COIN: listed}, BAR, NOW, True, {})
    assert errors == [f"{COIN} missing confirmed candles"]


async def test_live_history_cache_per_hour():
    from backend.opportunities import reference_high as rh
    from backend.opportunities import top_warning_live as live

    live.reset_history_cache()
    history_calls = 0
    minute_calls = 0
    cycle_calls = 0

    class FakeDB:
        async def execute(self, sql, *args):
            return None

        async def executemany(self, sql, rows):
            return None

        async def fetch(self, sql, *args):
            nonlocal history_calls, minute_calls, cycle_calls
            if sql == live.HISTORY_SQL:
                history_calls += 1
                return [
                    {
                        "symbol": COIN,
                        "low30": 1.0,
                        "low30_at": BAR - DAY,
                        "high_since_low": 2.2,
                        "ls_min": 0.5,
                        "tp_max": 1.0,
                    }
                ]
            if sql == live.MINUTES_SQL:
                minute_calls += 1
                return [
                    {
                        "symbol": COIN,
                        "low": 1.5,
                        "low_at": args[2],
                        "high_all": 2.1,
                        "high_since_min_low": 2.1,
                        "time": args[2],
                        "price_close": 2.0,
                        "ls": 1.0,
                        "tp": 0.7,
                    }
                ]
            if sql == rh.OPEN_CYCLE_HIGHS_SQL:
                cycle_calls += 1
                return []
            raise AssertionError(f"Unexpected SQL: {sql}")

    db = FakeDB()
    t1 = datetime(2026, 12, 15, 10, 5, 45, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 15, 10, 42, 45, tzinfo=timezone.utc)
    t3 = datetime(2026, 12, 15, 11, 0, 45, tzinfo=timezone.utc)

    await live.run(db, t1)
    await live.run(db, t2)
    assert history_calls == 1
    assert minute_calls == 2
    # Open-cycle fetch stays outside _HISTORY_CACHE so :16 transitions propagate fast.
    assert cycle_calls == 2

    await live.run(db, t3)
    assert history_calls == 2
    assert minute_calls == 3
    assert cycle_calls == 3
    live.reset_history_cache()


def test_reference_high_pure_meme_and_eden():
    from backend.opportunities import reference_high as rh
    from backend.opportunities.top_warning_live import evaluate

    t0 = datetime(2026, 12, 14, 21, 0, tzinfo=timezone.utc)
    # MEME: old 30d spike 0.0007247, new open cycle high 0.0004055, price 0.0003556
    # (0.877 * cycle high) -> not past_top!
    meme_cycle = rh.ReferenceHigh(
        symbol="MEME-USDT-SWAP",
        source="cycle",
        start_at=t0,
        high=0.0004055,
        high_at=t0 + timedelta(hours=5),
        cycle_id=1,
    )
    meme_ref = rh.resolve_reference_high(
        "MEME-USDT-SWAP",
        meme_cycle,
        low30=0.0002696,
        low30_at=t0 - timedelta(days=15),
        high_30d=0.0007247,
        high_30d_at=t0 - timedelta(days=12),
        price=0.0003556,
    )
    assert meme_ref is not None
    assert meme_ref.source == "cycle"
    assert meme_ref.high == pytest.approx(0.0004055)
    assert evaluate(0.0003556, 1.64, 0.8, 0.0002696, 0.5, 1.2, meme_ref.high) == "none"
    # If MEME pumps >= 2x low30 inside the new cycle and stays near cycle high -> pump.
    meme_pumped = rh.ReferenceHigh(
        symbol="MEME-USDT-SWAP",
        source="cycle",
        start_at=t0,
        high=0.00060,
        high_at=t0 + timedelta(hours=6),
        cycle_id=1,
    )
    state = evaluate(0.00056, None, None, 0.0002696, 0.5, 1.2, meme_pumped.high)
    assert state == "pump"
    # EDEN: cycle high equals 30d high (0.2067), price 0.0824 -> past_top.
    eden_cycle = rh.ReferenceHigh(
        symbol="EDEN-USDT-SWAP",
        source="cycle",
        start_at=t0,
        high=0.2067,
        high_at=t0 + timedelta(hours=2),
        cycle_id=2,
    )
    eden_ref = rh.resolve_reference_high(
        "EDEN-USDT-SWAP",
        eden_cycle,
        low30=0.0353,
        low30_at=t0 - timedelta(days=2),
        high_30d=0.2067,
        high_30d_at=t0 + timedelta(hours=2),
        price=0.0824,
    )
    assert eden_ref is not None and eden_ref.source == "cycle"
    assert evaluate(0.0824, 1.08, 0.86, 0.0353, 0.23, 1.55, eden_ref.high) == "past_top"


def test_top_warning_read_history_sql_has_lower_bounds():
    from backend.opportunities import top_warning_read as twr

    assert "AND day1.time >= $1::timestamptz + INTERVAL '24 hours'" in twr.HISTORY_SQL
    assert "AND day3.time >= $1::timestamptz + INTERVAL '72 hours'" in twr.HISTORY_SQL
    assert "AND day7.time >= $1::timestamptz + INTERVAL '168 hours'" in twr.HISTORY_SQL
