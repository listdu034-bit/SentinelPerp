"""Exercise daily phase rules and OKX request shaping with in-memory inputs."""

from datetime import datetime, timedelta, timezone

import pytest

from backend.opportunities import phase_job
from backend.opportunities.phase import Candle, evaluate
from backend.opportunities.top_warning import DAY

START = datetime(2026, 8, 1, 16, tzinfo=timezone.utc)
SYMBOL = "PHASE-USDT-SWAP"


def at(index):
    return START + index * DAY


def series(closes, *, now=None, overrides=None):
    bars = [
        (at(i), Candle(close, close, close, 26 if i >= 65 else 1))
        for i, close in enumerate(closes)
    ]
    values = dict(
        now=now or at(len(bars)),
        listed=START - 100 * DAY,
        oi={stamp: 100 + 10 * i for i, (stamp, _) in enumerate(bars)},
        retail={stamp: 1.9 if i < 65 else 0.6 for i, (stamp, _) in enumerate(bars)},
        top={stamp: 0.7 if i < 65 else 1.4 for i, (stamp, _) in enumerate(bars)},
        funding={stamp: -0.0005 for stamp, _ in bars},
    )
    return evaluate(bars, **(values | (overrides or {})))


@pytest.mark.parametrize(
    ("tail", "expected"),
    [
        ([1.3, 2, 1.7, 1.4, 1.1], ["launch", "rally", "pullback", "decline", "range"]),
        ([2, 1.2, 2.1], ["launch", "decline", "rally"]),
        ([2] * 31, ["launch", *(["rally"] * 29), "range"]),
        ([1.3, 1.1, 2], ["launch", "range", "launch"]),
    ],
)
def test_transitions(tail, expected):
    rows = series([1] * 65 + tail)
    assert [row.phase for row in rows[65:]] == expected
    assert rows[59].status == "insufficient"
    assert rows[59].phase is None
    assert rows[60].phase == "range"


def test_range_without_oi_and_missing_input():
    bars = [(at(i), Candle(1, 1.2, 0.82, 10 if i < 51 else 4)) for i in range(61)]
    metrics = dict.fromkeys((stamp for stamp, _ in bars), 1.0)
    result = evaluate(
        bars,
        now=at(61),
        listed=START,
        oi={},
        retail=metrics,
        top=metrics,
        funding={},
    )
    [row] = result
    assert row.phase == "range"
    assert (row.range30, row.vshrink, row.oi30) == (None, None, None)
    for metric in ("retail", "top"):
        missing = series([1] * 61, overrides={metric: {}})[-1]
        assert missing.status == "insufficient"
    bars[-2] = (at(59), None)
    [row] = evaluate(
        bars,
        now=at(61),
        listed=START,
        oi={},
        retail=metrics,
        top=metrics,
        funding={},
    )
    assert row.phase is None
    assert row.close == 1


def test_cycle_joint_numbers_and_warmup_walk():
    rows = series([1] * 65 + [1.3, 2.1, 1.7])
    launch, peak, pullback = rows[-3:]
    assert launch.day_in_cycle == 1 and launch.doubled is False
    assert launch.vol_x == 26
    assert peak.doubled is True and peak.price_x == 2.1
    assert pullback.days_since_peak == 1
    assert pullback.oi_vs_launch == pytest.approx(770 / 740 - 1)
    assert pullback.oi_vs_peak == pytest.approx(770 / 760 - 1)
    assert (pullback.ls_pre, pullback.ls, pullback.tp_pre, pullback.tp) == (
        1.9,
        0.6,
        0.7,
        1.4,
    )
    assert pullback.fund_14d == pytest.approx(-0.007)
    rows = series([1] * 59 + [2, 2])
    assert rows[59].phase is None
    assert (rows[60].phase, rows[60].day_in_cycle) == ("rally", 2)


class FakeOKX(phase_job.PhaseOKX):
    def __init__(self, responses):
        self.responses = iter(responses)
        self.calls = []

    async def get(self, path, **params):
        self.calls.append((path, params))
        return next(self.responses)


def millis(stamp):
    return int(stamp.timestamp() * 1000)


async def test_timing_and_rubik_paging():
    oi = FakeOKX([[[millis(at(99)), "2", "800"], [millis(at(98)), "3", "900"]], []])
    assert await oi.daily_metric(SYMBOL, phase_job.RUBIK[0], at(0), at(99), at(99)) == {
        at(98): 900
    }
    assert [(int(p["begin"]), int(p["end"])) for _, p in oi.calls] == [
        (millis(at(50)) - 1, millis(at(99)) + 1),
        (millis(at(0)) - 1, millis(at(49)) + 1),
    ]
    assert series([1] * 100, now=at(99))[-1].bar_open == at(98)
    funding = FakeOKX(
        [
            [
                {"fundingTime": millis(at(98)), "realizedRate": "-0.01"},
                {"fundingTime": millis(at(99)) - 1, "realizedRate": "0.02"},
                {"fundingTime": millis(at(99)), "realizedRate": "0.03"},
            ],
            [],
        ]
    )
    assert await funding.daily_funding(SYMBOL, at(99)) == {at(98): 0.01}


async def test_hourly_funding_pages_cover_14_days_and_drop_partial_oldest():
    through = at(100)
    settlements = [
        {
            "fundingTime": millis(through - timedelta(hours=offset)),
            "realizedRate": "0.0001",
        }
        for offset in range(500)
    ]
    client = FakeOKX([settlements[start : start + 100] for start in range(0, 500, 100)])
    funding = await client.daily_funding(SYMBOL, through)
    assert len(client.calls) == 4
    assert [params.get("after") for _, params in client.calls] == [
        None,
        *(str(settlements[i]["fundingTime"]) for i in (99, 199, 299)),
    ]
    oldest_partial = at(83)
    assert sorted(funding) == [at(i) for i in range(84, 100)]
    assert oldest_partial not in funding
    assert funding[at(99)] == pytest.approx(24 * 0.0001)
    latest = series([1] * 100, overrides={"funding": funding})[-1]
    assert latest.fund_14d == pytest.approx(14 * 24 * 0.0001)


async def test_locked_slot_does_not_start_run():
    class LockedDB:
        async def fetchval(self, sql, lock):
            assert sql == "SELECT pg_try_advisory_lock($1)"
            assert lock == phase_job.LOCK
            return False

    await phase_job.run_daily(LockedDB(), None, None, now=at(100))


async def test_history_candle_cursor():
    def candle(index, confirmed="1"):
        return [millis(at(index)), "1", "2", "1", "1", "0", "0", "4", confirmed]

    client = FakeOKX([[candle(100, "0"), candle(99)], [candle(98), candle(97)]])
    assert sorted(await client.daily_candles(SYMBOL, at(100), start=at(98))) == [
        at(97),
        at(98),
        at(99),
    ]
    assert client.calls[0][1]["limit"] == "100"
    assert client.calls[1][1]["after"] == str(millis(at(99)))


def test_cycle_derivation_and_snapshots():
    from dataclasses import asdict

    from backend.opportunities.phase_cycles import COLUMNS, derive_cycles

    closes = [1] * 65 + [2, 1.7, 1.4, 1.1] + [1] * 30 + [1.5] * 31 + [1, 2]
    rows = [asdict(row) for row in series(closes)]
    cycles = [
        dict(zip(COLUMNS, values, strict=True))
        for values in derive_cycles(SYMBOL, rows)
    ]
    base, timed, opened = cycles
    assert (base["end_reason"], base["end_bar"], base["days"]) == ("base", at(68), 3)
    assert (base["first_pullback_bar"], base["first_decline_bar"]) == (at(66), at(67))
    assert base["max_drawdown"] == pytest.approx(-0.3)
    assert (base["peak_x"], base["days_to_peak"], base["doubled"]) == (2, 0, True)
    assert base["l_vol_x"] == 26
    assert base["p_price_x"] == 2
    assert base["d_drawdown"] == pytest.approx(-0.3)
    assert (timed["end_reason"], timed["days"], timed["doubled"]) == ("time", 30, False)
    assert timed["d_ls"] is None
    assert (opened["status"], opened["end_bar"], opened["end_reason"]) == (
        "open",
        None,
        None,
    )
    rows[65]["status"] = "insufficient"
    [base, *_] = derive_cycles(SYMBOL, rows)
    assert base[COLUMNS.index("l_ls")] is None
    assert base[COLUMNS.index("p_ls")] is None
    assert len(list(derive_cycles(SYMBOL, rows[66:]))) == 2


def test_next_base_and_above_preserve_confirmed_phases():
    rows = series([1] * 65 + [1.3, 2, 1.1])
    assert (rows[29].base_next, rows[29].above) == (None, None)
    assert (rows[30].base_next, rows[30].above) == (1, False)
    assert [row.phase for row in rows[-3:]] == ["launch", "rally", "range"]
    assert [row.above for row in rows[-3:]] == [True, True, False]
    assert [row.base_next for row in rows[-3:]] == pytest.approx(
        [30.3 / 30, 31.3 / 30, 31.4 / 30]
    )
