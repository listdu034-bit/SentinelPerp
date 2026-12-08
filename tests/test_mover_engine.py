"""Pure mover cycle, plus the live tick against a fake database."""

import math
from datetime import datetime, timedelta, timezone
from pathlib import Path

from backend.features.rolling import MINUTE
from backend.movers import live as mover_live
from backend.movers.engine import (
    THRESHOLD,
    TRACK,
    Bar,
    Book,
    Event,
    State,
    catch_up_start,
    change_ratio,
    fold,
    fold_chunked,
    is_trigger,
    step,
)
from backend.movers.live import (
    INSERT_SQL,
    PAIR_SQL,
    UPDATE_SQL,
    WATERMARK_SQL,
    _write,
    run_tick,
)

UTC = timezone.utc
ORIGIN = datetime(2026, 6, 1, tzinfo=UTC)
HOUR = datetime(2026, 11, 5, 0, 59, tzinfo=UTC)
SOL = "SOL-USDT-SWAP"
DOGE = "DOGE-USDT-SWAP"
ROOT = Path(__file__).parents[1]


def at(minutes, origin=ORIGIN):
    return origin + timedelta(minutes=minutes)


def bar(
    minutes,
    close,
    symbol=SOL,
    high=None,
    low=None,
    final=True,
    origin=ORIGIN,
):
    return Bar(
        at(minutes, origin),
        symbol,
        close if high is None else high,
        close if low is None else low,
        close,
        final,
    )


def ref(symbol, start, end=None):
    return {
        "symbol": symbol,
        "mode": "reference",
        "valid_from": start,
        "valid_to": end,
        "created_at": start,
        "note": None,
    }


def expect_error(exc, fn, match=None):
    try:
        fn()
    except exc as error:
        if match is not None:
            assert match in str(error)
        return error
    raise AssertionError(f"expected {exc.__name__}")


def snap(state):
    return [
        (
            event.symbol,
            event.opened_at,
            event.last_trigger_at,
            event.max_change_24h,
            event.low_at,
            event.low_price,
            event.peak_at,
            event.peak_price,
            event.trough_at,
            event.trough_price,
            event.back_at,
            event.last_at,
            event.last_price,
            event.status,
            event.ended_at,
            tuple(tuple(point) for point in event.spark),
        )
        for event in state.events
    ]


def opened(minutes=1440):
    return fold([bar(0, 100), bar(minutes, 120, low=80, high=100)], [])


def test_twenty_percent_opens_and_keeps_the_min_low_inside_24h():
    ratio = change_ratio(120.0, 100.0, True, True)
    # 120/100-1 is just under 0.20 in float64. The tolerance has to catch it.
    assert ratio < THRESHOLD
    assert is_trigger(ratio)
    assert not is_trigger(change_ratio(119.0, 100.0, True, True))
    assert change_ratio(125.0, 100.0, True, True) == 0.25
    bars = [
        bar(0, 100, low=50),
        bar(100, 90, low=80, high=95),
        bar(500, 110, low=100, high=140),
        bar(1200, 110, low=100, high=200),
        bar(1300, 110, low=100, high=200),
        bar(1440, 120, low=110, high=150),
    ]
    state = fold(bars, [])
    assert len(state.events) == 1
    event = state.events[0]
    assert event.opened_at == at(1440)
    assert event.low_at == at(100)
    assert event.low_price == 80
    assert event.peak_at == at(1200)
    assert event.peak_price == 200
    assert event.max_change_24h == ratio
    assert event.status == "rising"
    assert event.rule_version == "chg24>=0.20/merge72h/track7d"
    seeded = fold([bar(0, 100, low=10), bar(1440, 120, low=80, high=130)], [])
    assert seeded.events[0].low_at == at(1440)
    assert seeded.events[0].peak_at == at(1440)
    assert seeded.events[0].peak_price == 130


def test_trigger_at_72h_merges_and_one_minute_later_supersedes():
    merge_at = 1440 + 72 * 60
    bars = [
        bar(0, 100),
        bar(60, 90, low=70),
        bar(1440, 120, low=100, high=130),
        bar(1440 + 48 * 60, 100),
        bar(merge_at, 150, low=110, high=160),
    ]
    state = fold(bars, [])
    assert len(state.events) == 1
    event = state.events[0]
    assert event.opened_at == at(1440)
    assert event.last_trigger_at == at(merge_at)
    assert event.max_change_24h == change_ratio(150.0, 100.0, True, True)
    assert event.status == "rising"
    later = merge_at + 1
    fresh = fold(
        [
            bar(0, 100),
            bar(60, 90, low=70),
            bar(1440, 120, low=100, high=130),
            bar(later - 1440, 100),
            bar(later, 120, low=90, high=140),
        ],
        [],
    )
    assert len(fresh.events) == 2
    old, new = fresh.events
    assert old.status == "ended"
    assert old.ended_at == at(later)
    assert new.opened_at == at(later)
    assert new.status == "rising"
    assert new.low_price == 90


def test_failed_open_does_not_supersede():
    state = opened()
    later = 1440 + 72 * 60 + 1
    current = bar(later, 120)
    current.low = None
    current.high = None
    result = fold([bar(later - 1440, 100), current], [], state=state)
    assert len(result.events) == 1
    assert result.events[0].ended_at is None
    assert result.events[0].opened_at == at(1440)


def test_peak_back_and_seven_day_end():
    trigger = 1440
    peak = trigger + 10
    six = peak + 6 * 60
    back = peak + 8 * 60
    end = trigger + 7 * 24 * 60
    bars = [
        bar(0, 100),
        bar(trigger, 120, low=80, high=100),
        bar(trigger + 10, 110, high=150, low=90),
        bar(trigger + 20, 110, high=150, low=90),
        bar(six, 110, high=100, low=90),
        bar(six + 1, 110, high=100, low=90),
        bar(back, 110, high=100, low=80),
        bar(end, 110, high=100, low=90),
    ]

    def until(minute):
        return fold([item for item in bars if item.time <= at(minute)], []).events[0]

    event = until(trigger)
    assert event.status == "rising"
    assert event.peak_at == at(trigger)
    tied = until(trigger + 20)
    assert tied.peak_at == at(trigger + 10)
    assert tied.peak_price == 150
    assert tied.trough_price == 90
    assert tied.trough_at == at(trigger + 20)
    assert until(six).status == "rising"
    assert until(six + 1).status == "falling"
    backed = until(back)
    assert backed.status == "back"
    assert backed.back_at == at(back)
    assert backed.trough_price == 80
    assert backed.trough_at == at(back)
    ended = until(end)
    assert ended.status == "ended"
    assert ended.ended_at == at(end)
    rebound = fold(
        [
            bar(0, 100),
            bar(trigger, 120, low=80, high=100),
            bar(trigger + 60, 110, low=70, high=100),
            bar(trigger + 120, 110, low=90, high=140),
        ],
        [],
    ).events[0]
    assert rebound.back_at is None
    assert rebound.peak_at == at(trigger + 120)
    assert rebound.peak_price == 140
    assert rebound.trough_at is None
    assert rebound.trough_price is None
    assert rebound.status == "rising"


def test_missing_or_unfinal_rows_do_not_trigger():
    assert change_ratio(120.0, 100.0, False, True) is None
    assert change_ratio(120.0, 100.0, True, False) is None
    assert change_ratio(120.0, 0.0, True, True) is None
    assert change_ratio(float("nan"), 100.0, True, True) is None
    assert change_ratio(120.0, float("inf"), True, True) is None
    assert fold([bar(1440, 120)], []).events == []
    assert fold([bar(0, 100, final=False), bar(1440, 120)], []).events == []
    assert fold([bar(0, 100), bar(1440, 120, final=False)], []).events == []
    assert fold([bar(0, 0), bar(1440, 120)], []).events == []
    assert fold([bar(0, 100), bar(1440, 119)], []).events == []
    state = opened()
    tracked = fold([bar(1450, 115, low=90, high=116)], [], state=state)
    assert tracked.events[0].last_price == 115
    assert tracked.events[0].last_at == at(1450)
    assert len(tracked.events) == 1
    stale = fold([bar(1450, 115, final=False)], [], state=state)
    assert stale.events[0].last_price == 120
    assert stale.events[0].last_at == at(1440)


def test_reference_symbols_are_ignored_and_still_end():
    bars = [
        bar(0, 100, SOL),
        bar(1440, 120, SOL),
        bar(0, 100, DOGE),
        bar(1440, 120, DOGE, low=80),
    ]
    state = fold(bars, [ref(SOL, at(0))])
    assert [event.symbol for event in state.events] == [DOGE]
    end = 1440 + 7 * 24 * 60
    ended = fold(
        [bar(end, 110)],
        [ref(SOL, at(1440 + 1))],
        state=opened(),
    )
    assert ended.events[0].status == "ended"
    assert ended.events[0].ended_at == at(1440) + TRACK
    assert ended.events[0].last_at == at(1440)


def test_reprocessing_is_idempotent_and_resumes():
    bars = [
        bar(0, 100, low=50),
        bar(100, 90, low=80),
        bar(1440, 120, low=110, high=150),
        bar(2000, 130, high=180, low=100),
    ]
    once = fold(bars, [])
    copied = [list(point) for point in once.events[0].spark]
    twice = fold(bars, [], state=once)
    assert snap(twice) == snap(once)
    assert once.events[0].spark == copied
    assert twice.processed_through == once.processed_through
    mid = at(1440)
    half = fold([item for item in bars if item.time <= mid], [])
    resumed = fold(bars, [], state=half)
    assert snap(resumed) == snap(once)
    again = step(once, once.processed_through, Book(bars), [])
    assert again is once
    blank = State([])
    produced = fold(bars, [], state=blank)
    assert blank.events == []
    assert produced is not blank
    assert snap(produced) == snap(once)


def test_spark_is_hourly_and_capped_at_14_days():
    start_hour = -11
    end_hour = start_hour + 14 * 24
    triggers = {24 + 72 * step for step in range(5)}
    bars = []
    for hour in range(start_hour - 1, end_hour + 2):
        close = 120.0 if hour in triggers else 100.0
        low = 10.0 if hour == 0 else 50.0 if hour == 1 else close
        high = 130.0 if hour in triggers else close
        bars.append(bar(hour * 60, close, low=low, high=high, origin=HOUR))
    state = fold(bars, [])
    assert len(state.events) == 1
    event = state.events[0]
    assert event.low_at == HOUR + timedelta(hours=1)
    assert event.low_price == 50
    assert event.ended_at is None
    assert len(event.spark) == 336

    def label(hour):
        return (HOUR + timedelta(hours=hour)).replace(minute=0).isoformat()

    assert event.spark[0] == [label(start_hour), 100.0]
    assert event.spark[-1] == [label(end_hour - 1), 100.0]
    labels = [point[0] for point in event.spark]
    assert label(start_hour - 1) not in labels
    assert label(end_hour) not in labels
    assert all(point[0].endswith("+00:00") for point in event.spark)


def test_chunked_fold_matches_the_full_fold():
    later = 1440 + 72 * 60 + 30
    bars = [
        bar(0, 100, SOL),
        bar(100, 90, SOL, low=70),
        bar(1440, 120, SOL, low=100, high=140),
        bar(1440 + 30, 130, SOL, high=180, low=110),
        bar(later - 1440, 100, SOL),
        bar(later, 120, SOL, low=80, high=150),
        bar(0, 100, DOGE),
        bar(1440, 120, DOGE, low=60, high=125),
        bar(0, 100, "BTC-USDT-SWAP"),
        bar(1440, 120, "BTC-USDT-SWAP"),
    ]
    intervals = [ref("BTC-USDT-SWAP", at(0))]
    assert snap(fold_chunked(bars, intervals)) == snap(fold(bars, intervals))
    hole = 1440 + 7 * 24 * 60
    sparse = [
        bar(0, 100),
        bar(1440, 120, low=80, high=100),
        bar(hole + 5, 111, low=90, high=112),
    ]
    full = fold(sparse, [])
    chunked = fold_chunked(sparse, [])
    assert snap(chunked) == snap(full)
    assert full.events[0].status == "ended"
    assert full.events[0].ended_at == at(hole)
    assert full.events[0].last_at == at(1440)
    assert full.events[0].last_price == 120


def test_two_open_events_are_rejected():
    event = opened().events[0]
    state = State([event.clone(), event.clone()], at(1440))
    expect_error(
        ValueError,
        lambda: step(state, at(1441), Book([bar(1441, 110)]), []),
        "More than one open",
    )


def test_catch_up_start_floors_now_and_skips_a_long_gap():
    now = datetime(2026, 12, 5, 12, 0, 37, tzinfo=UTC)
    latest = datetime(2026, 12, 5, 11, 54, tzinfo=UTC)
    assert catch_up_start(None, now) == (latest, False)
    assert catch_up_start(latest, now) == (None, False)
    resume, jumped = catch_up_start(latest - timedelta(minutes=30), now)
    assert jumped is False
    assert resume == latest - timedelta(minutes=29)
    far = latest - timedelta(days=10)
    jumped_to, jumped = catch_up_start(far, now)
    assert jumped is True
    assert jumped_to == latest - timedelta(hours=72)
    expect_error(ValueError, lambda: catch_up_start(None, datetime(2026, 12, 5, 12, 0)))


class FakeDB:
    def __init__(self, rows, watermark, *, missing=False):
        self.rows = rows
        self.watermark = watermark
        self.missing = missing
        self.queries = []
        self.writes = []

    async def fetchrow(self, sql):
        self.queries.append((sql, ()))
        if self.missing:
            return None
        return {"processed_through": self.watermark}

    async def fetch(self, sql, *args):
        self.queries.append((sql, args))
        if "collection_modes" in sql:
            return []
        if "FROM mover_events" in sql:
            return []
        if "is_final IS NOT TRUE" in sql:
            wanted = set(args[0])
            times = sorted(
                {
                    row["time"]
                    for row in self.rows
                    if row["time"] in wanted and row["is_final"] is not True
                }
            )
            return [{"time": item} for item in times]
        if "time = ANY" in sql:
            wanted = set(args[0])
            return [row for row in self.rows if row["time"] in wanted]
        if "symbol = ANY" in sql:
            symbols, start, end = args
            return [
                row
                for row in self.rows
                if row["symbol"] in symbols
                and start < row["time"] <= end
                and row["is_final"] is True
            ]
        raise AssertionError(sql)

    async def execute(self, sql, *args):
        self.writes.append((sql, args))
        if sql == WATERMARK_SQL:
            new = args[0]
            if self.watermark is None or self.watermark < new:
                self.watermark = new
            return "UPDATE 1"
        return "OK"


def feature(when, close, symbol=SOL, high=None, low=None, final=True):
    return {
        "time": when,
        "symbol": symbol,
        "price_high": close if high is None else high,
        "price_low": close if low is None else low,
        "price_close": close,
        "is_final": final,
    }


def test_runtime_registers_its_own_mover_job():
    text = (ROOT / "backend/features/runtime.py").read_text()
    assert '"movers": 420214' in text
    assert '("movers", self.mover_tick, 1, 40)' in text
    assert '("features", self.feature_tick, 1, 10)' in text
    assert 'id="mover_cases"' in text
    assert 'minute="*/2"' in text
    assert "second=50" in text
    assert "self.mover_cases_tick" in text
    assert "self.mover_case_attempts" in text
    assert "mover_cases_enabled" in text
    assert '("opportunities", self.opportunity_tick, 5, 10)' not in text
    assert "420211" in text
    assert '("integrity", self.integrity_tick, 15, 10)' in text
    assert "statement_timeout = '4s'" in text
    assert "self.mover_failures" in text
    assert "case_id" not in INSERT_SQL
    assert "rule_version=EXCLUDED" not in INSERT_SQL
    assert "processed_through < $1" in WATERMARK_SQL


async def test_tick_opens_once_then_noops_at_the_watermark():
    now = datetime(2026, 12, 5, 15, 7, 3, tzinfo=UTC)
    latest = datetime(2026, 12, 5, 15, 1, tzinfo=UTC)
    rows = [
        feature(latest - timedelta(hours=24), 100, low=50),
        feature(latest - timedelta(minutes=100), 90, low=80, high=95),
        feature(latest, 120, high=130, low=100),
        feature(latest, 120, symbol=DOGE, high=120, low=110),
    ]
    db = FakeDB(rows, latest - MINUTE)
    result = await run_tick(db, now)
    assert result == {"processed": 1, "jumped": False, "through": latest}
    assert db.watermark == latest
    inserts = [item for item in db.writes if item[0] == INSERT_SQL]
    assert len(inserts) == 1
    assert inserts[0][1][0] == SOL
    assert inserts[0][1][5] == 80
    assert inserts[0][1][11] == "rising"
    history = [item for item in db.queries if "symbol = ANY" in item[0]]
    assert history[0][1][0] == [SOL]
    pair = next(item for item in db.queries if item[0] == PAIR_SQL)
    assert pair[1][0] == [latest, latest - 1440 * MINUTE]
    second = await run_tick(db, now)
    assert second["processed"] == 0
    assert [item for item in db.writes if item[0] == INSERT_SQL] == inserts


async def test_tick_caps_a_batch_and_jumps_a_stale_watermark(caplog):
    now = datetime(2026, 12, 5, 15, 7, 3, tzinfo=UTC)
    latest = datetime(2026, 12, 5, 15, 1, tzinfo=UTC)
    behind = FakeDB([], latest - timedelta(minutes=100))
    result = await run_tick(behind, now)
    assert result["jumped"] is False
    assert result["processed"] == 30
    assert result["through"] == latest - timedelta(minutes=70)
    stale = FakeDB([], latest - timedelta(days=10))
    with caplog.at_level("WARNING"):
        jumped = await run_tick(stale, now)
    assert jumped["jumped"] is True
    assert jumped["processed"] == 30
    horizon = latest - timedelta(hours=72)
    assert jumped["through"] == horizon + 29 * MINUTE
    pair = next(item for item in stale.queries if item[0] == PAIR_SQL)
    assert pair[1][0][0] == horizon
    assert "exceeds 72h" in caplog.text
    missing = FakeDB([], None, missing=True)
    try:
        await run_tick(missing, now)
    except RuntimeError as error:
        assert "no row" in str(error)
    else:
        raise AssertionError("expected RuntimeError")
    assert missing.writes == []


async def test_write_lands_superseded_rows_before_inserts():
    when = at(1440)
    old = Event(
        SOL,
        when,
        when,
        0.2,
        when,
        80,
        when,
        100,
        None,
        when,
        120,
        "ended",
        when,
        persisted=True,
    )
    new = Event(
        SOL,
        when + timedelta(hours=73),
        when + timedelta(hours=73),
        0.25,
        when + timedelta(hours=73),
        70,
        when + timedelta(hours=73),
        140,
        None,
        when + timedelta(hours=73),
        130,
        "rising",
        None,
    )

    class Recorder(FakeDB):
        async def execute(self, sql, *args):
            self.writes.append((sql, args))
            return "OK"

    recorder = Recorder([], None)
    await _write(recorder, State([old, new]))
    assert recorder.writes[0][0] == UPDATE_SQL
    assert recorder.writes[1][0] == INSERT_SQL
    assert new.persisted is True
    assert old.persisted is True


async def test_null_watermark_waits_for_backfill(caplog):
    mover_live._last_wait_log = None
    now = datetime(2026, 12, 5, 15, 7, 3, tzinfo=UTC)
    latest = datetime(2026, 12, 5, 15, 1, tzinfo=UTC)
    db = FakeDB([feature(latest, 120, high=130, low=80)], None)
    with caplog.at_level("INFO"):
        first = await run_tick(db, now)
        assert first == {"processed": 0, "jumped": False, "through": None}
        assert db.watermark is None
        assert db.writes == []
        assert not any("market_features_1m" in item[0] for item in db.queries)
        assert caplog.text.count("waiting for backfill") == 1
        caplog.clear()
        second = await run_tick(db, now + timedelta(minutes=30))
        assert second["processed"] == 0
        assert "waiting for backfill" not in caplog.text
        await run_tick(db, now + timedelta(hours=1))
        assert caplog.text.count("waiting for backfill") == 1
    mover_live._last_wait_log = None


async def test_unsettled_minute_waits_then_triggers_once_it_is_final():
    now = datetime(2026, 12, 5, 15, 7, 3, tzinfo=UTC)
    latest = datetime(2026, 12, 5, 15, 1, tzinfo=UTC)
    current = feature(latest, 120, high=130, low=100, final=False)
    rows = [
        feature(latest - timedelta(hours=24), 100, low=50),
        feature(latest - timedelta(minutes=100), 90, low=80, high=95),
        current,
    ]
    db = FakeDB(rows, latest - MINUTE)
    waiting = await run_tick(db, now)
    assert waiting == {"processed": 0, "jumped": False, "through": latest - MINUTE}
    assert db.watermark == latest - MINUTE
    assert db.writes == []

    current["is_final"] = True
    opened = await run_tick(db, now)
    assert opened == {"processed": 1, "jumped": False, "through": latest}
    inserts = [item for item in db.writes if item[0] == INSERT_SQL]
    assert len(inserts) == 1
    assert inserts[0][1][0] == SOL
    assert inserts[0][1][11] == "rising"

    again = await run_tick(db, now)
    assert again["processed"] == 0
    assert [item for item in db.writes if item[0] == INSERT_SQL] == inserts


async def test_batch_stops_before_the_first_unsettled_minute():
    now = datetime(2026, 12, 5, 15, 7, 3, tzinfo=UTC)
    latest = datetime(2026, 12, 5, 15, 1, tzinfo=UTC)
    db = FakeDB(
        [feature(latest, 120, final=False)],
        latest - timedelta(minutes=3),
    )
    result = await run_tick(db, now)
    assert result["processed"] == 2
    assert result["through"] == latest - MINUTE
    assert db.watermark == latest - MINUTE


async def test_old_nonfinal_minute_does_not_block_forever():
    minute = datetime(2026, 12, 5, 14, 0, tzinfo=UTC)
    rows = [
        feature(minute - timedelta(hours=24), 100, low=50),
        feature(minute, 120, high=130, low=80, final=False),
    ]
    forced = FakeDB(rows, minute - MINUTE)
    result = await run_tick(forced, minute + timedelta(minutes=31, seconds=1), batch=1)
    assert result == {"processed": 1, "jumped": False, "through": minute}
    assert forced.watermark == minute
    assert not any(item[0] == INSERT_SQL for item in forced.writes)

    held = FakeDB(rows, minute - MINUTE)
    waiting = await run_tick(held, minute + timedelta(minutes=30), batch=1)
    assert waiting["processed"] == 0
    assert held.watermark == minute - MINUTE
    assert held.writes == []


async def test_live_tick_stores_the_same_trough_as_fold():
    origin = datetime(2026, 6, 2, tzinfo=UTC)
    trigger = origin + timedelta(hours=24)
    later = trigger + timedelta(minutes=10)
    reset = trigger + timedelta(minutes=20)
    after = trigger + timedelta(minutes=30)
    specs = [
        (origin, 100, 50, 100),
        (trigger, 120, 80, 130),
        (later, 110, 60, 125),
        (reset, 140, 100, 180),
        (after, 150, 70, 160),
    ]
    bars = [
        bar(
            int((when - origin).total_seconds() // 60),
            close,
            low=low,
            high=high,
            origin=origin,
        )
        for when, close, low, high in specs
    ]
    folded = fold(bars, [], process_from=trigger, process_until=after + MINUTE)
    assert folded.events[0].peak_at == reset
    assert folded.events[0].trough_price == 70
    assert folded.events[0].trough_at == after
    midway = fold(
        [item for item in bars if item.time <= later],
        [],
        process_from=trigger,
        process_until=later + MINUTE,
    )
    assert midway.events[0].trough_price == 60
    assert midway.events[0].trough_at == later
    cleared = fold(
        [item for item in bars if item.time <= reset],
        [],
        process_from=trigger,
        process_until=reset + MINUTE,
    )
    assert cleared.events[0].peak_price == 180
    assert cleared.events[0].trough_price is None

    db = FakeDB(
        [feature(when, close, low=low, high=high) for when, close, low, high in specs],
        trigger - MINUTE,
    )
    tick = await run_tick(db, after + timedelta(minutes=6, seconds=40), batch=40)
    assert tick["through"] == after
    inserts = [item for item in db.writes if item[0] == INSERT_SQL]
    assert len(inserts) == 1
    assert inserts[0][1][14] == folded.events[0].trough_at
    assert inserts[0][1][15] == folded.events[0].trough_price


def test_trigger_tolerance_rejects_a_real_move_under_20_percent():
    assert is_trigger(THRESHOLD)
    assert is_trigger(THRESHOLD - 1e-9)
    assert not is_trigger(THRESHOLD - 1e-6)
    assert not is_trigger(None)
    assert not math.isclose(0.19999, THRESHOLD, rel_tol=0.0, abs_tol=1e-8)
