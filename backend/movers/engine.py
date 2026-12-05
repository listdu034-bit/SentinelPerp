"""Pure mover cycle. Live ticks and the backfill both call step()."""

import math
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone

from backend.features.rolling import MINUTE, endpoint_change, finite, minute_time
from backend.storage.collection_modes import reference

RULE_VERSION = "chg24>=0.20/merge72h/track7d"
THRESHOLD = 0.20
# 120/100-1 is 0.19999999999999996 in float64, so an exact 20% move misses
# a bare >= 0.20. The tolerance covers that rounding and not a real 19.999% move.
TRIGGER_TOLERANCE = 1e-8
WINDOW = 1440 * MINUTE
MERGE = timedelta(hours=72)
TRACK = timedelta(days=7)
RISING = timedelta(hours=6)
LOW_LOOKBACK = timedelta(hours=24)
SPARK_LEAD = timedelta(hours=12)
SPARK_SPAN = timedelta(days=14)
SPARK_MAX = 336
# The low can sit almost 24h before the trigger, and the spark starts 12h
# before that low. A 24h lookback would drop the first spark hours.
LOOKBACK = LOW_LOOKBACK + SPARK_LEAD
CATCH_UP = timedelta(hours=72)


@dataclass
class Bar:
    time: datetime
    symbol: str
    high: float | None
    low: float | None
    close: float | None
    final: bool


@dataclass
class Event:
    symbol: str
    opened_at: datetime
    last_trigger_at: datetime
    max_change_24h: float
    low_at: datetime
    low_price: float
    peak_at: datetime
    peak_price: float
    back_at: datetime | None
    last_at: datetime
    last_price: float
    status: str
    ended_at: datetime | None
    trough_at: datetime | None = None
    trough_price: float | None = None
    spark: list = field(default_factory=list)
    rule_version: str = RULE_VERSION
    case_id: object = None
    persisted: bool = False

    def clone(self):
        return replace(self, spark=[list(point) for point in self.spark])


@dataclass
class State:
    events: list
    processed_through: datetime | None = None

    def clone(self):
        return State([event.clone() for event in self.events], self.processed_through)


class Book:
    def __init__(self, bars=()):
        self.at = {}
        self.by_time = {}
        self.by_symbol = {}
        self.add(bars)

    def add(self, bars):
        touched = set()
        for bar in bars:
            self.at[(bar.symbol, bar.time)] = bar
            self.by_time.setdefault(bar.time, {})[bar.symbol] = bar
            self.by_symbol.setdefault(bar.symbol, []).append(bar)
            touched.add(bar.symbol)
        for symbol in touched:
            self.by_symbol[symbol].sort(key=lambda item: item.time)

    def get(self, symbol, time):
        return self.at.get((symbol, time))

    def symbols_at(self, time):
        return list(self.by_time.get(time, {}))

    def window(self, symbol, start, end):
        """Bars with start < time <= end, one per minute."""
        chosen = {}
        for bar in self.by_symbol.get(symbol, ()):
            if start < bar.time <= end:
                chosen[bar.time] = bar
        return [chosen[time] for time in sorted(chosen)]


def change_ratio(close, previous, final, previous_final):
    """榜单 24h change as a ratio. endpoint_change owns the arithmetic."""
    if final is not True or previous_final is not True:
        return None
    percent, status = endpoint_change(
        [previous, close],
        [0 if finite(previous) else 1, 0 if finite(close) else 1],
        1,
        0,
    )
    if status != "VALID" or percent is None:
        return None
    return percent / 100.0


def is_trigger(ratio):
    return ratio is not None and (
        ratio >= THRESHOLD
        or math.isclose(ratio, THRESHOLD, rel_tol=0.0, abs_tol=TRIGGER_TOLERANCE)
    )


def open_event(state, symbol):
    found = [
        event
        for event in state.events
        if event.symbol == symbol and event.ended_at is None
    ]
    if len(found) > 1:
        raise ValueError(f"More than one open mover event for {symbol}")
    return found[0] if found else None


def latest_closed_minute(now):
    """Newest minute the 6-minute close delay can have closed.

    That minute is not final yet. Finality needs another minute, and only
    after the feature tick has rewritten the row.
    """
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must include a timezone")
    # minute_time rejects seconds. The live clock is not minute-aligned.
    return now.astimezone(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=6
    )


def catch_up_start(processed_through, now):
    """Minute to resume from, and whether a gap longer than 72h was skipped.

    An empty watermark reports the latest closed minute. The live tick does
    not use that result: it waits until backfill sets the watermark. A stored
    watermark older than 72h jumps forward instead of replaying the hole.
    """
    latest = latest_closed_minute(now)
    if processed_through is None:
        return latest, False
    processed = minute_time(processed_through)
    if processed >= latest:
        return None, False
    start = processed + MINUTE
    horizon = latest - CATCH_UP
    if start < horizon:
        return horizon, True
    return start, False


def opening_symbols(state, minute, book, reference_intervals):
    """Symbols whose trigger needs the low/spark lookback before step()."""
    symbols = []
    for symbol in book.symbols_at(minute):
        if reference(reference_intervals, symbol, minute):
            continue
        bar = book.get(symbol, minute)
        previous = book.get(symbol, minute - WINDOW)
        if bar is None or previous is None:
            continue
        ratio = change_ratio(bar.close, previous.close, bar.final, previous.final)
        if not is_trigger(ratio):
            continue
        event = open_event(state, symbol)
        if event is not None and minute - event.last_trigger_at <= MERGE:
            continue
        symbols.append(symbol)
    return symbols


def _usable(value):
    return value is not None and finite(value)


def _end_if_due(event, minute):
    if event is None or event.ended_at is not None:
        return
    if minute >= event.last_trigger_at + TRACK:
        event.status = "ended"
        event.ended_at = event.last_trigger_at + TRACK


def _supersede(event, minute):
    """Close the open cycle so the one-open-event index can take the new one.

    The 7-day clock has not run out. ended_at is this minute, not
    last_trigger_at + 7 days, because the partial unique index forbids two
    open rows and the trigger is already outside the 72h merge.
    """
    event.status = "ended"
    event.ended_at = minute


def _spark_close(event, bar):
    if bar.time.minute != 59 or not bar.final or not _usable(bar.close):
        return
    start = event.low_at - SPARK_LEAD
    if not start <= bar.time < start + SPARK_SPAN:
        return
    label = bar.time.replace(minute=0, second=0, microsecond=0).isoformat()
    if event.spark and event.spark[-1][0] == label:
        event.spark[-1][1] = bar.close
        return
    event.spark.append([label, bar.close])
    if len(event.spark) > SPARK_MAX:
        del event.spark[: len(event.spark) - SPARK_MAX]


def _seed_spark(event, book, minute):
    start = event.low_at - SPARK_LEAD
    for bar in book.window(event.symbol, start - MINUTE, minute):
        _spark_close(event, bar)


def _open(symbol, minute, ratio, bar, book):
    lows = [
        item
        for item in book.window(symbol, minute - LOW_LOOKBACK, minute)
        if item.final and _usable(item.low)
    ]
    if not lows:
        return None
    low = min(lows, key=lambda item: (item.low, item.time))
    highs = [
        item
        for item in book.window(symbol, low.time, minute)
        if item.final and _usable(item.high)
    ]
    if highs:
        peak = max(highs, key=lambda item: (item.high, -item.time.timestamp()))
        peak_at, peak_price = peak.time, peak.high
    elif _usable(bar.high):
        # (low_at, T] is empty when the low is the trigger minute.
        peak_at, peak_price = minute, bar.high
    else:
        return None
    event = Event(
        symbol=symbol,
        opened_at=minute,
        last_trigger_at=minute,
        max_change_24h=ratio,
        low_at=low.time,
        low_price=low.low,
        peak_at=peak_at,
        peak_price=peak_price,
        back_at=None,
        last_at=minute,
        last_price=bar.close if _usable(bar.close) else peak_price,
        status="rising",
        ended_at=None,
    )
    _seed_spark(event, book, minute)
    _seed_trough(event, book, minute)
    return event


def _note_trough(event, minute, low):
    """Lowest final low strictly after the current peak. Ties keep the earlier one."""
    if minute <= event.peak_at or not _usable(low):
        return
    if event.trough_price is None or low < event.trough_price:
        event.trough_at = minute
        event.trough_price = low


def _seed_trough(event, book, minute):
    for item in book.window(event.symbol, event.peak_at, minute):
        if item.final:
            _note_trough(event, item.time, item.low)


def _set_status(event, minute):
    if minute >= event.last_trigger_at + TRACK:
        event.status = "ended"
        event.ended_at = event.last_trigger_at + TRACK
        return
    if event.back_at is not None:
        event.status = "back"
    elif event.peak_at >= minute - RISING:
        event.status = "rising"
    else:
        event.status = "falling"


def _track(event, minute, bar):
    if _usable(bar.high) and bar.high > event.peak_price:
        event.peak_at = minute
        event.peak_price = bar.high
        # A new high is no longer followed by the old back_at or trough.
        event.back_at = None
        event.trough_at = None
        event.trough_price = None
    if (
        event.back_at is None
        and minute > event.peak_at
        and _usable(bar.low)
        and bar.low <= event.low_price
    ):
        event.back_at = minute
    if _usable(bar.close):
        event.last_at = minute
        event.last_price = bar.close
    _note_trough(event, minute, bar.low)
    _spark_close(event, bar)
    _set_status(event, minute)


def _apply_symbol(state, minute, symbol, book, reference_intervals):
    event = open_event(state, symbol)
    if reference(reference_intervals, symbol, minute):
        _end_if_due(event, minute)
        return
    bar = book.get(symbol, minute)
    if bar is None or not bar.final:
        _end_if_due(event, minute)
        return
    previous = book.get(symbol, minute - WINDOW)
    ratio = None
    if previous is not None:
        ratio = change_ratio(bar.close, previous.close, bar.final, previous.final)
    if is_trigger(ratio):
        if event is not None and minute - event.last_trigger_at <= MERGE:
            event.last_trigger_at = minute
            event.max_change_24h = max(event.max_change_24h, ratio)
        else:
            opened = _open(symbol, minute, ratio, bar, book)
            if opened is not None:
                if event is not None:
                    _supersede(event, minute)
                state.events.append(opened)
                event = opened
    if event is not None and event.ended_at is None:
        _track(event, minute, bar)


def step(state, minute, book, reference_intervals):
    """Apply one minute. A minute at or before processed_through is a no-op."""
    minute = minute_time(minute)
    if state.processed_through is not None and minute <= state.processed_through:
        return state
    symbols = set(book.symbols_at(minute))
    symbols.update(event.symbol for event in state.events if event.ended_at is None)
    for symbol in sorted(symbols):
        _apply_symbol(state, minute, symbol, book, reference_intervals)
    state.processed_through = minute
    return state


def fold(
    bars, reference_intervals, *, state=None, process_from=None, process_until=None
):
    """Step every clock minute in the span. Holes still reach step().

    Without bounds the span is the first bar through the last bar. Bounds are
    inclusive at process_from and exclusive at process_until, so a chunk can
    hold lookback bars without reprocessing them. An empty input stays empty.
    """
    state = state.clone() if state is not None else State([])
    book = Book(bars)
    times = sorted(book.by_time)
    if process_from is None and process_until is None:
        if not times:
            return state
        start, stop = times[0], times[-1] + MINUTE
    else:
        if process_from is None:
            if not times:
                return state
            start = times[0]
        else:
            start = minute_time(process_from)
        if process_until is None:
            if not times:
                return state
            stop = times[-1] + MINUTE
        else:
            stop = minute_time(process_until)
    minute = start
    while minute < stop:
        step(state, minute, book, reference_intervals)
        minute += MINUTE
    return state


def fold_chunked(
    bars,
    reference_intervals,
    *,
    chunk=timedelta(hours=6),
    lookback=LOOKBACK,
):
    """fold() in 6h chunks. Each chunk keeps the lookback the engine reads."""
    if not bars:
        return State([])
    start = min(bar.time for bar in bars)
    end = max(bar.time for bar in bars) + MINUTE
    state = State([])
    cursor = minute_time(start)
    while cursor < end:
        stop = min(cursor + chunk, end)
        window = [bar for bar in bars if cursor - lookback <= bar.time < stop]
        state = fold(
            window,
            reference_intervals,
            state=state,
            process_from=cursor,
            process_until=stop,
        )
        cursor = stop
    return state
