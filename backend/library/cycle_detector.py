"""Detect directional cycles over available, timestamped hourly observations."""

from collections import deque
from dataclasses import dataclass
from datetime import datetime
from math import fsum, isclose, isfinite

from backend.features.hourly import HOUR
from backend.opportunities.phase_hourly import BASE_HOURS, BASE_MIN_CLOSES

DAY = 24 * HOUR
ROUND_TRIP_TAIL = 48 * HOUR
BRIEF_CRASH_MAX_HOURS = 6


def price(value):
    return value is not None and value > 0 and isfinite(value)


def ready_before(rows, start, complete_from):
    """Check whether the prefetched history contains a complete ready comparator."""
    closes = deque()
    for row in rows:
        stamp = row["hour"]
        if stamp >= start:
            break
        while closes and closes[0] < stamp - BASE_HOURS * HOUR:
            closes.popleft()
        if price(row["close"]):
            if stamp >= complete_from and len(closes) >= BASE_MIN_CLOSES:
                return True
            closes.append(stamp)
    return False


@dataclass
class Cycle:
    symbol: str
    direction: str
    start_at: datetime
    start_price: float
    trigger_at: datetime
    extreme_at: datetime
    extreme_price: float
    base30: float | None
    end_at: datetime | None = None
    end_reason: str | None = None
    evaluated_at: datetime | None = None
    id: int | None = None
    low_at: datetime | None = None
    low_price: float | None = None
    below_count: int = 0

    @property
    def kind(self):
        return "fast" if self.extreme_at - self.start_at <= DAY else "multi"

    @property
    def status(self):
        if self.end_reason in ("stale", "unverified"):
            return "abandoned"
        return "complete" if self.end_at is not None else "open"

    @property
    def move_pct(self):
        return self.extreme_price / self.start_price - 1

    @property
    def fall_pct(self):
        if self.low_price is None:
            return None
        return 100 * (1 - self.low_price / self.extreme_price)

    @property
    def hours_up(self):
        return (self.extreme_at - self.start_at) / HOUR

    @property
    def hours_down(self):
        return None if self.low_at is None else (self.low_at - self.extreme_at) / HOUR

    def observe(
        self,
        row,
        *,
        rt_tail=None,
        rt_reached: bool = False,
        split_on_new_high: bool = False,
    ):
        stamp, close, high = row["hour"], row["close"], row["high"]
        self.evaluated_at = stamp
        deadline = self.extreme_at + 30 * DAY
        halfway = (self.start_price + self.extreme_price) / 2
        if stamp > deadline and (self.low_price is None or self.low_price > halfway):
            self.end_reason, self.end_at = "stale", deadline
            return rt_reached, None
        if price(high) and high > self.extreme_price:
            if (
                rt_reached
                and split_on_new_high
                and self.low_at is not None
                and self.below_count > BRIEF_CRASH_MAX_HOURS
            ):
                self.end_reason, self.end_at = "round_trip", self.low_at
                return rt_reached, high
            self.extreme_at, self.extreme_price = stamp, high
            self.low_at = self.low_price = None
            rt_reached = False
            self.below_count = 0
        if stamp <= self.extreme_at:
            return rt_reached, None

        self.observe_low(row)
        halfway = (self.start_price + self.extreme_price) / 2
        if rt_tail is None:
            if price(close) and close <= self.start_price:
                self.end_reason, self.end_at = "round_trip", stamp
            elif self.low_price is not None and self.low_price <= halfway:
                if stamp - self.low_at >= 3 * DAY:
                    self.end_reason, self.end_at = "settled", self.low_at
            elif stamp - self.extreme_at >= 30 * DAY:
                self.end_reason, self.end_at = "stale", stamp
            return False, None

        if price(close) and close <= self.start_price:
            rt_reached = True
            self.below_count += 1
        if rt_reached:
            if self.low_at is not None and (
                stamp - self.low_at >= rt_tail or stamp - self.extreme_at >= 30 * DAY
            ):
                self.end_reason, self.end_at = "round_trip", self.low_at
        elif self.low_price is not None and self.low_price <= halfway:
            if stamp - self.low_at >= 3 * DAY:
                self.end_reason, self.end_at = "settled", self.low_at
        elif stamp - self.extreme_at >= 30 * DAY:
            self.end_reason, self.end_at = "stale", stamp
        return rt_reached, None

    def observe_low(self, row):
        low = row["low"] if price(row["low"]) else row["close"]
        if price(low) and (self.low_price is None or low < self.low_price):
            self.low_at, self.low_price = row["hour"], low


def detect(
    symbol,
    rows,
    *,
    start=None,
    existing=(),
    complete_from=None,
    use_base_trigger: bool = True,
    rt_tail=None,
    split_on_new_high: bool = False,
):
    """Yield new cycles and updated open cycles in chronological event order."""
    closes, recent = deque(), deque()
    anchors = deque()
    total = 0.0
    prior_base = prior_daily = None
    cycle = next(
        (item for item in existing if item.direction == "up" and item.end_at is None),
        None,
    )
    rt_reached = False
    if rt_tail is not None and cycle is not None:
        cycle.below_count = 0
    ended = deque(
        item for item in existing if item.direction == "up" and item.end_at is not None
    )

    for row in rows:
        stamp, close = row["hour"], row["close"]
        while closes and closes[0][0] < stamp - BASE_HOURS * HOUR:
            total -= closes.popleft()[1]
        while recent and recent[0]["hour"] < stamp - DAY:
            recent.popleft()

        valid = price(close)
        base = (
            total / len(closes)
            if len(closes) >= BASE_MIN_CLOSES
            and (complete_from is None or stamp >= complete_from)
            else None
        )
        if valid and base is not None and isclose(close, 1.3 * base, rel_tol=1e-12):
            base = fsum(value for _, value in closes) / len(closes)
        while anchors and anchors[0]["hour"] < stamp - DAY:
            anchors.popleft()
        anchor = anchors[0] if anchors else None
        base_trigger = daily_trigger = False
        if valid and base is not None:
            above = close >= 1.3 * base
            base_trigger = use_base_trigger and above and prior_base is False
            prior_base = above
        if valid and anchor is not None:
            above = close >= 1.2 * anchor["low"]
            daily_trigger = above and prior_daily is False
            prior_daily = above
        elif valid:
            prior_daily = None

        if (
            rt_tail is not None
            and cycle is not None
            and cycle.evaluated_at is not None
            and stamp >= cycle.trigger_at
            and cycle.extreme_at < stamp <= cycle.evaluated_at
            and valid
            and close <= cycle.start_price
        ):
            rt_reached = True
            cycle.below_count += 1

        while ended and (ended[0].evaluated_at or ended[0].end_at) < stamp:
            ended.popleft()
        in_range = start is None or stamp >= start
        already_processed = ended and ended[0].trigger_at <= stamp
        if in_range and not already_processed:
            if cycle is None and anchor is not None and (base_trigger or daily_trigger):
                rt_reached = False
                cycle = Cycle(
                    symbol,
                    "up",
                    anchor["hour"],
                    anchor["low"],
                    stamp,
                    anchor["hour"],
                    anchor["low"],
                    base,
                )
                for bar in recent:
                    value = bar["high"]
                    if (
                        bar["hour"] >= cycle.start_at
                        and price(value)
                        and value > cycle.extreme_price
                    ):
                        cycle.extreme_at, cycle.extreme_price = bar["hour"], value
                for bar in recent:
                    if bar["hour"] > cycle.extreme_at:
                        cycle.observe_low(bar)

            if cycle is not None and (
                cycle.evaluated_at is None or stamp > cycle.evaluated_at
            ):
                rt_reached, split_high = cycle.observe(
                    row,
                    rt_tail=rt_tail,
                    rt_reached=rt_reached,
                    split_on_new_high=split_on_new_high,
                )
                if cycle.end_at is not None:
                    prev = cycle
                    yield prev
                    cycle = None
                    rt_reached = False
                    if split_high is not None:
                        cycle = Cycle(
                            symbol,
                            "up",
                            prev.low_at,
                            prev.low_price,
                            stamp,
                            stamp,
                            split_high,
                            base,
                            evaluated_at=stamp,
                        )

        if valid:
            total += close
            closes.append((stamp, close))
        recent.append(row)
        low = row["low"]
        if price(low):
            while anchors and anchors[-1]["low"] > low:
                anchors.pop()
            anchors.append(row)

    if cycle is not None:
        yield cycle
