"""Detect directional cycles over available, timestamped hourly observations."""

from collections import deque
from dataclasses import dataclass
from datetime import datetime
from math import fsum, isclose, isfinite

from backend.features.hourly import HOUR
from backend.opportunities.phase_hourly import BASE_HOURS, BASE_MIN_CLOSES

DAY = 24 * HOUR
DIRECTIONS = ("up", "down")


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

    @property
    def kind(self):
        return "fast" if self.extreme_at - self.start_at <= DAY else "multi"

    @property
    def status(self):
        return "closed" if self.end_at is not None else "open"

    @property
    def move_pct(self):
        return self.extreme_price / self.start_price - 1

    def observe(self, row, sign, extreme):
        stamp, close = row["hour"], row["close"]
        self.evaluated_at = stamp
        if price(extreme) and sign * extreme > sign * self.extreme_price:
            self.extreme_at, self.extreme_price = stamp, extreme

        retrace = self.start_price + 0.1 * (self.extreme_price - self.start_price)
        if price(close) and sign * close <= sign * retrace:
            self.end_reason = "retrace"
        elif stamp - self.extreme_at >= 7 * DAY:
            self.end_reason = "stale"
        if self.end_reason:
            self.end_at = stamp


def detect(symbol, rows, *, start=None, existing=(), complete_from=None):
    """Yield new cycles and updated open cycles in chronological event order."""
    closes, recent = deque(), deque()
    anchors = {key: deque() for key in ("low", "high")}
    total = 0.0
    prior_base = dict.fromkeys(DIRECTIONS)
    prior_daily = dict.fromkeys(DIRECTIONS)
    active = {cycle.direction: cycle for cycle in existing if cycle.end_at is None}
    closed = {direction: deque() for direction in DIRECTIONS}
    for cycle in existing:
        if cycle.end_at is not None:
            closed[cycle.direction].append(cycle)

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
        if (
            valid
            and base is not None
            and any(
                isclose(close, factor * base, rel_tol=1e-12) for factor in (1.3, 0.7)
            )
        ):
            base = fsum(value for _, value in closes) / len(closes)
        in_range = start is None or stamp >= start

        for direction, sign, origin, extreme, base_factor, daily_factor in (
            ("up", 1, "low", "high", 1.3, 1.2),
            ("down", -1, "high", "low", 0.7, 0.8),
        ):
            candidates = anchors[origin]
            while candidates and candidates[0]["hour"] < stamp - DAY:
                candidates.popleft()
            anchor = candidates[0] if candidates else None
            base_trigger = daily_trigger = False
            if valid and base is not None:
                above = sign * close >= sign * base_factor * base
                base_trigger = above and prior_base[direction] is False
                prior_base[direction] = above
            if valid:
                if anchor is not None:
                    above = sign * close >= sign * daily_factor * anchor[origin]
                    daily_trigger = above and prior_daily[direction] is False
                    prior_daily[direction] = above
                else:
                    prior_daily[direction] = None
            if not in_range:
                continue

            ended = closed[direction]
            while ended and ended[0].end_at < stamp:
                ended.popleft()
            if ended and ended[0].trigger_at <= stamp:
                continue

            cycle = active.get(direction)
            if cycle is None and anchor is not None and (base_trigger or daily_trigger):
                cycle = Cycle(
                    symbol,
                    direction,
                    anchor["hour"],
                    anchor[origin],
                    stamp,
                    anchor["hour"],
                    anchor[origin],
                    base,
                )
                for bar in recent:
                    value = bar[extreme]
                    if (
                        bar["hour"] >= cycle.start_at
                        and price(value)
                        and sign * value > sign * cycle.extreme_price
                    ):
                        cycle.extreme_at, cycle.extreme_price = bar["hour"], value
                active[direction] = cycle

            if cycle is None or (
                cycle.evaluated_at is not None and stamp <= cycle.evaluated_at
            ):
                continue
            cycle.observe(row, sign, row[extreme])
            if cycle.end_at is not None:
                yield active.pop(direction)

        if valid:
            total += close
            closes.append((stamp, close))
        recent.append(row)
        for key, sign in (("low", 1), ("high", -1)):
            value = row[key]
            if not price(value):
                continue
            candidates = anchors[key]
            while candidates and sign * candidates[-1][key] > sign * value:
                candidates.pop()
            candidates.append(row)

    yield from active.values()
