"""Causal exit-signal definitions, precedence, live queries, and shadow replay.

Top signals are EXIT signals for held long positions (never entry candidates).
Precedence (after exchange TP10/SL5, before 48h time exit):
    top_watch > lit > t1_blowoff > t4_long_crowd > t3_broke
    > t2_post_short > hint_avoid > past_top

T3 platform (while holding >= 0.90 * H) is a warning badge only; market exit
triggers on T3 broke (clear_reason = 'broke').
"""

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from backend.opportunities.common import (
    MINUTE,
    finite,
    floor_minute,
    is_hint_avoid,
)

EXIT_PRECEDENCE: tuple[str, ...] = (
    "top_watch",
    "lit",
    "t1_blowoff",
    "t4_long_crowd",
    "t3_broke",
    "t2_post_short",
    "hint_avoid",
    "past_top",
)
EXIT_RANK: dict[str, int] = {sig: idx for idx, sig in enumerate(EXIT_PRECEDENCE)}

EXIT_SIGNAL_LABELS: dict[str, str] = {
    "top_watch": "见顶观察",
    "lit": "红灯",
    "t1_blowoff": "T1 爆空尖顶",
    "t4_long_crowd": "T4 多头拥挤见顶",
    "t3_broke": "T3 平台破位",
    "t2_post_short": "T2 空头拥挤·加仓",
    "hint_avoid": "别碰",
    "past_top": "已过顶",
    "t3_platform": "T3 高位平台",
}

ENTRY_BAN_WINDOW = timedelta(hours=1)
T3_BROKE_LIVE_WINDOW = timedelta(hours=48)
SLOT_MINUTE_FRESHNESS = timedelta(minutes=10)
FORCE_CUSTOM_PLAN_SQL = "SET LOCAL plan_cache_mode = force_custom_plan"

LIVE_TOP_WATCH_SQL = """
SELECT symbol, signal_at
FROM top_watch_signals
WHERE symbol = ANY($1::text[]) AND signal_at >= $2 AND signal_at <= $3
ORDER BY signal_at DESC
"""

LIVE_TOP_WARNING_EVENTS_SQL = """
SELECT symbol, lit_at
FROM top_warning_events
WHERE symbol = ANY($1::text[]) AND cleared_at IS NULL AND lit_at <= $2
ORDER BY lit_at DESC
"""

LIVE_TOP_WARNING_STATE_SQL = """
SELECT symbol, state, updated_at, minute_at
FROM top_warning_live
WHERE symbol = ANY($1::text[]) AND updated_at >= $2 AND minute_at >= $2
"""

LIVE_CYCLE_TOP_EVENTS_SQL = """
SELECT symbol, type, first_at, cleared_at, clear_reason
FROM cycle_type_events
WHERE symbol = ANY($1::text[])
  AND kind = 'top'
  AND (
      (cleared_at IS NULL AND type IN (
          't1_blowoff', 't2_post_short', 't3_platform', 't4_long_crowd'
      ))
      OR (type = 't3_platform' AND clear_reason = 'broke' AND cleared_at >= $2)
  )
"""

LIVE_MINUTE_AVOID_SQL = """
SELECT DISTINCT ON (symbol) symbol, time,
    CASE WHEN funding_status = 'VALID' THEN funding_rate END AS funding,
    CASE WHEN account_ls_status = 'VALID' THEN account_ls_ratio END AS ls
FROM market_features_1m
WHERE symbol = ANY($1::text[]) AND time >= $2 AND time <= $3
  AND price_close > 0 AND price_close < 'Infinity'
ORDER BY symbol, time DESC
"""

HIST_TOP_WATCH_SQL = """
SELECT symbol, signal_at AS event_at
FROM top_watch_signals
WHERE symbol = ANY($1::text[]) AND signal_at > $2 AND signal_at <= $3
"""

HIST_TOP_WARNING_SQL = """
SELECT symbol, lit_at AS event_at
FROM top_warning_events
WHERE symbol = ANY($1::text[]) AND lit_at > $2 AND lit_at <= $3
"""

HIST_CYCLE_TOP_SQL = """
SELECT symbol, type, first_at, cleared_at, clear_reason
FROM cycle_type_events
WHERE symbol = ANY($1::text[])
  AND kind = 'top'
  AND (
      (type IN ('t1_blowoff', 't2_post_short', 't4_long_crowd')
       AND first_at > $2 AND first_at <= $3)
      OR (type = 't3_platform' AND clear_reason = 'broke'
          AND cleared_at > $2 AND cleared_at <= $3)
  )
"""

HIST_EXIT_OBS_SQL = """
SELECT symbol, signal, event_at
FROM jev_exit_observations
WHERE symbol = ANY($1::text[]) AND event_at > $2 AND event_at <= $3
"""

INSERT_EXIT_OBS_SQL = """
INSERT INTO jev_exit_observations (symbol, signal, event_at)
VALUES ($1, $2, $3)
ON CONFLICT (symbol, signal, event_at) DO NOTHING
"""


@dataclass(frozen=True)
class ExitTrigger:
    signal: str
    event_at: datetime

    @property
    def priority(self) -> int:
        return EXIT_RANK.get(self.signal, 999)

    @property
    def label(self) -> str:
        return EXIT_SIGNAL_LABELS.get(self.signal, self.signal)

    @property
    def exit_bar_time(self) -> datetime:
        return floor_minute(self.event_at) + MINUTE


@dataclass
class LiveExitState:
    triggers: list[ExitTrigger] = field(default_factory=list)
    t3_platform_warning: bool = False


def exit_signal_label(signal: str | None) -> str | None:
    if not signal:
        return None
    return EXIT_SIGNAL_LABELS.get(signal, signal)


def pick_highest_priority_exit(
    triggers: list[ExitTrigger], *, after: datetime | None = None
) -> ExitTrigger | None:
    """Return the highest-precedence exit signal strictly after ``after``."""
    eligible = [
        t
        for t in triggers
        if t.signal in EXIT_RANK and (after is None or t.event_at > after)
    ]
    if not eligible:
        return None
    return min(eligible, key=lambda t: (t.priority, t.event_at))


def find_earliest_causal_exit(
    triggers: list[ExitTrigger], *, after: datetime, until: datetime
) -> ExitTrigger | None:
    """For shadow replay: earliest exit signal strictly in ``(after, until]``."""
    eligible = [
        t for t in triggers if t.signal in EXIT_RANK and after < t.event_at <= until
    ]
    if not eligible:
        return None
    return min(eligible, key=lambda t: (t.event_at, t.priority))


async def evaluate_live_exit_signals(
    db, symbols: list[str], now: datetime, *, lookback: timedelta = T3_BROKE_LIVE_WINDOW
) -> dict[str, LiveExitState]:
    """Query live exit signals and T3 warning state for the requested symbols."""
    syms = sorted(set(symbols))
    out: dict[str, LiveExitState] = {s: LiveExitState() for s in syms}
    if not syms:
        return out

    tw_rows = await db.fetch(LIVE_TOP_WATCH_SQL, syms, now - lookback, now)
    for row in tw_rows:
        out[row["symbol"]].triggers.append(
            ExitTrigger(signal="top_watch", event_at=row["signal_at"])
        )

    lit_rows = await db.fetch(LIVE_TOP_WARNING_EVENTS_SQL, syms, now)
    lit_syms: set[str] = set()
    for row in lit_rows:
        lit_syms.add(row["symbol"])
        out[row["symbol"]].triggers.append(
            ExitTrigger(signal="lit", event_at=row["lit_at"])
        )

    top_rows = await db.fetch(LIVE_CYCLE_TOP_EVENTS_SQL, syms, now - lookback)
    for row in top_rows:
        sym = row["symbol"]
        ctype = row["type"]
        if ctype == "t3_platform":
            if row["cleared_at"] is None:
                out[sym].t3_platform_warning = True
            elif row["clear_reason"] == "broke" and row["cleared_at"] is not None:
                out[sym].triggers.append(
                    ExitTrigger(signal="t3_broke", event_at=row["cleared_at"])
                )
        elif row["cleared_at"] is None and ctype in EXIT_RANK:
            out[sym].triggers.append(
                ExitTrigger(signal=ctype, event_at=row["first_at"])
            )

    warn_rows = await db.fetch(
        LIVE_TOP_WARNING_STATE_SQL, syms, now - SLOT_MINUTE_FRESHNESS
    )
    warn_by_sym = {row["symbol"]: row for row in warn_rows}
    in_tx = not hasattr(db, "is_in_transaction") or db.is_in_transaction()
    if in_tx:
        await db.execute(FORCE_CUSTOM_PLAN_SQL)
        min_rows = await db.fetch(
            LIVE_MINUTE_AVOID_SQL, syms, now - SLOT_MINUTE_FRESHNESS, now
        )
    else:
        async with db.transaction():
            await db.execute(FORCE_CUSTOM_PLAN_SQL)
            min_rows = await db.fetch(
                LIVE_MINUTE_AVOID_SQL, syms, now - SLOT_MINUTE_FRESHNESS, now
            )
    min_by_sym = {row["symbol"]: row for row in min_rows}

    for sym in syms:
        warn = warn_by_sym.get(sym)
        if warn is None:
            continue
        state = warn["state"]
        event_at = warn["minute_at"] or warn["updated_at"] or now
        if state == "lit" and sym not in lit_syms:
            out[sym].triggers.append(ExitTrigger(signal="lit", event_at=event_at))
        if state == "past_top":
            m = min_by_sym.get(sym)
            funding = finite(m["funding"]) if m else None
            ls = finite(m["ls"]) if m else None
            if is_hint_avoid(sym, is_past_top=True, funding=funding, ls=ls):
                out[sym].triggers.append(
                    ExitTrigger(signal="hint_avoid", event_at=event_at)
                )
            out[sym].triggers.append(ExitTrigger(signal="past_top", event_at=event_at))

    return out


async def record_live_exit_observations(
    db, live_states: dict[str, LiveExitState]
) -> int:
    """Persist live-computed hint_avoid/past_top triggers for causal shadow replay."""
    count = 0
    for sym, state in live_states.items():
        for trig in state.triggers:
            if trig.signal in ("hint_avoid", "past_top"):
                await db.execute(
                    INSERT_EXIT_OBS_SQL, sym, trig.signal, floor_minute(trig.event_at)
                )
                count += 1
    return count


async def load_historical_exit_events(
    db, symbols: list[str], start_at: datetime, end_at: datetime
) -> dict[str, list[ExitTrigger]]:
    """Load persisted causal exit events strictly in ``(start_at, end_at]``."""
    syms = sorted(set(symbols))
    out: dict[str, list[ExitTrigger]] = defaultdict(list)
    if not syms or end_at <= start_at:
        return out

    for row in await db.fetch(HIST_TOP_WATCH_SQL, syms, start_at, end_at):
        out[row["symbol"]].append(
            ExitTrigger(signal="top_watch", event_at=row["event_at"])
        )
    for row in await db.fetch(HIST_TOP_WARNING_SQL, syms, start_at, end_at):
        out[row["symbol"]].append(ExitTrigger(signal="lit", event_at=row["event_at"]))
    for row in await db.fetch(HIST_CYCLE_TOP_SQL, syms, start_at, end_at):
        ctype = row["type"]
        if ctype == "t3_platform" and row["clear_reason"] == "broke":
            out[row["symbol"]].append(
                ExitTrigger(signal="t3_broke", event_at=row["cleared_at"])
            )
        elif ctype in EXIT_RANK:
            out[row["symbol"]].append(
                ExitTrigger(signal=ctype, event_at=row["first_at"])
            )
    for row in await db.fetch(HIST_EXIT_OBS_SQL, syms, start_at, end_at):
        if row["signal"] in EXIT_RANK:
            out[row["symbol"]].append(
                ExitTrigger(signal=row["signal"], event_at=row["event_at"])
            )
    return out
