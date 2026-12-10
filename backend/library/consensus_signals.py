"""Read side of the hourly consensus scan: one hour of signals for the 机会 page."""

import json
from collections import defaultdict
from datetime import datetime
from typing import Literal

from pydantic import BaseModel

from backend.library.consensus import agrees
from backend.library.consensus_scan import live_rates

LATEST_SQL = "SELECT max(hour) FROM consensus_scans"
PREV_SQL = "SELECT max(hour) FROM consensus_scans WHERE hour < $1"
NEXT_SQL = "SELECT min(hour) FROM consensus_scans WHERE hour > $1"
SCAN_SQL = """
SELECT s.run_id, r.created_at, r.prompt_version
FROM consensus_scans s JOIN consensus_runs r ON r.id = s.run_id
WHERE s.hour = $1
ORDER BY s.scanned_at DESC
LIMIT 1
"""
CONDITIONS_SQL = """
SELECT id, ordinal, name, side, clauses, verdict, stats, enabled,
       support_case_ids
FROM consensus_conditions
WHERE run_id = $1
ORDER BY ordinal
"""
SIGNALS_SQL = """
SELECT symbol, condition_id, side, enabled, actual, episode_start,
       streak_hours, backfill, max_up, max_down, up20, down20, outcome_at,
       trade_kind, trade_ret
FROM consensus_signals
WHERE run_id = $1 AND hour = $2
"""
LIVE_SQL = """
SELECT condition_id, episode_start, backfill, outcome_at, up20, down20,
       trade_at, trade_kind, trade_ret
FROM consensus_signals
WHERE run_id = $1 AND episode_start AND NOT backfill
  AND (outcome_at IS NOT NULL OR trade_kind IS NOT NULL)
"""
RANKS_SQL = """
SELECT DISTINCT ON (symbol, kind) symbol, kind, rank
FROM opportunity_predictions
WHERE hour = $1 AND rank IS NOT NULL AND kind IN ('up', 'move')
ORDER BY symbol, kind, model_version DESC
"""
CASES_SQL = "SELECT id, symbol FROM library_cases WHERE id = ANY($1::uuid[])"
RANK_KIND = {"long": "up", "short": "move"}
CASE_LIMIT = 3


class RunView(BaseModel):
    id: str
    created_at: datetime
    prompt_version: str | None


class BaseView(BaseModel):
    up20: float | None
    down20: float | None


class RateView(BaseModel):
    n: int
    up20: float | None
    down20: float | None
    tp_rate: float | None = None
    sl_rate: float | None = None
    ev: float | None = None
    outcome_n: int | None = None


class TradeView(BaseModel):
    kind: Literal["tp", "sl", "time"]
    ret: float


class ClauseView(BaseModel):
    feature: str
    op: str
    value: float
    actual: float | None


class RankView(BaseModel):
    kind: str
    rank: int


class OutcomeView(BaseModel):
    max_up: float | None
    max_down: float | None
    up20: bool | None
    down20: bool | None


class CaseView(BaseModel):
    id: str
    symbol: str


class SignalView(BaseModel):
    symbol: str
    condition_id: str
    name: str
    side: str
    enabled: bool  # the condition's current switch
    enabled_at_scan: bool
    verdict: str | None
    agrees: bool
    history: RateView
    live: RateView
    clauses: list[ClauseView]
    streak_hours: int
    episode_start: bool
    backfill: bool
    rank: RankView | None
    outcome: OutcomeView | None
    trade: TradeView | None
    cases: list[CaseView]


class ConsensusSignalsResponse(BaseModel):
    hour: datetime | None
    prev_hour: datetime | None
    next_hour: datetime | None
    scanned: bool
    run: RunView | None
    base: BaseView | None
    enabled_count: int
    condition_count: int
    signals: list[SignalView]


def _json(value):
    return json.loads(value) if isinstance(value, str) else value


def _history(stats):
    stats = stats if isinstance(stats, dict) else {}
    return RateView(
        n=int(stats.get("n") or 0),
        up20=stats.get("up20"),
        down20=stats.get("down20"),
        tp_rate=stats.get("tp_rate"),
        sl_rate=stats.get("sl_rate"),
        ev=stats.get("ev"),
    )


def _base(conditions):
    for item in conditions:
        stats = item["stats"]
        base = stats.get("base") if isinstance(stats, dict) else None
        if isinstance(base, dict):
            return BaseView(up20=base.get("up20"), down20=base.get("down20"))
    return None


def _empty(hour, prev_hour, next_hour):
    return ConsensusSignalsResponse(
        hour=hour,
        prev_hour=prev_hour,
        next_hour=next_hour,
        scanned=False,
        run=None,
        base=None,
        enabled_count=0,
        condition_count=0,
        signals=[],
    )


def _outcome(row):
    if row["outcome_at"] is None:
        return None
    return OutcomeView(
        max_up=row["max_up"],
        max_down=row["max_down"],
        up20=row["up20"],
        down20=row["down20"],
    )


def _clauses(clauses, actual):
    items = []
    for clause in clauses:
        value = actual.get(clause["feature"])
        items.append(
            ClauseView(
                feature=clause["feature"],
                op=clause["op"],
                value=float(clause["value"]),
                actual=None if value is None else float(value),
            )
        )
    return items


def _order(signal, position):
    return (
        not signal.enabled,
        not signal.episode_start,
        position[signal.condition_id],
        signal.symbol,
    )


async def read_signals(db, hour):
    """Signals of ``hour``, or of the latest scanned hour when it is None."""
    chosen = hour if hour is not None else await db.fetchval(LATEST_SQL)
    if chosen is None:
        return _empty(None, None, None)
    prev_hour = await db.fetchval(PREV_SQL, chosen)
    next_hour = await db.fetchval(NEXT_SQL, chosen)
    scan = await db.fetchrow(SCAN_SQL, chosen)
    if scan is None:
        return _empty(chosen, prev_hour, next_hour)
    run_id = scan["run_id"]
    found = [dict(row) for row in await db.fetch(CONDITIONS_SQL, run_id)]
    for item in found:
        item["clauses"] = _json(item["clauses"]) or []
        item["stats"] = _json(item["stats"])
    by_id = {item["id"]: item for item in found}
    position = {item["id"]: item["ordinal"] for item in found}
    stored = await db.fetch(SIGNALS_SQL, run_id, chosen)
    live_rows = defaultdict(list)
    for row in await db.fetch(LIVE_SQL, run_id):
        live_rows[row["condition_id"]].append(dict(row))
    live_by_condition = {
        condition_id: RateView(**live_rates(live_rows[condition_id]))
        for condition_id in by_id
    }
    ranks = {}
    for row in await db.fetch(RANKS_SQL, chosen):
        ranks[(row["symbol"], row["kind"])] = int(row["rank"])
    case_ids = []
    for item in found:
        case_ids.extend(item["support_case_ids"] or [])
    symbols = {}
    if case_ids:
        for row in await db.fetch(CASES_SQL, case_ids):
            symbols[row["id"]] = row["symbol"]
    signals = []
    for row in stored:
        item = by_id.get(row["condition_id"])
        if item is None:
            continue
        kind = RANK_KIND[row["side"]]
        rank = ranks.get((row["symbol"], kind))
        cases = [
            CaseView(id=str(case), symbol=symbols[case])
            for case in (item["support_case_ids"] or [])
            if case in symbols
        ][:CASE_LIMIT]
        actual = _json(row["actual"]) or {}
        signals.append(
            SignalView(
                symbol=row["symbol"],
                condition_id=str(item["id"]),
                name=item["name"],
                side=row["side"],
                enabled=bool(item["enabled"]),
                enabled_at_scan=bool(row["enabled"]),
                verdict=item["verdict"],
                agrees=agrees(item["verdict"], row["side"]),
                history=_history(item["stats"]),
                live=live_by_condition[item["id"]],
                clauses=_clauses(item["clauses"], actual),
                streak_hours=row["streak_hours"],
                episode_start=bool(row["episode_start"]),
                backfill=bool(row["backfill"]),
                rank=None if rank is None else RankView(kind=kind, rank=rank),
                outcome=_outcome(row),
                trade=None if row.get("trade_kind") is None else TradeView(
                    kind=row["trade_kind"], ret=row["trade_ret"]
                ),
                cases=cases,
            )
        )
    ordering = {str(key): value for key, value in position.items()}
    signals.sort(key=lambda signal: _order(signal, ordering))
    return ConsensusSignalsResponse(
        hour=chosen,
        prev_hour=prev_hour,
        next_hour=next_hour,
        scanned=True,
        run=RunView(
            id=str(run_id),
            created_at=scan["created_at"],
            prompt_version=scan["prompt_version"],
        ),
        base=_base(found),
        enabled_count=sum(1 for item in found if item["enabled"]),
        condition_count=len(found),
        signals=signals,
    )
