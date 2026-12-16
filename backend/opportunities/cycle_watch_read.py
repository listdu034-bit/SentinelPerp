"""Read active squeeze danger tags and last 60 days of rocket fade paper signals."""

import json
from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel

SqueezeKind = Literal["pump", "fall"]
SqueezeType = Literal["s1_slow", "s2_rocket", "s3_retail_long"]
RiseType = Literal["s1_slow", "s2_rocket", "s3_retail_long", "s4_build"]
TopType = Literal["t1_blowoff", "t2_post_short", "t3_platform", "t4_long_crowd"]
TypeEventKind = Literal["rise", "top"]
RocketStatus = Literal["pending", "filled", "no_fill", "scored", "censored"]
ExitReason = Literal["sl", "time"]


class ActiveCycleType(BaseModel):
    id: int
    symbol: str
    cycle_id: int
    kind: TypeEventKind
    type: RiseType | TopType
    first_at: datetime
    price_at: float
    ref_high: float
    ref_high_at: datetime
    metrics: dict | None = None


class ActiveSqueeze(BaseModel):
    id: int
    symbol: str
    cycle_id: int
    kind: SqueezeKind = "pump"
    squeeze_type: SqueezeType | None = None
    metrics: dict | None = None
    on_at: datetime
    funding_bps: float
    retail_ls: float | None
    basis_bps: float | None


class RocketSignal(BaseModel):
    id: int
    cycle_id: int
    symbol: str
    anchor_at: datetime
    fill_at: datetime | None
    price: float | None
    rise_pct: float
    hours_up: float
    funding_bps: float | None
    retail_ls: float | None
    oi_change_pct: float | None
    blocked: bool
    status: RocketStatus
    x1_ret: float | None
    x1_exit_at: datetime | None
    x1_reason: ExitReason | None
    x1_censored: bool
    x2_ret: float | None
    x2_censored: bool
    max_up_72h: float | None
    max_down_72h: float | None
    rand_x1_ret: float | None
    rand_x2_ret: float | None
    rand_forced: int | None
    scored_at: datetime | None


class RocketTally(BaseModel):
    n: int
    scored: int
    mean_x1: float | None
    mean_x2: float | None
    mean_rand_x1: float | None
    mean_rand_x2: float | None
    win_share_x1: float | None


class CycleWatch(BaseModel):
    active_squeeze: list[ActiveSqueeze]
    rockets: list[RocketSignal]
    tally: RocketTally
    blocked_tally: RocketTally


def _mean(values):
    return sum(values) / len(values) if values else None


def _tally(signals):
    scored = [s for s in signals if s.status == "scored"]
    x1 = [s.x1_ret for s in scored if s.x1_ret is not None]
    x2 = [s.x2_ret for s in scored if s.x2_ret is not None]
    rand_x1 = [
        s.rand_x1_ret
        for s in scored
        if s.x1_ret is not None and s.rand_x1_ret is not None
    ]
    rand_x2 = [
        s.rand_x2_ret
        for s in scored
        if s.x2_ret is not None and s.rand_x2_ret is not None
    ]
    return RocketTally(
        n=len(signals),
        scored=len(scored),
        mean_x1=_mean(x1),
        mean_x2=_mean(x2),
        mean_rand_x1=_mean(rand_x1),
        mean_rand_x2=_mean(rand_x2),
        win_share_x1=sum(v > 0 for v in x1) / len(x1) if x1 else None,
    )


def _parse_metrics(raw) -> dict | None:
    if raw is None:
        return None
    if isinstance(raw, str):
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else None
    return dict(raw)


async def read_active_squeeze(db) -> list[ActiveSqueeze]:
    squeeze_rows = await db.fetch(
        """SELECT id, symbol, cycle_id, kind, squeeze_type, metrics, on_at,
                  funding_bps_last AS funding_bps,
                  retail_ls_last AS retail_ls,
                  basis_bps_last AS basis_bps
           FROM cycle_watch_squeeze
           WHERE off_at IS NULL
           ORDER BY (kind = 'pump') DESC, funding_bps_last ASC, on_at DESC, id DESC"""
    )
    items = []
    for row in squeeze_rows:
        data = dict(row)
        data["metrics"] = _parse_metrics(data.get("metrics"))
        items.append(ActiveSqueeze.model_validate(data))
    return items


async def read_active_cycle_types(db) -> list[ActiveCycleType]:
    rows = await db.fetch(
        """SELECT id, symbol, cycle_id, kind, type, first_at, price_at,
                  ref_high, ref_high_at, metrics
           FROM cycle_type_events
           WHERE cleared_at IS NULL
           ORDER BY symbol,
                    (kind = 'top') DESC,
                    CASE type
                        WHEN 't1_blowoff' THEN 1
                        WHEN 't2_post_short' THEN 2
                        WHEN 't3_platform' THEN 3
                        WHEN 't4_long_crowd' THEN 4
                        ELSE 5
                    END ASC,
                    first_at DESC,
                    id DESC"""
    )
    items = []
    for row in rows:
        data = dict(row)
        data["metrics"] = _parse_metrics(data.get("metrics"))
        items.append(ActiveCycleType.model_validate(data))
    return items


async def read_rockets(db, now) -> tuple[list[RocketSignal], RocketTally, RocketTally]:
    rocket_rows = await db.fetch(
        """SELECT id, cycle_id, symbol, anchor_at, fill_at, price,
                  rise_pct, hours_up, funding_bps, retail_ls, oi_change_pct,
                  blocked, status, x1_ret, x1_exit_at, x1_reason, x1_censored,
                  x2_ret, x2_censored, max_up_72h, max_down_72h,
                  rand_x1_ret, rand_x2_ret, rand_forced, scored_at
           FROM cycle_watch_rocket
           WHERE anchor_at >= $1 AND anchor_at <= $2
           ORDER BY anchor_at DESC, id DESC""",
        now - timedelta(days=60),
        now,
    )
    rockets = [RocketSignal.model_validate(dict(row)) for row in rocket_rows]
    unblocked = [signal for signal in rockets if not signal.blocked]
    blocked = [signal for signal in rockets if signal.blocked]
    return rockets, _tally(unblocked), _tally(blocked)


async def read_cycle_watch(db, now):
    active_squeeze = await read_active_squeeze(db)
    rockets, tally, blocked_tally = await read_rockets(db, now)
    return CycleWatch(
        active_squeeze=active_squeeze,
        rockets=rockets,
        tally=tally,
        blocked_tally=blocked_tally,
    )
