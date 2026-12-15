"""Saved 24h mover cycles.

The library window is read-time. Giveback uses the stored trough.
"""

from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query

from backend.api.dependencies import get_db
from backend.movers.present import present, summarize

router = APIRouter(prefix="/movers")
DB = Annotated[object, Depends(get_db)]

COLUMNS = (
    "e.id, e.symbol, e.opened_at, e.last_trigger_at, e.max_change_24h, "
    "e.low_at, e.low_price, e.peak_at, e.peak_price, e.back_at, "
    "e.last_at, e.last_price, e.status, e.ended_at, e.spark, e.case_id, "
    "e.trough_price, latest.latest_final, cycle.id AS cycle_id, "
    "cycle.state AS cycle_state, cycle.squeeze_danger AS squeeze_danger"
)
JOINS = (
    "FROM mover_events e "
    "LEFT JOIN LATERAL ("
    "SELECT max(time) AS latest_final FROM market_features_1m f "
    "WHERE f.symbol=e.symbol AND f.is_final IS TRUE"
    ") latest ON TRUE "
    "LEFT JOIN LATERAL ("
    "SELECT c.id, CASE WHEN c.status='complete' THEN 'complete' "
    "WHEN c.top_at >= c.evaluated_at - interval '3 hours' THEN 'rising' "
    "ELSE 'falling' END AS state, "
    "EXISTS(SELECT 1 FROM cycle_watch_squeeze s "
    "WHERE s.cycle_id = c.id AND s.off_at IS NULL AND s.kind = 'pump') "
    "AS squeeze_danger "
    "FROM library_cycles c WHERE c.direction='up' AND c.symbol=e.symbol "
    "AND c.status IN ('open','complete') AND e.opened_at >= c.start_at "
    "AND e.opened_at < c.top_at + interval '1 hour' "
    "ORDER BY c.start_at DESC, c.id DESC LIMIT 1"
    ") cycle ON TRUE "
)
LIST_SQL = (
    f"SELECT {COLUMNS} {JOINS}"
    "WHERE e.opened_at >= $1 "
    "AND ($2::text = 'all' OR e.status = $2) "
    "AND ($3::bool IS NOT TRUE OR e.case_id IS NULL) "
    "ORDER BY e.opened_at DESC, e.id DESC LIMIT $4"
)
SUMMARY_SQL = f"SELECT {COLUMNS} {JOINS}WHERE e.opened_at >= $1"
DETAIL_SQL = f"SELECT {COLUMNS} {JOINS}WHERE e.id=$1"

MOVER_DAYS = (7, 30, 60)


def _window_days(days: int) -> int:
    # Literal[int] does not coerce a query string, so "30" was a 422.
    if days not in MOVER_DAYS:
        raise HTTPException(422, "天数只接受 7、30 或 60。")
    return days


async def _rows(db, sql, *args):
    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute("SET LOCAL statement_timeout = '8s'")
        return await db.fetch(sql, *args)


@router.get("")
async def list_movers(
    db: DB,
    status: Literal["all", "rising", "falling", "back", "ended"] = "all",
    days: int = 30,
    uncased: bool = False,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
):
    days = _window_days(days)
    now = datetime.now(timezone.utc)
    rows = await _rows(db, LIST_SQL, now - timedelta(days=days), status, uncased, limit)
    return [present(row, now) for row in rows]


@router.get("/summary")
async def mover_summary(db: DB, days: int = 30):
    days = _window_days(days)
    now = datetime.now(timezone.utc)
    rows = await _rows(db, SUMMARY_SQL, now - timedelta(days=days))
    return summarize([present(row, now) for row in rows], days, now)


@router.get("/{event_id}")
async def get_mover(event_id: int, db: DB):
    now = datetime.now(timezone.utc)
    rows = await _rows(db, DETAIL_SQL, event_id)
    if not rows:
        raise HTTPException(404, "异动记录不存在。")
    return present(rows[0], now)
