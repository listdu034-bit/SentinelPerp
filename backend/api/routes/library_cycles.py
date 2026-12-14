"""Read complete pump-to-dump documents."""

import json
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Response

from backend.api.dependencies import get_db
from backend.library.cycle_detector import DAY
from backend.library.cycle_profiles import first_hour, segments

router = APIRouter(prefix="/library/cycles")
DB = Annotated[object, Depends(get_db)]
COMPLETE = "c.direction='up' AND c.status='complete'"
COLUMNS = """
c.id, c.symbol, c.status, c.start_at, c.start_price, c.trigger_at, c.top_at,
c.top_price, c.low_at, c.low_price, c.rise_pct, c.fall_pct, c.hours_up, c.hours_down
"""
LEGACY = """
LEFT JOIN LATERAL (
    SELECT a.result
    FROM library_cycle_legacy_cases l JOIN library_case_analyses a USING (case_id)
    WHERE l.cycle_id=c.id AND a.status='completed'
    ORDER BY a.updated_at DESC LIMIT 1
) old ON true
"""
SERIES = """
SELECT hour, open, high, low, close, volume_usd, oi_usd,
       funding_avg * 10000 AS funding_bps,
       account_ls_last, top_position_ls_last, long_liq_usd, short_liq_usd
FROM feature_hourly
WHERE symbol=$1 AND hour BETWEEN $2 AND $3 ORDER BY hour
"""


def decode(value):
    return json.loads(value) if isinstance(value, str) else value


@router.get("")
async def list_cycles(
    db: DB,
    symbol: Annotated[str | None, Query(max_length=100)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
):
    rows = await db.fetch(
        f"""WITH filtered AS (
                SELECT c.* FROM library_cycles c WHERE {COMPLETE}
                AND ($1::text IS NULL OR position(upper($1) in upper(c.symbol)) > 0)
            ), page AS (
                SELECT * FROM filtered ORDER BY top_at DESC, id DESC LIMIT $2 OFFSET $3
            )
            SELECT {COLUMNS}, a.status AS analysis_status,
                   old.result IS NOT NULL AS has_legacy, totals.total
            FROM (SELECT count(*) AS total FROM filtered) totals
            LEFT JOIN page c ON true
            LEFT JOIN library_cycle_analyses a ON a.cycle_id=c.id
            {LEGACY}
            ORDER BY c.top_at DESC, c.id DESC""",
        symbol,
        limit,
        offset,
    )
    return {
        "cycles": [
            {key: value for key, value in dict(row).items() if key != "total"}
            for row in rows
            if row["id"] is not None
        ],
        "limit": limit,
        "offset": offset,
        "total": rows[0]["total"],
    }


@router.get("/by-case/{case_id}")
async def cycle_by_case(case_id: UUID, db: DB):
    cycle_id = await db.fetchval(
        f"""SELECT c.id FROM library_cycle_legacy_cases l
            JOIN library_cycles c ON c.id=l.cycle_id WHERE case_id=$1 AND {COMPLETE}""",
        case_id,
    )
    if cycle_id is None:
        raise HTTPException(404, "Cycle not found")
    return {"id": cycle_id}


@router.get("/{cycle_id}")
async def cycle_detail(cycle_id: int, db: DB):
    row = await db.fetchrow(
        f"""SELECT {COLUMNS}, c.profile, a.status AS analysis_status,
                   a.text AS analysis_text, a.error AS analysis_error,
                   old.result AS legacy_analysis
            FROM library_cycles c LEFT JOIN library_cycle_analyses a ON a.cycle_id=c.id
            {LEGACY} WHERE c.id=$1 AND {COMPLETE}""",
        cycle_id,
    )
    if row is None:
        raise HTTPException(404, "Cycle not found")
    cycle = dict(row)
    cycle["profile"] = decode(cycle["profile"])
    cycle["legacy_analysis"] = decode(cycle["legacy_analysis"])
    cycle["segments"] = segments(cycle, await first_hour(db, cycle))
    cycle["hourly"] = [
        dict(bar)
        for bar in await db.fetch(
            SERIES,
            cycle["symbol"],
            cycle["segments"]["pre"][0],
            cycle["low_at"] + DAY,
        )
    ]
    return cycle


@router.post("/{cycle_id}/analysis", status_code=202)
async def regenerate(cycle_id: int, db: DB):
    exists = await db.fetchval(
        f"SELECT EXISTS(SELECT FROM library_cycles c WHERE c.id=$1 AND {COMPLETE})",
        cycle_id,
    )
    if not exists:
        raise HTTPException(404, "Cycle not found")
    await db.execute(
        """INSERT INTO library_cycle_analyses (cycle_id) VALUES ($1)
           ON CONFLICT (cycle_id) DO UPDATE SET status='pending', attempts=0,
               next_at=now(), error=NULL
           WHERE library_cycle_analyses.status IN ('completed','failed')""",
        cycle_id,
    )
    return Response(status_code=202)
