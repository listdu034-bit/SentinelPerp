"""Read the permanent directional cycle library."""

import json
from collections import defaultdict
from statistics import median
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Response

from backend.api.dependencies import get_db
from backend.library.cycle_detector import DAY
from backend.library.cycle_profiles import BTC, ETH, METRICS, segments

router = APIRouter(prefix="/library/cycles")
DB = Annotated[object, Depends(get_db)]
Direction = Literal["up", "down"]
Kind = Literal["fast", "multi"]
Status = Literal["open", "closed"]
COLUMNS = """
id, symbol, direction, kind, status, start_at, start_price, trigger_at,
extreme_at, extreme_price, end_at, end_reason, base30, move_pct, sources,
legacy_case_ids, linked_cycle_id, profile, minutes_missing, created_at, updated_at
"""
Market = Literal["all", "independent", "market_wide"]
PEERS = """
WITH counted AS (
    SELECT *, count(*) OVER (
        PARTITION BY direction ORDER BY trigger_at
        RANGE BETWEEN interval '6 hours' PRECEDING AND interval '6 hours' FOLLOWING
    ) - 1 AS peers_6h
    FROM library_cycles
), classified AS (
    SELECT *, peers_6h >= 10 AS market_wide FROM counted
)
"""
FILTER = """
WHERE ($1::text IS NULL OR direction=$1)
  AND ($2::text IS NULL OR kind=$2)
  AND ($3::text IS NULL OR status=$3)
  AND ($4::text = 'all' OR market_wide = ($4 = 'market_wide'))
  AND ($5::text IS NULL OR position(upper($5) in upper(symbol)) > 0)
"""


def reference_price(symbol, point):
    return f"""coalesce(
        (SELECT price_close FROM library_reference_minutes
         WHERE symbol='{symbol}' AND time=c.{point}),
        (SELECT close FROM feature_hourly
         WHERE symbol='{symbol}' AND hour=date_trunc('hour', c.{point}))
    )"""


REFERENCE_MOVES = ", ".join(
    f"({reference_price(symbol, 'extreme_at')} / "
    f"nullif({reference_price(symbol, 'start_at')}, 0) - 1) * 100 AS {name}_move_pct"
    for name, symbol in (("btc", BTC), ("eth", ETH))
)
SERIES = """
SELECT hour, close, volume_usd, oi_usd, funding_avg, funding_last,
       account_ls_last, top_position_ls_last, long_liq_usd, short_liq_usd, liq_count
FROM feature_hourly WHERE symbol=$1 AND hour >= $2 AND hour <= $3 ORDER BY hour
"""


def cache(response):
    response.headers["Cache-Control"] = "private, max-age=60"


def decode(value):
    return json.loads(value) if isinstance(value, str) else value


@router.get("")
async def list_cycles(
    db: DB,
    response: Response,
    direction: Direction | None = None,
    kind: Kind | None = None,
    status: Status | None = None,
    market: Market = "all",
    symbol: Annotated[str | None, Query(max_length=100)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
):
    rows = await db.fetch(
        f"""{PEERS}, filtered AS (
            SELECT {COLUMNS}, peers_6h, market_wide FROM classified {FILTER}
        ), page AS (
            SELECT * FROM filtered ORDER BY trigger_at DESC, id DESC LIMIT $6 OFFSET $7
        )
        SELECT c.*, totals.total, {REFERENCE_MOVES}
        FROM (SELECT count(*) AS total FROM filtered) totals
        LEFT JOIN page c ON true
        ORDER BY c.trigger_at DESC, c.id DESC""",
        direction,
        kind,
        status,
        market,
        symbol,
        limit,
        offset,
    )
    cycles = []
    for row in rows:
        if row["id"] is None:
            continue
        cycle = dict(row)
        cycle.pop("total")
        profile = decode(cycle.pop("profile"))
        cycle["profile_summary"] = (
            {
                name: {
                    key: metrics[key]
                    for key in ("minutes", "price_change_pct", "volume_x_pre")
                }
                for name, metrics in profile.items()
            }
            if profile
            else None
        )
        cycles.append(cycle)
    cache(response)
    return {
        "cycles": cycles,
        "limit": limit,
        "offset": offset,
        "total": rows[0]["total"],
    }


def compare(values, key, left, right, sign):
    comparisons = values[key]
    if left is not None and right is not None:
        comparisons.append(sign * left > sign * right)


def summarize(rows):
    metrics = defaultdict(lambda: defaultdict(list))
    vs_pre = defaultdict(lambda: defaultdict(list))
    checks = defaultdict(lambda: defaultdict(list))
    for row in rows:
        profile = decode(row["profile"])
        up = row["direction"] == "up"
        sign = 1 if up else -1
        pivot = "top" if up else "bottom"
        legs = ("rise1", "rise2") if up else ("drop1", "drop2")
        tail = "fall" if up else "rebound"
        for name, values in profile.items():
            for key in METRICS:
                collection = metrics[name][key]
                if values[key] is not None:
                    collection.append(values[key])
                if name != "pre":
                    compare(vs_pre[name], key, values[key], profile["pre"][key], 1)
        for key in ("retail_ls_mean", "funding_bps"):
            compare(
                checks[pivot],
                f"{key}_{'lower' if up else 'higher'}_than_pre",
                profile[pivot][key],
                profile["pre"][key],
                -sign,
            )
        for name in legs:
            values = profile[name]
            compare(
                checks[name],
                "oi_up" if up else "oi_down",
                values["oi_change_pct"],
                0,
                sign,
            )
            compare(
                checks[name],
                "short_liq_gt_long" if up else "long_liq_gt_short",
                values["short_liq_per_minute"],
                values["long_liq_per_minute"],
                sign,
            )
        compare(
            checks[tail],
            "oi_down" if up else "oi_up",
            profile[tail]["oi_change_pct"],
            0,
            -sign,
        )
    return {
        name: {
            "medians": {
                key: median(values) if values else None
                for key, values in measures.items()
            },
            "shares": {
                key: {
                    "share": sum(values) / len(values) if values else None,
                    "n": len(values),
                }
                for key, values in checks[name].items()
            },
            **(
                {
                    "vs_pre": {
                        key: {
                            "higher_share": sum(values) / len(values)
                            if values
                            else None,
                            "n": len(values),
                        }
                        for key, values in vs_pre[name].items()
                    }
                }
                if name != "pre"
                else {}
            ),
        }
        for name, measures in metrics.items()
    }


@router.get("/summary")
async def cycle_summary(
    db: DB,
    response: Response,
    direction: Direction | None = None,
    kind: Kind | None = None,
    status: Status | None = None,
    market: Market = "all",
    symbol: Annotated[str | None, Query(max_length=100)] = None,
):
    rows = await db.fetch(
        f"{PEERS} SELECT direction, profile FROM classified {FILTER}"
        "AND profile IS NOT NULL",
        direction,
        kind,
        status,
        market,
        symbol,
    )
    cache(response)
    return {"cycles": len(rows), "segments": summarize(rows)}


@router.get("/by-case/{case_id}")
async def cycle_by_case(case_id: UUID, db: DB):
    cycle_id = await db.fetchval(
        "SELECT cycle_id FROM library_cycle_legacy_cases WHERE case_id=$1", case_id
    )
    if cycle_id is None:
        raise HTTPException(404, "Cycle not found")
    return {"id": cycle_id}


@router.get("/{cycle_id}")
async def cycle_detail(cycle_id: int, db: DB, response: Response):
    row = await db.fetchrow(
        f"""{PEERS} SELECT {COLUMNS}, copied_through, peers_6h, market_wide,
            {REFERENCE_MOVES} FROM classified c WHERE c.id=$1""",
        cycle_id,
    )
    if row is None:
        raise HTTPException(404, "Cycle not found")
    cycle = dict(row)
    through = cycle.pop("copied_through") or cycle["extreme_at"]
    end = cycle["end_at"] or through
    cycle["profile"] = decode(cycle["profile"])
    cycle["segments"] = segments(cycle, through)
    cycle["hourly"] = [
        dict(bar)
        for bar in await db.fetch(SERIES, cycle["symbol"], cycle["start_at"] - DAY, end)
    ]
    cache(response)
    return cycle
