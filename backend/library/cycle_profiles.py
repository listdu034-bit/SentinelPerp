"""Aggregate the five phases and whole-pump window over minutes and hourly series."""

from backend.features.hourly import HOUR
from backend.library.cycle_detector import DAY

REFERENCES = ("BTC-USDT-SWAP", "ETH-USDT-SWAP")


def segments(cycle, first_hour=None):
    start, top, low = (cycle[key] for key in ("start_at", "top_at", "low_at"))
    if cycle.get("status") == "open":
        low = max(top, cycle["evaluated_at"] or top)
    pre = (
        max(start - 7 * DAY, min(start, first_hour)) if first_hour else start - 7 * DAY
    )
    trigger = cycle["trigger_at"]
    turn = max(start, top - HOUR)
    after = min(low, top + HOUR)
    return {
        "pre": (pre, start),
        "launch": (start, trigger),
        "rise": (trigger, max(trigger, turn)),
        "top": (turn, after),
        "fall": (after, low),
    }


def pump_window(cycle):
    return (cycle["start_at"], cycle["top_at"] + HOUR)


def edge(column, order):
    return (
        f"(array_agg({column} ORDER BY time {order}) "
        f"FILTER (WHERE {column} IS NOT NULL))[1]"
    )


def change(column):
    return f"({edge(column, 'DESC')} / nullif({edge(column, 'ASC')}, 0) - 1) * 100"


def average(column, weight):
    return (
        f"sum({column} * {weight}) / "
        f"nullif(sum({weight}) FILTER (WHERE {column} IS NOT NULL), 0)"
    )


def profile_query(source, scope):
    return f"""
    WITH snapshots AS MATERIALIZED (
        SELECT time, price_close AS close, volume_usd,
               oi_usd / nullif(price_close, 0) AS oi_coins,
               funding_rate * 10000 AS funding, basis_mark_index_bps AS basis,
               account_ls_ratio AS retail, top_position_ls_ratio AS top_ls,
               long_liq_usd, short_liq_usd, buy_volume_usd AS buy,
               sell_volume_usd AS sell, obi_10bps AS obi,
               1 AS minutes, 1 AS funding_minutes, 1 AS basis_minutes, 1 AS obi_minutes
        FROM {source} WHERE {scope} AND symbol=$2 AND time >= $3 AND time <= $4
    ), snapshot_hours AS (
        SELECT DISTINCT date_trunc('hour', time, 'UTC') AS hour
        FROM snapshots WHERE time < $4
    ), own AS MATERIALIZED (
        SELECT * FROM snapshots
        UNION ALL
        SELECT hour, close, volume_usd, oi_usd / nullif(close, 0),
               funding_avg * 10000, basis_avg,
               account_ls_last, top_position_ls_last, long_liq_usd, short_liq_usd,
               (trade_volume_usd + delta_usd) / 2,
               (trade_volume_usd - delta_usd) / 2,
               obi_10bps_avg, minutes, funding_minutes, basis_minutes, obi_minutes
        FROM feature_hourly h WHERE symbol=$2 AND hour BETWEEN $3 AND $4
          AND NOT EXISTS (SELECT FROM snapshot_hours s WHERE s.hour=h.hour)
    )
    SELECT s.name, measures.*, edges.*
    FROM unnest($5::text[], $6::timestamptz[], $7::timestamptz[]) s(name, lo, hi)
    CROSS JOIN LATERAL (
        SELECT sum(volume_usd) * 60 / nullif(sum(minutes)
                   FILTER (WHERE volume_usd IS NOT NULL), 0) AS volume_per_hour,
               {average("funding", "funding_minutes")} AS funding_bps,
               {average("basis", "basis_minutes")} AS basis_bps,
               {average("obi", "obi_minutes")} AS obi,
               coalesce(sum(long_liq_usd), 0) AS long_liq_usd,
               coalesce(sum(short_liq_usd), 0) AS short_liq_usd,
               sum(buy) / nullif(sum(sell), 0) AS buy_sell_ratio
        FROM own WHERE time >= s.lo
            AND (time < s.hi OR (s.name='fall' AND time=s.hi))
    ) measures
    CROSS JOIN LATERAL (
        SELECT {change("close")} AS price_change_pct,
               {change("oi_coins")} AS oi_change_pct,
               {edge("retail", "ASC")} AS retail_start,
               {edge("retail", "DESC")} AS retail_end,
               {edge("top_ls", "ASC")} AS top_ls_start,
               {edge("top_ls", "DESC")} AS top_ls_end
        FROM own WHERE time >= s.lo
            AND (time < s.hi OR (s.name <> 'pump' AND time=s.hi))
    ) edges
    """


STORED_PROFILE = profile_query("library_cycle_minutes", "cycle_id=$1")
REFERENCE_PROFILE = profile_query("library_reference_minutes", "$1::bigint IS NOT NULL")


async def first_hour(db, cycle):
    return await db.fetchval(
        "SELECT min(hour) FROM feature_hourly WHERE symbol=$1 "
        "AND hour >= $2 AND hour <= $3",
        cycle["symbol"],
        cycle["start_at"] - 7 * DAY,
        cycle["start_at"],
    )


async def profile(db, cycle):
    bounds = segments(cycle, await first_hour(db, cycle))
    windows = {**bounds, "pump": pump_window(cycle)}
    starts, ends = zip(*windows.values(), strict=True)
    query = REFERENCE_PROFILE if cycle["symbol"] in REFERENCES else STORED_PROFILE
    rows = await db.fetch(
        query,
        cycle["id"],
        cycle["symbol"],
        min(starts),
        max(ends),
        list(windows),
        starts,
        ends,
    )
    result = {row["name"]: dict(row) for row in rows}
    pre = result["pre"]["volume_per_hour"]
    for name, metrics in result.items():
        metrics.pop("name")
        metrics["hours"] = (windows[name][1] - windows[name][0]) / HOUR
        volume = metrics["volume_per_hour"]
        metrics["volume_x_pre"] = volume / pre if volume is not None and pre else None
    return result
