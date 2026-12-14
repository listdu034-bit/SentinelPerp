"""Cycle segment boundaries and aggregates over permanent snapshots and hourly tails."""

from backend.features.hourly import HOUR
from backend.library.cases import MINUTE
from backend.library.cycle_detector import DAY

BTC = "BTC-USDT-SWAP"
ETH = "ETH-USDT-SWAP"
REFERENCES = (BTC, ETH)
MEANS = {
    "volume_per_minute": "volume_usd",
    "funding_bps": "funding_rate * 10000",
    "retail_ls_mean": "account_ls_ratio",
    "top_account_ls_mean": "top_account_ls_ratio",
    "top_position_ls_mean": "top_position_ls_ratio",
    "obi_10bps_mean": "obi_10bps",
    "long_liq_per_minute": "coalesce(long_liq_usd, 0)",
    "short_liq_per_minute": "coalesce(short_liq_usd, 0)",
    "basis_bps": "basis_mark_index_bps",
}


def _edge(column, order):
    return (
        f"(array_agg({column} ORDER BY time {order}) "
        f"FILTER (WHERE {column} IS NOT NULL))[1]"
    )


# Each sample carries its weight for rates and means. Hourly bars contribute
# their minute counts, whereas each stored minute contributes one observation.
HOUR_MEANS = {
    "volume_per_minute": "volume_usd / nullif(minutes, 0)",
    "funding_bps": "funding_avg * 10000",
    "retail_ls_mean": "account_ls_last",
    "top_account_ls_mean": "top_account_ls_last",
    "top_position_ls_mean": "top_position_ls_last",
    "obi_10bps_mean": "obi_10bps_avg",
    "long_liq_per_minute": "long_liq_usd / nullif(minutes, 0)",
    "short_liq_per_minute": "short_liq_usd / nullif(minutes, 0)",
    "basis_bps": "basis_avg",
}


def _weighted_mean(key):
    return (
        f"sum({key} * weight) / "
        f"nullif(sum(weight) FILTER (WHERE {key} IS NOT NULL), 0) AS {key}"
    )


def _change(column):
    return f"({_edge(column, 'DESC')} / nullif({_edge(column, 'ASC')}, 0) - 1) * 100"


def _snapshot_select(own_source, own_filter):
    means = ", ".join(f"{expr} AS {key}" for key, expr in MEANS.items())
    return f"""
        SELECT time, price_close, oi_usd, account_ls_ratio AS retail_ls_last,
               buy_volume_usd, sell_volume_usd, 1 AS weight, true AS snapshot, {means}
        FROM {own_source}
        WHERE {own_filter} AND symbol=$2 AND time >= $3 AND time <= $4
    """


def _profile_sql(own_source, own_filter):
    # A straddling or unfinished hourly bucket cannot be combined with exact
    # snapshot minutes without counting some of the same observations twice.
    hourly_means = ", ".join(f"{expr} AS {key}" for key, expr in HOUR_MEANS.items())
    return f"""
    WITH own AS MATERIALIZED (
        {_snapshot_select(own_source, own_filter)}
        UNION ALL
        SELECT hour, close, oi_usd, account_ls_last,
               NULL::float8, NULL::float8, minutes, false, {hourly_means}
        FROM feature_hourly
        WHERE symbol=$2 AND hour > $4 AND hour <= $5::timestamptz - interval '1 hour'
    ), refs AS MATERIALIZED (
        SELECT symbol, time, price_close FROM library_reference_minutes
        WHERE symbol=ANY($9::text[]) AND time >= $3 AND time <= $4
        UNION ALL
        SELECT symbol, hour, close FROM feature_hourly
        WHERE symbol=ANY($9::text[]) AND hour > $4
          AND hour <= $5::timestamptz - interval '1 hour'
    )
    SELECT s.name, own_metrics.*, btc.change AS btc_price_change_pct,
           eth.change AS eth_price_change_pct
    FROM unnest($6::text[], $7::timestamptz[], $8::timestamptz[]) AS s(name, lo, hi)
    CROSS JOIN LATERAL (
        SELECT coalesce(sum(weight), 0) AS minutes,
               coalesce(sum(weight) FILTER (WHERE snapshot), 0) AS snapshot_minutes,
               coalesce(sum(weight) FILTER (WHERE NOT snapshot), 0) AS hourly_minutes,
               {_change("price_close")} AS price_change_pct,
               {_change("oi_usd")} AS oi_change_pct,
               sum(buy_volume_usd) / nullif(sum(sell_volume_usd), 0) AS buy_sell_ratio,
               {_edge("retail_ls_last", "DESC")} AS retail_ls_last,
               {", ".join(_weighted_mean(key) for key in MEANS)}
        FROM own
        WHERE time >= s.lo AND time < s.hi
    ) own_metrics
    CROSS JOIN LATERAL (
        SELECT {_change("price_close")} AS change FROM refs
        WHERE symbol='{BTC}' AND time >= s.lo AND time < s.hi
    ) btc
    CROSS JOIN LATERAL (
        SELECT {_change("price_close")} AS change FROM refs
        WHERE symbol='{ETH}' AND time >= s.lo AND time < s.hi
    ) eth
    """


STORED_PROFILE = _profile_sql("library_cycle_minutes", "cycle_id=$1")
STORED_REFERENCE_PROFILE = _profile_sql(
    "library_reference_minutes", "$1::bigint IS NOT NULL"
)


def segments(cycle, through):
    start, extreme = cycle["start_at"], cycle["extreme_at"]
    end = min(cycle["end_at"] or through, through) + MINUTE
    turn = max(start, extreme - HOUR)
    mid = min(turn, start + (extreme - start) // 2)
    if extreme - start <= 2 * HOUR:
        mid = turn
    first, second, pivot, tail = (
        ("rise1", "rise2", "top", "fall")
        if cycle["direction"] == "up"
        else ("drop1", "drop2", "bottom", "rebound")
    )
    return {
        "pre": (start - DAY, start),
        first: (start, mid),
        second: (mid, turn),
        pivot: (turn, extreme),
        "after": (extreme, min(extreme + HOUR, end)),
        tail: (extreme, end),
    }


def ratio(numerator, denominator):
    return numerator / denominator if numerator is not None and denominator else None


async def profile(db, cycle, through, snapshot_end):
    bounds = segments(cycle, through)
    starts, ends = zip(*bounds.values(), strict=True)
    query = (
        STORED_REFERENCE_PROFILE if cycle["symbol"] in REFERENCES else STORED_PROFILE
    )
    rows = await db.fetch(
        query,
        cycle["id"],
        cycle["symbol"],
        bounds["pre"][0],
        snapshot_end,
        through + MINUTE,
        list(bounds),
        starts,
        ends,
        REFERENCES,
    )
    result = {row["name"]: dict(row) for row in rows}
    if not any(metrics["minutes"] for metrics in result.values()):
        return None
    pre = result["pre"]["volume_per_minute"]
    for metrics in result.values():
        metrics.pop("name")
        metrics["volume_x_pre"] = ratio(metrics["volume_per_minute"], pre)
        metrics["buy_sell_ratio_source"] = "snapshot_minutes"
    return result


METRICS = (
    "minutes",
    "price_change_pct",
    "oi_change_pct",
    "buy_sell_ratio",
    "retail_ls_last",
    *MEANS,
    "btc_price_change_pct",
    "eth_price_change_pct",
    "volume_x_pre",
)
