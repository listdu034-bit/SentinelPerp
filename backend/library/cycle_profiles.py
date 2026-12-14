"""Cycle segment boundaries and aggregates over retained market features."""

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


def _change(column):
    return f"({_edge(column, 'DESC')} / nullif({_edge(column, 'ASC')}, 0) - 1) * 100"


def _minute_profile(own_source, reference_source, own_filter, reference_filter):
    return f"""
    SELECT name, own.*, btc.change AS btc_price_change_pct,
           eth.change AS eth_price_change_pct
    FROM unnest($3::text[], $4::timestamptz[], $5::timestamptz[]) AS s(name, lo, hi)
    CROSS JOIN LATERAL (
        SELECT count(*) AS minutes, {_change("price_close")} AS price_change_pct,
               {_change("oi_usd")} AS oi_change_pct,
               sum(buy_volume_usd) / nullif(sum(sell_volume_usd), 0) AS buy_sell_ratio,
               {_edge("account_ls_ratio", "DESC")} AS retail_ls_last,
               {", ".join(f"avg({expr}) AS {key}" for key, expr in MEANS.items())}
        FROM {own_source}
        WHERE symbol=$2 AND time >= s.lo AND time < s.hi AND {own_filter}
    ) own
    CROSS JOIN LATERAL (
        SELECT {_change("price_close")} AS change FROM {reference_source}
        WHERE symbol='{BTC}' AND time >= s.lo AND time < s.hi AND {reference_filter}
    ) btc
    CROSS JOIN LATERAL (
        SELECT {_change("price_close")} AS change FROM {reference_source}
        WHERE symbol='{ETH}' AND time >= s.lo AND time < s.hi AND {reference_filter}
    ) eth
    """


# Both statements accept the same parameters to keep bounds identical.
LIVE_PROFILE = _minute_profile(
    "market_features_1m",
    "market_features_1m",
    "is_final IS TRUE AND $1::bigint IS NOT NULL",
    "is_final IS TRUE",
)
STORED_PROFILE = _minute_profile(
    "library_cycle_minutes",
    "library_reference_minutes",
    "cycle_id=$1",
    "TRUE",
)
STORED_REFERENCE_PROFILE = _minute_profile(
    "library_reference_minutes",
    "library_reference_minutes",
    "$1::bigint IS NOT NULL",
    "TRUE",
)
HOURLY_PROFILE = f"""
SELECT name, own.*, btc.change AS btc_price_change_pct,
       eth.change AS eth_price_change_pct
FROM unnest($2::text[], $3::timestamptz[], $4::timestamptz[]) AS s(name, lo, hi)
CROSS JOIN LATERAL (
    SELECT coalesce(sum(minutes), 0) AS minutes,
           {_change("close")} AS price_change_pct, {_change("oi_usd")} AS oi_change_pct,
           sum(volume_usd) /
               nullif(sum(minutes) FILTER (WHERE volume_usd IS NOT NULL), 0)
               AS volume_per_minute,
           sum(long_liq_usd) / nullif(sum(minutes), 0) AS long_liq_per_minute,
           sum(short_liq_usd) / nullif(sum(minutes), 0) AS short_liq_per_minute,
           avg(funding_avg) * 10000 AS funding_bps,
           avg(basis_avg) AS basis_bps, avg(obi_10bps_avg) AS obi_10bps_mean,
           avg(account_ls_last) AS retail_ls_mean,
           {_edge("account_ls_last", "DESC")} AS retail_ls_last,
           avg(top_account_ls_last) AS top_account_ls_mean,
           avg(top_position_ls_last) AS top_position_ls_mean,
           NULL::float8 AS buy_sell_ratio
    FROM (SELECT hour AS time, f.* FROM feature_hourly f
          WHERE symbol=$1 AND hour >= s.lo AND hour < s.hi) bars
) own
CROSS JOIN LATERAL (
    SELECT {_change("close")} AS change
    FROM (SELECT hour AS time, close FROM feature_hourly
          WHERE symbol='{BTC}' AND hour >= s.lo AND hour < s.hi) bars
) btc
CROSS JOIN LATERAL (
    SELECT {_change("close")} AS change
    FROM (SELECT hour AS time, close FROM feature_hourly
          WHERE symbol='{ETH}' AND hour >= s.lo AND hour < s.hi) bars
) eth
"""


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


def _by_segment(rows):
    result = {}
    for row in rows:
        metrics = dict(row)
        result[metrics.pop("name")] = metrics
    return result


def _add_fallback(result, fallback):
    reference_metrics = ("btc_price_change_pct", "eth_price_change_pct")
    for name, metrics in result.items():
        other = fallback[name]
        if not metrics["minutes"]:
            for key, value in other.items():
                if key not in reference_metrics:
                    metrics[key] = value
        for key in reference_metrics:
            if metrics[key] is None:
                metrics[key] = other[key]


async def profile(db, cycle, through):
    bounds = segments(cycle, through)
    starts, ends = zip(*bounds.values(), strict=True)
    args = (cycle["symbol"], list(bounds), starts, ends)
    result = _by_segment(await db.fetch(LIVE_PROFILE, cycle["id"], *args))
    if "legacy" in cycle["sources"]:
        stored = (
            STORED_REFERENCE_PROFILE
            if cycle["symbol"] in REFERENCES
            else STORED_PROFILE
        )
        _add_fallback(result, _by_segment(await db.fetch(stored, cycle["id"], *args)))
        _add_fallback(result, _by_segment(await db.fetch(HOURLY_PROFILE, *args)))
    if not any(metrics["minutes"] for metrics in result.values()):
        return None
    pre = result["pre"]["volume_per_minute"]
    for metrics in result.values():
        metrics["volume_x_pre"] = ratio(metrics["volume_per_minute"], pre)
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
