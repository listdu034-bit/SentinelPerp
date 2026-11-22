"""Status-aware hourly partials, bounded raw edges and sparse endpoints."""

from datetime import timezone

from pydantic import create_model

from backend.features.invalidation import FEATURE_HOLE_REPAIR_WINDOW
from backend.features.rolling import (
    DEPTH_ENDPOINTS,
    ENDPOINTS,
    LIQUIDATIONS,
    MINUTE,
    TRADES,
    WINDOWS,
    RollingFeature,
    RollingRow,
    endpoint_change,
    endpoint_inputs,
    minute_time,
    oi_acceleration,
    window_minutes,
)

# Explicit allowlist: funding ranks cannot be reconstructed from hourly partials.
_names = {"oi_acceleration_24h", "oi_acceleration_24h_status"}
for _minutes, _label in WINDOWS.items():
    for _metric in ENDPOINTS:
        _names.update((f"{_metric}_{_label}", f"{_metric}_{_label}_status"))
    _names.update(f"{metric}_{_label}" for metric in (*TRADES, *LIQUIDATIONS))
    for _group in ("trade", "liq"):
        _names.update((f"{_group}_valid_minutes_{_label}", f"{_group}_status_{_label}"))
_fields = {
    name: (
        RollingFeature.model_fields[name].annotation,
        RollingFeature.model_fields[name],
    )
    for name in sorted(_names)
}
CrossSectionFeature = create_model(
    "CrossSectionFeature", __base__=RollingRow, **_fields
)

ENDPOINT_COLUMNS = (
    "time,symbol,is_final,price_close,oi,oi_status,book_status,"
    "bid_depth_10bps_usd,ask_depth_10bps_usd"
)
POINT_QUERY = (
    "SELECT " + ENDPOINT_COLUMNS + " FROM market_features_1m "
    "WHERE time = ANY($1::timestamptz[])"
)
LATEST_QUERY = (
    "SELECT max(time) FROM market_features_1m "
    "WHERE time > $1 AND time <= $2 AND is_final = true"
)


# Pinned TimescaleDB 2.17.2 internal contract. Resolve the visible view's schema
# too: private test schemas and public may contain views with the same name.
# A missing/ambiguous catalog entry fails explicitly instead of becoming a
# NULL watermark that PostgreSQL LEAST could silently ignore.
WATERMARK_QUERY = """
SELECT _timescaledb_functions.to_timestamp(
    _timescaledb_functions.cagg_watermark(
        CASE WHEN count(*) = 1 THEN max(mat_hypertable_id)
        ELSE ('Expected one market_features_status_1h catalog entry; found '
              || count(*))::integer END
    )
) AS wm
FROM _timescaledb_catalog.continuous_agg
WHERE user_view_name = 'market_features_status_1h'
AND user_view_schema = (
    SELECT n.nspname FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = 'market_features_status_1h'::regclass
)
"""


def aggregate_query(windows):
    """Disjoint window bands; only validated lengths enter SQL, never timestamps.

    A band is [T-W+1min,T-inner+1min). Its whole hours are [ceil(left),
    min(floor(right),floor(settle_from),watermark)). Everything else is raw.
    Partitioning at every selected window boundary makes each partial a member of
    all larger windows, including unaligned T. The lone T-maxW input is raw and
    affects finality only.
    """
    windows = window_minutes(windows)
    raw, hourly = [], []
    columns = [
        "time",
        "symbol",
        "is_final",
        "trade_status",
        "liq_status",
        *TRADES,
        *LIQUIDATIONS,
    ]

    def raw_range(left, right, bucket):
        raw.append(
            "SELECT " + ",".join(columns) + f",{bucket} AS bucket "
            f"FROM market_features_1m WHERE time >= {left} AND time < {right}"
        )

    has_long = any(w > 360 for w in windows)
    inner = 0
    for w in windows:
        left = f"($1::timestamptz - interval '{w - 1} minutes')"
        right = f"($1::timestamptz - interval '{inner - 1} minutes')"
        if w <= 360:
            raw_range(left, right, w)
        else:
            first = f"time_bucket('1 hour', {left} + interval '59 minutes')"
            last = (
                f"GREATEST({first}, LEAST(time_bucket('1 hour', {right}), "
                "time_bucket('1 hour', $3::timestamptz), (SELECT wm FROM watermark)))"
            )
            raw_range(left, f"LEAST({first},{right})", w)
            raw_range(f"LEAST({last},{right})", right, w)
            hourly.append(
                "SELECT symbol," + str(w) + " AS bucket,all_final,"
                "0::bigint AS unsettled_present,"
                "trade_valid_minutes AS trade_count,"
                "liq_valid_minutes AS liq_count,"
                + ",".join((*TRADES, *LIQUIDATIONS))
                + " FROM market_features_status_1h "
                + f"WHERE bucket >= {first} AND bucket < {last}"
            )
        inner = w
    raw_range(
        "$2::timestamptz", "$2::timestamptz + interval '1 minute'", max(windows) + 1
    )
    projected = ["*"]
    partials = [
        "symbol",
        "bucket",
        "bool_and(is_final IS TRUE) AS all_final",
        "count(*) FILTER (WHERE time >= $3) AS unsettled_present",
    ]
    fields = [
        "EXISTS(SELECT 1 FROM collection_modes cm WHERE cm.symbol=partials.symbol "
        "AND cm.valid_from<=$1 AND (cm.valid_to IS NULL OR $1<cm.valid_to)) "
        "AS reference_symbol",
        "symbol",
        "bool_and(all_final) AS all_final",
        "sum(unsettled_present::integer) AS unsettled_present",
    ]
    for group, metrics, valid, zero in (
        ("trade", TRADES, "VALID", "ZERO"),
        ("liq", LIQUIDATIONS, "OBSERVED", "NONE_OBSERVED"),
    ):
        finite = " AND ".join(
            f"abs({metric}) < 'Infinity'::float8" for metric in metrics
        )
        projected.append(f"({group}_status = '{valid}' AND {finite}) AS {group}_usable")
        partials.append(
            f"count(*) FILTER (WHERE {group}_status = '{zero}' OR {group}_usable) "
            f"AS {group}_count"
        )
        partials.extend(
            f"sum({metric}) FILTER (WHERE {group}_usable) AS {metric}"
            for metric in metrics
        )
        for w in windows:
            label = WINDOWS[w]
            fields.append(
                f"coalesce(sum({group}_count::integer) FILTER (WHERE bucket <= {w}),0) "
                f'AS "{group}_valid_minutes_{label}"'
            )
            fields.extend(
                f'sum({metric}) FILTER (WHERE bucket <= {w}) AS "{metric}_{label}"'
                for metric in metrics
            )
    for w in windows:
        fields.append(
            "EXISTS(SELECT 1 FROM collection_modes cm WHERE cm.symbol=partials.symbol "
            f"AND cm.valid_from<=$1 AND (cm.valid_to IS NULL OR "
            f"cm.valid_to>$1::timestamptz-interval '{w - 1} minutes')) "
            f'AS "trade_not_collected_{WINDOWS[w]}"'
        )
    # Explicit column order makes raw/hourly UNION types and semantics identical.
    order = [
        "symbol",
        "bucket",
        "all_final",
        "unsettled_present",
        "trade_count",
        "liq_count",
        *TRADES,
        *LIQUIDATIONS,
    ]
    raw_part = (
        "SELECT "
        + ",".join(order)
        + " FROM (SELECT "
        + ",".join(partials)
        + " FROM (SELECT "
        + ",".join(projected)
        + " FROM ("
        + " UNION ALL ".join(raw)
        + ") AS edges OFFSET 0) AS minutes "
        "GROUP BY symbol,bucket) AS raw_partials"
    )
    prefix = (
        "WITH watermark AS MATERIALIZED (" + WATERMARK_QUERY + ") " if has_long else ""
    )
    return (
        prefix
        + "SELECT "
        + ",".join(fields)
        + " FROM ("
        + " UNION ALL ".join([raw_part, *hourly])
        + ") AS partials GROUP BY symbol"
    )


def read_bounds(stamp, windows):
    points = {stamp, *(stamp - w * MINUTE for w in windows)}
    if 1440 in windows:
        points.add(stamp - 720 * MINUTE)
    return stamp - max(windows) * MINUTE, sorted(points)


def settle_from(now):
    """First aligned minute m for which m+1min > the repair cutoff."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must include a timezone")
    return (now.astimezone(timezone.utc) - FEATURE_HOLE_REPAIR_WINDOW).replace(
        second=0, microsecond=0
    )


def cross_section(
    aggregates, rows, windows, stamp, now, *, depth_change_min_base_usd=1000
):
    """Combine O(symbols) SQL aggregates with sparse, exact rolling endpoints."""
    stamp = minute_time(stamp)
    windows = window_minutes(windows)
    first_unsettled = settle_from(now)
    lower, points = read_bounds(stamp, windows)
    expected = max(0, (stamp - max(lower, first_unsettled)) // MINUTE + 1)
    summaries = {}
    for row in aggregates:
        if row["symbol"] in summaries:
            raise ValueError("Duplicate cross-section aggregate symbol")
        summaries[row["symbol"]] = row
    grouped = {}
    for row in rows:
        time = minute_time(row["time"])
        if time not in points:
            continue
        by_time = grouped.setdefault(row["symbol"], {})
        if time in by_time:
            raise ValueError("Duplicate cross-section endpoint row")
        by_time[time] = row
    outputs = []
    for symbol in sorted(summaries.keys() | grouped.keys()):
        by_time = grouped.get(symbol, {})
        summary = summaries.get(symbol)
        if summary and summary.get("reference_symbol"):
            continue
        final = (
            summary["all_final"] and summary["unsettled_present"] == expected
            if summary is not None
            else expected == 0
        )
        output = dict(time=stamp, symbol=symbol, is_final=final)
        for time in points:
            row = by_time.get(time)
            output["is_final"] &= (
                row.get("is_final") is True
                if row is not None
                else time < first_unsettled
            )
        for w in windows:
            label = WINDOWS[w]
            for group, metrics in (("trade", TRADES), ("liq", LIQUIDATIONS)):
                count_key = f"{group}_valid_minutes_{label}"
                count = summary[count_key] if summary is not None else 0
                not_collected = group == "trade" and bool(
                    summary and summary.get(f"trade_not_collected_{label}")
                )
                output[count_key] = count
                output[f"{group}_status_{label}"] = (
                    "NOT_COLLECTED"
                    if not_collected
                    else "VALID"
                    if count == w
                    else "INCOMPLETE"
                    if count
                    else "MISSING"
                )
                for metric in metrics:
                    key = f"{metric}_{label}"
                    output[key] = (
                        float(summary[key] or 0)
                        if count == w and not not_collected
                        else None
                    )
        for w in windows:
            pair = [by_time.get(stamp - w * MINUTE), by_time.get(stamp)]
            for metric, (field, state) in ENDPOINTS.items():
                values, ranks = endpoint_inputs(pair, field, state)
                min_base = depth_change_min_base_usd if metric in DEPTH_ENDPOINTS else 0
                value, status = endpoint_change(values, ranks, 1, 0, min_base)
                output[f"{metric}_{WINDOWS[w]}"] = value
                output[f"{metric}_{WINDOWS[w]}_status"] = status
        if 1440 in windows:
            values, ranks = endpoint_inputs(
                [by_time.get(stamp - i * MINUTE) for i in (1440, 720, 0)],
                "oi",
                "oi_status",
            )
            value, status = oi_acceleration(
                dict(zip((0, 720, 1440), values)),
                dict(zip((0, 720, 1440), ranks)),
                1440,
            )
            output["oi_acceleration_24h"] = value
            output["oi_acceleration_24h_status"] = status
        outputs.append(CrossSectionFeature(**output))
    return outputs
