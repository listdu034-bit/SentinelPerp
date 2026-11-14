"""SQL short-window aggregates plus sparse Python endpoint calculations."""

from datetime import timezone

from pydantic import create_model

from backend.features.invalidation import FEATURE_HOLE_REPAIR_WINDOW
from backend.features.rolling import (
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

# Explicit allowlist: long sums and funding never enter the response/OpenAPI.
_names = {"oi_acceleration_24h", "oi_acceleration_24h_status"}
for _minutes, _label in WINDOWS.items():
    for _metric in ENDPOINTS:
        _names.update((f"{_metric}_{_label}", f"{_metric}_{_label}_status"))
    if _minutes <= 360:
        _names.update(f"{metric}_{_label}" for metric in (*TRADES, *LIQUIDATIONS))
        for _group in ("trade", "liq"):
            _names.update(
                (f"{_group}_valid_minutes_{_label}", f"{_group}_status_{_label}")
            )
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


def aggregate_query(windows):
    """Only validated constant window lengths enter SQL; timestamps are bound."""
    windows = window_minutes(windows)
    short = [w for w in windows if w <= 360]
    if not short:
        raise ValueError("Aggregate query requires a short window")
    projected = [
        "time",
        "symbol",
        "is_final",
        "trade_status",
        "liq_status",
        *TRADES,
        *LIQUIDATIONS,
    ]
    bucket = (
        "CASE "
        + " ".join(
            f"WHEN time > $1::timestamptz - interval '{w} minutes' THEN {w}"
            for w in short
        )
        + f" ELSE {max(short) + 1} END AS bucket"
    )
    projected.append(bucket)
    partials = [
        "symbol",
        "bucket",
        "max(time) AS time",
        "bool_and(is_final IS TRUE) AS all_final",
        "count(*) FILTER (WHERE time >= $3) AS unsettled_present",
    ]
    fields = [
        "symbol",
        "bool_and(all_final) AS all_final",
        "sum(unsettled_present::integer) AS unsettled_present",
    ]
    for group, metrics, valid, zero in (
        ("trade", TRADES, "VALID", "ZERO"),
        ("liq", LIQUIDATIONS, "OBSERVED", "NONE_OBSERVED"),
    ):
        # PG orders NaN above +Infinity. NULL yields NULL, rejected by FILTER.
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
        for w in short:
            label = WINDOWS[w]
            within = f"time > $1::timestamptz - interval '{w} minutes'"
            fields.append(
                f"coalesce(sum({group}_count::integer) FILTER (WHERE {within}),0) "
                f'AS "{group}_valid_minutes_{label}"'
            )
            fields.extend(
                f'sum({metric}) FILTER (WHERE {within}) AS "{metric}_{label}"'
                for metric in metrics
            )
    # Every bucket lies wholly inside/outside each selected window. Its max(time)
    # is therefore an exact membership representative, including the lone T-S
    # bucket, which contributes only finality. First reduce to <=4 rows/symbol;
    # window FILTERs then operate on those partials, not the dense minute rows.
    # OFFSET 0 preserves the once-per-row finite predicate projection.
    return (
        "SELECT "
        + ",".join(fields)
        + " FROM (SELECT "
        + ",".join(partials)
        + " FROM (SELECT "
        + ",".join(projected)
        + " FROM market_features_1m WHERE time >= $2 AND time <= $1 "
        "OFFSET 0) AS minutes GROUP BY symbol,bucket) AS buckets GROUP BY symbol"
    )


def read_bounds(stamp, windows):
    short = tuple(w for w in windows if w <= 360)
    points = {stamp, *(stamp - w * MINUTE for w in windows)}
    if 1440 in windows:
        points.add(stamp - 720 * MINUTE)
    return stamp - max(short, default=0) * MINUTE, sorted(points)


def settle_from(now):
    """First aligned minute m for which m+1min > the repair cutoff."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must include a timezone")
    return (now.astimezone(timezone.utc) - FEATURE_HOLE_REPAIR_WINDOW).replace(
        second=0, microsecond=0
    )


def cross_section(aggregates, rows, windows, stamp, now):
    """Combine O(symbols) SQL aggregates with sparse, exact rolling endpoints."""
    stamp = minute_time(stamp)
    windows = window_minutes(windows)
    first_unsettled = settle_from(now)
    lower, points = read_bounds(stamp, windows)
    short = tuple(w for w in windows if w <= 360)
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
        final = True
        if short:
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
        for w in short:
            label = WINDOWS[w]
            for group, metrics in (("trade", TRADES), ("liq", LIQUIDATIONS)):
                count_key = f"{group}_valid_minutes_{label}"
                count = summary[count_key] if summary is not None else 0
                output[count_key] = count
                output[f"{group}_status_{label}"] = (
                    "VALID" if count == w else "INCOMPLETE" if count else "MISSING"
                )
                for metric in metrics:
                    key = f"{metric}_{label}"
                    output[key] = float(summary[key] or 0) if count == w else None
        for w in windows:
            pair = [by_time.get(stamp - w * MINUTE), by_time.get(stamp)]
            for metric, (field, state) in ENDPOINTS.items():
                values, ranks = endpoint_inputs(pair, field, state)
                value, status = endpoint_change(values, ranks, 1, 0)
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
