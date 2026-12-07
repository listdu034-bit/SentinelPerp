"""Read-only rolling features derived exclusively from one symbol's minute rows."""

from bisect import bisect_left, bisect_right, insort
from datetime import datetime, timedelta, timezone
from decimal import Decimal, localcontext
from math import isfinite, log
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, create_model

from backend.features.invalidation import FEATURE_HOLE_REPAIR_WINDOW

WINDOWS = {15: "15m", 60: "1h", 360: "6h", 1440: "24h", 4320: "72h"}
MINUTE = timedelta(minutes=1)
FUNDING_PERCENTILE_MINUTES = 10080
FUNDING_PERCENTILE_MIN_SAMPLES = 9072
TRADES = ("delta_usd", "volume_usd", "buy_volume_usd", "sell_volume_usd")
LIQUIDATIONS = ("long_liq_usd", "short_liq_usd")
ENDPOINTS = {
    "price_change_pct": ("price_close", None),
    "oi_change_pct": ("oi", "oi_status"),
    "bid_depth_10bps_change_pct": ("bid_depth_10bps_usd", "book_status"),
    "ask_depth_10bps_change_pct": ("ask_depth_10bps_usd", "book_status"),
}
DEPTH_ENDPOINTS = {"bid_depth_10bps_change_pct", "ask_depth_10bps_change_pct"}
RANK_STATUSES = ("VALID", "ENDPOINT_INVALID", "ENDPOINT_STALE", "ENDPOINT_MISSING")

GroupStatus = Literal["VALID", "INCOMPLETE", "MISSING", "NOT_COLLECTED"]
EndpointStatus = Literal[
    "VALID",
    "ENDPOINT_MISSING",
    "ENDPOINT_STALE",
    "ENDPOINT_INVALID",
    "ZERO_BASE",
    "NOT_COLLECTED",
]
DepthEndpointStatus = Literal[EndpointStatus, "LOW_BASE"]

FundingPercentileStatus = Literal[
    "ENDPOINT_MISSING",
    "ENDPOINT_STALE",
    "ENDPOINT_INVALID",
    "INSUFFICIENT_HISTORY",
    "VALID",
    "NOT_COLLECTED",
]


class RollingRow(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    time: AwareDatetime
    symbol: str
    is_final: bool


# Explicit, closed OpenAPI schema, with flat names matching the minute metrics.
_fields = {}
for _minutes, _label in WINDOWS.items():
    for _metric in (*TRADES, *LIQUIDATIONS, *ENDPOINTS):
        _fields[f"{_metric}_{_label}"] = (float | None, None)
    for _group in ("trade", "liq"):
        _fields[f"{_group}_valid_minutes_{_label}"] = (
            int,
            Field(default=0, ge=0, le=_minutes),
        )
        _fields[f"{_group}_status_{_label}"] = (GroupStatus | None, None)
    for _metric in ENDPOINTS:
        _status = DepthEndpointStatus if _metric in DEPTH_ENDPOINTS else EndpointStatus
        _fields[f"{_metric}_{_label}_status"] = (_status | None, None)
_fields["oi_acceleration_24h"] = (float | None, None)
_fields["oi_acceleration_24h_status"] = (EndpointStatus | None, None)
_fields["funding_percentile_7d"] = (float | None, Field(default=None, gt=0, lt=100))
_fields["funding_percentile_7d_status"] = (FundingPercentileStatus | None, None)
RollingFeature = create_model("RollingFeature", __base__=RollingRow, **_fields)

# One indexable query, including the oldest endpoint needed by the first output.
# Materialize overlapping intent once. Non-overlap makes the join unique per
# minute while preserving one bounded scan of market_features_1m.
ROLLING_QUERY = (
    "WITH modes AS MATERIALIZED (SELECT valid_from,valid_to FROM collection_modes "
    "WHERE symbol=$1 AND valid_from <= $3 "
    "AND (valid_to IS NULL OR valid_to > $2)) "
    "SELECT f.time,f.symbol,f.is_final,CASE WHEN m.valid_from IS NOT NULL "
    "THEN 'NOT_COLLECTED' ELSE f.trade_status END AS trade_status,"
    "liq_status,book_status,oi_status,"
    "delta_usd,volume_usd,buy_volume_usd,sell_volume_usd,long_liq_usd,"
    "short_liq_usd,price_close,oi,bid_depth_10bps_usd,ask_depth_10bps_usd "
    "FROM market_features_1m f LEFT JOIN modes m ON m.valid_from<=f.time "
    "AND (m.valid_to IS NULL OR f.time<m.valid_to) "
    "WHERE f.symbol=$1 AND f.time >= $2 AND f.time <= $3 ORDER BY time"
)


FUNDING_QUERY = (
    "SELECT time,is_final,funding_rate,funding_status FROM market_features_1m "
    "WHERE symbol=$1 AND time >= $2 AND time <= $3 ORDER BY time"
)


def minute_time(value):
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamps must include a timezone")
    value = value.astimezone(timezone.utc)
    if value.second or value.microsecond:
        raise ValueError("Timestamps must be minute-aligned")
    return value


def bounds(start, end):
    start, end = minute_time(start), minute_time(end)
    if end < start or end - start > timedelta(hours=24):
        raise ValueError("Range must be ordered and at most 24 hours")
    return start, end


def window_minutes(windows):
    result = tuple(dict.fromkeys(windows))
    if not result or any(type(w) is not int or w not in WINDOWS for w in result):
        raise ValueError("Windows must be drawn from 15,60,360,1440,4320 minutes")
    return tuple(sorted(result))


def parse_windows(value):
    names = {name: minutes for minutes, name in WINDOWS.items()}
    try:
        return window_minutes(names[part.strip()] for part in value.split(","))
    except KeyError as error:
        raise ValueError("Windows must be 15m,1h,6h,24h,72h") from error


def finite(value):
    return value is not None and isfinite(value)


def group_values(row, metrics, status_key, valid_status, zero_status):
    if row is None:
        return None
    status = row.get(status_key)
    if status == zero_status:
        return (0,) * len(metrics)
    values = tuple(row.get(metric) for metric in metrics)
    return values if status == valid_status and all(map(finite, values)) else None


def endpoint_inputs(grid, field, status_key):
    """Validate each minute once; reuse across all requested endpoint pairs."""
    values, ranks = [], []
    for row in grid:
        if row is None:
            value, rank = None, 3  # missing overrides stale and invalid
        else:
            value = row.get(field)
            status = row.get(status_key) if status_key else "VALID"
            rank = (
                4
                if status == "NOT_COLLECTED"
                else 2
                if status == "STALE"
                else 1
                if status != "VALID" or not finite(value)
                else 0
            )
        values.append(value)
        ranks.append(rank)
    return values, ranks


def endpoint_change(values, ranks, index, previous, min_base=0):
    """Identical endpoint precedence and DOUBLE arithmetic for both read views."""
    rank = max(ranks[index], ranks[previous])
    if rank == 4:
        return None, "NOT_COLLECTED"
    if rank:
        return None, RANK_STATUSES[rank]
    if values[previous] == 0:
        return None, "ZERO_BASE"
    if 0 < values[previous] < min_base:
        return None, "LOW_BASE"
    return (float(values[index]) / float(values[previous]) - 1) * 100, "VALID"


def oi_acceleration(values, ranks, index):
    """Two 12h log changes in percentage points, reusing all three OI ranks."""
    rank = max(ranks[index], ranks[index - 720], ranks[index - 1440])
    if rank == 4:
        return None, "NOT_COLLECTED"
    if rank:
        return None, RANK_STATUSES[rank]
    current, middle, previous = (
        values[index],
        values[index - 720],
        values[index - 1440],
    )
    if min(current, middle, previous) <= 0:
        # ln is undefined for nonpositive numerators as well as denominators.
        return None, "ZERO_BASE"
    a, b, c = (log(float(value)) for value in (current, middle, previous))
    # Log differences are equivalent to log ratios without ratio overflow/underflow.
    return ((a - b) - (b - c)) * 100, "VALID"


def funding_percentiles(rows, start, end, settled_close, symbol):
    """Exact DOUBLE mid-ranks with a sliding sorted list and unsettled prefix."""
    first = start - (FUNDING_PERCENTILE_MINUTES - 1) * MINUTE
    by_time, symbols = {}, set()
    for row in rows:
        stamp = minute_time(row["time"])
        if not first <= stamp <= end:
            continue
        if stamp in by_time:
            raise ValueError("Duplicate funding minute row")
        by_time[stamp] = row
        # FUNDING_QUERY is scoped to one symbol but intentionally omits its column.
        # Validate explicit symbols supplied by direct callers against the main rows.
        if row.get("symbol") is not None:
            symbols.add(row["symbol"])
    if len(symbols) > 1 or (symbols and symbol and symbols != {symbol}):
        raise ValueError("Funding rows must belong to the same one symbol")
    symbol = symbol or next(iter(symbols), "")
    length = (end - first) // MINUTE + 1
    grid = [by_time.get(first + i * MINUTE) for i in range(length)]
    values, ranks = endpoint_inputs(grid, "funding_rate", "funding_status")
    samples, unsettled, outputs = [], [0], []
    for i, row in enumerate(grid):
        pending = (
            row.get("is_final") is not True
            if row is not None
            else first + (i + 1) * MINUTE > settled_close
        )
        unsettled.append(unsettled[-1] + pending)
        if i >= FUNDING_PERCENTILE_MINUTES:
            expired = i - FUNDING_PERCENTILE_MINUTES
            if ranks[expired] == 0:
                samples.pop(bisect_left(samples, values[expired]))
        if ranks[i] == 0:
            insort(samples, values[i])
        if i < FUNDING_PERCENTILE_MINUTES - 1:
            continue
        value = None
        if ranks[i] == 4:
            status = "NOT_COLLECTED"
        elif ranks[i]:
            status = RANK_STATUSES[ranks[i]]
        elif len(samples) < FUNDING_PERCENTILE_MIN_SAMPLES:
            status = "INSUFFICIENT_HISTORY"
        else:
            status = "VALID"
            lower = bisect_left(samples, values[i])
            equal = bisect_right(samples, values[i]) - lower
            value = 100 * (lower + 0.5 * equal) / len(samples)
        left = i - FUNDING_PERCENTILE_MINUTES + 1
        outputs.append((value, status, unsettled[i + 1] == unsettled[left]))
    return symbol, outputs


def rolling(
    rows,
    windows,
    start: datetime,
    end: datetime,
    now: datetime,
    *,
    funding_rows=None,
    depth_change_min_base_usd=1000,
) -> list[RollingFeature]:
    """Inclusive output minutes; sums (T-W,T], endpoint pair T and T-W.

    Supply [start-max(W),end] to include the first longest-window endpoint.
    Missing minutes remain absent, never synthesized as valid zeroes.
    """
    start, end = bounds(start, end)
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must include a timezone")
    settled_close = now.astimezone(timezone.utc) - FEATURE_HOLE_REPAIR_WINDOW
    windows = window_minutes(windows)
    first = start - max(windows) * MINUTE
    by_time, symbols = {}, set()
    for source in rows:
        stamp = minute_time(source["time"])
        if not first <= stamp <= end:
            continue
        if stamp in by_time:
            raise ValueError("Duplicate minute row")
        by_time[stamp] = source
        symbols.add(source["symbol"])
    if len(symbols) > 1:
        raise ValueError("Rows must belong to one symbol")
    # The route supplies the requested symbol for an entirely missing history.
    symbol = next(iter(symbols), "")
    funding = None
    if funding_rows is not None:
        symbol, funding = funding_percentiles(
            funding_rows, start, end, settled_close, symbol
        )
    length = (end - first) // MINUTE + 1
    grid = [by_time.get(first + i * MINUTE) for i in range(length)]
    endpoint_data = {
        metric: endpoint_inputs(grid, field, state)
        for metric, (field, state) in ENDPOINTS.items()
    }
    acceleration = endpoint_data["oi_change_pct"] if 1440 in windows else None
    # Build names once per window, rather than per output minute.
    layouts = []
    for w in windows:
        label = WINDOWS[w]
        groups = [
            (
                counts_key,
                f"{counts_key}_valid_minutes_{label}",
                f"{counts_key}_status_{label}",
                [(metric, f"{metric}_{label}") for metric in metrics],
            )
            for counts_key, metrics in (("trade", TRADES), ("liq", LIQUIDATIONS))
        ]
        pairs = [
            (
                f"{metric}_{label}",
                f"{metric}_{label}_status",
                *endpoint_data[metric],
                depth_change_min_base_usd if metric in DEPTH_ENDPOINTS else 0,
            )
            for metric in ENDPOINTS
        ]
        layouts.append((w, groups, pairs))
    not_collected = {"trade": [0], "liq": [0]}
    unsettled = [0]
    counts = {"trade": [0], "liq": [0]}
    totals = {metric: [Decimal(0)] for metric in (*TRADES, *LIQUIDATIONS)}
    # 700 digits cover the full finite DOUBLE exponent range plus 5761 rows;
    # exact decimal prefixes avoid order dependence and cancellation on subtraction.
    with localcontext() as context:
        context.prec = 700
        for index, row in enumerate(grid):
            pending = (
                row.get("is_final") is not True
                if row is not None
                else first + (index + 1) * MINUTE > settled_close
            )
            unsettled.append(unsettled[-1] + pending)
            for group, metrics, key, valid, zero in (
                ("trade", TRADES, "trade_status", "VALID", "ZERO"),
                ("liq", LIQUIDATIONS, "liq_status", "OBSERVED", "NONE_OBSERVED"),
            ):
                status = row.get(key) if row is not None else None
                not_collected[group].append(
                    not_collected[group][-1] + (status == "NOT_COLLECTED")
                )
                values = group_values(row, metrics, key, valid, zero)
                counts[group].append(counts[group][-1] + (values is not None))
                for metric, value in zip(metrics, values or (0,) * len(metrics)):
                    totals[metric].append(totals[metric][-1] + Decimal(str(value)))
        result = []
        for i in range(max(windows), length):
            output = dict(
                time=first + i * MINUTE,
                symbol=symbol,
                is_final=unsettled[i + 1] == unsettled[i - max(windows)],
            )
            for w, groups, pairs in layouts:
                # Inclusive prefix indices: sums exclude the left endpoint.
                left, right = i - w + 1, i + 1
                for group, count_key, state_key, metrics in groups:
                    count = counts[group][right] - counts[group][left]
                    absent_by_design = (
                        not_collected[group][right] > not_collected[group][left]
                    )
                    output[count_key] = count
                    output[state_key] = (
                        "NOT_COLLECTED"
                        if absent_by_design
                        else "VALID"
                        if count == w
                        else "INCOMPLETE"
                        if count
                        else "MISSING"
                    )
                    for metric, key in metrics:
                        output[key] = (
                            float(totals[metric][right] - totals[metric][left])
                            if count == w and not absent_by_design
                            else None
                        )
                for key, state_key, values, ranks, min_base in pairs:
                    value, status = endpoint_change(values, ranks, i, i - w, min_base)
                    output[key], output[state_key] = value, status
            if acceleration is not None:
                output["oi_acceleration_24h"], output["oi_acceleration_24h_status"] = (
                    oi_acceleration(*acceleration, i)
                )
            if funding is not None:
                value, status, final = funding[i - max(windows)]
                output["funding_percentile_7d"] = value
                output["funding_percentile_7d_status"] = status
                output["is_final"] &= final
            result.append(RollingFeature(**output))
    return result
