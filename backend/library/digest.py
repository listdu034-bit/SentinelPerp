"""Pure phase metrics over generic minute rows.

Rows are mappings with ``time`` and ``symbol`` plus the ``market_features_1m``
value and status columns. This module does not query a database: a saved case
passes ``library_case_minutes``, and a live scan can pass recent
``market_features_1m`` rows with the same column names.

Phase bounds are half-open and UTC. The minute at ``top_at`` belongs to
``fall``, not ``rise``, so a phase price can differ from the marker-to-marker
summary stored on the case.
"""

import bisect
import hashlib
import json
import math
from datetime import timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal

from backend.analysis.explain_view import money, percent


def canonical(value):
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def finite(value):
    return (
        value is not None
        and isinstance(value, (int, float))
        and math.isfinite(value)
    )


BTC = "BTC-USDT-SWAP"
ETH = "ETH-USDT-SWAP"
METRIC_PHASES = ("pre", "rise", "fall", "launch")
# Bump when metric code changes. Stored rows are then a lookup miss.
DIGEST_VERSION = "digest-v1"
MARKER_KEYS = (
    "window_start",
    "window_end",
    "bottom_at",
    "top_at",
    "end_bottom_at",
)
HOUR_CAP = 336
SOURCE_COLUMNS = {
    "trade": "trade_status",
    "oi": "oi_status",
    "funding": "funding_status",
    "basis": "basis_status",
    "obi_10bps": "obi_10bps_status",
    "liq": "liq_status",
    "account_ls": "account_ls_status",
    "top_account_ls": "top_account_ls_status",
}
VALID_STATUS = {
    "trade": {"VALID", "ZERO"},
    "liq": {"OBSERVED", "NONE_OBSERVED"},
    **{
        source: {"VALID"}
        for source in SOURCE_COLUMNS
        if source not in {"trade", "liq"}
    },
}
LABELS = {
    "price": "价格",
    "oi": "持仓量 (USD)",
    "funding_avg": "资金费均值",
    "funding_max": "资金费最高",
    "funding_min": "资金费最低",
    "delta": "主动买卖差合计",
    "vol_per_hour": "每小时成交额",
    "vol_ratio": "相对起涨前成交",
    "basis_avg": "基差均值",
    "basis_min": "基差最低",
    "obi_avg": "盘口失衡 10bps",
    "liq_long": "爆仓多",
    "liq_short": "爆仓空",
    "ls_end": "散户多空比期末",
    "top_ls_end": "大户多空比期末",
    "excess_vs_btc": "相对 BTC",
    "quality": "数据质量",
}


def utc(time):
    if time.tzinfo is None:
        raise ValueError("minute time must be timezone-aware")
    return time.astimezone(timezone.utc)


def iso(time):
    return utc(time).isoformat().replace("+00:00", "Z")


def stable(value):
    if value is None:
        return None
    number = round(float(value), 10)
    return 0.0 if number == 0 else number


def phase_bounds(window_start, window_end, bottom_at, top_at, end_bottom_at):
    """Half-open UTC bounds. ``pre`` is clipped by the window start."""
    start, end = utc(window_start), utc(window_end)
    bottom, top, end_bottom = utc(bottom_at), utc(top_at), utc(end_bottom_at)
    return {
        "pre": (max(start, bottom - timedelta(hours=24)), bottom),
        "rise": (bottom, top),
        "fall": (top, end_bottom),
        "after": (end_bottom, end),
        "launch": (bottom, bottom + timedelta(hours=6)),
    }


def _hours(start, end):
    return (end - start).total_seconds() / 3600


def _metric(identifier, value, display, reason=None):
    item = {
        "id": identifier,
        "label": LABELS[identifier.rsplit(".", 1)[-1]],
        "value": value if isinstance(value, dict) else stable(value),
        "display": display,
    }
    if item["value"] is None:
        item["reason"] = reason or "没有可用数据"
    return item


def _percent_ratio(identifier, ratio, reason):
    if ratio is None:
        return _metric(identifier, None, None, reason)
    return _metric(identifier, ratio, percent(ratio * 100))


def _places(value, pattern):
    number = Decimal(str(value))
    return number.quantize(Decimal(pattern), rounding=ROUND_HALF_UP)


def _funding(rate):
    points = _places(Decimal(str(rate)) * 100, "0.0001")
    sign = "−" if points < 0 else ""
    return f"{sign}{abs(points):.4f}%"


def _basis(value):
    sign = "−" if value < 0 else ""
    return f"{sign}{abs(value):.2f} bps"


def _obi(value):
    if value == 0:
        return "0.000"
    sign = "−" if value < 0 else "+"
    return f"{sign}{abs(value):.3f}"


def _mean(values):
    return stable(sum(values) / len(values)) if values else None


def _indexed(rows):
    """Per symbol, last duplicate minute wins, sorted by UTC time once."""
    by_symbol = {}
    for row in rows:
        stamp = utc(row["time"])
        by_symbol.setdefault(row["symbol"], {})[stamp] = row
    indexed = {}
    for symbol, rows_at in by_symbol.items():
        stamps = sorted(rows_at)
        indexed[symbol] = (stamps, [rows_at[stamp] for stamp in stamps])
    return indexed


def _between(series, start, end):
    if not series:
        return []
    times, rows = series
    left = bisect.bisect_left(times, start)
    right = bisect.bisect_left(times, end)
    return rows[left:right]


def _status(row, source):
    value = row.get(SOURCE_COLUMNS[source])
    return "NULL" if value is None else value


def _quality(rows, start, end):
    expected = max(0, int((end - start) / timedelta(minutes=1)))
    present = len(rows)
    sources = {}
    for source, valid in VALID_STATUS.items():
        counts = {}
        for row in rows:
            status = _status(row, source)
            if status in valid or status == "NOT_COLLECTED":
                continue
            counts[status] = counts.get(status, 0) + 1
        if counts:
            sources[source] = {"non_valid": sum(counts.values()), "statuses": counts}
    value = {
        "minutes_expected": expected,
        "minutes_present": present,
        "missing_minutes": expected - present,
        "sources": sources,
    }
    return value, f"{present}/{expected}"


def _closes(rows):
    return [row["price_close"] for row in rows if finite(row.get("price_close"))]


def _positive_oi(rows):
    return [
        row["oi_usd"]
        for row in rows
        if row.get("oi_status") == "VALID"
        and finite(row.get("oi_usd"))
        and row["oi_usd"] > 0
    ]


def _funding_values(rows):
    return [
        row["funding_rate"]
        for row in rows
        if row.get("funding_status") == "VALID" and finite(row.get("funding_rate"))
    ]


def _trade_numbers(rows, column):
    seen = False
    total = 0.0
    for row in rows:
        status = row.get("trade_status")
        if status == "ZERO":
            seen = True
            continue
        if status == "VALID" and finite(row.get(column)):
            seen = True
            total += row[column]
    return stable(total) if seen else None


def _valid_numbers(rows, column, status_column):
    values = [
        row[column]
        for row in rows
        if row.get(status_column) == "VALID" and finite(row.get(column))
    ]
    return values


def _last_valid(rows, column, status_column):
    last = None
    for row in rows:
        if row.get(status_column) == "VALID" and finite(row.get(column)):
            last = row[column]
    return stable(last)


def _liquidations(rows):
    seen = False
    long_usd = short_usd = 0.0
    for row in rows:
        status = row.get("liq_status")
        if status == "NONE_OBSERVED":
            seen = True
            continue
        if status != "OBSERVED":
            continue
        long = row.get("long_liq_usd")
        short = row.get("short_liq_usd")
        if finite(long) or finite(short):
            seen = True
            long_usd += long if finite(long) else 0.0
            short_usd += short if finite(short) else 0.0
    if not seen:
        return None, None
    return stable(long_usd), stable(short_usd)


def _ratio(end, start):
    if not start:
        return None
    return stable(end / start - 1)


def _price_metric(identifier, rows):
    closes = _closes(rows)
    if not closes:
        return _metric(identifier, None, None, "没有可用的收盘价")
    ratio = _ratio(closes[-1], closes[0])
    if ratio is None:
        return _metric(identifier, None, None, "起始价格为 0")
    return _percent_ratio(identifier, ratio, None)


def _oi_metric(identifier, rows):
    values = _positive_oi(rows)
    if len(values) < 1:
        return _metric(identifier, None, None, "没有有效的正持仓")
    return _percent_ratio(identifier, _ratio(values[-1], values[0]), None)


def _case_metrics(phase, rows, start, end, pre_rate):
    prefix = phase
    hours = _hours(start, end)
    funding = _funding_values(rows)
    delta = _trade_numbers(rows, "delta_usd")
    volume = _trade_numbers(rows, "volume_usd")
    rate = stable(volume / hours) if volume is not None and hours > 0 else None
    if volume is None:
        rate_reason = "没有有效成交"
    elif hours <= 0:
        rate_reason = "阶段时长为 0"
    else:
        rate_reason = None
    if phase == "pre":
        ratio, ratio_reason = None, "本阶段是比较基准"
    elif rate is None:
        ratio, ratio_reason = None, rate_reason
    elif pre_rate in (None, 0):
        ratio, ratio_reason = None, "起涨前没有可比较的每小时成交额"
    else:
        ratio, ratio_reason = stable(rate / pre_rate), None
    basis = _valid_numbers(rows, "basis_mark_index_bps", "basis_status")
    obi = _valid_numbers(rows, "obi_10bps", "obi_10bps_status")
    basis_avg, basis_min = _mean(basis), stable(min(basis)) if basis else None
    obi_avg = _mean(obi)
    funding_avg = _mean(funding)
    funding_max = stable(max(funding)) if funding else None
    funding_min = stable(min(funding)) if funding else None
    long_usd, short_usd = _liquidations(rows)
    retail = _last_valid(rows, "account_ls_ratio", "account_ls_status")
    whales = _last_valid(rows, "top_account_ls_ratio", "top_account_ls_status")
    quality, quality_display = _quality(rows, start, end)
    missing_funding = None if funding else "没有有效资金费"
    metrics = [
        _price_metric(f"{prefix}.price", rows),
        _oi_metric(f"{prefix}.oi", rows),
        _metric(
            f"{prefix}.funding_avg",
            funding_avg,
            _funding(funding_avg) if funding_avg is not None else None,
            missing_funding,
        ),
        _metric(
            f"{prefix}.funding_max",
            funding_max,
            _funding(funding_max) if funding_max is not None else None,
            missing_funding,
        ),
        _metric(
            f"{prefix}.funding_min",
            funding_min,
            _funding(funding_min) if funding_min is not None else None,
            missing_funding,
        ),
        _metric(
            f"{prefix}.delta",
            delta,
            money(delta) if delta is not None else None,
            None if delta is not None else "没有有效成交",
        ),
        _metric(
            f"{prefix}.vol_per_hour",
            rate,
            money(rate) if rate is not None else None,
            rate_reason,
        ),
        _metric(
            f"{prefix}.vol_ratio",
            ratio,
            f"×{ratio:.1f}" if ratio is not None else None,
            ratio_reason,
        ),
        _metric(
            f"{prefix}.basis_avg",
            basis_avg,
            _basis(basis_avg) if basis_avg is not None else None,
            None if basis else "没有有效基差",
        ),
        _metric(
            f"{prefix}.basis_min",
            basis_min,
            _basis(basis_min) if basis_min is not None else None,
            None if basis else "没有有效基差",
        ),
        _metric(
            f"{prefix}.obi_avg",
            obi_avg,
            _obi(obi_avg) if obi_avg is not None else None,
            None if obi else "没有有效盘口失衡",
        ),
        _metric(
            f"{prefix}.liq_long",
            long_usd,
            money(long_usd) if long_usd is not None else None,
            None if long_usd is not None else "没有有效爆仓观测",
        ),
        _metric(
            f"{prefix}.liq_short",
            short_usd,
            money(short_usd) if short_usd is not None else None,
            None if short_usd is not None else "没有有效爆仓观测",
        ),
        _metric(
            f"{prefix}.ls_end",
            retail,
            f"{retail:.2f}" if retail is not None else None,
            None if retail is not None else "没有有效散户多空比",
        ),
        _metric(
            f"{prefix}.top_ls_end",
            whales,
            f"{whales:.2f}" if whales is not None else None,
            None if whales is not None else "没有有效大户多空比",
        ),
        _metric(f"{prefix}.excess_vs_btc", None, None, "没有 BTC 价格"),
        _metric(f"{prefix}.quality", quality, quality_display),
    ]
    return {
        "start": iso(start),
        "end": iso(end),
        "hours": stable(hours),
        "volume_usd": volume,
        "metrics": metrics,
    }


def _context_key(symbol, used):
    base = symbol.split("-", 1)[0].lower() or symbol.lower()
    key = base
    suffix = 2
    while key in used:
        key = f"{base}{suffix}"
        suffix += 1
    used.add(key)
    return key


def _context_phase(key, phase, rows):
    return {
        "metrics": [
            _price_metric(f"{key}.{phase}.price", rows),
            _oi_metric(f"{key}.{phase}.oi", rows),
        ]
    }


def _apply_excess(phase_body, btc_price):
    price = next(
        item["value"] for item in phase_body["metrics"] if item["id"].endswith(".price")
    )
    identifier = next(
        item["id"]
        for item in phase_body["metrics"]
        if item["id"].endswith(".excess_vs_btc")
    )
    if btc_price is None:
        replacement = _metric(identifier, None, None, "没有 BTC 价格")
    elif price is None:
        replacement = _metric(identifier, None, None, "没有可用的收盘价")
    else:
        value = stable(price - btc_price)
        replacement = _metric(identifier, value, percent(value * 100))
    phase_body["metrics"] = [
        replacement if item["id"] == identifier else item
        for item in phase_body["metrics"]
    ]


def _hour_starts(window_start, window_end):
    start = utc(window_start).replace(minute=0, second=0, microsecond=0)
    last = utc(window_end - timedelta(microseconds=1)).replace(
        minute=0, second=0, microsecond=0
    )
    hours = []
    hour = start
    while hour <= last:
        hours.append(hour)
        hour += timedelta(hours=1)
    if len(hours) > HOUR_CAP:
        hours = hours[-HOUR_CAP:]
    return hours


def _hour_rows(rows, hour, window_start, window_end):
    start = max(hour, utc(window_start))
    end = min(hour + timedelta(hours=1), utc(window_end))
    return _between(rows, start, end)


def _last_close(rows):
    closes = _closes(rows)
    return stable(closes[-1]) if closes else None


def _hourly(indexed, window_start, window_end, symbol, context):
    points = []
    window_start, window_end = utc(window_start), utc(window_end)
    case_rows = indexed.get(symbol)
    for hour in _hour_starts(window_start, window_end):
        rows = _hour_rows(case_rows, hour, window_start, window_end)
        funding = _funding_values(rows)
        long_usd, short_usd = _liquidations(rows)
        oi = _positive_oi(rows)
        point = {
            "hour": iso(hour),
            "close": _last_close(rows),
            "oi_usd": stable(oi[-1]) if oi else None,
            "funding_avg": _mean(funding),
            "delta_usd": _trade_numbers(rows, "delta_usd"),
            "volume_usd": _trade_numbers(rows, "volume_usd"),
            "liq_long": long_usd,
            "liq_short": short_usd,
            "context": {},
        }
        for key, ctx_symbol in context:
            ctx_rows = _hour_rows(
                indexed.get(ctx_symbol), hour, window_start, window_end
            )
            point["context"][key] = _last_close(ctx_rows)
        points.append(point)
    return points


def build_digest(
    rows,
    *,
    symbol,
    window_start,
    window_end,
    bottom_at,
    top_at,
    end_bottom_at,
    context_symbols=(BTC, ETH),
):
    """Metrics for ``pre``, ``rise``, ``fall`` and ``launch``, plus the chart series.

    ``after`` is returned as bounds only. Context symbols contribute price and
    open interest. A requested symbol with no rows is still listed, with nulls.
    """
    bounds = phase_bounds(
        window_start, window_end, bottom_at, top_at, end_bottom_at
    )
    indexed = _indexed(rows)
    case_rows = indexed.get(symbol)
    pre_rows = _between(case_rows, *bounds["pre"])
    pre_volume = _trade_numbers(pre_rows, "volume_usd")
    pre_hours = _hours(*bounds["pre"])
    pre_rate = None
    if pre_volume is not None and pre_hours > 0:
        pre_rate = stable(pre_volume / pre_hours)
    after_start, after_end = bounds["after"]
    phases = {"after": {"start": iso(after_start), "end": iso(after_end)}}
    for name in METRIC_PHASES:
        phases[name] = _case_metrics(
            name, _between(case_rows, *bounds[name]), *bounds[name], pre_rate
        )
    # Dict insertion above put ``after`` first. Rebuild in display order.
    phases = {
        **{name: phases[name] for name in METRIC_PHASES},
        "after": phases["after"],
    }
    used = set()
    context = {}
    selected = []
    for ctx_symbol in dict.fromkeys(context_symbols):
        if ctx_symbol == symbol:
            continue
        key = _context_key(ctx_symbol, used)
        ctx_rows = indexed.get(ctx_symbol)
        context[key] = {
            "symbol": ctx_symbol,
            "phases": {
                name: _context_phase(
                    key, name, _between(ctx_rows, *bounds[name])
                )
                for name in METRIC_PHASES
            },
        }
        selected.append((key, ctx_symbol))
    btc = context.get("btc")
    for name in METRIC_PHASES:
        btc_price = None
        if btc is not None:
            btc_price = next(
                item["value"]
                for item in btc["phases"][name]["metrics"]
                if item["id"].endswith(".price")
            )
        _apply_excess(phases[name], btc_price)
    return {
        "symbol": symbol,
        "window": {"start": iso(window_start), "end": iso(window_end)},
        "phases": phases,
        "context": context,
        "hourly": _hourly(indexed, window_start, window_end, symbol, selected),
    }


def metric_index(digest):
    found = {}
    for phase in digest["phases"].values():
        for item in phase.get("metrics", []):
            found[item["id"]] = item
    for ctx in digest["context"].values():
        for phase in ctx["phases"].values():
            for item in phase["metrics"]:
                found[item["id"]] = item
    return found


def _prompt_metric(item):
    view = {"id": item["id"], "label": item["label"], "display": item["display"]}
    if item["value"] is None:
        view["reason"] = item.get("reason")
    elif item["id"].endswith(".quality"):
        view["quality"] = item["value"]
    return view


def _prompt_hour(point):
    def price(value):
        return None if value is None else f"{value:.6g}"

    def cash(value):
        return None if value is None else money(value)

    return {
        "hour": point["hour"],
        "close": price(point["close"]),
        "oi_usd": cash(point["oi_usd"]),
        "funding_avg": (
            None if point["funding_avg"] is None else _funding(point["funding_avg"])
        ),
        "delta_usd": cash(point["delta_usd"]),
        "volume_usd": cash(point["volume_usd"]),
        "liq_long": cash(point["liq_long"]),
        "liq_short": cash(point["liq_short"]),
        "context": {
            key: price(value) for key, value in point["context"].items()
        },
    }


def prompt_view(digest):
    """Display payload for the model. ``after`` and raw metric values stay out."""
    after = digest["phases"]["after"]["start"]
    phases = {}
    for name in METRIC_PHASES:
        phase = digest["phases"][name]
        phases[name] = {
            "start": phase["start"],
            "end": phase["end"],
            "hours": phase["hours"],
            "metrics": [_prompt_metric(item) for item in phase["metrics"]],
        }
    context = {}
    for key, ctx in digest["context"].items():
        context[key] = {
            "symbol": ctx["symbol"],
            "phases": {
                name: {
                    "metrics": [
                        _prompt_metric(item) for item in phase["metrics"]
                    ]
                }
                for name, phase in ctx["phases"].items()
            },
        }
    return {
        "symbol": digest["symbol"],
        "tags_version": digest.get("tags_version"),
        "tags": digest.get("tags", []),
        "phases": phases,
        "context": context,
        "hourly": [
            _prompt_hour(point)
            for point in digest["hourly"]
            if point["hour"] < after
        ],
    }


def usable_metric_ids(digest):
    return {
        identifier
        for identifier, item in metric_index(digest).items()
        if item["value"] is not None
    }


def digest_key(case):
    """Key for a stored digest. It does not hash minute values.

    The content fingerprint includes those values, so it cannot be known
    until the digest has been computed. Minutes for a case do not change,
    and the markers, tag version and digest version select the row.
    """
    from backend.library.tags import TAGS_VERSION

    payload = {
        "digest_version": DIGEST_VERSION,
        "markers": {key: iso(case[key]) for key in MARKER_KEYS},
        "tags_version": TAGS_VERSION,
    }
    return hashlib.sha256(canonical(payload).encode()).hexdigest()


def compute_case_digest(case, rows):
    """Digest, rule tags, and a fingerprint of digest, markers and tag version."""
    from backend.library.tags import TAGS_VERSION, match_tags

    digest = build_digest(
        rows,
        symbol=case["symbol"],
        window_start=case["window_start"],
        window_end=case["window_end"],
        bottom_at=case["bottom_at"],
        top_at=case["top_at"],
        end_bottom_at=case["end_bottom_at"],
        context_symbols=tuple(case.get("context_symbols") or ()),
    )
    version = TAGS_VERSION
    digest["tags"] = match_tags(digest)
    digest["tags_version"] = version
    markers = {
        key: iso(case[key])
        for key in (
            "window_start",
            "window_end",
            "bottom_at",
            "top_at",
            "end_bottom_at",
        )
    }
    digest["markers"] = markers
    digest["fingerprint"] = fingerprint_for(digest, markers, version)
    return digest


def fingerprint_for(digest, markers, tags_version):
    payload = {
        "digest": {key: value for key, value in digest.items() if key != "fingerprint"},
        "markers": markers,
        "tags_version": tags_version,
    }
    return hashlib.sha256(canonical(payload).encode()).hexdigest()
