"""Pure parsers, mark minute aggregator, and PostgresCallback writers for Binance S2."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from math import isfinite
from typing import Any

import asyncpg
import structlog
from cryptofeed.backends.backend import RetryPolicy
from cryptofeed.backends.postgres import PostgresCallback

from backend.collector.book_depth import (
    BandDepth,
    band_invalid_reason,
    book_band_depth,
)

log = structlog.get_logger(__name__)

MINUTE = timedelta(minutes=1)
TAKER_CLAMP_ABS_TOL = Decimal("1e-6")
TAKER_CLAMP_REL_TOL = Decimal("1e-3")

# ~60s retry window (14 sleeps: 0.5, 1, 2, 4, 5*10 = 57.5s base, ~58-86s with jitter).
BINANCE_RETRY_POLICY = RetryPolicy(
    max_attempts=15, base=0.5, max_delay=5.0, jitter=True
)


@dataclass(frozen=True)
class Kline1mRow:
    time: datetime
    symbol: str
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    quote_volume: Decimal
    trade_count: int
    taker_buy_volume: Decimal
    taker_buy_quote_volume: Decimal
    source: str
    receipt_timestamp: datetime


@dataclass(frozen=True)
class SpotKline1mRow:
    time: datetime
    symbol: str
    spot_symbol: str
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    quote_volume: Decimal
    trades: int
    taker_buy_quote_volume: Decimal
    received_at: datetime


@dataclass(frozen=True)
class Mark1mRow:
    time: datetime
    symbol: str
    mark_price: Decimal
    index_price: Decimal | None
    funding_rate_est: Decimal
    next_funding_time: datetime
    event_time: datetime
    receipt_timestamp: datetime


@dataclass(frozen=True)
class LiquidationRow:
    time: datetime
    symbol: str
    side: str
    quantity: Decimal
    price: Decimal
    receipt_timestamp: datetime


@dataclass(frozen=True)
class FundingRow:
    time: datetime
    symbol: str
    funding_rate: Decimal
    mark_price: Decimal | None
    rate_type: str
    receipt_timestamp: datetime


@dataclass(frozen=True)
class OpenInterestRow:
    time: datetime
    symbol: str
    open_interest: Decimal
    event_time: datetime
    receipt_timestamp: datetime


@dataclass(frozen=True)
class Ratio5mRow:
    time: datetime
    symbol: str
    metric: str
    ratio: Decimal
    long_share: Decimal
    short_share: Decimal
    receipt_timestamp: datetime


@dataclass(frozen=True)
class Book1mRow:
    time: datetime
    symbol: str
    event_time: datetime
    receipt_timestamp: datetime
    mid: Decimal
    bid_qty_px_5bps: Decimal | None
    bid_qty_px_10bps: Decimal | None
    bid_qty_px_25bps: Decimal | None
    ask_qty_px_5bps: Decimal | None
    ask_qty_px_10bps: Decimal | None
    ask_qty_px_25bps: Decimal | None
    bid_covered_bps: Decimal | None
    ask_covered_bps: Decimal | None
    bid_exhausted: bool
    ask_exhausted: bool
    depth_source: str
    requested_levels: int
    bids: list[list[str]]
    asks: list[list[str]]


RATIO_METRICS: tuple[str, ...] = (
    "global_account",
    "top_position",
    "top_account",
)

StreamRow = (
    Kline1mRow
    | SpotKline1mRow
    | Mark1mRow
    | LiquidationRow
    | FundingRow
    | OpenInterestRow
    | Ratio5mRow
    | Book1mRow
)


def _to_decimal(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        dec = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not dec.is_finite():
        return None
    return dec


def _ms_to_utc(value: Any) -> datetime | None:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        ms = int(value)
    except (TypeError, ValueError):
        return None
    if ms <= 0:
        return None
    try:
        return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _clamp_taker(
    taker: Decimal,
    total: Decimal,
    *,
    field: str,
    symbol: str,
    minute: datetime,
    stats: Counter[str] | None,
) -> Decimal | None:
    if taker < 0:
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    if taker <= total:
        return taker
    tolerance = max(TAKER_CLAMP_ABS_TOL, total * TAKER_CLAMP_REL_TOL)
    if taker - total <= tolerance:
        if stats is not None:
            stats["clamped"] += 1
        log.warning(
            "binance_kline_taker_clamped",
            symbol=symbol,
            minute=minute.isoformat(),
            field=field,
            taker=str(taker),
            total=str(total),
        )
        return total
    if stats is not None:
        stats["parse_errors"] += 1
    log.warning(
        "binance_kline_taker_exceeds_tolerance",
        symbol=symbol,
        minute=minute.isoformat(),
        field=field,
        taker=str(taker),
        total=str(total),
    )
    return None


def _build_kline_row(
    *,
    open_ms: Any,
    symbol: str,
    o: Any,
    h: Any,
    low_val: Any,
    c: Any,
    v: Any,
    q: Any,
    n: Any,
    taker_v: Any,
    taker_q: Any,
    source: str,
    receipt: datetime,
    stats: Counter[str] | None,
) -> Kline1mRow | None:
    if isinstance(open_ms, bool):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    try:
        ms_int = int(open_ms)
    except (TypeError, ValueError):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    if ms_int <= 0 or ms_int % 60_000 != 0:
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    minute = _ms_to_utc(ms_int)
    if minute is None:
        if stats is not None:
            stats["parse_errors"] += 1
        return None

    open_d = _to_decimal(o)
    high_d = _to_decimal(h)
    low_d = _to_decimal(low_val)
    close_d = _to_decimal(c)
    vol_d = _to_decimal(v)
    qvol_d = _to_decimal(q)
    tvol_d = _to_decimal(taker_v)
    tqvol_d = _to_decimal(taker_q)
    if isinstance(n, bool):
        trades = -1
    else:
        try:
            trades = int(n)
        except (TypeError, ValueError):
            trades = -1

    if (
        open_d is None
        or high_d is None
        or low_d is None
        or close_d is None
        or vol_d is None
        or qvol_d is None
        or tvol_d is None
        or tqvol_d is None
        or trades < 0
        or open_d <= 0
        or high_d <= 0
        or low_d <= 0
        or close_d <= 0
        or vol_d < 0
        or qvol_d < 0
        or low_d > open_d
        or low_d > close_d
        or high_d < open_d
        or high_d < close_d
        or low_d > high_d
    ):
        if stats is not None:
            stats["parse_errors"] += 1
        return None

    tvol_clamped = _clamp_taker(
        tvol_d,
        vol_d,
        field="taker_buy_volume",
        symbol=symbol,
        minute=minute,
        stats=stats,
    )
    if tvol_clamped is None:
        return None
    tqvol_clamped = _clamp_taker(
        tqvol_d,
        qvol_d,
        field="taker_buy_quote_volume",
        symbol=symbol,
        minute=minute,
        stats=stats,
    )
    if tqvol_clamped is None:
        return None

    return Kline1mRow(
        time=minute,
        symbol=symbol,
        open=open_d,
        high=high_d,
        low=low_d,
        close=close_d,
        volume=vol_d,
        quote_volume=qvol_d,
        trade_count=trades,
        taker_buy_volume=tvol_clamped,
        taker_buy_quote_volume=tqvol_clamped,
        source=source,
        receipt_timestamp=receipt,
    )


def parse_kline_quote(
    obj_or_raw: Any,
    symbol_map: Mapping[str, str],
) -> tuple[str, float, datetime] | None:
    """Extract (symbol, close_price, event_time) from any valid 1m kline."""
    raw = getattr(obj_or_raw, "raw", obj_or_raw)
    if not isinstance(raw, Mapping):
        return None
    if isinstance(raw.get("data"), Mapping) and "k" not in raw:
        raw = raw["data"]
    k = raw["k"] if "k" in raw else raw
    if not isinstance(k, Mapping):
        return None
    interval = k.get("i")
    if interval is not None and interval != "1m":
        return None

    bn_symbol = k.get("s") or raw.get("s")
    if not isinstance(bn_symbol, str) or not bn_symbol:
        return None
    symbol = symbol_map.get(bn_symbol)
    if symbol is None:
        return None

    close_d = _to_decimal(k.get("c"))
    if close_d is None or close_d <= 0:
        return None
    price = float(close_d)
    if not isfinite(price) or price <= 0:
        return None

    event_time = _ms_to_utc(raw.get("E"))
    if event_time is None:
        ts = getattr(obj_or_raw, "timestamp", None)
        if ts is not None and not isinstance(ts, bool):
            try:
                ts_f = float(ts)
            except (TypeError, ValueError):
                ts_f = 0.0
            if ts_f > 0 and isfinite(ts_f):
                event_time = datetime.fromtimestamp(ts_f, tz=timezone.utc)
    if event_time is None:
        event_time = _ms_to_utc(k.get("t"))
    if event_time is None:
        return None
    return symbol, price, event_time


def parse_kline_event(
    obj_or_raw: Any,
    symbol_map: Mapping[str, str],
    receipt: datetime,
    *,
    stats: Counter[str] | None = None,
) -> Kline1mRow | None:
    """Parse a cryptofeed Candle (using raw) or raw Binance WS kline dict."""
    raw = getattr(obj_or_raw, "raw", obj_or_raw)
    if not isinstance(raw, Mapping):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    if isinstance(raw.get("data"), Mapping) and "k" not in raw:
        raw = raw["data"]
    k = raw["k"] if "k" in raw else raw
    if not isinstance(k, Mapping):
        if stats is not None:
            stats["parse_errors"] += 1
        return None

    closed = k.get("x")
    if closed is None:
        closed = getattr(obj_or_raw, "closed", None)
    if closed is not True:
        return None

    bn_symbol = k.get("s") or raw.get("s")
    if not isinstance(bn_symbol, str) or not bn_symbol:
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    symbol = symbol_map.get(bn_symbol)
    if symbol is None:
        if stats is not None:
            stats["ignored_unknown"] += 1
        return None

    return _build_kline_row(
        open_ms=k.get("t"),
        symbol=symbol,
        o=k.get("o"),
        h=k.get("h"),
        low_val=k.get("l"),
        c=k.get("c"),
        v=k.get("v"),
        q=k.get("q"),
        n=k.get("n"),
        taker_v=k.get("V"),
        taker_q=k.get("Q"),
        source="ws",
        receipt=receipt,
        stats=stats,
    )


def _spot_kline_within_bounds(
    minute: datetime,
    *,
    first_kline_at: datetime | None,
    delisted_at: datetime | None,
    stats: Counter[str] | None,
) -> bool:
    if first_kline_at is not None:
        floor_first = first_kline_at.astimezone(timezone.utc).replace(
            second=0, microsecond=0
        )
        if minute < floor_first:
            if stats is not None:
                stats["pre_listing_dropped"] += 1
            return False
    if delisted_at is not None:
        floor_delist = delisted_at.astimezone(timezone.utc).replace(
            second=0, microsecond=0
        )
        if minute > floor_delist:
            if stats is not None:
                stats["post_delist_dropped"] += 1
            return False
    return True


def parse_spot_kline_event(
    obj_or_raw: Any,
    spot_to_perp: Mapping[str, str],
    receipt: datetime,
    *,
    first_kline_by_perp: Mapping[str, datetime | None] | None = None,
    delisted_by_perp: Mapping[str, datetime | None] | None = None,
    stats: Counter[str] | None = None,
) -> SpotKline1mRow | None:
    """Reuse parse_kline_event for Binance spot WS candles and enforce causality."""
    raw = getattr(obj_or_raw, "raw", obj_or_raw)
    if not isinstance(raw, Mapping):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    inner = (
        raw["data"]
        if isinstance(raw.get("data"), Mapping) and "k" not in raw
        else raw
    )
    k = inner["k"] if isinstance(inner, Mapping) and "k" in inner else inner
    spot_symbol = (
        (k.get("s") or inner.get("s"))
        if isinstance(k, Mapping) and isinstance(inner, Mapping)
        else None
    )
    row = parse_kline_event(obj_or_raw, spot_to_perp, receipt, stats=stats)
    if row is None or not isinstance(spot_symbol, str) or not spot_symbol:
        return None
    first_at = (first_kline_by_perp or {}).get(row.symbol)
    delist_at = (delisted_by_perp or {}).get(row.symbol)
    if not _spot_kline_within_bounds(
        row.time, first_kline_at=first_at, delisted_at=delist_at, stats=stats
    ):
        return None
    return SpotKline1mRow(
        time=row.time,
        symbol=row.symbol,
        spot_symbol=spot_symbol,
        open=row.open,
        high=row.high,
        low=row.low,
        close=row.close,
        quote_volume=row.quote_volume,
        trades=row.trade_count,
        taker_buy_quote_volume=row.taker_buy_quote_volume,
        received_at=row.receipt_timestamp,
    )


def parse_spot_rest_kline(
    raw_row: Any,
    perp_symbol: str,
    spot_symbol: str,
    receipt: datetime,
    *,
    now_ms: int | None = None,
    first_kline_at: datetime | None = None,
    delisted_at: datetime | None = None,
    stats: Counter[str] | None = None,
) -> SpotKline1mRow | None:
    """Reuse parse_rest_kline for /api/v3/klines rows and enforce causality."""
    row = parse_rest_kline(
        raw_row, perp_symbol, receipt, now_ms=now_ms, stats=stats
    )
    if row is None:
        return None
    if not _spot_kline_within_bounds(
        row.time,
        first_kline_at=first_kline_at,
        delisted_at=delisted_at,
        stats=stats,
    ):
        return None
    return SpotKline1mRow(
        time=row.time,
        symbol=row.symbol,
        spot_symbol=spot_symbol,
        open=row.open,
        high=row.high,
        low=row.low,
        close=row.close,
        quote_volume=row.quote_volume,
        trades=row.trade_count,
        taker_buy_quote_volume=row.taker_buy_quote_volume,
        received_at=row.receipt_timestamp,
    )


def parse_rest_kline(
    row: Any,
    symbol: str,
    receipt: datetime,
    *,
    now_ms: int | None = None,
    stats: Counter[str] | None = None,
) -> Kline1mRow | None:
    """Parse one /fapi/v1/klines array row; skip still-open bars."""
    if not isinstance(row, Sequence) or isinstance(row, (str, bytes)) or len(row) < 11:
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    if isinstance(row[0], bool) or isinstance(row[6], bool):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    try:
        open_ms = int(row[0])
        close_ms = int(row[6])
    except (TypeError, ValueError):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    if now_ms is not None and (open_ms + 60_000 > now_ms or close_ms >= now_ms):
        return None

    return _build_kline_row(
        open_ms=open_ms,
        symbol=symbol,
        o=row[1],
        h=row[2],
        low_val=row[3],
        c=row[4],
        v=row[5],
        q=row[7],
        n=row[8],
        taker_v=row[9],
        taker_q=row[10],
        source="rest",
        receipt=receipt,
        stats=stats,
    )


def _parse_single_mark(
    raw: Any,
    symbol_map: Mapping[str, str],
    receipt: datetime,
    stats: Counter[str] | None,
) -> Mark1mRow | None:
    if not isinstance(raw, Mapping):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    bn_symbol = raw.get("s")
    if not isinstance(bn_symbol, str) or not bn_symbol:
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    symbol = symbol_map.get(bn_symbol)
    if symbol is None:
        if stats is not None:
            stats["ignored_unknown"] += 1
        return None

    event_time = _ms_to_utc(raw.get("E"))
    next_funding_time = _ms_to_utc(raw.get("T"))
    mark_price = _to_decimal(raw.get("p"))
    funding_est = _to_decimal(raw.get("r"))
    if (
        event_time is None
        or next_funding_time is None
        or mark_price is None
        or mark_price <= 0
        or funding_est is None
    ):
        if stats is not None:
            stats["parse_errors"] += 1
        return None

    index_raw = _to_decimal(raw.get("i"))
    index_price = index_raw if index_raw is not None and index_raw > 0 else None
    # Event at exact minute boundary (e.g. 05:01:00.000) belongs to 05:01.
    minute = event_time.replace(second=0, microsecond=0)
    return Mark1mRow(
        time=minute,
        symbol=symbol,
        mark_price=mark_price,
        index_price=index_price,
        funding_rate_est=funding_est,
        next_funding_time=next_funding_time,
        event_time=event_time,
        receipt_timestamp=receipt,
    )


def parse_mark_event(
    obj_or_raw: Any,
    symbol_map: Mapping[str, str],
    receipt: datetime,
    *,
    stats: Counter[str] | None = None,
) -> list[Mark1mRow]:
    """Parse a cryptofeed Funding object (using raw), raw dict, or mark array."""
    raw = getattr(obj_or_raw, "raw", obj_or_raw)
    if isinstance(raw, Mapping) and "data" in raw and "s" not in raw:
        raw = raw["data"]
    if isinstance(raw, list):
        rows: list[Mark1mRow] = []
        for item in raw:
            parsed = _parse_single_mark(item, symbol_map, receipt, stats)
            if parsed is not None:
                rows.append(parsed)
        return rows
    parsed = _parse_single_mark(raw, symbol_map, receipt, stats)
    return [parsed] if parsed is not None else []


def parse_liquidation_event(
    obj_or_raw: Any,
    symbol_map: Mapping[str, str],
    receipt: datetime,
    *,
    stats: Counter[str] | None = None,
) -> LiquidationRow | None:
    """Parse a cryptofeed Liquidation (using raw) or raw forceOrder dict."""
    raw = getattr(obj_or_raw, "raw", obj_or_raw)
    if not isinstance(raw, Mapping):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    if isinstance(raw.get("data"), Mapping) and "o" not in raw and "s" not in raw:
        raw = raw["data"]
    order = raw["o"] if "o" in raw else raw
    if not isinstance(order, Mapping):
        if stats is not None:
            stats["parse_errors"] += 1
        return None

    bn_symbol = order.get("s") or raw.get("s")
    if not isinstance(bn_symbol, str) or not bn_symbol:
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    symbol = symbol_map.get(bn_symbol)
    if symbol is None:
        if stats is not None:
            stats["ignored_unknown"] += 1
        return None

    raw_side = order.get("S")
    if not isinstance(raw_side, str):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    side = raw_side.lower()
    if side not in ("buy", "sell"):
        if stats is not None:
            stats["parse_errors"] += 1
        return None

    qty = _to_decimal(order.get("z"))
    price = _to_decimal(order.get("ap"))
    event_time = _ms_to_utc(order.get("T"))
    if event_time is None or qty is None or price is None:
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    # Insert only when filled qty z > 0 and average price ap > 0.
    if qty <= 0 or price <= 0:
        return None

    return LiquidationRow(
        time=event_time,
        symbol=symbol,
        side=side,
        quantity=qty,
        price=price,
        receipt_timestamp=receipt,
    )


def parse_funding_rate(
    item: Any,
    symbol_map: Mapping[str, str],
    receipt: datetime,
    *,
    stats: Counter[str] | None = None,
) -> FundingRow | None:
    """Parse one /fapi/v1/fundingRate item, rounding fundingTime down to minute."""
    if not isinstance(item, Mapping):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    bn_symbol = item.get("symbol")
    if not isinstance(bn_symbol, str) or not bn_symbol:
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    symbol = symbol_map.get(bn_symbol)
    if symbol is None:
        if stats is not None:
            stats["ignored_unknown"] += 1
        return None

    raw_ts = item.get("fundingTime")
    if isinstance(raw_ts, bool):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    try:
        raw_ms = int(raw_ts)
    except (TypeError, ValueError):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    if raw_ms <= 0:
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    minute_ms = (raw_ms // 60_000) * 60_000
    settled_at = _ms_to_utc(minute_ms)
    rate = _to_decimal(item.get("fundingRate"))
    if settled_at is None or rate is None:
        if stats is not None:
            stats["parse_errors"] += 1
        return None

    mark_raw = _to_decimal(item.get("markPrice"))
    mark_price = mark_raw if mark_raw is not None and mark_raw > 0 else None
    raw_type = item.get("rateType")
    rate_type = str(raw_type).strip() if raw_type else "Regular"
    if not rate_type:
        rate_type = "Regular"

    return FundingRow(
        time=settled_at,
        symbol=symbol,
        funding_rate=rate,
        mark_price=mark_price,
        rate_type=rate_type,
        receipt_timestamp=receipt,
    )


def parse_open_interest(
    item: Any,
    symbol: str,
    row_time: datetime,
    receipt: datetime,
    *,
    stats: Counter[str] | None = None,
) -> OpenInterestRow | None:
    """Parse one /fapi/v1/openInterest payload; drop look-ahead event_time."""
    if not isinstance(item, Mapping):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    oi = _to_decimal(item.get("openInterest"))
    event_time = _ms_to_utc(item.get("time"))
    if oi is None or oi < 0 or event_time is None:
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    if event_time >= row_time + MINUTE:
        if stats is not None:
            stats["future_dropped"] += 1
        return None
    return OpenInterestRow(
        time=row_time,
        symbol=symbol,
        open_interest=oi,
        event_time=event_time,
        receipt_timestamp=receipt,
    )


def parse_ratio_5m(
    item: Any,
    symbol: str,
    metric: str,
    receipt: datetime,
    *,
    stats: Counter[str] | None = None,
) -> Ratio5mRow | None:
    """Parse one 5m long/short ratio row; reject CHECK violations without clamping."""
    if not isinstance(item, Mapping) or metric not in RATIO_METRICS:
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    raw_ts = item.get("timestamp")
    if isinstance(raw_ts, bool):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    try:
        raw_ms = int(raw_ts)
    except (TypeError, ValueError):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    if raw_ms <= 0 or raw_ms % 300_000 != 0:
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    ts = _ms_to_utc(raw_ms)
    ratio = _to_decimal(item.get("longShortRatio"))
    long_share = _to_decimal(item.get("longAccount"))
    short_share = _to_decimal(item.get("shortAccount"))
    if (
        ts is None
        or ts > receipt
        or ratio is None
        or ratio <= 0
        or long_share is None
        or short_share is None
        or long_share < 0
        or long_share > 1
        or short_share < 0
        or short_share > 1
    ):
        if stats is not None:
            stats["parse_errors"] += 1
        return None
    return Ratio5mRow(
        time=ts,
        symbol=symbol,
        metric=metric,
        ratio=ratio,
        long_share=long_share,
        short_share=short_share,
        receipt_timestamp=receipt,
    )


def parse_book_snapshot(
    raw: Any,
    symbol: str,
    row_time: datetime,
    requested: int,
    receipt: datetime,
    *,
    stats: Counter[str] | None = None,
) -> tuple[Book1mRow | None, BandDepth | None]:
    """Parse /fapi/v1/depth using E (not T) and backend.collector.book_depth."""
    if not isinstance(raw, Mapping):
        if stats is not None:
            stats["invalid"] += 1
            stats["invalid:malformed"] += 1
        return None, None
    event_time = _ms_to_utc(raw.get("E"))
    if event_time is None:
        if stats is not None:
            stats["invalid"] += 1
            stats["invalid:malformed"] += 1
        return None, None
    if event_time >= row_time + MINUTE:
        if stats is not None:
            stats["late_dropped"] += 1
        return None, None
    band = book_band_depth(raw, requested)
    if band is None:
        reason = band_invalid_reason(raw, requested)
        if stats is not None:
            stats["invalid"] += 1
            stats[f"invalid:{reason}"] += 1
        return None, None
    v = band.values
    top_bids = [[str(p), str(q)] for p, q in raw["bids"][:10]]
    top_asks = [[str(p), str(q)] for p, q in raw["asks"][:10]]
    row = Book1mRow(
        time=row_time,
        symbol=symbol,
        event_time=event_time,
        receipt_timestamp=receipt,
        mid=v["mid"],
        bid_qty_px_5bps=v["bid_qty_px_5bps"],
        bid_qty_px_10bps=v["bid_qty_px_10bps"],
        bid_qty_px_25bps=v["bid_qty_px_25bps"],
        ask_qty_px_5bps=v["ask_qty_px_5bps"],
        ask_qty_px_10bps=v["ask_qty_px_10bps"],
        ask_qty_px_25bps=v["ask_qty_px_25bps"],
        bid_covered_bps=v["bid_covered_bps"],
        ask_covered_bps=v["ask_covered_bps"],
        bid_exhausted=v["bid_exhausted"],
        ask_exhausted=v["ask_exhausted"],
        depth_source="rest_depth",
        requested_levels=requested,
        bids=top_bids,
        asks=top_asks,
    )
    return row, band


class MarkMinuteAggregator:
    """Hold per-symbol last mark sample before minute close; flush 3s after close."""

    def __init__(self, *, flush_delay_seconds: float = 3.0):
        self.flush_delay_seconds = float(flush_delay_seconds)
        self._buckets: dict[datetime, dict[str, Mark1mRow]] = {}
        self._started_minute: datetime | None = None
        self._closed_through: datetime | None = None
        self.late_dropped: int = 0
        self.last_flushed_minute: datetime | None = None
        self.last_flushed_count: int = 0

    def observe(self, sample: Mark1mRow) -> bool:
        """Keep the latest event_time inside sample.time's minute; count late drops."""
        minute = sample.time
        if self._started_minute is None or minute < self._started_minute:
            self._started_minute = minute
        if self._closed_through is not None and minute <= self._closed_through:
            self.late_dropped += 1
            return False
        bucket = self._buckets.setdefault(minute, {})
        prev = bucket.get(sample.symbol)
        if prev is None or sample.event_time >= prev.event_time:
            bucket[sample.symbol] = sample
        return True

    def flush_due(self, now: datetime) -> list[Mark1mRow]:
        """Return rows for all minutes whose close + flush_delay <= now."""
        if now.tzinfo is None:
            raise ValueError("now must be timezone-aware")
        now_utc = now.astimezone(timezone.utc)
        now_minute = now_utc.replace(second=0, microsecond=0)
        if self._started_minute is None:
            self._started_minute = now_minute
        delay = timedelta(seconds=self.flush_delay_seconds)
        cutoff = (now_utc - MINUTE - delay).replace(second=0, microsecond=0)
        if self._closed_through is None or cutoff > self._closed_through:
            self._closed_through = cutoff

        due_minutes = sorted(m for m in self._buckets if m + MINUTE + delay <= now_utc)
        out: list[Mark1mRow] = []
        for minute in due_minutes:
            bucket = self._buckets.pop(minute)
            rows = [bucket[sym] for sym in sorted(bucket)]
            out.extend(rows)
            self.last_flushed_minute = minute
            self.last_flushed_count = len(rows)
        if cutoff >= self._started_minute and (
            self.last_flushed_minute is None or cutoff > self.last_flushed_minute
        ):
            self.last_flushed_minute = cutoff
            self.last_flushed_count = 0
        return out


class BinancePostgresWriter(PostgresCallback):
    """Shared-pool cryptofeed 3 PostgresCallback base for Binance S2 tables."""

    overflow = "drop_new"
    max_depth = 10_000
    retry = BINANCE_RETRY_POLICY
    retryable_exceptions = PostgresCallback.retryable_exceptions + (
        asyncpg.DeadlockDetectedError,
        asyncpg.SerializationError,
        asyncpg.InterfaceError,
        asyncpg.TooManyConnectionsError,
        asyncpg.CannotConnectNowError,
        TimeoutError,
    )

    def __init__(
        self,
        pool: Any,
        *,
        wall_clock: Callable[[], datetime] | None = None,
        **kwargs: Any,
    ):
        super().__init__(**kwargs)
        self.pool = pool
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self.last_minute: datetime | None = None
        self.last_error_at: datetime | None = None

    def _pk_key(self, row: Any) -> tuple[Any, ...]:
        raise NotImplementedError

    async def connect(self) -> None:
        try:
            await super().connect()
        except Exception:
            self.last_error_at = self._wall_clock()
            raise

    async def write_batch(self, batch: list[Any]) -> int:
        if not batch:
            return 0
        seen: dict[Any, Any] = {}
        for row in batch:
            seen.setdefault(self._pk_key(row), row)
        dedup = [seen[key] for key in sorted(seen)]
        try:
            written = await super().write_batch(dedup)
        except Exception:
            self.last_error_at = self._wall_clock()
            raise
        max_ts = max(row.time for row in dedup)
        if self.last_minute is None or max_ts > self.last_minute:
            self.last_minute = max_ts
        return written

    def _rejection(self, batch: list[Any], arrays: list[Any], exc: Exception) -> str:
        detail = str(exc).split("\n")[0]

        def _fmt(row: Any) -> str:
            return (
                f"symbol={getattr(row, 'symbol', None)!r} "
                f"time={getattr(row, 'time', None)!r}"
            )

        if len(batch) == 1:
            return f"{self.table}: {detail} - row {_fmt(batch[0])}"
        return (
            f"{self.table}: {detail} - batch of {len(batch)}, "
            f"first {_fmt(batch[0])}, last {_fmt(batch[-1])}"
        )

    async def close(self) -> None:
        # Shared pool lifecycle is owned by the caller; never close it here.
        pass


class BnKlineWriter(BinancePostgresWriter):
    default_table = "bn_kline_1m"

    def _pk_key(self, row: Kline1mRow) -> tuple[datetime, str]:
        return (row.time, row.symbol)

    def _row(self, row: Kline1mRow) -> tuple[Any, ...]:
        return (
            row.time,
            row.symbol,
            row.open,
            row.high,
            row.low,
            row.close,
            row.volume,
            row.quote_volume,
            row.trade_count,
            row.taker_buy_volume,
            row.taker_buy_quote_volume,
            row.source,
            row.receipt_timestamp,
        )


class BnSpotKlineWriter(BinancePostgresWriter):
    default_table = "bn_spot_kline_1m"

    def _pk_key(self, row: SpotKline1mRow) -> tuple[str, datetime]:
        return (row.symbol, row.time)

    def _row(self, row: SpotKline1mRow) -> tuple[Any, ...]:
        return (
            row.time,
            row.symbol,
            row.spot_symbol,
            row.open,
            row.high,
            row.low,
            row.close,
            row.quote_volume,
            row.trades,
            row.taker_buy_quote_volume,
            row.received_at,
        )


class BnMarkWriter(BinancePostgresWriter):
    default_table = "bn_mark_1m"

    def _pk_key(self, row: Mark1mRow) -> tuple[datetime, str]:
        return (row.time, row.symbol)

    def _row(self, row: Mark1mRow) -> tuple[Any, ...]:
        return (
            row.time,
            row.symbol,
            row.mark_price,
            row.index_price,
            row.funding_rate_est,
            row.next_funding_time,
            row.event_time,
            row.receipt_timestamp,
        )


class BnLiquidationWriter(BinancePostgresWriter):
    default_table = "bn_liquidations"

    def _pk_key(
        self, row: LiquidationRow
    ) -> tuple[datetime, str, str, Decimal, Decimal]:
        return (row.time, row.symbol, row.side, row.quantity, row.price)

    def _row(self, row: LiquidationRow) -> tuple[Any, ...]:
        return (
            row.time,
            row.symbol,
            row.side,
            row.quantity,
            row.price,
            row.receipt_timestamp,
        )


class BnFundingWriter(BinancePostgresWriter):
    default_table = "bn_funding"

    def _pk_key(self, row: FundingRow) -> tuple[datetime, str, str]:
        return (row.time, row.symbol, row.rate_type)

    def _row(self, row: FundingRow) -> tuple[Any, ...]:
        return (
            row.time,
            row.symbol,
            row.funding_rate,
            row.mark_price,
            row.rate_type,
            row.receipt_timestamp,
        )


class BnOpenInterestWriter(BinancePostgresWriter):
    default_table = "bn_open_interest"

    def _pk_key(self, row: OpenInterestRow) -> tuple[datetime, str]:
        return (row.time, row.symbol)

    def _row(self, row: OpenInterestRow) -> tuple[Any, ...]:
        return (
            row.time,
            row.symbol,
            row.open_interest,
            row.event_time,
            row.receipt_timestamp,
        )


class BnRatio5mWriter(BinancePostgresWriter):
    default_table = "bn_ratios_5m"

    def _pk_key(self, row: Ratio5mRow) -> tuple[datetime, str, str]:
        return (row.time, row.symbol, row.metric)

    def _row(self, row: Ratio5mRow) -> tuple[Any, ...]:
        return (
            row.time,
            row.symbol,
            row.metric,
            row.ratio,
            row.long_share,
            row.short_share,
            row.receipt_timestamp,
        )


class BnBookWriter(BinancePostgresWriter):
    default_table = "bn_book_1m"

    def _pk_key(self, row: Book1mRow) -> tuple[datetime, str]:
        return (row.time, row.symbol)

    def _row(self, row: Book1mRow) -> tuple[Any, ...]:
        return (
            row.time,
            row.symbol,
            row.event_time,
            row.receipt_timestamp,
            row.mid,
            row.bid_qty_px_5bps,
            row.bid_qty_px_10bps,
            row.bid_qty_px_25bps,
            row.ask_qty_px_5bps,
            row.ask_qty_px_10bps,
            row.ask_qty_px_25bps,
            row.bid_covered_bps,
            row.ask_covered_bps,
            row.bid_exhausted,
            row.ask_exhausted,
            row.depth_source,
            row.requested_levels,
            row.bids,
            row.asks,
        )
