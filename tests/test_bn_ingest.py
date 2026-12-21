"""Unit tests for Binance S2 parsers, MarkMinuteAggregator, and Postgres writers."""

from __future__ import annotations

import asyncio
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import asyncpg
import pytest
from cryptofeed.backends import backend as cf_backend
from cryptofeed.backends.backend import RetryPolicy, finish_writers

from backend.binance.ingest import (
    BINANCE_RETRY_POLICY,
    BnFundingWriter,
    BnKlineWriter,
    BnLiquidationWriter,
    BnMarkWriter,
    FundingRow,
    Kline1mRow,
    LiquidationRow,
    Mark1mRow,
    MarkMinuteAggregator,
    parse_funding_rate,
    parse_kline_event,
    parse_liquidation_event,
    parse_mark_event,
    parse_rest_kline,
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
T0 = datetime(2026, 12, 21, 5, 0, tzinfo=timezone.utc)
T0_MS = int(T0.timestamp() * 1000)
RECEIPT = T0 + timedelta(minutes=1, seconds=1)

SYMBOL_MAP = {
    "BTCUSDT": "BTC-USDT-SWAP",
    "1000PEPEUSDT": "1000PEPE-USDT-SWAP",
    "币安人生USDT": "BIANRENSHENG-USDT-SWAP",
    "ETHUSDT": "ETH-USDT-SWAP",
    "SOLUSDT": "SOL-USDT-SWAP",
}


def _ws_kline_raw(
    bn_symbol: str = "BTCUSDT",
    *,
    open_ms: int = T0_MS,
    o: object = "95000.12345678",
    h: object = "95100.50",
    low: object = "94950.25",
    c: object = "95050.75",
    v: object = "12.345",
    q: object = "1173000.12345",
    n: object = 420,
    taker_v: object = "6.123",
    taker_q: object = "582000.54321",
    closed: object = True,
) -> dict:
    return {
        "e": "kline",
        "E": open_ms + 60_005,
        "s": bn_symbol,
        "k": {
            "t": open_ms,
            "T": open_ms + 59_999,
            "s": bn_symbol,
            "i": "1m",
            "o": o,
            "c": c,
            "h": h,
            "l": low,
            "v": v,
            "n": n,
            "x": closed,
            "q": q,
            "V": taker_v,
            "Q": taker_q,
            "B": "0",
        },
    }


def _ws_mark_raw(
    bn_symbol: str = "BTCUSDT",
    *,
    event_ms: int = T0_MS + 59_500,
    mark: object = "95001.25",
    index: object = "95000.10",
    rate: object = "0.00010000",
    next_funding_ms: int = T0_MS + 3 * 3600 * 1000,
) -> dict:
    return {
        "e": "markPriceUpdate",
        "E": event_ms,
        "s": bn_symbol,
        "p": mark,
        "i": index,
        "P": mark,
        "r": rate,
        "T": next_funding_ms,
    }


def _ws_liq_raw(
    bn_symbol: str = "BTCUSDT",
    *,
    side: object = "SELL",
    orig_qty: object = "5.000",
    order_price: object = "94000.00",
    filled_qty: object = "2.345",
    avg_price: object = "94123.45",
    trade_ms: int = T0_MS + 12_345,
    event_ms: int = T0_MS + 12_400,
) -> dict:
    return {
        "e": "forceOrder",
        "E": event_ms,
        "o": {
            "s": bn_symbol,
            "S": side,
            "o": "LIMIT",
            "f": "IOC",
            "q": orig_qty,
            "p": order_price,
            "ap": avg_price,
            "X": "FILLED",
            "l": filled_qty,
            "z": filled_qty,
            "T": trade_ms,
        },
    }


# ---------------------------------------------------------------------------
# Kline WS & REST parser tests
# ---------------------------------------------------------------------------


def test_parse_kline_uses_raw_fields_1000pepe_chinese_and_decimal_types():
    stats: Counter[str] = Counter()
    # Cryptofeed Candle stub with bogus library attributes to prove parser uses raw.
    candle_obj = SimpleNamespace(
        symbol="BTC-USDT-PERP",
        open=Decimal("1"),
        close=Decimal("1"),
        volume=Decimal("1"),
        closed=True,
        raw=_ws_kline_raw(
            "BTCUSDT",
            o=Decimal("95000.12345678"),
            h="95100.50",
            low=Decimal("94950.25"),
            c="95050.75",
            v=Decimal("12.345"),
            q="1173000.12345",
            n=420,
            taker_v=Decimal("6.123"),
            taker_q="582000.54321",
        ),
    )
    row = parse_kline_event(candle_obj, SYMBOL_MAP, RECEIPT, stats=stats)
    assert row == Kline1mRow(
        time=T0,
        symbol="BTC-USDT-SWAP",
        open=Decimal("95000.12345678"),
        high=Decimal("95100.50"),
        low=Decimal("94950.25"),
        close=Decimal("95050.75"),
        volume=Decimal("12.345"),
        quote_volume=Decimal("1173000.12345"),
        trade_count=420,
        taker_buy_volume=Decimal("6.123"),
        taker_buy_quote_volume=Decimal("582000.54321"),
        source="ws",
        receipt_timestamp=RECEIPT,
    )
    assert not stats

    # 1000PEPE: preserved verbatim without 1000x price or volume scaling.
    pepe_raw = _ws_kline_raw(
        "1000PEPEUSDT",
        o="0.012345",
        h="0.012400",
        low="0.012300",
        c="0.012380",
        v="1000000",
        q="12350.5",
        n=50,
        taker_v="400000",
        taker_q="4940.2",
    )
    pepe = parse_kline_event(pepe_raw, SYMBOL_MAP, RECEIPT, stats=stats)
    assert pepe is not None
    assert pepe.symbol == "1000PEPE-USDT-SWAP"
    assert pepe.open == Decimal("0.012345")
    assert pepe.volume == Decimal("1000000")

    # Chinese base asset mapped via exchange symbol in raw.
    cn_raw = _ws_kline_raw("币安人生USDT", o="1.5", h="1.6", low="1.4", c="1.55")
    cn = parse_kline_event(cn_raw, SYMBOL_MAP, RECEIPT, stats=stats)
    assert cn is not None
    assert cn.symbol == "BIANRENSHENG-USDT-SWAP"

    # Combined stream wrapper {"stream": ..., "data": ...} is unwrapped.
    wrapped = {"stream": "btcusdt@kline_1m", "data": _ws_kline_raw("BTCUSDT")}
    unwrapped = parse_kline_event(wrapped, SYMBOL_MAP, RECEIPT, stats=stats)
    assert unwrapped is not None
    assert unwrapped.symbol == "BTC-USDT-SWAP"


def test_parse_kline_zero_volume_unclosed_unknown_and_taker_clamping():
    stats: Counter[str] = Counter()

    # Zero-volume closed bar is valid.
    zero_raw = _ws_kline_raw(
        "BTCUSDT",
        o="100.0",
        h="100.0",
        low="100.0",
        c="100.0",
        v="0",
        q="0",
        n=0,
        taker_v="0",
        taker_q="0",
    )
    zero_row = parse_kline_event(zero_raw, SYMBOL_MAP, RECEIPT, stats=stats)
    assert zero_row is not None
    assert zero_row.volume == Decimal("0")
    assert zero_row.trade_count == 0

    # Unclosed bar ignored silently (no parse_errors).
    unclosed = _ws_kline_raw("BTCUSDT", closed=False)
    assert parse_kline_event(unclosed, SYMBOL_MAP, RECEIPT, stats=stats) is None
    assert stats["parse_errors"] == 0

    # Unknown / inactive symbol silently skipped and counted.
    unknown = _ws_kline_raw("INACTIVEUSDT")
    assert parse_kline_event(unknown, SYMBOL_MAP, RECEIPT, stats=stats) is None
    assert stats["ignored_unknown"] == 1
    assert stats["parse_errors"] == 0

    # Taker > total within tolerance: clamped to total and counted.
    clamp_rel = _ws_kline_raw(
        "BTCUSDT",
        v="100.0",
        q="10000.0",
        taker_v="100.05",  # +0.05 <= 0.1 (1e-3 * 100)
        taker_q="10005.0",  # +5.0 <= 10.0 (1e-3 * 10000)
    )
    clamped = parse_kline_event(clamp_rel, SYMBOL_MAP, RECEIPT, stats=stats)
    assert clamped is not None
    assert clamped.taker_buy_volume == Decimal("100.0")
    assert clamped.taker_buy_quote_volume == Decimal("10000.0")
    assert stats["clamped"] == 2

    # Tiny absolute overshoot on zero volume (<= 1e-6) also clamped.
    clamp_abs = _ws_kline_raw(
        "BTCUSDT",
        v="0",
        q="0",
        n=0,
        taker_v="0.0000005",
        taker_q="0",
    )
    clamped_zero = parse_kline_event(clamp_abs, SYMBOL_MAP, RECEIPT, stats=stats)
    assert clamped_zero is not None
    assert clamped_zero.taker_buy_volume == Decimal("0")
    assert stats["clamped"] == 3

    # Taker > total OVER tolerance: rejected and counted as parse_errors.
    over_tol = _ws_kline_raw(
        "BTCUSDT",
        v="100.0",
        q="10000.0",
        taker_v="101.0",  # +1.0 > 0.1 tolerance
        taker_q="5000.0",
    )
    assert parse_kline_event(over_tol, SYMBOL_MAP, RECEIPT, stats=stats) is None
    assert stats["parse_errors"] == 1

    # Negative taker volume: rejected and counted as parse_errors.
    neg_taker = _ws_kline_raw("BTCUSDT", v="100.0", taker_v="-1.0")
    assert parse_kline_event(neg_taker, SYMBOL_MAP, RECEIPT, stats=stats) is None
    assert stats["parse_errors"] == 2


@pytest.mark.parametrize(
    "bad_payload",
    [
        None,
        "not-a-dict",
        123,
        {"k": "not-a-dict"},
        _ws_kline_raw("", closed=True),
        _ws_kline_raw("BTCUSDT", open_ms=T0_MS + 1000),  # unaligned timestamp
        _ws_kline_raw("BTCUSDT", open_ms=True),  # bool timestamp
        _ws_kline_raw("BTCUSDT", o="100", h="99", low="98", c="99"),  # high < open
        _ws_kline_raw("BTCUSDT", o="100", h="101", low="100.5", c="100"),  # low > open
        _ws_kline_raw("BTCUSDT", o="NaN"),
        _ws_kline_raw("BTCUSDT", v="-1"),
        _ws_kline_raw("BTCUSDT", n=-1),
        _ws_kline_raw("BTCUSDT", n=True),
        SimpleNamespace(raw="corrupt"),
    ],
)
def test_parse_kline_malformed_returns_none_without_raising(bad_payload):
    stats: Counter[str] = Counter()
    assert parse_kline_event(bad_payload, SYMBOL_MAP, RECEIPT, stats=stats) is None
    assert stats["parse_errors"] >= 1


def test_parse_rest_kline_closed_open_clamp_and_malformed():
    stats: Counter[str] = Counter()
    rest_row = [
        T0_MS,
        "0.0123",
        "0.0125",
        "0.0121",
        "0.0124",
        "5000",
        T0_MS + 59_999,
        "61.75",
        17,
        "2500",
        "30.875",
        "0",
    ]
    # Still open when now_ms is before T0 + 60_000.
    assert (
        parse_rest_kline(
            rest_row,
            "1000PEPE-USDT-SWAP",
            RECEIPT,
            now_ms=T0_MS + 59_999,
            stats=stats,
        )
        is None
    )
    assert stats["parse_errors"] == 0

    # Closed at exact minute boundary T0 + 60_000.
    parsed = parse_rest_kline(
        rest_row,
        "1000PEPE-USDT-SWAP",
        RECEIPT,
        now_ms=T0_MS + 60_000,
        stats=stats,
    )
    assert parsed is not None
    assert parsed.source == "rest"
    assert parsed.symbol == "1000PEPE-USDT-SWAP"
    assert parsed.open == Decimal("0.0123")
    assert parsed.quote_volume == Decimal("61.75")
    assert parsed.trade_count == 17

    # Malformed REST payloads never raise.
    for bad in ("not-a-list", [T0_MS], [True] + rest_row[1:], None):
        assert parse_rest_kline(bad, "BTC-USDT-SWAP", RECEIPT, stats=stats) is None
    assert stats["parse_errors"] == 4


# ---------------------------------------------------------------------------
# Mark price parser tests
# ---------------------------------------------------------------------------


def test_parse_mark_event_dict_array_boundary_index_and_errors():
    stats: Counter[str] = Counter()

    # Cryptofeed Funding stub: reads i and E from raw, maps Chinese & 1000PEPE.
    funding_obj = SimpleNamespace(
        symbol="1000PEPE-USDT-PERP",
        mark_price=Decimal("999"),
        raw=_ws_mark_raw(
            "1000PEPEUSDT",
            event_ms=T0_MS + 59_999,
            mark=Decimal("0.01234"),
            index="0.01230",
            rate="-0.00025",
        ),
    )
    rows = parse_mark_event(funding_obj, SYMBOL_MAP, RECEIPT, stats=stats)
    assert len(rows) == 1
    assert rows[0].symbol == "1000PEPE-USDT-SWAP"
    assert rows[0].time == T0
    assert rows[0].mark_price == Decimal("0.01234")
    assert rows[0].index_price == Decimal("0.01230")
    assert rows[0].funding_rate_est == Decimal("-0.00025")

    # Exact minute close (05:01:00.000) belongs to next minute (05:01:00).
    next_min_ms = T0_MS + 60_000
    arr = [
        _ws_mark_raw("币安人生USDT", event_ms=next_min_ms, mark="1.23", index="0"),
        _ws_mark_raw(
            "BTCUSDT", event_ms=next_min_ms, mark="95000", index="-5", rate="0"
        ),
        _ws_mark_raw("UNKNOWNUSDT", event_ms=next_min_ms),
        {
            "s": "BTCUSDT",
            "E": next_min_ms,
            "p": "NaN",
            "r": "0",
            "T": next_min_ms + 60_000,
        },
        "corrupt-entry",
    ]
    parsed_arr = parse_mark_event(arr, SYMBOL_MAP, RECEIPT, stats=stats)
    assert len(parsed_arr) == 2
    assert parsed_arr[0].symbol == "BIANRENSHENG-USDT-SWAP"
    assert parsed_arr[0].time == T0 + timedelta(minutes=1)
    assert parsed_arr[0].index_price is None  # index_price <= 0 -> None
    assert parsed_arr[1].symbol == "BTC-USDT-SWAP"
    assert parsed_arr[1].index_price is None
    assert parsed_arr[1].funding_rate_est == Decimal("0")
    assert stats["ignored_unknown"] == 1
    assert stats["parse_errors"] == 2

    # Non-dict / non-list returns empty list without raising.
    assert parse_mark_event(None, SYMBOL_MAP, RECEIPT, stats=stats) == []
    assert stats["parse_errors"] == 3


# ---------------------------------------------------------------------------
# Liquidation parser tests
# ---------------------------------------------------------------------------


def test_parse_liquidation_sides_raw_fields_zero_skip_and_errors():
    stats: Counter[str] = Counter()

    # Cryptofeed Liquidation stub: uses o.z (not o.q), o.ap (not o.p), o.T (not E).
    sell_obj = SimpleNamespace(
        symbol="BTC-USDT-PERP",
        side="sell",
        quantity=Decimal("999"),
        price=Decimal("1"),
        raw=_ws_liq_raw(
            "BTCUSDT",
            side="SELL",
            orig_qty="10.0",
            order_price="90000.0",
            filled_qty=Decimal("2.345"),
            avg_price="94123.45",
            trade_ms=T0_MS + 12_345,
            event_ms=T0_MS + 12_999,
        ),
    )
    sell = parse_liquidation_event(sell_obj, SYMBOL_MAP, RECEIPT, stats=stats)
    assert sell == LiquidationRow(
        time=datetime.fromtimestamp((T0_MS + 12_345) / 1000, tz=timezone.utc),
        symbol="BTC-USDT-SWAP",
        side="sell",
        quantity=Decimal("2.345"),
        price=Decimal("94123.45"),
        receipt_timestamp=RECEIPT,
    )

    buy = parse_liquidation_event(
        _ws_liq_raw("1000PEPEUSDT", side="BUY", filled_qty="1000", avg_price="0.012"),
        SYMBOL_MAP,
        RECEIPT,
        stats=stats,
    )
    assert buy is not None
    assert buy.symbol == "1000PEPE-USDT-SWAP"
    assert buy.side == "buy"
    assert buy.price == Decimal("0.012")

    cn = parse_liquidation_event(
        _ws_liq_raw("币安人生USDT", side="SELL"), SYMBOL_MAP, RECEIPT, stats=stats
    )
    assert cn is not None
    assert cn.symbol == "BIANRENSHENG-USDT-SWAP"
    assert cn.side == "sell"

    # Unfilled z <= 0 or ap <= 0 skipped silently (no parse_errors).
    assert (
        parse_liquidation_event(
            _ws_liq_raw("BTCUSDT", filled_qty="0"), SYMBOL_MAP, RECEIPT, stats=stats
        )
        is None
    )
    assert (
        parse_liquidation_event(
            _ws_liq_raw("BTCUSDT", avg_price="0"), SYMBOL_MAP, RECEIPT, stats=stats
        )
        is None
    )
    assert stats["parse_errors"] == 0

    # Unknown symbol counted in ignored_unknown.
    assert (
        parse_liquidation_event(
            _ws_liq_raw("UNKNOWNUSDT"), SYMBOL_MAP, RECEIPT, stats=stats
        )
        is None
    )
    assert stats["ignored_unknown"] == 1

    # Malformed payloads return None without raising.
    for bad in (
        None,
        "bad",
        _ws_liq_raw("BTCUSDT", side="LONG"),
        _ws_liq_raw("BTCUSDT", filled_qty="not-a-num"),
        {"o": {"s": "BTCUSDT", "S": "SELL", "T": T0_MS}},
        _ws_liq_raw("", side="SELL"),
    ):
        assert parse_liquidation_event(bad, SYMBOL_MAP, RECEIPT, stats=stats) is None
    assert stats["parse_errors"] == 6


# ---------------------------------------------------------------------------
# Settled funding parser tests
# ---------------------------------------------------------------------------


def test_parse_funding_rate_rounding_signs_mark_null_rate_type_and_errors():
    stats: Counter[str] = Counter()

    # Negative funding, sub-minute fundingTime rounded down, empty markPrice -> None.
    neg = parse_funding_rate(
        {
            "symbol": "1000PEPEUSDT",
            "fundingTime": T0_MS + 45_678,
            "fundingRate": "-0.00012345",
            "markPrice": "",
        },
        SYMBOL_MAP,
        RECEIPT,
        stats=stats,
    )
    assert neg == FundingRow(
        time=T0,
        symbol="1000PEPE-USDT-SWAP",
        funding_rate=Decimal("-0.00012345"),
        mark_price=None,
        rate_type="Regular",
        receipt_timestamp=RECEIPT,
    )

    # Zero funding, Chinese symbol, explicit Special rateType, positive markPrice.
    zero = parse_funding_rate(
        {
            "symbol": "币安人生USDT",
            "fundingTime": T0_MS + 5,
            "fundingRate": "0.00000000",
            "markPrice": Decimal("1.4567"),
            "rateType": "Special",
        },
        SYMBOL_MAP,
        RECEIPT,
        stats=stats,
    )
    assert zero == FundingRow(
        time=T0,
        symbol="BIANRENSHENG-USDT-SWAP",
        funding_rate=Decimal("0.00000000"),
        mark_price=Decimal("1.4567"),
        rate_type="Special",
        receipt_timestamp=RECEIPT,
    )

    # Unknown symbol counted in ignored_unknown.
    assert (
        parse_funding_rate(
            {"symbol": "DELISTEDUSDT", "fundingTime": T0_MS, "fundingRate": "0.0001"},
            SYMBOL_MAP,
            RECEIPT,
            stats=stats,
        )
        is None
    )
    assert stats["ignored_unknown"] == 1

    # Malformed items return None without raising.
    for bad in (
        None,
        "bad",
        {"symbol": "", "fundingTime": T0_MS, "fundingRate": "0.0001"},
        {"symbol": "BTCUSDT", "fundingTime": True, "fundingRate": "0.0001"},
        {"symbol": "BTCUSDT", "fundingTime": T0_MS, "fundingRate": "NaN"},
        {"symbol": "BTCUSDT", "fundingTime": -1, "fundingRate": "0.0001"},
    ):
        assert parse_funding_rate(bad, SYMBOL_MAP, RECEIPT, stats=stats) is None
    assert stats["parse_errors"] == 6


# ---------------------------------------------------------------------------
# MarkMinuteAggregator tests
# ---------------------------------------------------------------------------


def test_mark_minute_aggregator_boundary_merge_flush_late_and_silent_coin():
    agg = MarkMinuteAggregator(flush_delay_seconds=3.0)
    m0 = T0
    m1 = T0 + timedelta(minutes=1)

    # Partial array 1 in m0: BTC at :58, ETH at :58.
    arr1 = parse_mark_event(
        [
            _ws_mark_raw("BTCUSDT", event_ms=T0_MS + 58_000, mark="100"),
            _ws_mark_raw("ETHUSDT", event_ms=T0_MS + 58_000, mark="3000"),
        ],
        SYMBOL_MAP,
        RECEIPT,
    )
    # Partial array 2 in m0: BTC updated at :59, SOL added at :59.
    arr2 = parse_mark_event(
        [
            _ws_mark_raw("BTCUSDT", event_ms=T0_MS + 59_000, mark="101"),
            _ws_mark_raw("SOLUSDT", event_ms=T0_MS + 59_000, mark="200"),
        ],
        SYMBOL_MAP,
        RECEIPT,
    )
    # Out-of-order older BTC sample at :57 must NOT overwrite :59.
    older_btc = parse_mark_event(
        _ws_mark_raw("BTCUSDT", event_ms=T0_MS + 57_000, mark="99"),
        SYMBOL_MAP,
        RECEIPT,
    )
    # Exact boundary event at 05:01:00.000 belongs to m1 (NOT m0!).
    boundary = parse_mark_event(
        _ws_mark_raw("BTCUSDT", event_ms=T0_MS + 60_000, mark="102"),
        SYMBOL_MAP,
        RECEIPT,
    )
    assert boundary[0].time == m1

    for sample in [*arr1, *arr2, *older_btc, *boundary]:
        assert agg.observe(sample) is True

    # Before +3s delay (05:01:02.999): nothing flushed yet.
    assert agg.flush_due(m1 + timedelta(seconds=2, milliseconds=999)) == []

    # At exact +3s delay (05:01:03.000): m0 flushes with 3 coins; m1 stays buffered.
    flushed_m0 = agg.flush_due(m1 + timedelta(seconds=3))
    by_sym_m0 = {r.symbol: r for r in flushed_m0}
    assert set(by_sym_m0) == {"BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP"}
    assert by_sym_m0["BTC-USDT-SWAP"].mark_price == Decimal("101")
    assert by_sym_m0["ETH-USDT-SWAP"].mark_price == Decimal("3000")
    assert by_sym_m0["SOL-USDT-SWAP"].mark_price == Decimal("200")
    assert all(r.time == m0 for r in flushed_m0)
    assert agg.last_flushed_minute == m0
    assert agg.last_flushed_count == 3

    # Late event for m0 arriving after flush is dropped and counted in late_dropped.
    late = parse_mark_event(
        _ws_mark_raw("BTCUSDT", event_ms=T0_MS + 59_999, mark="101.5"),
        SYMBOL_MAP,
        RECEIPT,
    )[0]
    assert agg.observe(late) is False
    assert agg.late_dropped == 1

    # In m1, ETH and SOL are silent — only BTC had the boundary event.
    # Flush m1 at 05:02:03.000: silent coins have NO row (never carry m0 values).
    flushed_m1 = agg.flush_due(m1 + timedelta(minutes=1, seconds=3))
    assert len(flushed_m1) == 1
    assert flushed_m1[0].symbol == "BTC-USDT-SWAP"
    assert flushed_m1[0].time == m1
    assert flushed_m1[0].mark_price == Decimal("102")
    assert agg.last_flushed_minute == m1
    assert agg.last_flushed_count == 1

    # Total mark outage in m2 (zero events): flush_due advances to m2 with count 0
    m2 = m1 + timedelta(minutes=1)
    assert agg.flush_due(m2 + timedelta(minutes=1, seconds=3)) == []
    assert agg.last_flushed_minute == m2
    assert agg.last_flushed_count == 0

    # Fresh aggregator started at 05:00:05 must NOT mark 04:59 (before start) missing
    fresh = MarkMinuteAggregator(flush_delay_seconds=3.0)
    assert fresh.flush_due(T0 + timedelta(seconds=5)) == []
    assert fresh.last_flushed_minute is None
    assert fresh.last_flushed_count == 0
    # Once T0 (the start minute) closes + 3s with zero events, it reports count 0
    assert fresh.flush_due(T0 + timedelta(minutes=1, seconds=3)) == []
    assert fresh.last_flushed_minute == T0
    assert fresh.last_flushed_count == 0

    with pytest.raises(ValueError, match="timezone-aware"):
        agg.flush_due(datetime(2026, 12, 21, 5, 3))


# ---------------------------------------------------------------------------
# Cryptofeed 3 PostgresCallback writer unit tests
# ---------------------------------------------------------------------------

_TABLE_SCHEMAS: dict[str, list[tuple[str, str]]] = {
    "bn_kline_1m": [
        ("time", "timestamp with time zone"),
        ("symbol", "text"),
        ("open", "numeric"),
        ("high", "numeric"),
        ("low", "numeric"),
        ("close", "numeric"),
        ("volume", "numeric"),
        ("quote_volume", "numeric"),
        ("trade_count", "bigint"),
        ("taker_buy_volume", "numeric"),
        ("taker_buy_quote_volume", "numeric"),
        ("source", "text"),
        ("receipt_timestamp", "timestamp with time zone"),
    ],
    "bn_mark_1m": [
        ("time", "timestamp with time zone"),
        ("symbol", "text"),
        ("mark_price", "numeric"),
        ("index_price", "numeric"),
        ("funding_rate_est", "numeric"),
        ("next_funding_time", "timestamp with time zone"),
        ("event_time", "timestamp with time zone"),
        ("receipt_timestamp", "timestamp with time zone"),
    ],
    "bn_liquidations": [
        ("time", "timestamp with time zone"),
        ("symbol", "text"),
        ("side", "text"),
        ("quantity", "numeric"),
        ("price", "numeric"),
        ("receipt_timestamp", "timestamp with time zone"),
    ],
    "bn_funding": [
        ("time", "timestamp with time zone"),
        ("symbol", "text"),
        ("funding_rate", "numeric"),
        ("mark_price", "numeric"),
        ("rate_type", "text"),
        ("receipt_timestamp", "timestamp with time zone"),
    ],
}


def _sample_kline(symbol: str = "BTC-USDT-SWAP", minute: datetime = T0) -> Kline1mRow:
    return Kline1mRow(
        time=minute,
        symbol=symbol,
        open=Decimal("100"),
        high=Decimal("105"),
        low=Decimal("99"),
        close=Decimal("102"),
        volume=Decimal("10"),
        quote_volume=Decimal("1010"),
        trade_count=5,
        taker_buy_volume=Decimal("6"),
        taker_buy_quote_volume=Decimal("606"),
        source="ws",
        receipt_timestamp=RECEIPT,
    )


class _FakeConn:
    def __init__(self, execute_handler):
        self._execute_handler = execute_handler

    async def fetchval(self, sql: str, table: str):
        return table if table in _TABLE_SCHEMAS else None

    async def fetch(self, sql: str, table: str):
        return [
            {"name": name, "base": typ, "modified": typ, "serial": False}
            for name, typ in _TABLE_SCHEMAS[table]
        ]

    async def execute(self, sql: str, *arrays):
        return await self._execute_handler(sql, *arrays)


class _FakePool:
    def __init__(self, execute_handler):
        self._execute_handler = execute_handler
        self.closed = False

    def acquire(self):
        handler = self._execute_handler

        class _Acq:
            async def __aenter__(self):
                return _FakeConn(handler)

            async def __aexit__(self, *args):
                return None

        return _Acq()

    async def close(self):
        self.closed = True


async def test_writers_taskgroup_shared_close_conflicts_and_overflow():
    seen_pks: set[tuple[str, tuple[str, ...]]] = set()
    recorded: dict[str, list[tuple[str, ...]]] = {}

    async def dedup_execute(sql: str, *arrays):
        if "bn_kline_1m" in sql:
            table, keys = "bn_kline_1m", list(zip(arrays[0], arrays[1]))
        elif "bn_mark_1m" in sql:
            table, keys = "bn_mark_1m", list(zip(arrays[0], arrays[1]))
        elif "bn_liquidations" in sql:
            table = "bn_liquidations"
            keys = list(zip(arrays[0], arrays[1], arrays[2], arrays[3], arrays[4]))
        else:
            table, keys = "bn_funding", list(zip(arrays[0], arrays[1], arrays[4]))
        recorded.setdefault(table, []).extend(keys)
        inserted = 0
        for key in keys:
            pk = (table, key)
            if pk not in seen_pks:
                seen_pks.add(pk)
                inserted += 1
        return f"INSERT 0 {inserted}"

    pool = _FakePool(dedup_execute)
    k_writer = BnKlineWriter(pool, batch_interval=0.01)
    m_writer = BnMarkWriter(pool, batch_interval=0.01)
    l_writer = BnLiquidationWriter(pool, batch_interval=0.01)
    f_writer = BnFundingWriter(pool, batch_interval=0.01)
    writers = [k_writer, m_writer, l_writer, f_writer]

    assert k_writer.overflow == "drop_new"
    assert k_writer.max_depth == 10_000
    assert k_writer.retry == BINANCE_RETRY_POLICY
    assert BINANCE_RETRY_POLICY.max_attempts == 15

    t1 = T0 + timedelta(minutes=1)
    async with asyncio.TaskGroup() as tg:
        for w in writers:
            w.start_writer(tg, name=f"test-{w.table}", owner="owner", shared=True)

        # Out-of-order + duplicate rows across all 4 writers.
        await k_writer.write(_sample_kline("SOL-USDT-SWAP", t1))
        await k_writer.write(_sample_kline("BTC-USDT-SWAP", T0))
        await k_writer.write(_sample_kline("BTC-USDT-SWAP", T0))
        await m_writer.write(
            Mark1mRow(
                time=t1,
                symbol="SOL-USDT-SWAP",
                mark_price=Decimal("200"),
                index_price=Decimal("200"),
                funding_rate_est=Decimal("0"),
                next_funding_time=T0 + timedelta(hours=3),
                event_time=t1,
                receipt_timestamp=RECEIPT,
            )
        )
        await m_writer.write(
            Mark1mRow(
                time=T0,
                symbol="BTC-USDT-SWAP",
                mark_price=Decimal("95000"),
                index_price=None,
                funding_rate_est=Decimal("-0.0001"),
                next_funding_time=T0 + timedelta(hours=3),
                event_time=T0,
                receipt_timestamp=RECEIPT,
            )
        )
        await l_writer.write(
            LiquidationRow(
                time=T0,
                symbol="BTC-USDT-SWAP",
                side="sell",
                quantity=Decimal("2"),
                price=Decimal("95000"),
                receipt_timestamp=RECEIPT,
            )
        )
        await l_writer.write(
            LiquidationRow(
                time=T0,
                symbol="BTC-USDT-SWAP",
                side="buy",
                quantity=Decimal("1"),
                price=Decimal("94000"),
                receipt_timestamp=RECEIPT,
            )
        )
        await f_writer.write(
            FundingRow(
                time=T0,
                symbol="BTC-USDT-SWAP",
                funding_rate=Decimal("0.0001"),
                mark_price=None,
                rate_type="Special",
                receipt_timestamp=RECEIPT,
            )
        )
        await f_writer.write(
            FundingRow(
                time=T0,
                symbol="BTC-USDT-SWAP",
                funding_rate=Decimal("0.0001"),
                mark_price=None,
                rate_type="Regular",
                receipt_timestamp=RECEIPT,
            )
        )
        await finish_writers(writers, deadline=2.0)

    # Shared pool must NEVER be closed by writer shutdown.
    assert pool.closed is False

    # Every table's batch was sorted by primary key.
    for table, keys in recorded.items():
        assert keys == sorted(keys), f"{table} rows not sorted by PK"

    assert k_writer.stats.written == 2
    assert k_writer.stats.conflicts == 1
    assert k_writer.stats.dropped_overflow == 0
    assert k_writer.stats.dropped_failed == 0
    assert k_writer.last_minute == t1
    assert m_writer.stats.written == 2
    assert l_writer.stats.written == 2
    assert f_writer.stats.written == 2

    # Queue overflow with drop_new counts dropped_overflow without blocking.
    entered = asyncio.Event()
    gate = asyncio.Event()

    async def slow_execute(sql: str, *arrays):
        entered.set()
        await gate.wait()
        return f"INSERT 0 {len(arrays[0])}"

    ov_pool = _FakePool(slow_execute)
    ov_writer = BnKlineWriter(ov_pool, max_depth=2, batch_max=1, batch_interval=0.01)
    async with asyncio.TaskGroup() as tg:
        ov_writer.start_writer(tg, name="test-overflow", owner="owner", shared=True)
        await ov_writer.write(_sample_kline("BTC-USDT-SWAP"))
        await entered.wait()
        await ov_writer.write(_sample_kline("ETH-USDT-SWAP"))
        await ov_writer.write(_sample_kline("SOL-USDT-SWAP"))
        await ov_writer.write(_sample_kline("1000PEPE-USDT-SWAP"))  # overflows
        assert ov_writer.stats.dropped_overflow == 1
        gate.set()
        await finish_writers([ov_writer], deadline=2.0)
    assert ov_pool.closed is False


async def test_writer_retries_deadlock_serialization_and_tracks_permanent_failure(
    monkeypatch,
):
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(cf_backend.asyncio, "sleep", fake_sleep)

    attempts = 0

    async def flaky_execute(sql: str, *arrays):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise asyncpg.DeadlockDetectedError("deadlock detected")
        if attempts == 2:
            raise asyncpg.SerializationError("could not serialize")
        return f"INSERT 0 {len(arrays[0])}"

    pool = _FakePool(flaky_execute)
    writer = BnKlineWriter(
        pool,
        batch_interval=0.01,
        wall_clock=lambda: RECEIPT,
    )
    async with asyncio.TaskGroup() as tg:
        writer.start_writer(tg, name="test-retry", owner="owner", shared=True)
        await writer.write(_sample_kline("BTC-USDT-SWAP"))
        await finish_writers([writer], deadline=2.0)

    assert attempts == 3
    assert len(sleeps) == 2
    assert writer.stats.written == 1
    assert writer.stats.retries == 2
    assert writer.stats.dropped_failed == 0
    assert writer.last_error_at == RECEIPT
    assert pool.closed is False

    # Permanent rejection formats dataclass cleanly without .get() crash.
    async def check_fail(sql: str, *arrays):
        raise asyncpg.CheckViolationError("violates check constraint")

    perm_writer = BnKlineWriter(
        _FakePool(check_fail),
        batch_interval=0.01,
        wall_clock=lambda: RECEIPT,
    )
    async with asyncio.TaskGroup() as tg:
        perm_writer.start_writer(tg, name="test-perm", owner="owner", shared=True)
        await perm_writer.write(_sample_kline("BTC-USDT-SWAP"))
        await finish_writers([perm_writer], deadline=2.0)

    assert perm_writer.stats.written == 0
    assert perm_writer.stats.dropped_failed == 1
    assert perm_writer.stats.retries == 0
    assert perm_writer.stats.last_error is not None
    assert "BTC-USDT-SWAP" in perm_writer.stats.last_error
    assert perm_writer.last_error_at == RECEIPT

    # Exhausted retries count dropped_failed and record last_error_at.
    exhaust_sleeps: list[float] = []

    async def record_sleep(delay: float) -> None:
        exhaust_sleeps.append(delay)

    monkeypatch.setattr(cf_backend.asyncio, "sleep", record_sleep)

    async def always_down(sql: str, *arrays):
        raise asyncpg.PostgresConnectionError("db restarting")

    exhaust_writer = BnKlineWriter(
        _FakePool(always_down),
        batch_interval=0.01,
        retry=RetryPolicy(max_attempts=15, base=0.5, max_delay=5.0, jitter=False),
        wall_clock=lambda: RECEIPT,
    )
    async with asyncio.TaskGroup() as tg:
        exhaust_writer.start_writer(tg, name="test-exhaust", owner="owner", shared=True)
        await exhaust_writer.write(_sample_kline("BTC-USDT-SWAP"))
        await finish_writers([exhaust_writer], deadline=2.0)

    assert exhaust_writer.stats.retries == 14
    assert exhaust_writer.stats.dropped_failed == 1
    assert sum(exhaust_sleeps) == pytest.approx(57.5)
    assert max(exhaust_sleeps) == 5.0
    assert exhaust_writer.last_error_at == RECEIPT


# ---------------------------------------------------------------------------
# Migration verbatim & rollback check
# ---------------------------------------------------------------------------


def test_bn_streams_migration_verbatim_in_init_db_and_rollback():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_bn_streams.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_bn_streams.sql").read_text().strip()

    assert migration in init_db

    for hypertable in ("bn_kline_1m", "bn_mark_1m", "bn_liquidations"):
        assert f"CREATE TABLE IF NOT EXISTS {hypertable}" in migration
        assert f"public.create_hypertable(\n    '{hypertable}'" in migration
        assert f"public.add_retention_policy(\n    '{hypertable}'" in migration

    # bn_funding is plain permanent (no hypertable, no retention).
    assert "CREATE TABLE IF NOT EXISTS bn_funding" in migration
    assert "'bn_funding'" not in migration
    assert "CREATE TABLE IF NOT EXISTS bn_collector_state" in migration

    for table in (
        "bn_kline_1m",
        "bn_mark_1m",
        "bn_liquidations",
        "bn_funding",
        "bn_collector_state",
    ):
        assert f"DROP TABLE IF EXISTS {table};" in rollback
