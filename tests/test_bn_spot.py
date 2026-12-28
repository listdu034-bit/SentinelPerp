"""Unit & DB integration tests for Binance SPOT flow step S1 (decision 89)."""

from __future__ import annotations

import ast
import asyncio
import inspect
import json
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import asyncpg
import pytest
from cryptofeed.backends.backend import BackendStats
from cryptofeed.connection import AsyncConnection
from cryptofeed.defines import CANDLES, SPOT
from cryptofeed.exchanges import Binance, BinanceFutures
from cryptofeed.symbols import Symbols

import backend.binance.spot_feeds as spot_feeds_mod
from backend.binance.ingest import (
    BnSpotKlineWriter,
    SpotKline1mRow,
    parse_spot_kline_event,
    parse_spot_rest_kline,
)
from backend.binance.main import OWNER_KEY, BinanceCollector
from backend.binance.rest import (
    RateLimited,
    make_rest_clients,
    make_spot_rest_clients,
)
from backend.binance.spot_feeds import (
    BinanceSpotMarket,
    seed_spot_cryptofeed_symbols,
    spot_symbol_to_cryptofeed,
)
from backend.binance.spot_main import (
    SPOT_OWNER_KEY,
    SPOT_STATUS_KEY,
    SPOT_STATUS_TTL,
    BinanceSpotOwner,
    SpotServiceRunner,
)
from backend.binance.spot_mapping import (
    DEFAULT_CONSTITUENTS_DELAY_SECONDS,
    DEFAULT_FUTURES_WEIGHT_CAP,
    DEFAULT_RECHECK_DAYS,
    REVIEWED_SPOT_ALIASES,
    evaluate_overlap_median,
    extract_constituent_spot,
    index_spot_exchange_info,
    load_spot_pairs,
    refresh_spot_pairs,
    resolve_spot_candidate,
)
from backend.binance.spot_refill import SpotKlineRefiller, spot_pair_floor
from backend.binance.spot_service import SpotCollector, should_run_spot_daily
from backend.binance.symbols import REVIEWED_OKX_ALIASES
from backend.config.settings import Settings
from backend.storage.lease import CollectorLease

REPO_ROOT = Path(__file__).resolve().parents[1]

UTC = timezone.utc
T0 = datetime(2026, 12, 28, 0, 10, 0, tzinfo=UTC)
REQUIRES_DB = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Requires disposable TimescaleDB"
)


@pytest.fixture(autouse=True)
def _isolate_cryptofeed_symbols():
    saved = dict(Symbols.data)
    try:
        yield
    finally:
        Symbols.data = saved


def _make_1h_kline(open_dt: datetime, close_px: str) -> list[Any]:
    open_ms = int(open_dt.timestamp() * 1000)
    close_ms = open_ms + 3_600_000 - 1
    return [
        open_ms,
        close_px,
        close_px,
        close_px,
        close_px,
        "100.0",
        close_ms,
        "1000.0",
        10,
        "50.0",
        "500.0",
        "0",
    ]


def _make_1m_kline(
    open_dt: datetime,
    close_px: str,
    *,
    vol: str = "10.0",
    qvol: str = "1000.0",
    trades: int = 5,
    tvol: str = "6.0",
    tqvol: str = "600.0",
) -> list[Any]:
    open_ms = int(open_dt.timestamp() * 1000)
    close_ms = open_ms + 60_000 - 1
    return [
        open_ms,
        close_px,
        close_px,
        close_px,
        close_px,
        vol,
        close_ms,
        qvol,
        trades,
        tvol,
        tqvol,
        "0",
    ]


def _ws_candle(
    spot_symbol: str,
    open_dt: datetime,
    *,
    close_px: str = "1.50",
    vol: str = "0",
    qvol: str = "0",
    trades: int = 0,
    tvol: str = "0",
    tqvol: str = "0",
    closed: bool = True,
) -> SimpleNamespace:
    open_ms = int(open_dt.timestamp() * 1000)
    return SimpleNamespace(
        closed=closed,
        raw={
            "e": "kline",
            "E": open_ms + 60_000,
            "s": spot_symbol,
            "k": {
                "t": open_ms,
                "T": open_ms + 59_999,
                "s": spot_symbol,
                "i": "1m",
                "o": close_px,
                "h": close_px,
                "l": close_px,
                "c": close_px,
                "v": vol,
                "q": qvol,
                "n": trades,
                "V": tvol,
                "Q": tqvol,
                "x": closed,
            },
        },
    )


class _FakeConn(AsyncConnection):
    def __init__(self, *, is_open: bool = True, received: int = 0):
        super().__init__(f"BINANCE.ws.{AsyncConnection.conn_count}")
        self._open_flag = is_open
        self.received = received
        self.connects = 1 if is_open else 0
        self.last_message: float | None = None

    @property
    def is_open(self) -> bool:
        return self._open_flag

    async def _open(self) -> None:
        self._open_flag = True
        self._reset_counters()


@dataclass
class _FakeConnHandler:
    conn: _FakeConn


class _FakeSpotFeedHandler:
    def __init__(
        self,
        *,
        config: Any = None,
        fail_with: Exception | None = None,
    ):
        self.config = config
        self.feeds: list[Any] = []
        self._stop_event = asyncio.Event()
        self._fail_with = fail_with
        self.stopped = False

    def add_feed(self, feed: Any) -> None:
        self.feeds.append(feed)

    async def run_async(self, install_signal_handlers: bool = True) -> None:
        if self._fail_with is not None:
            raise self._fail_with
        for feed in self.feeds:
            if not feed.connection_handlers:
                feed.connection_handlers = [_FakeConnHandler(_FakeConn(is_open=True))]
        await self._stop_event.wait()
        self.stopped = True

    def request_stop(self) -> None:
        self._stop_event.set()


def test_spot_market_subclass_seed_symbols_and_non_ascii_streams(monkeypatch):
    """BinanceSpotMarket isolates BINANCE from BINANCE_FUTURES & supports non-ASCII."""
    assert issubclass(BinanceSpotMarket, Binance)
    assert BinanceSpotMarket.per_connection_limit == 180
    assert BinanceSpotMarket.id == Binance.id
    assert BinanceSpotMarket.id != BinanceFutures.id

    Symbols.clear()

    async def _forbid_network(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("Live network symbol fetch must not be called")

    monkeypatch.setattr(BinanceSpotMarket, "_fetch_symbol_data", _forbid_network)

    spot_syms = ["BTCUSDT", "PEPEUSDT", "币安人生USDT", "牛来USDT"] + [
        f"SPOT{i:03d}USDT" for i in range(361)
    ]
    spot_to_cf = seed_spot_cryptofeed_symbols(spot_syms)
    assert spot_to_cf["BTCUSDT"] == "BTC-USDT"
    assert spot_to_cf["PEPEUSDT"] == "PEPE-USDT"
    assert spot_to_cf["币安人生USDT"] == "币安人生-USDT"
    assert spot_to_cf["牛来USDT"] == "牛来-USDT"

    norm_map, info = Symbols.get(BinanceSpotMarket.id)
    assert norm_map["币安人生-USDT"] == "币安人生USDT"
    assert info["instrument_type"]["BTC-USDT"] == SPOT
    assert not Symbols.populated(BinanceFutures.id)

    with pytest.raises(ValueError):
        spot_symbol_to_cryptofeed("BTCUSDC")

    async def _noop(obj: Any, receipt: float) -> None:
        return None

    feed = BinanceSpotMarket(
        symbols=[spot_to_cf[s] for s in spot_syms],
        channels=[CANDLES],
        candle_interval="1m",
        candle_closed_only=True,
        timeout=120,
        timeout_interval=15,
        retries=-1,
        callbacks={CANDLES: _noop},
    )
    conns = [conn for conn, _sub, _handler in feed.connect()]
    assert len(conns) == 3  # 180 + 180 + 5 = 365
    counts: list[int] = []
    all_streams: list[str] = []
    for conn in conns:
        assert "stream.binance.com" in conn.address
        streams = conn.address.split("streams=", 1)[1].split("/")
        counts.append(len(streams))
        all_streams.extend(streams)
        assert all(s.endswith("@kline_1m") for s in streams)
    assert counts == [180, 180, 5]
    assert "pepeusdt@kline_1m" in all_streams
    assert "币安人生usdt@kline_1m" in all_streams
    assert "牛来usdt@kline_1m" in all_streams


def _spot_entry(symbol: str, base: str, status: str = "TRADING") -> dict[str, str]:
    return {
        "symbol": symbol,
        "baseAsset": base,
        "quoteAsset": "USDT",
        "status": status,
    }


def test_spot_candidate_resolution_overlap_median_and_causality_unit():
    """Pure mapping rules: constituents, 1000X, no OKX aliases, INIT 30d median."""
    assert REVIEWED_SPOT_ALIASES == {}
    assert "DATAIP" in REVIEWED_OKX_ALIASES and "PHAROS" in REVIEWED_OKX_ALIASES

    ex_info = {
        "symbols": [
            _spot_entry("LUNAUSDT", "LUNA"),
            _spot_entry("RAYUSDT", "RAY"),
            _spot_entry("DODOUSDT", "DODO"),
            _spot_entry("PEPEUSDT", "PEPE"),
            _spot_entry("BONKUSDT", "BONK"),
            _spot_entry("INITUSDT", "INIT"),
            _spot_entry("DATAUSDT", "DATA"),
            _spot_entry("PROSUSDT", "PROS"),
            _spot_entry("币安人生USDT", "币安人生"),
            _spot_entry("LITUSDT", "LIT", "BREAK"),
        ]
    }
    spot_by_sym, trading_by_base = index_spot_exchange_info(ex_info)

    # Constituents ignores binance_future (INIT case) and picks exchange == "binance"
    init_c, init_w = extract_constituent_spot(
        {
            "symbol": "INITUSDT",
            "constituents": [
                {"exchange": "binance_future", "symbol": "INITUSDT", "weight": "1.0"}
            ],
        },
        spot_by_sym,
    )
    assert init_c is None and init_w is None

    luna_c, luna_w = extract_constituent_spot(
        {
            "symbol": "LUNA2USDT",
            "constituents": [
                {"exchange": "okx", "symbol": "LUNA-USDT", "weight": "0.5"},
                {"exchange": "binance", "symbol": "LUNAUSDT", "weight": "0.5"},
            ],
        },
        spot_by_sym,
    )
    assert luna_c == "LUNAUSDT" and luna_w == pytest.approx(0.5)

    assert resolve_spot_candidate(
        "LUNA2USDT",
        constituent_spot="LUNAUSDT",
        spot_by_symbol=spot_by_sym,
        trading_by_base=trading_by_base,
    ) == ("LUNAUSDT", 1, "constituents")
    assert resolve_spot_candidate(
        "1000PEPEUSDT",
        constituent_spot="PEPEUSDT",
        spot_by_symbol=spot_by_sym,
        trading_by_base=trading_by_base,
    ) == ("PEPEUSDT", 1000, "constituents")
    assert resolve_spot_candidate(
        "1000BONKUSDT",
        constituent_spot=None,
        spot_by_symbol=spot_by_sym,
        trading_by_base=trading_by_base,
    ) == ("BONKUSDT", 1000, "multiplier")
    assert resolve_spot_candidate(
        "币安人生USDT",
        constituent_spot=None,
        spot_by_symbol=spot_by_sym,
        trading_by_base=trading_by_base,
    ) == ("币安人生USDT", 1, "exact")
    # DATAIP & PHAROS MUST NOT resolve to DATA / PROS via OKX aliases!
    assert (
        resolve_spot_candidate(
            "DATAIPUSDT",
            constituent_spot=None,
            spot_by_symbol=spot_by_sym,
            trading_by_base=trading_by_base,
        )
        is None
    )
    assert (
        resolve_spot_candidate(
            "PHAROSUSDT",
            constituent_spot=None,
            spot_by_symbol=spot_by_sym,
            trading_by_base=trading_by_base,
        )
        is None
    )

    # INIT scenario: 30h overlap where 22h are 0.5% apart and last 8h are 39% apart
    # -> median is 0.5% <= 3% -> VALID (not rejected by live snapshot!).
    base_h = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    init_spot_1h = []
    init_perp_1h = []
    for i in range(30):
        ts = base_h + timedelta(hours=i)
        if i < 22:
            init_spot_1h.append(_make_1h_kline(ts, "0.2810"))
            init_perp_1h.append(_make_1h_kline(ts, "0.2823"))
        else:
            init_spot_1h.append(_make_1h_kline(ts, "0.25045"))
            init_perp_1h.append(_make_1h_kline(ts, "0.18032"))
    chk_init = evaluate_overlap_median(init_spot_1h, init_perp_1h, multiplier=1)
    assert chk_init.valid is True
    assert chk_init.overlap_hours == 30
    assert chk_init.median_rel_diff is not None and chk_init.median_rel_diff < 0.01
    assert chk_init.latest_rel_diff is not None and chk_init.latest_rel_diff > 0.35

    # Insufficient overlap (< 24h) -> not valid, reason='insufficient_overlap'
    chk_short = evaluate_overlap_median(init_spot_1h[:20], init_perp_1h[:20])
    assert chk_short.valid is False
    assert chk_short.reason == "insufficient_overlap"

    # Causality & zero-volume closed bar parsing
    first_at = datetime(2026, 12, 27, 10, 0, tzinfo=UTC)
    delist_at = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    smap = {"RESOLVUSDT": "RESOLV-USDT-SWAP"}
    fmap = {"RESOLV-USDT-SWAP": first_at}
    dmap = {"RESOLV-USDT-SWAP": delist_at}

    # Before first_kline_at -> dropped
    pre = parse_spot_kline_event(
        _ws_candle("RESOLVUSDT", first_at - timedelta(minutes=1)),
        smap,
        T0,
        first_kline_by_perp=fmap,
        delisted_by_perp=dmap,
    )
    assert pre is None
    # After delisted_at -> dropped
    post = parse_spot_kline_event(
        _ws_candle("RESOLVUSDT", delist_at + timedelta(minutes=1)),
        smap,
        T0,
        first_kline_by_perp=fmap,
        delisted_by_perp=dmap,
    )
    assert post is None
    # Zero-volume closed bar at first_kline_at -> VALID row with 0s
    zero_bar = parse_spot_kline_event(
        _ws_candle(
            "RESOLVUSDT", first_at, close_px="0.42", vol="0", qvol="0", trades=0
        ),
        smap,
        T0,
        first_kline_by_perp=fmap,
        delisted_by_perp=dmap,
    )
    assert zero_bar is not None
    assert zero_bar.symbol == "RESOLV-USDT-SWAP"
    assert zero_bar.spot_symbol == "RESOLVUSDT"
    assert zero_bar.quote_volume == Decimal("0")
    assert zero_bar.trades == 0
    assert zero_bar.taker_buy_quote_volume == Decimal("0")

    # REST zero-volume closed bar & pre-listing drop
    now_ms = int((first_at + timedelta(minutes=5)).timestamp() * 1000)
    assert (
        parse_spot_rest_kline(
            _make_1m_kline(first_at - timedelta(minutes=1), "0.42"),
            "RESOLV-USDT-SWAP",
            "RESOLVUSDT",
            T0,
            now_ms=now_ms,
            first_kline_at=first_at,
        )
        is None
    )
    rest_zero = parse_spot_rest_kline(
        _make_1m_kline(
            first_at, "0.42", vol="0", qvol="0", trades=0, tvol="0", tqvol="0"
        ),
        "RESOLV-USDT-SWAP",
        "RESOLVUSDT",
        T0,
        now_ms=now_ms,
        first_kline_at=first_at,
    )
    assert rest_zero is not None
    assert rest_zero.quote_volume == Decimal("0")
    assert rest_zero.trades == 0
    assert rest_zero.taker_buy_quote_volume == Decimal("0")
    assert spot_pair_floor(None, first_at) is None
    assert spot_pair_floor(first_at, first_at - timedelta(hours=5)) == first_at
    assert should_run_spot_daily(T0, None) is True
    assert should_run_spot_daily(T0, "2026-12-28") is False


async def test_spot_and_futures_rate_limit_latches_are_strictly_separate():
    """429 on spot NEVER latches futures, and 429 on futures NEVER latches spot."""
    now_mono = [100.0]
    fut_live, fut_bf, fut_data, fut_book = make_rest_clients(
        clock=lambda: now_mono[0], wall_clock=lambda: T0
    )
    spot_live, spot_bf = make_spot_rest_clients(
        clock=lambda: now_mono[0], wall_clock=lambda: T0
    )
    try:
        assert spot_live.latch is spot_bf.latch
        assert fut_live.latch is fut_bf.latch
        assert spot_live.latch is not fut_live.latch
        assert fut_data.latch is fut_live.latch
        assert fut_book.latch is fut_live.latch

        # Record separate weights
        spot_live.latch.record_weight({"X-MBX-USED-WEIGHT-1M": "420"})
        fut_live.latch.record_weight({"X-MBX-USED-WEIGHT-1M": "95"})
        assert spot_live.used_weight_1m == 420
        assert spot_bf.used_weight_1m == 420
        assert fut_live.used_weight_1m == 95

        # Trip spot 429 -> blocks spot_bf, leaves futures completely unlatched!
        spot_live.latch.trip(429, "publicGetKlines", {"Retry-After": "45"})
        with pytest.raises(RateLimited):
            spot_bf.latch.check("publicGetKlines")
        fut_live.latch.check("fapiPublicGetConstituents")
        fut_bf.latch.check("fapiPublicGetKlines")

        # Advance past spot latch, then trip futures 429 -> spot stays unlatched!
        now_mono[0] = 200.0
        spot_live.latch.check("publicGetKlines")
        fut_live.latch.trip(429, "fapiPublicGetConstituents", {"Retry-After": "60"})
        with pytest.raises(RateLimited):
            fut_bf.latch.check("fapiPublicGetConstituents")
        spot_live.latch.check("publicGetKlines")
        spot_bf.latch.check("publicGetKlines")
    finally:
        await asyncio.gather(
            fut_live.close(),
            fut_bf.close(),
            fut_data.close(),
            fut_book.close(),
            spot_live.close(),
            spot_bf.close(),
        )


@REQUIRES_DB
async def test_db_spot_mapping_causality_zero_vol_and_refill():
    """Real DB: migration schema, mapping rules, causality, zero-vol, and refill."""
    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    tag = uuid4().hex[:5].upper()
    now_utc = datetime(2026, 12, 28, 3, 0, tzinfo=UTC)

    # Canonical perp symbols for this isolated test run (all unique via tag)
    sym_luna2 = f"LUNA2{tag}-USDT-SWAP"
    bn_luna2 = f"LUNA2{tag}USDT"
    spot_luna = f"LUNA{tag}USDT"

    sym_raysol = f"RAYSOL{tag}-USDT-SWAP"
    bn_raysol = f"RAYSOL{tag}USDT"
    spot_ray = f"RAY{tag}USDT"

    sym_dodox = f"DODOX{tag}-USDT-SWAP"
    bn_dodox = f"DODOX{tag}USDT"
    spot_dodo = f"DODO{tag}USDT"

    sym_pepe = f"1000PEPE{tag}-USDT-SWAP"
    bn_pepe = f"1000PEPE{tag}USDT"
    spot_pepe = f"PEPE{tag}USDT"

    sym_nonascii = f"NA{tag}-USDT-SWAP"
    bn_nonascii = f"币安人生{tag}USDT"
    spot_nonascii = f"币安人生{tag}USDT"

    sym_init = f"INIT{tag}-USDT-SWAP"
    bn_init = f"INIT{tag}USDT"
    spot_init = f"INIT{tag}USDT"

    sym_delist = f"LIT{tag}-USDT-SWAP"
    bn_delist = f"LIT{tag}USDT"
    spot_delist = f"LIT{tag}USDT"

    sym_collide = f"RAVE{tag}-USDT-SWAP"
    bn_collide = f"RAVE{tag}USDT"
    spot_collide = f"RAVE{tag}USDT"

    all_perps = [
        (sym_luna2, bn_luna2),
        (sym_raysol, bn_raysol),
        (sym_dodox, bn_dodox),
        (sym_pepe, bn_pepe),
        (sym_nonascii, bn_nonascii),
        (sym_init, bn_init),
        (sym_delist, bn_delist),
        (sym_collide, bn_collide),
    ]
    all_perp_syms = [p[0] for p in all_perps]

    try:
        # 1) Verify schema & hypertable with NO retention policy
        async with pool.acquire() as conn:
            ht = await conn.fetchval(
                "SELECT hypertable_name FROM timescaledb_information.hypertables "
                "WHERE hypertable_schema = 'public' "
                "AND hypertable_name = 'bn_spot_kline_1m'"
            )
            assert ht == "bn_spot_kline_1m"
            ret_jobs = await conn.fetchval(
                "SELECT count(*) FROM timescaledb_information.jobs "
                "WHERE hypertable_schema = 'public' "
                "AND hypertable_name = 'bn_spot_kline_1m' "
                "AND proc_name = 'policy_retention'"
            )
            assert int(ret_jobs) == 0

            # Seed active perps in bn_symbols
            for perp_sym, bn_sym in all_perps:
                await conn.execute(
                    "INSERT INTO public.bn_symbols "
                    "(symbol, binance_symbol, display_name, status, exchange_status, "
                    "first_seen_at, last_seen_at, ratio_tier, tier_since, updated_at) "
                    "VALUES ($1, $2, $1, 'active', 'TRADING', $3, $3, 'fast', $3, $3)",
                    perp_sym,
                    bn_sym,
                    now_utc - timedelta(days=30),
                )

            # Pre-seed INIT (already VALID, currently 39% diverged -> MUST stay VALID!)
            # and LIT (already VALID, spot now BREAK -> MUST become DELISTED!)
            init_first = datetime(2026, 5, 1, 0, 0, tzinfo=UTC)
            delist_first = datetime(2024, 1, 1, 0, 0, tzinfo=UTC)
            await conn.execute(
                "INSERT INTO public.bn_spot_pairs "
                "(perp_symbol, spot_symbol, multiplier, source, status, "
                "first_kline_at, validated_at, updated_at) VALUES "
                "($1, $2, 1, 'exact', 'VALID', $3, $4, $4), "
                "($5, $6, 1, 'exact', 'VALID', $7, $4, $4)",
                sym_init,
                spot_init,
                init_first,
                now_utc - timedelta(days=5),
                sym_delist,
                spot_delist,
                delist_first,
            )

        # 2) Fake REST clients for mapping
        first_listing_ts = datetime(2026, 12, 28, 2, 50, tzinfo=UTC)
        delist_last_ts = datetime(2026, 12, 27, 23, 59, tzinfo=UTC)
        base_1h = now_utc - timedelta(hours=36)

        constituents_map: dict[str, Any] = {
            bn_luna2: {
                "symbol": bn_luna2,
                "constituents": [
                    {"exchange": "binance", "symbol": spot_luna, "weight": "0.6"}
                ],
            },
            bn_raysol: {
                "symbol": bn_raysol,
                "constituents": [
                    {"exchange": "binance", "symbol": spot_ray, "weight": "0.5"}
                ],
            },
            bn_dodox: {
                "symbol": bn_dodox,
                "constituents": [
                    {"exchange": "binance", "symbol": spot_dodo, "weight": "0.4"}
                ],
            },
            bn_pepe: {
                "symbol": bn_pepe,
                "constituents": [
                    {"exchange": "binance", "symbol": spot_pepe, "weight": "0.7"}
                ],
            },
        }
        spot_ex_info = {
            "symbols": [
                _spot_entry(spot_luna, f"LUNA{tag}"),
                _spot_entry(spot_ray, f"RAY{tag}"),
                _spot_entry(spot_dodo, f"DODO{tag}"),
                _spot_entry(spot_pepe, f"PEPE{tag}"),
                _spot_entry(spot_nonascii, f"币安人生{tag}"),
                _spot_entry(spot_init, f"INIT{tag}"),
                _spot_entry(spot_delist, f"LIT{tag}", "BREAK"),
                _spot_entry(spot_collide, f"RAVE{tag}"),
            ]
        }

        sleeps_recorded: list[float] = []

        async def _fake_sleep(sec: float) -> None:
            sleeps_recorded.append(sec)

        class _FakeFuturesClient:
            latched_until = 0.0
            used_weight_1m = 10

            async def constituents(self, symbol: str) -> Any:
                return constituents_map.get(
                    symbol, {"symbol": symbol, "constituents": []}
                )

            async def klines(
                self, symbol: str, interval: str = "1m", **kw: Any
            ) -> list[Any]:
                px = "10.0" if symbol == bn_pepe else "2.0"
                if symbol == bn_collide:
                    px = "5.0"
                return [
                    _make_1h_kline(base_1h + timedelta(hours=i), px) for i in range(30)
                ]

        class _FakeSpotClient:
            latched_until = 0.0
            used_weight_1m = 5

            def __init__(self) -> None:
                self.kline_calls: list[tuple[str, str, int | None, int | None]] = []

            async def exchange_info(self) -> Any:
                return spot_ex_info

            async def klines(
                self,
                symbol: str,
                interval: str = "1m",
                *,
                start_time: int | None = None,
                end_time: int | None = None,
                limit: int | None = None,
            ) -> list[Any]:
                self.kline_calls.append((symbol, interval, start_time, end_time))
                if interval == "1m" and start_time == 0 and limit == 1:
                    return [_make_1m_kline(first_listing_ts, "2.0")]
                if interval == "1m" and symbol == spot_delist and limit == 1:
                    return [_make_1m_kline(delist_last_ts, "1.0")]
                if interval == "1h":
                    if symbol == spot_pepe:
                        px = "0.01001"  # * 1000 = 10.01 vs 10.0 (0.1% diff)
                    elif symbol == spot_collide:
                        px = "2.0"  # vs 5.0 -> 60% diff -> REJECTED!
                    else:
                        px = "2.002"  # vs 2.0 (0.1% diff)
                    return [
                        _make_1h_kline(base_1h + timedelta(hours=i), px)
                        for i in range(30)
                    ]
                # 1m gap refill response: includes pre-listing bar (MUST be dropped!),
                # a zero-volume bar at first_listing_ts (MUST be stored as 0!),
                # and a normal volume bar at first_listing_ts + 1m.
                return [
                    _make_1m_kline(
                        first_listing_ts - timedelta(minutes=1), "2.0", qvol="100"
                    ),
                    _make_1m_kline(
                        first_listing_ts,
                        "2.0",
                        vol="0",
                        qvol="0",
                        trades=0,
                        tvol="0",
                        tqvol="0",
                    ),
                    _make_1m_kline(
                        first_listing_ts + timedelta(minutes=1),
                        "2.05",
                        vol="50",
                        qvol="102.5",
                        trades=12,
                        tvol="30",
                        tqvol="61.5",
                    ),
                ]

        fake_fut = _FakeFuturesClient()
        fake_spot = _FakeSpotClient()

        summary = await refresh_spot_pairs(
            pool,
            fake_fut,
            fake_spot,
            now=now_utc,
            daily=True,
            constituents_delay_seconds=0.1,
            sleep=_fake_sleep,
        )
        assert summary.newly_validated >= 5
        assert summary.newly_rejected >= 1
        assert summary.newly_delisted >= 1
        assert len(sleeps_recorded) >= 1  # constituents paced!

        async with pool.acquire() as conn:
            pair_rows = {
                r["perp_symbol"]: dict(r)
                for r in await conn.fetch(
                    "SELECT * FROM public.bn_spot_pairs "
                    "WHERE perp_symbol = ANY($1::text[])",
                    all_perp_syms,
                )
            }

        assert pair_rows[sym_luna2]["status"] == "VALID"
        assert pair_rows[sym_luna2]["spot_symbol"] == spot_luna
        assert pair_rows[sym_luna2]["source"] == "constituents"
        assert pair_rows[sym_luna2]["multiplier"] == 1
        assert pair_rows[sym_luna2]["first_kline_at"] == first_listing_ts

        assert pair_rows[sym_raysol]["status"] == "VALID"
        assert pair_rows[sym_raysol]["spot_symbol"] == spot_ray
        assert pair_rows[sym_raysol]["source"] == "constituents"

        assert pair_rows[sym_dodox]["status"] == "VALID"
        assert pair_rows[sym_dodox]["spot_symbol"] == spot_dodo
        assert pair_rows[sym_dodox]["source"] == "constituents"

        assert pair_rows[sym_pepe]["status"] == "VALID"
        assert pair_rows[sym_pepe]["spot_symbol"] == spot_pepe
        assert pair_rows[sym_pepe]["multiplier"] == 1000
        assert pair_rows[sym_pepe]["source"] == "constituents"

        assert pair_rows[sym_nonascii]["status"] == "VALID"
        assert pair_rows[sym_nonascii]["spot_symbol"] == spot_nonascii
        assert pair_rows[sym_nonascii]["source"] == "exact"

        # INIT stayed VALID unconditionally!
        assert pair_rows[sym_init]["status"] == "VALID"
        assert pair_rows[sym_init]["first_kline_at"] == init_first

        # LIT moved VALID -> DELISTED with delisted_at = last kline!
        assert pair_rows[sym_delist]["status"] == "DELISTED"
        assert pair_rows[sym_delist]["delisted_at"] == delist_last_ts

        # RAVE ticker collision -> REJECTED!
        assert pair_rows[sym_collide]["status"] == "REJECTED"

        # 3) SpotKlineRefiller + BnSpotKlineWriter: floor = first_kline_at + zero-vol
        valid_pairs, counts = await load_spot_pairs(pool)
        assert counts["VALID"] >= 6
        luna_pair = next(p for p in valid_pairs if p.perp_symbol == sym_luna2)
        nonascii_pair = next(p for p in valid_pairs if p.perp_symbol == sym_nonascii)

        writer = BnSpotKlineWriter(pool, max_depth=100)
        refiller = SpotKlineRefiller(
            pool,
            fake_spot,
            fake_spot,
            writer,
            lambda: [luna_pair, nonascii_pair],
            wall_clock=lambda: now_utc,
            sleep=_fake_sleep,
        )

        # Write directly through writer.write_batch via a thin shim writer
        buffered: list[SpotKline1mRow] = []

        class _DirectWriter:
            max_depth = 100
            stats = SimpleNamespace(qsize=0)

            async def write(self, row: SpotKline1mRow) -> None:
                buffered.append(row)

        refiller.spot_writer = _DirectWriter()
        filled = await refiller.refill_minute(
            first_listing_ts + timedelta(minutes=1),
            now=first_listing_ts + timedelta(minutes=2, seconds=15),
        )
        # 2 bars per pair (zero-vol at first_listing_ts + normal at +1m); pre-listing
        # bar MUST be excluded!
        assert filled == 4
        assert all(r.time >= first_listing_ts for r in buffered)

        await writer.connect()
        written = await writer.write_batch(buffered)
        assert written == 4

        async with pool.acquire() as conn:
            stored = await conn.fetch(
                "SELECT symbol, spot_symbol, time, quote_volume, trades, "
                "taker_buy_quote_volume FROM public.bn_spot_kline_1m "
                "WHERE symbol = ANY($1::text[]) ORDER BY symbol, time",
                [sym_luna2, sym_nonascii],
            )
        assert len(stored) == 4
        assert all(r["time"] >= first_listing_ts for r in stored)
        zero_rows = [r for r in stored if r["time"] == first_listing_ts]
        assert len(zero_rows) == 2
        for zr in zero_rows:
            assert zr["quote_volume"] == Decimal("0")
            assert zr["trades"] == 0
            assert zr["taker_buy_quote_volume"] == Decimal("0")
        na_rows = [r for r in stored if r["symbol"] == sym_nonascii]
        assert len(na_rows) == 2
        assert all(r["spot_symbol"] == spot_nonascii for r in na_rows)
    finally:
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM public.bn_spot_kline_1m WHERE symbol = ANY($1::text[])",
                all_perp_syms,
            )
            await conn.execute(
                "DELETE FROM public.bn_spot_pairs WHERE perp_symbol = ANY($1::text[])",
                all_perp_syms,
            )
            await conn.execute(
                "DELETE FROM public.bn_symbols WHERE symbol = ANY($1::text[])",
                all_perp_syms,
            )
        await pool.close()


def test_perp_main_has_no_spot_import_and_compose_service_config():
    """Perp main.py must not import/run spot; compose defines binance-spot service."""
    main_src = (REPO_ROOT / "backend/binance/main.py").read_text()
    tree = ast.parse(main_src)
    imported_modules: set[str] = set()
    imported_names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported_modules.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.module:
                imported_modules.add(node.module)
            for alias in node.names:
                imported_names.add(alias.name)

    assert not any("spot" in mod.lower() for mod in imported_modules)
    assert not any("spot" in name.lower() for name in imported_names)
    init_params = inspect.signature(BinanceCollector.__init__).parameters
    assert "spot_collector" not in init_params

    compose = (REPO_ROOT / "docker-compose.yml").read_text()
    assert "mem_limit: ${BINANCE_MEM_LIMIT:-500m}" in compose
    assert "binance-spot:" in compose
    assert "mem_limit: ${BINANCE_SPOT_MEM_LIMIT:-300m}" in compose
    assert "cpus: 0.5" in compose
    assert 'command: ["python", "-m", "backend.binance.spot_main"]' in compose


async def test_spot_main_lease_status_and_startup_uses_db_pairs_first(monkeypatch):
    """spot_main lease blocks duplicates, publishes status, starts DB WS before map."""
    created_spot_handlers: list[_FakeSpotFeedHandler] = []

    def _make_spot_handler(config: Any = None) -> _FakeSpotFeedHandler:
        h = _FakeSpotFeedHandler(config=config)
        created_spot_handlers.append(h)
        return h

    monkeypatch.setattr(spot_feeds_mod, "FeedHandler", _make_spot_handler)

    class _FakeRedisConn:
        def __init__(self) -> None:
            self.store: dict[str, str] = {}
            self.ttls: dict[str, int | None] = {}

        async def get(self, key: str):
            return self.store.get(key)

        async def set(
            self,
            key: str,
            val: str,
            *,
            nx: bool = False,
            ex: int | None = None,
        ):
            if nx and key in self.store:
                return False
            self.store[key] = val
            self.ttls[key] = ex
            return True

        async def eval(self, script: str, numkeys: int, key: str, expected: str, *rest):
            if self.store.get(key) != expected:
                return 0
            if "EXPIRE" in script:
                self.ttls[key] = int(rest[0])
                return 1
            if "DEL" in script:
                self.store.pop(key, None)
                self.ttls.pop(key, None)
                return 1
            return 0

    class _FakeRedis:
        def __init__(self) -> None:
            self.conn = _FakeRedisConn()

        def connection(self):
            return self.conn

    # 1) Own owner lease key distinct from perp OWNER_KEY; blocks second copy
    redis = _FakeRedis()
    now_mono = [100.0]

    async def _fast_sleep(sec: float) -> None:
        now_mono[0] += sec

    assert SPOT_OWNER_KEY != OWNER_KEY
    lease1 = BinanceSpotOwner(redis, clock=lambda: now_mono[0], sleep=_fast_sleep)
    lease2 = BinanceSpotOwner(redis, clock=lambda: now_mono[0], sleep=_fast_sleep)
    assert isinstance(lease1, CollectorLease)
    assert lease1.key == SPOT_OWNER_KEY
    lease2.identity = {**lease2.identity, "pid": lease1.identity["pid"] + 1}
    lease2.value = json.dumps(lease2.identity)

    assert await lease1.acquire_or_wait() is True
    assert lease1.holds_lease() is True
    await lease2.refresh(reacquire=True)
    assert lease2.owner is False
    assert lease2.holder == lease1.identity

    # Stolen lease causes lease1.run() to fail loudly
    redis.conn.store[SPOT_OWNER_KEY] = lease2.value
    with pytest.raises(RuntimeError, match="lease lost"):
        await lease1.run(renew_seconds=0.01)
    redis.conn.store.pop(SPOT_OWNER_KEY, None)

    # 2) Startup uses DB VALID pairs IMMEDIATELY (mapping does not block live WS!)
    class _FakeWriter:
        def __init__(self, *, fail_on_write: bool = False) -> None:
            self.rows: list[Any] = []
            self.last_minute: datetime | None = None
            self.last_error_at: datetime | None = None
            self._fail_on_write = fail_on_write
            self._stop = asyncio.Event()
            self.worker: asyncio.Task[Any] | None = None

        @property
        def stats(self) -> BackendStats:
            return BackendStats(
                qsize=0,
                written=len(self.rows),
                batches=1 if self.rows else 0,
                dropped_overflow=0,
                dropped_failed=0,
                conflicts=0,
                retries=0,
                last_error=None,
                last_write_ts=None,
            )

        def start_writer(self, tg, name, owner=None, shared=False):
            self.worker = tg.create_task(self._stop.wait(), name=name)
            return self.worker

        def release_owner(self) -> bool:
            return True

        async def signal(self) -> None:
            self._stop.set()

        async def write(self, row: Any) -> None:
            if self._fail_on_write:
                raise RuntimeError("spot writer boom")
            self.rows.append(row)
            self.last_minute = row.time

    spot_db_pairs: list[dict[str, Any]] = [
        {
            "perp_symbol": "BTC-USDT-SWAP",
            "spot_symbol": "BTCUSDT",
            "multiplier": 1,
            "source": "constituents",
            "status": "VALID",
            "first_kline_at": T0 - timedelta(days=30),
            "delisted_at": None,
        }
    ]

    class _FakePool:
        @asynccontextmanager
        async def acquire(self):
            class _Conn:
                async def fetch(self, sql: str, *args: Any):
                    if "FROM public.bn_spot_pairs" in sql:
                        return list(spot_db_pairs)
                    return []

                async def fetchval(self, sql: str, *args: Any):
                    return None

                async def execute(self, sql: str, *args: Any):
                    return "OK"

            yield _Conn()

    mapping_started = asyncio.Event()
    mapping_release = asyncio.Event()

    async def _gated_mapping(*args: Any, **kwargs: Any):
        mapping_started.set()
        await mapping_release.wait()
        spot_db_pairs.append(
            {
                "perp_symbol": "RESOLV-USDT-SWAP",
                "spot_symbol": "RESOLVUSDT",
                "multiplier": 1,
                "source": "exact",
                "status": "VALID",
                "first_kline_at": T0 - timedelta(days=10),
                "delisted_at": None,
            }
        )
        return SimpleNamespace(newly_validated=1, newly_delisted=0, newly_rejected=0)

    pool = _FakePool()
    spot_writer = _FakeWriter()
    spot_live = SimpleNamespace(used_weight_1m=18, latched_until=0.0)
    spot_bf = SimpleNamespace(used_weight_1m=18, latched_until=0.0)
    fut_client = SimpleNamespace(used_weight_1m=40, latched_until=0.0)

    spot_collector = SpotCollector(
        pool,
        fut_client,
        spot_live,
        spot_bf,
        spot_writer=spot_writer,
        mapping_fn=_gated_mapping,
        wall_clock=lambda: T0,
    )
    settings = Settings(_env_file=None)
    runner = SpotServiceRunner(settings, redis, spot_collector, wall_clock=lambda: T0)
    stop_event = asyncio.Event()

    async def _drive() -> None:
        await asyncio.wait_for(mapping_started.wait(), timeout=2.0)
        # Live WS MUST already be started for DB VALID pair while mapping is blocked!
        assert len(created_spot_handlers) == 1
        assert spot_collector.feed_manager._symbols == {"BTCUSDT"}
        assert runner.lease.owner is True

        # Release mapping -> replace_universe adds RESOLVUSDT cleanly
        mapping_release.set()
        for _ in range(100):
            if len(created_spot_handlers) >= 2 and created_spot_handlers[0].stopped:
                break
            await asyncio.sleep(0.02)
        assert len(created_spot_handlers) == 2
        assert created_spot_handlers[0].stopped is True
        assert spot_collector.feed_manager._symbols == {"BTCUSDT", "RESOLVUSDT"}

        # Callback exception is trapped without crashing runner
        spot_writer._fail_on_write = True
        wrapped_cb = spot_collector.feed_manager._wrap(spot_collector.on_spot_kline)
        await wrapped_cb(_ws_candle("BTCUSDT", T0), T0.timestamp())
        assert "spot writer boom" in (spot_collector.feed_manager.last_error or "")

        # Status published to own Redis key binance:spot:status
        published = await runner.publish_status_once()
        raw_cached = redis.conn.store.get(SPOT_STATUS_KEY)
        assert raw_cached is not None
        assert redis.conn.ttls[SPOT_STATUS_KEY] == SPOT_STATUS_TTL
        cached = json.loads(raw_cached)
        assert cached["owner"] is True
        assert cached["pairs"]["VALID"] == 2
        assert cached["used_weight_1m"] == 18
        assert "spot writer boom" in (cached["last_error"] or "")
        summary = runner.build_status_summary(published)
        assert summary["connections"] == "1/1"
        assert summary["pairs"]["VALID"] == 2
        stop_event.set()

    await asyncio.gather(runner.run(stop_event), _drive())
    await runner.lease.close()


async def test_spot_constituents_budget_weight_skip_and_7day_daily_recheck():
    """Constituents <=60/min, skips when futures weight > 1200, daily 7d recheck."""
    assert DEFAULT_CONSTITUENTS_DELAY_SECONDS >= 1.0
    assert DEFAULT_FUTURES_WEIGHT_CAP == 1200
    assert DEFAULT_RECHECK_DAYS == 7
    assert Settings(_env_file=None).binance_spot_constituents_delay_seconds >= 1.0
    assert Settings(_env_file=None).binance_spot_futures_weight_cap == 1200

    now_utc = datetime(2026, 12, 28, 4, 0, tzinfo=UTC)
    base_1h = now_utc - timedelta(hours=36)

    perps = [
        {"symbol": "RECENT-USDT-SWAP", "binance_symbol": "RECENTUSDT"},
        {"symbol": "OLDREJ-USDT-SWAP", "binance_symbol": "OLDREJUSDT"},
        {"symbol": "NEW1-USDT-SWAP", "binance_symbol": "NEW1USDT"},
        {"symbol": "NEW2-USDT-SWAP", "binance_symbol": "NEW2USDT"},
    ]
    existing_pairs = [
        {
            "perp_symbol": "RECENT-USDT-SWAP",
            "spot_symbol": "RECENTUSDT",
            "multiplier": 1,
            "source": "exact",
            "status": "REJECTED",
            "first_kline_at": None,
            "delisted_at": None,
            "validated_at": now_utc - timedelta(days=3),  # < 7 days -> skip!
            "last_check": None,
            "updated_at": now_utc - timedelta(days=3),
        },
        {
            "perp_symbol": "OLDREJ-USDT-SWAP",
            "spot_symbol": "OLDREJUSDT",
            "multiplier": 1,
            "source": "exact",
            "status": "REJECTED",
            "first_kline_at": None,
            "delisted_at": None,
            "validated_at": now_utc - timedelta(days=8),  # >= 7 days -> recheck!
            "last_check": None,
            "updated_at": now_utc - timedelta(days=8),
        },
    ]

    class _MemPool:
        def __init__(self) -> None:
            self.rows = list(existing_pairs)

        @asynccontextmanager
        async def acquire(self):
            pool = self

            class _Conn:
                async def fetch(self, sql: str, *args: Any):
                    if "FROM public.bn_symbols" in sql:
                        return list(perps)
                    if "FROM public.bn_spot_pairs" in sql:
                        return list(pool.rows)
                    return []

                async def execute(self, sql: str, *args: Any):
                    return "OK"

            yield _Conn()

    ex_info = {
        "symbols": [
            _spot_entry("RECENTUSDT", "RECENT"),
            _spot_entry("OLDREJUSDT", "OLDREJ"),
            _spot_entry("NEW1USDT", "NEW1"),
            _spot_entry("NEW2USDT", "NEW2"),
        ]
    }

    # Case A: futures weight exceeds 1200 after 1st constituents call -> stops!
    const_seen_a: list[str] = []
    fut_klines_a: list[str] = []
    sleeps_a: list[float] = []

    class _WeightSpikeFutures:
        latched_until = 0.0

        def __init__(self) -> None:
            self.used_weight_1m = 900

        def current_minute_weight(self, now: datetime | None = None) -> int:
            return self.used_weight_1m

        async def constituents(self, symbol: str) -> Any:
            const_seen_a.append(symbol)
            # Simulate header reading 1250 (> 1200 cap) from response!
            self.used_weight_1m = 1250
            return {"symbol": symbol, "constituents": []}

        async def klines(self, symbol: str, interval: str = "1h", **kw: Any):
            fut_klines_a.append(symbol)
            return [
                _make_1h_kline(base_1h + timedelta(hours=i), "2.0") for i in range(30)
            ]

    class _SpotStub:
        latched_until = 0.0
        used_weight_1m = 20

        async def exchange_info(self) -> Any:
            return ex_info

        async def klines(self, symbol: str, interval: str = "1h", **kw: Any):
            if interval == "1m":
                return [_make_1m_kline(base_1h, "2.0")]
            return [
                _make_1h_kline(base_1h + timedelta(hours=i), "2.0") for i in range(30)
            ]

    async def _rec_sleep_a(sec: float) -> None:
        sleeps_a.append(sec)

    res_a = await refresh_spot_pairs(
        _MemPool(),
        _WeightSpikeFutures(),
        _SpotStub(),
        now=now_utc,
        daily=True,
        constituents_delay_seconds=1.0,
        futures_weight_cap=1200,
        recheck_days=7,
        sleep=_rec_sleep_a,
    )
    assert res_a.skipped_recent_rejected == 1  # RECENT skipped (< 7d old)
    assert res_a.constituents_stopped_weight is True
    assert res_a.constituents_calls == 1
    assert const_seen_a == ["OLDREJUSDT"]  # stopped before NEW1/NEW2!
    assert fut_klines_a == []  # did NOT call futures klines once > 1200!

    # Case B: weight stays <= 1200 -> checks OLDREJ + NEW1 + NEW2 with >=1s pacing,
    # still skips RECENT (< 7d old)!
    const_seen_b: list[str] = []
    sleeps_b: list[float] = []

    class _LowWeightFutures:
        latched_until = 0.0
        used_weight_1m = 400

        def current_minute_weight(self, now: datetime | None = None) -> int:
            return self.used_weight_1m

        async def constituents(self, symbol: str) -> Any:
            const_seen_b.append(symbol)
            return {"symbol": symbol, "constituents": []}

        async def klines(self, symbol: str, interval: str = "1h", **kw: Any):
            return [
                _make_1h_kline(base_1h + timedelta(hours=i), "2.0") for i in range(30)
            ]

    async def _rec_sleep_b(sec: float) -> None:
        sleeps_b.append(sec)

    res_b = await refresh_spot_pairs(
        _MemPool(),
        _LowWeightFutures(),
        _SpotStub(),
        now=now_utc,
        daily=True,
        constituents_delay_seconds=1.0,
        futures_weight_cap=1200,
        recheck_days=7,
        sleep=_rec_sleep_b,
    )
    assert res_b.skipped_recent_rejected == 1
    assert res_b.constituents_stopped_weight is False
    assert const_seen_b == ["OLDREJUSDT", "NEW1USDT", "NEW2USDT"]
    assert "RECENTUSDT" not in const_seen_b
    assert sleeps_b == [1.0, 1.0]  # 1s spacing between 3 calls (<= 60 req/min)
