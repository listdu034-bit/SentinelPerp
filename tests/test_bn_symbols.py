"""Unit tests for Step S1 Binance symbol discovery (all transports mocked)."""

from __future__ import annotations

import asyncio
import io
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import asyncpg
import ccxt.async_support as ccxt
import pytest
from pydantic import ValidationError

from backend.binance import symbols_cli
from backend.binance.discovery import BN_SYMBOLS_LOCK, PartialCatalogError, refresh
from backend.binance.rest import (
    BinanceRestClient,
    RateLimited,
    make_rest_clients,
)
from backend.binance.symbols import (
    REVIEWED_NON_ASCII_BASES,
    REVIEWED_OKX_ALIASES,
    OkxMatch,
    assign_tiers,
    canonical_id,
    eligible,
    is_excluded,
    okx_match,
    resolve_canonical_ids,
)
from backend.config.settings import Settings
from tests.bn_http_fake import (
    FakeHttpResponse,
    FakeHttpSession,
    json_response,
    route_session,
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
T0 = datetime(2026, 12, 21, 5, 0, tzinfo=timezone.utc)


def _bn_info(
    symbol: str,
    base: str | None = None,
    *,
    contract_type: str = "PERPETUAL",
    quote: str = "USDT",
    margin: str = "USDT",
    underlying: str = "COIN",
    status: str = "TRADING",
    onboard: int = 1700000000000,
) -> dict:
    if base is None:
        base = symbol.removesuffix(quote)
    return {
        "symbol": symbol,
        "baseAsset": base,
        "quoteAsset": quote,
        "marginAsset": margin,
        "contractType": contract_type,
        "underlyingType": underlying,
        "status": status,
        "onboardDate": onboard,
        "filters": [
            {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
            {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
            {"filterType": "MIN_NOTIONAL", "notional": "5"},
        ],
    }


def _okx_inst(
    base: str,
    *,
    state: str = "live",
    ct_type: str = "linear",
    settle: str = "USDT",
    category: str = "1",
) -> dict:
    return {
        "instId": f"{base}-USDT-SWAP",
        "state": state,
        "ctType": ct_type,
        "settleCcy": settle,
        "instCategory": category,
    }


def test_settings_binance_defaults_and_tier_validation():
    cfg = Settings(_env_file=None)
    assert cfg.binance_rest_url == "https://fapi.binance.com"
    assert cfg.binance_ratio_fast_limit == 350
    assert cfg.binance_ratio_fast_hard_cap == 400

    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            binance_ratio_fast_limit=400,
            binance_ratio_fast_hard_cap=350,
        )


def test_eligibility_filters_and_exclusions():
    assert eligible(_bn_info("BTCUSDT")) is True
    assert eligible(_bn_info("1000PEPEUSDT")) is True
    assert eligible(_bn_info("币安人生USDT", "币安人生")) is True

    # Non-PERPETUAL / TRADIFI / quarterly
    assert eligible(_bn_info("TSLAUSDT", contract_type="TRADIFI_PERPETUAL")) is False
    assert (
        eligible(_bn_info("BTCUSDT_260626", contract_type="CURRENT_QUARTER")) is False
    )
    assert eligible(_bn_info("BTCUSDT_260925", contract_type="NEXT_QUARTER")) is False

    # USDC-quoted or non-USDT margin
    assert eligible(_bn_info("BTCUSDC", "BTC", quote="USDC", margin="USDC")) is False
    assert eligible(_bn_info("BTCUSDT", "BTC", quote="USDT", margin="USDC")) is False

    # INDEX underlying
    assert eligible(_bn_info("BTCDOMUSDT", underlying="INDEX")) is False

    # Non-TRADING statuses
    assert eligible(_bn_info("RAYUSDT", status="SETTLING")) is False
    assert eligible(_bn_info("NEWUSDT", status="PENDING_TRADING")) is False
    assert eligible(_bn_info("OLDUSDT", status="CLOSE")) is False

    # Excluded stablecoin and gold symbols
    for sym in ("USDCUSDT", "XAUTUSDT", "PAXGUSDT"):
        info = _bn_info(sym)
        assert eligible(info) is False
        assert is_excluded(info) is True
    assert is_excluded(_bn_info("BTCUSDT")) is False


def test_canonical_ids_ascii_chinese_unknown_stability_and_collision():
    assert canonical_id("BTC") == "BTC-USDT-SWAP"
    assert canonical_id("1000PEPE") == "1000PEPE-USDT-SWAP"
    assert canonical_id("1INCH") == "1INCH-USDT-SWAP"
    assert canonical_id("1MBABYDOGE") == "1MBABYDOGE-USDT-SWAP"

    expected_chinese = {
        "币安人生": "BIANRENSHENG-USDT-SWAP",
        "我踏马来了": "WOTAMALAILE-USDT-SWAP",
        "龙虾": "LONGXIA-USDT-SWAP",
        "牛来": "NIULAI-USDT-SWAP",
        "哈基米": "HAJIMI-USDT-SWAP",
    }
    assert set(REVIEWED_NON_ASCII_BASES) == set(expected_chinese)
    for base, expected in expected_chinese.items():
        assert canonical_id(base) == expected

    # Unknown Chinese base -> deterministic U + uppercase hex of code points
    unknown = canonical_id("测试币")
    assert unknown == "U6D4B8BD55E01-USDT-SWAP"
    assert canonical_id("测试币") == unknown

    # Stored ID never changes even if reviewed mapping were different
    stored = {"币安人生USDT": "CUSTOMOLD-USDT-SWAP"}
    resolved, collisions = resolve_canonical_ids(
        [_bn_info("币安人生USDT", "币安人生"), _bn_info("BTCUSDT")],
        existing_by_binance=stored,
    )
    assert resolved["币安人生USDT"] == "CUSTOMOLD-USDT-SWAP"
    assert resolved["BTCUSDT"] == "BTC-USDT-SWAP"
    assert collisions == []

    # Collision: two Binance symbols resolving to the same ID -> refuse newer one
    older = _bn_info("LONGXIAUSDT", "LONGXIA", onboard=1700000000000)
    newer = _bn_info("龙虾USDT", "龙虾", onboard=1750000000000)
    other = _bn_info("ETHUSDT", "ETH", onboard=1760000000000)
    resolved, collisions = resolve_canonical_ids([newer, older, other])
    assert resolved == {
        "LONGXIAUSDT": "LONGXIA-USDT-SWAP",
        "ETHUSDT": "ETH-USDT-SWAP",
    }
    assert "龙虾USDT" not in resolved
    assert len(collisions) == 1
    assert collisions[0]["owner"] == "LONGXIAUSDT"
    assert collisions[0]["refused"] == "龙虾USDT"

    # Stored inactive symbol also blocks a new colliding Binance symbol
    resolved2, collisions2 = resolve_canonical_ids(
        [_bn_info("NEWLONGXIAUSDT", "LONGXIA", onboard=1600000000000)],
        existing_by_binance={"OLDLONGXIAUSDT": "LONGXIA-USDT-SWAP"},
    )
    assert resolved2 == {}
    assert len(collisions2) == 1
    assert collisions2[0]["owner"] == "OLDLONGXIAUSDT"


def test_okx_match_multipliers_aliases_price_gate_and_exact_priority():
    bn_entries = [
        _bn_info("BTCUSDT"),
        _bn_info("1000PEPEUSDT"),
        _bn_info("1000000MOGUSDT"),
        _bn_info("1MBABYDOGEUSDT"),
        _bn_info("1INCHUSDT"),
        _bn_info("10000COQUSDT"),
        # All 6 reviewed aliases (Binance base -> OKX base)
        _bn_info("AIGENSYNUSDT"),
        _bn_info("DATAIPUSDT"),
        _bn_info("LUNA2USDT"),
        _bn_info("PHAROSUSDT"),
        _bn_info("QNTUSDT"),
        _bn_info("RAYSOLUSDT"),
        # Price-mismatch candidate (>3%) and exact-3% boundary candidate
        _bn_info("BADPXUSDT"),
        _bn_info("EDGE3USDT"),
        # Exact vs multiplier competition on OKX DOGE-USDT-SWAP
        _bn_info("DOGEUSDT"),
        _bn_info("1000DOGEUSDT"),
    ]
    okx_insts = [
        _okx_inst("BTC"),
        _okx_inst("PEPE"),
        _okx_inst("MOG"),
        _okx_inst("BABYDOGE"),
        _okx_inst("INCH"),  # Must NOT match 1INCHUSDT
        _okx_inst("0COQ"),  # Must NOT match 10000COQUSDT
        _okx_inst("AI"),
        _okx_inst("DATA"),
        _okx_inst("LUNA"),
        _okx_inst("PROS"),
        _okx_inst("QUANT"),
        _okx_inst("RAY"),
        _okx_inst("BADPX"),
        _okx_inst("EDGE3"),
        _okx_inst("DOGE"),
        # Ineligible OKX contracts must be ignored
        _okx_inst("SUSP", state="suspend"),
        _okx_inst("INV", ct_type="inverse"),
        _okx_inst("USDCSET", settle="USDC"),
        _okx_inst("NONCRYPTO", category="2"),
    ]
    bn_entries.extend(
        [
            _bn_info("SUSPUSDT"),
            _bn_info("INVUSDT"),
            _bn_info("USDCSETUSDT"),
            _bn_info("NONCRYPTOUSDT"),
        ]
    )
    okx_tickers = [
        {"instId": "BTC-USDT-SWAP", "last": "100000"},
        {"instId": "PEPE-USDT-SWAP", "last": "0.000010"},
        {"instId": "MOG-USDT-SWAP", "last": "0.000002"},
        {"instId": "BABYDOGE-USDT-SWAP", "last": "0.000003"},
        {"instId": "INCH-USDT-SWAP", "last": "0.50"},
        {"instId": "0COQ-USDT-SWAP", "last": "0.01"},
        {"instId": "AI-USDT-SWAP", "last": "1.00"},
        {"instId": "DATA-USDT-SWAP", "last": "2.00"},
        {"instId": "LUNA-USDT-SWAP", "last": "0.50"},
        {"instId": "PROS-USDT-SWAP", "last": "0.40"},
        {"instId": "QUANT-USDT-SWAP", "last": "80.00"},
        {"instId": "RAY-USDT-SWAP", "last": "3.00"},
        {"instId": "BADPX-USDT-SWAP", "last": "10.00"},
        {"instId": "EDGE3-USDT-SWAP", "last": "100.00"},
        {"instId": "DOGE-USDT-SWAP", "last": "0.20"},
        {"instId": "SUSP-USDT-SWAP", "last": "1.00"},
        {"instId": "INV-USDT-SWAP", "last": "1.00"},
        {"instId": "USDCSET-USDT-SWAP", "last": "1.00"},
        {"instId": "NONCRYPTO-USDT-SWAP", "last": "1.00"},
    ]
    bn_marks = {
        "BTCUSDT": Decimal("100050"),
        "1000PEPEUSDT": Decimal("0.01001"),
        "1000000MOGUSDT": Decimal("2.00"),
        "1MBABYDOGEUSDT": Decimal("3.01"),
        "1INCHUSDT": Decimal("0.50"),
        "10000COQUSDT": Decimal("10.00"),
        "AIGENSYNUSDT": Decimal("1.005"),
        "DATAIPUSDT": Decimal("1.99"),
        "LUNA2USDT": Decimal("0.505"),
        "PHAROSUSDT": Decimal("0.40"),
        "QNTUSDT": Decimal("80.10"),
        "RAYSOLUSDT": Decimal("2.99"),
        "BADPXUSDT": Decimal("10.31"),  # +3.1% -> rejected
        "EDGE3USDT": Decimal("103.00"),  # exact +3.0% -> accepted
        "DOGEUSDT": Decimal("0.201"),  # exact match (+50bps)
        "1000DOGEUSDT": Decimal("200.00"),  # multiplier match (0bps), must lose
        "SUSPUSDT": Decimal("1.00"),
        "INVUSDT": Decimal("1.00"),
        "USDCSETUSDT": Decimal("1.00"),
        "NONCRYPTOUSDT": Decimal("1.00"),
    }

    matches, failures = okx_match(bn_entries, okx_insts, okx_tickers, bn_marks)

    assert matches["BTCUSDT"].okx_symbol == "BTC-USDT-SWAP"
    assert matches["BTCUSDT"].okx_price_mult == 1
    assert matches["BTCUSDT"].okx_price_diff_bps == pytest.approx(5.0)

    assert matches["1000PEPEUSDT"].okx_symbol == "PEPE-USDT-SWAP"
    assert matches["1000PEPEUSDT"].okx_price_mult == 1000
    assert matches["1000000MOGUSDT"].okx_symbol == "MOG-USDT-SWAP"
    assert matches["1000000MOGUSDT"].okx_price_mult == 1_000_000
    assert matches["1MBABYDOGEUSDT"].okx_symbol == "BABYDOGE-USDT-SWAP"
    assert matches["1MBABYDOGEUSDT"].okx_price_mult == 1_000_000

    # 1INCH and 10000COQ must NOT strip prefixes
    assert matches["1INCHUSDT"].okx_symbol is None
    assert matches["10000COQUSDT"].okx_symbol is None

    # All 6 reviewed aliases matched
    assert len(REVIEWED_OKX_ALIASES) == 6
    for bn_base, okx_base in REVIEWED_OKX_ALIASES.items():
        m = matches[f"{bn_base}USDT"]
        assert m.okx_symbol == f"{okx_base}-USDT-SWAP"
        assert m.okx_price_mult == 1

    # >3% rejected, exact 3% accepted
    assert matches["BADPXUSDT"].okx_symbol is None
    assert matches["EDGE3USDT"].okx_symbol == "EDGE3-USDT-SWAP"
    assert matches["EDGE3USDT"].okx_price_diff_bps == pytest.approx(300.0)
    assert len(failures) == 1
    assert failures[0].binance_symbol == "BADPXUSDT"
    assert failures[0].okx_symbol == "BADPX-USDT-SWAP"

    # Exact wins over multiplier even when multiplier has closer price
    assert matches["DOGEUSDT"].okx_symbol == "DOGE-USDT-SWAP"
    assert matches["DOGEUSDT"].okx_price_mult == 1
    assert matches["1000DOGEUSDT"].okx_symbol is None

    # Ineligible OKX instruments ignored
    for sym in ("SUSPUSDT", "INVUSDT", "USDCSETUSDT", "NONCRYPTOUSDT"):
        assert matches[sym].okx_symbol is None

    # Every matched OKX symbol is unique (1-to-1)
    used_okx = [m.okx_symbol for m in matches.values() if m.okx_symbol is not None]
    assert len(used_okx) == len(set(used_okx))


def test_okx_match_hysteresis_stored_vs_new_missing_price_and_no_replace():
    bn_entries = [
        _bn_info("STORED5USDT"),  # stored, 5% diff -> kept (<=10%)
        _bn_info("NEW5USDT"),  # new, 5% diff -> rejected (>3%)
        _bn_info("STORED11USDT"),  # stored, 11% diff -> dropped (>10%)
        _bn_info("STOREDDEADUSDT"),  # stored, OKX no longer live -> dropped
        _bn_info("STOREDNOPXUSDT"),  # stored, missing Binance mark -> kept
        _bn_info("STOREDNOOKXUSDT"),  # stored, missing OKX ticker -> kept
        # Stored multiplier mapping vs fresh exact name claiming same OKX symbol
        _bn_info("1000SHIBUSDT"),
        _bn_info("SHIBUSDT"),
    ]
    okx_insts = [
        _okx_inst("STORED5"),
        _okx_inst("NEW5"),
        _okx_inst("STORED11"),
        _okx_inst("STOREDDEAD", state="suspend"),
        _okx_inst("STOREDNOPX"),
        _okx_inst("STOREDNOOKX"),
        _okx_inst("SHIB"),
    ]
    okx_tickers = [
        {"instId": "STORED5-USDT-SWAP", "last": "100.0"},
        {"instId": "NEW5-USDT-SWAP", "last": "100.0"},
        {"instId": "STORED11-USDT-SWAP", "last": "100.0"},
        {"instId": "STOREDDEAD-USDT-SWAP", "last": "100.0"},
        {"instId": "STOREDNOPX-USDT-SWAP", "last": "50.0"},
        # STOREDNOOKX intentionally absent from tickers
        {"instId": "SHIB-USDT-SWAP", "last": "0.00002"},
    ]
    bn_marks = {
        "STORED5USDT": Decimal("105.0"),  # +5%
        "NEW5USDT": Decimal("105.0"),  # +5%
        "STORED11USDT": Decimal("111.0"),  # +11%
        "STOREDDEADUSDT": Decimal("100.0"),
        # STOREDNOPXUSDT intentionally absent from marks
        "STOREDNOOKXUSDT": Decimal("50.0"),
        "1000SHIBUSDT": Decimal("0.0205"),  # +2.5% (stored mult=1000)
        "SHIBUSDT": Decimal("0.00002"),  # 0% fresh exact match
    }
    stored = {
        "STORED5USDT": OkxMatch("STORED5-USDT-SWAP", 1, 10.0),
        "STORED11USDT": OkxMatch("STORED11-USDT-SWAP", 1, 10.0),
        "STOREDDEADUSDT": OkxMatch("STOREDDEAD-USDT-SWAP", 1, 10.0),
        "STOREDNOPXUSDT": OkxMatch("STOREDNOPX-USDT-SWAP", 1, 12.5),
        "STOREDNOOKXUSDT": OkxMatch("STOREDNOOKX-USDT-SWAP", 1, -7.5),
        "1000SHIBUSDT": OkxMatch("SHIB-USDT-SWAP", 1000, 15.0),
    }

    matches, failures = okx_match(
        bn_entries, okx_insts, okx_tickers, bn_marks, stored_mappings=stored
    )

    # 5% diff: kept for stored, rejected for new
    assert matches["STORED5USDT"].okx_symbol == "STORED5-USDT-SWAP"
    assert matches["STORED5USDT"].okx_price_diff_bps == pytest.approx(500.0)
    assert matches["STORED5USDT"].checked is True
    assert matches["NEW5USDT"].okx_symbol is None

    # 11% diff on stored -> dropped
    assert matches["STORED11USDT"].okx_symbol is None
    assert any(
        f.binance_symbol == "STORED11USDT" and f.reason == "stored_price_diff_gt_10pct"
        for f in failures
    )

    # Non-live OKX contract -> dropped
    assert matches["STOREDDEADUSDT"].okx_symbol is None

    # Missing price on either side -> stored mapping preserved with checked=False
    assert matches["STOREDNOPXUSDT"].okx_symbol == "STOREDNOPX-USDT-SWAP"
    assert matches["STOREDNOPXUSDT"].okx_price_diff_bps == pytest.approx(12.5)
    assert matches["STOREDNOPXUSDT"].checked is False
    assert matches["STOREDNOOKXUSDT"].okx_symbol == "STOREDNOOKX-USDT-SWAP"
    assert matches["STOREDNOOKXUSDT"].okx_price_diff_bps == pytest.approx(-7.5)
    assert matches["STOREDNOOKXUSDT"].checked is False

    # Fresh exact match must NEVER replace a still-valid stored mapping
    assert matches["1000SHIBUSDT"].okx_symbol == "SHIB-USDT-SWAP"
    assert matches["1000SHIBUSDT"].okx_price_mult == 1000
    assert matches["SHIBUSDT"].okx_symbol is None


def test_assign_tiers_daily_promotion_hard_cap_and_ties():
    # Ties broken by symbol ascending
    vols = {
        "C-USDT-SWAP": Decimal("100"),
        "A-USDT-SWAP": Decimal("100"),
        "B-USDT-SWAP": Decimal("100"),
        "D-USDT-SWAP": Decimal("50"),
    }
    daily = assign_tiers(vols, {}, daily=True, limit=2, hard_cap=3)
    assert daily == {
        "A-USDT-SWAP": "fast",
        "B-USDT-SWAP": "fast",
        "C-USDT-SWAP": "slow",
        "D-USDT-SWAP": "slow",
    }

    # Intraday: promote slow coin entering top limit, never demote existing fast
    vols_up = {
        "A-USDT-SWAP": Decimal("10"),
        "B-USDT-SWAP": Decimal("20"),
        "C-USDT-SWAP": Decimal("500"),
        "D-USDT-SWAP": Decimal("400"),
        "E-USDT-SWAP": Decimal("300"),
    }
    intraday = assign_tiers(vols_up, daily, daily=False, limit=3, hard_cap=4)
    # A and B stay fast (never demoted); C (500) and D (400) promoted up to cap=4;
    # E (300) cannot be promoted because hard_cap=4 is reached.
    assert intraday == {
        "A-USDT-SWAP": "fast",
        "B-USDT-SWAP": "fast",
        "C-USDT-SWAP": "fast",
        "D-USDT-SWAP": "fast",
        "E-USDT-SWAP": "slow",
    }

    # Next daily run resets back to exact top limit=3 (demoting A and B)
    daily2 = assign_tiers(vols_up, intraday, daily=True, limit=3, hard_cap=4)
    assert daily2 == {
        "C-USDT-SWAP": "fast",
        "D-USDT-SWAP": "fast",
        "E-USDT-SWAP": "fast",
        "A-USDT-SWAP": "slow",
        "B-USDT-SWAP": "slow",
    }

    # Deterministic regardless of input order and handles None volumes
    rev = dict(reversed(list(vols_up.items())))
    rev["Z-USDT-SWAP"] = None
    expected_det = assign_tiers(
        {**vols_up, "Z-USDT-SWAP": None}, intraday, daily=False, limit=3, hard_cap=4
    )
    assert assign_tiers(rev, intraday, daily=False, limit=3, hard_cap=4) == expected_det


async def test_rest_client_ccxt_hook_latch_throttle_retry_html_and_chinese():
    now = [1000.0]
    calls: list[str] = []
    outcomes: list[object] = []

    async def handler(method, url, kwargs):
        calls.append(url)
        nxt = outcomes.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt

    client = BinanceRestClient(
        "https://fapi.binance.com",
        session=FakeHttpSession(handler),
        rate_limit_ms=1,
        max_retries_on_failure=2,
        retry_delay_ms=1,
        clock=lambda: now[0],
    )
    assert client.exchange.enableRateLimit is True
    assert client.exchange.options["maxRetriesOnFailure"] == 2
    assert not issubclass(RateLimited, ccxt.BaseError)

    try:
        # 1) Normal 200 reads X-MBX-USED-WEIGHT-1M & encodes Chinese param via ccxt
        outcomes.append(
            json_response(
                200,
                {"symbol": "币安人生USDT"},
                headers={"x-mbx-used-weight-1m": "42"},
            )
        )
        data = await client.ticker_24hr("币安人生USDT")
        assert data == {"symbol": "币安人生USDT"}
        assert client.used_weight_1m == 42
        assert "%E5%B8%81%E5%AE%89%E4%BA%BA%E7%94%9FUSDT" in calls[-1]

        # 2) Timeout with limit=418 and limit=403 in URL => ccxt retries, NO latch!
        outcomes.append(asyncio.TimeoutError())
        outcomes.append(json_response(200, [], headers={"X-MBX-USED-WEIGHT-1M": "45"}))
        res_418 = await client.klines("BTCUSDT", limit=418)
        assert res_418 == []
        assert "limit=418" in calls[-1]
        assert client.latched_until == 0.0

        outcomes.append(asyncio.TimeoutError())
        outcomes.append(json_response(200, [], headers={"X-MBX-USED-WEIGHT-1M": "47"}))
        res_403 = await client.klines("BTCUSDT", limit=403)
        assert res_403 == []
        assert "limit=403" in calls[-1]
        assert client.latched_until == 0.0

        # 3) 429 with and without Retry-After (ccxt must NOT retry RateLimited)
        before_429 = len(calls)
        outcomes.append(
            json_response(
                429,
                {"code": -1003, "msg": "Too many requests"},
                headers={"Retry-After": "30", "X-MBX-USED-WEIGHT-1M": "2401"},
                reason="Too Many Requests",
            )
        )
        with pytest.raises(RateLimited) as exc429:
            await client.exchange_info()
        assert len(calls) == before_429 + 1
        assert exc429.value.status == 429
        assert exc429.value.retry_after == 30.0
        assert exc429.value.latched is False
        assert client.used_weight_1m == 2401

        call_count_before = len(calls)
        now[0] += 10.0
        with pytest.raises(RateLimited) as latched:
            await client.funding_info()
        assert latched.value.latched is True
        assert latched.value.retry_after == pytest.approx(20.0)
        assert len(calls) == call_count_before  # session NOT invoked

        # 429 without Retry-After defaults to 60s
        now[0] += 25.0
        outcomes.append(json_response(429, {"code": -1003}, reason="Too Many Requests"))
        with pytest.raises(RateLimited) as exc429_default:
            await client.funding_info()
        assert exc429_default.value.status == 429
        assert exc429_default.value.retry_after == 60.0

        # 4) 418 without Retry-After (>=120s) and with Retry-After
        now[0] += 65.0
        outcomes.append(json_response(418, {"code": -1003}, reason="I'm a teapot"))
        with pytest.raises(RateLimited) as exc418:
            await client.premium_index()
        assert exc418.value.status == 418
        assert exc418.value.retry_after >= 120.0
        assert exc418.value.latched is False

        now[0] += 119.0
        with pytest.raises(RateLimited) as still_latched:
            await client.exchange_info()
        assert still_latched.value.latched is True

        now[0] += 5.0
        outcomes.append(
            json_response(
                418,
                {"code": -1003},
                headers={"Retry-After": "180"},
                reason="I'm a teapot",
            )
        )
        with pytest.raises(RateLimited) as exc418_hdr:
            await client.premium_index()
        assert exc418_hdr.value.status == 418
        assert exc418_hdr.value.retry_after == 180.0

        # 5) 403 without Retry-After (60s) and with Retry-After
        now[0] += 185.0
        outcomes.append(json_response(403, {"code": 0}, reason="Forbidden"))
        with pytest.raises(RateLimited) as exc403:
            await client.exchange_info()
        assert exc403.value.status == 403
        assert exc403.value.retry_after == 60.0
        assert exc403.value.latched is False

        now[0] += 65.0
        outcomes.append(
            json_response(
                403, {"code": 0}, headers={"Retry-After": "90"}, reason="Forbidden"
            )
        )
        with pytest.raises(RateLimited) as exc403_hdr:
            await client.exchange_info()
        assert exc403_hdr.value.status == 403
        assert exc403_hdr.value.retry_after == 90.0

        # 6) Non-finite Retry-After (inf, -inf, nan) falls back to default, never inf
        for bad_ra in ("inf", "-inf", "nan"):
            now[0] += 100.0
            outcomes.append(
                json_response(
                    429,
                    {"code": -1003},
                    headers={"Retry-After": bad_ra},
                    reason="Too Many Requests",
                )
            )
            with pytest.raises(RateLimited) as exc_bad_ra:
                await client.exchange_info()
            assert exc_bad_ra.value.retry_after == 60.0

        # 7) HTTP 200 with HTML body becomes ccxt.BadResponse (invalid JSON)
        now[0] += 65.0
        outcomes.append(
            FakeHttpResponse(200, "<html><body>WAF</body></html>", reason="OK")
        )
        with pytest.raises(ccxt.BadResponse, match="invalid JSON"):
            await client.exchange_info()

        # 8) HTTP 451 raises ccxt.BaseError directly (after maxRetriesOnFailure=2)
        for _ in range(3):
            outcomes.append(
                json_response(
                    451,
                    {"code": 0, "msg": "Service unavailable from US"},
                    reason="Unavailable For Legal Reasons",
                )
            )
        with pytest.raises(ccxt.BaseError):
            await client.exchange_info()
        assert outcomes == []

        # 9) Shared latch across live + backfill clients (backfill rateLimit=250ms)
        shared_outcomes = [
            json_response(
                429,
                {"code": -1003},
                headers={"Retry-After": "40", "X-MBX-USED-WEIGHT-1M": "2402"},
                reason="Too Many Requests",
            )
        ]

        async def shared_handler(method, url, kwargs):
            return shared_outcomes.pop(0)

        live, backfill, data, book = make_rest_clients(
            "https://fapi.binance.com",
            backfill_rate_limit_ms=250,
            data_rate_limit_ms=100,
            book_rate_limit_ms=5,
            session=FakeHttpSession(shared_handler),
            clock=lambda: now[0],
        )
        try:
            assert backfill.exchange.rateLimit == 250
            assert backfill.exchange.enableRateLimit is True
            assert data.exchange.rateLimit == 100
            assert book.exchange.rateLimit == 5
            assert live.latch is backfill.latch is data.latch is book.latch
            with pytest.raises(RateLimited) as live_429:
                await live.exchange_info()
            assert live_429.value.latched is False
            with pytest.raises(RateLimited) as bf_latched:
                await backfill.klines("BTCUSDT", limit=10)
            assert bf_latched.value.latched is True
            assert backfill.used_weight_1m == 2402
            with pytest.raises(RateLimited) as data_latched:
                await data.global_long_short_account_ratio("BTCUSDT")
            assert data_latched.value.latched is True
            with pytest.raises(RateLimited) as book_latched:
                await book.depth("BTCUSDT")
            assert book_latched.value.latched is True
        finally:
            await live.close()
            await backfill.close()
            await data.close()
            await book.close()

        # 10) Two concurrent calls: one 429 and one 200 => correct latch and weight
        gate = asyncio.Event()

        async def concurrent_handler(method, url, kwargs):
            if "fundingInfo" in url:
                await gate.wait()
                return json_response(
                    429,
                    {"code": -1003},
                    headers={"Retry-After": "45", "X-MBX-USED-WEIGHT-1M": "2405"},
                    reason="Too Many Requests",
                )
            gate.set()
            return json_response(
                200, {"symbols": []}, headers={"X-MBX-USED-WEIGHT-1M": "123"}
            )

        c_client = BinanceRestClient(
            session=FakeHttpSession(concurrent_handler),
            rate_limit_ms=1,
            clock=lambda: now[0],
        )
        try:
            res_ok, res_err = await asyncio.gather(
                c_client.exchange_info(),
                c_client.funding_info(),
                return_exceptions=True,
            )
            assert res_ok == {"symbols": []}
            assert isinstance(res_err, RateLimited)
            assert res_err.status == 429
            assert res_err.retry_after == 45.0
            assert c_client.used_weight_1m == 2405
            assert c_client.latched_until == now[0] + 45.0
        finally:
            await c_client.close()
    finally:
        await client.close()


def _make_mock_client(
    symbols: list[dict],
    *,
    funding: object = None,
    tickers: object = None,
    marks: object = None,
) -> BinanceRestClient:
    default_funding = [
        {
            "symbol": s["symbol"],
            "fundingIntervalHours": 8,
            "adjustedFundingRateCap": "0.02",
            "adjustedFundingRateFloor": "-0.02",
        }
        for s in symbols
    ]
    default_tickers = [
        {"symbol": s["symbol"], "quoteVolume": str(10000 - i)}
        for i, s in enumerate(symbols)
    ]
    default_marks = [{"symbol": s["symbol"], "markPrice": "10.0"} for s in symbols]
    payloads = {
        "/exchangeInfo": {"symbols": symbols},
        "/fundingInfo": default_funding if funding is None else funding,
        "/ticker/24hr": default_tickers if tickers is None else tickers,
        "/premiumIndex": default_marks if marks is None else marks,
    }

    return BinanceRestClient(
        "https://fapi.binance.com", session=route_session(payloads)
    )


async def test_discovery_partial_response_guard_and_okx_failure():
    class _GuardConn:
        def __init__(self, existing_rows):
            self.existing_rows = existing_rows
            self.writes = 0
            self.ops: list[tuple[str, tuple]] = []

        async def fetch(self, sql, *args):
            self.ops.append(("fetch", (sql, *args)))
            return list(self.existing_rows)

        async def execute(self, sql, *args):
            self.ops.append(("execute", (sql, *args)))
            if "pg_advisory_xact_lock" not in sql:
                self.writes += 1

        def transaction(self):
            class _Tx:
                async def __aenter__(self):
                    return None

                async def __aexit__(self, *args):
                    return None

            return _Tx()

    class _GuardPool:
        def __init__(self, conn):
            self.conn = conn

        def acquire(self):
            conn = self.conn

            class _Acq:
                async def __aenter__(self):
                    return conn

                async def __aexit__(self, *args):
                    return None

            return _Acq()

    # 1) Fewer than 300 active symbols -> abort, zero writes
    conn_few = _GuardConn([])
    few_symbols = [_bn_info(f"C{i:03d}USDT") for i in range(299)]
    with pytest.raises(PartialCatalogError):
        await refresh(
            _GuardPool(conn_few),
            _make_mock_client(few_symbols),
            None,
            now=T0,
        )
    assert conn_few.writes == 0

    # 2) Drop > 20% from stored active count (400 -> 319) -> abort, zero writes
    stored_400 = [
        {
            "symbol": f"C{i:03d}-USDT-SWAP",
            "binance_symbol": f"C{i:03d}USDT",
            "display_name": f"C{i:03d}",
            "status": "active",
            "exchange_status": "TRADING",
            "onboard_at": T0,
            "first_seen_at": T0,
            "last_seen_at": T0,
            "inactive_at": None,
            "tick_size": Decimal("0.01"),
            "step_size": Decimal("0.001"),
            "min_qty": Decimal("0.001"),
            "min_notional": Decimal("5"),
            "funding_interval_hours": 8,
            "funding_cap": None,
            "funding_floor": None,
            "quote_volume_24h": Decimal("100"),
            "ratio_tier": "fast" if i < 350 else "slow",
            "tier_since": T0,
            "okx_symbol": f"C{i:03d}-USDT-SWAP" if i == 0 else None,
            "okx_price_mult": 1 if i == 0 else None,
            "okx_checked_at": T0 if i == 0 else None,
            "okx_price_diff_bps": 2.5 if i == 0 else None,
            "updated_at": T0,
        }
        for i in range(400)
    ]
    conn_drop = _GuardConn(stored_400)
    dropped_319 = [_bn_info(f"C{i:03d}USDT") for i in range(319)]
    with pytest.raises(PartialCatalogError):
        await refresh(
            _GuardPool(conn_drop),
            _make_mock_client(dropped_319),
            None,
            now=T0,
        )
    assert conn_drop.writes == 0

    # 3) Empty or non-list fundingInfo -> PartialCatalogError, 0 writes
    all_400 = [_bn_info(f"C{i:03d}USDT") for i in range(400)]
    conn_empty_f = _GuardConn(stored_400)
    with pytest.raises(PartialCatalogError, match="fundingInfo"):
        await refresh(
            _GuardPool(conn_empty_f),
            _make_mock_client(all_400, funding=[]),
            None,
            now=T0,
        )
    assert conn_empty_f.writes == 0

    conn_bad_f = _GuardConn(stored_400)
    with pytest.raises(PartialCatalogError, match="fundingInfo"):
        await refresh(
            _GuardPool(conn_bad_f),
            _make_mock_client(all_400, funding={"bad": True}),
            None,
            now=T0,
        )
    assert conn_bad_f.writes == 0

    # 3b) Low-coverage fundingInfo (<90%): NEVER aborts; new missing coins get NULL
    low_funding = [
        {"symbol": f"C{i:03d}USDT", "fundingIntervalHours": 4} for i in range(50)
    ]
    conn_low_f = _GuardConn(stored_400)
    all_401 = [*all_400, _bn_info("NEW999USDT")]
    report_low_f = await refresh(
        _GuardPool(conn_low_f),
        _make_mock_client(all_401, funding=low_funding),
        None,
        now=T0,
    )
    assert report_low_f.active_count == 401
    assert report_low_f.added == 1
    # Verify advisory lock taken BEFORE SELECT on non-dry run
    assert conn_low_f.ops[0][0] == "execute"
    assert "pg_advisory_xact_lock" in conn_low_f.ops[0][1][0]
    assert conn_low_f.ops[0][1][1] == BN_SYMBOLS_LOCK
    assert conn_low_f.ops[1][0] == "fetch"
    # Verify NEW999USDT INSERT passed funding_interval_hours=None (arg index 14)
    insert_ops = [
        args
        for op, args in conn_low_f.ops
        if op == "execute" and "INSERT INTO bn_symbols (" in args[0]
    ]
    assert len(insert_ops) == 1
    assert insert_ops[0][1] == "NEW999-USDT-SWAP"
    assert insert_ops[0][14] is None

    # 3c) Duplicate symbol in exchangeInfo: first wins, count not doubled
    dup_first = _bn_info("C000USDT")
    dup_second = {
        **_bn_info("C000USDT"),
        "filters": [{"filterType": "PRICE_FILTER", "tickSize": "99.99"}],
    }
    conn_dup = _GuardConn([])
    report_dup = await refresh(
        _GuardPool(conn_dup),
        _make_mock_client([dup_first, dup_second, *all_400[1:]]),
        None,
        now=T0,
    )
    assert report_dup.active_count == 400
    c000_insert = next(
        args
        for op, args in conn_dup.ops
        if op == "execute"
        and "INSERT INTO bn_symbols (" in args[0]
        and args[1] == "C000-USDT-SWAP"
    )
    assert c000_insert[10] == Decimal("0.01")  # first entry's tickSize won

    # 4) Short ticker/24hr (<90% covered) or non-list -> PartialCatalogError, 0 writes
    short_tickers = [
        {"symbol": f"C{i:03d}USDT", "quoteVolume": "100"} for i in range(359)
    ]
    conn_short_t = _GuardConn(stored_400)
    with pytest.raises(PartialCatalogError, match="ticker/24hr"):
        await refresh(
            _GuardPool(conn_short_t),
            _make_mock_client(all_400, tickers=short_tickers),
            None,
            now=T0,
        )
    assert conn_short_t.writes == 0

    conn_bad_t = _GuardConn(stored_400)
    with pytest.raises(PartialCatalogError, match="ticker/24hr"):
        await refresh(
            _GuardPool(conn_bad_t),
            _make_mock_client(all_400, tickers={"bad": True}),
            None,
            now=T0,
        )
    assert conn_bad_t.writes == 0

    # 5) OKX guards: failure, empty, <100 eligible, >20% drop, <90% ticker coverage
    async def broken_okx():
        raise RuntimeError("OKX 503 unavailable")

    async def empty_okx_insts():
        return [], [{"instId": "C000-USDT-SWAP", "last": "10.0"}]

    async def empty_okx_tickers():
        return [_okx_inst("C000")], []

    async def too_few_okx():
        insts = [_okx_inst(f"C{i:03d}") for i in range(99)]
        ticks = [{"instId": f"C{i:03d}-USDT-SWAP", "last": "10.0"} for i in range(99)]
        return insts, ticks

    async def short_okx_tickers():
        insts = [_okx_inst(f"C{i:03d}") for i in range(120)]
        ticks = [{"instId": f"C{i:03d}-USDT-SWAP", "last": "10.0"} for i in range(107)]
        return insts, ticks

    for okx_src in (
        broken_okx,
        empty_okx_insts,
        empty_okx_tickers,
        too_few_okx,
        short_okx_tickers,
    ):
        conn_okx_fail = _GuardConn(stored_400)
        report = await refresh(
            _GuardPool(conn_okx_fail),
            _make_mock_client(all_400),
            okx_src,
            now=T0,
            dry_run=True,
        )
        assert report.okx_available is False
        assert report.active_count == 400
        assert report.okx_matched_count == 1  # C000 kept its existing OKX match
        assert conn_okx_fail.writes == 0
        # Dry run must NEVER acquire the advisory lock
        assert not any("pg_advisory_xact_lock" in a[0] for _, a in conn_okx_fail.ops)

    # OKX >20% drop vs stored active mappings (200 stored -> 159 live => unavailable)
    stored_200_okx = [
        {
            **row,
            "okx_symbol": row["symbol"] if i < 200 else None,
            "okx_price_mult": 1 if i < 200 else None,
            "okx_checked_at": T0 if i < 200 else None,
            "okx_price_diff_bps": 1.0 if i < 200 else None,
        }
        for i, row in enumerate(stored_400)
    ]

    async def dropped_okx():
        insts = [_okx_inst(f"C{i:03d}") for i in range(159)]
        ticks = [{"instId": f"C{i:03d}-USDT-SWAP", "last": "10.0"} for i in range(159)]
        return insts, ticks

    conn_okx_drop = _GuardConn(stored_200_okx)
    report_drop = await refresh(
        _GuardPool(conn_okx_drop),
        _make_mock_client(all_400),
        dropped_okx,
        now=T0,
        dry_run=True,
    )
    assert report_drop.okx_available is False
    assert report_drop.okx_matched_count == 200  # all 200 stored mappings preserved

    # 6) Empty premiumIndex preserves existing okx_* values
    async def okx_ok():
        insts = [_okx_inst(f"C{i:03d}") for i in range(120)]
        ticks = [{"instId": f"C{i:03d}-USDT-SWAP", "last": "10.0"} for i in range(120)]
        return insts, ticks

    conn_empty_prem = _GuardConn(stored_400)
    report_prem = await refresh(
        _GuardPool(conn_empty_prem),
        _make_mock_client(all_400, marks=[]),
        okx_ok,
        now=T0,
        dry_run=True,
    )
    assert report_prem.okx_matched_count == 1
    assert conn_empty_prem.writes == 0


async def test_cli_dry_run_env_db_read_only_and_unreachable_or_missing_table(
    monkeypatch,
):
    all_305 = [_bn_info(f"C{i:03d}USDT") for i in range(305)]
    seen_create_kwargs: list[dict] = []

    async def fake_create_pool_unreachable(dsn, **kwargs):
        seen_create_kwargs.append({"dsn": dsn, **kwargs})
        raise OSError("connection refused")

    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@127.0.0.1:1/db")
    monkeypatch.setattr(
        symbols_cli.asyncpg, "create_pool", fake_create_pool_unreachable
    )
    buf = io.StringIO()
    report = await symbols_cli.run_cli(
        [],
        client=_make_mock_client(all_305),
        okx_source=None,
        now=T0,
        stdout=buf,
    )
    assert report.dry_run is True
    assert report.active_count == 305
    assert "database unreachable" in buf.getvalue()
    assert seen_create_kwargs[0]["server_settings"] == {
        "default_transaction_read_only": "on"
    }

    # Table missing -> clear notice, closes pool, continues without DB
    closed = [False]

    class _MissingTablePool:
        def acquire(self):
            class _Acq:
                async def __aenter__(self):
                    class _C:
                        async def execute(self, sql, *args):
                            raise asyncpg.UndefinedTableError("bn_symbols missing")

                    return _C()

                async def __aexit__(self, *args):
                    return None

            return _Acq()

        async def close(self):
            closed[0] = True

    async def fake_create_pool_missing(dsn, **kwargs):
        return _MissingTablePool()

    monkeypatch.setattr(symbols_cli.asyncpg, "create_pool", fake_create_pool_missing)
    buf2 = io.StringIO()
    report2 = await symbols_cli.run_cli(
        [],
        client=_make_mock_client(all_305),
        okx_source=None,
        now=T0,
        stdout=buf2,
    )
    assert report2.active_count == 305
    assert "table bn_symbols does not exist" in buf2.getvalue()
    assert closed[0] is True


def test_bn_symbols_migration_verbatim_in_init_db_and_ci():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_bn_symbols.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_bn_symbols.sql").read_text().strip()
    ci_backend = (SCRIPTS.parent / "ci" / "backend.sh").read_text()

    assert migration in init_db
    assert "CREATE TABLE IF NOT EXISTS bn_symbols" in migration
    assert "CREATE TABLE IF NOT EXISTS bn_symbol_tier_changes" in migration
    assert "DROP TABLE IF EXISTS bn_symbol_tier_changes" in rollback
    assert "DROP TABLE IF EXISTS bn_symbols" in rollback
    assert "migrate_bn_symbols" in ci_backend


async def test_funding_interval_changed_at_unit_semantics():
    """Heartbeat and non-interval changes never set funding_interval_changed_at."""
    from datetime import timedelta

    class _Conn:
        def __init__(self, rows):
            self._rows = rows
            self.ops: list[tuple[str, tuple]] = []

        async def fetch(self, sql, *args):
            self.ops.append(("fetch", (sql, *args)))
            return list(self._rows)

        async def execute(self, sql, *args):
            self.ops.append(("execute", (sql, *args)))

        def transaction(self):
            class _Tx:
                async def __aenter__(self):
                    return None

                async def __aexit__(self, *args):
                    return None

            return _Tx()

    class _Pool:
        def __init__(self, conn):
            self._conn = conn

        def acquire(self):
            conn = self._conn

            class _Acq:
                async def __aenter__(self):
                    return conn

                async def __aexit__(self, *args):
                    return None

            return _Acq()

    onboard_dt = datetime.fromtimestamp(1700000000, tz=timezone.utc)
    stored_305 = [
        {
            "symbol": f"C{i:03d}-USDT-SWAP",
            "binance_symbol": f"C{i:03d}USDT",
            "display_name": f"C{i:03d}",
            "status": "active",
            "exchange_status": "TRADING",
            "onboard_at": onboard_dt,
            "first_seen_at": T0,
            "last_seen_at": T0,
            "inactive_at": None,
            "tick_size": Decimal("0.01"),
            "step_size": Decimal("0.001"),
            "min_qty": Decimal("0.001"),
            "min_notional": Decimal("5"),
            "funding_interval_hours": 4 if i == 0 else 8,
            "funding_interval_changed_at": None,
            "funding_cap": None,
            "funding_floor": None,
            "quote_volume_24h": Decimal("100"),
            "ratio_tier": "fast",
            "tier_since": T0,
            "okx_symbol": None,
            "okx_price_mult": None,
            "okx_checked_at": None,
            "okx_price_diff_bps": None,
            "updated_at": T0,
        }
        for i in range(305)
    ]
    all_305 = [_bn_info(f"C{i:03d}USDT") for i in range(305)]
    same_funding = [
        {"symbol": f"C{i:03d}USDT", "fundingIntervalHours": 4 if i == 0 else 8}
        for i in range(305)
    ]

    # 1) Heartbeat refresh (no interval change) never sets changed_at
    t1 = T0 + timedelta(minutes=5)
    conn_hb = _Conn(stored_305)
    rep_hb = await refresh(
        _Pool(conn_hb),
        _make_mock_client(all_305, funding=same_funding),
        None,
        now=t1,
    )
    assert rep_hb.unchanged == 305
    full_updates = [
        args
        for op, args in conn_hb.ops
        if op == "execute" and "funding_interval_changed_at" in args[0]
    ]
    assert full_updates == []

    # 2) Interval change 4 -> 1 on C000USDT sets funding_interval_changed_at = t2
    t2 = T0 + timedelta(minutes=10)
    changed_funding = [
        {"symbol": f"C{i:03d}USDT", "fundingIntervalHours": 1 if i == 0 else 8}
        for i in range(305)
    ]
    conn_chg = _Conn(stored_305)
    await refresh(
        _Pool(conn_chg),
        _make_mock_client(all_305, funding=changed_funding),
        None,
        now=t2,
    )
    update_ops = [
        args
        for op, args in conn_chg.ops
        if op == "execute" and "funding_interval_changed_at = $23" in args[0]
    ]
    assert len(update_ops) == 1
    assert update_ops[0][1] == "C000-USDT-SWAP"
    assert update_ops[0][12] == 1  # funding_interval_hours
    assert update_ops[0][23] == t2  # funding_interval_changed_at
