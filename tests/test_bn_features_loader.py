"""Unit tests for Step S5 Binance feature loader & calculator (no DB, no network)."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest

from backend.binance.features import (
    ALL_COLUMNS,
    EXTRA_COLUMNS,
    FAST_LS_MAX_AGE,
    FAST_TIER_GRACE,
    HOT_LS_MAX_AGE,
    MODEL_COLUMNS,
    RATIO_LOOKBACK,
    SLOW_LS_MAX_AGE,
    SPOT_EXTRA_COLUMNS,
    SPOT_FEATURES_1M_LIVE_START,
    TOP_ACCOUNT_LIVE_START,
    UPSERT_SQL,
    VALUE_COLUMNS,
    build_feature_row,
    ceil_minute,
    compute_and_store_minute,
    floor_minute,
    get_spot_features_1m_live_start,
    load_minute,
    upsert_minute,
    verify_bn_schema,
)
from backend.features.calculator import ACCOUNT_LS_MAX_AGE_SECONDS, calculate_features

T0 = datetime(2026, 12, 21, 5, 0, 0, tzinfo=timezone.utc)


_UNSET: Any = object()


def _sample_sources(
    minute: datetime,
    *,
    ratio_age_seconds: int = 120,
    ratio_tier: str = "fast",
    tier_since: Any = _UNSET,
    long_notional: Decimal = Decimal("0"),
    short_notional: Decimal = Decimal("0"),
    liq_count: int = 0,
    oi_event_age_seconds: int = 10,
    funding_interval_hours: int | None = 8,
) -> dict[str, Any]:
    if tier_since is _UNSET:
        tier_since = minute - timedelta(hours=1)
    end = minute + timedelta(minutes=1)
    candles = [
        {
            "time": minute - timedelta(minutes=2 - i),
            "open": Decimal("100"),
            "high": Decimal("102"),
            "low": Decimal("99"),
            "close": Decimal(str(100 + i)),
            "volume": Decimal("10"),
        }
        for i in range(3)
    ]
    ratio_time = end - timedelta(seconds=ratio_age_seconds)
    return {
        "candles": candles,
        "trades": {
            "time": end,
            "trade_count": 20,
            "quantity": Decimal("10"),
            "buy_notional": Decimal("600"),
            "sell_notional": Decimal("400"),
        },
        "cvd": Decimal("2500"),
        "incomplete_cvd_day": False,
        "oi": {"time": end - timedelta(seconds=20), "open_interest": Decimal("5000")},
        "previous_oi": {"open_interest": Decimal("4900")},
        "oi_event_time": end - timedelta(seconds=oi_event_age_seconds),
        "funding": {
            "time": end - timedelta(seconds=5),
            "funding_rate": Decimal("0.0001"),
        },
        "previous_funding": {
            "time": minute - timedelta(seconds=5),
            "funding_rate": Decimal("0.00005"),
        },
        "basis": {
            "mark": {"close": Decimal("102.05"), "revised": False},
            "index": {"close": Decimal("102.00"), "revised": False},
        },
        "book": {
            "book_timestamp": end - timedelta(seconds=5),
            "mid": Decimal("102"),
            "bid_qty_px_10bps": Decimal("50000"),
            "ask_qty_px_10bps": Decimal("40000"),
            "depth_source": "rest_depth",
            "bids": [["101.95", "10"], ["101.90", "20"]],
            "asks": [["102.05", "10"], ["102.10", "20"]],
        },
        "liquidations": {
            "time": end - timedelta(seconds=10) if liq_count else None,
            "liq_count": liq_count,
            "long_notional": long_notional,
            "short_notional": short_notional,
        },
        "long_short": {
            "all_accounts": {"time": ratio_time, "ratio": Decimal("1.25")},
            "top_positions": {"time": ratio_time, "ratio": Decimal("1.40")},
        },
        "candles_only": False,
        "reference": False,
        "has_anomalies": False,
        "ratio_tier": ratio_tier,
        "tier_since": tier_since,
        "funding_interval_hours": funding_interval_hours,
    }


def test_okx_default_calculate_features_bit_identical_and_ls_max_age():
    assert HOT_LS_MAX_AGE == ACCOUNT_LS_MAX_AGE_SECONDS == 600
    assert FAST_LS_MAX_AGE == 900
    assert SLOW_LS_MAX_AGE == 1620
    assert RATIO_LOOKBACK == timedelta(minutes=45)

    # Age 601s: STALE under OKX default (600s), VALID under fast (900s) & slow (1620s)
    src_601 = _sample_sources(T0, ratio_age_seconds=601, ratio_tier="slow")
    default_feat = calculate_features("BTC-USDT-SWAP", T0, src_601, 1)
    explicit_600 = calculate_features(
        "BTC-USDT-SWAP", T0, src_601, 1, ls_max_age=ACCOUNT_LS_MAX_AGE_SECONDS
    )
    assert default_feat.model_dump() == explicit_600.model_dump()
    assert default_feat.account_ls_status == "STALE"
    assert default_feat.top_position_ls_status == "STALE"
    assert default_feat.account_ls_ratio is None

    slow_feat = calculate_features(
        "BTC-USDT-SWAP", T0, src_601, 1, ls_max_age=SLOW_LS_MAX_AGE
    )
    assert slow_feat.account_ls_status == "VALID"
    assert slow_feat.top_position_ls_status == "VALID"
    assert slow_feat.account_ls_ratio == pytest.approx(1.25)
    assert slow_feat.top_position_ls_ratio == pytest.approx(1.40)

    # Boundary checks: 1620s exact VALID for slow, 1621s STALE for slow
    src_1620 = _sample_sources(T0, ratio_age_seconds=SLOW_LS_MAX_AGE, ratio_tier="slow")
    row_1620 = build_feature_row("BTC-USDT-SWAP", T0, src_1620, is_final=True)
    assert row_1620["account_ls_status"] == "VALID"
    assert row_1620["top_position_ls_status"] == "VALID"

    src_1621 = _sample_sources(T0, ratio_age_seconds=1621, ratio_tier="slow")
    row_1621 = build_feature_row("BTC-USDT-SWAP", T0, src_1621, is_final=True)
    assert row_1621["account_ls_status"] == "STALE"
    assert row_1621["top_position_ls_status"] == "STALE"

    # Boundary checks: 900s exact VALID for fast, 901s STALE for fast
    src_900 = _sample_sources(T0, ratio_age_seconds=FAST_LS_MAX_AGE, ratio_tier="fast")
    row_900 = build_feature_row("BTC-USDT-SWAP", T0, src_900, is_final=True)
    assert row_900["account_ls_status"] == "VALID"
    assert row_900["top_position_ls_status"] == "VALID"

    src_901_fast = _sample_sources(T0, ratio_age_seconds=901, ratio_tier="fast")
    row_901_fast = build_feature_row("BTC-USDT-SWAP", T0, src_901_fast, is_final=True)
    assert row_901_fast["account_ls_status"] == "STALE"

    # Optional hot coin keeps 600s staleness window
    src_601_hot = {
        **_sample_sources(T0, ratio_age_seconds=601, ratio_tier="fast"),
        "is_hot": True,
    }
    row_601_hot = build_feature_row("BTC-USDT-SWAP", T0, src_601_hot, is_final=True)
    assert row_601_hot["account_ls_status"] == "STALE"


def test_ratio_tier_since_grace_window_and_null_fallback():
    assert FAST_TIER_GRACE == timedelta(minutes=15)
    promo = T0

    # 1) Minute before promotion with a value 1000s old -> VALID (slow limit 1620s)
    m_before = promo - timedelta(minutes=5)
    row_before = build_feature_row(
        "XNY-USDT-SWAP",
        m_before,
        _sample_sources(
            m_before, ratio_age_seconds=1000, ratio_tier="fast", tier_since=promo
        ),
        is_final=True,
    )
    assert row_before["account_ls_status"] == "VALID"
    assert row_before["top_position_ls_status"] == "VALID"
    assert row_before["account_ls_ratio"] == pytest.approx(1.25)
    assert row_before["top_position_ls_ratio"] == pytest.approx(1.40)

    # 2) 5 minutes after promotion, 1000s old -> VALID (still in 15m grace)
    m_after_5 = promo + timedelta(minutes=5)
    row_after_5 = build_feature_row(
        "XNY-USDT-SWAP",
        m_after_5,
        _sample_sources(
            m_after_5, ratio_age_seconds=1000, ratio_tier="fast", tier_since=promo
        ),
        is_final=True,
    )
    assert row_after_5["account_ls_status"] == "VALID"
    assert row_after_5["top_position_ls_status"] == "VALID"

    # Exact grace boundary: 14m after -> VALID; 15m after -> STALE (fast 900s)
    m_after_14 = promo + timedelta(minutes=14)
    row_after_14 = build_feature_row(
        "XNY-USDT-SWAP",
        m_after_14,
        _sample_sources(
            m_after_14, ratio_age_seconds=1000, ratio_tier="fast", tier_since=promo
        ),
        is_final=True,
    )
    assert row_after_14["account_ls_status"] == "VALID"

    m_after_15 = promo + timedelta(minutes=15)
    row_after_15 = build_feature_row(
        "XNY-USDT-SWAP",
        m_after_15,
        _sample_sources(
            m_after_15, ratio_age_seconds=1000, ratio_tier="fast", tier_since=promo
        ),
        is_final=True,
    )
    assert row_after_15["account_ls_status"] == "STALE"

    # 3) 20 minutes after promotion, 1000s old -> STALE (fast limit applies)
    m_after_20 = promo + timedelta(minutes=20)
    row_after_20 = build_feature_row(
        "XNY-USDT-SWAP",
        m_after_20,
        _sample_sources(
            m_after_20, ratio_age_seconds=1000, ratio_tier="fast", tier_since=promo
        ),
        is_final=True,
    )
    assert row_after_20["account_ls_status"] == "STALE"
    assert row_after_20["top_position_ls_status"] == "STALE"
    assert row_after_20["account_ls_ratio"] is None
    assert row_after_20["top_position_ls_ratio"] is None

    # 4) Slow coin, 1,700s old -> STALE (exceeds SLOW_LS_MAX_AGE=1620s)
    row_slow_1700 = build_feature_row(
        "SLOW-USDT-SWAP",
        m_after_20,
        _sample_sources(
            m_after_20, ratio_age_seconds=1700, ratio_tier="slow", tier_since=promo
        ),
        is_final=True,
    )
    assert row_slow_1700["account_ls_status"] == "STALE"
    assert row_slow_1700["top_position_ls_status"] == "STALE"

    # 5) tier_since is None with ratio_tier='fast', 1000s old -> VALID (slow limit)
    row_null_tier_since = build_feature_row(
        "NULL-USDT-SWAP",
        m_after_20,
        _sample_sources(
            m_after_20, ratio_age_seconds=1000, ratio_tier="fast", tier_since=None
        ),
        is_final=True,
    )
    assert row_null_tier_since["account_ls_status"] == "VALID"
    assert row_null_tier_since["top_position_ls_status"] == "VALID"


async def test_load_minute_selects_and_returns_tier_since():
    promo = T0 - timedelta(minutes=5)

    class _Conn:
        def is_in_transaction(self) -> bool:
            return True

        async def fetch(self, sql: str, *args: Any):
            if "FROM public.bn_symbols" in sql:
                assert "tier_since" in sql
                return [
                    {
                        "symbol": "XNY-USDT-SWAP",
                        "onboard_at": None,
                        "ratio_tier": "fast",
                        "tier_since": promo,
                        "funding_interval_hours": 8,
                    }
                ]
            return []

    loaded = await load_minute(_Conn(), T0)
    assert loaded["XNY-USDT-SWAP"]["ratio_tier"] == "fast"
    assert loaded["XNY-USDT-SWAP"]["tier_since"] == promo


async def test_compute_and_store_minute_explicit_final_flag(monkeypatch):
    from backend.binance import features as features_mod

    written: list[dict[str, Any]] = []

    async def fake_load(pool, minute, *, symbols=None):
        return {"BTC-USDT-SWAP": _sample_sources(minute)}

    async def fake_upsert(pool, rows):
        written.extend(rows)
        return len(rows)

    monkeypatch.setattr(features_mod, "load_minute", fake_load)
    monkeypatch.setattr(features_mod, "upsert_minute", fake_upsert)

    rows, _ = await compute_and_store_minute(None, T0, final=True)
    assert len(rows) == 1
    assert rows[0]["is_final"] is True
    assert len(written) == 1 and written[0]["is_final"] is True

    with pytest.raises(
        ValueError, match="compute_and_store_minute requires now or final"
    ):
        await compute_and_store_minute(None, T0)


def test_top_account_ls_causal_fill_and_pre_live_not_collected():
    # Pre-live minute (< TOP_ACCOUNT_LIVE_START) without top_accounts -> NOT_COLLECTED
    src_pre = _sample_sources(T0, ratio_age_seconds=120, ratio_tier="fast")
    base = calculate_features("BTC-USDT-SWAP", T0, src_pre, 1)
    assert base.top_account_ls_status == "MISSING"

    row_pre = build_feature_row("BTC-USDT-SWAP", T0, src_pre, is_final=True)
    assert row_pre["top_account_ls_status"] == "NOT_COLLECTED"
    assert row_pre["top_account_ls_ratio"] is None
    assert row_pre["top_account_ls_time"] is None
    assert row_pre["source_flags"] == base.source_flags
    assert row_pre["coverage"] == base.coverage
    assert row_pre["quality"] == base.quality
    assert row_pre["age_seconds"] == base.age_seconds
    assert row_pre["is_final"] is True

    # Live minute (>= TOP_ACCOUNT_LIVE_START): missing -> MISSING (never NOT_COLLECTED)
    t_live = TOP_ACCOUNT_LIVE_START + timedelta(minutes=10)
    src_missing = _sample_sources(t_live, ratio_age_seconds=120, ratio_tier="fast")
    row_missing = build_feature_row("BTC-USDT-SWAP", t_live, src_missing, is_final=True)
    assert row_missing["top_account_ls_status"] == "MISSING"
    assert row_missing["top_account_ls_ratio"] is None
    assert row_missing["top_account_ls_time"] is None

    # Live minute with fresh top_accounts -> VALID with ratio and timestamp
    ratio_ts = t_live + timedelta(minutes=1) - timedelta(seconds=300)
    src_valid = _sample_sources(t_live, ratio_age_seconds=300, ratio_tier="fast")
    src_valid["long_short"]["top_accounts"] = {
        "time": ratio_ts,
        "ratio": Decimal("1.65"),
    }
    row_valid = build_feature_row("BTC-USDT-SWAP", t_live, src_valid, is_final=True)
    assert row_valid["top_account_ls_status"] == "VALID"
    assert row_valid["top_account_ls_ratio"] == pytest.approx(1.65)
    assert row_valid["top_account_ls_time"] == ratio_ts

    # Live minute with stale top_accounts (> FAST_LS_MAX_AGE=900s) -> STALE + None ratio
    stale_ts = t_live + timedelta(minutes=1) - timedelta(seconds=901)
    src_stale = _sample_sources(t_live, ratio_age_seconds=901, ratio_tier="fast")
    src_stale["long_short"]["top_accounts"] = {
        "time": stale_ts,
        "ratio": Decimal("1.65"),
    }
    row_stale = build_feature_row("BTC-USDT-SWAP", t_live, src_stale, is_final=True)
    assert row_stale["top_account_ls_status"] == "STALE"
    assert row_stale["top_account_ls_ratio"] is None
    assert row_stale["top_account_ls_time"] == stale_ts


def test_liquidation_side_convention_sell_is_long_buy_is_short():
    # Binance forceOrder S='SELL' closes a long -> long_notional -> long_liq_usd
    src_long = _sample_sources(
        T0, long_notional=Decimal("3000"), short_notional=Decimal("0"), liq_count=2
    )
    row_long = build_feature_row("BTC-USDT-SWAP", T0, src_long, is_final=True)
    assert row_long["liq_status"] == "OBSERVED"
    assert row_long["long_liq_usd"] == pytest.approx(3000.0)
    assert row_long["short_liq_usd"] == pytest.approx(0.0)
    assert row_long["liq_imbalance"] == pytest.approx(-1.0)

    # Binance forceOrder S='BUY' closes a short -> short_notional -> short_liq_usd
    src_short_only = _sample_sources(
        T0, long_notional=Decimal("0"), short_notional=Decimal("2000"), liq_count=1
    )
    row_short_only = build_feature_row(
        "BTC-USDT-SWAP", T0, src_short_only, is_final=True
    )
    assert row_short_only["long_liq_usd"] == pytest.approx(0.0)
    assert row_short_only["short_liq_usd"] == pytest.approx(2000.0)
    assert row_short_only["liq_imbalance"] == pytest.approx(1.0)

    # Mixed: (short - long) / (short + long) = (3000 - 1000) / 4000 = +0.5
    src_mixed = _sample_sources(
        T0, long_notional=Decimal("1000"), short_notional=Decimal("3000"), liq_count=3
    )
    row_mixed = build_feature_row("BTC-USDT-SWAP", T0, src_mixed, is_final=True)
    assert row_mixed["long_liq_usd"] == pytest.approx(1000.0)
    assert row_mixed["short_liq_usd"] == pytest.approx(3000.0)
    assert row_mixed["liq_imbalance"] == pytest.approx(0.5)


def test_extra_columns_and_upsert_sql_exclude_okx_columns():
    assert EXTRA_COLUMNS == (
        "data_source",
        "funding_interval_hours",
        *SPOT_EXTRA_COLUMNS,
    )
    assert ALL_COLUMNS == MODEL_COLUMNS + EXTRA_COLUMNS
    for col in SPOT_EXTRA_COLUMNS:
        assert col not in MODEL_COLUMNS
        assert col in VALUE_COLUMNS
    assert "time" not in VALUE_COLUMNS
    assert "symbol" not in VALUE_COLUMNS
    assert "revision_count" not in VALUE_COLUMNS
    assert "data_source" in VALUE_COLUMNS
    assert "funding_interval_hours" in VALUE_COLUMNS
    assert "okx_account_ls_ratio" not in ALL_COLUMNS
    assert "okx_top_position_ls_ratio" not in ALL_COLUMNS
    assert "okx_account_ls_ratio" not in UPSERT_SQL
    assert "okx_top_position_ls_ratio" not in UPSERT_SQL
    # Final row can never be downgraded to non-final
    assert "bn.market_features_1m.is_final OR EXCLUDED.is_final" in UPSERT_SQL
    assert (
        "NOT coalesce(bn.market_features_1m.is_final, FALSE) OR EXCLUDED.is_final"
        in UPSERT_SQL
    )
    # status = 'active' applies only when symbols is None (delisted coins auditable)
    from backend.binance.features import _SYMBOLS_SQL

    assert "($1::text[] IS NULL AND status = 'active') OR symbol = ANY($1::text[])" in (
        _SYMBOLS_SQL
    )

    row = build_feature_row(
        "BTC-USDT-SWAP",
        T0,
        _sample_sources(T0, funding_interval_hours=4),
        is_final=False,
    )
    assert set(row) == set(ALL_COLUMNS)
    assert row["data_source"] == "live"
    assert row["funding_interval_hours"] == 4
    assert row["is_final"] is False


def test_floor_minute_and_ceil_minute():
    tz_plus8 = timezone(timedelta(hours=8))
    aligned = datetime(2026, 12, 21, 5, 0, 0, tzinfo=timezone.utc)
    mid = datetime(2026, 12, 21, 5, 0, 1, tzinfo=timezone.utc)
    micro = datetime(2026, 12, 21, 5, 0, 0, 1, tzinfo=timezone.utc)
    plus8 = datetime(2026, 12, 21, 13, 0, 30, tzinfo=tz_plus8)

    assert floor_minute(aligned) == T0
    assert floor_minute(mid) == T0
    assert floor_minute(micro) == T0
    assert floor_minute(plus8) == T0

    assert ceil_minute(aligned) == T0
    assert ceil_minute(mid) == T0 + timedelta(minutes=1)
    assert ceil_minute(micro) == T0 + timedelta(minutes=1)
    assert ceil_minute(plus8) == T0 + timedelta(minutes=1)


async def test_verify_bn_schema_success_and_failure():
    class _Conn:
        def __init__(self, regclasses: dict[str, str | None]):
            self.regclasses = regclasses

        def is_in_transaction(self) -> bool:
            return False

        async def fetchval(self, sql: str) -> str | None:
            for tbl, val in self.regclasses.items():
                if tbl in sql:
                    return val
            return None

    class _Pool:
        def __init__(self, regclasses: dict[str, str | None]):
            self.conn = _Conn(regclasses)

        @asynccontextmanager
        async def acquire(self):
            yield self.conn

    present = {
        "bn.market_features_1m": "bn.market_features_1m",
        "bn.feature_hourly": "bn.feature_hourly",
    }
    await verify_bn_schema(_Conn(present))
    await verify_bn_schema(_Pool(present))

    # Missing either table raises RuntimeError (both pool & connection)
    for missing in (
        {"bn.market_features_1m": None, "bn.feature_hourly": "bn.feature_hourly"},
        {"bn.market_features_1m": "bn.market_features_1m", "bn.feature_hourly": None},
        {"bn.market_features_1m": None, "bn.feature_hourly": None},
    ):
        with pytest.raises(RuntimeError, match="Missing bn schema tables"):
            await verify_bn_schema(_Conn(missing))
        with pytest.raises(RuntimeError, match="Missing bn schema tables"):
            await verify_bn_schema(_Pool(missing))


async def test_load_minute_validation_and_upsert_empty():
    with pytest.raises(ValueError, match="aligned and timezone aware"):
        await load_minute(None, datetime(2026, 12, 21, 5, 0, 0))
    with pytest.raises(ValueError, match="aligned and timezone aware"):
        await load_minute(None, datetime(2026, 12, 21, 5, 0, 15, tzinfo=timezone.utc))
    assert await upsert_minute(None, []) == 0


def test_1m_spot_columns_statuses_multiplier_delisted_math_and_cutoff(monkeypatch):
    t_live = SPOT_FEATURES_1M_LIVE_START + timedelta(minutes=10)
    t_pre = SPOT_FEATURES_1M_LIVE_START - timedelta(minutes=1)
    pair_1x = {
        "perp_symbol": "RESOLV-USDT-SWAP",
        "multiplier": 1,
        "status": "VALID",
        "first_kline_at": t_live - timedelta(days=30),
        "delisted_at": None,
    }
    kline_ok = {
        "close": Decimal("100.0"),
        "quote_volume": Decimal("3000.0"),
        "trades": 42,
        "taker_buy_quote_volume": Decimal("2000.0"),
    }

    # 1) Pre-S3 minute (< SPOT_FEATURES_1M_LIVE_START) -> all 7 spot cols NULL
    src_pre = {**_sample_sources(t_pre), "spot_pair": pair_1x, "spot_kline": kline_ok}
    row_pre = build_feature_row("RESOLV-USDT-SWAP", t_pre, src_pre, is_final=True)
    for col in SPOT_EXTRA_COLUMNS:
        assert row_pre[col] is None

    # 2) VALID 1x pair: perp close=102, perp vol=1000, spot vol=3000, buy=2000
    #    delta = 2*2000 - 3000 = +1000; share = 3000/(3000+1000) = 0.75;
    #    premium = 102 / (100 * 1) - 1 = +0.02
    src_valid = {
        **_sample_sources(t_live),
        "spot_pair": pair_1x,
        "spot_kline": kline_ok,
    }
    row_valid = build_feature_row("RESOLV-USDT-SWAP", t_live, src_valid, is_final=True)
    assert row_valid["spot_status"] == "VALID"
    assert row_valid["spot_volume_usd"] == pytest.approx(3000.0)
    assert row_valid["spot_taker_buy_usd"] == pytest.approx(2000.0)
    assert row_valid["spot_delta_usd"] == pytest.approx(1000.0)
    assert row_valid["spot_trades"] == 42
    assert row_valid["spot_share"] == pytest.approx(0.75)
    assert row_valid["spot_premium"] == pytest.approx(0.02)

    # 3) 1000X multiplier pair: perp close=102, spot close=0.100, mult=1000 -> +0.02
    pair_1000x = {**pair_1x, "perp_symbol": "1000PEPE-USDT-SWAP", "multiplier": 1000}
    kline_1000x = {**kline_ok, "close": Decimal("0.100")}
    src_mult = {
        **_sample_sources(t_live),
        "spot_pair": pair_1000x,
        "spot_kline": kline_1000x,
    }
    row_mult = build_feature_row("1000PEPE-USDT-SWAP", t_live, src_mult, is_final=True)
    assert row_mult["spot_status"] == "VALID"
    assert row_mult["spot_premium"] == pytest.approx(0.02)

    # 4) Zero-volume VALID minute when perp vol is also 0 -> share NULL (never NaN)
    src_zero = _sample_sources(t_live)
    src_zero["trades"] = {
        "time": t_live + timedelta(minutes=1),
        "trade_count": 0,
        "quantity": Decimal("0"),
        "buy_notional": Decimal("0"),
        "sell_notional": Decimal("0"),
    }
    src_zero["spot_pair"] = pair_1x
    src_zero["spot_kline"] = {
        "close": Decimal("102.0"),
        "quote_volume": Decimal("0"),
        "trades": 0,
        "taker_buy_quote_volume": Decimal("0"),
    }
    row_zero = build_feature_row("RESOLV-USDT-SWAP", t_live, src_zero, is_final=True)
    assert row_zero["spot_status"] == "VALID"
    assert row_zero["spot_volume_usd"] == 0.0
    assert row_zero["spot_delta_usd"] == 0.0
    assert row_zero["spot_trades"] == 0
    assert row_zero["spot_share"] is None
    assert row_zero["spot_premium"] == pytest.approx(0.0)

    # 5) PENDING on pass 1 (not final), MISSING on pass 2 (final); numbers NULL
    src_absent = {**_sample_sources(t_live), "spot_pair": pair_1x, "spot_kline": None}
    row_pend = build_feature_row("RESOLV-USDT-SWAP", t_live, src_absent, is_final=False)
    row_miss = build_feature_row("RESOLV-USDT-SWAP", t_live, src_absent, is_final=True)
    assert row_pend["spot_status"] == "PENDING"
    assert row_miss["spot_status"] == "MISSING"
    for r in (row_pend, row_miss):
        for col in SPOT_EXTRA_COLUMNS[1:]:
            assert r[col] is None

    # 6) NO_SPOT_PAIR: no pair, pre-listing, post-delisted -> all numbers NULL (not 0)
    pair_future = {**pair_1x, "first_kline_at": t_live + timedelta(minutes=1)}
    pair_delisted_past = {
        **pair_1x,
        "status": "DELISTED",
        "delisted_at": t_live - timedelta(minutes=1),
    }
    pair_delisted_active = {
        **pair_1x,
        "status": "DELISTED",
        "delisted_at": t_live,
    }
    for pair_case in (None, pair_future, pair_delisted_past):
        src_no = {
            **_sample_sources(t_live),
            "spot_pair": pair_case,
            "spot_kline": kline_ok,
        }
        r_no = build_feature_row("NOPAIR-USDT-SWAP", t_live, src_no, is_final=True)
        assert r_no["spot_status"] == "NO_SPOT_PAIR"
        for col in SPOT_EXTRA_COLUMNS[1:]:
            assert r_no[col] is None

    # Delisted pair ON its last minute is still inside window -> VALID
    src_del_ok = {
        **_sample_sources(t_live),
        "spot_pair": pair_delisted_active,
        "spot_kline": kline_ok,
    }
    row_del_ok = build_feature_row("LIT-USDT-SWAP", t_live, src_del_ok, is_final=True)
    assert row_del_ok["spot_status"] == "VALID"

    # 7) Env override BINANCE_SPOT_FEATURES_1M_LIVE_START
    monkeypatch.setenv("BINANCE_SPOT_FEATURES_1M_LIVE_START", "2026-12-28T13:30:00Z")
    assert get_spot_features_1m_live_start() == datetime(
        2026, 12, 28, 13, 30, tzinfo=timezone.utc
    )
