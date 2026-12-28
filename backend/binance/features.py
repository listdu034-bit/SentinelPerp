"""Batch loader, row builder, and upsert for Binance minute features (Step S5)."""

from __future__ import annotations

import os
from collections import defaultdict
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

from backend.features.calculator import ACCOUNT_LS_MAX_AGE_SECONDS, calculate_features
from backend.features.hourly import _is_pool, _session
from backend.features.invalidation import FEATURE_FINAL_DELAY
from backend.features.models import MarketFeature1Min
from backend.storage.collection_modes import QUERY as MODES_QUERY
from backend.storage.collection_modes import (
    candles_only,
    incomplete_day,
    index_by_symbol,
)

MINUTE = timedelta(minutes=1)
LIVE_MINUTE_START = datetime(2026, 12, 21, 8, 42, tzinfo=timezone.utc)
LIVE_HOURLY_START = datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc)
TOP_ACCOUNT_LIVE_START = datetime(2026, 12, 27, 9, 0, tzinfo=timezone.utc)
# 1m spot columns are computed live starting at S3 deploy only; historical 1m
# chunks before this cutoff keep spot_status = NULL ("not computed", distinct
# from MISSING). Override via BINANCE_SPOT_FEATURES_1M_LIVE_START at deploy.
SPOT_FEATURES_1M_LIVE_START = datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc)


def get_top_account_live_start() -> datetime:
    """Return the UTC cutoff when live top_account ratio collection started."""
    raw = os.getenv("BINANCE_TOP_ACCOUNT_LIVE_START", "").strip()
    if raw:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return (
            dt.replace(tzinfo=timezone.utc)
            if dt.tzinfo is None
            else dt.astimezone(timezone.utc)
        )
    return TOP_ACCOUNT_LIVE_START


def get_spot_features_1m_live_start() -> datetime:
    """Return the UTC cutoff when live 1m spot feature computation started."""
    raw = os.getenv("BINANCE_SPOT_FEATURES_1M_LIVE_START", "").strip()
    if raw:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return (
            dt.replace(tzinfo=timezone.utc)
            if dt.tzinfo is None
            else dt.astimezone(timezone.utc)
        )
    return SPOT_FEATURES_1M_LIVE_START


def is_pre_live_cycle(start_at: datetime | None, *, venue: str = "okx") -> bool:
    """True when a Binance cycle started before live liquidation collection."""
    return venue == "binance" and start_at is not None and start_at < LIVE_HOURLY_START


BN_FEATURES_LOCK = 420301
BN_HOURLY_LOCK = 420302
HOT_LS_MAX_AGE = ACCOUNT_LS_MAX_AGE_SECONDS
FAST_LS_MAX_AGE = 900
SLOW_LS_MAX_AGE = 1620
RATIO_LOOKBACK = timedelta(minutes=45)
FAST_TIER_GRACE = timedelta(minutes=15)
OI_EVENT_STALE_SECONDS = 300

SPOT_EXTRA_COLUMNS = (
    "spot_status",
    "spot_volume_usd",
    "spot_taker_buy_usd",
    "spot_delta_usd",
    "spot_trades",
    "spot_share",
    "spot_premium",
)
EXTRA_COLUMNS = ("data_source", "funding_interval_hours") + SPOT_EXTRA_COLUMNS
MODEL_COLUMNS = tuple(MarketFeature1Min.model_fields)
ALL_COLUMNS = MODEL_COLUMNS + EXTRA_COLUMNS
VALUE_COLUMNS = tuple(
    c for c in ALL_COLUMNS if c not in ("time", "symbol", "revision_count")
)
STATUS_COLUMNS = tuple(c for c in ALL_COLUMNS if c.endswith("_status"))
_NULL_SPOT_1M: dict[str, Any] = {c: None for c in SPOT_EXTRA_COLUMNS}
_SET_CLAUSE = ", ".join(
    "is_final = (bn.market_features_1m.is_final OR EXCLUDED.is_final)"
    if c == "is_final"
    else f"{c} = EXCLUDED.{c}"
    for c in VALUE_COLUMNS
)
_DIFF_CLAUSE = " OR ".join(
    f"bn.market_features_1m.{c} IS DISTINCT FROM EXCLUDED.{c}" for c in VALUE_COLUMNS
)
UPSERT_SQL = (
    f"INSERT INTO bn.market_features_1m ({', '.join(ALL_COLUMNS)}) "
    f"VALUES ({', '.join(f'${i + 1}' for i in range(len(ALL_COLUMNS)))}) "
    f"ON CONFLICT (time, symbol) DO UPDATE SET {_SET_CLAUSE}, "
    "revision_count = coalesce(bn.market_features_1m.revision_count, 0) + 1 "
    "WHERE (NOT coalesce(bn.market_features_1m.is_final, FALSE) "
    f"OR EXCLUDED.is_final) AND ({_DIFF_CLAUSE})"
)
_CO_MODES_SQL = (
    MODES_QUERY.replace("FROM collection_modes", "FROM public.collection_modes")
    + " WHERE mode = 'candles_only'"
)
_RATIO_METRIC_MAP = {
    "global_account": "all_accounts",
    "top_position": "top_positions",
    "top_account": "top_accounts",
}
_EMPTY_LIQ = {"time": None, "liq_count": 0, "long_notional": 0, "short_notional": 0}

_SYMBOLS_SQL = (
    "SELECT symbol, onboard_at, ratio_tier, tier_since, funding_interval_hours "
    "FROM public.bn_symbols "
    "WHERE (($1::text[] IS NULL AND status = 'active') OR symbol = ANY($1::text[])) "
    "AND (onboard_at IS NULL OR onboard_at < $2) ORDER BY symbol"
)
_CANDLES_SQL = (
    "SELECT time, symbol, open, high, low, close, volume, quote_volume, "
    "trade_count, taker_buy_quote_volume FROM public.bn_kline_1m "
    "WHERE symbol = ANY($1::text[]) AND time >= $2 AND time < $3 ORDER BY symbol, time"
)
_CVD_SQL = (
    "SELECT k.symbol, "
    "count(*) FILTER (WHERE k.time >= u.start_min)::int AS kline_count, "
    "coalesce(sum(2 * k.taker_buy_quote_volume - k.quote_volume), 0) AS cvd "
    "FROM unnest($1::text[], $2::timestamptz[]) AS u(symbol, start_min) "
    "JOIN public.bn_kline_1m k ON k.symbol = u.symbol AND k.time >= $3 AND k.time < $4 "
    "GROUP BY k.symbol"
)
_OI_SQL = (
    "SELECT time, symbol, open_interest, event_time, receipt_timestamp "
    "FROM public.bn_open_interest WHERE symbol = ANY($1::text[]) "
    "AND time >= $2 AND time < $3 AND event_time < $3 ORDER BY symbol, time DESC"
)
_MARK_SQL = (
    "SELECT time, symbol, mark_price, index_price, funding_rate_est, event_time "
    "FROM public.bn_mark_1m WHERE symbol = ANY($1::text[]) "
    "AND time >= $2 AND time < $3 AND event_time < $3"
)
_BOOK_SQL = (
    "SELECT time, symbol, event_time, receipt_timestamp, mid, bid_qty_px_10bps, "
    "ask_qty_px_10bps, depth_source, bids, asks FROM public.bn_book_1m "
    "WHERE symbol = ANY($1::text[]) AND time = $2 AND event_time < $3"
)
_LIQ_SQL = (
    "SELECT symbol, max(time) AS time, count(*)::int AS liq_count, "
    "coalesce(sum(price * quantity) FILTER (WHERE side = 'sell'), 0) AS long_notional, "
    "coalesce(sum(price * quantity) FILTER (WHERE side = 'buy'), 0) AS short_notional "
    "FROM public.bn_liquidations WHERE symbol = ANY($1::text[]) "
    "AND time >= $2 AND time < $3 GROUP BY symbol"
)
_RATIOS_SQL = (
    "SELECT DISTINCT ON (symbol, metric) symbol, metric, time, ratio, "
    "receipt_timestamp FROM public.bn_ratios_5m WHERE symbol = ANY($1::text[]) "
    "AND metric IN ('global_account', 'top_position', 'top_account') "
    "AND time <= $2 AND time > $3 AND receipt_timestamp <= $2 "
    "ORDER BY symbol, metric, time DESC, receipt_timestamp DESC"
)
_SPOT_PAIRS_SQL = (
    "SELECT perp_symbol, multiplier, status, first_kline_at, delisted_at "
    "FROM public.bn_spot_pairs "
    "WHERE perp_symbol = ANY($1::text[]) AND status IN ('VALID', 'DELISTED')"
)
_SPOT_KLINE_SQL = (
    "SELECT symbol, close, quote_volume, trades, taker_buy_quote_volume "
    "FROM public.bn_spot_kline_1m "
    "WHERE symbol = ANY($1::text[]) AND time = $2"
)


def floor_minute(ts: datetime) -> datetime:
    return ts.astimezone(timezone.utc).replace(second=0, microsecond=0)


def ceil_minute(ts: datetime) -> datetime:
    utc = ts.astimezone(timezone.utc)
    floored = utc.replace(second=0, microsecond=0)
    return floored if utc == floored else floored + MINUTE


@asynccontextmanager
async def _readonly_snapshot(db: Any):
    if _is_pool(db):
        async with db.acquire() as conn:
            async with conn.transaction(isolation="repeatable_read", readonly=True):
                yield conn
        return
    if db.is_in_transaction():
        yield db
        return
    async with db.transaction(isolation="repeatable_read", readonly=True):
        yield db


async def verify_bn_schema(db: Any) -> None:
    """Refuse to run if bn tables are absent (prevents silent fallback to public)."""

    async def _check(conn: Any) -> None:
        for tbl in ("bn.market_features_1m", "bn.feature_hourly"):
            if await conn.fetchval(f"SELECT to_regclass('{tbl}')") is None:
                raise RuntimeError(
                    "Missing bn schema tables "
                    "(bn.market_features_1m / bn.feature_hourly)"
                )

    if _is_pool(db):
        async with db.acquire() as conn:
            await _check(conn)
    else:
        await _check(db)


def _group_rows(rows: Sequence[Mapping[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        grouped[str(r["symbol"])].append(dict(r))
    return grouped


def _funding_obs(row: Mapping[str, Any] | None) -> dict[str, Any] | None:
    return (
        {"time": row["event_time"], "funding_rate": row["funding_rate_est"]}
        if row is not None
        else None
    )


async def load_minute(
    db: Any,
    minute: datetime,
    *,
    symbols: Sequence[str] | None = None,
) -> dict[str, dict[str, Any]]:
    """Load all raw sources for active Binance coins in one repeatable-read snapshot."""
    if minute.tzinfo is None or minute.utcoffset() is None:
        raise ValueError("minute must be aligned and timezone aware")
    minute = minute.astimezone(timezone.utc)
    if minute.second or minute.microsecond:
        raise ValueError("minute must be aligned and timezone aware")
    end, day = minute + MINUTE, minute.replace(hour=0, minute=0)
    sym_filter = list(symbols) if symbols is not None else None

    async with _readonly_snapshot(db) as conn:
        sym_rows = await conn.fetch(_SYMBOLS_SQL, sym_filter, end)
        if not sym_rows:
            return {}
        meta = {str(r["symbol"]): dict(r) for r in sym_rows}
        active = list(meta)
        start_by_sym = {
            s: max(day, ceil_minute(meta[s]["onboard_at"]))
            if meta[s]["onboard_at"] is not None
            else day
            for s in active
        }
        co_by_sym = index_by_symbol([dict(r) for r in await conn.fetch(_CO_MODES_SQL)])
        candles_by_sym = _group_rows(
            await conn.fetch(_CANDLES_SQL, active, minute - timedelta(minutes=59), end)
        )
        cvd_by_sym = {
            str(r["symbol"]): (int(r["kline_count"]), r["cvd"])
            for r in await conn.fetch(
                _CVD_SQL, active, [start_by_sym[s] for s in active], day, end
            )
        }
        oi_by_sym = _group_rows(
            await conn.fetch(_OI_SQL, active, minute - timedelta(minutes=5), end)
        )
        mark_by_sym: dict[str, dict[datetime, dict[str, Any]]] = defaultdict(dict)
        for r in await conn.fetch(_MARK_SQL, active, minute - MINUTE, end):
            mark_by_sym[str(r["symbol"])][r["time"]] = dict(r)
        book_by_sym = {
            str(r["symbol"]): dict(r)
            for r in await conn.fetch(_BOOK_SQL, active, minute, end)
        }
        liq_by_sym = {
            str(r["symbol"]): dict(r)
            for r in await conn.fetch(_LIQ_SQL, active, minute, end)
        }
        ratio_by_sym: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
        for r in await conn.fetch(_RATIOS_SQL, active, end, end - RATIO_LOOKBACK):
            ratio_by_sym[str(r["symbol"])][_RATIO_METRIC_MAP[str(r["metric"])]] = dict(
                r
            )
        spot_pair_by_sym = {
            str(r["perp_symbol"]): dict(r)
            for r in await conn.fetch(_SPOT_PAIRS_SQL, active)
        }
        spot_kline_by_sym = {
            str(r["symbol"]): dict(r)
            for r in await conn.fetch(_SPOT_KLINE_SQL, active, minute)
        }

    result: dict[str, dict[str, Any]] = {}
    for sym in active:
        m, sym_candles = meta[sym], candles_by_sym.get(sym, [])
        cur_k = next((c for c in reversed(sym_candles) if c["time"] == minute), None)
        start_min = start_by_sym[sym]
        expected_k = (
            int((minute - start_min).total_seconds() // 60) + 1
            if start_min <= minute
            else 0
        )
        kline_count, cvd_val = cvd_by_sym.get(sym, (0, 0))
        oi_rows = oi_by_sym.get(sym, [])
        oi_cur = next((r for r in oi_rows if r["time"] == minute), None)
        oi_prev = next((r for r in oi_rows if r["time"] < minute), None)
        marks = mark_by_sym.get(sym, {})
        m_cur, m_prev = marks.get(minute), marks.get(minute - MINUTE)
        basis: dict[str, Any] = {}
        if m_cur is not None:
            basis["mark"] = {"close": m_cur["mark_price"], "revised": False}
            if m_cur["index_price"] is not None:
                basis["index"] = {"close": m_cur["index_price"], "revised": False}
        bk = book_by_sym.get(sym)
        result[sym] = {
            "candles": sym_candles,
            "trades": {
                "time": end,
                "trade_count": int(cur_k["trade_count"]),
                "quantity": cur_k["volume"],
                "buy_notional": cur_k["taker_buy_quote_volume"],
                "sell_notional": cur_k["quote_volume"]
                - cur_k["taker_buy_quote_volume"],
            }
            if cur_k is not None
            else None,
            "cvd": cvd_val,
            "incomplete_cvd_day": kline_count < expected_k
            or incomplete_day(co_by_sym.get(sym, ()), sym, minute),
            "oi": {
                "time": min(oi_cur["receipt_timestamp"], end),
                "open_interest": oi_cur["open_interest"],
            }
            if oi_cur is not None
            else None,
            "previous_oi": {"open_interest": oi_prev["open_interest"]}
            if oi_prev is not None
            else None,
            "oi_event_time": oi_cur["event_time"] if oi_cur is not None else None,
            "funding": _funding_obs(m_cur),
            "previous_funding": _funding_obs(m_prev),
            "basis": basis,
            "book": {**bk, "book_timestamp": min(bk["receipt_timestamp"], end)}
            if bk is not None
            else None,
            "liquidations": liq_by_sym.get(sym, dict(_EMPTY_LIQ)),
            "long_short": ratio_by_sym.get(sym, {}),
            "candles_only": candles_only(co_by_sym, sym, minute),
            "reference": False,
            "has_anomalies": False,
            "ratio_tier": str(m["ratio_tier"]),
            "tier_since": m["tier_since"],
            "funding_interval_hours": m["funding_interval_hours"],
            "spot_pair": spot_pair_by_sym.get(sym),
            "spot_kline": spot_kline_by_sym.get(sym),
        }
    return result


def _ls_max_age(minute: datetime, sources: Mapping[str, Any]) -> int:
    if sources.get("is_hot"):
        return HOT_LS_MAX_AGE
    tier_since = sources.get("tier_since")
    if sources.get("ratio_tier") == "fast" and tier_since is not None:
        m_utc = (
            minute.replace(tzinfo=timezone.utc)
            if minute.tzinfo is None
            else minute.astimezone(timezone.utc)
        )
        t_utc = (
            tier_since.replace(tzinfo=timezone.utc)
            if tier_since.tzinfo is None
            else tier_since.astimezone(timezone.utc)
        )
        if m_utc >= t_utc + FAST_TIER_GRACE:
            return FAST_LS_MAX_AGE
    return SLOW_LS_MAX_AGE


def _compute_spot_1m(
    minute_utc: datetime,
    pair: Mapping[str, Any] | None,
    kline: Mapping[str, Any] | None,
    *,
    perp_volume_usd: float | None,
    perp_close: float | None,
    is_final: bool,
) -> dict[str, Any]:
    """Compute 1m spot feature columns (NULL before S3 live cutoff)."""
    if minute_utc < get_spot_features_1m_live_start():
        return dict(_NULL_SPOT_1M)
    if pair is None or pair.get("status") not in ("VALID", "DELISTED"):
        return {**_NULL_SPOT_1M, "spot_status": "NO_SPOT_PAIR"}
    first_at = pair.get("first_kline_at")
    if first_at is not None and minute_utc < floor_minute(first_at):
        return {**_NULL_SPOT_1M, "spot_status": "NO_SPOT_PAIR"}
    delisted_at = pair.get("delisted_at")
    if delisted_at is not None and minute_utc > floor_minute(delisted_at):
        return {**_NULL_SPOT_1M, "spot_status": "NO_SPOT_PAIR"}
    if kline is None:
        return {**_NULL_SPOT_1M, "spot_status": "MISSING" if is_final else "PENDING"}

    spot_vol = float(kline["quote_volume"])
    spot_buy = float(kline["taker_buy_quote_volume"])
    spot_delta = 2.0 * spot_buy - spot_vol
    spot_trades = int(kline["trades"])
    spot_share: float | None = None
    if perp_volume_usd is not None:
        denom = spot_vol + perp_volume_usd
        if denom > 0.0:
            spot_share = spot_vol / denom
    spot_premium: float | None = None
    spot_close = float(kline["close"])
    mult = int(pair["multiplier"])
    if perp_close is not None and perp_close > 0.0 and spot_close > 0.0 and mult > 0:
        spot_premium = (perp_close / (spot_close * mult)) - 1.0
    return {
        "spot_status": "VALID",
        "spot_volume_usd": spot_vol,
        "spot_taker_buy_usd": spot_buy,
        "spot_delta_usd": spot_delta,
        "spot_trades": spot_trades,
        "spot_share": spot_share,
        "spot_premium": spot_premium,
    }


def build_feature_row(
    symbol: str,
    minute: datetime,
    sources: Mapping[str, Any],
    *,
    is_final: bool,
) -> dict[str, Any]:
    """Compute one bn.market_features_1m row using calculate_features unchanged."""
    ls_max_age = _ls_max_age(minute, sources)
    feature = calculate_features(symbol, minute, sources, 1, ls_max_age=ls_max_age)
    m_utc = (
        minute.replace(tzinfo=timezone.utc)
        if minute.tzinfo is None
        else minute.astimezone(timezone.utc)
    )
    if (
        feature.top_account_ls_status == "MISSING"
        and m_utc < get_top_account_live_start()
    ):
        feature.top_account_ls_status = "NOT_COLLECTED"
        feature.top_account_ls_ratio = None
        feature.top_account_ls_time = None
    feature.is_final = is_final
    spot_cols = _compute_spot_1m(
        m_utc,
        sources.get("spot_pair"),
        sources.get("spot_kline"),
        perp_volume_usd=feature.volume_usd,
        perp_close=feature.price_close,
        is_final=is_final,
    )
    return {
        **feature.model_dump(),
        "data_source": "live",
        "funding_interval_hours": sources.get("funding_interval_hours"),
        **spot_cols,
    }


async def upsert_minute(pool: Any, rows: Sequence[Mapping[str, Any]]) -> int:
    """Write all symbol rows for one minute in a single transactional executemany."""
    if not rows:
        return 0
    tuples = [tuple(row[c] for c in ALL_COLUMNS) for row in rows]
    async with _session(pool) as conn:
        await conn.executemany(UPSERT_SQL, tuples)
    return len(tuples)


async def compute_and_store_minute(
    pool: Any,
    minute: datetime,
    *,
    now: datetime | None = None,
    final: bool | None = None,
    symbols: Sequence[str] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    sources_by_sym = await load_minute(pool, minute, symbols=symbols)
    if final is not None:
        is_final = final
    else:
        if now is None:
            raise ValueError("compute_and_store_minute requires now or final")
        is_final = (minute + MINUTE) <= (
            now.astimezone(timezone.utc) - FEATURE_FINAL_DELAY
        )
    rows = [
        build_feature_row(sym, minute, src, is_final=is_final)
        for sym, src in sources_by_sym.items()
    ]
    await upsert_minute(pool, rows)
    return rows, sources_by_sym
