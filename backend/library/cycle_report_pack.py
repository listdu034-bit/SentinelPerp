"""Deterministic data pack builder for deep per-cycle reports (decision 79).

All numeric metrics—hourly aggregates (using oi_coin = oi_usd / price_close,
never oi_usd), contiguous non-overlapping phases (with automatic splitting when
delta oi_coin flips sign), cross-phase aggregates, major events, data-quality
gaps, and library percentile comparisons—are computed in pure Python/SQL so the
LLM writer never sums rows or invents numbers outside the pack.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from statistics import median
from typing import Any
from zoneinfo import ZoneInfo

from backend.binance.features import LIVE_HOURLY_START
from backend.features.hourly import HOUR

SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
WINDOW_PAD_HOURS = 48
PRIOR_7D_HOURS = 7 * 24
PHASE_ZIGZAG_THRESHOLD = 0.08
OI_FLIP_MIN_PCT = 0.05
BIG_HOUR_MOVE_PCT = 0.15
MAJOR_OI_SWING_PCT = 10.0
MAX_PHASES = 16
PACK_VERSION = "2.1"

FAMILY_KEYS: tuple[str, ...] = (
    "price_path",
    "volume_trades",
    "taker_cvd",
    "oi",
    "funding",
    "basis_mark_index",
    "ratios_3",
    "liquidations",
    "orderbook",
)

HOURLY_COLUMN_ORDER: tuple[str, ...] = (
    "bj",
    "o",
    "h",
    "l",
    "c",
    "amp_pct",
    "hi_m",
    "lo_m",
    "vol_m",
    "vol_coin",
    "trades",
    "ats",
    "buy_m",
    "sell_m",
    "delta_m",
    "bs_ratio",
    "cum_delta_m",
    "oi_coin",
    "oi_chg_pct",
    "oi_vol",
    "fr_pct",
    "fr_iv",
    "basis",
    "basis_min",
    "basis_max",
    "mark",
    "idx",
    "acc_s",
    "acc",
    "tpos_s",
    "tpos",
    "tacc_s",
    "tacc",
    "lliq_k",
    "sliq_k",
    "liq_n",
    "lliq_n",
    "sliq_n",
    "liq_int_pct",
    "liq_imb",
    "bid10_k",
    "bid10_min_k",
    "ask10_k",
    "ask10_min_k",
    "obi10",
    "bid_t10_k",
    "ask_t10_k",
    "obi",
    "spd",
    "spd_max",
)

PACK_FACTS: tuple[str, ...] = (
    "0.005%/4h (=0.01%/8h) 资金费率是币安中性默认值（溢价消失、合约价贴近现货），"
    "不是最低档（费率可以转负）。",
    "持仓量一律按币的个数（oi_coin = oi_usd / price_close）计量，不用美元金额。",
    "持仓量下降同时平掉一份多单和一份空单，不能单独断定为多头平仓，"
    "必须结合主动净买（delta）和基差（basis）一起判断。",
    "account_ls < 1 且 top_position_ls > 1 仅说明平均每户多单大于空单，"
    "不代表杠杆更高；account_ls 统计的是全部账户，不是仅散户。",
    "爆仓金额来自交易所限频推送，仅代表下限，不代表全部强平。",
    "所有时间均为北京时间（Asia/Shanghai）。",
)

HOURLY_1M_AGG_SQL = """
SELECT
    date_trunc('hour', time AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' AS hour,
    (array_agg(coalesce(price_open, price_close) ORDER BY time ASC) FILTER (
        WHERE coalesce(price_open, price_close) > 0
          AND coalesce(price_open, price_close) < 'Infinity'
    ))[1] AS open,
    max(coalesce(price_high, price_close)) FILTER (
        WHERE coalesce(price_high, price_close) > 0
          AND coalesce(price_high, price_close) < 'Infinity'
    ) AS high,
    min(coalesce(price_low, price_close)) FILTER (
        WHERE coalesce(price_low, price_close) > 0
          AND coalesce(price_low, price_close) < 'Infinity'
    ) AS low,
    (array_agg(price_close ORDER BY time DESC) FILTER (
        WHERE price_close > 0 AND price_close < 'Infinity'
    ))[1] AS close,
    (array_agg(time ORDER BY coalesce(price_high, price_close) DESC, time ASC) FILTER (
        WHERE coalesce(price_high, price_close) > 0
          AND coalesce(price_high, price_close) < 'Infinity'
    ))[1] AS high_minute,
    (array_agg(time ORDER BY coalesce(price_low, price_close) ASC, time ASC) FILTER (
        WHERE coalesce(price_low, price_close) > 0
          AND coalesce(price_low, price_close) < 'Infinity'
    ))[1] AS low_minute,
    CASE
        WHEN bool_and(trade_status = 'NOT_COLLECTED') THEN NULL
        ELSE coalesce(sum(volume_usd) FILTER (
            WHERE volume_usd >= 0 AND volume_usd < 'Infinity'
              AND coalesce(trade_status, 'VALID') <> 'NOT_COLLECTED'
        ), 0.0)
    END AS volume_usd,
    CASE
        WHEN bool_and(trade_status = 'NOT_COLLECTED') THEN NULL
        ELSE sum(volume) FILTER (
            WHERE volume >= 0 AND volume < 'Infinity'
              AND coalesce(trade_status, 'VALID') <> 'NOT_COLLECTED'
        )
    END AS volume_coin,
    CASE
        WHEN bool_and(trade_status = 'NOT_COLLECTED') THEN NULL
        ELSE sum(trade_count) FILTER (
            WHERE trade_count >= 0
              AND coalesce(trade_status, 'VALID') <> 'NOT_COLLECTED'
        )::bigint
    END AS trade_count,
    CASE
        WHEN bool_and(trade_status = 'NOT_COLLECTED') THEN NULL
        ELSE sum(buy_volume_usd) FILTER (
            WHERE buy_volume_usd >= 0 AND buy_volume_usd < 'Infinity'
              AND coalesce(trade_status, 'VALID') <> 'NOT_COLLECTED'
        )
    END AS buy_volume_usd,
    CASE
        WHEN bool_and(trade_status = 'NOT_COLLECTED') THEN NULL
        ELSE sum(sell_volume_usd) FILTER (
            WHERE sell_volume_usd >= 0 AND sell_volume_usd < 'Infinity'
              AND coalesce(trade_status, 'VALID') <> 'NOT_COLLECTED'
        )
    END AS sell_volume_usd,
    CASE
        WHEN bool_and(trade_status = 'NOT_COLLECTED') THEN NULL
        ELSE coalesce(sum(
            CASE
                WHEN coalesce(trade_status, 'VALID') = 'NOT_COLLECTED' THEN NULL
                WHEN buy_volume_usd IS NOT NULL AND sell_volume_usd IS NOT NULL
                     AND buy_volume_usd >= 0 AND buy_volume_usd < 'Infinity'
                     AND sell_volume_usd >= 0 AND sell_volume_usd < 'Infinity'
                    THEN buy_volume_usd - sell_volume_usd
                WHEN delta_usd IS NOT NULL AND abs(delta_usd) < 'Infinity'
                    THEN delta_usd
                ELSE 0.0
            END
        ), 0.0)
    END AS delta_usd,
    (array_agg(oi_usd / price_close ORDER BY time DESC) FILTER (
        WHERE oi_usd > 0 AND oi_usd < 'Infinity'
          AND price_close > 0 AND price_close < 'Infinity'
          AND coalesce(oi_status, 'VALID') <> 'NOT_COLLECTED'
    ))[1] AS oi_coin,
    (array_agg(funding_rate ORDER BY time DESC) FILTER (
        WHERE funding_rate IS NOT NULL AND abs(funding_rate) < 'Infinity'
          AND coalesce(funding_status, 'VALID') <> 'NOT_COLLECTED'
    ))[1] AS funding_rate,
    (array_agg(funding_interval_hours ORDER BY time DESC) FILTER (
        WHERE funding_interval_hours IS NOT NULL AND funding_interval_hours > 0
          AND coalesce(funding_status, 'VALID') <> 'NOT_COLLECTED'
    ))[1] AS funding_interval_hours,
    (array_agg(account_ls_ratio ORDER BY time ASC) FILTER (
        WHERE account_ls_ratio > 0 AND account_ls_ratio < 'Infinity'
          AND coalesce(account_ls_status, 'VALID') <> 'NOT_COLLECTED'
    ))[1] AS account_ls_start,
    (array_agg(account_ls_ratio ORDER BY time DESC) FILTER (
        WHERE account_ls_ratio > 0 AND account_ls_ratio < 'Infinity'
          AND coalesce(account_ls_status, 'VALID') <> 'NOT_COLLECTED'
    ))[1] AS account_ls,
    (array_agg(top_position_ls_ratio ORDER BY time ASC) FILTER (
        WHERE top_position_ls_ratio > 0 AND top_position_ls_ratio < 'Infinity'
          AND coalesce(top_position_ls_status, 'VALID') <> 'NOT_COLLECTED'
    ))[1] AS top_position_ls_start,
    (array_agg(top_position_ls_ratio ORDER BY time DESC) FILTER (
        WHERE top_position_ls_ratio > 0 AND top_position_ls_ratio < 'Infinity'
          AND coalesce(top_position_ls_status, 'VALID') <> 'NOT_COLLECTED'
    ))[1] AS top_position_ls,
    (array_agg(top_account_ls_ratio ORDER BY time ASC) FILTER (
        WHERE top_account_ls_ratio > 0 AND top_account_ls_ratio < 'Infinity'
          AND coalesce(top_account_ls_status, 'VALID') <> 'NOT_COLLECTED'
    ))[1] AS top_account_ls_start,
    (array_agg(top_account_ls_ratio ORDER BY time DESC) FILTER (
        WHERE top_account_ls_ratio > 0 AND top_account_ls_ratio < 'Infinity'
          AND coalesce(top_account_ls_status, 'VALID') <> 'NOT_COLLECTED'
    ))[1] AS top_account_ls,
    sum(long_liq_usd) FILTER (
        WHERE long_liq_usd >= 0 AND long_liq_usd < 'Infinity'
          AND coalesce(liq_status, 'OBSERVED') <> 'NOT_COLLECTED'
    ) AS long_liq_usd,
    sum(short_liq_usd) FILTER (
        WHERE short_liq_usd >= 0 AND short_liq_usd < 'Infinity'
          AND coalesce(liq_status, 'OBSERVED') <> 'NOT_COLLECTED'
    ) AS short_liq_usd,
    sum(liq_count) FILTER (
        WHERE liq_count >= 0
          AND coalesce(liq_status, 'OBSERVED') <> 'NOT_COLLECTED'
    )::bigint AS liq_count,
    count(*) FILTER (
        WHERE liq_status IN ('OBSERVED', 'NONE_OBSERVED')
           OR (
               liq_status IS NULL
               AND (
                   (long_liq_usd IS NOT NULL AND long_liq_usd > 0)
                   OR (short_liq_usd IS NOT NULL AND short_liq_usd > 0)
               )
           )
    )::int AS liq_minutes,
    avg(bid_depth_10bps_usd) FILTER (
        WHERE bid_depth_10bps_usd > 0 AND bid_depth_10bps_usd < 'Infinity'
          AND coalesce(book_status, 'VALID') <> 'NOT_COLLECTED'
    ) AS bid_depth_10bps_usd,
    avg(ask_depth_10bps_usd) FILTER (
        WHERE ask_depth_10bps_usd > 0 AND ask_depth_10bps_usd < 'Infinity'
          AND coalesce(book_status, 'VALID') <> 'NOT_COLLECTED'
    ) AS ask_depth_10bps_usd,
    min(bid_depth_10bps_usd) FILTER (
        WHERE bid_depth_10bps_usd > 0 AND bid_depth_10bps_usd < 'Infinity'
          AND coalesce(book_status, 'VALID') <> 'NOT_COLLECTED'
    ) AS bid_depth_10bps_usd_min,
    min(ask_depth_10bps_usd) FILTER (
        WHERE ask_depth_10bps_usd > 0 AND ask_depth_10bps_usd < 'Infinity'
          AND coalesce(book_status, 'VALID') <> 'NOT_COLLECTED'
    ) AS ask_depth_10bps_usd_min,
    avg(obi_10bps) FILTER (
        WHERE obi_10bps IS NOT NULL AND abs(obi_10bps) < 'Infinity'
          AND coalesce(obi_10bps_status, 'VALID') IN ('VALID', 'ZERO')
    ) AS obi_10bps_avg,
    avg(bid_depth_10) FILTER (
        WHERE bid_depth_10 > 0 AND bid_depth_10 < 'Infinity'
          AND coalesce(book_status, 'VALID') <> 'NOT_COLLECTED'
    ) AS bid_depth_10_avg,
    avg(ask_depth_10) FILTER (
        WHERE ask_depth_10 > 0 AND ask_depth_10 < 'Infinity'
          AND coalesce(book_status, 'VALID') <> 'NOT_COLLECTED'
    ) AS ask_depth_10_avg,
    avg(obi) FILTER (
        WHERE obi IS NOT NULL AND abs(obi) < 'Infinity'
          AND coalesce(book_status, 'VALID') <> 'NOT_COLLECTED'
    ) AS obi_avg,
    avg(spread_bps) FILTER (
        WHERE spread_bps >= 0 AND spread_bps < 'Infinity'
          AND coalesce(book_status, 'VALID') <> 'NOT_COLLECTED'
    ) AS spread_bps_avg,
    max(spread_bps) FILTER (
        WHERE spread_bps >= 0 AND spread_bps < 'Infinity'
          AND coalesce(book_status, 'VALID') <> 'NOT_COLLECTED'
    ) AS spread_bps_max,
    CASE
        WHEN bool_and(trade_status = 'NOT_COLLECTED') THEN NULL
        WHEN sum(trade_count) FILTER (
            WHERE trade_count > 0
              AND coalesce(trade_status, 'VALID') <> 'NOT_COLLECTED'
        ) > 0
        THEN sum(volume_usd) FILTER (
            WHERE volume_usd >= 0 AND volume_usd < 'Infinity'
              AND coalesce(trade_status, 'VALID') <> 'NOT_COLLECTED'
        ) / sum(trade_count) FILTER (
            WHERE trade_count > 0
              AND coalesce(trade_status, 'VALID') <> 'NOT_COLLECTED'
        )
        ELSE avg(avg_trade_size_usd) FILTER (
            WHERE avg_trade_size_usd > 0 AND avg_trade_size_usd < 'Infinity'
              AND coalesce(trade_status, 'VALID') <> 'NOT_COLLECTED'
        )
    END AS avg_trade_size_usd,
    avg(basis_mark_index_bps) FILTER (
        WHERE basis_mark_index_bps IS NOT NULL
          AND abs(basis_mark_index_bps) < 'Infinity'
          AND coalesce(basis_status, 'VALID') <> 'NOT_COLLECTED'
    ) AS basis_bps,
    min(basis_mark_index_bps) FILTER (
        WHERE basis_mark_index_bps IS NOT NULL
          AND abs(basis_mark_index_bps) < 'Infinity'
          AND coalesce(basis_status, 'VALID') <> 'NOT_COLLECTED'
    ) AS basis_bps_min,
    max(basis_mark_index_bps) FILTER (
        WHERE basis_mark_index_bps IS NOT NULL
          AND abs(basis_mark_index_bps) < 'Infinity'
          AND coalesce(basis_status, 'VALID') <> 'NOT_COLLECTED'
    ) AS basis_bps_max,
    (array_agg(mark_close ORDER BY time DESC) FILTER (
        WHERE mark_close > 0 AND mark_close < 'Infinity'
          AND coalesce(basis_status, 'VALID') <> 'NOT_COLLECTED'
    ))[1] AS mark_close,
    (array_agg(index_close ORDER BY time DESC) FILTER (
        WHERE index_close > 0 AND index_close < 'Infinity'
          AND coalesce(basis_status, 'VALID') <> 'NOT_COLLECTED'
    ))[1] AS index_close,
    count(*)::int AS minutes
FROM market_features_1m
WHERE symbol = $1
  AND time >= $2::timestamptz
  AND time < $3::timestamptz
GROUP BY 1
ORDER BY 1 ASC
"""

HOURLY_FALLBACK_SQL = """
SELECT
    hour,
    open,
    high,
    low,
    close,
    NULL::timestamptz AS high_minute,
    NULL::timestamptz AS low_minute,
    coalesce(volume_usd, 0.0) AS volume_usd,
    NULL::float8 AS volume_coin,
    NULL::bigint AS trade_count,
    NULL::float8 AS buy_volume_usd,
    NULL::float8 AS sell_volume_usd,
    coalesce(delta_usd, 0.0) AS delta_usd,
    CASE
        WHEN oi_usd > 0 AND oi_usd < 'Infinity'
         AND close > 0 AND close < 'Infinity'
        THEN oi_usd / close
        ELSE NULL
    END AS oi_coin,
    coalesce(funding_last, funding_avg) AS funding_rate,
    NULL::int AS funding_interval_hours,
    NULL::float8 AS account_ls_start,
    account_ls_last AS account_ls,
    NULL::float8 AS top_position_ls_start,
    top_position_ls_last AS top_position_ls,
    NULL::float8 AS top_account_ls_start,
    top_account_ls_last AS top_account_ls,
    long_liq_usd,
    short_liq_usd,
    liq_count,
    CASE
        WHEN (long_liq_usd IS NOT NULL AND long_liq_usd > 0)
          OR (short_liq_usd IS NOT NULL AND short_liq_usd > 0)
          OR (liq_count IS NOT NULL AND liq_count > 0)
        THEN 60
        ELSE 0
    END AS liq_minutes,
    NULL::float8 AS bid_depth_10bps_usd,
    NULL::float8 AS ask_depth_10bps_usd,
    NULL::float8 AS bid_depth_10bps_usd_min,
    NULL::float8 AS ask_depth_10bps_usd_min,
    CASE WHEN coalesce(obi_minutes, 0) > 0 THEN obi_10bps_avg ELSE NULL END
        AS obi_10bps_avg,
    NULL::float8 AS bid_depth_10_avg,
    NULL::float8 AS ask_depth_10_avg,
    NULL::float8 AS obi_avg,
    NULL::float8 AS spread_bps_avg,
    NULL::float8 AS spread_bps_max,
    NULL::float8 AS avg_trade_size_usd,
    basis_avg AS basis_bps,
    NULL::float8 AS basis_bps_min,
    NULL::float8 AS basis_bps_max,
    NULL::float8 AS mark_close,
    NULL::float8 AS index_close,
    coalesce(minutes, 0)::int AS minutes
FROM feature_hourly
WHERE symbol = $1
  AND hour >= $2::timestamptz
  AND hour < $3::timestamptz
ORDER BY hour ASC
"""

HOURLY_LIQ_SIDE_COUNTS_SQL = """
SELECT
    date_trunc('hour', time AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' AS hour,
    count(*) FILTER (WHERE side = 'sell')::bigint AS long_liq_count,
    count(*) FILTER (WHERE side = 'buy')::bigint AS short_liq_count
FROM public.bn_liquidations
WHERE symbol = $1
  AND time >= $2::timestamptz
  AND time < $3::timestamptz
GROUP BY 1
"""

SYMBOL_META_SQL = """
SELECT
    funding_interval_hours,
    funding_interval_changed_at,
    funding_cap,
    funding_floor,
    onboard_at
FROM public.bn_symbols
WHERE symbol = $1
"""

PRIOR_7D_VOL_SQL = """
SELECT volume_usd
FROM feature_hourly
WHERE symbol = $1
  AND hour >= $2::timestamptz
  AND hour < $3::timestamptz
  AND volume_usd IS NOT NULL
  AND volume_usd >= 0
  AND volume_usd < 'Infinity'
"""

LIBRARY_COHORT_METRICS_SQL = """
WITH reviewed AS (
    SELECT c.id, c.symbol, c.start_at, c.extreme_at, c.end_at
    FROM library_cycles c
    WHERE c.direction = 'up'
      AND c.status = 'complete'
      AND c.end_at IS NOT NULL
      AND EXISTS (
          SELECT 1 FROM library_cycle_reviews r
          WHERE r.cycle_id = c.id
            AND r.applied IS TRUE
            AND (
                r.verdict IN ('keep', 'adjust')
                OR (r.verdict = 'merge_next' AND (r.new_bounds->>'end_at') IS NOT NULL)
            )
      )
)
SELECT
    r.id,
    pre.oi_coin_pre,
    pre.vol_7d_mean,
    pre.acc_start,
    span.peak_oi_coin,
    span.min_acc,
    span.min_tpos,
    span.peak_vol,
    span.max_fr_pct
FROM reviewed r
LEFT JOIN LATERAL (
    SELECT
        (array_agg(fh.oi_usd / fh.close ORDER BY fh.hour DESC) FILTER (
            WHERE fh.hour < r.start_at
              AND fh.hour >= r.start_at - interval '48 hours'
              AND fh.oi_usd > 0 AND fh.oi_usd < 'Infinity'
              AND fh.close > 0 AND fh.close < 'Infinity'
        ))[1] AS oi_coin_pre,
        avg(fh.volume_usd) FILTER (
            WHERE fh.hour < r.start_at
              AND fh.hour >= r.start_at - interval '7 days'
              AND fh.volume_usd >= 0 AND fh.volume_usd < 'Infinity'
        ) AS vol_7d_mean,
        (array_agg(fh.account_ls_last ORDER BY fh.hour DESC) FILTER (
            WHERE fh.hour <= r.start_at
              AND fh.hour >= r.start_at - interval '48 hours'
              AND fh.account_ls_last > 0 AND fh.account_ls_last < 'Infinity'
        ))[1] AS acc_start
    FROM feature_hourly fh
    WHERE fh.symbol = r.symbol
      AND fh.hour >= r.start_at - interval '7 days'
      AND fh.hour <= r.start_at
) pre ON true
LEFT JOIN LATERAL (
    SELECT
        max(fh.oi_usd / fh.close) FILTER (
            WHERE fh.oi_usd > 0 AND fh.oi_usd < 'Infinity'
              AND fh.close > 0 AND fh.close < 'Infinity'
        ) AS peak_oi_coin,
        min(fh.account_ls_last) FILTER (
            WHERE fh.account_ls_last > 0 AND fh.account_ls_last < 'Infinity'
        ) AS min_acc,
        min(fh.top_position_ls_last) FILTER (
            WHERE fh.top_position_ls_last > 0 AND fh.top_position_ls_last < 'Infinity'
        ) AS min_tpos,
        max(fh.volume_usd) FILTER (
            WHERE fh.volume_usd >= 0 AND fh.volume_usd < 'Infinity'
        ) AS peak_vol,
        max(coalesce(fh.funding_last, fh.funding_avg) * 100.0) FILTER (
            WHERE coalesce(fh.funding_last, fh.funding_avg) IS NOT NULL
              AND abs(coalesce(fh.funding_last, fh.funding_avg)) < 'Infinity'
        ) AS max_fr_pct
    FROM feature_hourly fh
    WHERE fh.symbol = r.symbol
      AND fh.hour >= r.start_at
      AND fh.hour <= r.end_at
) span ON true
"""


def _as_utc(ts: datetime | str) -> datetime:
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _fmt_bj(ts: datetime, *, end_of_hour: bool = False) -> str:
    local = _as_utc(ts).astimezone(SHANGHAI_TZ)
    return local.strftime("%m-%d %H:59" if end_of_hour else "%m-%d %H:00")


def _fmt_bj_min(ts: datetime | str | None, *, time_only: bool = False) -> str | None:
    if ts is None:
        return None
    local = _as_utc(ts).astimezone(SHANGHAI_TZ)
    return local.strftime("%H:%M" if time_only else "%m-%d %H:%M")


def _fmt_cell(val: Any) -> str:
    """Render hourly/summary table cell: NOT_COLLECTED/None -> '-', never 0."""
    if val is None:
        return "-"
    return str(val)


def _row_has_book(row: Mapping[str, Any]) -> bool:
    return any(
        row.get(k) is not None
        for k in (
            "bid_depth_10bps_usd",
            "ask_depth_10bps_usd",
            "obi_10bps_avg",
            "bid_depth_10_avg",
            "ask_depth_10_avg",
            "obi_avg",
            "spread_bps_avg",
        )
    )


def _finite(val: Any) -> float | None:
    if val is None:
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _finite_pos(val: Any) -> float | None:
    num = _finite(val)
    return num if num is not None and num > 0 else None


def _round_opt(val: float | None, digits: int) -> float | None:
    if val is None or not math.isfinite(val):
        return None
    return round(val, digits)


def _price_digits(price: float) -> int:
    if price >= 1000:
        return 1
    if price >= 10:
        return 3
    if price >= 1:
        return 4
    if price >= 0.01:
        return 5
    if price >= 0.0001:
        return 7
    return 9


def _choose_oi_unit(oi_values: Sequence[float]) -> tuple[str, float]:
    if not oi_values:
        return "M", 1e6
    med = median(oi_values)
    if med >= 1e5:
        return "M", 1e6
    if med >= 1e3:
        return "K", 1e3
    return "", 1.0


def _normalize_hourly_rows(
    rows: Sequence[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], bool]:
    """Normalize hourly rows across all 9 families and report top_account_ls."""
    out: list[dict[str, Any]] = []
    has_tacc = False
    for raw in rows:
        close = _finite_pos(raw.get("close"))
        if close is None:
            continue
        hour = _as_utc(raw["hour"])
        o = _finite_pos(raw.get("open")) or close
        hi = _finite_pos(raw.get("high")) or max(o, close)
        lo = _finite_pos(raw.get("low")) or min(o, close)
        hi = max(hi, o, close)
        lo = min(lo, o, close)
        amp_pct = ((hi - lo) / lo * 100.0) if lo > 0 else None

        vol_usd_raw = _finite(raw.get("volume_usd"))
        vol_usd = max(0.0, vol_usd_raw) if vol_usd_raw is not None else None
        vol_coin_raw = _finite(raw.get("volume_coin"))
        vol_coin = max(0.0, vol_coin_raw) if vol_coin_raw is not None else None
        tc_raw = raw.get("trade_count")
        trade_count = int(tc_raw) if tc_raw is not None and int(tc_raw) >= 0 else None
        buy_raw = _finite(raw.get("buy_volume_usd"))
        sell_raw = _finite(raw.get("sell_volume_usd"))
        buy_usd = max(0.0, buy_raw) if buy_raw is not None else None
        sell_usd = max(0.0, sell_raw) if sell_raw is not None else None
        delta_usd = _finite(raw.get("delta_usd"))
        if delta_usd is None and buy_usd is not None and sell_usd is not None:
            delta_usd = buy_usd - sell_usd
        bs_ratio = (
            buy_usd / sell_usd
            if buy_usd is not None and sell_usd is not None and sell_usd > 0
            else None
        )

        oic = _finite_pos(raw.get("oi_coin"))
        if oic is None:
            oi_usd = _finite_pos(raw.get("oi_usd"))
            if oi_usd is not None:
                oic = oi_usd / close
        oi_vol_ratio: float | None = None
        if oic is not None:
            if vol_coin is not None and vol_coin > 0:
                oi_vol_ratio = oic / vol_coin
            elif vol_usd is not None and vol_usd > 0 and close > 0:
                oi_vol_ratio = (oic * close) / vol_usd

        fr = _finite(raw.get("funding_rate"))
        fr_pct = fr * 100.0 if fr is not None else _finite(raw.get("funding_pct"))
        tacc = _finite_pos(raw.get("top_account_ls"))
        tacc_start = _finite_pos(raw.get("top_account_ls_start"))
        if tacc is not None or tacc_start is not None:
            has_tacc = True

        long_liq = _finite(raw.get("long_liq_usd"))
        short_liq = _finite(raw.get("short_liq_usd"))
        liq_mins = int(raw.get("liq_minutes") or 0)
        lc_raw = raw.get("liq_count")
        if liq_mins == 0 and (
            (long_liq is not None and long_liq > 0)
            or (short_liq is not None and short_liq > 0)
            or (lc_raw is not None and int(lc_raw) > 0)
        ):
            liq_mins = 1

        if liq_mins > 0:
            lliq_usd: float | None = max(0.0, long_liq) if long_liq is not None else 0.0
            sliq_usd: float | None = (
                max(0.0, short_liq) if short_liq is not None else 0.0
            )
            lliq_cnt_raw = raw.get("long_liq_count")
            sliq_cnt_raw = raw.get("short_liq_count")
            lliq_cnt: int | None = (
                int(lliq_cnt_raw) if lliq_cnt_raw is not None else None
            )
            sliq_cnt: int | None = (
                int(sliq_cnt_raw) if sliq_cnt_raw is not None else None
            )
            if lc_raw is not None:
                liq_count: int | None = max(0, int(lc_raw))
            elif lliq_cnt is not None and sliq_cnt is not None:
                liq_count = lliq_cnt + sliq_cnt
            elif lliq_usd == 0.0 and sliq_usd == 0.0:
                liq_count = 0
            else:
                liq_count = None
            if lliq_cnt is None and sliq_cnt is None and liq_count is not None:
                if liq_count == 0:
                    lliq_cnt, sliq_cnt = 0, 0
                elif lliq_usd > 0 and sliq_usd == 0.0:
                    lliq_cnt, sliq_cnt = liq_count, 0
                elif sliq_usd > 0 and lliq_usd == 0.0:
                    lliq_cnt, sliq_cnt = 0, liq_count
            tot_liq = lliq_usd + sliq_usd
            liq_int_pct = (
                (tot_liq / vol_usd * 100.0)
                if vol_usd is not None and vol_usd > 0
                else None
            )
            liq_imb = ((sliq_usd - lliq_usd) / tot_liq) if tot_liq > 0 else None
        else:
            lliq_usd = None
            sliq_usd = None
            liq_count = None
            lliq_cnt = None
            sliq_cnt = None
            liq_int_pct = None
            liq_imb = None

        basis_avg = _finite(raw.get("basis_bps"))
        basis_min = _finite(raw.get("basis_bps_min"))
        basis_max = _finite(raw.get("basis_bps_max"))
        spread_avg = _finite(raw.get("spread_bps_avg"))
        if spread_avg is not None and spread_avg < 0:
            spread_avg = None
        spread_max = _finite(raw.get("spread_bps_max"))
        if spread_max is not None and spread_max < 0:
            spread_max = None

        entry: dict[str, Any] = {
            "hour": hour,
            "bj": _fmt_bj(hour),
            "open": o,
            "high": hi,
            "low": lo,
            "close": close,
            "amp_pct": amp_pct,
            "high_minute": _as_utc(raw["high_minute"])
            if raw.get("high_minute") is not None
            else None,
            "low_minute": _as_utc(raw["low_minute"])
            if raw.get("low_minute") is not None
            else None,
            "high_minute_bj": _fmt_bj_min(raw.get("high_minute")),
            "low_minute_bj": _fmt_bj_min(raw.get("low_minute")),
            "high_minute_hm": _fmt_bj_min(raw.get("high_minute"), time_only=True),
            "low_minute_hm": _fmt_bj_min(raw.get("low_minute"), time_only=True),
            "volume_usd": vol_usd,
            "volume_coin": vol_coin,
            "trade_count": trade_count,
            "buy_volume_usd": buy_usd,
            "sell_volume_usd": sell_usd,
            "delta_usd": delta_usd,
            "buy_sell_ratio": bs_ratio,
            "cum_delta_usd": None,
            "oi_coin": oic,
            "oi_chg_pct": None,
            "oi_vol_ratio": oi_vol_ratio,
            "funding_pct": fr_pct,
            "funding_interval_hours": (
                int(raw["funding_interval_hours"])
                if raw.get("funding_interval_hours")
                else None
            ),
            "account_ls_start": _finite_pos(raw.get("account_ls_start")),
            "account_ls": _finite_pos(raw.get("account_ls")),
            "top_position_ls_start": _finite_pos(raw.get("top_position_ls_start")),
            "top_position_ls": _finite_pos(raw.get("top_position_ls")),
            "top_account_ls_start": tacc_start,
            "top_account_ls": tacc,
            "long_liq_usd": lliq_usd,
            "short_liq_usd": sliq_usd,
            "liq_count": liq_count,
            "long_liq_count": lliq_cnt,
            "short_liq_count": sliq_cnt,
            "liq_intensity_pct": liq_int_pct,
            "liq_imbalance": liq_imb,
            "liq_minutes": liq_mins,
            "bid_depth_10bps_usd": _finite_pos(raw.get("bid_depth_10bps_usd")),
            "ask_depth_10bps_usd": _finite_pos(raw.get("ask_depth_10bps_usd")),
            "bid_depth_10bps_usd_min": _finite_pos(raw.get("bid_depth_10bps_usd_min")),
            "ask_depth_10bps_usd_min": _finite_pos(raw.get("ask_depth_10bps_usd_min")),
            "obi_10bps_avg": _finite(raw.get("obi_10bps_avg")),
            "bid_depth_10_avg": _finite_pos(raw.get("bid_depth_10_avg")),
            "ask_depth_10_avg": _finite_pos(raw.get("ask_depth_10_avg")),
            "obi_avg": _finite(raw.get("obi_avg")),
            "spread_bps_avg": spread_avg,
            "spread_bps_max": spread_max,
            "avg_trade_size_usd": _finite_pos(raw.get("avg_trade_size_usd")),
            "basis_bps": basis_avg,
            "basis_bps_min": basis_min,
            "basis_bps_max": basis_max,
            "mark_close": _finite_pos(raw.get("mark_close")),
            "index_close": _finite_pos(raw.get("index_close")),
        }
        out.append(entry)

    out.sort(key=lambda r: r["hour"])
    # Continuous cumulative delta over window (never resets at 08:00 BJ) & OI Δ%
    cum_delta = 0.0
    has_delta_yet = False
    prev_oic: float | None = None
    for entry in out:
        if entry["delta_usd"] is not None:
            cum_delta += float(entry["delta_usd"])
            has_delta_yet = True
            entry["cum_delta_usd"] = cum_delta
        elif has_delta_yet:
            entry["cum_delta_usd"] = None
        cur_oic = entry["oi_coin"]
        if cur_oic is not None and prev_oic is not None and prev_oic > 0:
            entry["oi_chg_pct"] = (float(cur_oic) / prev_oic - 1.0) * 100.0
        if cur_oic is not None:
            prev_oic = float(cur_oic)
    return out, has_tacc


def _zigzag_close_indices(
    rows: Sequence[Mapping[str, Any]],
    start_idx: int,
    *,
    threshold: float = PHASE_ZIGZAG_THRESHOLD,
) -> list[int]:
    """Return swing-point indices on hourly closes within [start_idx, len-1]."""
    n = len(rows)
    if start_idx >= n - 1:
        return []
    pivots: list[int] = []
    mode: str | None = None
    hi_idx = lo_idx = start_idx
    hi_p = lo_p = float(rows[start_idx]["close"])
    for idx in range(start_idx + 1, n):
        c = float(rows[idx]["close"])
        if c > hi_p:
            hi_idx, hi_p = idx, c
        if c < lo_p:
            lo_idx, lo_p = idx, c
        if (
            mode in (None, "up")
            and c <= hi_p * (1.0 - threshold)
            and (mode == "up" or hi_p >= lo_p * (1.0 + threshold))
        ):
            if mode is None and lo_idx < hi_idx:
                pivots.append(lo_idx)
            pivots.append(hi_idx)
            mode = "down"
            lo_idx, lo_p = idx, c
        elif (
            mode in (None, "down")
            and c >= lo_p * (1.0 + threshold)
            and (mode == "down" or lo_p <= hi_p * (1.0 - threshold))
        ):
            if mode is None and hi_idx < lo_idx:
                pivots.append(hi_idx)
            pivots.append(lo_idx)
            mode = "up"
            hi_idx, hi_p = idx, c
    return pivots


def _oi_flip_split_index(
    rows: Sequence[Mapping[str, Any]],
    a: int,
    b: int,
    *,
    min_pct: float = OI_FLIP_MIN_PCT,
) -> int | None:
    """Split [a, b] at an interior oi_coin turning point where delta oi_coin flips sign.

    Returns index m (a <= m < b) so [a..m] and [m+1..b] have opposite oi_coin moves
    each >= min_pct (e.g. crash unwind -17.7% followed by fresh shorts +12.5%).
    """
    if b - a + 1 < 4:
        return None
    prev_oic = (
        rows[a - 1]["oi_coin"] if a > 0 and rows[a - 1]["oi_coin"] is not None else None
    )
    if prev_oic is None:
        prev_oic = rows[a]["oi_coin"]
    end_oic = rows[b]["oi_coin"]
    if prev_oic is None or end_oic is None or prev_oic <= 0:
        return None

    interior = [
        (idx, float(rows[idx]["oi_coin"]))
        for idx in range(a, b)
        if rows[idx]["oi_coin"] is not None and float(rows[idx]["oi_coin"]) > 0
    ]
    if not interior:
        return None

    # Candidate 1: V-trough in oi_coin (drop >= min_pct then rise >= min_pct)
    min_idx, min_val = min(interior, key=lambda pair: pair[1])
    trough_score = 0.0
    if (
        (min_val / prev_oic - 1.0) <= -min_pct
        and (end_oic / min_val - 1.0) >= min_pct
        and a <= min_idx < b
    ):
        trough_score = abs(min_val / prev_oic - 1.0) + abs(end_oic / min_val - 1.0)

    # Candidate 2: Peak in oi_coin (rise >= min_pct then drop >= min_pct)
    max_idx, max_val = max(interior, key=lambda pair: pair[1])
    peak_score = 0.0
    if (
        (max_val / prev_oic - 1.0) >= min_pct
        and (end_oic / max_val - 1.0) <= -min_pct
        and a <= max_idx < b
    ):
        peak_score = abs(max_val / prev_oic - 1.0) + abs(end_oic / max_val - 1.0)

    if trough_score <= 0 and peak_score <= 0:
        return None
    return min_idx if trough_score >= peak_score else max_idx


def split_contiguous_phases(
    rows: Sequence[Mapping[str, Any]],
    cycle: Mapping[str, Any],
    *,
    zigzag_threshold: float = PHASE_ZIGZAG_THRESHOLD,
    max_phases: int = MAX_PHASES,
) -> list[tuple[int, int]]:
    """Partition hourly rows into contiguous, non-overlapping index spans [a, b].

    Covers 100% of rows[0..len-1] with anchors at start_at, extreme_at/top_at,
    and end_at/low_at (if complete), zigzag close swings (>= 8%), and automatic
    sub-splits whenever delta oi_coin flips sign inside a phase.
    """
    n = len(rows)
    if n == 0:
        return []
    if n == 1:
        return [(0, 0)]

    start_at = _as_utc(cycle["start_at"])
    top_at = _as_utc(cycle.get("top_at") or cycle["extreme_at"])
    end_at = _as_utc(cycle["end_at"]) if cycle.get("end_at") is not None else None

    def _nearest_idx(target: datetime) -> int:
        return min(
            range(n),
            key=lambda i: abs((rows[i]["hour"] - target).total_seconds()),
        )

    start_idx = next((i for i, r in enumerate(rows) if r["hour"] >= start_at), 0)
    top_idx = _nearest_idx(top_at)
    end_idx = _nearest_idx(end_at) if end_at is not None else None

    # Build phase end-indices (inclusive). Pre-start base ends at start_idx - 1.
    protected_ends: set[int] = set()
    ends: set[int] = {n - 1}
    if start_idx > 0:
        ends.add(start_idx - 1)
        protected_ends.add(start_idx - 1)
    if top_idx < n - 1:
        ends.add(top_idx)
        protected_ends.add(top_idx)
    if end_idx is not None and end_idx < n - 1:
        ends.add(end_idx)
        protected_ends.add(end_idx)

    # Add zigzag close swing pivots inside [start_idx, n-1]
    for pidx in _zigzag_close_indices(rows, start_idx, threshold=zigzag_threshold):
        if pidx >= start_idx and pidx < n - 1:
            ends.add(pidx)

    # Also keep single-hour big-move explosions (e.g. >= 15% V-reversal) distinct
    for idx in range(max(1, start_idx), n):
        prev_c = float(rows[idx - 1]["close"])
        cur_c = float(rows[idx]["close"])
        if prev_c > 0 and abs(cur_c / prev_c - 1.0) >= BIG_HOUR_MOVE_PCT:
            if idx - 1 >= start_idx:
                ends.add(idx - 1)
            if idx < n - 1:
                ends.add(idx)

    def _to_spans(end_set: set[int]) -> list[tuple[int, int]]:
        ordered = sorted(e for e in end_set if 0 <= e < n)
        if not ordered or ordered[-1] != n - 1:
            ordered.append(n - 1)
        spans: list[tuple[int, int]] = []
        cur_start = 0
        for e in ordered:
            if e < cur_start:
                continue
            spans.append((cur_start, e))
            cur_start = e + 1
        return spans

    # Auto-split phases where delta oi_coin flips sign inside the phase (Advisor rev 2)
    spans = _to_spans(ends)
    split_spans: list[tuple[int, int]] = []
    for a, b in spans:
        if a < start_idx:
            split_spans.append((a, b))
            continue
        split_at = _oi_flip_split_index(rows, a, b)
        if split_at is not None:
            split_spans.append((a, split_at))
            split_spans.append((split_at + 1, b))
            protected_ends.add(split_at)
        else:
            split_spans.append((a, b))

    # Cap total phases at max_phases by merging smallest non-protected adjacent pair
    while len(split_spans) > max_phases:
        best_idx = None
        best_cost = float("inf")
        for idx in range(len(split_spans) - 1):
            a1, b1 = split_spans[idx]
            a2, b2 = split_spans[idx + 1]
            if b1 in protected_ends:
                continue
            c_lo = min(float(rows[i]["close"]) for i in range(a1, b2 + 1))
            c_hi = max(float(rows[i]["close"]) for i in range(a1, b2 + 1))
            amp = (c_hi / c_lo - 1.0) if c_lo > 0 else 0.0
            length_penalty = (b2 - a1 + 1) * 0.002
            cost = amp + length_penalty
            if cost < best_cost:
                best_cost = cost
                best_idx = idx
        if best_idx is None:
            break
        a1, _ = split_spans[best_idx]
        _, b2 = split_spans[best_idx + 1]
        split_spans[best_idx : best_idx + 2] = [(a1, b2)]

    return split_spans


def _summarize_phase(
    phase_id: str,
    rows: Sequence[Mapping[str, Any]],
    a: int,
    b: int,
    *,
    oi_unit: str,
    oi_div: float,
    price_digits: int,
    include_liq_book: bool,
    has_tacc: bool,
) -> dict[str, Any]:
    """Compute exact pack.py-style summary for contiguous rows[a..b]."""
    seg = rows[a : b + 1]
    prev = rows[a - 1] if a > 0 else None

    px_start = float(prev["close"]) if prev is not None else float(seg[0]["open"])
    px_end = float(seg[-1]["close"])
    px_chg = (px_end / px_start - 1.0) * 100.0 if px_start > 0 else 0.0
    hi_row = max(seg, key=lambda r: float(r["high"]))
    lo_row = min(seg, key=lambda r: float(r["low"]))
    amp_pct = (
        ((float(hi_row["high"]) - float(lo_row["low"])) / float(lo_row["low"]) * 100.0)
        if float(lo_row["low"]) > 0
        else None
    )

    oic_vals = [(r["bj"], float(r["oi_coin"])) for r in seg if r["oi_coin"] is not None]
    prev_oic = (
        float(prev["oi_coin"])
        if prev is not None and prev["oi_coin"] is not None
        else (oic_vals[0][1] if oic_vals else None)
    )
    end_oic = oic_vals[-1][1] if oic_vals else None
    oic_chg = (
        (end_oic / prev_oic - 1.0) * 100.0
        if prev_oic is not None and end_oic is not None and prev_oic > 0
        else None
    )
    oic_max = max(oic_vals, key=lambda x: x[1]) if oic_vals else None
    oic_min = min(oic_vals, key=lambda x: x[1]) if oic_vals else None
    oi_vol_vals = [
        float(r["oi_vol_ratio"]) for r in seg if r.get("oi_vol_ratio") is not None
    ]

    vol_rows = [r for r in seg if r["volume_usd"] is not None]
    vol_sum_usd = sum(float(r["volume_usd"]) for r in vol_rows)
    vol_sum_m = vol_sum_usd / 1e6
    vol_max_row = (
        max(vol_rows, key=lambda r: float(r["volume_usd"])) if vol_rows else seg[0]
    )
    vol_coin_vals = [
        float(r["volume_coin"]) for r in seg if r.get("volume_coin") is not None
    ]
    vol_coin_sum = sum(vol_coin_vals) if vol_coin_vals else None
    tc_vals = [int(r["trade_count"]) for r in seg if r.get("trade_count") is not None]
    tc_sum = sum(tc_vals) if tc_vals else None
    buy_vals = [
        float(r["buy_volume_usd"]) for r in seg if r.get("buy_volume_usd") is not None
    ]
    sell_vals = [
        float(r["sell_volume_usd"]) for r in seg if r.get("sell_volume_usd") is not None
    ]
    buy_sum_usd = sum(buy_vals) if buy_vals else None
    sell_sum_usd = sum(sell_vals) if sell_vals else None
    bs_ratio_phase = (
        (buy_sum_usd / sell_sum_usd)
        if buy_sum_usd is not None and sell_sum_usd is not None and sell_sum_usd > 0
        else None
    )
    delta_vals = [float(r["delta_usd"]) for r in seg if r["delta_usd"] is not None]
    delta_sum_m = sum(delta_vals) / 1e6 if delta_vals else 0.0
    cum_delta_vals = [
        float(r["cum_delta_usd"]) for r in seg if r.get("cum_delta_usd") is not None
    ]
    cum_delta_start_m = (
        float(prev["cum_delta_usd"]) / 1e6
        if prev is not None and prev.get("cum_delta_usd") is not None
        else (cum_delta_vals[0] / 1e6 if cum_delta_vals else None)
    )
    cum_delta_end_m = cum_delta_vals[-1] / 1e6 if cum_delta_vals else None

    fr_vals = [
        (r["bj"], float(r["funding_pct"])) for r in seg if r["funding_pct"] is not None
    ]
    prev_fr = (
        float(prev["funding_pct"])
        if prev is not None and prev["funding_pct"] is not None
        else (fr_vals[0][1] if fr_vals else None)
    )
    end_fr = fr_vals[-1][1] if fr_vals else None
    fr_max = max(fr_vals, key=lambda x: x[1]) if fr_vals else None
    fr_min = min(fr_vals, key=lambda x: x[1]) if fr_vals else None
    fr_ivs = [
        int(r["funding_interval_hours"])
        for r in seg
        if r.get("funding_interval_hours")
    ]

    acc_vals = [
        (r["bj"], float(r["account_ls"])) for r in seg if r["account_ls"] is not None
    ]
    prev_acc = (
        float(prev["account_ls"])
        if prev is not None and prev["account_ls"] is not None
        else (
            float(seg[0]["account_ls_start"])
            if seg[0].get("account_ls_start") is not None
            else (acc_vals[0][1] if acc_vals else None)
        )
    )
    end_acc = acc_vals[-1][1] if acc_vals else None
    acc_min = min(acc_vals, key=lambda x: x[1]) if acc_vals else None
    acc_max = max(acc_vals, key=lambda x: x[1]) if acc_vals else None

    tpos_vals = [
        (r["bj"], float(r["top_position_ls"]))
        for r in seg
        if r["top_position_ls"] is not None
    ]
    prev_tpos = (
        float(prev["top_position_ls"])
        if prev is not None and prev["top_position_ls"] is not None
        else (
            float(seg[0]["top_position_ls_start"])
            if seg[0].get("top_position_ls_start") is not None
            else (tpos_vals[0][1] if tpos_vals else None)
        )
    )
    end_tpos = tpos_vals[-1][1] if tpos_vals else None
    tpos_min = min(tpos_vals, key=lambda x: x[1]) if tpos_vals else None
    tpos_max = max(tpos_vals, key=lambda x: x[1]) if tpos_vals else None

    ats_vals = [
        float(r["avg_trade_size_usd"])
        for r in seg
        if r["avg_trade_size_usd"] is not None
    ]
    ats_phase = (
        (vol_sum_usd / tc_sum)
        if tc_sum and tc_sum > 0 and vol_rows
        else (sum(ats_vals) / len(ats_vals) if ats_vals else None)
    )
    basis_avgs = [float(r["basis_bps"]) for r in seg if r["basis_bps"] is not None]
    basis_mins = [
        float(r["basis_bps_min"])
        if r.get("basis_bps_min") is not None
        else float(r["basis_bps"])
        for r in seg
        if r.get("basis_bps_min") is not None or r["basis_bps"] is not None
    ]
    basis_maxs = [
        float(r["basis_bps_max"])
        if r.get("basis_bps_max") is not None
        else float(r["basis_bps"])
        for r in seg
        if r.get("basis_bps_max") is not None or r["basis_bps"] is not None
    ]
    mark_closes = [
        float(r["mark_close"]) for r in seg if r.get("mark_close") is not None
    ]
    index_closes = [
        float(r["index_close"]) for r in seg if r.get("index_close") is not None
    ]

    phase: dict[str, Any] = {
        "id": phase_id,
        "start_utc": seg[0]["hour"].isoformat(),
        "end_utc": seg[-1]["hour"].isoformat(),
        "start_bj": _fmt_bj(seg[0]["hour"], end_of_hour=False),
        "end_bj": _fmt_bj(seg[-1]["hour"], end_of_hour=True),
        "hours": len(seg),
        "price": {
            "start": round(px_start, price_digits),
            "end": round(px_end, price_digits),
            "chg_pct": round(px_chg, 1),
            "amp_pct": _round_opt(amp_pct, 1),
            "high": round(float(hi_row["high"]), price_digits),
            "high_at": hi_row["bj"],
            "high_minute_bj": hi_row.get("high_minute_bj"),
            "low": round(float(lo_row["low"]), price_digits),
            "low_at": lo_row["bj"],
            "low_minute_bj": lo_row.get("low_minute_bj"),
        },
        "oi_coin": {
            "unit": oi_unit,
            "start": _round_opt(prev_oic / oi_div if prev_oic is not None else None, 2),
            "end": _round_opt(end_oic / oi_div if end_oic is not None else None, 2),
            "chg_pct": _round_opt(oic_chg, 1),
            "max": _round_opt(oic_max[1] / oi_div if oic_max else None, 2),
            "max_at": oic_max[0] if oic_max else None,
            "min": _round_opt(oic_min[1] / oi_div if oic_min else None, 2),
            "min_at": oic_min[0] if oic_min else None,
            "oi_vol_ratio": _round_opt(
                sum(oi_vol_vals) / len(oi_vol_vals) if oi_vol_vals else None, 2
            ),
        },
        "volume_m": round(vol_sum_m, 2),
        "volume_per_h_m": round(vol_sum_m / len(seg), 2),
        "volume_max_m": round(float(vol_max_row["volume_usd"] or 0.0) / 1e6, 2),
        "volume_max_at": vol_max_row["bj"],
        "volume_coin": _round_opt(
            vol_coin_sum / oi_div if vol_coin_sum is not None else None, 2
        ),
        "volume_coin_unit": oi_unit,
        "trade_count": tc_sum,
        "buy_vol_m": _round_opt(
            buy_sum_usd / 1e6 if buy_sum_usd is not None else None, 2
        ),
        "sell_vol_m": _round_opt(
            sell_sum_usd / 1e6 if sell_sum_usd is not None else None, 2
        ),
        "buy_sell_ratio": _round_opt(bs_ratio_phase, 3),
        "delta_m": round(delta_sum_m, 2),
        "cum_delta_start_m": _round_opt(cum_delta_start_m, 2),
        "cum_delta_end_m": _round_opt(cum_delta_end_m, 2),
        "funding_pct": {
            "start": _round_opt(prev_fr, 4),
            "end": _round_opt(end_fr, 4),
            "max": _round_opt(fr_max[1] if fr_max else None, 4),
            "max_at": fr_max[0] if fr_max else None,
            "min": _round_opt(fr_min[1] if fr_min else None, 4),
            "min_at": fr_min[0] if fr_min else None,
            "interval_h": fr_ivs[-1] if fr_ivs else None,
        },
        "account_ls": {
            "start": _round_opt(prev_acc, 3),
            "end": _round_opt(end_acc, 3),
            "min": _round_opt(acc_min[1] if acc_min else None, 3),
            "min_at": acc_min[0] if acc_min else None,
            "max": _round_opt(acc_max[1] if acc_max else None, 3),
            "max_at": acc_max[0] if acc_max else None,
        },
        "top_position_ls": {
            "start": _round_opt(prev_tpos, 3),
            "end": _round_opt(end_tpos, 3),
            "min": _round_opt(tpos_min[1] if tpos_min else None, 3),
            "min_at": tpos_min[0] if tpos_min else None,
            "max": _round_opt(tpos_max[1] if tpos_max else None, 3),
            "max_at": tpos_max[0] if tpos_max else None,
        },
        "avg_trade_size_usd": _round_opt(ats_phase, 1),
        "basis_bps_avg": _round_opt(
            sum(basis_avgs) / len(basis_avgs) if basis_avgs else None, 1
        ),
        "basis_bps_min": _round_opt(min(basis_mins) if basis_mins else None, 1),
        "basis_bps_max": _round_opt(max(basis_maxs) if basis_maxs else None, 1),
        "mark_close": round(mark_closes[-1], price_digits) if mark_closes else None,
        "index_close": round(index_closes[-1], price_digits) if index_closes else None,
    }

    if has_tacc:
        tacc_vals = [
            (r["bj"], float(r["top_account_ls"]))
            for r in seg
            if r["top_account_ls"] is not None
        ]
        prev_tacc = (
            float(prev["top_account_ls"])
            if prev is not None and prev["top_account_ls"] is not None
            else (
                float(seg[0]["top_account_ls_start"])
                if seg[0].get("top_account_ls_start") is not None
                else (tacc_vals[0][1] if tacc_vals else None)
            )
        )
        phase["top_account_ls"] = {
            "start": _round_opt(prev_tacc, 3),
            "end": _round_opt(tacc_vals[-1][1] if tacc_vals else None, 3),
            "min": _round_opt(
                min(tacc_vals, key=lambda x: x[1])[1] if tacc_vals else None, 3
            ),
            "max": _round_opt(
                max(tacc_vals, key=lambda x: x[1])[1] if tacc_vals else None, 3
            ),
        }

    if include_liq_book:
        liq_rows = [r for r in seg if r["liq_minutes"] > 0]
        if liq_rows:
            lliq_usd = sum(float(r["long_liq_usd"] or 0.0) for r in liq_rows)
            sliq_usd = sum(float(r["short_liq_usd"] or 0.0) for r in liq_rows)
            liq_vol_usd = sum(float(r["volume_usd"] or 0.0) for r in liq_rows)
            max_s = max(liq_rows, key=lambda r: float(r["short_liq_usd"] or 0.0))
            max_l = max(liq_rows, key=lambda r: float(r["long_liq_usd"] or 0.0))
            lc_list = [
                int(r["liq_count"]) for r in liq_rows if r.get("liq_count") is not None
            ]
            llc_list = [
                int(r["long_liq_count"])
                for r in liq_rows
                if r.get("long_liq_count") is not None
            ]
            slc_list = [
                int(r["short_liq_count"])
                for r in liq_rows
                if r.get("short_liq_count") is not None
            ]
            tot_liq = lliq_usd + sliq_usd
            phase["long_liq_k"] = round(lliq_usd / 1e3, 1)
            phase["short_liq_k"] = round(sliq_usd / 1e3, 1)
            phase["liq_count"] = sum(lc_list) if lc_list else None
            phase["long_liq_count"] = (
                sum(llc_list) if len(llc_list) == len(liq_rows) else None
            )
            phase["short_liq_count"] = (
                sum(slc_list) if len(slc_list) == len(liq_rows) else None
            )
            phase["long_liq_vol_pct"] = (
                round(lliq_usd / liq_vol_usd * 100.0, 2) if liq_vol_usd > 0 else None
            )
            phase["short_liq_vol_pct"] = (
                round(sliq_usd / liq_vol_usd * 100.0, 2) if liq_vol_usd > 0 else None
            )
            phase["liq_intensity_pct"] = (
                round(tot_liq / liq_vol_usd * 100.0, 2) if liq_vol_usd > 0 else None
            )
            phase["liq_imbalance"] = (
                round((sliq_usd - lliq_usd) / tot_liq, 3) if tot_liq > 0 else None
            )
            phase["max_short_liq_k"] = round(
                float(max_s["short_liq_usd"] or 0.0) / 1e3, 1
            )
            phase["max_short_liq_at"] = max_s["bj"]
            phase["max_long_liq_k"] = round(
                float(max_l["long_liq_usd"] or 0.0) / 1e3, 1
            )
            phase["max_long_liq_at"] = max_l["bj"]
        else:
            phase["long_liq_k"] = None
            phase["short_liq_k"] = None
            phase["liq_count"] = None
            phase["long_liq_count"] = None
            phase["short_liq_count"] = None
            phase["long_liq_vol_pct"] = None
            phase["short_liq_vol_pct"] = None
            phase["liq_intensity_pct"] = None
            phase["liq_imbalance"] = None
            phase["max_short_liq_k"] = None
            phase["max_short_liq_at"] = None
            phase["max_long_liq_k"] = None
            phase["max_long_liq_at"] = None

        bids = [
            float(r["bid_depth_10bps_usd"])
            for r in seg
            if r["bid_depth_10bps_usd"] is not None
        ]
        asks = [
            float(r["ask_depth_10bps_usd"])
            for r in seg
            if r["ask_depth_10bps_usd"] is not None
        ]
        bids_min = [
            float(r["bid_depth_10bps_usd_min"])
            for r in seg
            if r.get("bid_depth_10bps_usd_min") is not None
        ]
        asks_min = [
            float(r["ask_depth_10bps_usd_min"])
            for r in seg
            if r.get("ask_depth_10bps_usd_min") is not None
        ]
        obi10s = [
            float(r["obi_10bps_avg"]) for r in seg if r.get("obi_10bps_avg") is not None
        ]
        bid_t10 = [
            float(r["bid_depth_10_avg"])
            for r in seg
            if r.get("bid_depth_10_avg") is not None
        ]
        ask_t10 = [
            float(r["ask_depth_10_avg"])
            for r in seg
            if r.get("ask_depth_10_avg") is not None
        ]
        obis = [float(r["obi_avg"]) for r in seg if r.get("obi_avg") is not None]
        spds = [
            float(r["spread_bps_avg"])
            for r in seg
            if r.get("spread_bps_avg") is not None
        ]
        spd_maxs = [
            float(r["spread_bps_max"])
            for r in seg
            if r.get("spread_bps_max") is not None
        ]
        phase["bid_depth_10bps_k"] = _round_opt(
            (sum(bids) / len(bids)) / 1e3 if bids else None, 1
        )
        phase["ask_depth_10bps_k"] = _round_opt(
            (sum(asks) / len(asks)) / 1e3 if asks else None, 1
        )
        phase["bid_depth_10bps_min_k"] = _round_opt(
            min(bids_min) / 1e3 if bids_min else None, 1
        )
        phase["ask_depth_10bps_min_k"] = _round_opt(
            min(asks_min) / 1e3 if asks_min else None, 1
        )
        phase["obi_10bps_avg"] = _round_opt(
            sum(obi10s) / len(obi10s) if obi10s else None, 3
        )
        phase["bid_depth_10_k"] = _round_opt(
            (sum(bid_t10) / len(bid_t10)) / 1e3 if bid_t10 else None, 1
        )
        phase["ask_depth_10_k"] = _round_opt(
            (sum(ask_t10) / len(ask_t10)) / 1e3 if ask_t10 else None, 1
        )
        phase["obi_avg"] = _round_opt(sum(obis) / len(obis) if obis else None, 3)
        phase["spread_bps_avg"] = _round_opt(sum(spds) / len(spds) if spds else None, 2)
        phase["spread_bps_max"] = _round_opt(max(spd_maxs) if spd_maxs else None, 2)

    return phase


def _rank_metric(
    value: float | None,
    cohort_values: Sequence[float],
    *,
    higher_is_more_extreme: bool,
) -> dict[str, Any]:
    """Compute tie-safe midpoint percentile rank & more-extreme count in cohort."""
    valid_r = [
        round(float(v), 4)
        for v in cohort_values
        if v is not None and math.isfinite(float(v))
    ]
    if value is None or not math.isfinite(value) or not valid_r:
        return {
            "value": _round_opt(value, 4),
            "cohort_n": len(valid_r),
            "median": _round_opt(median(valid_r) if valid_r else None, 4),
            "more_extreme_count": None,
            "percentile": None,
        }
    val_r = round(float(value), 4)
    if higher_is_more_extreme:
        more_extreme = sum(1 for v in valid_r if v > val_r)
        less_extreme = sum(1 for v in valid_r if v < val_r)
    else:
        more_extreme = sum(1 for v in valid_r if v < val_r)
        less_extreme = sum(1 for v in valid_r if v > val_r)
    eq = sum(1 for v in valid_r if v == val_r)
    pct = (less_extreme + 0.5 * eq) / len(valid_r) * 100.0
    return {
        "value": val_r,
        "cohort_n": len(valid_r),
        "median": round(median(valid_r), 4),
        "more_extreme_count": more_extreme,
        "percentile": round(pct, 1),
    }


def _plain_metric_label(metric_key: str, entry: Mapping[str, Any]) -> str:
    """Format a plain Chinese label for ratio/level library-comparison metrics."""
    val = entry.get("value")
    med = entry.get("median")
    if metric_key == "peak_oi_coin_vs_pre_start":
        if val is None:
            return "峰值持仓(币)相对起涨前倍数：无"
        med_s = f"（库中位 {med:.2f} 倍）" if med is not None else ""
        return f"峰值持仓(币)达到起涨前的 {val:.2f} 倍{med_s}"
    if metric_key == "min_account_ls_vs_start":
        if val is None:
            return "最低账户多空比相对起点：无"
        pct = round(val * 100.0)
        med_s = f"（库中位 {round(med * 100.0)}%）" if med is not None else ""
        return f"最低账户多空比只有起点的 {pct}%{med_s}"
    if metric_key == "min_top_position_ls":
        if val is None:
            return "最低大户持仓比：无"
        med_s = f"（库中位 {med:.3f}）" if med is not None else ""
        return f"最低大户持仓比 {val:.3f}{med_s}"
    if metric_key == "peak_volume_vs_prior_7d_mean":
        if val is None:
            return "峰值小时成交相对前7日均值：无"
        med_s = f"（库中位 {med:.1f} 倍）" if med is not None else ""
        return f"峰值小时成交达到前7日均值的 {val:.1f} 倍{med_s}"
    if metric_key == "max_funding_pct":
        if val is None:
            return "周期最高资金费率：无"
        med_s = f"（库中位 {med:.4f}%）" if med is not None else ""
        return f"周期最高资金费率 {val:.4f}%{med_s}"
    return metric_key


def _compute_library_comparison(
    cycle_metrics: Mapping[str, float | None],
    cohort_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Compare cycle metrics against reviewed (keep/adjust) Binance cycles."""
    oi_ratios: list[float] = []
    acc_ratios: list[float] = []
    min_tpos_vals: list[float] = []
    vol_ratios: list[float] = []
    max_fr_vals: list[float] = []

    for row in cohort_rows:
        oi_pre = _finite_pos(row.get("oi_coin_pre"))
        oi_peak = _finite_pos(row.get("peak_oi_coin"))
        if oi_pre and oi_peak:
            oi_ratios.append(oi_peak / oi_pre)
        acc_s = _finite_pos(row.get("acc_start"))
        acc_m = _finite_pos(row.get("min_acc"))
        if acc_s and acc_m:
            acc_ratios.append(acc_m / acc_s)
        tpos_m = _finite_pos(row.get("min_tpos"))
        if tpos_m is not None:
            min_tpos_vals.append(tpos_m)
        vol_base = _finite_pos(row.get("vol_7d_mean"))
        vol_peak = _finite_pos(row.get("peak_vol"))
        if vol_base and vol_peak:
            vol_ratios.append(vol_peak / vol_base)
        fr_max = _finite(row.get("max_fr_pct"))
        if fr_max is not None:
            max_fr_vals.append(fr_max)

    specs = (
        ("peak_oi_coin_vs_pre_start", oi_ratios, True),
        ("min_account_ls_vs_start", acc_ratios, False),
        ("min_top_position_ls", min_tpos_vals, False),
        ("peak_volume_vs_prior_7d_mean", vol_ratios, True),
        ("max_funding_pct", max_fr_vals, True),
    )
    out: dict[str, Any] = {"reviewed_count": len(cohort_rows)}
    for key, cohort_vals, higher in specs:
        entry = _rank_metric(
            cycle_metrics.get(key),
            cohort_vals,
            higher_is_more_extreme=higher,
        )
        if key == "min_account_ls_vs_start" and entry["value"] is not None:
            entry["pct_of_start"] = round(float(entry["value"]) * 100.0, 1)
            if entry["median"] is not None:
                entry["median_pct_of_start"] = round(float(entry["median"]) * 100.0, 1)
        entry["plain_label"] = _plain_metric_label(key, entry)
        out[key] = entry
    return out


def _collect_major_events(
    rows: Sequence[Mapping[str, Any]],
    *,
    oi_div: float,
    oi_unit: str,
    include_liq_book: bool,
) -> dict[str, Any]:
    """Identify notable single-hour events for writer and auditor verification."""
    oi_swings: list[dict[str, Any]] = []
    for idx in range(1, len(rows)):
        prev_oic = rows[idx - 1]["oi_coin"]
        cur_oic = rows[idx]["oi_coin"]
        if prev_oic is not None and cur_oic is not None and prev_oic > 0:
            chg = (float(cur_oic) / float(prev_oic) - 1.0) * 100.0
            if abs(chg) >= MAJOR_OI_SWING_PCT:
                oi_swings.append(
                    {
                        "at_bj": rows[idx]["bj"],
                        "oi_coin_before": round(float(prev_oic) / oi_div, 2),
                        "oi_coin_after": round(float(cur_oic) / oi_div, 2),
                        "chg_pct": round(chg, 1),
                        "unit": oi_unit,
                    }
                )
    oi_swings.sort(key=lambda e: abs(e["chg_pct"]), reverse=True)

    events: dict[str, Any] = {
        "oi_coin_swings_gt10pct": oi_swings[:8],
    }
    if include_liq_book:
        sliq_hours = [
            {
                "at_bj": r["bj"],
                "short_liq_k": round(float(r["short_liq_usd"]) / 1e3, 1),
            }
            for r in rows
            if r["liq_minutes"] > 0
            and r["short_liq_usd"] is not None
            and float(r["short_liq_usd"]) > 0
        ]
        sliq_hours.sort(key=lambda e: e["short_liq_k"], reverse=True)
        lliq_hours = [
            {
                "at_bj": r["bj"],
                "long_liq_k": round(float(r["long_liq_usd"]) / 1e3, 1),
            }
            for r in rows
            if r["liq_minutes"] > 0
            and r["long_liq_usd"] is not None
            and float(r["long_liq_usd"]) > 0
        ]
        lliq_hours.sort(key=lambda e: e["long_liq_k"], reverse=True)
        events["top_short_liq_hours"] = sliq_hours[:5]
        events["top_long_liq_hours"] = lliq_hours[:5]
    return events


def _rolling_2h_windows(
    span_rows: Sequence[Mapping[str, Any]],
) -> list[tuple[datetime, float]]:
    """Return equal-width 2h rolling volume_usd sums inside ``span_rows``.

    Each window ``(end_hour, sum_usd)`` sums two consecutive 1-hour bars
    ``[end_hour - 1h, end_hour)`` and ``[end_hour, end_hour + 1h)`` both
    strictly within ``span_rows`` (no cross-boundary or unequal-width windows).
    """
    vol_by_hour = {
        r["hour"]: float(r["volume_usd"])
        for r in span_rows
        if r["volume_usd"] is not None
    }
    windows: list[tuple[datetime, float]] = []
    for r in span_rows:
        h = r["hour"]
        prev_h = h - HOUR
        if h in vol_by_hour and prev_h in vol_by_hour:
            windows.append((h, vol_by_hour[prev_h] + vol_by_hour[h]))
    return windows


def _compute_structural_events(
    rows: Sequence[Mapping[str, Any]],
    *,
    start_at: datetime,
    interval_h: int,
    symbol_meta: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Build structural events header: interval switches, cap/floor hits, onboard_at."""
    meta = symbol_meta or {}
    onboard_raw = meta.get("onboard_at")
    onboard_utc = _as_utc(onboard_raw) if onboard_raw is not None else None
    days_since_onboard = (
        round((start_at - onboard_utc).total_seconds() / 86400.0, 1)
        if onboard_utc is not None
        else None
    )

    changed_raw = meta.get("funding_interval_changed_at")
    changed_utc = _as_utc(changed_raw) if changed_raw is not None else None
    win_lo = rows[0]["hour"] if rows else start_at
    win_hi = (rows[-1]["hour"] + HOUR) if rows else start_at
    changed_in_window = bool(
        changed_utc is not None and win_lo <= changed_utc <= win_hi
    )

    transitions: list[dict[str, Any]] = []
    prev_iv: int | None = None
    for r in rows:
        cur_iv = r.get("funding_interval_hours")
        if cur_iv:
            cur_iv_int = int(cur_iv)
            if prev_iv is not None and cur_iv_int != prev_iv:
                transitions.append(
                    {"at_bj": r["bj"], "from_h": prev_iv, "to_h": cur_iv_int}
                )
            prev_iv = cur_iv_int

    cap_raw = _finite(meta.get("funding_cap"))
    floor_raw = _finite(meta.get("funding_floor"))
    cap_pct = round(cap_raw * 100.0, 4) if cap_raw is not None else None
    floor_pct = round(floor_raw * 100.0, 4) if floor_raw is not None else None

    cap_hits: list[dict[str, Any]] = []
    floor_hits: list[dict[str, Any]] = []
    for r in rows:
        fr_pct = r.get("funding_pct")
        if fr_pct is None:
            continue
        fr_f = float(fr_pct)
        if cap_pct is not None and cap_pct > 0 and fr_f >= cap_pct * 0.99:
            cap_hits.append({"at_bj": r["bj"], "fr_pct": round(fr_f, 4)})
        if floor_pct is not None and floor_pct < 0 and fr_f <= floor_pct * 0.99:
            floor_hits.append({"at_bj": r["bj"], "fr_pct": round(fr_f, 4)})

    return {
        "onboard_at_bj": _fmt_bj_min(onboard_utc),
        "days_since_onboard": days_since_onboard,
        "funding_interval_hours": interval_h,
        "funding_interval_changed_at_bj": _fmt_bj_min(changed_utc),
        "funding_interval_changed_in_window": changed_in_window,
        "funding_interval_transitions": transitions,
        "funding_cap_pct": cap_pct,
        "funding_floor_pct": floor_pct,
        "funding_cap_hits": cap_hits[:12],
        "funding_floor_hits": floor_hits[:12],
    }


def _compute_coverage(
    rows: Sequence[Mapping[str, Any]],
    hourly_full: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Compute per-family coverage & drop ONLY columns that are 100% NOT_COLLECTED."""
    total = len(rows)

    def _fam_stat(covered: int) -> dict[str, Any]:
        if total == 0 or covered == 0:
            status = "not_collected"
        elif covered >= total:
            status = "full"
        else:
            status = "partial"
        return {"covered_hours": covered, "total_hours": total, "status": status}

    families = {
        "price_path": _fam_stat(sum(1 for r in rows if r.get("close") is not None)),
        "volume_trades": _fam_stat(
            sum(
                1
                for r in rows
                if r.get("volume_usd") is not None or r.get("volume_coin") is not None
            )
        ),
        "taker_cvd": _fam_stat(
            sum(
                1
                for r in rows
                if r.get("delta_usd") is not None
                or r.get("buy_volume_usd") is not None
            )
        ),
        "oi": _fam_stat(sum(1 for r in rows if r.get("oi_coin") is not None)),
        "funding": _fam_stat(sum(1 for r in rows if r.get("funding_pct") is not None)),
        "basis_mark_index": _fam_stat(
            sum(
                1
                for r in rows
                if r.get("basis_bps") is not None or r.get("mark_close") is not None
            )
        ),
        "ratios_3": _fam_stat(
            sum(
                1
                for r in rows
                if r.get("account_ls") is not None
                or r.get("top_position_ls") is not None
                or r.get("top_account_ls") is not None
            )
        ),
        "liquidations": _fam_stat(sum(1 for r in rows if r.get("liq_minutes", 0) > 0)),
        "orderbook": _fam_stat(sum(1 for r in rows if _row_has_book(r))),
    }

    kept: list[str] = []
    dropped: list[str] = []
    for col in HOURLY_COLUMN_ORDER:
        if col == "bj" or any(item.get(col) is not None for item in hourly_full):
            kept.append(col)
        else:
            dropped.append(col)

    return {
        "families": families,
        "kept_columns": kept,
        "dropped_columns": dropped,
    }


def _compute_2h_volume_metrics(
    rows: Sequence[Mapping[str, Any]],
    *,
    start_at: datetime,
    top_at: datetime,
    end_at: datetime | None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Compute equal-width 2h volume figures for start_to_top and fall aggregates."""
    pre_24h_lo = start_at - timedelta(hours=24)
    pre_24h_rows = [r for r in rows if pre_24h_lo <= r["hour"] < start_at]
    top_rows = [r for r in rows if start_at <= r["hour"] <= top_at]
    fall_rows = [
        r
        for r in rows
        if r["hour"] > top_at and (end_at is None or r["hour"] <= end_at)
    ]

    pre_windows = _rolling_2h_windows(pre_24h_rows)
    pre_2h_usd = median(v for _, v in pre_windows) if pre_windows else None

    rise_windows = _rolling_2h_windows(top_rows)
    if rise_windows:
        peak_hour, peak_2h_usd = max(rise_windows, key=lambda pair: pair[1])
        peak_2h_at_bj: str | None = _fmt_bj(peak_hour, end_of_hour=True)
    else:
        peak_2h_usd = None
        peak_2h_at_bj = None

    top_push_2h_usd: float | None = None
    if top_rows:
        top_bar_hour = top_rows[-1]["hour"]
        top_vol_map = {
            r["hour"]: float(r["volume_usd"])
            for r in top_rows
            if r["volume_usd"] is not None
        }
        prev_h = top_bar_hour - HOUR
        if top_bar_hour in top_vol_map and prev_h in top_vol_map:
            top_push_2h_usd = top_vol_map[prev_h] + top_vol_map[top_bar_hour]

    top_vs_peak_ratio = (
        round(top_push_2h_usd / peak_2h_usd, 2)
        if top_push_2h_usd is not None and peak_2h_usd and peak_2h_usd > 0
        else None
    )
    pre_to_peak_x = (
        round(peak_2h_usd / pre_2h_usd, 1)
        if peak_2h_usd is not None and pre_2h_usd and pre_2h_usd > 0
        else None
    )

    fall_windows = _rolling_2h_windows(fall_rows)
    fall_2h_usd = median(v for _, v in fall_windows) if fall_windows else None
    fall_vs_peak_ratio = (
        round(fall_2h_usd / peak_2h_usd, 2)
        if fall_2h_usd is not None and peak_2h_usd and peak_2h_usd > 0
        else None
    )

    s2t_vol = {
        "pre_rise_vol_2h_m": _round_opt(
            pre_2h_usd / 1e6 if pre_2h_usd is not None else None, 2
        ),
        "peak_vol_2h_m": _round_opt(
            peak_2h_usd / 1e6 if peak_2h_usd is not None else None, 2
        ),
        "peak_vol_2h_at_bj": peak_2h_at_bj,
        "pre_to_peak_vol_x": pre_to_peak_x,
        "top_push_vol_2h_m": _round_opt(
            top_push_2h_usd / 1e6 if top_push_2h_usd is not None else None, 2
        ),
        "top_vs_peak_vol_2h_ratio": top_vs_peak_ratio,
    }
    fall_vol = {
        "fall_vol_2h_median_m": _round_opt(
            fall_2h_usd / 1e6 if fall_2h_usd is not None else None, 2
        ),
        "fall_vs_peak_vol_ratio": fall_vs_peak_ratio,
    }
    return s2t_vol, fall_vol


def build_cycle_report_pack_from_rows(
    cycle: Mapping[str, Any],
    raw_hourly_rows: Sequence[Mapping[str, Any]],
    *,
    prior_7d_vols: Sequence[float] = (),
    library_cohort: Sequence[Mapping[str, Any]] = (),
    has_1m: bool = True,
    funding_interval_hours: int | None = None,
    symbol_meta: Mapping[str, Any] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Build complete deterministic report data pack from normalized hourly rows."""
    as_of = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    rows, has_tacc = _normalize_hourly_rows(raw_hourly_rows)
    start_at = _as_utc(cycle["start_at"])
    top_at = _as_utc(cycle.get("top_at") or cycle["extreme_at"])
    end_at = _as_utc(cycle["end_at"]) if cycle.get("end_at") is not None else None

    # Data quality flags (code-assigned, per-hour liq/book availability)
    data_quality: list[str] = ["full_1m" if has_1m else "hourly_only"]
    cycle_rows = [
        r
        for r in rows
        if r["hour"] >= start_at and (end_at is None or r["hour"] <= end_at)
    ] or rows
    liq_present = [r for r in cycle_rows if r["liq_minutes"] > 0]
    book_present = [r for r in cycle_rows if _row_has_book(r)]
    liq_window = [r for r in rows if r["liq_minutes"] > 0]
    book_window = [r for r in rows if _row_has_book(r)]
    liq_first_bj = liq_window[0]["bj"] if liq_window else None
    book_first_bj = book_window[0]["bj"] if book_window else None
    liq_partial = bool(liq_present) and (
        len(liq_present) < len(cycle_rows) or len(liq_window) < len(rows)
    )
    book_partial = bool(book_present) and (
        len(book_present) < len(cycle_rows) or len(book_window) < len(rows)
    )

    if not liq_present:
        data_quality.append("no_liq")
    elif liq_partial and liq_first_bj is not None:
        data_quality.append(f"no_liq_before:{liq_first_bj}")
    if not book_present:
        data_quality.append("no_book")
    elif book_partial and book_first_bj is not None:
        data_quality.append(f"no_book_before:{book_first_bj}")
    if not has_tacc:
        data_quality.append("no_tacc")

    # Keep mode='light' only when the cycle has NO liq AND NO book at all
    light_mode = not liq_present and not book_present
    mode = "light" if light_mode else "full"
    include_liq_book = mode == "full"

    # Resolve funding interval once at header
    interval_h = funding_interval_hours
    if interval_h is None:
        for r in reversed(rows):
            if r["funding_interval_hours"]:
                interval_h = int(r["funding_interval_hours"])
                break
    if interval_h is None:
        interval_h = 8

    oic_all = [float(r["oi_coin"]) for r in rows if r["oi_coin"] is not None]
    oi_unit, oi_div = _choose_oi_unit(oic_all)
    ref_price = float(cycle.get("start_price") or (rows[0]["close"] if rows else 1.0))
    p_digits = _price_digits(ref_price)

    spans = split_contiguous_phases(rows, cycle)
    phases = [
        _summarize_phase(
            f"P{idx}",
            rows,
            a,
            b,
            oi_unit=oi_unit,
            oi_div=oi_div,
            price_digits=p_digits,
            include_liq_book=include_liq_book,
            has_tacc=has_tacc,
        )
        for idx, (a, b) in enumerate(spans, start=1)
    ]

    # Cross-phase aggregates (Advisor Review 2: one-liner & current state cite these!)
    pre_rows = [r for r in rows if r["hour"] < start_at]
    pre_ref = pre_rows[-1] if pre_rows else (rows[0] if rows else None)
    start_row = next((r for r in rows if r["hour"] >= start_at), pre_ref)
    top_rows = [r for r in rows if start_at <= r["hour"] <= top_at]
    post_top_rows = [
        r
        for r in rows
        if r["hour"] > top_at and (end_at is None or r["hour"] <= end_at)
    ]
    latest_row = rows[-1] if rows else None

    vol_7d_vals = [float(v) for v in prior_7d_vols if v is not None and v >= 0]
    vol_7d_mean_m = (sum(vol_7d_vals) / len(vol_7d_vals) / 1e6) if vol_7d_vals else None
    vol_7d_med_m = (median(vol_7d_vals) / 1e6) if vol_7d_vals else None
    pre_48_vols = [
        float(r["volume_usd"]) for r in pre_rows if r["volume_usd"] is not None
    ]
    pre_48_med_m = (median(pre_48_vols) / 1e6) if pre_48_vols else None

    oi_pre = float(pre_ref["oi_coin"]) if pre_ref and pre_ref["oi_coin"] else None
    px_pre = float(pre_ref["close"]) if pre_ref else None
    acc_pre = (
        float(pre_ref["account_ls"])
        if pre_ref and pre_ref["account_ls"] is not None
        else (
            float(start_row["account_ls"])
            if start_row and start_row["account_ls"] is not None
            else None
        )
    )
    tpos_pre = (
        float(pre_ref["top_position_ls"])
        if pre_ref and pre_ref["top_position_ls"] is not None
        else None
    )

    fallback_top = (
        max(float(r["high"]) for r in top_rows)
        if top_rows
        else (float(rows[0]["close"]) if rows else 1.0)
    )
    top_price = float(
        cycle.get("top_price") or cycle.get("extreme_price") or fallback_top
    )
    start_price = float(cycle["start_price"])
    top_oics = [float(r["oi_coin"]) for r in top_rows if r["oi_coin"] is not None]
    cycle_oics = [float(r["oi_coin"]) for r in cycle_rows if r["oi_coin"] is not None]
    peak_oic_cycle = max(cycle_oics) if cycle_oics else None
    top_oic_end = top_oics[-1] if top_oics else None
    cycle_accs = [
        float(r["account_ls"]) for r in cycle_rows if r["account_ls"] is not None
    ]
    cycle_tpos = [
        float(r["top_position_ls"])
        for r in cycle_rows
        if r["top_position_ls"] is not None
    ]
    cycle_frs = [
        float(r["funding_pct"]) for r in cycle_rows if r["funding_pct"] is not None
    ]
    peak_vol_usd = (
        max(
            (float(r["volume_usd"]) for r in cycle_rows if r["volume_usd"] is not None),
            default=None,
        )
        if cycle_rows
        else None
    )

    s2t_vol_2h, fall_vol_2h = _compute_2h_volume_metrics(
        rows, start_at=start_at, top_at=top_at, end_at=end_at
    )

    top_liq_rows = [r for r in top_rows if r["liq_minutes"] > 0]
    top_book_rows = [r for r in top_rows if _row_has_book(r)]
    start_to_top: dict[str, Any] = {
        "start_bj": _fmt_bj(start_at),
        "top_bj": _fmt_bj(top_at),
        "price_start": round(start_price, p_digits),
        "price_top": round(top_price, p_digits),
        "price_chg_pct": round((top_price / start_price - 1.0) * 100.0, 1)
        if start_price > 0
        else None,
        "oi_coin_start": _round_opt(oi_pre / oi_div if oi_pre else None, 2),
        "oi_coin_top": _round_opt(top_oic_end / oi_div if top_oic_end else None, 2),
        "oi_coin_chg_pct": _round_opt(
            (top_oic_end / oi_pre - 1.0) * 100.0 if oi_pre and top_oic_end else None,
            1,
        ),
        "oi_coin_peak_ratio": _round_opt(
            peak_oic_cycle / oi_pre if oi_pre and peak_oic_cycle else None, 2
        ),
        "vol_sum_m": round(
            sum(float(r["volume_usd"] or 0.0) for r in top_rows) / 1e6, 2
        ),
        "delta_sum_m": round(
            sum(float(r["delta_usd"] or 0.0) for r in top_rows) / 1e6, 2
        ),
        **s2t_vol_2h,
        "has_liq": bool(top_liq_rows),
        "has_book": bool(top_book_rows),
    }
    if include_liq_book:
        if top_liq_rows:
            s2t_sliq = sum(float(r["short_liq_usd"] or 0.0) for r in top_liq_rows)
            s2t_lliq = sum(float(r["long_liq_usd"] or 0.0) for r in top_liq_rows)
            s2t_lvol = sum(float(r["volume_usd"] or 0.0) for r in top_liq_rows)
            start_to_top["short_liq_k"] = round(s2t_sliq / 1e3, 1)
            start_to_top["long_liq_k"] = round(s2t_lliq / 1e3, 1)
            start_to_top["short_liq_vol_pct"] = (
                round(s2t_sliq / s2t_lvol * 100.0, 2) if s2t_lvol > 0 else None
            )
            start_to_top["long_liq_vol_pct"] = (
                round(s2t_lliq / s2t_lvol * 100.0, 2) if s2t_lvol > 0 else None
            )
        else:
            start_to_top["short_liq_k"] = None
            start_to_top["long_liq_k"] = None
            start_to_top["short_liq_vol_pct"] = None
            start_to_top["long_liq_vol_pct"] = None

    post_top_oic_end = (
        next(
            (
                float(r["oi_coin"])
                for r in reversed(post_top_rows)
                if r["oi_coin"] is not None
            ),
            None,
        )
        if post_top_rows
        else None
    )
    post_top_px_end = float(post_top_rows[-1]["close"]) if post_top_rows else None
    post_liq_rows = [r for r in post_top_rows if r["liq_minutes"] > 0]
    post_book_rows = [r for r in post_top_rows if _row_has_book(r)]
    top_to_latest: dict[str, Any] = {
        "top_bj": _fmt_bj(top_at),
        "end_bj": _fmt_bj(post_top_rows[-1]["hour"], end_of_hour=True)
        if post_top_rows
        else None,
        "price_top": round(top_price, p_digits),
        "price_end": round(post_top_px_end, p_digits)
        if post_top_px_end is not None
        else None,
        "price_chg_pct": _round_opt(
            (post_top_px_end / top_price - 1.0) * 100.0
            if post_top_px_end is not None and top_price > 0
            else None,
            1,
        ),
        "oi_coin_top": _round_opt(top_oic_end / oi_div if top_oic_end else None, 2),
        "oi_coin_end": _round_opt(
            post_top_oic_end / oi_div if post_top_oic_end else None, 2
        ),
        "oi_coin_chg_pct": _round_opt(
            (post_top_oic_end / top_oic_end - 1.0) * 100.0
            if top_oic_end and post_top_oic_end
            else None,
            1,
        ),
        "vol_sum_m": round(
            sum(float(r["volume_usd"] or 0.0) for r in post_top_rows) / 1e6, 2
        ),
        "delta_sum_m": round(
            sum(float(r["delta_usd"] or 0.0) for r in post_top_rows) / 1e6, 2
        ),
        **fall_vol_2h,
        "has_liq": bool(post_liq_rows),
        "has_book": bool(post_book_rows),
    }
    if include_liq_book:
        if post_liq_rows:
            t2l_sliq = sum(float(r["short_liq_usd"] or 0.0) for r in post_liq_rows)
            t2l_lliq = sum(float(r["long_liq_usd"] or 0.0) for r in post_liq_rows)
            t2l_lvol = sum(float(r["volume_usd"] or 0.0) for r in post_liq_rows)
            top_to_latest["short_liq_k"] = round(t2l_sliq / 1e3, 1)
            top_to_latest["long_liq_k"] = round(t2l_lliq / 1e3, 1)
            top_to_latest["short_liq_vol_pct"] = (
                round(t2l_sliq / t2l_lvol * 100.0, 2) if t2l_lvol > 0 else None
            )
            top_to_latest["long_liq_vol_pct"] = (
                round(t2l_lliq / t2l_lvol * 100.0, 2) if t2l_lvol > 0 else None
            )
        else:
            top_to_latest["short_liq_k"] = None
            top_to_latest["long_liq_k"] = None
            top_to_latest["short_liq_vol_pct"] = None
            top_to_latest["long_liq_vol_pct"] = None

    latest_oic = (
        float(latest_row["oi_coin"])
        if latest_row and latest_row["oi_coin"] is not None
        else None
    )
    latest_px = float(latest_row["close"]) if latest_row else None
    current_state: dict[str, Any] = {
        "as_of_bj": _fmt_bj(latest_row["hour"], end_of_hour=True)
        if latest_row
        else _fmt_bj(as_of),
        "price": round(latest_px, p_digits) if latest_px is not None else None,
        "vs_start_pct": _round_opt(
            (latest_px / start_price - 1.0) * 100.0
            if latest_px is not None and start_price > 0
            else None,
            1,
        ),
        "vs_top_pct": _round_opt(
            (latest_px / top_price - 1.0) * 100.0
            if latest_px is not None and top_price > 0
            else None,
            1,
        ),
        "oi_coin": _round_opt(latest_oic / oi_div if latest_oic else None, 2),
        "oi_coin_unit": oi_unit,
        "oi_coin_vs_pre_start_pct": _round_opt(
            (latest_oic / oi_pre - 1.0) * 100.0 if latest_oic and oi_pre else None, 1
        ),
        "funding_pct": _round_opt(latest_row["funding_pct"] if latest_row else None, 4),
        "account_ls": _round_opt(latest_row["account_ls"] if latest_row else None, 3),
        "top_position_ls": _round_opt(
            latest_row["top_position_ls"] if latest_row else None, 3
        ),
        "basis_bps": _round_opt(latest_row["basis_bps"] if latest_row else None, 1),
    }

    own_lib_metrics = {
        "peak_oi_coin_vs_pre_start": (
            peak_oic_cycle / oi_pre if oi_pre and peak_oic_cycle else None
        ),
        "min_account_ls_vs_start": (
            min(cycle_accs) / acc_pre if acc_pre and cycle_accs else None
        ),
        "min_top_position_ls": min(cycle_tpos) if cycle_tpos else None,
        "peak_volume_vs_prior_7d_mean": (
            peak_vol_usd / (vol_7d_mean_m * 1e6)
            if peak_vol_usd is not None and vol_7d_mean_m and vol_7d_mean_m > 0
            else None
        ),
        "max_funding_pct": max(cycle_frs) if cycle_frs else None,
    }
    library_comparison = _compute_library_comparison(own_lib_metrics, library_cohort)
    major_events = _collect_major_events(
        rows, oi_div=oi_div, oi_unit=oi_unit, include_liq_book=include_liq_book
    )

    structural_events = _compute_structural_events(
        rows,
        start_at=start_at,
        interval_h=interval_h,
        symbol_meta=symbol_meta,
    )

    # Full-family hourly table; drop ONLY columns that are 100% NOT_COLLECTED (None).
    hourly_full: list[dict[str, Any]] = []
    for r in rows:
        item: dict[str, Any] = {
            "bj": r["bj"],
            "o": round(float(r["open"]), p_digits),
            "h": round(float(r["high"]), p_digits),
            "l": round(float(r["low"]), p_digits),
            "c": round(float(r["close"]), p_digits),
            "amp_pct": _round_opt(r.get("amp_pct"), 1),
            "hi_m": r.get("high_minute_hm"),
            "lo_m": r.get("low_minute_hm"),
            "vol_m": _round_opt(
                float(r["volume_usd"]) / 1e6 if r["volume_usd"] is not None else None,
                2,
            ),
            "vol_coin": _round_opt(
                float(r["volume_coin"]) / oi_div
                if r.get("volume_coin") is not None
                else None,
                2,
            ),
            "trades": r.get("trade_count"),
            "ats": _round_opt(r["avg_trade_size_usd"], 1),
            "buy_m": _round_opt(
                float(r["buy_volume_usd"]) / 1e6
                if r.get("buy_volume_usd") is not None
                else None,
                2,
            ),
            "sell_m": _round_opt(
                float(r["sell_volume_usd"]) / 1e6
                if r.get("sell_volume_usd") is not None
                else None,
                2,
            ),
            "delta_m": _round_opt(
                float(r["delta_usd"]) / 1e6 if r["delta_usd"] is not None else None,
                2,
            ),
            "bs_ratio": _round_opt(r.get("buy_sell_ratio"), 2),
            "cum_delta_m": _round_opt(
                float(r["cum_delta_usd"]) / 1e6
                if r.get("cum_delta_usd") is not None
                else None,
                2,
            ),
            "oi_coin": _round_opt(
                float(r["oi_coin"]) / oi_div if r["oi_coin"] is not None else None, 2
            ),
            "oi_chg_pct": _round_opt(r.get("oi_chg_pct"), 1),
            "oi_vol": _round_opt(r.get("oi_vol_ratio"), 2),
            "fr_pct": _round_opt(r["funding_pct"], 4),
            "fr_iv": r.get("funding_interval_hours"),
            "basis": _round_opt(r["basis_bps"], 1),
            "basis_min": _round_opt(r.get("basis_bps_min"), 1),
            "basis_max": _round_opt(r.get("basis_bps_max"), 1),
            "mark": round(float(r["mark_close"]), p_digits)
            if r.get("mark_close") is not None
            else None,
            "idx": round(float(r["index_close"]), p_digits)
            if r.get("index_close") is not None
            else None,
            "acc_s": _round_opt(r.get("account_ls_start"), 3),
            "acc": _round_opt(r["account_ls"], 3),
            "tpos_s": _round_opt(r.get("top_position_ls_start"), 3),
            "tpos": _round_opt(r["top_position_ls"], 3),
            "tacc_s": _round_opt(r.get("top_account_ls_start"), 3),
            "tacc": _round_opt(r["top_account_ls"], 3),
            "lliq_k": (
                round(float(r["long_liq_usd"] or 0.0) / 1e3, 1)
                if r["liq_minutes"] > 0
                else None
            ),
            "sliq_k": (
                round(float(r["short_liq_usd"] or 0.0) / 1e3, 1)
                if r["liq_minutes"] > 0
                else None
            ),
            "liq_n": r.get("liq_count") if r["liq_minutes"] > 0 else None,
            "lliq_n": r.get("long_liq_count") if r["liq_minutes"] > 0 else None,
            "sliq_n": r.get("short_liq_count") if r["liq_minutes"] > 0 else None,
            "liq_int_pct": _round_opt(r.get("liq_intensity_pct"), 2)
            if r["liq_minutes"] > 0
            else None,
            "liq_imb": _round_opt(r.get("liq_imbalance"), 2)
            if r["liq_minutes"] > 0
            else None,
            "bid10_k": _round_opt(
                float(r["bid_depth_10bps_usd"]) / 1e3
                if r["bid_depth_10bps_usd"] is not None
                else None,
                1,
            ),
            "bid10_min_k": _round_opt(
                float(r["bid_depth_10bps_usd_min"]) / 1e3
                if r.get("bid_depth_10bps_usd_min") is not None
                else None,
                1,
            ),
            "ask10_k": _round_opt(
                float(r["ask_depth_10bps_usd"]) / 1e3
                if r["ask_depth_10bps_usd"] is not None
                else None,
                1,
            ),
            "ask10_min_k": _round_opt(
                float(r["ask_depth_10bps_usd_min"]) / 1e3
                if r.get("ask_depth_10bps_usd_min") is not None
                else None,
                1,
            ),
            "obi10": _round_opt(r.get("obi_10bps_avg"), 3),
            "bid_t10_k": _round_opt(
                float(r["bid_depth_10_avg"]) / 1e3
                if r.get("bid_depth_10_avg") is not None
                else None,
                1,
            ),
            "ask_t10_k": _round_opt(
                float(r["ask_depth_10_avg"]) / 1e3
                if r.get("ask_depth_10_avg") is not None
                else None,
                1,
            ),
            "obi": _round_opt(r.get("obi_avg"), 3),
            "spd": _round_opt(r.get("spread_bps_avg"), 2),
            "spd_max": _round_opt(r.get("spread_bps_max"), 2),
        }
        hourly_full.append(item)

    coverage = _compute_coverage(rows, hourly_full)
    kept_cols = coverage["kept_columns"]
    hourly_compact = [{k: item.get(k) for k in kept_cols} for item in hourly_full]

    max_hi_row = max(cycle_rows, key=lambda r: float(r["high"])) if cycle_rows else None
    cycle_max_high = (
        round(float(max_hi_row["high"]), p_digits) if max_hi_row is not None else None
    )
    cycle_max_high_at = max_hi_row["bj"] if max_hi_row is not None else None

    return {
        "pack_version": PACK_VERSION,
        "cycle_id": int(cycle["id"]),
        "symbol": str(cycle["symbol"]),
        "coin": str(cycle["symbol"]).removesuffix("-USDT-SWAP"),
        "status": str(cycle["status"]),
        "mode": mode,
        "timezone": "Asia/Shanghai",
        "generated_at_bj": _fmt_bj(as_of),
        "funding_interval_hours": interval_h,
        "oi_coin_unit": oi_unit,
        "window": {
            "start_bj": rows[0]["bj"] if rows else _fmt_bj(start_at),
            "end_bj": _fmt_bj(rows[-1]["hour"], end_of_hour=True)
            if rows
            else _fmt_bj(as_of),
            "hours": len(rows),
            "cycle_start_bj": _fmt_bj(start_at),
            "cycle_top_bj": _fmt_bj(top_at),
            "cycle_end_bj": _fmt_bj(end_at) if end_at is not None else None,
            "cycle_max_high": cycle_max_high,
            "cycle_max_high_at": cycle_max_high_at,
            "cycle_high_exceeds_top": (
                bool(
                    cycle_max_high is not None
                    and top_price > 0
                    and cycle_max_high > top_price * 1.005
                )
            ),
        },
        "structural_events": structural_events,
        "coverage": coverage,
        "data_quality": data_quality,
        "data_gaps": {
            "has_1m": has_1m,
            "has_liq": bool(liq_present),
            "liq_first_at_bj": liq_first_bj,
            "liq_partial": liq_partial,
            "has_book": bool(book_present),
            "book_first_at_bj": book_first_bj,
            "book_partial": book_partial,
            "has_top_account_ls": has_tacc,
            "pre_live_cutoff_utc": LIVE_HOURLY_START.isoformat(),
        },
        "facts": list(PACK_FACTS),
        "aggregates": {
            "pre_start_base": {
                "vol_7d_mean_m": _round_opt(vol_7d_mean_m, 2),
                "vol_7d_median_m": _round_opt(vol_7d_med_m, 2),
                "pre_48h_vol_median_m": _round_opt(pre_48_med_m, 2),
                "price_pre_start": round(px_pre, p_digits)
                if px_pre is not None
                else None,
                "oi_coin_pre_start": _round_opt(
                    oi_pre / oi_div if oi_pre is not None else None, 2
                ),
                "account_ls_pre_start": _round_opt(acc_pre, 3),
                "top_position_ls_pre_start": _round_opt(tpos_pre, 3),
            },
            "start_to_top": start_to_top,
            "top_to_latest": top_to_latest,
            "current_state": current_state,
        },
        "phases": phases,
        "major_events": major_events,
        "library_comparison": library_comparison,
        "hourly": hourly_compact,
    }


async def build_cycle_report_pack(
    conn: Any,
    cycle: Mapping[str, Any],
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Query bn.market_features_1m (+ fallback, raw liq sides, symbol meta) & build."""
    as_of = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    symbol = str(cycle["symbol"])
    start_at = _as_utc(cycle["start_at"])
    end_at = _as_utc(cycle["end_at"]) if cycle.get("end_at") is not None else None

    win_start = start_at - timedelta(hours=WINDOW_PAD_HOURS)
    win_end_raw = (
        min(as_of, end_at + timedelta(hours=WINDOW_PAD_HOURS))
        if end_at is not None
        else as_of
    )
    # Include the full hour containing win_end_raw
    win_end = win_end_raw.replace(minute=0, second=0, microsecond=0) + HOUR

    rows_1m = await conn.fetch(HOURLY_1M_AGG_SQL, symbol, win_start, win_end)
    if rows_1m:
        raw_rows = [dict(r) for r in rows_1m]
        has_1m = True
    else:
        rows_fh = await conn.fetch(HOURLY_FALLBACK_SQL, symbol, win_start, win_end)
        raw_rows = [dict(r) for r in rows_fh]
        has_1m = False

    if raw_rows and await conn.fetchval(
        "SELECT to_regclass('public.bn_liquidations') IS NOT NULL"
    ):
        liq_side_rows = await conn.fetch(
            HOURLY_LIQ_SIDE_COUNTS_SQL, symbol, win_start, win_end
        )
        side_by_hour = {
            _as_utc(r["hour"]): (int(r["long_liq_count"]), int(r["short_liq_count"]))
            for r in liq_side_rows
        }
        if side_by_hour:
            for row in raw_rows:
                pair = side_by_hour.get(_as_utc(row["hour"]))
                if pair is not None:
                    row["long_liq_count"], row["short_liq_count"] = pair

    prior_vols = [
        float(r["volume_usd"])
        for r in await conn.fetch(
            PRIOR_7D_VOL_SQL,
            symbol,
            start_at - timedelta(hours=PRIOR_7D_HOURS),
            start_at,
        )
    ]

    funding_interval = None
    symbol_meta: dict[str, Any] | None = None
    if await conn.fetchval("SELECT to_regclass('public.bn_symbols') IS NOT NULL"):
        meta_row = await conn.fetchrow(SYMBOL_META_SQL, symbol)
        if meta_row is not None:
            symbol_meta = dict(meta_row)
            iv = symbol_meta.get("funding_interval_hours")
            if iv is not None and int(iv) > 0:
                funding_interval = int(iv)

    cohort_rows = [dict(r) for r in await conn.fetch(LIBRARY_COHORT_METRICS_SQL)]

    return build_cycle_report_pack_from_rows(
        cycle,
        raw_rows,
        prior_7d_vols=prior_vols,
        library_cohort=cohort_rows,
        has_1m=has_1m,
        funding_interval_hours=funding_interval,
        symbol_meta=symbol_meta,
        now=as_of,
    )


def _fmt_num(val: Any, suffix: str = "") -> str:
    if val is None:
        return "无"
    return f"{val}{suffix}"


def format_pack_for_prompt(pack: Mapping[str, Any]) -> str:
    """Render deterministic pack JSON into compact readable text for Claude prompts."""
    lines: list[str] = []
    unit = pack.get("oi_coin_unit", "M")
    iv_h = pack.get("funding_interval_hours", 8)
    win = pack["window"]
    gaps = pack["data_gaps"]
    mode = pack["mode"]

    lines.append(
        f"# 数据包：{pack['coin']}（{pack['symbol']}）· 周期 {pack['cycle_id']} · "
        f"状态={pack['status']} · 模式={mode}"
    )
    lines.append(
        f"时间范围（北京时间）：{win['start_bj']} → {win['end_bj']}"
        f"（共 {win['hours']} 小时）；起涨 {win['cycle_start_bj']}，"
        f"见顶 {win['cycle_top_bj']}"
        + (f"，结束 {win['cycle_end_bj']}" if win.get("cycle_end_bj") else "（进行中）")
    )
    lines.append(
        f"资金费率周期：{iv_h}h（单位 %/{iv_h}h）；持仓量单位：币数（{unit or '个'}）；"
        f"data_quality={','.join(pack['data_quality'])}"
    )

    gap_parts: list[str] = []
    if not gaps.get("has_1m"):
        gap_parts.append("仅小时线数据（无 1 分钟特征）")
    if not gaps.get("has_liq"):
        gap_parts.append("无爆仓数据")
    elif gaps.get("liq_partial"):
        gap_parts.append(f"{gaps['liq_first_at_bj']} 前无爆仓数据")
    if not gaps.get("has_book"):
        gap_parts.append("无盘口深度数据")
    elif gaps.get("book_partial"):
        gap_parts.append(f"{gaps['book_first_at_bj']} 前无盘口深度数据")
    if not gaps.get("has_top_account_ls"):
        gap_parts.append("无大户账户多空比（top_account_ls）")
    gap_parts.append("无现货数据和新闻")
    if win.get("cycle_high_exceeds_top"):
        lines.append(
            f"注意：周期内最高小时插针价 {win['cycle_max_high']}"
            f"（{win['cycle_max_high_at']}）高于记录的见顶价 "
            f"{pack['aggregates']['start_to_top']['price_top']}，报告必须说明。"
        )
    lines.append("数据缺口：" + "；".join(gap_parts))

    # Structural events header (funding interval switches, cap/floor hits, onboard_at)
    sev = pack.get("structural_events") or {}
    sev_parts: list[str] = []
    if sev.get("onboard_at_bj"):
        days_s = (
            f"（起涨距上线 {sev['days_since_onboard']} 天）"
            if sev.get("days_since_onboard") is not None
            else ""
        )
        sev_parts.append(f"上线时间 {sev['onboard_at_bj']}{days_s}")
    if sev.get("funding_interval_changed_at_bj"):
        in_win = (
            "（周期窗口内变更）"
            if sev.get("funding_interval_changed_in_window")
            else ""
        )
        sev_parts.append(
            f"费率周期最近变更 {sev['funding_interval_changed_at_bj']}{in_win}"
        )
    if sev.get("funding_interval_transitions"):
        tr_s = "；".join(
            f"{t['at_bj']} {t['from_h']}h→{t['to_h']}h"
            for t in sev["funding_interval_transitions"]
        )
        sev_parts.append(f"窗口内费率周期切换：{tr_s}")
    if (
        sev.get("funding_cap_pct") is not None
        or sev.get("funding_floor_pct") is not None
    ):
        cap_s = _fmt_cell(sev.get("funding_cap_pct"))
        flr_s = _fmt_cell(sev.get("funding_floor_pct"))
        sev_parts.append(f"费率上下限 [{flr_s}%, +{cap_s}%]")
    if sev.get("funding_cap_hits"):
        hit_s = "、".join(
            f"{h['at_bj']}({h['fr_pct']}%)" for h in sev["funding_cap_hits"][:5]
        )
        sev_parts.append(f"触及费率上限：{hit_s}")
    if sev.get("funding_floor_hits"):
        hit_s = "、".join(
            f"{h['at_bj']}({h['fr_pct']}%)" for h in sev["funding_floor_hits"][:5]
        )
        sev_parts.append(f"触及费率下限：{hit_s}")
    if sev_parts:
        lines.append("\n## 结构事件")
        for sp in sev_parts:
            lines.append(f"- {sp}")

    # Coverage banner (per-family coverage & dropped 100%-NOT_COLLECTED columns)
    cov = pack.get("coverage") or {}
    cov_fams = cov.get("families") or {}
    if cov_fams:
        lines.append("\n## 数据覆盖横幅（'-' 表示未采集/无值，绝非 0）")
        fam_bits = [
            f"{fk}={cov_fams[fk]['covered_hours']}/{cov_fams[fk]['total_hours']}"
            f"({cov_fams[fk]['status']})"
            for fk in FAMILY_KEYS
            if fk in cov_fams
        ]
        lines.append("- 9大家族覆盖：" + " | ".join(fam_bits))
        dropped = cov.get("dropped_columns") or []
        if dropped:
            lines.append("- 100% 未采集（已从逐小时表省略）：" + ", ".join(dropped))
        else:
            lines.append("- 100% 未采集列：无（全列已保留）")

    lines.append("\n## 硬事实（必须遵守）")
    for fact in pack.get("facts", ()):
        lines.append(f"- {fact}")

    agg = pack["aggregates"]
    base = agg["pre_start_base"]
    s2t = agg["start_to_top"]
    t2l = agg["top_to_latest"]
    cur = agg["current_state"]
    lines.append("\n## 跨阶段汇总（一句话与现状只能引用以下数值）")
    lines.append(
        f"- 起涨前基准：7日小时成交均值 {_fmt_num(base['vol_7d_mean_m'], 'M')}，"
        f"中位 {_fmt_num(base['vol_7d_median_m'], 'M')}；"
        f"前48h成交中位 {_fmt_num(base['pre_48h_vol_median_m'], 'M')}；"
        f"起涨前持仓 {_fmt_num(base['oi_coin_pre_start'], unit)}，"
        f"账户多空比 {_fmt_num(base['account_ls_pre_start'])}，"
        f"大户持仓比 {_fmt_num(base['top_position_ls_pre_start'])}"
    )
    s2t_px_chg = _fmt_num(s2t["price_chg_pct"], "%")
    s2t_oi_s = _fmt_num(s2t["oi_coin_start"], unit)
    s2t_oi_t = _fmt_num(s2t["oi_coin_top"], unit)
    s2t_oi_chg = _fmt_num(s2t["oi_coin_chg_pct"], "%")
    s2t_oi_ratio = _fmt_num(s2t["oi_coin_peak_ratio"], "x")
    s2t_liq_note = ""
    if mode == "full":
        if s2t.get("short_liq_k") is not None:
            s_pct = _fmt_num(s2t.get("short_liq_vol_pct"), "%")
            l_pct = _fmt_num(s2t.get("long_liq_vol_pct"), "%")
            s2t_liq_note = (
                f"，空爆 {s2t['short_liq_k']}k（占成交 {s_pct}）"
                f" / 多爆 {s2t['long_liq_k']}k（占成交 {l_pct}）"
            )
        else:
            s2t_liq_note = "，本段无爆仓数据"
    lines.append(
        f"- 起涨→见顶（{s2t['start_bj']}→{s2t['top_bj']}）："
        f"价格 {s2t['price_start']}→{s2t['price_top']} ({s2t_px_chg})；"
        f"持仓(币) {s2t_oi_s}→{s2t_oi_t} ({s2t_oi_chg}，峰值倍数 {s2t_oi_ratio})；"
        f"成交 {s2t['vol_sum_m']}M，主动净买 {s2t['delta_sum_m']:+.2f}M{s2t_liq_note}"
    )
    lines.append(
        "- 2h 等宽成交额对比（起涨前/主升/冲顶）："
        f"起涨前24h中位 {_fmt_num(s2t.get('pre_rise_vol_2h_m'), 'M')}；"
        f"主升峰值2h {_fmt_num(s2t.get('peak_vol_2h_m'), 'M')}"
        f"（截止 {_fmt_num(s2t.get('peak_vol_2h_at_bj'))}，"
        f"起涨前 {_fmt_num(s2t.get('pre_to_peak_vol_x'), 'x')}）；"
        f"冲顶2h {_fmt_num(s2t.get('top_push_vol_2h_m'), 'M')}"
        f"（冲顶/峰值比 {_fmt_num(s2t.get('top_vs_peak_vol_2h_ratio'))}）"
    )
    t2l_px_e = _fmt_num(t2l["price_end"])
    t2l_px_chg = _fmt_num(t2l["price_chg_pct"], "%")
    t2l_oi_t = _fmt_num(t2l["oi_coin_top"], unit)
    t2l_oi_e = _fmt_num(t2l["oi_coin_end"], unit)
    t2l_oi_chg = _fmt_num(t2l["oi_coin_chg_pct"], "%")
    t2l_liq_note = ""
    if mode == "full":
        if t2l.get("short_liq_k") is not None:
            s_pct = _fmt_num(t2l.get("short_liq_vol_pct"), "%")
            l_pct = _fmt_num(t2l.get("long_liq_vol_pct"), "%")
            t2l_liq_note = (
                f"，空爆 {t2l['short_liq_k']}k（占成交 {s_pct}）"
                f" / 多爆 {t2l['long_liq_k']}k（占成交 {l_pct}）"
            )
        else:
            t2l_liq_note = "，本段无爆仓数据"
    lines.append(
        f"- 见顶→最新/结束（{t2l['top_bj']}→{_fmt_num(t2l['end_bj'])}）："
        f"价格 {t2l['price_top']}→{t2l_px_e} ({t2l_px_chg})；"
        f"持仓(币) {t2l_oi_t}→{t2l_oi_e} ({t2l_oi_chg})；"
        f"成交 {t2l['vol_sum_m']}M，主动净买 {t2l['delta_sum_m']:+.2f}M{t2l_liq_note}；"
        f"下跌期2h成交中位 {_fmt_num(t2l.get('fall_vol_2h_median_m'), 'M')}"
        f"（下跌/峰值比 {_fmt_num(t2l.get('fall_vs_peak_vol_ratio'))}）"
    )
    cur_vs_s = _fmt_num(cur["vs_start_pct"], "%")
    cur_vs_t = _fmt_num(cur["vs_top_pct"], "%")
    lines.append(
        f"- 最新状态（{cur['as_of_bj']}）：价格 {_fmt_num(cur['price'])} "
        f"（比起涨 {cur_vs_s}，比顶点 {cur_vs_t}）；"
        f"持仓(币) {_fmt_num(cur['oi_coin'], unit)} "
        f"（比起涨前 {_fmt_num(cur['oi_coin_vs_pre_start_pct'], '%')}）；"
        f"资金费 {_fmt_num(cur['funding_pct'], '%')}；"
        f"账户多空比 {_fmt_num(cur['account_ls'])}；"
        f"大户持仓比 {_fmt_num(cur['top_position_ls'])}；"
        f"基差 {_fmt_num(cur['basis_bps'], 'bp')}"
    )

    lines.append("\n## 逐段汇总（时间严格连续，逐段一一对应，覆盖全部9大家族）")
    for ph in pack["phases"]:
        px = ph["price"]
        oi = ph["oi_coin"]
        fr = ph["funding_pct"]
        acc = ph["account_ls"]
        tpos = ph["top_position_ls"]
        hi_t = px.get("high_minute_bj") or px["high_at"]
        lo_t = px.get("low_minute_bj") or px["low_at"]
        amp_s = _fmt_cell(px.get("amp_pct"))
        lines.append(
            f"\n### {ph['id']} {ph['start_bj']}→{ph['end_bj']} ({ph['hours']}h)"
        )
        lines.append(
            f"  price_path: {px['start']}→{px['end']} ({px['chg_pct']:+.1f}%), "
            f"amp {amp_s}%, hi {px['high']}@{hi_t}, lo {px['low']}@{lo_t}"
        )
        vc_s = _fmt_cell(ph.get("volume_coin"))
        vc_u = ph.get("volume_coin_unit") or unit
        tc_s = _fmt_cell(ph.get("trade_count"))
        ats_s = _fmt_cell(ph.get("avg_trade_size_usd"))
        lines.append(
            f"  volume_trades: vol {ph['volume_m']}M (avg {ph['volume_per_h_m']}M/h, "
            f"max {ph['volume_max_m']}M@{ph['volume_max_at']}), "
            f"coin {vc_s}{vc_u}, trades {tc_s}, ats {ats_s}"
        )
        buy_s = _fmt_cell(ph.get("buy_vol_m"))
        sell_s = _fmt_cell(ph.get("sell_vol_m"))
        bsr_s = _fmt_cell(ph.get("buy_sell_ratio"))
        cd_s = _fmt_cell(ph.get("cum_delta_start_m"))
        cd_e = _fmt_cell(ph.get("cum_delta_end_m"))
        lines.append(
            f"  taker_cvd: buy {buy_s}M, sell {sell_s}M, "
            f"delta {ph['delta_m']:+.2f}M, bs_ratio {bsr_s}, "
            f"cum_delta {cd_s}→{cd_e}M"
        )
        oiv_s = _fmt_cell(oi.get("oi_vol_ratio"))
        lines.append(
            f"  oi: {oi['start']}→{oi['end']}{oi['unit']} "
            f"({_fmt_num(oi['chg_pct'], '%')}), "
            f"max {_fmt_num(oi['max'])}@{_fmt_num(oi['max_at'])}, "
            f"min {_fmt_num(oi['min'])}@{_fmt_num(oi['min_at'])}, "
            f"oi/vol {oiv_s}"
        )
        fr_iv_s = _fmt_cell(fr.get("interval_h") or iv_h)
        lines.append(
            f"  funding: {_fmt_num(fr['start'])}→{_fmt_num(fr['end'])}% "
            f"(iv {fr_iv_s}h, max {_fmt_num(fr['max'])}@{_fmt_num(fr['max_at'])}, "
            f"min {_fmt_num(fr['min'])}@{_fmt_num(fr['min_at'])})"
        )
        b_avg = _fmt_cell(ph.get("basis_bps_avg"))
        b_min = _fmt_cell(ph.get("basis_bps_min"))
        b_max = _fmt_cell(ph.get("basis_bps_max"))
        mk_s = _fmt_cell(ph.get("mark_close"))
        ix_s = _fmt_cell(ph.get("index_close"))
        lines.append(
            f"  basis_mark_index: basis avg {b_avg}bp ({b_min}..{b_max}bp), "
            f"mark {mk_s}, index {ix_s}"
        )
        acc_min_s = f"{_fmt_num(acc['min'])}@{_fmt_num(acc['min_at'])}"
        tacc = ph.get("top_account_ls")
        if tacc:
            tacc_s = (
                f"tacc {_fmt_num(tacc['start'])}→{_fmt_num(tacc['end'])} "
                f"(min {_fmt_num(tacc['min'])}, max {_fmt_num(tacc['max'])})"
            )
        else:
            tacc_s = "tacc -"
        lines.append(
            f"  ratios_3: acc {_fmt_num(acc['start'])}→{_fmt_num(acc['end'])} "
            f"(min {acc_min_s}, max {_fmt_num(acc['max'])}) | "
            f"tpos {_fmt_num(tpos['start'])}→{_fmt_num(tpos['end'])} "
            f"(min {_fmt_num(tpos['min'])}, max {_fmt_num(tpos['max'])}) | {tacc_s}"
        )
        if mode == "full" and ph.get("short_liq_k") is not None:
            ms_k = _fmt_num(ph.get("max_short_liq_k"), "k")
            ms_at = _fmt_num(ph.get("max_short_liq_at"))
            ml_k = _fmt_num(ph.get("max_long_liq_k"), "k")
            ml_at = _fmt_num(ph.get("max_long_liq_at"))
            l_pct = _fmt_num(ph.get("long_liq_vol_pct"), "%")
            s_pct = _fmt_num(ph.get("short_liq_vol_pct"), "%")
            liq_cnt = _fmt_cell(ph.get("liq_count"))
            ll_cnt = _fmt_cell(ph.get("long_liq_count"))
            sl_cnt = _fmt_cell(ph.get("short_liq_count"))
            l_int = _fmt_cell(ph.get("liq_intensity_pct"))
            l_imb = _fmt_cell(ph.get("liq_imbalance"))
            lines.append(
                f"  liquidations: lliq {ph['long_liq_k']}k({l_pct}) "
                f"sliq {ph['short_liq_k']}k({s_pct}), "
                f"cnt {liq_cnt} (L:{ll_cnt}/S:{sl_cnt}), "
                f"intensity {l_int}%, imb {l_imb}, "
                f"max s {ms_k}@{ms_at}, l {ml_k}@{ml_at}"
            )
        else:
            lines.append("  liquidations: -（未采集）")
        if mode == "full" and any(
            ph.get(k) is not None
            for k in (
                "bid_depth_10bps_k",
                "ask_depth_10bps_k",
                "obi_10bps_avg",
                "bid_depth_10_k",
                "ask_depth_10_k",
                "obi_avg",
                "spread_bps_avg",
            )
        ):
            lines.append(
                f"  orderbook: 10bps bid {_fmt_cell(ph.get('bid_depth_10bps_k'))}k"
                f"(min {_fmt_cell(ph.get('bid_depth_10bps_min_k'))}k) / "
                f"ask {_fmt_cell(ph.get('ask_depth_10bps_k'))}k"
                f"(min {_fmt_cell(ph.get('ask_depth_10bps_min_k'))}k) "
                f"obi10 {_fmt_cell(ph.get('obi_10bps_avg'))} | "
                f"top10 bid {_fmt_cell(ph.get('bid_depth_10_k'))}k / "
                f"ask {_fmt_cell(ph.get('ask_depth_10_k'))}k "
                f"obi {_fmt_cell(ph.get('obi_avg'))} | "
                f"spread {_fmt_cell(ph.get('spread_bps_avg'))}bp"
                f"(max {_fmt_cell(ph.get('spread_bps_max'))}bp)"
            )
        else:
            lines.append("  orderbook: -（未采集）")

    lc = pack["library_comparison"]
    reviewed_n = lc["reviewed_count"]
    lines.append(f"\n## 特征库对比（{reviewed_n} 个已审核周期，币本位 oi_coin）")
    for metric_key in (
        "peak_oi_coin_vs_pre_start",
        "min_account_ls_vs_start",
        "min_top_position_ls",
        "peak_volume_vs_prior_7d_mean",
        "max_funding_pct",
    ):
        m = lc[metric_key]
        label = m.get("plain_label") or _plain_metric_label(metric_key, m)
        more_s = _fmt_num(m["more_extreme_count"])
        pct_s = _fmt_num(m["percentile"], "%")
        lines.append(
            f"- {label}（样本 {m['cohort_n']}，更极端 {more_s} 个，分位 {pct_s}）"
        )

    me = pack["major_events"]
    lines.append("\n## 关键单小时事件（不得遗漏）")
    swings = me.get("oi_coin_swings_gt10pct") or []
    if swings:
        swing_parts = [
            f"{e['at_bj']} {e['oi_coin_before']}→{e['oi_coin_after']}"
            f"{e['unit']} ({e['chg_pct']:+.1f}%)"
            for e in swings
        ]
        lines.append("- 持仓(币) 单小时变动 >10%：" + "；".join(swing_parts))
    if mode == "full":
        s_top = me.get("top_short_liq_hours") or []
        l_top = me.get("top_long_liq_hours") or []
        if s_top:
            lines.append(
                "- 最大单小时空头爆仓："
                + "；".join(f"{e['at_bj']} {e['short_liq_k']}k" for e in s_top)
            )
        if l_top:
            lines.append(
                "- 最大单小时多头爆仓："
                + "；".join(f"{e['at_bj']} {e['long_liq_k']}k" for e in l_top)
            )

    hourly_rows = pack.get("hourly") or []
    kept_cols = cov.get("kept_columns") or (
        list(hourly_rows[0].keys()) if hourly_rows else []
    )
    if hourly_rows and kept_cols:
        lines.append("\n## 逐小时明细（CSV，北京时间，'-' 表示未采集/无值，非 0）")
        lines.append(",".join(kept_cols))
        for hrow in hourly_rows:
            lines.append(",".join(_fmt_cell(hrow.get(c)) for c in kept_cols))

    return "\n".join(lines)
