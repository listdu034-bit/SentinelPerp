"""Job-written 5-minute feature table (bn.market_features_5m) — doc 87 step 3.

Regular TimescaleDB hypertable (never a continuous aggregate):
- Bucket key ``(symbol, time)`` with ``time`` = 5m bucket START aggregating
  final rows from ``bn.market_features_1m`` over ``[time, time + 5m)``.
- Ratios joined at bucket END ``bn_ratios_5m.time = time + 5m`` with NO
  forward-filling and explicit ``*_source`` ('live'/'archive') + ``*_known_at``.
- Two-pass live writer:
  - Pass 1 (:02:30 / :07:30): aggregate finished buckets + arrived ratios.
  - Pass 2 (:04:50 / :09:50): bounded 45m scan where ``NOT ratios_complete``
    to patch arriving fast/slow ratios and mark timed-out (>35m) slots MISSING.
- Late kline hook: ``reroll_5m_buckets`` re-rolls affected ``(symbol, bucket)``
  rows and bumps ``revision_count`` only when values change.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

import structlog

from backend.features.hourly import _is_pool

log = structlog.get_logger(__name__)

UTC = timezone.utc
FIVE_MINUTES = timedelta(minutes=5)
BN_5M_LOCK = 420303
BN_5M_BACKFILL_LOCK = 420304
STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '10s'"

PASS1_OFFSET_SECONDS = 150.0  # :02:30 / :07:30
PASS2_OFFSET_SECONDS = 290.0  # :04:50 / :09:50
PASS1_LOOKBACK_BUCKETS = 2  # just-finished bucket + prior M-7 finalized bucket
PASS1_REPAIR_LOOKBACK = timedelta(hours=2)
LIVE_DOMAIN_CUTOFF = timedelta(hours=2)
PASS2_SCAN_LOOKBACK = timedelta(minutes=45)
RATIO_MISSING_TIMEOUT = timedelta(minutes=35)
ARCHIVE_RATIO_DELAY = timedelta(seconds=280)

FIND_REPAIR_5M_BUCKETS_SQL = """
WITH m1 AS (
    SELECT
        symbol,
        public.time_bucket(
            INTERVAL '5 minutes',
            time,
            TIMESTAMPTZ '1970-01-01 00:00:00+00'
        ) AS bucket,
        count(*)::smallint AS final_count
    FROM bn.market_features_1m
    WHERE time >= $1::timestamptz
      AND time < $2::timestamptz
      AND is_final IS TRUE
    GROUP BY symbol, 2
),
f5 AS (
    SELECT symbol, time AS bucket, minutes_final, spot_status
    FROM bn.market_features_5m
    WHERE time >= $1::timestamptz
      AND time < $2::timestamptz
)
SELECT DISTINCT m1.bucket
FROM m1
LEFT JOIN f5
  ON f5.symbol = m1.symbol
 AND f5.bucket = m1.bucket
WHERE f5.bucket IS NULL
   OR f5.minutes_final < m1.final_count
   OR f5.spot_status IS NULL
ORDER BY m1.bucket ASC
"""


def floor_5m(ts: datetime) -> datetime:
    """Floor a timezone-aware timestamp to its UTC 5-minute bucket START."""
    utc = ts.astimezone(UTC)
    return utc.replace(minute=utc.minute - (utc.minute % 5), second=0, microsecond=0)


def next_5m_pass_schedule(
    now: datetime,
) -> tuple[float, Literal["pass1", "pass2"]]:
    """Return ``(delay_seconds, pass_name)`` for the next staggered 5m pass.

    Pass 1 fires at ``+150s`` (:02:30 / :07:30); Pass 2 fires at ``+290s``
    (:04:50 / :09:50). Always returns a delay >= 1.0 s.
    """
    utc = now.astimezone(UTC)
    base = floor_5m(utc)
    candidates: tuple[tuple[datetime, Literal["pass1", "pass2"]], ...] = (
        (base + timedelta(seconds=PASS1_OFFSET_SECONDS), "pass1"),
        (base + timedelta(seconds=PASS2_OFFSET_SECONDS), "pass2"),
        (base + FIVE_MINUTES + timedelta(seconds=PASS1_OFFSET_SECONDS), "pass1"),
        (base + FIVE_MINUTES + timedelta(seconds=PASS2_OFFSET_SECONDS), "pass2"),
    )
    for target, name in candidates:
        delay = (target - utc).total_seconds()
        if delay >= 1.0:
            return delay, name
    return PASS1_OFFSET_SECONDS, "pass1"


SPOT_5M_COLUMNS: tuple[str, ...] = (
    "spot_status",
    "spot_volume_usd",
    "spot_taker_buy_usd",
    "spot_delta_usd",
    "spot_trades",
    "spot_share",
    "spot_premium",
)

_VALUE_DIFF_COLUMNS: tuple[str, ...] = (
    "open",
    "high",
    "low",
    "close",
    "high_minute",
    "low_minute",
    "volume",
    "volume_usd",
    "buy_volume_usd",
    "sell_volume_usd",
    "delta_usd",
    "trade_count",
    "avg_trade_size_usd",
    "cvd_last",
    "cvd_status",
    "trade_status",
    "oi",
    "oi_usd",
    "oi_status",
    "funding_rate",
    "funding_interval_hours",
    "funding_status",
    "basis_mark_index_bps_avg",
    "basis_mark_index_bps_last",
    "basis_mark_index_bps_min",
    "basis_mark_index_bps_max",
    "mark_close",
    "index_close",
    "basis_status",
    "long_liq_usd",
    "short_liq_usd",
    "liq_count",
    "liq_status",
    "bid_depth_10_avg",
    "ask_depth_10_avg",
    "obi_avg",
    "obi_last",
    "obi_10bps_avg",
    "obi_10bps_last",
    "obi_10bps_status",
    "bid_depth_10bps_usd_avg",
    "ask_depth_10bps_usd_avg",
    "bid_depth_10bps_usd_min",
    "ask_depth_10bps_usd_min",
    "spread_bps_avg",
    "spread_bps_max",
    "book_status",
    *SPOT_5M_COLUMNS,
    "minutes_final",
)

# Columns sourced from raw 7-day-retention tables (bn_book_1m, bn_liquidations,
# bn_kline_1m, bn_mark_1m). On re-roll / backfill after the 7d raw window expires,
# EXCLUDED is NULL (never 0) and COALESCE preserves existing live 5m values.
_RAW_PRESERVE_COLUMNS: tuple[str, ...] = (
    "bid_qty_px_5bps",
    "ask_qty_px_5bps",
    "bid_qty_px_25bps",
    "ask_qty_px_25bps",
    "bid_covered_bps",
    "ask_covered_bps",
    "bid_exhausted_minutes",
    "ask_exhausted_minutes",
    "liq_max_single_usd",
    "long_liq_count",
    "short_liq_count",
    "taker_buy_volume",
    "next_funding_time",
)


def _ratio_preserve_expr(prefix: str, col: str) -> str:
    """Prefer fresh VALID ratio; preserve existing VALID ratio if new is non-VALID."""
    tbl = "bn.market_features_5m"
    return (
        f"CASE WHEN EXCLUDED.{prefix}_status = 'VALID' "
        f"THEN EXCLUDED.{prefix}_{col} "
        f"WHEN {tbl}.{prefix}_status = 'VALID' "
        f"THEN {tbl}.{prefix}_{col} "
        f"ELSE EXCLUDED.{prefix}_{col} END"
    )


def _spot_5m_select_sql(
    *,
    bucket_expr: str,
    perp_vol_expr: str,
    perp_close_expr: str,
    now_expr: str,
    timeout_expr: str,
    alias_prefix: str = "",
) -> str:
    """SQL expressions computing the 7 spot columns from raw_spot + bn_spot_pairs."""
    no_pair = (
        f"sp.perp_symbol IS NULL "
        f"OR (sp.first_kline_at IS NOT NULL "
        f"AND {bucket_expr} + INTERVAL '4 minutes' "
        f"< date_trunc('minute', sp.first_kline_at, 'UTC')) "
        f"OR (sp.delisted_at IS NOT NULL "
        f"AND {bucket_expr} > date_trunc('minute', sp.delisted_at, 'UTC'))"
    )
    partial_boundary = (
        f"(sp.first_kline_at IS NOT NULL "
        f"AND {bucket_expr} < date_trunc('minute', sp.first_kline_at, 'UTC')) "
        f"OR (sp.delisted_at IS NOT NULL "
        f"AND {bucket_expr} + INTERVAL '4 minutes' "
        f"> date_trunc('minute', sp.delisted_at, 'UTC'))"
    )
    is_valid = (
        f"NOT ({no_pair}) AND NOT ({partial_boundary}) "
        "AND coalesce(rs.spot_minutes, 0) = 5"
    )
    p = alias_prefix
    return f"""        CASE
            WHEN {no_pair} THEN 'NO_SPOT_PAIR'
            WHEN {is_valid} THEN 'VALID'
            WHEN ({partial_boundary})
                 OR ({now_expr} - ({bucket_expr} + INTERVAL '5 minutes'))
                    >= {timeout_expr}
            THEN 'MISSING'
            ELSE 'PENDING'
        END AS {p}spot_status,
        CASE
            WHEN {is_valid} THEN rs.spot_volume_usd
            ELSE NULL
        END AS {p}spot_volume_usd,
        CASE
            WHEN {is_valid} THEN rs.spot_taker_buy_usd
            ELSE NULL
        END AS {p}spot_taker_buy_usd,
        CASE
            WHEN {is_valid} THEN rs.spot_delta_usd
            ELSE NULL
        END AS {p}spot_delta_usd,
        CASE
            WHEN {is_valid} THEN rs.spot_trades
            ELSE NULL
        END AS {p}spot_trades,
        CASE
            WHEN {is_valid}
                 AND {perp_vol_expr} IS NOT NULL
                 AND (rs.spot_volume_usd + {perp_vol_expr}) > 0
            THEN rs.spot_volume_usd / (rs.spot_volume_usd + {perp_vol_expr})
            ELSE NULL
        END AS {p}spot_share,
        CASE
            WHEN {is_valid}
                 AND {perp_close_expr} IS NOT NULL
                 AND {perp_close_expr} > 0
                 AND rs.spot_last_close IS NOT NULL
                 AND rs.spot_last_close > 0
                 AND sp.multiplier > 0
            THEN (
                {perp_close_expr} / (rs.spot_last_close * sp.multiplier::float8)
            ) - 1.0
            ELSE NULL
        END AS {p}spot_premium"""


def _build_upsert_5m_sql() -> str:
    tbl = "bn.market_features_5m"
    ratio_prefixes = ("account_ls", "top_position_ls", "top_account_ls")
    ratio_cols = ("ratio", "status", "time", "source", "known_at")

    ratio_set_parts = [
        f"{p}_{c} = {_ratio_preserve_expr(p, c)}"
        for p in ratio_prefixes
        for c in ratio_cols
    ]
    resolved_status = {p: _ratio_preserve_expr(p, "status") for p in ratio_prefixes}
    ratios_complete_expr = (
        f"(({resolved_status['account_ls']}) <> 'PENDING' "
        f"AND ({resolved_status['top_position_ls']}) <> 'PENDING' "
        f"AND ({resolved_status['top_account_ls']}) <> 'PENDING')"
    )

    value_set_parts = [f"{c} = EXCLUDED.{c}" for c in _VALUE_DIFF_COLUMNS]
    raw_set_parts = [
        f"{c} = COALESCE(EXCLUDED.{c}, {tbl}.{c})" for c in _RAW_PRESERVE_COLUMNS
    ]
    all_set_clause = ",\n    ".join(
        [
            *value_set_parts,
            *raw_set_parts,
            *ratio_set_parts,
            f"ratios_complete = {ratios_complete_expr}",
            f"revision_count = {tbl}.revision_count + 1",
            "updated_at = now()",
        ]
    )

    diff_parts = [
        f"{tbl}.{c} IS DISTINCT FROM EXCLUDED.{c}" for c in _VALUE_DIFF_COLUMNS
    ]
    diff_parts.extend(
        f"{tbl}.{c} IS DISTINCT FROM COALESCE(EXCLUDED.{c}, {tbl}.{c})"
        for c in _RAW_PRESERVE_COLUMNS
    )
    diff_parts.extend(
        f"{tbl}.{p}_{c} IS DISTINCT FROM ({_ratio_preserve_expr(p, c)})"
        for p in ratio_prefixes
        for c in ratio_cols
    )
    diff_parts.append(
        f"{tbl}.ratios_complete IS DISTINCT FROM ({ratios_complete_expr})"
    )
    diff_clause = " OR ".join(diff_parts)
    spot_select = _spot_5m_select_sql(
        bucket_expr="a.bucket",
        perp_vol_expr="a.volume_usd",
        perp_close_expr="a.close",
        now_expr="$4::timestamptz",
        timeout_expr="$5::interval",
    )

    return f"""
WITH agg AS (
    SELECT
        symbol,
        public.time_bucket(
            INTERVAL '5 minutes',
            time,
            TIMESTAMPTZ '1970-01-01 00:00:00+00'
        ) AS bucket,
        (array_agg(price_open ORDER BY time ASC)
            FILTER (WHERE price_open IS NOT NULL))[1] AS open,
        max(price_high) AS high,
        min(price_low) AS low,
        (array_agg(price_close ORDER BY time DESC)
            FILTER (WHERE price_close IS NOT NULL))[1] AS close,
        (array_agg(time ORDER BY price_high DESC, time ASC)
            FILTER (WHERE price_high IS NOT NULL))[1] AS high_minute,
        (array_agg(time ORDER BY price_low ASC, time ASC)
            FILTER (WHERE price_low IS NOT NULL))[1] AS low_minute,
        sum(volume) FILTER (WHERE trade_status IN ('VALID', 'ZERO')) AS volume,
        sum(volume_usd) FILTER (WHERE trade_status IN ('VALID', 'ZERO'))
            AS volume_usd,
        sum(buy_volume_usd) FILTER (WHERE trade_status IN ('VALID', 'ZERO'))
            AS buy_volume_usd,
        sum(sell_volume_usd) FILTER (WHERE trade_status IN ('VALID', 'ZERO'))
            AS sell_volume_usd,
        sum(delta_usd) FILTER (WHERE trade_status IN ('VALID', 'ZERO'))
            AS delta_usd,
        (sum(trade_count) FILTER (WHERE trade_status IN ('VALID', 'ZERO')))::bigint
            AS trade_count,
        CASE
            WHEN sum(trade_count) FILTER (WHERE trade_status IN ('VALID', 'ZERO')) > 0
            THEN (sum(volume_usd) FILTER (WHERE trade_status IN ('VALID', 'ZERO')))
                 / (sum(trade_count) FILTER (WHERE trade_status IN ('VALID', 'ZERO')))
            ELSE NULL
        END AS avg_trade_size_usd,
        (array_agg(cvd ORDER BY time DESC)
            FILTER (WHERE cvd IS NOT NULL AND cvd_status IS NULL))[1] AS cvd_last,
        (array_agg(cvd_status ORDER BY time DESC))[1] AS cvd_status,
        CASE
            WHEN bool_and(trade_status = 'NOT_COLLECTED') THEN 'NOT_COLLECTED'
            WHEN bool_or(trade_status = 'VALID') THEN 'VALID'
            WHEN bool_or(trade_status = 'ZERO') THEN 'ZERO'
            ELSE 'MISSING'
        END AS trade_status,
        (array_agg(oi ORDER BY time DESC)
            FILTER (WHERE oi_status = 'VALID' AND oi IS NOT NULL))[1] AS oi,
        (array_agg(oi_usd ORDER BY time DESC)
            FILTER (WHERE oi_status = 'VALID' AND oi_usd IS NOT NULL))[1] AS oi_usd,
        CASE
            WHEN bool_and(oi_status = 'NOT_COLLECTED') THEN 'NOT_COLLECTED'
            WHEN bool_or(oi_status = 'VALID' AND oi IS NOT NULL) THEN 'VALID'
            ELSE 'MISSING'
        END AS oi_status,
        (array_agg(funding_rate ORDER BY time DESC)
            FILTER (WHERE funding_status = 'VALID' AND funding_rate IS NOT NULL))[1]
            AS funding_rate,
        (array_agg(funding_interval_hours ORDER BY time DESC)
            FILTER (WHERE funding_interval_hours IS NOT NULL))[1]
            AS funding_interval_hours,
        CASE
            WHEN bool_and(funding_status = 'NOT_COLLECTED') THEN 'NOT_COLLECTED'
            WHEN bool_or(funding_status = 'VALID' AND funding_rate IS NOT NULL)
            THEN 'VALID'
            ELSE 'MISSING'
        END AS funding_status,
        avg(basis_mark_index_bps)
            FILTER (
                WHERE basis_status = 'VALID' AND basis_mark_index_bps IS NOT NULL
            ) AS basis_mark_index_bps_avg,
        (array_agg(basis_mark_index_bps ORDER BY time DESC)
            FILTER (
                WHERE basis_status = 'VALID' AND basis_mark_index_bps IS NOT NULL
            ))[1] AS basis_mark_index_bps_last,
        min(basis_mark_index_bps)
            FILTER (
                WHERE basis_status = 'VALID' AND basis_mark_index_bps IS NOT NULL
            ) AS basis_mark_index_bps_min,
        max(basis_mark_index_bps)
            FILTER (
                WHERE basis_status = 'VALID' AND basis_mark_index_bps IS NOT NULL
            ) AS basis_mark_index_bps_max,
        (array_agg(mark_close ORDER BY time DESC)
            FILTER (WHERE mark_close IS NOT NULL))[1] AS mark_close,
        (array_agg(index_close ORDER BY time DESC)
            FILTER (WHERE index_close IS NOT NULL))[1] AS index_close,
        CASE
            WHEN bool_and(basis_status = 'NOT_COLLECTED') THEN 'NOT_COLLECTED'
            WHEN bool_or(
                basis_status = 'VALID' AND basis_mark_index_bps IS NOT NULL
            ) THEN 'VALID'
            ELSE 'MISSING'
        END AS basis_status,
        CASE
            WHEN NOT bool_or(liq_status = 'NOT_COLLECTED')
                 AND bool_or(liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID'))
            THEN coalesce(
                sum(long_liq_usd)
                    FILTER (WHERE liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')),
                0.0
            )
            ELSE NULL
        END AS long_liq_usd,
        CASE
            WHEN NOT bool_or(liq_status = 'NOT_COLLECTED')
                 AND bool_or(liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID'))
            THEN coalesce(
                sum(short_liq_usd)
                    FILTER (WHERE liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')),
                0.0
            )
            ELSE NULL
        END AS short_liq_usd,
        CASE
            WHEN NOT bool_or(liq_status = 'NOT_COLLECTED')
                 AND bool_or(liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID'))
            THEN coalesce(
                sum(liq_count)
                    FILTER (WHERE liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')),
                0
            )::bigint
            ELSE NULL
        END AS liq_count,
        CASE
            WHEN bool_or(liq_status = 'NOT_COLLECTED') THEN 'NOT_COLLECTED'
            WHEN bool_or(liq_status = 'OBSERVED') THEN 'OBSERVED'
            WHEN bool_or(liq_status IN ('NONE_OBSERVED', 'VALID'))
            THEN 'NONE_OBSERVED'
            ELSE 'MISSING'
        END AS liq_status,
        avg(bid_depth_10)
            FILTER (WHERE book_status = 'VALID' AND bid_depth_10 IS NOT NULL)
            AS bid_depth_10_avg,
        avg(ask_depth_10)
            FILTER (WHERE book_status = 'VALID' AND ask_depth_10 IS NOT NULL)
            AS ask_depth_10_avg,
        avg(obi)
            FILTER (WHERE book_status = 'VALID' AND obi IS NOT NULL)
            AS obi_avg,
        (array_agg(obi ORDER BY time DESC)
            FILTER (WHERE book_status = 'VALID' AND obi IS NOT NULL))[1]
            AS obi_last,
        avg(obi_10bps)
            FILTER (
                WHERE obi_10bps_status IN ('VALID', 'ZERO') AND obi_10bps IS NOT NULL
            ) AS obi_10bps_avg,
        (array_agg(obi_10bps ORDER BY time DESC)
            FILTER (
                WHERE obi_10bps_status IN ('VALID', 'ZERO') AND obi_10bps IS NOT NULL
            ))[1] AS obi_10bps_last,
        COALESCE(
            (array_agg(obi_10bps_status ORDER BY time DESC)
                FILTER (
                    WHERE obi_10bps_status IS NOT NULL
                      AND obi_10bps_status <> 'VALID'
                ))[1],
            (array_agg(obi_10bps_status ORDER BY time DESC)
                FILTER (WHERE obi_10bps_status IS NOT NULL))[1]
        ) AS obi_10bps_status,
        avg(bid_depth_10bps_usd)
            FILTER (WHERE book_status = 'VALID' AND bid_depth_10bps_usd IS NOT NULL)
            AS bid_depth_10bps_usd_avg,
        avg(ask_depth_10bps_usd)
            FILTER (WHERE book_status = 'VALID' AND ask_depth_10bps_usd IS NOT NULL)
            AS ask_depth_10bps_usd_avg,
        min(bid_depth_10bps_usd)
            FILTER (WHERE book_status = 'VALID' AND bid_depth_10bps_usd IS NOT NULL)
            AS bid_depth_10bps_usd_min,
        min(ask_depth_10bps_usd)
            FILTER (WHERE book_status = 'VALID' AND ask_depth_10bps_usd IS NOT NULL)
            AS ask_depth_10bps_usd_min,
        avg(spread_bps)
            FILTER (WHERE book_status = 'VALID' AND spread_bps IS NOT NULL)
            AS spread_bps_avg,
        max(spread_bps)
            FILTER (WHERE book_status = 'VALID' AND spread_bps IS NOT NULL)
            AS spread_bps_max,
        CASE
            WHEN bool_and(book_status = 'NOT_COLLECTED') THEN 'NOT_COLLECTED'
            WHEN bool_or(book_status = 'VALID') THEN 'VALID'
            ELSE 'MISSING'
        END AS book_status,
        bool_and(account_ls_status = 'NOT_COLLECTED') AS acc_ls_nc,
        bool_and(top_position_ls_status = 'NOT_COLLECTED') AS tp_ls_nc,
        bool_and(top_account_ls_status = 'NOT_COLLECTED') AS ta_ls_nc,
        count(*)::smallint AS minutes_final
    FROM bn.market_features_1m
    WHERE time >= $1::timestamptz
      AND time < $2::timestamptz
      AND is_final IS TRUE
      AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))
    GROUP BY symbol, 2
),
ratios AS (
    SELECT
        symbol,
        time AS ratio_time,
        max(ratio::float8) FILTER (WHERE metric = 'global_account') AS acc_ratio,
        max(receipt_timestamp) FILTER (WHERE metric = 'global_account')
            AS acc_known_at,
        max(ratio::float8) FILTER (WHERE metric = 'top_position') AS tp_ratio,
        max(receipt_timestamp) FILTER (WHERE metric = 'top_position')
            AS tp_known_at,
        max(ratio::float8) FILTER (WHERE metric = 'top_account') AS ta_ratio,
        max(receipt_timestamp) FILTER (WHERE metric = 'top_account')
            AS ta_known_at
    FROM public.bn_ratios_5m
    WHERE time > $1::timestamptz
      AND time <= $2::timestamptz
      AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))
      AND metric IN ('global_account', 'top_position', 'top_account')
    GROUP BY symbol, time
),
-- Raw 7-day-retention tables: NULL when outside retention window (never 0).
raw_book AS (
    SELECT
        symbol,
        public.time_bucket(
            INTERVAL '5 minutes',
            time,
            TIMESTAMPTZ '1970-01-01 00:00:00+00'
        ) AS bucket,
        avg(bid_qty_px_5bps::float8)
            FILTER (WHERE bid_qty_px_5bps IS NOT NULL) AS bid_qty_px_5bps,
        avg(ask_qty_px_5bps::float8)
            FILTER (WHERE ask_qty_px_5bps IS NOT NULL) AS ask_qty_px_5bps,
        avg(bid_qty_px_25bps::float8)
            FILTER (WHERE bid_qty_px_25bps IS NOT NULL) AS bid_qty_px_25bps,
        avg(ask_qty_px_25bps::float8)
            FILTER (WHERE ask_qty_px_25bps IS NOT NULL) AS ask_qty_px_25bps,
        min(bid_covered_bps::float8)
            FILTER (WHERE bid_covered_bps IS NOT NULL) AS bid_covered_bps,
        min(ask_covered_bps::float8)
            FILTER (WHERE ask_covered_bps IS NOT NULL) AS ask_covered_bps,
        count(*) FILTER (WHERE bid_exhausted IS TRUE)::smallint
            AS bid_exhausted_minutes,
        count(*) FILTER (WHERE ask_exhausted IS TRUE)::smallint
            AS ask_exhausted_minutes
    FROM public.bn_book_1m
    WHERE time >= $1::timestamptz
      AND time < $2::timestamptz
      AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))
    GROUP BY symbol, 2
),
raw_liq AS (
    SELECT
        symbol,
        public.time_bucket(
            INTERVAL '5 minutes',
            time,
            TIMESTAMPTZ '1970-01-01 00:00:00+00'
        ) AS bucket,
        count(*)::bigint AS raw_liq_count,
        max((price * quantity)::float8) AS liq_max_single_usd,
        count(*) FILTER (WHERE side = 'sell')::bigint AS long_liq_count,
        count(*) FILTER (WHERE side = 'buy')::bigint AS short_liq_count
    FROM public.bn_liquidations
    WHERE time >= $1::timestamptz
      AND time < $2::timestamptz
      AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))
    GROUP BY symbol, 2
),
raw_kline AS (
    SELECT
        symbol,
        public.time_bucket(
            INTERVAL '5 minutes',
            time,
            TIMESTAMPTZ '1970-01-01 00:00:00+00'
        ) AS bucket,
        sum(taker_buy_volume::float8) AS taker_buy_volume
    FROM public.bn_kline_1m
    WHERE time >= $1::timestamptz
      AND time < $2::timestamptz
      AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))
    GROUP BY symbol, 2
),
raw_mark AS (
    SELECT
        symbol,
        public.time_bucket(
            INTERVAL '5 minutes',
            time,
            TIMESTAMPTZ '1970-01-01 00:00:00+00'
        ) AS bucket,
        (array_agg(next_funding_time ORDER BY time DESC))[1] AS next_funding_time
    FROM public.bn_mark_1m
    WHERE time >= $1::timestamptz
      AND time < $2::timestamptz
      AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))
    GROUP BY symbol, 2
),
-- Permanent raw spot 1m klines (never pruned; computes live + full history).
raw_spot AS (
    SELECT
        symbol,
        public.time_bucket(
            INTERVAL '5 minutes',
            time,
            TIMESTAMPTZ '1970-01-01 00:00:00+00'
        ) AS bucket,
        count(*)::smallint AS spot_minutes,
        sum(quote_volume::float8) AS spot_volume_usd,
        sum(taker_buy_quote_volume::float8) AS spot_taker_buy_usd,
        sum((2 * taker_buy_quote_volume - quote_volume)::float8) AS spot_delta_usd,
        sum(trades)::bigint AS spot_trades,
        (array_agg(close::float8 ORDER BY time DESC))[1] AS spot_last_close
    FROM public.bn_spot_kline_1m
    WHERE time >= $1::timestamptz
      AND time < $2::timestamptz
      AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))
    GROUP BY symbol, 2
),
staged AS (
    SELECT
        a.symbol,
        a.bucket AS time,
        a.open,
        a.high,
        a.low,
        a.close,
        a.high_minute,
        a.low_minute,
        a.volume,
        a.volume_usd,
        a.buy_volume_usd,
        a.sell_volume_usd,
        a.delta_usd,
        a.trade_count,
        a.avg_trade_size_usd,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' THEN NULL
            ELSE rk.taker_buy_volume
        END AS taker_buy_volume,
        a.cvd_last,
        a.cvd_status,
        a.trade_status,
        a.oi,
        a.oi_usd,
        a.oi_status,
        a.funding_rate,
        a.funding_interval_hours,
        CASE
            WHEN a.funding_status = 'NOT_COLLECTED' THEN NULL
            ELSE rm.next_funding_time
        END AS next_funding_time,
        a.funding_status,
        a.basis_mark_index_bps_avg,
        a.basis_mark_index_bps_last,
        a.basis_mark_index_bps_min,
        a.basis_mark_index_bps_max,
        a.mark_close,
        a.index_close,
        a.basis_status,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' OR a.acc_ls_nc THEN NULL
            ELSE r.acc_ratio
        END AS account_ls_ratio,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' OR a.acc_ls_nc THEN 'NOT_COLLECTED'
            WHEN r.acc_ratio IS NOT NULL THEN 'VALID'
            WHEN ($4::timestamptz - (a.bucket + INTERVAL '5 minutes')) >= $5::interval
            THEN 'MISSING'
            ELSE 'PENDING'
        END AS account_ls_status,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' OR a.acc_ls_nc THEN NULL
            WHEN r.acc_ratio IS NOT NULL THEN a.bucket + INTERVAL '5 minutes'
            ELSE NULL
        END AS account_ls_time,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' OR a.acc_ls_nc THEN NULL
            WHEN r.acc_ratio IS NOT NULL THEN 'live'
            ELSE NULL
        END AS account_ls_source,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' OR a.acc_ls_nc THEN NULL
            WHEN r.acc_ratio IS NOT NULL THEN r.acc_known_at
            ELSE NULL
        END AS account_ls_known_at,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' OR a.tp_ls_nc THEN NULL
            ELSE r.tp_ratio
        END AS top_position_ls_ratio,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' OR a.tp_ls_nc THEN 'NOT_COLLECTED'
            WHEN r.tp_ratio IS NOT NULL THEN 'VALID'
            WHEN ($4::timestamptz - (a.bucket + INTERVAL '5 minutes')) >= $5::interval
            THEN 'MISSING'
            ELSE 'PENDING'
        END AS top_position_ls_status,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' OR a.tp_ls_nc THEN NULL
            WHEN r.tp_ratio IS NOT NULL THEN a.bucket + INTERVAL '5 minutes'
            ELSE NULL
        END AS top_position_ls_time,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' OR a.tp_ls_nc THEN NULL
            WHEN r.tp_ratio IS NOT NULL THEN 'live'
            ELSE NULL
        END AS top_position_ls_source,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' OR a.tp_ls_nc THEN NULL
            WHEN r.tp_ratio IS NOT NULL THEN r.tp_known_at
            ELSE NULL
        END AS top_position_ls_known_at,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' THEN NULL
            WHEN r.ta_ratio IS NOT NULL THEN r.ta_ratio
            ELSE NULL
        END AS top_account_ls_ratio,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' THEN 'NOT_COLLECTED'
            WHEN r.ta_ratio IS NOT NULL THEN 'VALID'
            WHEN a.ta_ls_nc THEN 'NOT_COLLECTED'
            WHEN ($4::timestamptz - (a.bucket + INTERVAL '5 minutes')) >= $5::interval
            THEN 'MISSING'
            ELSE 'PENDING'
        END AS top_account_ls_status,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' THEN NULL
            WHEN r.ta_ratio IS NOT NULL THEN a.bucket + INTERVAL '5 minutes'
            ELSE NULL
        END AS top_account_ls_time,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' THEN NULL
            WHEN r.ta_ratio IS NOT NULL THEN 'live'
            ELSE NULL
        END AS top_account_ls_source,
        CASE
            WHEN a.trade_status = 'NOT_COLLECTED' THEN NULL
            WHEN r.ta_ratio IS NOT NULL THEN r.ta_known_at
            ELSE NULL
        END AS top_account_ls_known_at,
        a.long_liq_usd,
        a.short_liq_usd,
        a.liq_count,
        CASE
            WHEN a.liq_status IN ('NOT_COLLECTED', 'MISSING') THEN NULL
            WHEN rl.raw_liq_count IS NOT NULL THEN rl.liq_max_single_usd
            WHEN a.liq_status = 'NONE_OBSERVED' THEN 0.0
            ELSE NULL
        END AS liq_max_single_usd,
        CASE
            WHEN a.liq_status IN ('NOT_COLLECTED', 'MISSING') THEN NULL
            WHEN rl.raw_liq_count IS NOT NULL THEN rl.long_liq_count
            WHEN a.liq_status = 'NONE_OBSERVED' THEN 0::bigint
            ELSE NULL
        END AS long_liq_count,
        CASE
            WHEN a.liq_status IN ('NOT_COLLECTED', 'MISSING') THEN NULL
            WHEN rl.raw_liq_count IS NOT NULL THEN rl.short_liq_count
            WHEN a.liq_status = 'NONE_OBSERVED' THEN 0::bigint
            ELSE NULL
        END AS short_liq_count,
        a.liq_status,
        a.bid_depth_10_avg,
        a.ask_depth_10_avg,
        a.obi_avg,
        a.obi_last,
        a.obi_10bps_avg,
        a.obi_10bps_last,
        a.obi_10bps_status,
        a.bid_depth_10bps_usd_avg,
        a.ask_depth_10bps_usd_avg,
        a.bid_depth_10bps_usd_min,
        a.ask_depth_10bps_usd_min,
        a.spread_bps_avg,
        a.spread_bps_max,
        CASE
            WHEN a.book_status = 'NOT_COLLECTED' THEN NULL
            ELSE rb.bid_qty_px_5bps
        END AS bid_qty_px_5bps,
        CASE
            WHEN a.book_status = 'NOT_COLLECTED' THEN NULL
            ELSE rb.ask_qty_px_5bps
        END AS ask_qty_px_5bps,
        CASE
            WHEN a.book_status = 'NOT_COLLECTED' THEN NULL
            ELSE rb.bid_qty_px_25bps
        END AS bid_qty_px_25bps,
        CASE
            WHEN a.book_status = 'NOT_COLLECTED' THEN NULL
            ELSE rb.ask_qty_px_25bps
        END AS ask_qty_px_25bps,
        CASE
            WHEN a.book_status = 'NOT_COLLECTED' THEN NULL
            ELSE rb.bid_covered_bps
        END AS bid_covered_bps,
        CASE
            WHEN a.book_status = 'NOT_COLLECTED' THEN NULL
            ELSE rb.ask_covered_bps
        END AS ask_covered_bps,
        CASE
            WHEN a.book_status = 'NOT_COLLECTED' THEN NULL
            ELSE rb.bid_exhausted_minutes
        END AS bid_exhausted_minutes,
        CASE
            WHEN a.book_status = 'NOT_COLLECTED' THEN NULL
            ELSE rb.ask_exhausted_minutes
        END AS ask_exhausted_minutes,
        a.book_status,
{spot_select},
        a.minutes_final
    FROM agg a
    LEFT JOIN ratios r
      ON r.symbol = a.symbol
     AND r.ratio_time = a.bucket + INTERVAL '5 minutes'
    LEFT JOIN raw_book rb
      ON rb.symbol = a.symbol
     AND rb.bucket = a.bucket
    LEFT JOIN raw_liq rl
      ON rl.symbol = a.symbol
     AND rl.bucket = a.bucket
    LEFT JOIN raw_kline rk
      ON rk.symbol = a.symbol
     AND rk.bucket = a.bucket
    LEFT JOIN raw_mark rm
      ON rm.symbol = a.symbol
     AND rm.bucket = a.bucket
    LEFT JOIN public.bn_spot_pairs sp
      ON sp.perp_symbol = a.symbol
     AND sp.status IN ('VALID', 'DELISTED')
    LEFT JOIN raw_spot rs
      ON rs.symbol = a.symbol
     AND rs.bucket = a.bucket
),
upserted AS (
    INSERT INTO {tbl} (
        symbol, time,
        open, high, low, close, high_minute, low_minute,
        volume, volume_usd, buy_volume_usd, sell_volume_usd,
        delta_usd, trade_count, avg_trade_size_usd, taker_buy_volume,
        cvd_last, cvd_status, trade_status,
        oi, oi_usd, oi_status,
        funding_rate, funding_interval_hours, next_funding_time, funding_status,
        basis_mark_index_bps_avg, basis_mark_index_bps_last,
        basis_mark_index_bps_min, basis_mark_index_bps_max,
        mark_close, index_close, basis_status,
        account_ls_ratio, account_ls_status, account_ls_time,
        account_ls_source, account_ls_known_at,
        top_position_ls_ratio, top_position_ls_status, top_position_ls_time,
        top_position_ls_source, top_position_ls_known_at,
        top_account_ls_ratio, top_account_ls_status, top_account_ls_time,
        top_account_ls_source, top_account_ls_known_at,
        long_liq_usd, short_liq_usd, liq_count,
        liq_max_single_usd, long_liq_count, short_liq_count, liq_status,
        bid_depth_10_avg, ask_depth_10_avg, obi_avg, obi_last,
        obi_10bps_avg, obi_10bps_last, obi_10bps_status,
        bid_depth_10bps_usd_avg, ask_depth_10bps_usd_avg,
        bid_depth_10bps_usd_min, ask_depth_10bps_usd_min,
        spread_bps_avg, spread_bps_max,
        bid_qty_px_5bps, ask_qty_px_5bps,
        bid_qty_px_25bps, ask_qty_px_25bps,
        bid_covered_bps, ask_covered_bps,
        bid_exhausted_minutes, ask_exhausted_minutes,
        book_status,
        spot_status, spot_volume_usd, spot_taker_buy_usd, spot_delta_usd,
        spot_trades, spot_share, spot_premium,
        minutes_final, ratios_complete
    )
    SELECT
        symbol, time,
        open, high, low, close, high_minute, low_minute,
        volume, volume_usd, buy_volume_usd, sell_volume_usd,
        delta_usd, trade_count, avg_trade_size_usd, taker_buy_volume,
        cvd_last, cvd_status, trade_status,
        oi, oi_usd, oi_status,
        funding_rate, funding_interval_hours, next_funding_time, funding_status,
        basis_mark_index_bps_avg, basis_mark_index_bps_last,
        basis_mark_index_bps_min, basis_mark_index_bps_max,
        mark_close, index_close, basis_status,
        account_ls_ratio, account_ls_status, account_ls_time,
        account_ls_source, account_ls_known_at,
        top_position_ls_ratio, top_position_ls_status, top_position_ls_time,
        top_position_ls_source, top_position_ls_known_at,
        top_account_ls_ratio, top_account_ls_status, top_account_ls_time,
        top_account_ls_source, top_account_ls_known_at,
        long_liq_usd, short_liq_usd, liq_count,
        liq_max_single_usd, long_liq_count, short_liq_count, liq_status,
        bid_depth_10_avg, ask_depth_10_avg, obi_avg, obi_last,
        obi_10bps_avg, obi_10bps_last, obi_10bps_status,
        bid_depth_10bps_usd_avg, ask_depth_10bps_usd_avg,
        bid_depth_10bps_usd_min, ask_depth_10bps_usd_min,
        spread_bps_avg, spread_bps_max,
        bid_qty_px_5bps, ask_qty_px_5bps,
        bid_qty_px_25bps, ask_qty_px_25bps,
        bid_covered_bps, ask_covered_bps,
        bid_exhausted_minutes, ask_exhausted_minutes,
        book_status,
        spot_status, spot_volume_usd, spot_taker_buy_usd, spot_delta_usd,
        spot_trades, spot_share, spot_premium,
        minutes_final,
        (
            account_ls_status <> 'PENDING'
            AND top_position_ls_status <> 'PENDING'
            AND top_account_ls_status <> 'PENDING'
        ) AS ratios_complete
    FROM staged
    ON CONFLICT (symbol, time) DO UPDATE SET
        {all_set_clause}
    WHERE {diff_clause}
    RETURNING (xmax = 0) AS inserted
)
SELECT
    (SELECT count(*)::int FROM staged) AS rows_scanned,
    count(*) FILTER (WHERE inserted)::int AS rows_inserted,
    count(*) FILTER (WHERE NOT inserted)::int AS rows_updated
FROM upserted
"""


UPSERT_5M_SQL = _build_upsert_5m_sql()


def _build_pass2_patch_5m_sql() -> str:
    spot_calc = _spot_5m_select_sql(
        bucket_expr="p.time",
        perp_vol_expr="p.volume_usd",
        perp_close_expr="p.close",
        now_expr="$3::timestamptz",
        timeout_expr="$4::interval",
        alias_prefix="calc_",
    )
    return f"""
WITH pending AS MATERIALIZED (
    SELECT
        symbol,
        time,
        close,
        volume_usd,
        account_ls_status,
        top_position_ls_status,
        top_account_ls_status,
        spot_status
    FROM bn.market_features_5m
    WHERE time >= $1::timestamptz
      AND time < $2::timestamptz
      AND (NOT ratios_complete OR spot_status = 'PENDING')
),
ratios AS (
    SELECT
        r.symbol,
        r.time AS ratio_time,
        max(r.ratio::float8) FILTER (WHERE r.metric = 'global_account') AS acc_ratio,
        max(r.receipt_timestamp) FILTER (WHERE r.metric = 'global_account')
            AS acc_known_at,
        max(r.ratio::float8) FILTER (WHERE r.metric = 'top_position') AS tp_ratio,
        max(r.receipt_timestamp) FILTER (WHERE r.metric = 'top_position')
            AS tp_known_at,
        max(r.ratio::float8) FILTER (WHERE r.metric = 'top_account') AS ta_ratio,
        max(r.receipt_timestamp) FILTER (WHERE r.metric = 'top_account')
            AS ta_known_at
    FROM public.bn_ratios_5m r
    WHERE r.time > $1::timestamptz
      AND r.time <= $2::timestamptz
      AND r.metric IN ('global_account', 'top_position', 'top_account')
      AND EXISTS (
          SELECT 1 FROM pending p
          WHERE p.symbol = r.symbol
            AND p.time + INTERVAL '5 minutes' = r.time
      )
    GROUP BY r.symbol, r.time
),
raw_spot AS (
    SELECT
        k.symbol,
        public.time_bucket(
            INTERVAL '5 minutes',
            k.time,
            TIMESTAMPTZ '1970-01-01 00:00:00+00'
        ) AS bucket,
        count(*)::smallint AS spot_minutes,
        sum(k.quote_volume::float8) AS spot_volume_usd,
        sum(k.taker_buy_quote_volume::float8) AS spot_taker_buy_usd,
        sum((2 * k.taker_buy_quote_volume - k.quote_volume)::float8)
            AS spot_delta_usd,
        sum(k.trades)::bigint AS spot_trades,
        (array_agg(k.close::float8 ORDER BY k.time DESC))[1] AS spot_last_close
    FROM public.bn_spot_kline_1m k
    WHERE k.time >= $1::timestamptz
      AND k.time < $2::timestamptz
      AND EXISTS (
          SELECT 1 FROM pending p
          WHERE p.spot_status = 'PENDING'
            AND p.symbol = k.symbol
            AND k.time >= p.time
            AND k.time < p.time + INTERVAL '5 minutes'
      )
    GROUP BY k.symbol, 2
),
spot_eval AS (
    SELECT
        p.symbol,
        p.time,
{spot_calc}
    FROM pending p
    LEFT JOIN public.bn_spot_pairs sp
      ON sp.perp_symbol = p.symbol
     AND sp.status IN ('VALID', 'DELISTED')
    LEFT JOIN raw_spot rs
      ON rs.symbol = p.symbol
     AND rs.bucket = p.time
    WHERE p.spot_status = 'PENDING'
),
resolved AS (
    SELECT
        p.symbol,
        p.time,
        CASE
            WHEN p.account_ls_status = 'PENDING' AND r.acc_ratio IS NOT NULL
            THEN r.acc_ratio
            ELSE NULL
        END AS new_acc_ratio,
        CASE
            WHEN p.account_ls_status = 'PENDING' AND r.acc_ratio IS NOT NULL
            THEN 'VALID'
            WHEN p.account_ls_status = 'PENDING'
                 AND ($3::timestamptz - (p.time + INTERVAL '5 minutes')) >= $4::interval
            THEN 'MISSING'
            ELSE p.account_ls_status
        END AS new_acc_status,
        CASE
            WHEN p.account_ls_status = 'PENDING' AND r.acc_ratio IS NOT NULL
            THEN p.time + INTERVAL '5 minutes'
            ELSE NULL
        END AS new_acc_time,
        CASE
            WHEN p.account_ls_status = 'PENDING' AND r.acc_ratio IS NOT NULL
            THEN 'live'
            ELSE NULL
        END AS new_acc_source,
        CASE
            WHEN p.account_ls_status = 'PENDING' AND r.acc_ratio IS NOT NULL
            THEN r.acc_known_at
            ELSE NULL
        END AS new_acc_known_at,
        CASE
            WHEN p.top_position_ls_status = 'PENDING' AND r.tp_ratio IS NOT NULL
            THEN r.tp_ratio
            ELSE NULL
        END AS new_tp_ratio,
        CASE
            WHEN p.top_position_ls_status = 'PENDING' AND r.tp_ratio IS NOT NULL
            THEN 'VALID'
            WHEN p.top_position_ls_status = 'PENDING'
                 AND ($3::timestamptz - (p.time + INTERVAL '5 minutes')) >= $4::interval
            THEN 'MISSING'
            ELSE p.top_position_ls_status
        END AS new_tp_status,
        CASE
            WHEN p.top_position_ls_status = 'PENDING' AND r.tp_ratio IS NOT NULL
            THEN p.time + INTERVAL '5 minutes'
            ELSE NULL
        END AS new_tp_time,
        CASE
            WHEN p.top_position_ls_status = 'PENDING' AND r.tp_ratio IS NOT NULL
            THEN 'live'
            ELSE NULL
        END AS new_tp_source,
        CASE
            WHEN p.top_position_ls_status = 'PENDING' AND r.tp_ratio IS NOT NULL
            THEN r.tp_known_at
            ELSE NULL
        END AS new_tp_known_at,
        CASE
            WHEN p.top_account_ls_status = 'PENDING' AND r.ta_ratio IS NOT NULL
            THEN r.ta_ratio
            ELSE NULL
        END AS new_ta_ratio,
        CASE
            WHEN p.top_account_ls_status = 'PENDING' AND r.ta_ratio IS NOT NULL
            THEN 'VALID'
            WHEN p.top_account_ls_status = 'PENDING'
                 AND ($3::timestamptz - (p.time + INTERVAL '5 minutes')) >= $4::interval
            THEN 'MISSING'
            ELSE p.top_account_ls_status
        END AS new_ta_status,
        CASE
            WHEN p.top_account_ls_status = 'PENDING' AND r.ta_ratio IS NOT NULL
            THEN p.time + INTERVAL '5 minutes'
            ELSE NULL
        END AS new_ta_time,
        CASE
            WHEN p.top_account_ls_status = 'PENDING' AND r.ta_ratio IS NOT NULL
            THEN 'live'
            ELSE NULL
        END AS new_ta_source,
        CASE
            WHEN p.top_account_ls_status = 'PENDING' AND r.ta_ratio IS NOT NULL
            THEN r.ta_known_at
            ELSE NULL
        END AS new_ta_known_at,
        (p.spot_status = 'PENDING') AS patch_spot,
        CASE
            WHEN p.spot_status = 'PENDING' THEN se.calc_spot_status
            ELSE p.spot_status
        END AS new_spot_status,
        se.calc_spot_volume_usd AS new_spot_volume_usd,
        se.calc_spot_taker_buy_usd AS new_spot_taker_buy_usd,
        se.calc_spot_delta_usd AS new_spot_delta_usd,
        se.calc_spot_trades AS new_spot_trades,
        se.calc_spot_share AS new_spot_share,
        se.calc_spot_premium AS new_spot_premium
    FROM pending p
    LEFT JOIN ratios r
      ON r.symbol = p.symbol
     AND r.ratio_time = p.time + INTERVAL '5 minutes'
    LEFT JOIN spot_eval se
      ON se.symbol = p.symbol
     AND se.time = p.time
),
updated AS (
    UPDATE bn.market_features_5m f
    SET
        account_ls_ratio = COALESCE(res.new_acc_ratio, f.account_ls_ratio),
        account_ls_status = res.new_acc_status,
        account_ls_time = COALESCE(res.new_acc_time, f.account_ls_time),
        account_ls_source = COALESCE(res.new_acc_source, f.account_ls_source),
        account_ls_known_at = COALESCE(res.new_acc_known_at, f.account_ls_known_at),
        top_position_ls_ratio = COALESCE(res.new_tp_ratio, f.top_position_ls_ratio),
        top_position_ls_status = res.new_tp_status,
        top_position_ls_time = COALESCE(res.new_tp_time, f.top_position_ls_time),
        top_position_ls_source = COALESCE(res.new_tp_source, f.top_position_ls_source),
        top_position_ls_known_at = COALESCE(
            res.new_tp_known_at, f.top_position_ls_known_at
        ),
        top_account_ls_ratio = COALESCE(res.new_ta_ratio, f.top_account_ls_ratio),
        top_account_ls_status = res.new_ta_status,
        top_account_ls_time = COALESCE(res.new_ta_time, f.top_account_ls_time),
        top_account_ls_source = COALESCE(res.new_ta_source, f.top_account_ls_source),
        top_account_ls_known_at = COALESCE(
            res.new_ta_known_at, f.top_account_ls_known_at
        ),
        spot_status = CASE
            WHEN res.patch_spot THEN res.new_spot_status
            ELSE f.spot_status
        END,
        spot_volume_usd = CASE
            WHEN res.patch_spot THEN res.new_spot_volume_usd
            ELSE f.spot_volume_usd
        END,
        spot_taker_buy_usd = CASE
            WHEN res.patch_spot THEN res.new_spot_taker_buy_usd
            ELSE f.spot_taker_buy_usd
        END,
        spot_delta_usd = CASE
            WHEN res.patch_spot THEN res.new_spot_delta_usd
            ELSE f.spot_delta_usd
        END,
        spot_trades = CASE
            WHEN res.patch_spot THEN res.new_spot_trades
            ELSE f.spot_trades
        END,
        spot_share = CASE
            WHEN res.patch_spot THEN res.new_spot_share
            ELSE f.spot_share
        END,
        spot_premium = CASE
            WHEN res.patch_spot THEN res.new_spot_premium
            ELSE f.spot_premium
        END,
        ratios_complete = (
            res.new_acc_status <> 'PENDING'
            AND res.new_tp_status <> 'PENDING'
            AND res.new_ta_status <> 'PENDING'
        ),
        revision_count = f.revision_count + 1,
        updated_at = now()
    FROM resolved res
    WHERE f.symbol = res.symbol
      AND f.time = res.time
      AND f.time >= $1::timestamptz
      AND f.time < $2::timestamptz
      AND (
          f.account_ls_status IS DISTINCT FROM res.new_acc_status
          OR f.top_position_ls_status IS DISTINCT FROM res.new_tp_status
          OR f.top_account_ls_status IS DISTINCT FROM res.new_ta_status
          OR (
              res.patch_spot
              AND f.spot_status IS DISTINCT FROM res.new_spot_status
          )
      )
    RETURNING
        (
            res.new_acc_status <> 'PENDING'
            AND res.new_tp_status <> 'PENDING'
            AND res.new_ta_status <> 'PENDING'
            AND coalesce(res.new_spot_status, '') <> 'PENDING'
        ) AS completed,
        (
            res.new_acc_status = 'MISSING'
            OR res.new_tp_status = 'MISSING'
            OR res.new_ta_status = 'MISSING'
            OR res.new_spot_status = 'MISSING'
        ) AS marked_missing
)
SELECT
    (SELECT count(*)::int FROM pending) AS pending_scanned,
    count(*)::int AS rows_updated,
    count(*) FILTER (WHERE completed)::int AS rows_completed,
    count(*) FILTER (WHERE marked_missing)::int AS rows_marked_missing
FROM updated
"""


PASS2_PATCH_5M_SQL = _build_pass2_patch_5m_sql()


def _build_patch_spot_5m_sql() -> str:
    spot_calc = _spot_5m_select_sql(
        bucket_expr="f.time",
        perp_vol_expr="f.volume_usd",
        perp_close_expr="f.close",
        now_expr="$4::timestamptz",
        timeout_expr="$5::interval",
        alias_prefix="new_",
    )
    diff = " OR ".join(
        f"f.{col} IS DISTINCT FROM res.new_{col}" for col in SPOT_5M_COLUMNS
    )
    set_cols = ",\n        ".join(f"{col} = res.new_{col}" for col in SPOT_5M_COLUMNS)
    return f"""
WITH target AS MATERIALIZED (
    SELECT symbol, time, close, volume_usd
    FROM bn.market_features_5m
    WHERE time >= $1::timestamptz
      AND time < $2::timestamptz
      AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))
),
raw_spot AS (
    SELECT
        symbol,
        public.time_bucket(
            INTERVAL '5 minutes',
            time,
            TIMESTAMPTZ '1970-01-01 00:00:00+00'
        ) AS bucket,
        count(*)::smallint AS spot_minutes,
        sum(quote_volume::float8) AS spot_volume_usd,
        sum(taker_buy_quote_volume::float8) AS spot_taker_buy_usd,
        sum((2 * taker_buy_quote_volume - quote_volume)::float8) AS spot_delta_usd,
        sum(trades)::bigint AS spot_trades,
        (array_agg(close::float8 ORDER BY time DESC))[1] AS spot_last_close
    FROM public.bn_spot_kline_1m
    WHERE time >= $1::timestamptz
      AND time < $2::timestamptz
      AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))
    GROUP BY symbol, 2
),
resolved AS (
    SELECT
        f.symbol,
        f.time,
{spot_calc}
    FROM target f
    LEFT JOIN public.bn_spot_pairs sp
      ON sp.perp_symbol = f.symbol
     AND sp.status IN ('VALID', 'DELISTED')
    LEFT JOIN raw_spot rs
      ON rs.symbol = f.symbol
     AND rs.bucket = f.time
),
updated AS (
    UPDATE bn.market_features_5m f
    SET
        {set_cols},
        revision_count = f.revision_count + 1,
        updated_at = now()
    FROM resolved res
    WHERE f.symbol = res.symbol
      AND f.time = res.time
      AND f.time >= $1::timestamptz
      AND f.time < $2::timestamptz
      AND ({diff})
    RETURNING 1
)
SELECT
    (SELECT count(*)::int FROM target) AS rows_scanned,
    count(*)::int AS rows_updated
FROM updated
"""


PATCH_SPOT_5M_SQL = _build_patch_spot_5m_sql()

APPLY_ARCHIVE_RATIOS_5M_SQL = """
WITH incoming AS (
    SELECT
        symbol,
        bucket_time AS time,
        max(ratio) FILTER (WHERE metric = 'global_account') AS acc_ratio,
        max(known_at) FILTER (WHERE metric = 'global_account') AS acc_known_at,
        max(ratio) FILTER (WHERE metric = 'top_position') AS tp_ratio,
        max(known_at) FILTER (WHERE metric = 'top_position') AS tp_known_at,
        max(ratio) FILTER (WHERE metric = 'top_account') AS ta_ratio,
        max(known_at) FILTER (WHERE metric = 'top_account') AS ta_known_at
    FROM unnest(
        $1::text[],
        $2::timestamptz[],
        $3::text[],
        $4::double precision[],
        $5::timestamptz[]
    ) AS u(symbol, bucket_time, metric, ratio, known_at)
    GROUP BY symbol, bucket_time
),
resolved AS (
    SELECT
        f.symbol,
        f.time,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (f.account_ls_status = 'VALID' AND f.account_ls_source = 'live')
            THEN f.account_ls_ratio
            WHEN i.acc_ratio IS NOT NULL THEN i.acc_ratio
            ELSE f.account_ls_ratio
        END AS new_acc_ratio,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (f.account_ls_status = 'VALID' AND f.account_ls_source = 'live')
            THEN f.account_ls_status
            WHEN i.acc_ratio IS NOT NULL THEN 'VALID'
            ELSE f.account_ls_status
        END AS new_acc_status,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (f.account_ls_status = 'VALID' AND f.account_ls_source = 'live')
            THEN f.account_ls_time
            WHEN i.acc_ratio IS NOT NULL THEN f.time + INTERVAL '5 minutes'
            ELSE f.account_ls_time
        END AS new_acc_time,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (f.account_ls_status = 'VALID' AND f.account_ls_source = 'live')
            THEN f.account_ls_source
            WHEN i.acc_ratio IS NOT NULL THEN 'archive'
            ELSE f.account_ls_source
        END AS new_acc_source,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (f.account_ls_status = 'VALID' AND f.account_ls_source = 'live')
            THEN f.account_ls_known_at
            WHEN i.acc_ratio IS NOT NULL THEN i.acc_known_at
            ELSE f.account_ls_known_at
        END AS new_acc_known_at,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (
                     f.top_position_ls_status = 'VALID'
                     AND f.top_position_ls_source = 'live'
                 )
            THEN f.top_position_ls_ratio
            WHEN i.tp_ratio IS NOT NULL THEN i.tp_ratio
            ELSE f.top_position_ls_ratio
        END AS new_tp_ratio,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (
                     f.top_position_ls_status = 'VALID'
                     AND f.top_position_ls_source = 'live'
                 )
            THEN f.top_position_ls_status
            WHEN i.tp_ratio IS NOT NULL THEN 'VALID'
            ELSE f.top_position_ls_status
        END AS new_tp_status,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (
                     f.top_position_ls_status = 'VALID'
                     AND f.top_position_ls_source = 'live'
                 )
            THEN f.top_position_ls_time
            WHEN i.tp_ratio IS NOT NULL THEN f.time + INTERVAL '5 minutes'
            ELSE f.top_position_ls_time
        END AS new_tp_time,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (
                     f.top_position_ls_status = 'VALID'
                     AND f.top_position_ls_source = 'live'
                 )
            THEN f.top_position_ls_source
            WHEN i.tp_ratio IS NOT NULL THEN 'archive'
            ELSE f.top_position_ls_source
        END AS new_tp_source,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (
                     f.top_position_ls_status = 'VALID'
                     AND f.top_position_ls_source = 'live'
                 )
            THEN f.top_position_ls_known_at
            WHEN i.tp_ratio IS NOT NULL THEN i.tp_known_at
            ELSE f.top_position_ls_known_at
        END AS new_tp_known_at,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (
                     f.top_account_ls_status = 'VALID'
                     AND f.top_account_ls_source = 'live'
                 )
            THEN f.top_account_ls_ratio
            WHEN i.ta_ratio IS NOT NULL THEN i.ta_ratio
            ELSE f.top_account_ls_ratio
        END AS new_ta_ratio,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (
                     f.top_account_ls_status = 'VALID'
                     AND f.top_account_ls_source = 'live'
                 )
            THEN f.top_account_ls_status
            WHEN i.ta_ratio IS NOT NULL THEN 'VALID'
            ELSE f.top_account_ls_status
        END AS new_ta_status,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (
                     f.top_account_ls_status = 'VALID'
                     AND f.top_account_ls_source = 'live'
                 )
            THEN f.top_account_ls_time
            WHEN i.ta_ratio IS NOT NULL THEN f.time + INTERVAL '5 minutes'
            ELSE f.top_account_ls_time
        END AS new_ta_time,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (
                     f.top_account_ls_status = 'VALID'
                     AND f.top_account_ls_source = 'live'
                 )
            THEN f.top_account_ls_source
            WHEN i.ta_ratio IS NOT NULL THEN 'archive'
            ELSE f.top_account_ls_source
        END AS new_ta_source,
        CASE
            WHEN f.trade_status = 'NOT_COLLECTED'
                 OR (
                     f.top_account_ls_status = 'VALID'
                     AND f.top_account_ls_source = 'live'
                 )
            THEN f.top_account_ls_known_at
            WHEN i.ta_ratio IS NOT NULL THEN i.ta_known_at
            ELSE f.top_account_ls_known_at
        END AS new_ta_known_at
    FROM bn.market_features_5m f
    JOIN incoming i
      ON i.symbol = f.symbol
     AND i.time = f.time
    WHERE f.time >= $6::timestamptz
      AND f.time < $7::timestamptz
),
updated AS (
    UPDATE bn.market_features_5m f
    SET
        account_ls_ratio = r.new_acc_ratio,
        account_ls_status = r.new_acc_status,
        account_ls_time = r.new_acc_time,
        account_ls_source = r.new_acc_source,
        account_ls_known_at = r.new_acc_known_at,
        top_position_ls_ratio = r.new_tp_ratio,
        top_position_ls_status = r.new_tp_status,
        top_position_ls_time = r.new_tp_time,
        top_position_ls_source = r.new_tp_source,
        top_position_ls_known_at = r.new_tp_known_at,
        top_account_ls_ratio = r.new_ta_ratio,
        top_account_ls_status = r.new_ta_status,
        top_account_ls_time = r.new_ta_time,
        top_account_ls_source = r.new_ta_source,
        top_account_ls_known_at = r.new_ta_known_at,
        ratios_complete = (
            r.new_acc_status <> 'PENDING'
            AND r.new_tp_status <> 'PENDING'
            AND r.new_ta_status <> 'PENDING'
        ),
        revision_count = f.revision_count + 1,
        updated_at = now()
    FROM resolved r
    WHERE f.symbol = r.symbol
      AND f.time = r.time
      AND f.time >= $6::timestamptz
      AND f.time < $7::timestamptz
      AND (
          f.account_ls_ratio IS DISTINCT FROM r.new_acc_ratio
          OR f.account_ls_status IS DISTINCT FROM r.new_acc_status
          OR f.account_ls_source IS DISTINCT FROM r.new_acc_source
          OR f.account_ls_known_at IS DISTINCT FROM r.new_acc_known_at
          OR f.top_position_ls_ratio IS DISTINCT FROM r.new_tp_ratio
          OR f.top_position_ls_status IS DISTINCT FROM r.new_tp_status
          OR f.top_position_ls_source IS DISTINCT FROM r.new_tp_source
          OR f.top_position_ls_known_at IS DISTINCT FROM r.new_tp_known_at
          OR f.top_account_ls_ratio IS DISTINCT FROM r.new_ta_ratio
          OR f.top_account_ls_status IS DISTINCT FROM r.new_ta_status
          OR f.top_account_ls_source IS DISTINCT FROM r.new_ta_source
          OR f.top_account_ls_known_at IS DISTINCT FROM r.new_ta_known_at
      )
    RETURNING 1
)
SELECT count(*)::int AS rows_updated FROM updated
"""


async def _try_lock_and_prepare(
    conn: Any,
    *,
    timeout_sql: str,
    pass_name: str,
    bucket_start: datetime,
    bucket_end: datetime,
) -> bool:
    if not await conn.fetchval("SELECT pg_try_advisory_xact_lock($1)", BN_5M_LOCK):
        log.warning(
            "bn_features_5m_pass_skipped_lock",
            pass_name=pass_name,
            lock_key=BN_5M_LOCK,
            bucket_start=bucket_start.astimezone(UTC).isoformat(),
            bucket_end=bucket_end.astimezone(UTC).isoformat(),
        )
        return False
    await conn.execute(timeout_sql)
    return True


async def upsert_5m_range(
    conn: Any,
    start: datetime,
    end: datetime,
    *,
    now: datetime,
    symbols: Sequence[str] | None = None,
    missing_timeout: timedelta = RATIO_MISSING_TIMEOUT,
) -> dict[str, int]:
    """Aggregate ``bn.market_features_1m`` finals in ``[start, end)`` into 5m table."""
    start_utc = floor_5m(start)
    end_utc = floor_5m(end)
    if start_utc >= end_utc:
        return {"rows_scanned": 0, "rows_inserted": 0, "rows_updated": 0}
    sym_arg = list(symbols) if symbols is not None else None
    row = await conn.fetchrow(
        UPSERT_5M_SQL,
        start_utc,
        end_utc,
        sym_arg,
        now.astimezone(UTC),
        missing_timeout,
    )
    return {
        "rows_scanned": int(row["rows_scanned"] or 0) if row else 0,
        "rows_inserted": int(row["rows_inserted"] or 0) if row else 0,
        "rows_updated": int(row["rows_updated"] or 0) if row else 0,
    }


async def run_5m_pass1(
    pool: Any,
    now: datetime,
    *,
    lookback_buckets: int = PASS1_LOOKBACK_BUCKETS,
    repair_lookback: timedelta = PASS1_REPAIR_LOOKBACK,
) -> dict[str, int] | None:
    """Pass 1 (:02:30 / :07:30): aggregate latest 2 buckets & repair 2h holes."""
    now_utc = now.astimezone(UTC)
    end = floor_5m(now_utc)
    start = end - FIVE_MINUTES * max(1, lookback_buckets)
    repair_start = floor_5m(end - repair_lookback)

    async def _run(conn: Any) -> dict[str, int] | None:
        repair_buckets: list[datetime] = []
        async with conn.transaction():
            if not await _try_lock_and_prepare(
                conn,
                timeout_sql=STATEMENT_TIMEOUT_SQL,
                pass_name="pass1",
                bucket_start=start,
                bucket_end=end,
            ):
                return None
            totals = await upsert_5m_range(conn, start, end, now=now_utc)
            if repair_start < start:
                rows = await conn.fetch(FIND_REPAIR_5M_BUCKETS_SQL, repair_start, start)
                repair_buckets = [floor_5m(r["bucket"]) for r in rows]

        repaired_count = 0
        for bucket in repair_buckets:
            bucket_end = bucket + FIVE_MINUTES
            async with conn.transaction():
                if not await _try_lock_and_prepare(
                    conn,
                    timeout_sql=STATEMENT_TIMEOUT_SQL,
                    pass_name="pass1_repair",
                    bucket_start=bucket,
                    bucket_end=bucket_end,
                ):
                    break
                part = await upsert_5m_range(conn, bucket, bucket_end, now=now_utc)
                totals["rows_scanned"] += part["rows_scanned"]
                totals["rows_inserted"] += part["rows_inserted"]
                totals["rows_updated"] += part["rows_updated"]
                repaired_count += 1

        if repaired_count > 0:
            log.info(
                "bn_features_5m_pass1_repaired",
                repaired_buckets=repaired_count,
                first_bucket=repair_buckets[0].isoformat(),
                last_bucket=repair_buckets[repaired_count - 1].isoformat(),
                rows_inserted=totals["rows_inserted"],
                rows_updated=totals["rows_updated"],
            )
        totals["repaired_buckets"] = repaired_count
        return totals

    if _is_pool(pool):
        async with pool.acquire() as conn:
            return await _run(conn)
    return await _run(pool)


async def run_5m_pass2(
    pool: Any,
    now: datetime,
    *,
    lookback: timedelta = PASS2_SCAN_LOOKBACK,
    missing_timeout: timedelta = RATIO_MISSING_TIMEOUT,
) -> dict[str, int] | None:
    """Pass 2 (:04:50 / :09:50): patch arriving ratios & mark >35m timeouts MISSING."""
    now_utc = now.astimezone(UTC)
    end = floor_5m(now_utc)
    start = floor_5m(end - lookback)

    async def _run(conn: Any) -> dict[str, int] | None:
        async with conn.transaction():
            if not await _try_lock_and_prepare(
                conn,
                timeout_sql=STATEMENT_TIMEOUT_SQL,
                pass_name="pass2",
                bucket_start=start,
                bucket_end=end,
            ):
                return None
            row = await conn.fetchrow(
                PASS2_PATCH_5M_SQL, start, end, now_utc, missing_timeout
            )
            return {
                "pending_scanned": int(row["pending_scanned"] or 0) if row else 0,
                "rows_updated": int(row["rows_updated"] or 0) if row else 0,
                "rows_completed": int(row["rows_completed"] or 0) if row else 0,
                "rows_marked_missing": (
                    int(row["rows_marked_missing"] or 0) if row else 0
                ),
            }

    if _is_pool(pool):
        async with pool.acquire() as conn:
            return await _run(conn)
    return await _run(pool)


def affected_5m_buckets(
    minute_plan: Sequence[tuple[datetime, Sequence[str]]],
) -> dict[datetime, tuple[str, ...]]:
    """Group ``(minute, symbols)`` pairs into sorted ``{bucket_5m: sorted_symbols}``."""
    grouped: dict[datetime, set[str]] = {}
    for minute, symbols in minute_plan:
        bucket = floor_5m(minute)
        grouped.setdefault(bucket, set()).update(symbols)
    return {b: tuple(sorted(syms)) for b, syms in sorted(grouped.items())}


async def reroll_5m_buckets(
    pool: Any,
    buckets: Mapping[datetime, Sequence[str]],
    *,
    now: datetime,
) -> dict[str, int] | None:
    """Re-roll specific ``(bucket, symbols)`` affected by late 1m kline revisions."""
    non_empty = [
        (floor_5m(b), list(syms)) for b, syms in sorted(buckets.items()) if syms
    ]
    if not non_empty:
        return {"buckets": 0, "rows_scanned": 0, "rows_inserted": 0, "rows_updated": 0}
    now_utc = now.astimezone(UTC)
    totals = {"buckets": 0, "rows_scanned": 0, "rows_inserted": 0, "rows_updated": 0}
    range_start = non_empty[0][0]
    range_end = non_empty[-1][0] + FIVE_MINUTES

    async def _run(conn: Any) -> dict[str, int] | None:
        async with conn.transaction():
            if not await _try_lock_and_prepare(
                conn,
                timeout_sql=STATEMENT_TIMEOUT_SQL,
                pass_name="reroll",
                bucket_start=range_start,
                bucket_end=range_end,
            ):
                return None
            for bucket, syms in non_empty:
                part = await upsert_5m_range(
                    conn,
                    bucket,
                    bucket + FIVE_MINUTES,
                    now=now_utc,
                    symbols=syms,
                )
                totals["buckets"] += 1
                totals["rows_scanned"] += part["rows_scanned"]
                totals["rows_inserted"] += part["rows_inserted"]
                totals["rows_updated"] += part["rows_updated"]
            return totals

    if _is_pool(pool):
        async with pool.acquire() as conn:
            return await _run(conn)
    return await _run(pool)


async def patch_spot_5m_range(
    conn: Any,
    start: datetime,
    end: datetime,
    *,
    now: datetime,
    symbols: Sequence[str] | None = None,
    missing_timeout: timedelta = RATIO_MISSING_TIMEOUT,
) -> dict[str, int]:
    """Update ONLY the 7 spot columns on existing bn.market_features_5m rows."""
    start_utc = floor_5m(start)
    end_utc = floor_5m(end)
    if start_utc >= end_utc:
        return {"rows_scanned": 0, "rows_updated": 0}
    sym_arg = list(symbols) if symbols is not None else None
    row = await conn.fetchrow(
        PATCH_SPOT_5M_SQL,
        start_utc,
        end_utc,
        sym_arg,
        now.astimezone(UTC),
        missing_timeout,
    )
    return {
        "rows_scanned": int(row["rows_scanned"] or 0) if row else 0,
        "rows_updated": int(row["rows_updated"] or 0) if row else 0,
    }


async def apply_archive_ratios_5m(
    conn: Any,
    rows: Sequence[tuple[str, datetime, str, float, datetime]],
    *,
    start: datetime,
    end: datetime,
) -> int:
    """Patch ``bn.market_features_5m`` with archive ratios (never overwrites live)."""
    if not rows:
        return 0
    symbols = [r[0] for r in rows]
    buckets = [floor_5m(r[1]) for r in rows]
    metrics = [r[2] for r in rows]
    ratios = [float(r[3]) for r in rows]
    known_ats = [r[4].astimezone(UTC) for r in rows]
    updated = await conn.fetchval(
        APPLY_ARCHIVE_RATIOS_5M_SQL,
        symbols,
        buckets,
        metrics,
        ratios,
        known_ats,
        floor_5m(start),
        floor_5m(end),
    )
    return int(updated or 0)
