"""Read 30-day multi-timeframe OHLCV + feature bars for a cycle detail chart.

All reads execute inside a single read-only transaction with
``SET LOCAL statement_timeout = '10s'`` and query ``market_features_1m`` by
``(symbol, time)`` so PostgreSQL / TimescaleDB uses ``idx_features_symbol_time``.
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

UTC = timezone.utc
DISPLAY_WINDOW = timedelta(days=30)
BARS_TIMEOUT_SQL = "SET LOCAL statement_timeout = '10s'"
BARS_1M_TIMEOUT_SQL = "SET LOCAL statement_timeout = '20s'"

BarTf = Literal["1m", "5m", "15m", "1h", "1d"]
VALID_TFS: tuple[BarTf, ...] = ("1m", "5m", "15m", "1h", "1d")
BARS_TIMEOUT_SQL_BY_TF: dict[BarTf, str] = {
    "1m": BARS_1M_TIMEOUT_SQL,
    "5m": BARS_TIMEOUT_SQL,
    "15m": BARS_TIMEOUT_SQL,
    "1h": BARS_TIMEOUT_SQL,
    "1d": BARS_TIMEOUT_SQL,
}

CYCLE_FOR_BARS_SQL = """
SELECT id, symbol, status, start_at,
       coalesce(top_at, extreme_at) AS top_at,
       low_at, end_at
FROM library_cycles
WHERE id = $1
  AND direction = 'up'
  AND status IN ('complete', 'open')
"""

DATA_START_SQL = """
SELECT time
FROM market_features_1m
WHERE symbol = $1
ORDER BY time ASC
LIMIT 1
"""

DATA_START_5M_SQL = """
SELECT time
FROM market_features_5m
WHERE symbol = $1
ORDER BY time ASC
LIMIT 1
"""

BARS_5M_SQL = """
SELECT
    EXTRACT(EPOCH FROM time)::bigint AS t,
    open AS o,
    high AS h,
    low AS l,
    close AS c,
    CASE WHEN trade_status IN ('VALID', 'ZERO') THEN volume_usd ELSE NULL END
        AS volume_usd,
    CASE WHEN trade_status IN ('VALID', 'ZERO') THEN buy_volume_usd ELSE NULL END
        AS buy_volume_usd,
    CASE WHEN trade_status IN ('VALID', 'ZERO') THEN sell_volume_usd ELSE NULL END
        AS sell_volume_usd,
    CASE WHEN oi_status = 'VALID' AND oi_usd > 0 THEN oi_usd ELSE NULL END
        AS oi_usd,
    CASE WHEN funding_status = 'VALID' AND funding_rate IS NOT NULL
         THEN funding_rate * 10000.0 ELSE NULL END
        AS funding_bps,
    CASE WHEN account_ls_status = 'VALID' AND account_ls_ratio IS NOT NULL
         THEN account_ls_ratio ELSE NULL END
        AS account_ls,
    CASE WHEN top_position_ls_status = 'VALID' AND top_position_ls_ratio IS NOT NULL
         THEN top_position_ls_ratio ELSE NULL END
        AS top_position_ls,
    CASE WHEN top_account_ls_status = 'VALID' AND top_account_ls_ratio IS NOT NULL
         THEN top_account_ls_ratio ELSE NULL END
        AS top_account_ls,
    CASE WHEN liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
         THEN coalesce(long_liq_usd, 0.0) ELSE NULL END
        AS long_liq_usd,
    CASE WHEN liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
         THEN coalesce(short_liq_usd, 0.0) ELSE NULL END
        AS short_liq_usd,
    (minutes_final = 5) AS is_final
FROM market_features_5m
WHERE symbol = $1
  AND time >= $2
  AND time <= $3
ORDER BY time ASC
"""

BARS_1M_SQL = """
SELECT
    EXTRACT(EPOCH FROM time)::bigint AS t,
    price_open AS o,
    price_high AS h,
    price_low AS l,
    price_close AS c,
    CASE WHEN trade_status IN ('VALID', 'ZERO') THEN volume_usd ELSE NULL END
        AS volume_usd,
    CASE WHEN oi_status = 'VALID' AND oi_usd > 0 THEN oi_usd ELSE NULL END
        AS oi_usd,
    CASE WHEN funding_status = 'VALID' AND funding_rate IS NOT NULL
         THEN funding_rate * 10000.0 ELSE NULL END
        AS funding_bps,
    CASE WHEN account_ls_status = 'VALID' AND account_ls_ratio IS NOT NULL
         THEN account_ls_ratio ELSE NULL END
        AS account_ls,
    CASE WHEN top_position_ls_status = 'VALID' AND top_position_ls_ratio IS NOT NULL
         THEN top_position_ls_ratio ELSE NULL END
        AS top_position_ls,
    CASE WHEN top_account_ls_status = 'VALID' AND top_account_ls_ratio IS NOT NULL
         THEN top_account_ls_ratio ELSE NULL END
        AS top_account_ls,
    CASE WHEN liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
         THEN coalesce(long_liq_usd, 0.0) ELSE NULL END
        AS long_liq_usd,
    CASE WHEN liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')
         THEN coalesce(short_liq_usd, 0.0) ELSE NULL END
        AS short_liq_usd
FROM market_features_1m
WHERE symbol = $1
  AND time >= $2
  AND time <= $3
ORDER BY time ASC
"""


def _bucket_bars_sql(interval_literal: str) -> str:
    return f"""
SELECT
    EXTRACT(EPOCH FROM bucket)::bigint AS t,
    (array_agg(price_open ORDER BY time)
        FILTER (WHERE price_open IS NOT NULL))[1] AS o,
    max(price_high) AS h,
    min(price_low) AS l,
    (array_agg(price_close ORDER BY time DESC)
        FILTER (WHERE price_close IS NOT NULL))[1] AS c,
    sum(volume_usd ORDER BY time)
        FILTER (WHERE trade_status IN ('VALID', 'ZERO')) AS volume_usd,
    sum(buy_volume_usd ORDER BY time)
        FILTER (WHERE trade_status IN ('VALID', 'ZERO')) AS buy_volume_usd,
    sum(sell_volume_usd ORDER BY time)
        FILTER (WHERE trade_status IN ('VALID', 'ZERO')) AS sell_volume_usd,
    (array_agg(oi_usd ORDER BY time DESC)
        FILTER (WHERE oi_status = 'VALID' AND oi_usd > 0))[1] AS oi_usd,
    (array_agg(funding_rate * 10000.0 ORDER BY time DESC)
        FILTER (WHERE funding_status = 'VALID' AND funding_rate IS NOT NULL))[1]
        AS funding_bps,
    (array_agg(account_ls_ratio ORDER BY time DESC)
        FILTER (WHERE account_ls_status = 'VALID' AND account_ls_ratio IS NOT NULL))[1]
        AS account_ls,
    (array_agg(top_position_ls_ratio ORDER BY time DESC)
        FILTER (
            WHERE top_position_ls_status = 'VALID'
              AND top_position_ls_ratio IS NOT NULL
        ))[1]
        AS top_position_ls,
    (array_agg(top_account_ls_ratio ORDER BY time DESC)
        FILTER (
            WHERE top_account_ls_status = 'VALID'
              AND top_account_ls_ratio IS NOT NULL
        ))[1]
        AS top_account_ls,
    CASE
        WHEN bool_or(liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID'))
             AND NOT bool_or(liq_status = 'NOT_COLLECTED')
        THEN coalesce(
            sum(long_liq_usd ORDER BY time)
                FILTER (WHERE liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')),
            0.0
        )
        ELSE NULL
    END AS long_liq_usd,
    CASE
        WHEN bool_or(liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID'))
             AND NOT bool_or(liq_status = 'NOT_COLLECTED')
        THEN coalesce(
            sum(short_liq_usd ORDER BY time)
                FILTER (WHERE liq_status IN ('OBSERVED', 'NONE_OBSERVED', 'VALID')),
            0.0
        )
        ELSE NULL
    END AS short_liq_usd,
    (array_agg(coalesce(is_final, FALSE) ORDER BY time DESC))[1] AS is_final
FROM (
    SELECT
        time_bucket(
            INTERVAL '{interval_literal}',
            time,
            TIMESTAMPTZ '1970-01-01 00:00:00+00'
        ) AS bucket,
        time,
        price_open,
        price_high,
        price_low,
        price_close,
        volume_usd,
        buy_volume_usd,
        sell_volume_usd,
        trade_status,
        oi_usd,
        oi_status,
        funding_rate,
        funding_status,
        account_ls_ratio,
        account_ls_status,
        top_position_ls_ratio,
        top_position_ls_status,
        top_account_ls_ratio,
        top_account_ls_status,
        long_liq_usd,
        short_liq_usd,
        liq_status,
        is_final
    FROM market_features_1m
    WHERE symbol = $1
      AND time >= $2
      AND time <= $3
) src
GROUP BY bucket
ORDER BY bucket ASC
"""


BARS_SQL_BY_TF: dict[BarTf, str] = {
    "1m": BARS_1M_SQL,
    "5m": BARS_5M_SQL,
    "15m": _bucket_bars_sql("15 minutes"),
    "1h": _bucket_bars_sql("1 hour"),
    "1d": _bucket_bars_sql("1 day"),
}

COLUMN_NAMES_1M = (
    "t",
    "o",
    "h",
    "l",
    "c",
    "volume_usd",
    "oi_usd",
    "funding_bps",
    "account_ls",
    "top_position_ls",
    "top_account_ls",
    "long_liq_usd",
    "short_liq_usd",
)

COLUMN_NAMES = (
    "t",
    "o",
    "h",
    "l",
    "c",
    "volume_usd",
    "buy_volume_usd",
    "sell_volume_usd",
    "oi_usd",
    "funding_bps",
    "account_ls",
    "top_position_ls",
    "top_account_ls",
    "long_liq_usd",
    "short_liq_usd",
    "is_final",
)


def floor_minute(dt: datetime) -> datetime:
    return dt.astimezone(UTC).replace(second=0, microsecond=0)


def compute_display_window(
    start_at: datetime,
    span_end: datetime | None,
    *,
    data_start: datetime | None,
    now: datetime,
) -> tuple[datetime, datetime, float]:
    """Return ``(window_start, window_end, data_days)`` for the 30-day cycle chart.

    - ``span = start_at .. (span_end or floor_minute(now))``.
    - If ``span >= 30 d``, show the full span (clamped to ``[data_start, now_min]``).
    - If ``span < 30 d``, pad half the missing time before ``start_at`` and half
      after ``span_end``; if either side clamps to ``data_start`` or ``now_min``,
      shift the remaining padding to the opposite side (still clamped).
    - If ``data_start`` is ``None`` (no 1m rows), ``data_days`` is ``0.0``.
    """
    now_min = floor_minute(now)
    s = start_at.astimezone(UTC)
    e = (span_end if span_end is not None else now_min).astimezone(UTC)
    if e < s:
        e = s
    if e > now_min:
        e = now_min
    if s > e:
        s = e

    span = e - s
    if span >= DISPLAY_WINDOW:
        win_start, win_end = s, e
    else:
        missing = DISPLAY_WINDOW - span
        half_before = timedelta(seconds=int(missing.total_seconds()) // 2)
        half_after = missing - half_before
        win_start = s - half_before
        win_end = e + half_after
        if win_end > now_min:
            overflow = win_end - now_min
            win_end = now_min
            win_start -= overflow

    if data_start is None:
        return win_start, win_end, 0.0

    ds = data_start.astimezone(UTC)
    if span >= DISPLAY_WINDOW:
        win_start = max(ds, win_start)
        win_end = min(now_min, win_end)
    elif win_start < ds:
        overflow = ds - win_start
        win_start = ds
        win_end = min(now_min, win_end + overflow)

    if win_end < win_start:
        win_start = win_end

    data_days = round(max(0.0, (win_end - win_start).total_seconds() / 86400.0), 2)
    return win_start, win_end, data_days


def _finite_float(value: Any) -> float | None:
    if value is None:
        return None
    f = float(value)
    return f if math.isfinite(f) else None


def round_sig(value: Any, sig: int = 8) -> float | None:
    """Round a finite float to ``sig`` significant digits."""
    f = _finite_float(value)
    if f is None:
        return None
    if f == 0.0:
        return 0.0
    return float(f"{f:.{sig}g}")


def round_usd(value: Any) -> int | None:
    """Round a finite USD amount to whole dollars (None if missing/non-finite)."""
    f = _finite_float(value)
    if f is None:
        return None
    return int(round(f))


def _round_dec(value: Any, digits: int = 4) -> float | None:
    f = _finite_float(value)
    if f is None:
        return None
    return round(f, digits)


def _pack_bars_1m(rows: list[Any]) -> dict[str, list[Any]]:
    cols: dict[str, list[Any]] = {name: [] for name in COLUMN_NAMES_1M}
    t_col = cols["t"]
    o_col = cols["o"]
    h_col = cols["h"]
    l_col = cols["l"]
    c_col = cols["c"]
    vol_col = cols["volume_usd"]
    oi_col = cols["oi_usd"]
    fund_col = cols["funding_bps"]
    acc_col = cols["account_ls"]
    top_col = cols["top_position_ls"]
    tacc_col = cols["top_account_ls"]
    lliq_col = cols["long_liq_usd"]
    sliq_col = cols["short_liq_usd"]

    for row in rows:
        t_col.append(int(row["t"]))
        o_col.append(round_sig(row["o"]))
        h_col.append(round_sig(row["h"]))
        l_col.append(round_sig(row["l"]))
        c_col.append(round_sig(row["c"]))
        vol_col.append(round_usd(row["volume_usd"]))
        oi_col.append(round_usd(row["oi_usd"]))
        fund_col.append(_round_dec(row["funding_bps"]))
        acc_col.append(_round_dec(row["account_ls"]))
        top_col.append(_round_dec(row["top_position_ls"]))
        tacc_col.append(_round_dec(row.get("top_account_ls")))
        lliq_col.append(round_usd(row["long_liq_usd"]))
        sliq_col.append(round_usd(row["short_liq_usd"]))
    return cols


def _pack_bars(rows: list[Any]) -> dict[str, list[Any]]:
    cols: dict[str, list[Any]] = {name: [] for name in COLUMN_NAMES}
    t_col = cols["t"]
    o_col = cols["o"]
    h_col = cols["h"]
    l_col = cols["l"]
    c_col = cols["c"]
    vol_col = cols["volume_usd"]
    buy_col = cols["buy_volume_usd"]
    sell_col = cols["sell_volume_usd"]
    oi_col = cols["oi_usd"]
    fund_col = cols["funding_bps"]
    acc_col = cols["account_ls"]
    top_col = cols["top_position_ls"]
    tacc_col = cols["top_account_ls"]
    lliq_col = cols["long_liq_usd"]
    sliq_col = cols["short_liq_usd"]
    fin_col = cols["is_final"]

    for row in rows:
        t_col.append(int(row["t"]))
        o_col.append(_finite_float(row["o"]))
        h_col.append(_finite_float(row["h"]))
        l_col.append(_finite_float(row["l"]))
        c_col.append(_finite_float(row["c"]))
        vol_col.append(_finite_float(row["volume_usd"]))
        buy_col.append(_finite_float(row["buy_volume_usd"]))
        sell_col.append(_finite_float(row["sell_volume_usd"]))
        oi_col.append(_finite_float(row["oi_usd"]))
        fund_col.append(_finite_float(row["funding_bps"]))
        acc_col.append(_finite_float(row["account_ls"]))
        top_col.append(_finite_float(row["top_position_ls"]))
        tacc_col.append(_finite_float(row.get("top_account_ls")))
        lliq_col.append(_finite_float(row["long_liq_usd"]))
        sliq_col.append(_finite_float(row["short_liq_usd"]))
        fin_col.append(bool(row["is_final"]))
    return cols


def _iso(dt: datetime | None) -> str | None:
    return dt.astimezone(UTC).isoformat() if dt is not None else None


async def read_cycle_bars(
    db: Any,
    cycle_id: int,
    tf: BarTf = "1h",
    *,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """Load 30-day cycle bars for ``cycle_id`` at timeframe ``tf``."""
    if tf not in BARS_SQL_BY_TF:
        raise ValueError(f"Unsupported tf: {tf}")
    now_dt = now if now is not None else datetime.now(UTC)

    async with db.transaction(readonly=True):
        await db.execute(BARS_TIMEOUT_SQL_BY_TF[tf])
        cycle = await db.fetchrow(CYCLE_FOR_BARS_SQL, cycle_id)
        if cycle is None:
            return None
        symbol = cycle["symbol"]
        data_start = await db.fetchval(
            DATA_START_5M_SQL if tf == "5m" else DATA_START_SQL, symbol
        )
        span_end = cycle["low_at"] or cycle["end_at"]
        win_start, win_end, data_days = compute_display_window(
            cycle["start_at"],
            span_end,
            data_start=data_start,
            now=now_dt,
        )
        if data_start is None:
            rows: list[Any] = []
        else:
            rows = await db.fetch(BARS_SQL_BY_TF[tf], symbol, win_start, win_end)

    bars = _pack_bars_1m(rows) if tf == "1m" else _pack_bars(rows)
    return {
        "cycle_id": int(cycle["id"]),
        "symbol": symbol,
        "status": cycle["status"],
        "tf": tf,
        "window_start": _iso(win_start),
        "window_end": _iso(win_end),
        "data_days": data_days,
        "marks": {
            "start_at": _iso(cycle["start_at"]),
            "top_at": _iso(cycle["top_at"]),
            "low_at": _iso(cycle["low_at"]),
        },
        "count": len(bars["t"]),
        "bars": bars,
    }
