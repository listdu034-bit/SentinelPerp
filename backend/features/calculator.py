"""Compute closed-minute features using bounded source queries and contract units."""

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal, localcontext
from time import monotonic

import numpy as np

from backend.features.invalidation import FEATURE_FINAL_DELAY
from backend.features.models import MarketFeature1Min
from backend.storage.collection_modes import QUERY as MODES_QUERY
from backend.storage.collection_modes import candles_only, incomplete_day, reference

BASIS_QUERY = (
    "SELECT c.source,c.close,EXISTS(SELECT 1 FROM mark_index_candle_revisions r "
    "WHERE r.time=c.time AND r.symbol=c.symbol AND r.source=c.source) AS revised "
    "FROM mark_index_candles c WHERE c.time=$1 AND c.symbol=$2 "
    "AND c.source IN ('mark','index')"
)


def ratio(numerator, denominator):
    """Undefined ratios are null, never infinity or an invented neutral value."""
    return numerator / denominator if denominator else None


# Production 2026-11-07: OI age p99/max 14.35/14.45s, funding 58.26/59.03s
# (3179 as-of samples). Keep bounded 5m / 9h queries to identify stale candidates.
OI_MAX_AGE_SECONDS = 60
FUNDING_MAX_AGE_SECONDS = 120
BOOK_MAX_AGE_SECONDS = 30  # 24s REST cold lead plus margin; stale books stay visible.
# Production known-slot ages ~60..485s; 600s leaves publication/round margin.
ACCOUNT_LS_MAX_AGE_SECONDS = 600
VOLUME_ABS_TOLERANCE = Decimal("1e-8")
VOLUME_REL_TOLERANCE = Decimal("1e-9")


def trade_source_status(candle, trade):
    """Compare NUMERIC contract quantities before conversion to float/USD."""
    if candle is None:
        return "UNKNOWN"
    expected = Decimal(str(candle["volume"]))
    count = (trade or {}).get("trade_count") or 0
    actual = Decimal(str((trade or {}).get("quantity") or 0))
    # Exact zero has independent meaning; tolerance must never invent a ZERO.
    if not count:
        return "ZERO" if expected == 0 else "MISSING"
    if expected == 0:
        return "INVALID"
    tolerance = max(VOLUME_ABS_TOLERANCE, abs(expected) * VOLUME_REL_TOLERANCE)
    if abs(actual - expected) <= tolerance:
        return "VALID"
    return "PARTIAL" if actual < expected else "INVALID"


def source_status(row, end, max_age, time_key="time"):
    if not row:
        return "MISSING", None
    stamp = row.get(time_key) or row["time"]
    return ("STALE" if (end - stamp).total_seconds() > max_age else "VALID"), stamp


def book_band_features(book, book_status, contract_size):
    """Same selected book, independent status; convert Decimal results only at end."""
    values = dict(bid_depth_10bps_usd=None, ask_depth_10bps_usd=None, obi_10bps=None)
    if book_status == "NOT_COLLECTED":
        status = "NOT_COLLECTED"
    elif book_status == "MISSING":
        status = "MISSING"
    elif book_status == "STALE":
        status = "STALE"
    elif book.get("depth_source") is None:
        status = "NO_BAND"
    elif book.get("mid") is None:
        status = "INVALID"
    elif any(book.get(f"{side}_qty_px_10bps") is None for side in ("bid", "ask")):
        status = "UNCOVERED"
    else:
        bid, ask, size = (
            Decimal(str(v))
            for v in (book["bid_qty_px_10bps"], book["ask_qty_px_10bps"], contract_size)
        )
        # Exact products and aligned addition/subtraction; guard ratio precision
        # before converting to the feature model's DOUBLE PRECISION floats.
        with localcontext() as context:
            context.prec = max(
                50,
                max(bid.adjusted(), ask.adjusted())
                - min(bid.as_tuple().exponent, ask.as_tuple().exponent)
                + len(size.as_tuple().digits)
                + 3,
            )
            bid, ask = bid * size, ask * size
            total = bid + ask
            status = "ZERO" if total == 0 else "VALID"
            values.update(
                bid_depth_10bps_usd=float(bid),
                ask_depth_10bps_usd=float(ask),
                obi_10bps=float((bid - ask) / total) if total else None,
            )
    return dict(**values, obi_10bps_status=status)


def basis_features(basis):
    """Confirmed same-minute closes; missing/revised sources retain their prices."""
    values = {"basis_mark_index_bps": None}
    mark, index = basis.get("mark"), basis.get("index")
    values["mark_close"] = float(mark["close"]) if mark is not None else None
    values["index_close"] = float(index["close"]) if index is not None else None
    values["basis_status"] = (
        "MISSING"
        if mark is None or index is None
        else "INVALID"
        if mark["revised"] or index["revised"]
        else "VALID"
    )
    if values["basis_status"] == "VALID":
        values["basis_mark_index_bps"] = float(
            (Decimal(str(mark["close"])) / Decimal(str(index["close"])) - 1) * 10000
        )
    return values


async def read_book_source(db, symbol, minute):
    """Shared live/backfill selection, including the historical NULL timestamp rule."""
    end = minute + timedelta(minutes=1)
    rows = await db.fetch(
        "SELECT * FROM orderbook_snapshots WHERE symbol=$1 AND time >= $2 "
        "AND time < $3 "
        "AND (time >= $3 - interval '1 minute' OR book_timestamp IS NULL) "
        "ORDER BY time DESC LIMIT 2",
        symbol,
        end - timedelta(minutes=2),
        end,
    )
    return dict(rows[0]) if rows else None


_ONE_MINUTE = timedelta(minutes=1)


def _candle_volatility(candles):
    """Bit-identical NumPy equivalent of the pandas 1m log-return std * 100."""
    n = len(candles)
    if n < 3:
        return None
    prev_time = candles[0]["time"]
    ordered = candles
    for i in range(1, n):
        t = candles[i]["time"]
        if t - prev_time != _ONE_MINUTE:
            ordered = sorted(candles, key=lambda c: c["time"])
            prev_time = ordered[0]["time"]
            for j in range(1, n):
                tj = ordered[j]["time"]
                if tj - prev_time != _ONE_MINUTE:
                    return None
                prev_time = tj
            break
        prev_time = t
    closes = np.fromiter(
        (float(c["close"]) for c in ordered), dtype=np.float64, count=n
    )
    returns = np.diff(np.log(closes))
    if np.isnan(returns).any():
        returns = returns[~np.isnan(returns)]
        if len(returns) < 2:
            return None
    count = np.float64(len(returns))
    avg = returns.sum(dtype=np.float64) / count
    var = ((avg - returns) ** 2).sum(dtype=np.float64) / count
    return float(np.sqrt(var)) * 100


def calculate_features(
    symbol,
    minute,
    sources,
    contract_size,
    ls_max_age=ACCOUNT_LS_MAX_AGE_SECONDS,
    oi_max_age=OI_MAX_AGE_SECONDS,
):
    """Pure formulas with explicit reliability; observations are not proof of health."""
    end = minute + timedelta(minutes=1)
    candles = sources["candles"]
    current = [c for c in candles if c["time"] == minute]
    candle = current[-1] if current else None
    trade, oi, funding, book, liq = (
        sources.get(key) for key in ("trades", "oi", "funding", "book", "liquidations")
    )
    only_candles = bool(sources.get("candles_only"))
    reference_minute = bool(sources.get("reference")) or only_candles
    if reference_minute:
        trade = None
    if only_candles:
        oi = funding = book = liq = None
    trade_status = (
        "NOT_COLLECTED" if reference_minute else trade_source_status(candle, trade)
    )
    oi_status, oi_time = source_status(oi, end, oi_max_age)
    funding_status, funding_time = source_status(funding, end, FUNDING_MAX_AGE_SECONDS)
    book_status, book_time = source_status(
        book, end, BOOK_MAX_AGE_SECONDS, "book_timestamp"
    )
    liq_observed = bool(liq and liq["liq_count"])
    valid = [
        candle is not None,
        trade_status in ("VALID", "ZERO"),
        oi_status == "VALID",
        funding_status == "VALID",
        book_status == "VALID",
    ]
    # Preserve bit positions: first five mean reliable; bit 5 means observed liq.
    flags = sum(1 << i for i, present in enumerate([*valid, liq_observed]) if present)
    stamps = [oi_time, funding_time, book_time]
    stamps += [(row or {}).get("time") for row in (trade, liq)]
    if candle:
        stamps.append(end)
    age = max(
        (max(0, int((end - stamp).total_seconds())) for stamp in stamps if stamp),
        default=600,
    )
    coverage = sum(valid) / (1 if only_candles else 4 if reference_minute else 5)
    values = dict(
        time=minute,
        symbol=symbol,
        source_flags=flags,
        coverage=coverage,
        age_seconds=age,
        quality=coverage * (0.8 if sources.get("has_anomalies") else 1.0),
        trade_status=trade_status,
        oi_status=oi_status,
        funding_status=funding_status,
        book_status=book_status,
        liq_status="OBSERVED" if liq_observed else "NONE_OBSERVED",
        oi_time=oi_time,
        funding_time=funding_time,
        book_time=book_time,
    )
    size = float(contract_size)
    if size <= 0 or not np.isfinite(size):
        raise ValueError("A positive linear contract size is required")
    price = float(candle["close"]) if candle else None
    if candle:
        opening, high, low = (float(candle[k]) for k in ("open", "high", "low"))
        values.update(
            price_open=opening,
            price_high=high,
            price_low=low,
            price_close=price,
            volume=float(candle["volume"]),
            price_change_pct=(price / opening - 1) * 100,
            amplitude_pct=(high - low) / opening * 100,
            volatility=_candle_volatility(candles),
        )
    if trade and trade["trade_count"]:
        buy, sell = (
            float(trade["buy_notional"]) * size,
            float(trade["sell_notional"]) * size,
        )
        values.update(
            buy_volume_usd=buy,
            sell_volume_usd=sell,
            delta_usd=buy - sell,
            volume_usd=buy + sell,
            cvd=float(sources["cvd"]) * size,
            trade_count=trade["trade_count"],
            buy_sell_ratio=ratio(buy, sell),
            avg_trade_size_usd=ratio(buy + sell, trade["trade_count"]),
        )
    if trade_status == "ZERO":
        values.update(
            buy_volume_usd=0,
            sell_volume_usd=0,
            delta_usd=0,
            volume_usd=0,
            trade_count=0,
            cvd=float(sources["cvd"]) * size,
        )
    if oi_status == "VALID":
        interest = float(oi["open_interest"])
        previous = sources.get("previous_oi")
        delta = interest - float(previous["open_interest"]) if previous else None
        change = (
            ratio(delta * 100, float(previous["open_interest"])) if previous else None
        )
        values.update(
            oi=interest,
            oi_usd=interest * size * price if price else None,
            oi_delta=delta,
            oi_change_pct=change,
            oi_volume_ratio=ratio(interest, values.get("volume")),
        )
    if funding_status == "VALID":
        rate = float(funding["funding_rate"])
        prior = sources.get("previous_funding")
        values.update(
            funding_rate=rate,
            funding_trend=rate - float(prior["funding_rate"]) if prior else None,
        )
    if book:
        bids, asks = (
            json.loads(book[k]) if isinstance(book[k], str) else book[k]
            for k in ("bids", "asks")
        )
        bid = sum(float(p) * float(q) * size for p, q in bids[:10])
        ask = sum(float(p) * float(q) * size for p, q in asks[:10])
        best_bid, best_ask = float(bids[0][0]), float(asks[0][0])
        values.update(
            bid_depth_10=bid,
            ask_depth_10=ask,
            obi=ratio(bid - ask, bid + ask),
            spread_bps=(best_ask - best_bid) / ((best_ask + best_bid) / 2) * 10000,
        )
    values.update(book_band_features(book, book_status, contract_size))
    if liq and liq["liq_count"]:
        long, short = (
            float(liq["long_notional"]) * size,
            float(liq["short_notional"]) * size,
        )
        values.update(
            long_liq_usd=long,
            short_liq_usd=short,
            liq_count=liq["liq_count"],
            liq_imbalance=ratio(short - long, short + long),
            liquidation_intensity=ratio(long + short, values.get("volume_usd")),
            liquidation_long_short_ratio=ratio(long, short),
        )
    # Five-minute sources have separate status; never alter minute-source quality.
    for metric, prefix in (
        ("all_accounts", "account_ls"),
        ("top_accounts", "top_account_ls"),
        ("top_positions", "top_position_ls"),
    ):
        observation = sources.get("long_short", {}).get(metric)
        status, stamp = source_status(observation, end, ls_max_age)
        values[prefix + "_status"] = status
        values[prefix + "_time"] = stamp
        values[prefix + "_ratio"] = (
            float(observation["ratio"]) if status == "VALID" else None
        )
    if reference_minute or sources.get("incomplete_cvd_day"):
        values["cvd"] = None
        values["cvd_status"] = "NOT_COLLECTED" if reference_minute else "INCOMPLETE_DAY"
    if only_candles:
        values.update(basis_features({}))
        for name in (
            "trade_status",
            "cvd_status",
            "oi_status",
            "funding_status",
            "book_status",
            "basis_status",
            "obi_10bps_status",
            "account_ls_status",
            "top_account_ls_status",
            "top_position_ls_status",
            "liq_status",
        ):
            values[name] = "NOT_COLLECTED"
        for name in (
            "volume_usd",
            "buy_volume_usd",
            "sell_volume_usd",
            "delta_usd",
            "cvd",
            "trade_count",
            "buy_sell_ratio",
            "avg_trade_size_usd",
            "oi",
            "oi_usd",
            "oi_delta",
            "oi_change_pct",
            "oi_volume_ratio",
            "oi_time",
            "funding_rate",
            "funding_trend",
            "funding_time",
            "bid_depth_10",
            "ask_depth_10",
            "obi",
            "spread_bps",
            "book_time",
            "bid_depth_10bps_usd",
            "ask_depth_10bps_usd",
            "obi_10bps",
            "long_liq_usd",
            "short_liq_usd",
            "liq_count",
            "liq_imbalance",
            "liquidation_intensity",
            "liquidation_long_short_ratio",
            "account_ls_ratio",
            "top_account_ls_ratio",
            "top_position_ls_ratio",
            "account_ls_time",
            "top_account_ls_time",
            "top_position_ls_time",
            "mark_close",
            "index_close",
            "basis_mark_index_bps",
        ):
            values[name] = None
    else:
        values.update(basis_features(sources.get("basis", {})))
    return MarketFeature1Min(**values)


class MarketFeatureCalculator:
    def __init__(self, pool):
        self.pool = pool
        self.collection_modes = None
        self.ready_from = None
        self.ready_checked_at = float("-inf")
        self.ready_ttl_seconds = 2.0

    async def rollup_ready_from(self, db):
        now = monotonic()
        if now - self.ready_checked_at >= self.ready_ttl_seconds:
            self.ready_from = await db.fetchval(
                "SELECT ready_from FROM cvd_rollup_ready WHERE singleton"
            )
            self.ready_checked_at = now
        return self.ready_from

    async def calculate(self, symbol, minute, contract_size):
        if minute.tzinfo is None or minute.second or minute.microsecond:
            raise ValueError("Minute must be aligned and timezone aware")
        minute = minute.astimezone(timezone.utc)
        if minute + timedelta(minutes=1) > datetime.now(timezone.utc):
            raise ValueError("Only closed minutes can be calculated")
        async with self.pool.acquire() as db:
            # Read readiness before the source snapshot, so a published backfill
            # can never be used with a snapshot taken before it committed.
            ready = await self.rollup_ready_from(db)
            async with db.transaction(isolation="repeatable_read"):
                feature = await self.read_feature(
                    db,
                    symbol,
                    minute,
                    contract_size,
                    ready,
                )
                # Preserve the original post-read finality clock.
                feature.is_final = minute + timedelta(minutes=1) <= (
                    datetime.now(timezone.utc) - FEATURE_FINAL_DELAY
                )
                data = feature.model_dump()
                columns = list(data)
                updates = ", ".join(
                    f"{c}=EXCLUDED.{c}"
                    for c in columns
                    if c not in {"time", "symbol", "revision_count"}
                )
                await db.execute(
                    f"INSERT INTO market_features_1m ({', '.join(columns)}) VALUES "
                    f"({', '.join(f'${i + 1}' for i in range(len(columns)))}) "
                    f"ON CONFLICT (time,symbol) DO UPDATE SET {updates}, "
                    "revision_count=market_features_1m.revision_count+1",
                    *data.values(),
                )
        return feature

    async def read_feature(self, db, symbol, minute, contract_size, ready):
        """Read and compute only; caller owns the repeatable-read transaction.

        Explicit readiness avoids cached state or wall-clock reads
        inside this source snapshot. The audit uses a READ ONLY transaction.
        """
        end = minute + timedelta(minutes=1)
        modes = self.collection_modes
        if modes is None:
            modes = await db.fetch(MODES_QUERY)
        is_reference = reference(modes, symbol, minute)
        only_candles = candles_only(modes, symbol, minute)
        poisoned = incomplete_day(modes, symbol, minute)
        candles = await db.fetch(
            "SELECT * FROM candles WHERE symbol=$1 AND interval='1m' "
            "AND time >= $2 AND time < $3 ORDER BY time",
            symbol,
            minute - timedelta(minutes=59),
            end,
        )
        if is_reference:
            trades = {
                "time": None,
                "trade_count": 0,
                "quantity": 0,
                "buy_notional": 0,
                "sell_notional": 0,
            }
        else:
            trades = await db.fetchrow(
                "SELECT max(time) AS time, coalesce(sum(trade_count),0)::bigint "
                "AS trade_count, coalesce(sum(quantity),0) AS quantity, "
                "coalesce(sum(price*quantity) FILTER (WHERE side='buy'),0) AS "
                "buy_notional, "
                "coalesce(sum(price*quantity) FILTER (WHERE side='sell'),0) AS "
                "sell_notional "
                "FROM trades WHERE symbol=$1 AND time >= $2 AND time < $3",
                symbol,
                minute,
                end,
            )
        day = minute.replace(hour=0, minute=0)
        if ready is not None and day >= ready:
            cvd_sql = (
                "SELECT coalesce(sum(signed_notional),0) "
                "FROM trade_notional_1m "
                "WHERE symbol=$1 AND time >= $2 AND time < $3"
            )
        else:
            # Keep historical backlog and incomplete deployments exact.
            cvd_sql = (
                "SELECT coalesce(sum(CASE WHEN side='buy' THEN price*quantity "
                "ELSE -price*quantity END),0) FROM trades "
                "WHERE symbol=$1 AND time >= $2 AND time < $3"
            )
        cvd = 0 if poisoned else await db.fetchval(cvd_sql, symbol, day, end)
        sources = dict(
            candles=[dict(c) for c in candles],
            trades=dict(trades),
            cvd=cvd,
            reference=is_reference,
            candles_only=only_candles,
            incomplete_cvd_day=poisoned,
        )
        if only_candles:
            sources.update(
                long_short={},
                basis={},
                oi=None,
                previous_oi=None,
                funding=None,
                previous_funding=None,
                book=None,
                liquidations={
                    "time": None,
                    "liq_count": 0,
                    "long_notional": 0,
                    "short_notional": 0,
                },
            )
        else:
            await _read_collected_sources(db, sources, symbol, minute, end)
        sources["has_anomalies"] = await db.fetchval(
            "SELECT EXISTS(SELECT 1 FROM quality_logs WHERE symbol=$1 "
            "AND time >= $2 AND time < $3 AND severity='error')",
            symbol,
            minute,
            end,
        )
        return calculate_features(symbol, minute, sources, contract_size)


async def _read_collected_sources(db, sources, symbol, minute, end):
    observations = await db.fetch(
        "SELECT DISTINCT ON (metric) metric,time,ratio,receipt_timestamp "
        "FROM long_short_ratios WHERE symbol=$1 AND period='5m' "
        "AND metric IN ('all_accounts','top_accounts','top_positions') "
        "AND time <= $2 AND time > $3 AND receipt_timestamp <= $2 "
        "ORDER BY metric,time DESC,receipt_timestamp DESC",
        symbol,
        end,
        end - timedelta(minutes=30),
    )
    sources["long_short"] = {r["metric"]: dict(r) for r in observations}
    sources["basis"] = {
        r["source"]: dict(r) for r in await db.fetch(BASIS_QUERY, minute, symbol)
    }
    for key, table, lookback in [
        ("oi", "open_interest", timedelta(minutes=5)),
        ("funding", "funding_rates", timedelta(hours=9)),
        ("book", "orderbook_snapshots", timedelta(minutes=2)),
    ]:
        if key == "book":
            sources[key] = await read_book_source(db, symbol, minute)
            continue
        rows = await db.fetch(
            f"SELECT * FROM {table} WHERE symbol=$1 AND time >= $2 "
            "AND time < $3 "
            "ORDER BY time DESC LIMIT 2",
            symbol,
            end - lookback,
            end,
        )
        sources[key] = dict(rows[0]) if rows else None
        if key == "oi":
            sources["previous_oi"] = await db.fetchrow(
                "SELECT * FROM open_interest "
                "WHERE symbol=$1 AND time >= $2 "
                "AND time < $3 ORDER BY time DESC LIMIT 1",
                symbol,
                minute - timedelta(minutes=5),
                minute,
            )
        elif key == "funding":
            sources["previous_funding"] = dict(rows[1]) if len(rows) > 1 else None
    sources["liquidations"] = dict(
        await db.fetchrow(
            "SELECT max(time) AS time, count(*)::int AS liq_count, "
            "coalesce(sum(price*quantity) FILTER (WHERE side='sell'),0) AS "
            "long_notional, "
            "coalesce(sum(price*quantity) FILTER (WHERE side='buy'),0) AS "
            "short_notional "
            "FROM liquidations WHERE symbol=$1 "
            "AND time >= $2 AND time < $3",
            symbol,
            minute,
            end,
        )
    )
