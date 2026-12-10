"""Cross-sectional features from feature_hourly rows.

Every value at hour T uses buckets at or before T. A missing input or a zero
denominator is NaN, never 0 or inf. A window must be complete except where the
definition states a minimum count: fund24 needs 12 of 24, and the vratio24_7d
baseline needs 72 of the previous 144.
"""

from datetime import timedelta

import numpy as np
import pandas as pd

from backend.storage.collection_modes import index_by_symbol

FEATURE_NAMES = (
    "r1",
    "r6",
    "r24",
    "r72",
    "oi6",
    "oi24",
    "oi6_minus_r6",
    "fund24",
    "fund_last",
    "vratio6",
    "vratio24_7d",
    "dnorm6",
    "dnorm24",
    "basis6",
    "basis24",
    "obi6",
    "liq_short_share24",
    "liq24_over_vol",
    "excess24",
    "ls_chg24",
    "tls_chg24",
    "range24",
    "dist_low72",
    "log_vol24",
)
EXTRA_FEATURES = ("dd_high24", "dd_high72")
HISTORY = timedelta(hours=168)
BTC_SYMBOL = "BTC-USDT-SWAP"
ALREADY_MOVING_RETURN = 0.20
# a/b - 1 can sit one ulp under a decimal threshold such as 0.20.
THRESHOLD_EPS = 1e-12
_FILL_LIMIT = 3
_PANELS = (
    "close",
    "high",
    "low",
    "oi_usd",
    "funding_avg",
    "delta_usd",
    "trade_volume_usd",
    "volume_usd",
    "basis_avg",
    "obi_10bps_avg",
    "long_liq_usd",
    "short_liq_usd",
    "account_ls_last",
    "top_account_ls_last",
)
# Columns the fit script and the live job read from feature_hourly.
HOURLY_COLUMNS = ("hour", "symbol", *_PANELS)


def at_least(change, level):
    return change >= level - THRESHOLD_EPS


def at_most(change, level):
    return change <= level + THRESHOLD_EPS


def _utc_hours(values):
    """UTC hour stamps for a whole column.

    Naive values raise ``hour must be timezone-aware``. Times that are not on
    the hour raise ``hour must be an hour boundary``.
    """
    raw = values if isinstance(values, pd.Series) else pd.Series(values, dtype=object)
    try:
        parsed = pd.to_datetime(raw)
    except (ValueError, TypeError) as error:
        if "utc=True" not in str(error):
            raise
        parsed = pd.to_datetime(raw, utc=True)
    stamps = pd.DatetimeIndex(parsed)
    if stamps.tz is None or bool(stamps.isna().any()):
        raise ValueError("hour must be timezone-aware")
    stamps = stamps.tz_convert("UTC")
    aligned = stamps == stamps.floor("h")
    if not bool(aligned.all()):
        raise ValueError("hour must be an hour boundary")
    return stamps


def _finite(frame):
    with np.errstate(divide="ignore", invalid="ignore"):
        return frame.where(np.isfinite(frame))


def _change(values, periods):
    return _finite(values / values.shift(periods) - 1)


def _ratio(numerator, denominator):
    with np.errstate(divide="ignore", invalid="ignore"):
        return _finite(numerator / denominator)


def panels_from_rows(rows, columns=_PANELS):
    """Hour-by-symbol frames on a complete UTC index, plus ``present``."""
    columns = tuple(columns)
    empty = pd.DataFrame(index=pd.DatetimeIndex([], tz="UTC"))
    panels = {column: empty.copy() for column in columns}
    panels["present"] = empty.copy()
    if not rows:
        return panels
    frame = pd.DataFrame.from_records(rows)
    frame["hour"] = _utc_hours(frame["hour"])
    frame["symbol"] = frame["symbol"].map(str)
    for column in columns:
        if column not in frame.columns:
            frame[column] = np.nan
        else:
            frame[column] = pd.to_numeric(frame[column], errors="coerce")
    frame = frame.drop_duplicates(["hour", "symbol"], keep="last")
    hours = pd.date_range(frame["hour"].min(), frame["hour"].max(), freq="h", tz="UTC")
    indexed = frame.set_index(["hour", "symbol"])
    for column in columns:
        panels[column] = indexed[column].unstack("symbol").reindex(hours)
    present = pd.Series(1, index=indexed.index)
    panels["present"] = present.unstack("symbol").reindex(hours)
    return panels


def _long(frames, present):
    """Present rows of aligned hour-by-symbol frames.

    Column order follows ``frames``. Row order matches ``stack``: each hour,
    then each symbol column. Hours a symbol did not have are dropped.
    """
    names = tuple(frames)
    if present.empty:
        index = pd.MultiIndex.from_arrays([[], []], names=["hour", "symbol"])
        return pd.DataFrame(
            {name: pd.Series(dtype="float64") for name in names}, index=index
        )
    hours = present.index
    symbols = present.columns
    mask = np.ravel(present.notna().to_numpy(dtype=bool), order="C")
    index = pd.MultiIndex.from_product([hours, symbols], names=["hour", "symbol"])
    data = {}
    for name in names:
        frame = frames[name]
        if not frame.index.equals(hours) or not frame.columns.equals(symbols):
            frame = frame.reindex(index=hours, columns=symbols)
        data[name] = np.ravel(frame.to_numpy(), order="C")[mask]
    return pd.DataFrame(data, index=index[mask])


def _interval_mask(hours, intervals):
    """Hours covered by any interval. ``valid_from`` is inclusive."""
    covered = np.zeros(len(hours), dtype=bool)
    stamps = pd.DatetimeIndex(hours)
    for row in intervals:
        hit = np.asarray(stamps >= pd.Timestamp(row["valid_from"]))
        valid_to = row["valid_to"]
        if valid_to is not None:
            hit &= np.asarray(stamps < pd.Timestamp(valid_to))
        covered |= hit
    return covered


def _reference_flags(index, modes):
    """Reference flag per row. Intervals are applied once per symbol."""
    flags = np.zeros(len(index), dtype=bool)
    if len(index) == 0 or not modes:
        return pd.Series(flags, index=index)
    symbols = np.asarray(index.get_level_values("symbol"))
    hours = pd.DatetimeIndex(index.get_level_values("hour"))
    for symbol, intervals in index_by_symbol(modes).items():
        positions = np.flatnonzero(symbols == symbol)
        if len(positions) == 0:
            continue
        flags[positions] = _interval_mask(hours[positions], intervals)
    return pd.Series(flags, index=index)


def _raw_features(panels, btc_symbol):
    close = panels["close"].ffill(limit=_FILL_LIMIT)
    oi = panels["oi_usd"].ffill(limit=_FILL_LIMIT)
    ls = panels["account_ls_last"].ffill(limit=_FILL_LIMIT)
    tls = panels["top_account_ls_last"].ffill(limit=_FILL_LIMIT)
    volume = panels["volume_usd"]
    trade = panels["trade_volume_usd"]
    raw = {
        "r1": _change(close, 1),
        "r6": _change(close, 6),
        "r24": _change(close, 24),
        "r72": _change(close, 72),
        "oi6": _change(oi, 6),
        "oi24": _change(oi, 24),
    }
    raw["oi6_minus_r6"] = _finite(raw["oi6"] - raw["r6"])
    raw["fund24"] = _finite(panels["funding_avg"].rolling(24, min_periods=12).mean())
    raw["fund_last"] = _finite(panels["funding_avg"])
    raw["vratio6"] = _ratio(
        volume.rolling(6, min_periods=6).mean(),
        volume.shift(6).rolling(18, min_periods=18).mean(),
    )
    raw["vratio24_7d"] = _ratio(
        volume.rolling(24, min_periods=24).mean(),
        volume.shift(24).rolling(144, min_periods=72).mean(),
    )
    raw["dnorm6"] = _ratio(
        panels["delta_usd"].rolling(6, min_periods=6).sum(),
        trade.rolling(6, min_periods=6).sum(),
    )
    raw["dnorm24"] = _ratio(
        panels["delta_usd"].rolling(24, min_periods=24).sum(),
        trade.rolling(24, min_periods=24).sum(),
    )
    raw["basis6"] = _finite(panels["basis_avg"].rolling(6, min_periods=6).mean())
    raw["basis24"] = _finite(panels["basis_avg"].rolling(24, min_periods=24).mean())
    raw["obi6"] = _finite(panels["obi_10bps_avg"].rolling(6, min_periods=6).mean())
    long_liq = panels["long_liq_usd"].rolling(24, min_periods=24).sum()
    short_liq = panels["short_liq_usd"].rolling(24, min_periods=24).sum()
    raw["liq_short_share24"] = _ratio(short_liq, long_liq + short_liq)
    raw["liq24_over_vol"] = _ratio(
        long_liq + short_liq, volume.rolling(24, min_periods=24).sum()
    )
    r24 = raw["r24"]
    if btc_symbol in r24.columns:
        raw["excess24"] = _finite(r24.sub(r24[btc_symbol], axis=0))
    else:
        raw["excess24"] = r24 * np.nan
    raw["ls_chg24"] = _change(ls, 24)
    raw["tls_chg24"] = _change(tls, 24)
    high24 = panels["high"].rolling(24, min_periods=24).max()
    high72 = panels["high"].rolling(72, min_periods=72).max()
    low24 = panels["low"].rolling(24, min_periods=24).min()
    low72 = panels["low"].rolling(72, min_periods=72).min()
    raw["range24"] = _finite(_ratio(high24, low24.where(low24 > 0)) - 1)
    raw["dist_low72"] = _finite(_ratio(close, low72.where(low72 > 0)) - 1)
    for name, high in zip(EXTRA_FEATURES, (high24, high72), strict=True):
        raw[name] = (_ratio(panels["close"], high.where(high > 0)) - 1).clip(upper=0)
    total = volume.rolling(24, min_periods=24).sum()
    logged = pd.DataFrame(
        np.log10(total.where(total > 0).to_numpy(dtype=float)),
        index=total.index,
        columns=total.columns,
    )
    raw["log_vol24"] = _finite(logged)
    return raw, close


def _empty_frame():
    names = ["hour", "symbol"]
    columns = [
        *FEATURE_NAMES,
        *EXTRA_FEATURES,
        "close",
        "high",
        "low",
        "reference",
        "eligible",
        "already_moving",
        *(f"rank_{name}" for name in FEATURE_NAMES),
    ]
    index = pd.MultiIndex.from_arrays([[], []], names=names)
    return pd.DataFrame(columns=columns, index=index)


def feature_ranks(frame):
    """Percentile ranks inside the eligible, not-already-moving universe.

    A NaN feature becomes 0.5 after ranking. Symbols outside the universe
    keep a null rank.
    """
    universe = (frame["eligible"] & ~frame["already_moving"]).to_numpy(dtype=bool)
    values = frame.loc[:, list(FEATURE_NAMES)].to_numpy(dtype=float)
    values = np.where(universe[:, None], values, np.nan)
    ranked = pd.DataFrame(values, index=frame.index, columns=list(FEATURE_NAMES))
    ranked = ranked.groupby(level="hour").rank(pct=True)
    numbers = ranked.to_numpy(dtype=float)
    missing = universe[:, None] & ~np.isfinite(numbers)
    numbers = np.where(missing, 0.5, numbers)
    numbers = np.where(universe[:, None], numbers, np.nan)
    return pd.DataFrame(numbers, index=frame.index, columns=list(FEATURE_NAMES))


def build(rows, modes, *, btc_symbol=BTC_SYMBOL):
    """One row per stored (hour, symbol), with features, flags, and ranks."""
    panels = panels_from_rows(rows)
    if panels["present"].empty:
        return _empty_frame()
    raw, _filled = _raw_features(panels, btc_symbol)
    frame = _long(
        {name: raw[name] for name in (*FEATURE_NAMES, *EXTRA_FEATURES)}
        | {name: panels[name] for name in ("close", "high", "low")},
        panels["present"],
    )
    frame["reference"] = _reference_flags(frame.index, modes)
    close = frame["close"].to_numpy(dtype=float)
    r24 = frame["r24"].to_numpy(dtype=float)
    oi24 = frame["oi24"].to_numpy(dtype=float)
    vratio6 = frame["vratio6"].to_numpy(dtype=float)
    frame["eligible"] = (
        np.isfinite(close)
        & np.isfinite(r24)
        & np.isfinite(oi24)
        & np.isfinite(vratio6)
        & ~frame["reference"].to_numpy()
    )
    frame["already_moving"] = np.isfinite(r24) & at_least(r24, ALREADY_MOVING_RETURN)
    ranks = feature_ranks(frame).add_prefix("rank_")
    return frame.join(ranks).sort_index()
