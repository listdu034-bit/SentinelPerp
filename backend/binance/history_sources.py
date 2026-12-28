"""Binance Vision archive download, CSV/ZIP parsing, funding estimate, and day rows."""

from __future__ import annotations

import asyncio
import csv
import io
import zipfile
from bisect import bisect_right
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from urllib.parse import quote

import numpy as np

from backend.binance.features import SPOT_EXTRA_COLUMNS
from backend.binance.kline_archive import (
    _TOKEN,
    ARCHIVE_START,
    MAX_CONCURRENCY,
    MAX_FILE_BYTES,
    US_THRESHOLD,
    ArchiveDownloader,
    _dec,
    _dt_to_ms_ceil,
    _valid_symbol,
    normalize_kline_ts_ms,
    parse_kline_zip,
    parse_price_kline_zip,
)
from backend.features.calculator import calculate_features
from backend.storage.collection_modes import candles_only, incomplete_day

ARCHIVE_BASE_URL = "https://data.binance.vision/data/futures/um"
ARCHIVE_OI_MAX_AGE = 360
ARCHIVE_OI_DELAY_S = 60
ARCHIVE_RATIO_DELAY_S = 280
ARCHIVE_RATIO_MAX_AGE = 600
FUNDING_REST_PAGE_LIMIT = 1000
FUNDING_REST_PACE_SECONDS = 3.0

_MIN = timedelta(minutes=1)
_KLINE_DS = frozenset(
    {"klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines"}
)
_VALID_N = frozenset({1, 2, 4, 8})

__all__ = [
    "ARCHIVE_BASE_URL",
    "ARCHIVE_OI_DELAY_S",
    "ARCHIVE_OI_MAX_AGE",
    "ARCHIVE_RATIO_DELAY_S",
    "ARCHIVE_RATIO_MAX_AGE",
    "ARCHIVE_START",
    "FUNDING_REST_PACE_SECONDS",
    "FUNDING_REST_PAGE_LIMIT",
    "MAX_CONCURRENCY",
    "MAX_FILE_BYTES",
    "US_THRESHOLD",
    "ArchiveDownloader",
    "archive_url",
    "build_archive_day_rows",
    "estimate_funding_series",
    "fetch_rest_funding_settlements",
    "funding_interval_at",
    "merge_funding_settlements",
    "normalize_kline_ts_ms",
    "parse_funding_rate_zip",
    "parse_kline_zip",
    "parse_metrics_zip",
    "parse_price_kline_zip",
]


def archive_url(
    dataset: str, binance_symbol: str, period: str, *, monthly: bool
) -> str:
    """Build deterministic data.binance.vision USDT-M archive URL."""
    sym, per = binance_symbol.upper(), period.strip()
    if not _valid_symbol(sym) or not _TOKEN.match(per):
        raise ValueError(f"Invalid symbol/period: {binance_symbol!r}, {period!r}")
    qsym = quote(sym, safe="")
    if dataset in _KLINE_DS:
        g = "monthly" if monthly else "daily"
        return f"{ARCHIVE_BASE_URL}/{g}/{dataset}/{qsym}/1m/{qsym}-1m-{per}.zip"
    if dataset == "fundingRate" and monthly:
        return (
            f"{ARCHIVE_BASE_URL}/monthly/fundingRate/"
            f"{qsym}/{qsym}-fundingRate-{per}.zip"
        )
    if dataset == "metrics" and not monthly:
        return f"{ARCHIVE_BASE_URL}/daily/metrics/{qsym}/{qsym}-metrics-{per}.zip"
    raise ValueError(f"Unsupported archive dataset/granularity: {dataset!r}")


def _ms_utc(raw: str, *, minute: bool = False) -> datetime:
    ms = int(raw.strip())
    if ms <= 0 or (minute and ms % 60_000 != 0):
        raise ValueError(f"Invalid epoch ms: {raw!r}")
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)


def _zip_rows(path: Path | str):
    with zipfile.ZipFile(path, "r") as zf:
        names = [n for n in zf.namelist() if not n.endswith("/")]
        if not names:
            raise ValueError(f"Empty zip archive: {path}")
        for name in names:
            with zf.open(name, "r") as fp:
                for r in csv.reader(io.TextIOWrapper(fp, encoding="utf-8", newline="")):
                    if r and any(c.strip() for c in r):
                        yield r


def _is_hdr(cell: str) -> bool:
    s = cell.strip()
    return bool(s) and not (s[0].isdigit() or s[0] == "-")


def parse_funding_rate_zip(
    path: Path | str,
) -> list[tuple[datetime, int | None, Decimal]]:
    """Parse monthly fundingRate zip (3-col or 2-col), sorted by calc_time."""
    rows: list[tuple[datetime, int | None, Decimal]] = []
    for i, r in enumerate(_zip_rows(path)):
        if i == 0 and _is_hdr(r[0]):
            continue
        if len(r) >= 3:
            iv = int(r[1].strip()) if r[1].strip() else None
            if iv is not None and iv <= 0:
                raise ValueError(f"Invalid funding_interval_hours: {iv}")
            rows.append((_ms_utc(r[0]), iv, _dec(r[2], neg=True)))
        elif len(r) == 2:
            rows.append((_ms_utc(r[0]), None, _dec(r[1], neg=True)))
        else:
            raise ValueError(f"Malformed fundingRate row (len={len(r)})")
    rows.sort(key=lambda x: x[0])
    return rows


def merge_funding_settlements(
    *sources: Sequence[tuple[datetime, int | None, Decimal]],
) -> list[tuple[datetime, int | None, Decimal]]:
    """Merge funding settlements by UTC time (deduped, sorted ascending)."""
    by_time: dict[datetime, tuple[datetime, int | None, Decimal]] = {}
    for seq in sources:
        for ts, iv, rate in seq:
            tu = ts.astimezone(timezone.utc)
            prev = by_time.get(tu)
            if prev is None:
                by_time[tu] = (tu, iv, rate)
            else:
                by_time[tu] = (tu, iv if iv is not None else prev[1], rate)
    return [by_time[k] for k in sorted(by_time)]


def _parse_rest_funding_item(
    item: Any,
) -> tuple[str, int, tuple[datetime, int | None, Decimal]] | None:
    if not isinstance(item, Mapping):
        return None
    raw_sym = item.get("symbol")
    if not isinstance(raw_sym, str) or not raw_sym.strip():
        return None
    raw_ts = item.get("fundingTime")
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    try:
        raw_ms = int(raw_ts)
    except (TypeError, ValueError):
        return None
    if raw_ms <= 0:
        return None
    raw_rate = item.get("fundingRate")
    if raw_rate is None or raw_rate == "":
        return None
    try:
        rate = Decimal(str(raw_rate).strip())
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not rate.is_finite():
        return None
    minute_ms = (raw_ms // 60_000) * 60_000
    settled_at = datetime.fromtimestamp(minute_ms / 1000.0, tz=timezone.utc)
    return raw_sym.strip().upper(), raw_ms, (settled_at, None, rate)


async def fetch_rest_funding_settlements(
    start: datetime,
    *,
    end: datetime | None = None,
    client: Any | None = None,
    pace_seconds: float = FUNDING_REST_PACE_SECONDS,
    page_limit: int = FUNDING_REST_PAGE_LIMIT,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> dict[str, list[tuple[datetime, int | None, Decimal]]]:
    """Fetch global /fapi/v1/fundingRate via BinanceRestClient, paced at 1 req/s.

    Fails fast on any REST error (no silent fallback). Imports BinanceRestClient
    lazily from backend.binance.rest (uses ccxt, never cryptofeed).
    """
    start_ms = _dt_to_ms_ceil(start)
    assert start_ms is not None
    end_ms = _dt_to_ms_ceil(end)
    if end_ms is not None and end_ms < start_ms:
        return {}

    own_client = client is None
    if own_client:
        from backend.binance.rest import BinanceRestClient

        client = BinanceRestClient(max_retries_on_failure=0)

    by_symbol: dict[str, dict[datetime, tuple[datetime, int | None, Decimal]]] = {}
    cursor_ms = start_ms
    pages = 0
    try:
        while True:
            if pages > 0 and pace_seconds > 0:
                await sleep(pace_seconds)
            kwargs: dict[str, Any] = {"limit": page_limit, "start_time": cursor_ms}
            if end_ms is not None:
                kwargs["end_time"] = end_ms
            rows = await client.funding_rate(**kwargs)
            pages += 1
            if not isinstance(rows, list):
                raise ValueError(
                    f"Unexpected /fapi/v1/fundingRate payload: {type(rows).__name__}"
                )
            if not rows:
                break
            raw_times: list[int] = []
            for item in rows:
                parsed = _parse_rest_funding_item(item)
                if parsed is None:
                    continue
                bsym, raw_ms, entry = parsed
                raw_times.append(raw_ms)
                if end_ms is not None and raw_ms > end_ms:
                    continue
                by_symbol.setdefault(bsym, {})[entry[0]] = entry
            if not raw_times:
                raise ValueError(
                    "REST /fapi/v1/fundingRate page contained no valid fundingTime rows"
                )
            min_ms, max_ms = min(raw_times), max(raw_times)
            if len(rows) < page_limit:
                break
            if max_ms == min_ms or max_ms < cursor_ms:
                next_cursor_ms = max(max_ms, cursor_ms) + 1
            else:
                next_cursor_ms = max_ms
            if end_ms is not None and next_cursor_ms > end_ms:
                break
            cursor_ms = next_cursor_ms
    finally:
        if own_client:
            await client.close()

    return {
        bsym: [entries[t] for t in sorted(entries)]
        for bsym, entries in by_symbol.items()
    }


def parse_metrics_zip(path: Path | str) -> list[dict[str, Any]]:
    """Parse daily metrics zip (OI + L/S ratios) and sort ascending by create_time."""
    c_t, c_oi, c_top_acc, c_top, c_all = 0, 2, 4, 5, 6
    rows: list[dict[str, Any]] = []
    for i, r in enumerate(_zip_rows(path)):
        if i == 0 and "create_time" in (c.strip().lower() for c in r):
            h = {c.strip().lower(): j for j, c in enumerate(r)}
            c_t, c_oi = h["create_time"], h["sum_open_interest"]
            c_top_acc = h.get("count_toptrader_long_short_ratio")
            c_top, c_all = (
                h["sum_toptrader_long_short_ratio"],
                h["count_long_short_ratio"],
            )
            continue
        need_idx = max(
            c_t, c_oi, c_top, c_all, c_top_acc if c_top_acc is not None else 0
        )
        if len(r) <= need_idx:
            raise ValueError(f"Malformed metrics row (len={len(r)})")
        rt = r[c_t].strip()
        ts = (
            _ms_utc(rt)
            if rt.isdigit()
            else datetime.fromisoformat(rt.replace("Z", "+00:00"))
        )
        ts = (
            ts.replace(tzinfo=timezone.utc)
            if ts.tzinfo is None
            else ts.astimezone(timezone.utc)
        )
        rows.append(
            {
                "create_time": ts,
                "sum_open_interest": _dec(r[c_oi]) if r[c_oi].strip() else None,
                "count_long_short_ratio": _dec(r[c_all]) if r[c_all].strip() else None,
                "sum_toptrader_long_short_ratio": (
                    _dec(r[c_top]) if r[c_top].strip() else None
                ),
                "count_toptrader_long_short_ratio": (
                    _dec(r[c_top_acc])
                    if c_top_acc is not None and r[c_top_acc].strip()
                    else None
                ),
            }
        )
    rows.sort(key=lambda x: x["create_time"])
    return rows


def _norm_s(
    settlements: Sequence[tuple[datetime, int | None, Decimal]],
) -> tuple[list[datetime], list[tuple[datetime, int | None, Decimal]]]:
    dedup = {
        t.astimezone(timezone.utc): (t.astimezone(timezone.utc), iv, r)
        for t, iv, r in settlements
    }
    ordered = [dedup[k] for k in sorted(dedup)]
    return [s[0] for s in ordered], ordered


def _interval_at(
    end: datetime,
    s_times: Sequence[datetime],
    ordered: Sequence[tuple[datetime, int | None, Decimal]],
) -> int | None:
    pos = bisect_right(s_times, end)
    if pos >= 2:
        gap = round((s_times[pos - 1] - s_times[pos - 2]).total_seconds() / 3600.0)
        return gap if gap in _VALID_N else None
    return int(ordered[0][1]) if pos == 1 and ordered[0][1] in _VALID_N else None


def funding_interval_at(
    minute: datetime,
    settlements: Sequence[tuple[datetime, int | None, Decimal]],
) -> int | None:
    """Causal funding interval N (hours) from last completed gap <= end."""
    if not settlements:
        return None
    s_times, ordered = _norm_s(settlements)
    return _interval_at(minute.astimezone(timezone.utc) + _MIN, s_times, ordered)


def estimate_funding_series(
    minutes: Sequence[datetime],
    prem_ohlc: Mapping[datetime, tuple[Decimal, ...]],
    settlements: Sequence[tuple[datetime, int | None, Decimal]],
) -> dict[datetime, tuple[float, int]]:
    """Rolling N-hour premium average funding estimate (omits incomplete windows)."""
    if not minutes or not prem_ohlc or not settlements:
        return {}
    s_times, ordered = _norm_s(settlements)
    by_n: dict[int, list[datetime]] = {}
    for m in minutes:
        mu = m.astimezone(timezone.utc)
        if (iv := _interval_at(mu + _MIN, s_times, ordered)) is not None:
            by_n.setdefault(iv, []).append(mu)
    if not by_n:
        return {}
    all_m = [m for ms in by_n.values() for m in ms]
    min_m, max_m, max_w = min(all_m), max(all_m), max(by_n) * 60
    origin = min_m - timedelta(minutes=max_w - 1)
    span = int((max_m - min_m).total_seconds() // 60) + max_w
    vals, missing = np.zeros(span, dtype=np.float64), np.ones(span, dtype=np.int32)
    for i in range(span):
        if (bar := prem_ohlc.get(origin + timedelta(minutes=i))) is not None:
            vals[i], missing[i] = float(bar[0] + bar[1] + bar[2] + bar[3]) / 4.0, 0
    miss_ps = np.concatenate(([0], np.cumsum(missing)))
    out: dict[datetime, tuple[float, int]] = {}
    for iv, ms in by_n.items():
        w = iv * 60
        wt = (
            np.full(w, 1.0 / w)
            if iv == 1
            else np.arange(1, w + 1, dtype=np.float64) / (w * (w + 1) / 2.0)
        )
        conv = np.convolve(vals, wt[::-1], mode="valid")
        for mu in ms:
            si = int((mu - origin).total_seconds() // 60) - w + 1
            if miss_ps[si + w] - miss_ps[si] == 0:
                p = float(conv[si])
                out[mu] = ((p + min(0.0005, max(-0.0005, 0.0001 - p))) / (8.0 / iv), iv)
    return out


def _pick_causal(
    times: Sequence[datetime],
    vals: Sequence[Any],
    lo: datetime,
    hi: datetime,
    *,
    inc: bool,
) -> tuple[datetime, Any] | None:
    i = bisect_right(times, hi) - 1
    if i < 0 or ((times[i] < lo) if inc else (times[i] <= lo)):
        return None
    return times[i], vals[i]


def build_archive_day_rows(
    symbol: str,
    day: date,
    *,
    klines: Mapping[datetime, Mapping[str, Any]],
    mark_ohlc: Mapping[datetime, tuple[Decimal, Decimal, Decimal, Decimal]],
    index_ohlc: Mapping[datetime, tuple[Decimal, Decimal, Decimal, Decimal]],
    prem_ohlc: Mapping[datetime, tuple[Decimal, Decimal, Decimal, Decimal]],
    settlements: Sequence[tuple[datetime, int | None, Decimal]],
    metrics: Sequence[Mapping[str, Any]],
    onboard_at: datetime | None = None,
    end_exclusive: datetime | None = None,
    collection_modes: Sequence[Mapping[str, Any]]
    | Mapping[str, Sequence[Mapping[str, Any]]]
    | None = None,
) -> list[dict[str, Any]]:
    """Build archive bn.market_features_1m rows for one symbol-day."""
    day_start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    end_cap = min(
        day_start + timedelta(days=1),
        end_exclusive.astimezone(timezone.utc)
        if end_exclusive
        else day_start + timedelta(days=1),
    )
    if onboard_at is not None:
        ob = onboard_at.astimezone(timezone.utc)
        ob_f = ob.replace(second=0, microsecond=0)
        start_min = max(day_start, ob_f if ob == ob_f else ob_f + _MIN)
    else:
        start_min = day_start
    day_mins: list[datetime] = []
    cur = start_min
    while cur < end_cap:
        day_mins.append(cur)
        cur += _MIN
    if not day_mins or not any(m in klines for m in day_mins):
        return []

    raw_modes = (
        collection_modes.get(symbol, ())
        if isinstance(collection_modes, Mapping)
        else (collection_modes or ())
    )
    co_modes = [r for r in raw_modes if r.get("mode") == "candles_only"]
    s_times, sorted_s = _norm_s(settlements)
    f_map = estimate_funding_series([start_min - _MIN, *day_mins], prem_ohlc, sorted_s)
    sm = sorted(metrics, key=lambda r: r["create_time"].astimezone(timezone.utc))
    m_idx = {
        k: (
            [
                r["create_time"].astimezone(timezone.utc)
                for r in sm
                if r.get(k) is not None
            ],
            [r[k] for r in sm if r.get(k) is not None],
        )
        for k in (
            "sum_open_interest",
            "count_long_short_ratio",
            "sum_toptrader_long_short_ratio",
        )
    }
    win: deque[Mapping[str, Any]] = deque()
    for off in range(59, 0, -1):
        pt = start_min - timedelta(minutes=off)
        if (pk := klines.get(pt)) is not None:
            win.append(pk if "time" in pk else {**pk, "time": pt})

    cvd, bad_cvd = Decimal("0"), False
    oi_d, oi_w = (
        timedelta(seconds=ARCHIVE_OI_DELAY_S),
        timedelta(seconds=ARCHIVE_OI_MAX_AGE),
    )
    ls_d, ls_w = timedelta(seconds=ARCHIVE_RATIO_DELAY_S), timedelta(seconds=1800)
    out: list[dict[str, Any]] = []
    for m in day_mins:
        cutoff = m - timedelta(minutes=59)
        while win and win[0]["time"] < cutoff:
            win.popleft()
        k = klines.get(m)
        if k is None:
            bad_cvd = True
            continue
        win.append(k if "time" in k else {**k, "time": m})
        cvd += 2 * k["taker_buy_quote_volume"] - k["quote_volume"]
        end = m + _MIN
        oi = _pick_causal(*m_idx["sum_open_interest"], end - oi_w, end - oi_d, inc=True)
        ls: dict[str, dict[str, Any]] = {}
        for col, name in (
            ("count_long_short_ratio", "all_accounts"),
            ("sum_toptrader_long_short_ratio", "top_positions"),
        ):
            if (
                obs := _pick_causal(*m_idx[col], end - ls_w, end - ls_d, inc=False)
            ) is not None:
                ls[name] = {"time": obs[0], "ratio": obs[1]}
        basis: dict[str, dict[str, Any]] = {}
        if (mk := mark_ohlc.get(m)) is not None:
            basis["mark"] = {"close": mk[3], "revised": False}
        if (ix := index_ohlc.get(m)) is not None and ix[3] > 0:
            basis["index"] = {"close": ix[3], "revised": False}
        fc, fp = f_map.get(m), f_map.get(m - _MIN)
        iv = fc[1] if fc is not None else _interval_at(end, s_times, sorted_s)
        is_co = candles_only(co_modes, symbol, m)
        sources = {
            "candles": list(win),
            "trades": {
                "time": end,
                "trade_count": int(k["trade_count"]),
                "quantity": k["volume"],
                "buy_notional": k["taker_buy_quote_volume"],
                "sell_notional": k["quote_volume"] - k["taker_buy_quote_volume"],
            },
            "cvd": cvd,
            "incomplete_cvd_day": bad_cvd or incomplete_day(co_modes, symbol, m),
            "oi": {"time": oi[0], "open_interest": oi[1]} if oi else None,
            "previous_oi": None,
            "funding": {"time": end, "funding_rate": fc[0]} if fc else None,
            "previous_funding": {"time": m, "funding_rate": fp[0]} if fp else None,
            "basis": basis,
            "book": None,
            "liquidations": None,
            "long_short": ls,
            "candles_only": is_co,
            "reference": False,
            "has_anomalies": False,
        }
        feat = calculate_features(
            symbol,
            m,
            sources,
            1,
            ls_max_age=ARCHIVE_RATIO_MAX_AGE,
            oi_max_age=ARCHIVE_OI_MAX_AGE,
        )
        feat.top_account_ls_status = "NOT_COLLECTED"
        feat.top_account_ls_ratio = feat.top_account_ls_time = None
        feat.book_status = feat.obi_10bps_status = feat.liq_status = "NOT_COLLECTED"
        feat.book_time = None
        feat.is_final = True
        out.append(
            {
                **feat.model_dump(),
                "data_source": "archive",
                "funding_interval_hours": iv,
                **{c: None for c in SPOT_EXTRA_COLUMNS},
            }
        )
    return out
