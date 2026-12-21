"""Binance Vision archive download, CSV/ZIP parsing, funding estimate, and day rows."""

from __future__ import annotations

import asyncio
import csv
import hashlib
import hmac
import io
import os
import re
import urllib.error
import urllib.request
import uuid
import zipfile
from bisect import bisect_right
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import numpy as np

from backend.features.calculator import calculate_features
from backend.storage.collection_modes import candles_only, incomplete_day

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

ARCHIVE_START = date(2026, 11, 5)
ARCHIVE_BASE_URL = "https://data.binance.vision/data/futures/um"
MAX_FILE_BYTES = 200 * 1024 * 1024
MAX_CONCURRENCY = 8
ARCHIVE_OI_MAX_AGE = 360
ARCHIVE_OI_DELAY_S = 60
ARCHIVE_RATIO_DELAY_S = 280
ARCHIVE_RATIO_MAX_AGE = 600

_MIN = timedelta(minutes=1)
_KLINE_DS = frozenset(
    {"klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines"}
)
_VALID_N = frozenset({1, 2, 4, 8})
_TOKEN = re.compile(r"^[A-Za-z0-9_-]+$")
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_RETRY_ERRS: tuple[type[BaseException], ...] = (
    (OSError, TimeoutError, httpx.HTTPError) if httpx else (OSError, TimeoutError)
)


def archive_url(
    dataset: str, binance_symbol: str, period: str, *, monthly: bool
) -> str:
    """Build deterministic data.binance.vision USDT-M archive URL."""
    sym, per = binance_symbol.strip().upper(), period.strip()
    if not _TOKEN.match(sym) or not _TOKEN.match(per):
        raise ValueError(f"Invalid symbol/period: {binance_symbol!r}, {period!r}")
    if dataset in _KLINE_DS:
        g = "monthly" if monthly else "daily"
        return f"{ARCHIVE_BASE_URL}/{g}/{dataset}/{sym}/1m/{sym}-1m-{per}.zip"
    if dataset == "fundingRate" and monthly:
        return (
            f"{ARCHIVE_BASE_URL}/monthly/fundingRate/{sym}/{sym}-fundingRate-{per}.zip"
        )
    if dataset == "metrics" and not monthly:
        return f"{ARCHIVE_BASE_URL}/daily/metrics/{sym}/{sym}-metrics-{per}.zip"
    raise ValueError(f"Unsupported archive dataset/granularity: {dataset!r}")


def _urllib_get(url: str, cap: int) -> tuple[int, bytes]:  # pragma: no cover
    try:
        with urllib.request.urlopen(url, timeout=30) as r:
            buf = bytearray()
            while chunk := r.read(65536):
                buf.extend(chunk)
                if len(buf) > cap:
                    raise ValueError(f"Archive exceeds {cap} bytes")
            return int(r.status), bytes(buf)
    except urllib.error.HTTPError as exc:
        return int(exc.code), b""


class ArchiveDownloader:
    """Bounded async downloader: SHA-256, zip CRC-32, backoff, atomic work_dir."""

    def __init__(
        self,
        work_dir: Path | str,
        *,
        max_concurrency: int = MAX_CONCURRENCY,
        fetcher: Callable[[str], Awaitable[tuple[int, bytes]]] | None = None,
        sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        max_retries: int = 4,
        base_backoff: float = 0.5,
        max_file_bytes: int = MAX_FILE_BYTES,
    ) -> None:
        if not 1 <= max_concurrency <= MAX_CONCURRENCY:
            raise ValueError(f"max_concurrency must be 1..{MAX_CONCURRENCY}")
        self.work_dir = Path(work_dir)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self._sem = asyncio.Semaphore(max_concurrency)
        self._fetcher, self._sleep = fetcher, sleep
        self._retries, self._backoff = max_retries, base_backoff
        self._cap, self._client = max_file_bytes, None

    async def __aenter__(self) -> ArchiveDownloader:
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _fetch(self, url: str) -> tuple[int, bytes]:
        if self._fetcher is not None:
            status, body = await self._fetcher(url)
            if len(body) > self._cap:
                raise ValueError(f"Archive exceeds {self._cap} bytes: {url}")
            return status, body
        if httpx is None:  # pragma: no cover
            return await asyncio.to_thread(_urllib_get, url, self._cap)
        if self._client is None:  # pragma: no cover
            self._client = httpx.AsyncClient(timeout=30.0, follow_redirects=True)
        async with self._client.stream("GET", url) as resp:  # pragma: no cover
            if resp.status_code != 200:
                return resp.status_code, b""
            buf = bytearray()
            async for chunk in resp.aiter_bytes(65536):
                buf.extend(chunk)
                if len(buf) > self._cap:
                    raise ValueError(f"Archive exceeds {self._cap} bytes")
            return 200, bytes(buf)

    async def _get(self, url: str) -> bytes | None:
        last_exc: BaseException | None = None
        for attempt in range(self._retries + 1):
            try:
                async with self._sem:
                    status, body = await self._fetch(url)
            except _RETRY_ERRS as exc:
                last_exc, status, body = exc, 599, b""
            if status == 200:
                return body
            if status == 404:
                return None
            if status == 429 or status >= 500:
                if attempt == self._retries:
                    if last_exc is not None:
                        raise last_exc
                    raise RuntimeError(f"HTTP {status} after retries for {url}")
                await self._sleep(self._backoff * (2**attempt))
                continue
            raise RuntimeError(f"HTTP {status} for {url}")
        raise RuntimeError(f"Download failed for {url}")  # pragma: no cover

    async def download(self, url: str, *, verify_checksum: bool = True) -> Path | None:
        """Download, verify SHA-256 (not daily/metrics) + zip CRC-32, write."""
        data = await self._get(url)
        if data is None:
            return None
        if verify_checksum and "/daily/metrics/" not in url:
            ck = await self._get(f"{url}.CHECKSUM")
            exp = (
                (ck.decode("utf-8").strip().split()[:1] or [""])[0].lower()
                if ck
                else ""
            )
            if not _HEX64.match(exp) or not hmac.compare_digest(
                hashlib.sha256(data).hexdigest(), exp
            ):
                raise ValueError(f"SHA-256 checksum mismatch for {url}")
        base = re.sub(
            r"[^A-Za-z0-9._-]+", "_", Path(urlparse(url).path).name or "a.zip"
        )
        dest = self.work_dir / f"{hashlib.sha256(url.encode()).hexdigest()[:12]}_{base}"
        tmp = self.work_dir / f".{dest.name}.{uuid.uuid4().hex}.part"
        try:
            tmp.write_bytes(data)
            try:
                with zipfile.ZipFile(tmp, "r") as zf:
                    if not zf.namelist() or zf.testzip() is not None:
                        raise ValueError(f"Corrupt zip CRC-32 for {url}")
            except zipfile.BadZipFile as exc:
                raise ValueError(f"Corrupt zip archive for {url}") from exc
            os.replace(tmp, dest)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        return dest

    def cleanup(self, path: Path | str | None) -> None:
        if path is not None:
            Path(path).unlink(missing_ok=True)


def _dec(raw: str, *, neg: bool = False, pos: bool = False) -> Decimal:
    try:
        v = Decimal(raw.strip())
    except InvalidOperation as exc:
        raise ValueError(f"Invalid decimal: {raw!r}") from exc
    if not v.is_finite() or (pos and v <= 0) or (not neg and v < 0):
        raise ValueError(f"Out-of-range decimal: {raw!r}")
    return v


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


def parse_kline_zip(path: Path | str) -> dict[datetime, dict[str, Any]]:
    """Parse 1m klines zip into UTC-minute dict with numeric & OHLC checks."""
    out: dict[datetime, dict[str, Any]] = {}
    for i, r in enumerate(_zip_rows(path)):
        if i == 0 and _is_hdr(r[0]):
            continue
        if len(r) < 11:
            raise ValueError(f"Malformed kline row (len={len(r)})")
        t = _ms_utc(r[0], minute=True)
        op, hi, lo, cl = (_dec(r[j], pos=True) for j in (1, 2, 3, 4))
        trades = int(r[8].strip())
        if not (lo <= op <= hi and lo <= cl <= hi) or trades < 0:
            raise ValueError(f"Invalid kline row at {t}")
        out[t] = {
            "time": t,
            "open": op,
            "high": hi,
            "low": lo,
            "close": cl,
            "volume": _dec(r[5]),
            "quote_volume": _dec(r[7]),
            "trade_count": trades,
            "taker_buy_quote_volume": _dec(r[10]),
        }
    return out


def parse_price_kline_zip(
    path: Path | str,
) -> dict[datetime, tuple[Decimal, Decimal, Decimal, Decimal]]:
    """Parse mark/index/premiumIndex 1m klines zip into minute -> (o, h, l, c)."""
    out: dict[datetime, tuple[Decimal, Decimal, Decimal, Decimal]] = {}
    for i, r in enumerate(_zip_rows(path)):
        if i == 0 and _is_hdr(r[0]):
            continue
        if len(r) < 5:
            raise ValueError(f"Malformed price kline row (len={len(r)})")
        t = _ms_utc(r[0], minute=True)
        op, hi, lo, cl = (_dec(r[j], neg=True) for j in (1, 2, 3, 4))
        if not (lo <= op <= hi and lo <= cl <= hi):
            raise ValueError(f"Invalid price OHLC at {t}")
        out[t] = (op, hi, lo, cl)
    return out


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


def parse_metrics_zip(path: Path | str) -> list[dict[str, Any]]:
    """Parse daily metrics zip (OI + L/S ratios) and sort ascending by create_time."""
    c_t, c_oi, c_top, c_all = 0, 2, 5, 6
    rows: list[dict[str, Any]] = []
    for i, r in enumerate(_zip_rows(path)):
        if i == 0 and "create_time" in (c.strip().lower() for c in r):
            h = {c.strip().lower(): j for j, c in enumerate(r)}
            c_t, c_oi = h["create_time"], h["sum_open_interest"]
            c_top, c_all = (
                h["sum_toptrader_long_short_ratio"],
                h["count_long_short_ratio"],
            )
            continue
        if len(r) <= max(c_t, c_oi, c_top, c_all):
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
            }
        )
    return out
