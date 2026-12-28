"""Shared pure-stdlib Binance Vision kline ZIP downloader and parser.

Kept free of numpy/cryptofeed/features imports so both the backend futures
history runner (`history_sources.py`) and the lightweight `binance-spot`
container (`spot_history.py`) can share one parser and downloader.
"""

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
from collections.abc import Awaitable, Callable
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlparse

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

try:
    import aiohttp
except ImportError:  # pragma: no cover
    aiohttp = None  # type: ignore[assignment]

ARCHIVE_START = date(2026, 11, 5)
SPOT_ARCHIVE_BASE_URL = "https://data.binance.vision/data/spot"
MAX_FILE_BYTES = 200 * 1024 * 1024
MAX_CONCURRENCY = 8
US_THRESHOLD = 10**14

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_TOKEN = re.compile(r"^[A-Za-z0-9_-]+$")
_DAY_PERIOD = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_MONTH_PERIOD = re.compile(r"^\d{4}-\d{2}$")
_HEX64 = re.compile(r"^[0-9a-f]{64}$")

_retry_types: list[type[BaseException]] = [OSError, TimeoutError]
if httpx is not None:
    _retry_types.append(httpx.HTTPError)
if aiohttp is not None:
    _retry_types.append(aiohttp.ClientError)
_RETRY_ERRS: tuple[type[BaseException], ...] = tuple(_retry_types)


def _valid_symbol(sym: str) -> bool:
    return bool(sym) and all(ch.isalnum() or ch in "_-" for ch in sym)


def spot_kline_archive_url(spot_symbol: str, period: str, *, monthly: bool) -> str:
    """Build deterministic data.binance.vision SPOT 1m kline ZIP URL."""
    sym = spot_symbol.strip().upper()
    per = period.strip()
    pat = _MONTH_PERIOD if monthly else _DAY_PERIOD
    if not _valid_symbol(sym) or not pat.match(per):
        raise ValueError(f"Invalid spot symbol/period: {spot_symbol!r}, {period!r}")
    qsym = quote(sym, safe="")
    g = "monthly" if monthly else "daily"
    return f"{SPOT_ARCHIVE_BASE_URL}/{g}/klines/{qsym}/1m/{qsym}-1m-{per}.zip"


def normalize_kline_ts_ms(raw_ts: int) -> int:
    """Normalize 13-digit ms or 16-digit us kline open_time to exact UTC minute ms."""
    if raw_ts >= US_THRESHOLD:
        if raw_ts % 60_000_000 != 0:
            raise ValueError(f"Invalid epoch us: {raw_ts!r}")
        return raw_ts // 1000
    if raw_ts <= 0 or raw_ts % 60_000 != 0:
        raise ValueError(f"Invalid epoch ms: {raw_ts!r}")
    return raw_ts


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
        self._aio_session: Any = None

    async def __aenter__(self) -> ArchiveDownloader:
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
        if self._aio_session is not None:
            await self._aio_session.close()
            self._aio_session = None

    async def _fetch(self, url: str) -> tuple[int, bytes]:
        if self._fetcher is not None:
            status, body = await self._fetcher(url)
            if len(body) > self._cap:
                raise ValueError(f"Archive exceeds {self._cap} bytes: {url}")
            return status, body
        if httpx is not None:  # pragma: no cover
            if self._client is None:
                self._client = httpx.AsyncClient(timeout=30.0, follow_redirects=True)
            async with self._client.stream("GET", url) as resp:
                if resp.status_code != 200:
                    return resp.status_code, b""
                buf = bytearray()
                async for chunk in resp.aiter_bytes(65536):
                    buf.extend(chunk)
                    if len(buf) > self._cap:
                        raise ValueError(f"Archive exceeds {self._cap} bytes")
                return 200, bytes(buf)
        if aiohttp is not None:  # pragma: no cover
            if self._aio_session is None:
                self._aio_session = aiohttp.ClientSession(
                    timeout=aiohttp.ClientTimeout(total=30.0)
                )
            async with self._aio_session.get(url) as resp:
                if resp.status != 200:
                    return int(resp.status), b""
                buf = bytearray()
                async for chunk in resp.content.iter_chunked(65536):
                    buf.extend(chunk)
                    if len(buf) > self._cap:
                        raise ValueError(f"Archive exceeds {self._cap} bytes")
                return 200, bytes(buf)
        return await asyncio.to_thread(_urllib_get, url, self._cap)  # pragma: no cover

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
        base = (
            re.sub(
                r"[^A-Za-z0-9._-]+", "_", Path(urlparse(url).path).name or "a.zip"
            ).strip("_")
            or "a.zip"
        )
        dest = (
            self.work_dir
            / f"{hashlib.sha256(url.encode('utf-8')).hexdigest()[:12]}_{base}"
        )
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


def _dt_to_ms_ceil(dt: datetime | None) -> int | None:
    if dt is None:
        return None
    u = (
        dt.astimezone(timezone.utc)
        if dt.tzinfo is not None
        else dt.replace(tzinfo=timezone.utc)
    )
    delta = u - _EPOCH
    total_us = (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
    return (total_us + 999) // 1000


def _iter_kline_rows(
    path: Path | str,
    start_ms: int | None,
    end_ms: int | None,
):
    """Stream (utc_minute, fields) from kline ZIP, normalizing us->ms first."""
    with zipfile.ZipFile(path, "r") as zf:
        names = [n for n in zf.namelist() if not n.endswith("/")]
        if not names:
            raise ValueError(f"Empty zip archive: {path}")
        for name in names:
            data = zf.read(name)
            if data.startswith(b"\xef\xbb\xbf"):
                data = data[3:]
            first_row = True
            for line in data.splitlines():
                if not line:
                    continue
                comma = line.find(b",")
                if comma < 0:
                    if not line.strip():
                        continue
                    if first_row:
                        first_row = False
                        s0 = line.strip()
                        if s0 and not (48 <= s0[0] <= 57 or s0[0] == 45):
                            continue
                    raise ValueError("Malformed kline row (missing comma)")
                first = line[:comma].strip()
                if len(first) >= 2 and first[0] == 34 and first[-1] == 34:
                    first = first[1:-1].strip()
                if not first:
                    if not line.replace(b",", b"").strip():
                        continue
                    raise ValueError("Invalid epoch ms: ''")
                if first_row:
                    first_row = False
                    if not (48 <= first[0] <= 57 or first[0] == 45):
                        continue
                try:
                    raw_ts = int(first)
                except ValueError as exc:
                    raise ValueError(f"Invalid epoch ms: {first!r}") from exc
                if raw_ts >= US_THRESHOLD:
                    if raw_ts % 60_000_000 != 0:
                        raise ValueError(f"Invalid epoch us: {first!r}")
                    ms = raw_ts // 1000
                else:
                    ms = raw_ts
                if (start_ms is not None and ms < start_ms) or (
                    end_ms is not None and ms >= end_ms
                ):
                    continue
                if ms <= 0 or ms % 60_000 != 0:
                    raise ValueError(f"Invalid epoch ms: {first!r}")
                t = datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)
                text = line.decode("utf-8")
                cols = next(csv.reader([text])) if '"' in text else text.split(",")
                yield t, cols


def parse_kline_zip(
    path: Path | str,
    start: datetime | None = None,
    end: datetime | None = None,
) -> dict[datetime, dict[str, Any]]:
    """Parse 1m klines zip into UTC-minute dict with numeric & OHLC checks."""
    start_ms, end_ms = _dt_to_ms_ceil(start), _dt_to_ms_ceil(end)
    out: dict[datetime, dict[str, Any]] = {}
    for t, r in _iter_kline_rows(path, start_ms, end_ms):
        if len(r) < 11:
            raise ValueError(f"Malformed kline row (len={len(r)})")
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
    start: datetime | None = None,
    end: datetime | None = None,
) -> dict[datetime, tuple[Decimal, Decimal, Decimal, Decimal]]:
    """Parse mark/index/premiumIndex 1m klines zip into minute -> (o, h, l, c)."""
    start_ms, end_ms = _dt_to_ms_ceil(start), _dt_to_ms_ceil(end)
    out: dict[datetime, tuple[Decimal, Decimal, Decimal, Decimal]] = {}
    for t, r in _iter_kline_rows(path, start_ms, end_ms):
        if len(r) < 5:
            raise ValueError(f"Malformed price kline row (len={len(r)})")
        op, hi, lo, cl = (_dec(r[j], neg=True) for j in (1, 2, 3, 4))
        if not (lo <= op <= hi and lo <= cl <= hi):
            raise ValueError(f"Invalid price OHLC at {t}")
        out[t] = (op, hi, lo, cl)
    return out
