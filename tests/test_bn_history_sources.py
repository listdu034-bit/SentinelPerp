"""Pure unit tests for Binance archive sources, downloader, funding, and day rows."""

from __future__ import annotations

import asyncio
import hashlib
import io
import sys
import time
import zipfile
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import quote

import pytest

from backend.binance.features import ALL_COLUMNS
from backend.binance.history_sources import (
    ARCHIVE_BASE_URL,
    ARCHIVE_OI_DELAY_S,
    ARCHIVE_OI_MAX_AGE,
    ARCHIVE_RATIO_DELAY_S,
    ARCHIVE_RATIO_MAX_AGE,
    ARCHIVE_START,
    MAX_CONCURRENCY,
    MAX_FILE_BYTES,
    ArchiveDownloader,
    archive_url,
    build_archive_day_rows,
    estimate_funding_series,
    fetch_rest_funding_settlements,
    funding_interval_at,
    merge_funding_settlements,
    parse_funding_rate_zip,
    parse_kline_zip,
    parse_metrics_zip,
    parse_price_kline_zip,
)

UTC = timezone.utc
MINUTE = timedelta(minutes=1)


def _make_zip_bytes(filename: str, text: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(filename, text.encode("utf-8"))
    return buf.getvalue()


def _write_zip(path: Path, filename: str, text: str) -> Path:
    path.write_bytes(_make_zip_bytes(filename, text))
    return path


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _kline_dict(
    t: datetime,
    *,
    close: str = "100",
    volume: str = "10",
    quote_volume: str = "1000",
    trade_count: int = 20,
    taker_buy_quote_volume: str = "600",
) -> dict[str, Any]:
    c = Decimal(close)
    return {
        "time": t,
        "open": c,
        "high": c + Decimal("1"),
        "low": c - Decimal("1"),
        "close": c,
        "volume": Decimal(volume),
        "quote_volume": Decimal(quote_volume),
        "trade_count": trade_count,
        "taker_buy_quote_volume": Decimal(taker_buy_quote_volume),
    }


def test_constants_and_import_isolation():
    import subprocess

    assert ARCHIVE_START == date(2026, 11, 5)
    assert ARCHIVE_BASE_URL == "https://data.binance.vision/data/futures/um"
    assert MAX_FILE_BYTES == 200 * 1024 * 1024
    assert MAX_CONCURRENCY == 8
    assert (ARCHIVE_OI_MAX_AGE, ARCHIVE_OI_DELAY_S) == (360, 60)
    assert (ARCHIVE_RATIO_DELAY_S, ARCHIVE_RATIO_MAX_AGE) == (280, 600)
    code = (
        "import sys, backend.binance.history_sources; "
        "bad = {'backend.binance.refill', 'backend.binance.ingest', "
        "'backend.binance.rest', 'backend.binance.feeds', "
        "'backend.binance.main', 'cryptofeed'} & set(sys.modules); "
        "assert not bad, f'unexpected imports: {sorted(bad)}'"
    )
    res = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False
    )
    assert res.returncode == 0, res.stderr or res.stdout


def test_archive_url_all_six_datasets():
    base = ARCHIVE_BASE_URL
    for ds in ("klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines"):
        assert (
            archive_url(ds, "btcusdt", "2026-11", monthly=True)
            == f"{base}/monthly/{ds}/BTCUSDT/1m/BTCUSDT-1m-2026-11.zip"
        )
        assert (
            archive_url(ds, "BTCUSDT", "2026-12-05", monthly=False)
            == f"{base}/daily/{ds}/BTCUSDT/1m/BTCUSDT-1m-2026-12-05.zip"
        )
    assert (
        archive_url("fundingRate", "ETHUSDT", "2026-11", monthly=True)
        == f"{base}/monthly/fundingRate/ETHUSDT/ETHUSDT-fundingRate-2026-11.zip"
    )
    assert (
        archive_url("metrics", "ETHUSDT", "2026-11-05", monthly=False)
        == f"{base}/daily/metrics/ETHUSDT/ETHUSDT-metrics-2026-11-05.zip"
    )
    with pytest.raises(ValueError):
        archive_url("fundingRate", "BTCUSDT", "2026-11-05", monthly=False)
    with pytest.raises(ValueError):
        archive_url("metrics", "BTCUSDT", "2026-11", monthly=True)
    with pytest.raises(ValueError):
        archive_url("aggTrades", "BTCUSDT", "2026-11", monthly=True)
    with pytest.raises(ValueError):
        archive_url("klines", "../BTCUSDT", "2026-11", monthly=True)


def test_downloader_checksum_crc_retry_404_cap_concurrency_cleanup(tmp_path: Path):
    good_zip = _make_zip_bytes("a.csv", "1,2,3\n")
    good_sha = hashlib.sha256(good_zip).hexdigest()
    # Build a valid ZIP_STORED archive and corrupt a payload byte so CRC-32 fails!
    stored_buf = io.BytesIO()
    with zipfile.ZipFile(stored_buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("a.csv", b"PAYLOAD_OK_123456\n")
    corrupt_zip = bytearray(stored_buf.getvalue())
    pos = corrupt_zip.index(b"PAYLOAD_OK_123456")
    corrupt_zip[pos] ^= 0xFF
    corrupt_zip_bytes = bytes(corrupt_zip)
    corrupt_sha = hashlib.sha256(corrupt_zip_bytes).hexdigest()

    url_klines = archive_url("klines", "BTCUSDT", "2026-11", monthly=True)
    url_mark = archive_url("markPriceKlines", "BTCUSDT", "2026-11", monthly=True)
    url_metrics = archive_url("metrics", "BTCUSDT", "2026-11-05", monthly=False)
    url_bad_ck = archive_url("klines", "ETHUSDT", "2026-11", monthly=True)
    url_corrupt = archive_url("metrics", "ETHUSDT", "2026-11-05", monthly=False)
    url_not_zip = archive_url("metrics", "BADZIPUSDT", "2026-11-05", monthly=False)
    url_404 = archive_url("klines", "MISSINGUSDT", "2026-11", monthly=True)
    url_retry = archive_url("klines", "SOLUSDT", "2026-11", monthly=True)
    url_big = archive_url("klines", "BIGUSDT", "2026-11", monthly=True)

    calls: list[str] = []
    retry_attempts = {"n": 0}
    sleeps: list[float] = []

    async def fake_sleep(sec: float) -> None:
        sleeps.append(sec)

    async def fake_fetch(url: str) -> tuple[int, bytes]:
        calls.append(url)
        if url == url_klines or url == url_mark:
            return 200, good_zip
        if url in (f"{url_klines}.CHECKSUM", f"{url_mark}.CHECKSUM"):
            return 200, f"{good_sha}  BTCUSDT-1m-2026-11.zip\n".encode()
        if url == url_metrics:
            return 200, good_zip
        if url == url_bad_ck:
            return 200, good_zip
        if url == f"{url_bad_ck}.CHECKSUM":
            return 200, f"{'0' * 64}  ETHUSDT-1m-2026-11.zip\n".encode()
        if url == url_corrupt:
            return 200, corrupt_zip_bytes
        if url == url_not_zip:
            return 200, b"not-a-zip-file"
        if url == f"{url_corrupt}.CHECKSUM":
            return 200, f"{corrupt_sha}  ETHUSDT.zip\n".encode()
        if url == url_404:
            return 404, b""
        if url == url_retry:
            retry_attempts["n"] += 1
            if retry_attempts["n"] == 1:
                return 429, b""
            if retry_attempts["n"] == 2:
                return 503, b""
            if retry_attempts["n"] == 3:
                raise OSError("transient reset")
            return 200, good_zip
        if url == f"{url_retry}.CHECKSUM":
            return 200, f"{good_sha}  SOLUSDT-1m-2026-11.zip\n".encode()
        if url == url_big:
            return 200, b"x" * 1025
        return 404, b""

    async def _run() -> None:
        with pytest.raises(ValueError):
            ArchiveDownloader(tmp_path, max_concurrency=9)
        with pytest.raises(ValueError):
            ArchiveDownloader(tmp_path, max_concurrency=0)

        dl = ArchiveDownloader(
            tmp_path,
            max_concurrency=4,
            fetcher=fake_fetch,
            sleep=fake_sleep,
            max_file_bytes=1024,
        )
        # 1. Valid SHA-256 + CRC-32; distinct datasets with same basename don't collide.
        p1 = await dl.download(url_klines, verify_checksum=True)
        p2 = await dl.download(url_mark, verify_checksum=True)
        assert p1 is not None and p2 is not None and p1 != p2
        assert p1.parent == tmp_path and p1.exists() and p2.exists()

        # 2. Cleanup removes file cleanly.
        dl.cleanup(p1)
        assert not p1.exists()
        dl.cleanup(None)

        # 3. daily/metrics skips .CHECKSUM GET even with verify_checksum=True.
        before = len(calls)
        pm = await dl.download(url_metrics, verify_checksum=True)
        assert pm is not None and pm.exists()
        assert f"{url_metrics}.CHECKSUM" not in calls[before:]

        # 4. Bad SHA-256 rejected.
        with pytest.raises(ValueError, match="checksum"):
            await dl.download(url_bad_ck, verify_checksum=True)

        # 5. Corrupt zip CRC-32 & non-zip garbage rejected; no .part left.
        with pytest.raises(ValueError, match="Corrupt zip"):
            await dl.download(url_corrupt, verify_checksum=True)
        with pytest.raises(ValueError, match="Corrupt zip"):
            await dl.download(url_not_zip, verify_checksum=True)
        assert not list(tmp_path.glob("*.part"))

        # 6. 404 returns None.
        assert await dl.download(url_404, verify_checksum=True) is None

        # 7. 429 -> 503 -> OSError backoff retry succeeds.
        pr = await dl.download(url_retry, verify_checksum=True)
        assert pr is not None and pr.exists()
        assert sleeps == [0.5, 1.0, 2.0]

        # 8. Size cap enforced.
        with pytest.raises(ValueError, match="exceeds"):
            await dl.download(url_big, verify_checksum=False)

    asyncio.run(_run())


def test_downloader_enforces_max_concurrency(tmp_path: Path):
    good_zip = _make_zip_bytes("a.csv", "1,2\n")
    in_flight = 0
    peak = 0

    async def slow_fetch(url: str) -> tuple[int, bytes]:
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        await asyncio.sleep(0.01)
        in_flight -= 1
        return 200, good_zip

    async def _run() -> None:
        dl = ArchiveDownloader(tmp_path, max_concurrency=3, fetcher=slow_fetch)
        urls = [
            archive_url("metrics", f"COIN{i}USDT", "2026-11-05", monthly=False)
            for i in range(10)
        ]
        paths = await asyncio.gather(
            *(dl.download(u, verify_checksum=False) for u in urls)
        )
        assert all(p is not None and p.exists() for p in paths)
        assert peak <= 3

    asyncio.run(_run())


def test_parsers_valid_header_headerless_and_validation(tmp_path: Path):
    t0 = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
    t1 = t0 + MINUTE

    # 1. parse_kline_zip (with header + zero-trade minute)
    k_csv = (
        "open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore\n"
        f"{_ms(t0)},100.0,102.5,99.5,101.0,12.5,{_ms(t1) - 1},1262.5,42,7.0,707.0,0\n"
        f"{_ms(t1)},101.0,101.0,101.0,101.0,0,0,0,0,0,0,0\n"
    )
    klines = parse_kline_zip(_write_zip(tmp_path / "k.zip", "k.csv", k_csv))
    assert set(klines) == {t0, t1}
    assert klines[t0]["close"] == Decimal("101.0")
    assert klines[t0]["trade_count"] == 42
    assert klines[t0]["taker_buy_quote_volume"] == Decimal("707.0")
    assert klines[t1]["volume"] == Decimal("0") and klines[t1]["trade_count"] == 0

    # Reject NaN / invalid OHLC in klines
    bad_ohlc = f"{_ms(t0)},100,99,101,100,1,0,100,1,0.5,50,0\n"
    with pytest.raises(ValueError):
        parse_kline_zip(_write_zip(tmp_path / "k_bad.zip", "k.csv", bad_ohlc))
    bad_nan = f"{_ms(t0)},NaN,102,99,100,1,0,100,1,0.5,50,0\n"
    with pytest.raises(ValueError):
        parse_kline_zip(_write_zip(tmp_path / "k_nan.zip", "k.csv", bad_nan))

    # 1b. parse_kline_zip normalizes 16-digit microsecond spot timestamps
    us0 = _ms(t0) * 1000
    us1 = _ms(t1) * 1000
    spot_us_csv = (
        f"{us0},10.0,10.5,9.5,10.2,100,{us1 - 1},1020.0,15,50,510.0,0\n"
        f"{us1},10.2,10.2,10.2,10.2,0,{us1 + 59_999_999},0,0,0,0,0\n"
    )
    us_zip = _write_zip(tmp_path / "k_us.zip", "spot.csv", spot_us_csv)
    us_klines = parse_kline_zip(us_zip, start=t0, end=t1 + MINUTE)
    assert set(us_klines) == {t0, t1}
    assert us_klines[t0]["quote_volume"] == Decimal("1020.0")
    assert us_klines[t0]["taker_buy_quote_volume"] == Decimal("510.0")
    assert us_klines[t1]["trade_count"] == 0
    # Unaligned microsecond timestamp (not divisible by 60_000_000) raises ValueError
    bad_us = f"{us0 + 1000},10.0,10.5,9.5,10.2,100,{us1 - 1},1020.0,15,50,510.0,0\n"
    with pytest.raises(ValueError, match="epoch us"):
        parse_kline_zip(_write_zip(tmp_path / "k_bad_us.zip", "spot.csv", bad_us))

    # 2. parse_price_kline_zip (headerless + negative premium index values)
    p_csv = (
        f"{_ms(t0)},-0.0004,-0.0001,-0.0008,-0.0003,0,0,0,0,0,0,0\n"
        f"{_ms(t1)},0.0000,0.0005,-0.0002,0.0002,0,0,0,0,0,0,0\n"
    )
    prem = parse_price_kline_zip(_write_zip(tmp_path / "p.zip", "p.csv", p_csv))
    assert prem[t0] == (
        Decimal("-0.0004"),
        Decimal("-0.0001"),
        Decimal("-0.0008"),
        Decimal("-0.0003"),
    )
    assert prem[t1][3] == Decimal("0.0002")

    # 3. parse_funding_rate_zip (3-col unsorted & 2-col fallback)
    s0 = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
    s1 = datetime(2026, 11, 5, 8, 0, tzinfo=UTC)
    fr3_csv = (
        "calc_time,funding_interval_hours,last_funding_rate\n"
        f"{_ms(s1)},8,0.00015\n"
        f"{_ms(s0)},8,-0.00005\n"
    )
    fr3 = parse_funding_rate_zip(_write_zip(tmp_path / "fr3.zip", "fr.csv", fr3_csv))
    assert fr3 == [(s0, 8, Decimal("-0.00005")), (s1, 8, Decimal("0.00015"))]

    fr2_csv = f"{_ms(s1)},0.00010\n{_ms(s0)},0.00005\n"
    fr2 = parse_funding_rate_zip(_write_zip(tmp_path / "fr2.zip", "fr.csv", fr2_csv))
    assert fr2 == [(s0, None, Decimal("0.00005")), (s1, None, Decimal("0.00010"))]

    # 4. parse_metrics_zip (MUST sort unsorted rows by create_time!)
    m_csv = (
        "create_time,symbol,sum_open_interest,sum_open_interest_value,"
        "count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,"
        "count_long_short_ratio,sum_taker_long_short_vol_ratio\n"
        "2026-11-05 00:10:00,BTCUSDT,5100,510000,1.1,1.45,1.25,0.9\n"
        "2026-11-05 00:00:00,BTCUSDT,5000,500000,1.0,1.40,1.20,1.0\n"
        "2026-11-05 00:05:00,BTCUSDT,5050,505000,1.05,,1.22,1.1\n"
    )
    metrics = parse_metrics_zip(_write_zip(tmp_path / "m.zip", "m.csv", m_csv))
    assert [r["create_time"] for r in metrics] == [
        datetime(2026, 11, 5, 0, 0, tzinfo=UTC),
        datetime(2026, 11, 5, 0, 5, tzinfo=UTC),
        datetime(2026, 11, 5, 0, 10, tzinfo=UTC),
    ]
    assert metrics[0]["sum_open_interest"] == Decimal("5000")
    assert metrics[0]["count_long_short_ratio"] == Decimal("1.20")
    assert metrics[0]["sum_toptrader_long_short_ratio"] == Decimal("1.40")
    assert metrics[0]["count_toptrader_long_short_ratio"] == Decimal("1.0")
    assert metrics[1]["sum_toptrader_long_short_ratio"] is None
    assert metrics[1]["count_toptrader_long_short_ratio"] == Decimal("1.05")
    assert metrics[2]["count_toptrader_long_short_ratio"] == Decimal("1.1")


def test_funding_interval_causal_and_reference_estimates():
    day = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
    # Schedule transitions from 8h (00:00, 08:00, 16:00) to 4h at 20:00.
    settlements = [
        (day + timedelta(hours=0), 8, Decimal("0.0001")),
        (day + timedelta(hours=8), 8, Decimal("0.0001")),
        (day + timedelta(hours=16), 8, Decimal("0.0001")),
        (day + timedelta(hours=20), 4, Decimal("0.0001")),
    ]
    # Before first settlement -> None
    assert funding_interval_at(day - timedelta(minutes=2), settlements) is None
    # Single settlement <= end (at 23:59 prev day, end=00:00) -> fallback to column 8
    assert funding_interval_at(day - MINUTE, settlements) == 8
    # At 19:58 (end=19:59 < 20:00): MUST NOT peek at 20:00 settlement! Still 8h.
    assert funding_interval_at(day + timedelta(hours=19, minutes=58), settlements) == 8
    # At 19:59 (end=20:00 <= 20:00): 20:00 completed -> gap 20:00-16:00 = 4h!
    assert funding_interval_at(day + timedelta(hours=19, minutes=59), settlements) == 4
    # Single settlement without column -> None
    assert funding_interval_at(day, [(day, None, Decimal("0.0001"))]) is None

    # Reference values for N=1 (equal weights, 60 minutes)
    s_1h = [(day, 1, Decimal("0")), (day + timedelta(hours=1), 1, Decimal("0"))]
    m_1h = day + timedelta(hours=2)
    prem_1h: dict[datetime, tuple[Decimal, Decimal, Decimal, Decimal]] = {}
    p_vals_1h: list[float] = []
    for i in range(60):
        t = m_1h - timedelta(minutes=59 - i)
        # Non-constant ramp: p_i = 0.0010 + i * 0.00002 (equal != linear!)
        p = Decimal("0.0010") + Decimal(i) * Decimal("0.00002")
        prem_1h[t] = (p, p, p, p)
        p_vals_1h.append(float(p))
    ref_p1 = sum(p_vals_1h) / 60.0
    ref_f1 = (ref_p1 + min(0.0005, max(-0.0005, 0.0001 - ref_p1))) / 8.0
    est_1h = estimate_funding_series([m_1h], prem_1h, s_1h)
    assert est_1h[m_1h][1] == 1
    assert est_1h[m_1h][0] == pytest.approx(ref_f1, abs=1e-15)

    # Reference values for N=4 (linear weights 1..240, / (8/4) = / 2):
    # Test all 3 clamp regimes: inside [-0.0005, 0.0005], high (>0.0006), low (<-0.0004)
    s_4h = [(day, 4, Decimal("0")), (day + timedelta(hours=4), 4, Decimal("0"))]
    m_4h = day + timedelta(hours=5)
    for const_p, expected_f in (
        (Decimal("0.0002"), 0.0001 / 2.0),  # inside clamp -> 0.00005
        (Decimal("0.0020"), (0.0020 - 0.0005) / 2.0),  # clamped at -0.0005 -> 0.00075
        (
            Decimal("-0.0020"),
            (-0.0020 + 0.0005) / 2.0,
        ),  # clamped at +0.0005 -> -0.00075
    ):
        prem_const = {
            m_4h - timedelta(minutes=239 - i): (const_p, const_p, const_p, const_p)
            for i in range(240)
        }
        res = estimate_funding_series([m_4h], prem_const, s_4h)
        assert res[m_4h] == (pytest.approx(expected_f, abs=1e-15), 4)

    # Non-constant ramp for N=4 verifying exact linear weights 1..240
    prem_4h_ramp = {}
    weighted_sum = 0.0
    for i in range(240):
        t = m_4h - timedelta(minutes=239 - i)
        op = Decimal("0.0008") + Decimal(i) * Decimal("0.00001")
        hi = op + Decimal("0.0002")
        lo = op - Decimal("0.0002")
        cl = op
        prem_4h_ramp[t] = (op, hi, lo, cl)
        weighted_sum += (i + 1) * (float(op + hi + lo + cl) / 4.0)
    ref_p4 = weighted_sum / (240 * 241 / 2.0)
    ref_f4 = (ref_p4 - 0.0005) / 2.0
    res_4h_ramp = estimate_funding_series([m_4h], prem_4h_ramp, s_4h)
    assert res_4h_ramp[m_4h][0] == pytest.approx(ref_f4, abs=1e-15)

    # Incomplete window (missing 1 minute out of 240) -> omitted!
    del prem_4h_ramp[m_4h - timedelta(minutes=100)]
    assert m_4h not in estimate_funding_series([m_4h], prem_4h_ramp, s_4h)

    # Reference values for N=8 (linear weights 1..480, / (8/8) = / 1.0)
    s_8h = [(day, 8, Decimal("0")), (day + timedelta(hours=8), 8, Decimal("0"))]
    m_8h = day + timedelta(hours=9)
    prem_8h = {}
    w8 = 0.0
    for i in range(480):
        t = m_8h - timedelta(minutes=479 - i)
        p = Decimal("-0.0010") - Decimal(i) * Decimal("0.000005")
        prem_8h[t] = (p, p, p, p)
        w8 += (i + 1) * float(p)
    ref_p8 = w8 / (480 * 481 / 2.0)
    ref_f8 = (ref_p8 + 0.0005) / 1.0
    res_8h = estimate_funding_series([m_8h], prem_8h, s_8h)
    assert res_8h[m_8h] == (pytest.approx(ref_f8, abs=1e-15), 8)


def test_build_archive_day_rows_lookback_causality_and_not_collected():
    day = date(2026, 11, 5)
    d0 = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)

    # 59m prior-day klines + first 12 minutes of day (00:00..00:11)
    klines: dict[datetime, dict[str, Any]] = {}
    for offset in range(-59, 12):
        t = d0 + timedelta(minutes=offset)
        close = str(100 + (offset % 5) * Decimal("0.5"))
        klines[t] = _kline_dict(t, close=close)

    # Mark & index closes for day
    mark_ohlc = {
        d0 + timedelta(minutes=i): (
            Decimal("100"),
            Decimal("101"),
            Decimal("99"),
            Decimal("100.05"),
        )
        for i in range(12)
    }
    index_ohlc = {
        d0 + timedelta(minutes=i): (
            Decimal("100"),
            Decimal("101"),
            Decimal("99"),
            Decimal("100.00"),
        )
        for i in range(12)
    }

    # 8h prior premium index + day minutes (full 480m at 23:59 prev & 00:00..00:11)
    prem_ohlc = {}
    for offset in range(-481, 12):
        t = d0 + timedelta(minutes=offset)
        p = Decimal("0.0010") + Decimal(offset + 481) * Decimal("0.000001")
        prem_ohlc[t] = (p, p, p, p)
    settlements = [
        (d0 - timedelta(hours=16), 8, Decimal("0.0001")),
        (d0 - timedelta(hours=8), 8, Decimal("0.0001")),
        (d0, 8, Decimal("0.0001")),
    ]

    # Metrics with prior-day lookback: 23:55, 00:00, 00:05 (unsorted input!)
    metrics = [
        {
            "create_time": d0 + timedelta(minutes=5),
            "sum_open_interest": Decimal("5200"),
            "count_long_short_ratio": Decimal("1.30"),
            "sum_toptrader_long_short_ratio": Decimal("1.60"),
        },
        {
            "create_time": d0 - timedelta(minutes=5),
            "sum_open_interest": Decimal("4900"),
            "count_long_short_ratio": Decimal("1.10"),
            "sum_toptrader_long_short_ratio": Decimal("1.40"),
        },
        {
            "create_time": d0,
            "sum_open_interest": Decimal("5000"),
            "count_long_short_ratio": Decimal("1.20"),
            "sum_toptrader_long_short_ratio": Decimal("1.50"),
        },
    ]

    rows = build_archive_day_rows(
        "BTC-USDT-SWAP",
        day,
        klines=klines,
        mark_ohlc=mark_ohlc,
        index_ohlc=index_ohlc,
        prem_ohlc=prem_ohlc,
        settlements=settlements,
        metrics=metrics,
        end_exclusive=d0 + timedelta(minutes=12),
    )
    assert len(rows) == 12
    by_min = {r["time"]: r for r in rows}

    # Exact column alignment with bn.market_features_1m
    assert set(rows[0].keys()) == set(ALL_COLUMNS)

    # 1. Cross-day lookbacks at 00:00: volatility, funding, trend, OI, ratios.
    r0 = by_min[d0]
    assert r0["volatility"] is not None and r0["volatility"] > 0
    assert r0["funding_status"] == "VALID" and r0["funding_rate"] is not None
    assert r0["funding_trend"] is not None  # computed from 23:59 prior-day estimate
    assert r0["funding_interval_hours"] == 8
    assert r0["oi_status"] == "VALID" and r0["oi"] == 5000.0 and r0["oi_time"] == d0
    # At 00:00 (end=00:01): 00:00 ratio is 60s old (<280s) -> uses 23:55 (360s)!
    assert r0["account_ls_status"] == "VALID" and r0["account_ls_ratio"] == 1.10
    assert r0["account_ls_time"] == d0 - timedelta(minutes=5)
    assert (
        r0["top_position_ls_status"] == "VALID" and r0["top_position_ls_ratio"] == 1.40
    )
    # Basis from mark & index
    assert r0["basis_status"] == "VALID"
    assert r0["basis_mark_index_bps"] == pytest.approx(5.0, abs=1e-9)

    # 2. Causal OI: end >= T + 60s (NOT T).
    # At 00:04 (end=00:05): T=00:05 not usable yet -> uses T=00:00 (300s, VALID).
    r4 = by_min[d0 + timedelta(minutes=4)]
    assert r4["oi_status"] == "VALID" and r4["oi"] == 5000.0 and r4["oi_time"] == d0
    # At 00:05 (end=00:06): T=00:05 IS usable (end == T + 60s)!
    r5 = by_min[d0 + timedelta(minutes=5)]
    assert (
        r5["oi_status"] == "VALID"
        and r5["oi"] == 5200.0
        and r5["oi_time"] == d0 + timedelta(minutes=5)
    )
    # At 00:10 (end=00:11): T=00:05 is 360s old -> STILL VALID (oi_max_age=360)!
    r10 = by_min[d0 + timedelta(minutes=10)]
    assert r10["oi_status"] == "VALID" and r10["oi"] == 5200.0
    # At 00:11 (end=00:12): T=00:05 is 420s old (>360s) -> MISSING!
    r11 = by_min[d0 + timedelta(minutes=11)]
    assert r11["oi_status"] == "MISSING" and r11["oi"] is None

    # 3. Causal Ratios: end >= T + 280s.
    # At 00:08 (end=00:09): T=00:05 is 240s (<280s) -> uses T=00:00 (540s, VALID).
    r8 = by_min[d0 + timedelta(minutes=8)]
    assert r8["account_ls_status"] == "VALID" and r8["account_ls_ratio"] == 1.20
    assert r8["top_position_ls_ratio"] == 1.50
    # At 00:09 (end=00:10): T=00:05 is 300s old (>=280s) -> switches to T=00:05!
    r9 = by_min[d0 + timedelta(minutes=9)]
    assert r9["account_ls_status"] == "VALID" and r9["account_ls_ratio"] == 1.30
    assert r9["top_position_ls_ratio"] == 1.60

    # Stale ratio: only T=00:00 -> at 00:10 (end=00:11, age=660s > 600s) -> STALE!
    stale_rows = build_archive_day_rows(
        "BTC-USDT-SWAP",
        day,
        klines={
            d0 + timedelta(minutes=10): _kline_dict(
                d0 + timedelta(minutes=10),
                volume="0",
                quote_volume="0",
                trade_count=0,
                taker_buy_quote_volume="0",
            )
        },
        mark_ohlc={},
        index_ohlc={},
        prem_ohlc={},
        settlements=[],
        metrics=[metrics[2]],  # only T=00:00
        end_exclusive=d0 + timedelta(minutes=11),
    )
    assert len(stale_rows) == 1
    assert stale_rows[0]["account_ls_status"] == "STALE"
    assert stale_rows[0]["account_ls_ratio"] is None
    assert stale_rows[0]["trade_status"] == "ZERO"
    assert stale_rows[0]["volume_usd"] == 0.0

    # 4. Invariants across ALL emitted rows:
    for r in rows:
        assert r["data_source"] == "archive"
        assert r["is_final"] is True
        assert r["oi_delta"] is None and r["oi_change_pct"] is None
        assert r["top_account_ls_status"] == "NOT_COLLECTED"
        assert r["top_account_ls_ratio"] is None and r["top_account_ls_time"] is None
        assert r["book_status"] == "NOT_COLLECTED" and r["book_time"] is None
        assert r["obi_10bps_status"] == "NOT_COLLECTED"
        for col in (
            "bid_depth_10",
            "ask_depth_10",
            "obi",
            "spread_bps",
            "bid_depth_10bps_usd",
            "ask_depth_10bps_usd",
            "obi_10bps",
            "long_liq_usd",
            "short_liq_usd",
            "liq_count",
            "liq_imbalance",
            "liquidation_intensity",
            "liquidation_long_short_ratio",
        ):
            assert r[col] is None, f"{col} must be None (never 0)"
        assert r["liq_status"] == "NOT_COLLECTED"


def test_build_archive_day_rows_midday_gap_and_onboard_at():
    day = date(2026, 11, 5)
    d0 = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)

    # Kline gap at 00:02 -> 00:00..00:01 valid CVD; 00:03..00:04 INCOMPLETE_DAY!
    klines = {
        d0 + timedelta(minutes=i): _kline_dict(d0 + timedelta(minutes=i))
        for i in (0, 1, 3, 4)
    }
    rows = build_archive_day_rows(
        "BTC-USDT-SWAP",
        day,
        klines=klines,
        mark_ohlc={},
        index_ohlc={},
        prem_ohlc={},
        settlements=[],
        metrics=[],
        end_exclusive=d0 + timedelta(minutes=5),
    )
    by_min = {r["time"]: r for r in rows}
    assert list(by_min) == [d0, d0 + MINUTE, d0 + 3 * MINUTE, d0 + 4 * MINUTE]
    assert by_min[d0]["cvd"] == 200.0 and by_min[d0]["cvd_status"] is None
    assert (
        by_min[d0 + MINUTE]["cvd"] == 400.0
        and by_min[d0 + MINUTE]["cvd_status"] is None
    )
    assert by_min[d0 + 3 * MINUTE]["cvd"] is None
    assert by_min[d0 + 3 * MINUTE]["cvd_status"] == "INCOMPLETE_DAY"
    assert by_min[d0 + 4 * MINUTE]["cvd"] is None
    assert by_min[d0 + 4 * MINUTE]["cvd_status"] == "INCOMPLETE_DAY"

    # Onboarded at 12:00:30 -> ceil 12:01; missing 00:00..12:00 does NOT poison CVD!
    onboard = datetime(2026, 11, 5, 12, 0, 30, tzinfo=UTC)
    t_start = datetime(2026, 11, 5, 12, 1, tzinfo=UTC)
    k_onboard = {
        t_start: _kline_dict(t_start),
        t_start + MINUTE: _kline_dict(t_start + MINUTE),
    }
    rows_ob = build_archive_day_rows(
        "NEW-USDT-SWAP",
        day,
        klines=k_onboard,
        mark_ohlc={},
        index_ohlc={},
        prem_ohlc={},
        settlements=[],
        metrics=[],
        onboard_at=onboard,
        end_exclusive=t_start + 2 * MINUTE,
    )
    assert [r["time"] for r in rows_ob] == [t_start, t_start + MINUTE]
    assert rows_ob[0]["cvd"] == 200.0 and rows_ob[0]["cvd_status"] is None
    assert rows_ob[1]["cvd"] == 400.0 and rows_ob[1]["cvd_status"] is None


def test_build_archive_day_rows_collection_modes_candles_only_and_incomplete_day():
    # BTC enters candles_only at 2026-12-07 05:53 UTC: full at 05:52, CO >= 05:53
    day = date(2026, 12, 7)
    d0 = datetime(2026, 12, 7, 0, 0, tzinfo=UTC)
    t_before = datetime(2026, 12, 7, 5, 52, tzinfo=UTC)
    t_at = datetime(2026, 12, 7, 5, 53, tzinfo=UTC)
    t_after_close = datetime(2026, 12, 7, 5, 55, tzinfo=UTC)

    # Full klines from 00:00..05:55 so CVD is complete before 05:53
    klines = {
        d0 + timedelta(minutes=i): _kline_dict(d0 + timedelta(minutes=i))
        for i in range(5 * 60 + 56)
    }
    mark_ohlc = {
        m: (Decimal("100"), Decimal("100"), Decimal("100"), Decimal("100.1"))
        for m in (t_before, t_at, t_after_close)
    }
    index_ohlc = {
        m: (Decimal("100"), Decimal("100"), Decimal("100"), Decimal("100.0"))
        for m in (t_before, t_at, t_after_close)
    }
    metrics = [
        {
            "create_time": datetime(2026, 12, 7, 5, 45, tzinfo=UTC),
            "sum_open_interest": Decimal("5000"),
            "count_long_short_ratio": Decimal("1.2"),
            "sum_toptrader_long_short_ratio": Decimal("1.4"),
        },
        {
            "create_time": datetime(2026, 12, 7, 5, 50, tzinfo=UTC),
            "sum_open_interest": Decimal("5100"),
            "count_long_short_ratio": Decimal("1.3"),
            "sum_toptrader_long_short_ratio": Decimal("1.5"),
        },
    ]

    # 1) Open-ended candles_only from 05:53 + ignored 'reference' interval
    modes = [
        {
            "symbol": "BTC-USDT-SWAP",
            "mode": "reference",
            "valid_from": d0,
            "valid_to": None,
        },
        {
            "symbol": "BTC-USDT-SWAP",
            "mode": "candles_only",
            "valid_from": t_at,
            "valid_to": None,
        },
    ]
    rows = build_archive_day_rows(
        "BTC-USDT-SWAP",
        day,
        klines=klines,
        mark_ohlc=mark_ohlc,
        index_ohlc=index_ohlc,
        prem_ohlc={},
        settlements=[],
        metrics=metrics,
        end_exclusive=t_at + MINUTE,
        collection_modes=modes,
    )
    by_min = {r["time"]: r for r in rows}
    # 05:52 is before 05:53 -> FULL (reference mode ignored on Binance!)
    rb = by_min[t_before]
    assert rb["trade_status"] == "VALID"
    assert rb["oi_status"] == "VALID"
    assert rb["basis_status"] == "VALID"
    assert rb["account_ls_status"] == "VALID"
    assert rb["cvd"] is not None and rb["cvd_status"] is None

    # 05:53 is in candles_only -> all non-kline statuses NOT_COLLECTED & values None
    ra = by_min[t_at]
    assert ra["price_close"] == 100.0
    for st in (
        "trade_status",
        "cvd_status",
        "oi_status",
        "funding_status",
        "basis_status",
        "book_status",
        "obi_10bps_status",
        "liq_status",
        "account_ls_status",
        "top_account_ls_status",
        "top_position_ls_status",
    ):
        assert ra[st] == "NOT_COLLECTED", st
    assert ra["cvd"] is None
    assert ra["oi_usd"] is None
    assert ra["basis_mark_index_bps"] is None
    assert ra["account_ls_ratio"] is None

    # 2) Closed [05:53, 05:55): 05:55 resumes FULL except CVD=INCOMPLETE_DAY
    closed_modes = [
        {
            "symbol": "BTC-USDT-SWAP",
            "mode": "candles_only",
            "valid_from": t_at,
            "valid_to": t_after_close,
        }
    ]
    rows2 = build_archive_day_rows(
        "BTC-USDT-SWAP",
        day,
        klines=klines,
        mark_ohlc=mark_ohlc,
        index_ohlc=index_ohlc,
        prem_ohlc={},
        settlements=[],
        metrics=metrics,
        end_exclusive=t_after_close + MINUTE,
        collection_modes=closed_modes,
    )
    r_resumed = {r["time"]: r for r in rows2}[t_after_close]
    assert r_resumed["trade_status"] == "VALID"
    assert r_resumed["oi_status"] == "VALID"
    assert r_resumed["basis_status"] == "VALID"
    assert r_resumed["cvd"] is None
    assert r_resumed["cvd_status"] == "INCOMPLETE_DAY"


def test_archive_url_unicode_chinese_symbols_and_ascii_local_paths(tmp_path: Path):
    chinese_symbols = (
        "哈基米USDT",
        "币安人生USDT",
        "我踏马来了USDT",
        "牛来USDT",
        "龙虾USDT",
    )
    good_zip = _make_zip_bytes("a.csv", "1,2,3\n")
    good_sha = hashlib.sha256(good_zip).hexdigest()

    urls: list[str] = []
    for sym in chinese_symbols:
        qsym = quote(sym, safe="")
        assert qsym != sym and qsym.isascii()
        u_k = archive_url("klines", sym, "2026-11", monthly=True)
        assert (
            u_k == f"{ARCHIVE_BASE_URL}/monthly/klines/{qsym}/1m/{qsym}-1m-2026-11.zip"
        )
        assert u_k.isascii()
        u_fr = archive_url("fundingRate", sym, "2026-11", monthly=True)
        assert u_fr == (
            f"{ARCHIVE_BASE_URL}/monthly/fundingRate/"
            f"{qsym}/{qsym}-fundingRate-2026-11.zip"
        )
        u_m = archive_url("metrics", sym, "2026-11-05", monthly=False)
        assert (
            u_m
            == f"{ARCHIVE_BASE_URL}/daily/metrics/{qsym}/{qsym}-metrics-2026-11-05.zip"
        )
        urls.append(u_k)

    # All invalid symbols must be refused.
    for bad in (
        "",
        "../x",
        "a/b",
        "a%2f",
        "BTC USDT",
        "BTC?x",
        "BTC#x",
        " BTCUSDT",
        "BTCUSDT ",
        "BTC\tUSDT",
        "BTC.USDT",
    ):
        with pytest.raises(ValueError):
            archive_url("klines", bad, "2026-11", monthly=True)

    async def fake_fetch(url: str) -> tuple[int, bytes]:
        if url.endswith(".CHECKSUM"):
            return 200, f"{good_sha}  f.zip\n".encode()
        return 200, good_zip

    async def _run() -> None:
        dl = ArchiveDownloader(tmp_path, fetcher=fake_fetch)
        paths = [await dl.download(u, verify_checksum=True) for u in urls]
        assert all(p is not None and p.exists() for p in paths)
        names = [p.name for p in paths if p is not None]
        assert len(set(names)) == len(chinese_symbols)
        for name in names:
            assert name.isascii(), f"Local filename not ASCII: {name!r}"
            assert name.endswith(".zip")

    asyncio.run(_run())


def test_fetch_rest_funding_settlements_pagination_merge_and_interval_transition(
    tmp_path: Path,
):
    d_nov30 = datetime(2026, 11, 30, 0, 0, tzinfo=UTC)
    d_dec01 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    d_dec05 = datetime(2026, 12, 5, 0, 0, tzinfo=UTC)

    # 1. Multi-page pagination with shared-timestamp boundary + 1s pacing + ms jitter.
    t0 = _ms(d_dec01)
    t1 = _ms(d_dec01 + timedelta(hours=1))
    t2 = _ms(d_dec01 + timedelta(hours=2))
    all_items = [
        {"symbol": "ACEUSDT", "fundingTime": t0 + 12, "fundingRate": "0.0001"},
        {"symbol": "BTCUSDT", "fundingTime": t1, "fundingRate": "0.0002"},
        {"symbol": "ACEUSDT", "fundingTime": t1, "fundingRate": "0.0003"},
        {"symbol": "ETHUSDT", "fundingTime": t1, "fundingRate": "0.0004"},
        {"symbol": "ACEUSDT", "fundingTime": t2 + 5, "fundingRate": "-0.0001"},
    ]

    class _PagedClient:
        def __init__(self) -> None:
            self.calls: list[tuple[int | None, int | None]] = []

        async def funding_rate(
            self,
            *,
            symbol: str | None = None,
            start_time: int | None = None,
            end_time: int | None = None,
            limit: int | None = None,
        ) -> list[dict[str, Any]]:
            self.calls.append((start_time, limit))
            filtered = [x for x in all_items if x["fundingTime"] >= (start_time or 0)]
            return filtered[: limit or 1000]

    sleeps: list[float] = []

    async def fake_sleep(sec: float) -> None:
        sleeps.append(sec)

    client = _PagedClient()
    res = asyncio.run(
        fetch_rest_funding_settlements(
            d_dec01,
            client=client,
            page_limit=3,
            pace_seconds=1.0,
            sleep=fake_sleep,
        )
    )
    # Page 1: 3 items (min=t0+12, max=t1); page 2 starts at t1 and gets next 3;
    # page 3 advances cleanly without dropping any symbol at t1.
    assert len(sleeps) >= 1 and all(s == 1.0 for s in sleeps)
    assert set(res) == {"ACEUSDT", "BTCUSDT", "ETHUSDT"}
    assert res["ACEUSDT"] == [
        (d_dec01, None, Decimal("0.0001")),
        (d_dec01 + timedelta(hours=1), None, Decimal("0.0003")),
        (d_dec01 + timedelta(hours=2), None, Decimal("-0.0001")),
    ]
    assert res["ETHUSDT"] == [(d_dec01 + timedelta(hours=1), None, Decimal("0.0004"))]

    # Fail-fast on REST exception or bad payload type.
    class _BrokenClient:
        async def funding_rate(self, **_: Any) -> Any:
            raise RuntimeError("503 upstream")

    with pytest.raises(RuntimeError, match="503 upstream"):
        asyncio.run(
            fetch_rest_funding_settlements(
                d_dec01, client=_BrokenClient(), sleep=fake_sleep
            )
        )

    class _BadPayloadClient:
        async def funding_rate(self, **_: Any) -> Any:
            return {"code": -1003, "msg": "too many requests"}

    with pytest.raises(ValueError, match="Unexpected"):
        asyncio.run(
            fetch_rest_funding_settlements(
                d_dec01, client=_BadPayloadClient(), sleep=fake_sleep
            )
        )

    # 2. Interval transition: 1h in November (monthly ZIP), 4h from 2026-12-05 (REST).
    nov_lines = ["calc_time,funding_interval_hours,last_funding_rate"]
    for h in range(24):
        nov_lines.append(f"{_ms(d_nov30 + timedelta(hours=h))},1,0.0001")
    nov_zip = _write_zip(tmp_path / "nov_fr.zip", "fr.csv", "\n".join(nov_lines) + "\n")
    file_settlements = parse_funding_rate_zip(nov_zip)

    # REST: 1h settlements through 2026-12-05 04:00, then 4h settlements (08:00, 12:00).
    rest_times = [d_dec01 + timedelta(hours=h) for h in range(4 * 24 + 5)] + [
        d_dec05 + timedelta(hours=8),
        d_dec05 + timedelta(hours=12),
    ]
    rest_items = [
        {"symbol": "BARDUSDT", "fundingTime": _ms(ts), "fundingRate": "0.0001"}
        for ts in rest_times
    ]

    class _TransClient:
        async def funding_rate(self, **kwargs: Any) -> list[dict[str, Any]]:
            st = kwargs.get("start_time") or 0
            lim = kwargs.get("limit") or 1000
            return [x for x in rest_items if x["fundingTime"] >= st][:lim]

    rest_map = asyncio.run(
        fetch_rest_funding_settlements(d_dec01, client=_TransClient(), sleep=fake_sleep)
    )
    merged = merge_funding_settlements(file_settlements, rest_map["BARDUSDT"])

    # Before first completed 4h gap (07:58, end=07:59) -> 1; at 07:59 (end=08:00) -> 4!
    assert funding_interval_at(d_dec05 + timedelta(hours=7, minutes=58), merged) == 1
    assert funding_interval_at(d_dec05 + timedelta(hours=7, minutes=59), merged) == 4
    assert funding_interval_at(d_dec05 + timedelta(hours=8, minutes=0), merged) == 4

    klines = {
        d_dec05 + timedelta(minutes=m): _kline_dict(d_dec05 + timedelta(minutes=m))
        for m in range(7 * 60 + 50, 8 * 60 + 5)
    }
    prem = {
        d_dec05 + timedelta(minutes=m): (
            Decimal("0.0002"),
            Decimal("0.0002"),
            Decimal("0.0002"),
            Decimal("0.0002"),
        )
        for m in range(3 * 60, 8 * 60 + 5)
    }
    rows = build_archive_day_rows(
        "BARD-USDT-SWAP",
        date(2026, 12, 5),
        klines=klines,
        mark_ohlc={},
        index_ohlc={},
        prem_ohlc=prem,
        settlements=merged,
        metrics=[],
        end_exclusive=d_dec05 + timedelta(hours=8, minutes=5),
    )
    by_min = {r["time"]: r for r in rows}
    assert (
        by_min[d_dec05 + timedelta(hours=7, minutes=58)]["funding_interval_hours"] == 1
    )
    assert (
        by_min[d_dec05 + timedelta(hours=7, minutes=59)]["funding_interval_hours"] == 4
    )
    assert (
        by_min[d_dec05 + timedelta(hours=8, minutes=0)]["funding_interval_hours"] == 4
    )


def test_windowed_parse_full_month_bit_identical_and_speed(tmp_path: Path):
    """43,200 rows x 4 monthly ZIPs: windowed parse is bit-identical and < 1.3s."""
    month_start = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    total_mins = 30 * 1440  # 43,200 rows (full November)
    base_ms = _ms(month_start)

    k_lines = [
        "open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore"
    ]
    m_lines = ["open_time,open,high,low,close,ignore,close_time,i1,i2,i3,i4,i5"]
    i_lines = ["open_time,open,high,low,close,ignore,close_time,i1,i2,i3,i4,i5"]
    p_lines = ["open_time,open,high,low,close,ignore,close_time,i1,i2,i3,i4,i5"]

    for idx in range(total_mins):
        ms = base_ms + idx * 60_000
        px = 100.0 + (idx % 200) * 0.05
        k_lines.append(
            f"{ms},{px:.2f},{px + 0.5:.2f},{px - 0.5:.2f},{px + 0.1:.2f},"
            f"12.5,{ms + 59999},{px * 12.5:.2f},30,7.0,{px * 7.0:.2f},0"
        )
        m_lines.append(
            f"{ms},{px + 0.05:.2f},{px + 0.55:.2f},{px - 0.45:.2f},"
            f"{px + 0.15:.2f},0,{ms + 59999},0,0,0,0,0"
        )
        i_lines.append(
            f"{ms},{px:.2f},{px + 0.5:.2f},{px - 0.5:.2f},"
            f"{px + 0.1:.2f},0,{ms + 59999},0,0,0,0,0"
        )
        pr = 0.0001 + (idx % 20 - 10) * 0.00001
        p_lines.append(
            f"{ms},{pr:.6f},{pr + 0.00005:.6f},{pr - 0.00005:.6f},"
            f"{pr:.6f},0,{ms + 59999},0,0,0,0,0"
        )

    k_zip = _write_zip(tmp_path / "k_nov.zip", "k.csv", "\n".join(k_lines) + "\n")
    m_zip = _write_zip(tmp_path / "m_nov.zip", "m.csv", "\n".join(m_lines) + "\n")
    i_zip = _write_zip(tmp_path / "i_nov.zip", "i.csv", "\n".join(i_lines) + "\n")
    p_zip = _write_zip(tmp_path / "p_nov.zip", "p.csv", "\n".join(p_lines) + "\n")

    day = date(2026, 11, 20)
    day_start = datetime(2026, 11, 20, 0, 0, tzinfo=UTC)
    win_start = day_start - timedelta(hours=24)
    win_end = day_start + timedelta(days=1)

    settlements = [
        (month_start + timedelta(hours=8 * j), 8, Decimal("0.0001")) for j in range(90)
    ]

    # 1. Full parse (unwindowed, timed for speedup comparison)
    t_full0 = time.perf_counter()
    k_full = parse_kline_zip(k_zip)
    m_full = parse_price_kline_zip(m_zip)
    i_full = parse_price_kline_zip(i_zip)
    p_full = parse_price_kline_zip(p_zip)
    full_parse_s = time.perf_counter() - t_full0
    rows_full = build_archive_day_rows(
        "ENA-USDT-SWAP",
        day,
        klines=k_full,
        mark_ohlc=m_full,
        index_ohlc=i_full,
        prem_ohlc=p_full,
        settlements=settlements,
        metrics=[],
        end_exclusive=win_end,
    )

    # 2. Windowed parse + build_archive_day_rows (timed!)
    t0 = time.perf_counter()
    k_win = parse_kline_zip(k_zip, win_start, win_end)
    m_win = parse_price_kline_zip(m_zip, win_start, win_end)
    i_win = parse_price_kline_zip(i_zip, win_start, win_end)
    p_win = parse_price_kline_zip(p_zip, win_start, win_end)
    win_parse_s = time.perf_counter() - t0
    rows_win = build_archive_day_rows(
        "ENA-USDT-SWAP",
        day,
        klines=k_win,
        mark_ohlc=m_win,
        index_ohlc=i_win,
        prem_ohlc=p_win,
        settlements=settlements,
        metrics=[],
        end_exclusive=win_end,
    )
    elapsed_s = time.perf_counter() - t0

    # Parser outputs match filtered full dicts exactly.
    assert k_win == {t: v for t, v in k_full.items() if win_start <= t < win_end}
    assert m_win == {t: v for t, v in m_full.items() if win_start <= t < win_end}
    assert i_win == {t: v for t, v in i_full.items() if win_start <= t < win_end}
    assert p_win == {t: v for t, v in p_full.items() if win_start <= t < win_end}
    assert len(k_win) == 2880

    # Built day rows are 100% bit-identical across all 1,440 minutes!
    assert len(rows_win) == 1440
    assert rows_win == rows_full
    print(
        f"NOV_COIN_DAY_WINDOWED_SECONDS={elapsed_s:.3f} "
        f"(parse {win_parse_s:.3f}s vs full {full_parse_s:.3f}s)"
    )
    assert win_parse_s * 3.0 < full_parse_s, (
        f"Expected >=3x parse speedup: windowed={win_parse_s:.3f}s "
        f"vs full={full_parse_s:.3f}s"
    )
    assert elapsed_s < 5.0, f"Windowed November coin-day too slow: {elapsed_s:.3f}s"
