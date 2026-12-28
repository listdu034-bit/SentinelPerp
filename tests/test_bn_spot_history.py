"""Unit and DB integration tests for Binance SPOT S2 history backfill & audit."""

from __future__ import annotations

import asyncio
import hashlib
import io
import os
import subprocess
import sys
import zipfile
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, urlparse
from uuid import uuid4

import asyncpg
import pytest

from backend.binance.kline_archive import (
    SPOT_ARCHIVE_BASE_URL,
    ArchiveDownloader,
    normalize_kline_ts_ms,
    parse_kline_zip,
    spot_kline_archive_url,
)
from backend.binance.rest import BinanceRestClient, make_spot_rest_clients
from backend.binance.spot_history import (
    audit_spot_day,
    backfill_spot_history,
    select_audit_pairs,
    spot_coverage_report,
)
from backend.binance.spot_mapping import (
    SpotPairWindow,
    discover_delisted_spot_pairs,
    load_backfill_spot_pairs,
    load_spot_pairs,
)
from tests.bn_http_fake import FakeHttpSession, json_response

UTC = timezone.utc
MINUTE = timedelta(minutes=1)
REQUIRES_DB = pytest.mark.skipif(
    not os.environ.get("TEST_DATABASE_URL"),
    reason="TEST_DATABASE_URL not set",
)


def _make_zip_bytes(filename: str, text: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(filename, text.encode("utf-8"))
    return buf.getvalue()


def _spot_us_csv_lines(
    minutes: list[datetime],
    *,
    base_price: Decimal = Decimal("1.500000"),
    quote_vol: Decimal = Decimal("1000.000000"),
    taker_buy_qvol: Decimal = Decimal("600.000000"),
    trades: int = 25,
    header: bool = False,
) -> str:
    lines: list[str] = []
    if header:
        lines.append(
            "open_time,open,high,low,close,volume,close_time,"
            "quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore"
        )
    for idx, ts in enumerate(minutes):
        us_open = int(ts.timestamp() * 1_000_000)
        us_close = us_open + 59_999_999
        px = base_price + Decimal(idx) * Decimal("0.0001")
        hi = px + Decimal("0.01")
        lo = px - Decimal("0.01")
        lines.append(
            f"{us_open},{px},{hi},{lo},{px},100,{us_close},"
            f"{quote_vol},{trades},60,{taker_buy_qvol},0"
        )
    return "\n".join(lines) + "\n"


def _make_1h_bars(end_dt: datetime, hours: int, price: str) -> list[list[Any]]:
    end_hr = end_dt.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    start_hr = end_hr - timedelta(hours=hours - 1)
    rows: list[list[Any]] = []
    for i in range(hours):
        t = start_hr + timedelta(hours=i)
        open_ms = int(t.timestamp() * 1000)
        rows.append(
            [open_ms, price, price, price, price, "10", open_ms + 3_599_999, "100", 5]
        )
    return rows


def test_kline_archive_us_normalization_url_encoding_and_import_isolation(
    tmp_path: Path,
):
    t0 = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    t1 = t0 + MINUTE
    t2 = t0 + 2 * MINUTE
    ms0 = int(t0.timestamp() * 1000)
    us0 = ms0 * 1000

    # 1) Direct timestamp normalizer
    assert normalize_kline_ts_ms(ms0) == ms0
    assert normalize_kline_ts_ms(us0) == ms0
    with pytest.raises(ValueError, match="epoch us"):
        normalize_kline_ts_ms(us0 + 1_000)
    with pytest.raises(ValueError, match="epoch ms"):
        normalize_kline_ts_ms(ms0 + 1)
    with pytest.raises(ValueError, match="epoch ms"):
        normalize_kline_ts_ms(0)

    # 2) 16-digit us spot zip with window filtering (both header and headerless)
    csv_text = _spot_us_csv_lines([t0, t1, t2], header=False)
    zpath = tmp_path / "RESOLVUSDT-1m-2026-12-20.zip"
    zpath.write_bytes(_make_zip_bytes("RESOLVUSDT-1m-2026-12-20.csv", csv_text))
    parsed_all = parse_kline_zip(zpath)
    assert sorted(parsed_all) == [t0, t1, t2]
    assert parsed_all[t0]["trade_count"] == 25
    assert parsed_all[t0]["quote_volume"] == Decimal("1000.000000")
    assert parsed_all[t0]["taker_buy_quote_volume"] == Decimal("600.000000")

    parsed_win = parse_kline_zip(zpath, start=t1, end=t2)
    assert list(parsed_win) == [t1]

    # Header + zero-volume minute
    zero_csv = (
        "open_time,open,high,low,close,volume,close_time,"
        "quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore\n"
        f"{us0},1.0,1.0,1.0,1.0,0,{us0 + 59_999_999},0,0,0,0,0\n"
    )
    zpath_h = tmp_path / "zero.zip"
    zpath_h.write_bytes(_make_zip_bytes("zero.csv", zero_csv))
    parsed_zero = parse_kline_zip(zpath_h)
    assert parsed_zero[t0]["quote_volume"] == Decimal("0")
    assert parsed_zero[t0]["trade_count"] == 0

    # Unaligned us timestamp fails loudly even when end filter is set
    bad_us = f"{us0 + 500},1.0,1.0,1.0,1.0,0,{us0 + 59_999_999},0,0,0,0,0\n"
    zpath_bad = tmp_path / "bad_us.zip"
    zpath_bad.write_bytes(_make_zip_bytes("bad.csv", bad_us))
    with pytest.raises(ValueError, match="epoch us"):
        parse_kline_zip(zpath_bad, start=t0, end=t2)

    # 3) URL encoding for ASCII and non-ASCII spot symbols + traversal rejection
    assert (
        spot_kline_archive_url("resolvusdt", "2026-12-20", monthly=False)
        == f"{SPOT_ARCHIVE_BASE_URL}/daily/klines/RESOLVUSDT/1m/"
        "RESOLVUSDT-1m-2026-12-20.zip"
    )
    assert (
        spot_kline_archive_url("RESOLVUSDT", "2026-11", monthly=True)
        == f"{SPOT_ARCHIVE_BASE_URL}/monthly/klines/RESOLVUSDT/1m/"
        "RESOLVUSDT-1m-2026-11.zip"
    )
    enc = quote("币安人生USDT", safe="")
    assert enc == "%E5%B8%81%E5%AE%89%E4%BA%BA%E7%94%9FUSDT"
    assert (
        spot_kline_archive_url("币安人生USDT", "2026-12-20", monthly=False)
        == f"{SPOT_ARCHIVE_BASE_URL}/daily/klines/{enc}/1m/{enc}-1m-2026-12-20.zip"
    )
    for bad_sym, bad_per, monthly in (
        ("../BTCUSDT", "2026-12-20", False),
        ("BTC/USDT", "2026-12-20", False),
        ("BTCUSDT", "2026-12", False),
        ("BTCUSDT", "2026-12-20", True),
    ):
        with pytest.raises(ValueError):
            spot_kline_archive_url(bad_sym, bad_per, monthly=monthly)

    # 4) Import isolation: spot_history & kline_archive do NOT need numpy or httpx
    code = (
        "import sys; "
        "sys.modules['numpy'] = None; "
        "sys.modules['httpx'] = None; "
        "import backend.binance.kline_archive; "
        "import backend.binance.spot_history; "
    )
    res = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False
    )
    assert res.returncode == 0, res.stderr or res.stdout


async def test_spot_downloader_checksum_mismatch_crc_and_retry(tmp_path: Path):
    t0 = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    good_zip = _make_zip_bytes("a.csv", _spot_us_csv_lines([t0]))
    good_sha = hashlib.sha256(good_zip).hexdigest()

    stored_buf = io.BytesIO()
    with zipfile.ZipFile(stored_buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("a.csv", b"PAYLOAD_OK_123456\n")
    corrupt_bytes = bytearray(stored_buf.getvalue())
    pos = corrupt_bytes.index(b"PAYLOAD_OK_123456")
    corrupt_bytes[pos] ^= 0xFF
    corrupt_zip = bytes(corrupt_bytes)
    corrupt_sha = hashlib.sha256(corrupt_zip).hexdigest()

    url_ok = spot_kline_archive_url("RESOLVUSDT", "2026-12-20", monthly=False)
    url_bad_ck = spot_kline_archive_url("INITUSDT", "2026-12-20", monthly=False)
    url_no_ck = spot_kline_archive_url("PEPEUSDT", "2026-12-20", monthly=False)
    url_corrupt = spot_kline_archive_url("LUNAUSDT", "2026-12-20", monthly=False)
    url_404 = spot_kline_archive_url("MISSINGUSDT", "2026-12-20", monthly=False)

    attempts: dict[str, int] = {}
    sleeps: list[float] = []

    async def fake_fetch(url: str) -> tuple[int, bytes]:
        attempts[url] = attempts.get(url, 0) + 1
        if url == url_ok:
            if attempts[url] == 1:
                return 429, b""
            if attempts[url] == 2:
                return 503, b""
            return 200, good_zip
        if url == f"{url_ok}.CHECKSUM":
            return 200, f"{good_sha}  RESOLVUSDT-1m-2026-12-20.zip\n".encode()
        if url == url_bad_ck:
            return 200, good_zip
        if url == f"{url_bad_ck}.CHECKSUM":
            return 200, f"{'0' * 64}  INITUSDT-1m-2026-12-20.zip\n".encode()
        if url == url_no_ck:
            return 200, good_zip
        if url == f"{url_no_ck}.CHECKSUM":
            return 404, b""
        if url == url_corrupt:
            return 200, corrupt_zip
        if url == f"{url_corrupt}.CHECKSUM":
            return 200, f"{corrupt_sha}  LUNAUSDT-1m-2026-12-20.zip\n".encode()
        if url == url_404:
            return 404, b""
        return 404, b""

    async def fake_sleep(sec: float) -> None:
        sleeps.append(sec)

    async with ArchiveDownloader(
        tmp_path, max_concurrency=4, fetcher=fake_fetch, sleep=fake_sleep
    ) as dl:
        p = await dl.download(url_ok, verify_checksum=True)
        assert p is not None and p.exists()
        assert sleeps == [0.5, 1.0]
        dl.cleanup(p)
        assert not p.exists()

        assert await dl.download(url_404, verify_checksum=True) is None

        with pytest.raises(ValueError, match="SHA-256 checksum mismatch"):
            await dl.download(url_bad_ck, verify_checksum=True)
        with pytest.raises(ValueError, match="SHA-256 checksum mismatch"):
            await dl.download(url_no_ck, verify_checksum=True)
        with pytest.raises(ValueError, match="Corrupt zip"):
            await dl.download(url_corrupt, verify_checksum=True)


def test_select_audit_pairs_must_include_cohorts():
    d = date(2026, 12, 29)
    early = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    pairs = [
        SpotPairWindow("RESOLV-USDT-SWAP", "RESOLVUSDT", 1, "exact", "VALID", early),
        SpotPairWindow("INIT-USDT-SWAP", "INITUSDT", 1, "exact", "VALID", early),
        SpotPairWindow(
            "1000PEPE-USDT-SWAP", "PEPEUSDT", 1000, "constituents", "VALID", early
        ),
        SpotPairWindow(
            "1000BONK-USDT-SWAP", "BONKUSDT", 1000, "constituents", "VALID", early
        ),
        SpotPairWindow(
            "LUNA2-USDT-SWAP", "LUNAUSDT", 1, "constituents", "VALID", early
        ),
        SpotPairWindow(
            "RAYSOL-USDT-SWAP", "RAYUSDT", 1, "constituents", "VALID", early
        ),
        SpotPairWindow(
            "DODOX-USDT-SWAP", "DODOUSDT", 1, "constituents", "VALID", early
        ),
        SpotPairWindow(
            "BIANRENSHENG-USDT-SWAP", "币安人生USDT", 1, "exact", "VALID", early
        ),
        *(
            SpotPairWindow(
                f"EXTRA{i:02d}-USDT-SWAP",
                f"EXTRA{i:02d}USDT",
                1,
                "exact",
                "VALID",
                early,
            )
            for i in range(40)
        ),
    ]
    selected, matched = select_audit_pairs(pairs, d, sample_size=15, seed=42)
    assert len(selected) == 15
    names = {p.perp_symbol for p in selected}
    assert matched["exact"] == ["RESOLV-USDT-SWAP", "INIT-USDT-SWAP"]
    assert matched["1000x"] == ["1000PEPE-USDT-SWAP"]
    assert matched["aliases"] == [
        "LUNA2-USDT-SWAP",
        "RAYSOL-USDT-SWAP",
        "DODOX-USDT-SWAP",
    ]
    assert matched["non_ascii"] == ["BIANRENSHENG-USDT-SWAP"]
    assert {
        "RESOLV-USDT-SWAP",
        "INIT-USDT-SWAP",
        "1000PEPE-USDT-SWAP",
        "LUNA2-USDT-SWAP",
        "RAYSOL-USDT-SWAP",
        "DODOX-USDT-SWAP",
        "BIANRENSHENG-USDT-SWAP",
    }.issubset(names)


@REQUIRES_DB
async def test_db_delisted_discovery_backfill_monthly_fallback_no_overwrite_and_audit(
    tmp_path: Path,
):
    """End-to-end DB test for S2 delisted discovery, backfill, coverage, and audit."""
    dsn = os.environ["TEST_DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    tag = uuid4().hex[:5].upper()
    now_utc = datetime(2026, 12, 28, 6, 0, tzinfo=UTC)

    # Tagged symbols so concurrent tests never collide
    sym_valid = f"RSLV{tag}-USDT-SWAP"
    spot_valid = f"RSLV{tag}USDT"
    sym_nonascii = f"NA{tag}-USDT-SWAP"
    spot_nonascii = f"币安人生{tag}USDT"
    sym_badck = f"CK{tag}-USDT-SWAP"
    spot_badck = f"CK{tag}USDT"

    # Delisted (BREAK) candidates
    sym_lit = f"LIT{tag}-USDT-SWAP"
    bn_lit = f"LIT{tag}USDT"
    spot_lit = f"LIT{tag}USDT"

    sym_xmr = f"XMR{tag}-USDT-SWAP"
    bn_xmr = f"XMR{tag}USDT"
    spot_xmr = f"XMR{tag}USDT"

    sym_collide = f"COL{tag}-USDT-SWAP"
    bn_collide = f"COL{tag}USDT"
    spot_collide = f"COL{tag}USDT"

    all_perps = [
        (sym_valid, spot_valid),
        (sym_nonascii, spot_nonascii),
        (sym_badck, spot_badck),
        (sym_lit, bn_lit),
        (sym_xmr, bn_xmr),
        (sym_collide, bn_collide),
    ]
    all_perp_syms = [p[0] for p in all_perps]

    lit_first = datetime(2026, 11, 18, 0, 0, tzinfo=UTC)
    lit_delisted = datetime(2026, 11, 20, 0, 2, tzinfo=UTC)  # 00:00, 00:01, 00:02
    xmr_delisted = datetime(2024, 2, 20, 3, 0, tzinfo=UTC)  # before 2026-11-05
    collide_delisted = datetime(2026, 11, 19, 12, 0, tzinfo=UTC)
    valid_first = datetime(2026, 11, 20, 0, 1, tzinfo=UTC)  # 00:00 must be dropped!

    try:
        async with pool.acquire() as conn:
            for perp_sym, bn_sym in all_perps:
                await conn.execute(
                    "INSERT INTO public.bn_symbols "
                    "(symbol, binance_symbol, display_name, status, exchange_status, "
                    "first_seen_at, last_seen_at, ratio_tier, tier_since, updated_at) "
                    "VALUES ($1, $2, $1, 'active', 'TRADING', $3, $3, 'fast', $3, $3)",
                    perp_sym,
                    bn_sym,
                    now_utc - timedelta(days=60),
                )
            # Pre-seed VALID pairs (sym_valid, sym_nonascii, sym_badck)
            await conn.execute(
                "INSERT INTO public.bn_spot_pairs "
                "(perp_symbol, spot_symbol, multiplier, source, status, "
                "first_kline_at, validated_at, updated_at) VALUES "
                "($1, $2, 1, 'exact', 'VALID', $3, $4, $4), "
                "($5, $6, 1, 'exact', 'VALID', $7, $4, $4), "
                "($8, $9, 1, 'exact', 'VALID', $7, $4, $4)",
                sym_valid,
                spot_valid,
                valid_first,
                now_utc,
                sym_nonascii,
                spot_nonascii,
                datetime(2026, 11, 1, 0, 0, tzinfo=UTC),
                sym_badck,
                spot_badck,
            )

        # 1) Discover delisted (BREAK) spot pairs via fake spot + futures HTTP
        async def rest_handler(method: str, url: str, kwargs: dict[str, Any]):
            parsed_url = urlparse(url)
            host = parsed_url.netloc
            qs = {k: v[0] for k, v in parse_qs(parsed_url.query).items()}
            if host == "api.binance.com" and "exchangeInfo" in url:
                return json_response(
                    200,
                    {
                        "symbols": [
                            {
                                "symbol": spot_lit,
                                "baseAsset": f"LIT{tag}",
                                "quoteAsset": "USDT",
                                "status": "BREAK",
                            },
                            {
                                "symbol": spot_xmr,
                                "baseAsset": f"XMR{tag}",
                                "quoteAsset": "USDT",
                                "status": "BREAK",
                            },
                            {
                                "symbol": spot_collide,
                                "baseAsset": f"COL{tag}",
                                "quoteAsset": "USDT",
                                "status": "BREAK",
                            },
                        ]
                    },
                )
            sym = qs.get("symbol", "")
            interval = qs.get("interval", "")
            start_t = qs.get("startTime")
            if host == "api.binance.com" and "klines" in url:
                if interval == "1m":
                    if start_t == "0":
                        if sym == spot_lit:
                            lit_first_ms = int(lit_first.timestamp() * 1000)
                            return json_response(
                                200, [[lit_first_ms, "1", "1", "1", "1"]]
                            )
                        return json_response(200, [])
                    # Last kline lookup (no startTime)
                    if sym == spot_lit:
                        ms = int(lit_delisted.timestamp() * 1000)
                        return json_response(200, [[ms, "1", "1", "1", "1"]])
                    if sym == spot_xmr:
                        ms = int(xmr_delisted.timestamp() * 1000)
                        return json_response(200, [[ms, "1", "1", "1", "1"]])
                    if sym == spot_collide:
                        ms = int(collide_delisted.timestamp() * 1000)
                        return json_response(200, [[ms, "1", "1", "1", "1"]])
                if interval == "1h":
                    if sym == spot_lit:
                        bars = _make_1h_bars(lit_delisted, 48, "1.00")
                        return json_response(200, bars)
                    if sym == spot_collide:
                        bars = _make_1h_bars(collide_delisted, 48, "0.05")
                        return json_response(200, bars)
            if host == "fapi.binance.com" and "klines" in url:
                if sym == bn_lit:
                    return json_response(200, _make_1h_bars(lit_delisted, 48, "1.005"))
                if sym == bn_collide:
                    return json_response(
                        200, _make_1h_bars(collide_delisted, 48, "1.00")
                    )
            return json_response(200, [])

        fut_client = BinanceRestClient(
            "https://fapi.binance.com",
            session=FakeHttpSession(rest_handler),
            max_retries_on_failure=0,
        )
        fut_client.exchange.enableRateLimit = False
        spot_live, spot_bf = make_spot_rest_clients(
            "https://api.binance.com", session=FakeHttpSession(rest_handler)
        )
        spot_live.exchange.enableRateLimit = False
        spot_bf.exchange.enableRateLimit = False
        try:
            ds = await discover_delisted_spot_pairs(
                pool,
                fut_client,
                spot_bf,
                start_date=date(2026, 11, 5),
                now=now_utc,
            )
            assert ds.newly_delisted == 1
            assert ds.newly_rejected == 1
            assert ds.skipped_before_window == 1
        finally:
            await asyncio.gather(fut_client.close(), spot_live.close(), spot_bf.close())

        # Verify LIT is DELISTED (NOT in live load_spot_pairs, YES in backfill pairs)
        live_pairs, _ = await load_spot_pairs(pool)
        assert sym_lit not in {p.perp_symbol for p in live_pairs}
        bf_pairs = await load_backfill_spot_pairs(pool, symbols=all_perp_syms)
        bf_by_perp = {p.perp_symbol: p for p in bf_pairs}
        assert sym_lit in bf_by_perp
        assert bf_by_perp[sym_lit].status == "DELISTED"
        assert bf_by_perp[sym_lit].first_kline_at == lit_first
        assert bf_by_perp[sym_lit].delisted_at == lit_delisted
        assert sym_xmr not in bf_by_perp
        assert sym_collide not in bf_by_perp

        # 2) Pre-seed a LIVE row for sym_valid at 2026-11-20 00:02 with sentinel close
        d_nov = date(2026, 11, 20)
        d_dec = date(2026, 12, 20)
        nov_mins = [datetime(2026, 11, 20, 0, i, tzinfo=UTC) for i in range(5)]
        dec_mins = [datetime(2026, 12, 20, 0, i, tzinfo=UTC) for i in range(3)]
        sentinel_ts = nov_mins[2]
        sentinel_close = Decimal("999.123456")
        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO public.bn_spot_kline_1m "
                "(time, symbol, spot_symbol, open, high, low, close, quote_volume, "
                "trades, taker_buy_quote_volume, received_at) VALUES "
                "($1, $2, $3, $4, $4, $4, $4, 12345, 77, 6000, $5)",
                sentinel_ts,
                sym_valid,
                spot_valid,
                sentinel_close,
                now_utc,
            )

        # Build fake data.binance.vision archive responses (16-digit us CSVs)
        # - sym_valid: 2026-11-20 daily 404 -> monthly 2026-11 fallback!
        #   includes 00:00 (before first_kline_at=00:01 -> dropped),
        #   00:01, 00:02 (conflicts w/ live sentinel -> NOT overwritten), 00:03, 00:04.
        # - sym_lit: 2026-11-20 daily 200 with 00:00..00:04
        #   (delisted_at=00:02 -> 00:03 & 00:04 must be dropped!).
        # - sym_nonascii: 2026-12-20 daily 200 via URL-encoded 币安人生{tag}USDT.
        # - sym_badck: 2026-12-20 daily 200 with BAD checksum -> 0 rows inserted!
        valid_nov_zip = _make_zip_bytes("v.csv", _spot_us_csv_lines(nov_mins))
        valid_dec_zip = _make_zip_bytes("vd.csv", _spot_us_csv_lines(dec_mins))
        lit_nov_zip = _make_zip_bytes("l.csv", _spot_us_csv_lines(nov_mins))
        na_dec_zip = _make_zip_bytes("na.csv", _spot_us_csv_lines(dec_mins))
        badck_dec_zip = _make_zip_bytes("ck.csv", _spot_us_csv_lines(dec_mins))

        archive_map: dict[str, tuple[bytes, str]] = {
            spot_kline_archive_url(spot_valid, "2026-11", monthly=True): (
                valid_nov_zip,
                hashlib.sha256(valid_nov_zip).hexdigest(),
            ),
            spot_kline_archive_url(spot_valid, "2026-12-20", monthly=False): (
                valid_dec_zip,
                hashlib.sha256(valid_dec_zip).hexdigest(),
            ),
            spot_kline_archive_url(spot_lit, "2026-11-20", monthly=False): (
                lit_nov_zip,
                hashlib.sha256(lit_nov_zip).hexdigest(),
            ),
            spot_kline_archive_url(spot_nonascii, "2026-12-20", monthly=False): (
                na_dec_zip,
                hashlib.sha256(na_dec_zip).hexdigest(),
            ),
            spot_kline_archive_url(spot_badck, "2026-12-20", monthly=False): (
                badck_dec_zip,
                "f" * 64,  # bad checksum!
            ),
        }
        monthly_fetches = 0

        async def archive_fetch(url: str) -> tuple[int, bytes]:
            nonlocal monthly_fetches
            if url.endswith(".CHECKSUM"):
                base_u = url[: -len(".CHECKSUM")]
                if base_u in archive_map:
                    return 200, f"{archive_map[base_u][1]}  file.zip\n".encode()
                return 404, b""
            if url in archive_map:
                if "/monthly/" in url:
                    monthly_fetches += 1
                return 200, archive_map[url][0]
            return 404, b""

        async with ArchiveDownloader(
            tmp_path / "dl", max_concurrency=4, fetcher=archive_fetch
        ) as dl:
            # Backfill 2026-11-20 (monthly fallback, causal bounds, DO NOTHING)
            res_nov = await backfill_spot_history(
                pool,
                dl,
                start_date=d_nov,
                end_date=d_nov,
                symbols=[sym_valid, sym_lit],
                workers=2,
                now_fn=lambda: now_utc,
            )
            assert res_nov["days_monthly_fallback"] == 1
            assert monthly_fetches == 1
            assert res_nov["rows_skipped_conflict"] == 1
            assert res_nov["checksum_errors"] == 0

            # Idempotent re-run skips sym_lit on 2026-11-20 (3/3 expected minutes)
            res_rerun = await backfill_spot_history(
                pool,
                dl,
                start_date=d_nov,
                end_date=d_nov,
                symbols=[sym_lit],
                workers=1,
                now_fn=lambda: now_utc,
            )
            assert res_rerun["days_skipped_complete"] == 1
            assert res_rerun["rows_inserted"] == 0

            # Backfill 2026-12-20 (tests non-ASCII URL encoding + checksum mismatch)
            res_dec = await backfill_spot_history(
                pool,
                dl,
                start_date=d_dec,
                end_date=d_dec,
                symbols=[sym_valid, sym_nonascii, sym_badck],
                workers=2,
                now_fn=lambda: now_utc,
            )
            assert res_dec["checksum_errors"] == 1

            async with pool.acquire() as conn:
                valid_nov_rows = await conn.fetch(
                    "SELECT time, close, trades FROM public.bn_spot_kline_1m "
                    "WHERE symbol = $1 AND time >= $2 AND time < $3 ORDER BY time",
                    sym_valid,
                    datetime(2026, 11, 20, 0, 0, tzinfo=UTC),
                    datetime(2026, 11, 21, 0, 0, tzinfo=UTC),
                )
                lit_nov_rows = await conn.fetch(
                    "SELECT time FROM public.bn_spot_kline_1m "
                    "WHERE symbol = $1 ORDER BY time",
                    sym_lit,
                )
                na_dec_rows = await conn.fetch(
                    "SELECT time, spot_symbol FROM public.bn_spot_kline_1m "
                    "WHERE symbol = $1 ORDER BY time",
                    sym_nonascii,
                )
                badck_cnt = await conn.fetchval(
                    "SELECT count(*) FROM public.bn_spot_kline_1m WHERE symbol = $1",
                    sym_badck,
                )

            # sym_valid: 00:00 dropped (pre-listing), 00:01/00:03/00:04 inserted,
            # 00:02 live sentinel NOT overwritten!
            assert [r["time"] for r in valid_nov_rows] == nov_mins[1:]
            sentinel_row = next(r for r in valid_nov_rows if r["time"] == sentinel_ts)
            assert sentinel_row["close"] == sentinel_close
            assert sentinel_row["trades"] == 77

            # sym_lit: 00:00, 00:01, 00:02 only (00:03 & 00:04 post-delist dropped!)
            assert [r["time"] for r in lit_nov_rows] == nov_mins[:3]

            # sym_nonascii: 3 rows inserted with raw non-ASCII spot_symbol
            assert len(na_dec_rows) == 3
            assert all(r["spot_symbol"] == spot_nonascii for r in na_dec_rows)

            # sym_badck: 0 rows written on checksum mismatch
            assert int(badck_cnt) == 0

            # 3) Coverage report on 2026-11-20 & 2026-12-20
            cov = await spot_coverage_report(
                pool, d_nov, d_nov, symbols=[sym_valid, sym_lit]
            )
            assert cov["out_of_bounds_rows"] == 0
            assert len(cov["days"]) == 1
            day_cov = cov["days"][0]
            assert day_cov["valid_pairs_active"] == 1
            assert day_cov["delisted_pairs_active"] == 1
            assert day_cov["rows_valid"] == 4
            assert day_cov["expected_valid_1440"] == 1440
            assert day_cov["rows_total"] == 7  # 4 valid + 3 delisted
            assert day_cov["expected_total_causal"] == 1439 + 3

            # 4) Audit on 2026-12-20: exact match passes; >1e-6 diff & bad taker fail
            audit_ok = await audit_spot_day(
                pool,
                dl,
                d_dec,
                sample_size=10,
                seed=1,
                symbols=[sym_valid, sym_nonascii],
            )
            assert audit_ok["passed"] is True
            assert audit_ok["sample_checked"] == 2
            by_p = {r["perp_symbol"]: r for r in audit_ok["pairs"]}
            assert by_p[sym_valid]["minute_match_pct"] == 100.0
            assert by_p[sym_valid]["trade_mismatches"] == 0
            assert by_p[sym_valid]["taker_buy_gt_quote_volume_archive"] == 0
            assert by_p[sym_nonascii]["passed"] is True

            # Force close diff > 1e-6 -> audit fails cleanly
            async with pool.acquire() as conn:
                await conn.execute(
                    "UPDATE public.bn_spot_kline_1m SET close = close + 0.00001 "
                    "WHERE symbol = $1 AND time = $2",
                    sym_nonascii,
                    dec_mins[0],
                )
            audit_bad = await audit_spot_day(
                pool,
                dl,
                d_dec,
                sample_size=10,
                seed=1,
                symbols=[sym_valid, sym_nonascii],
            )
            bad_by_p = {r["perp_symbol"]: r for r in audit_bad["pairs"]}
            assert bad_by_p[sym_nonascii]["passed"] is False
            assert bad_by_p[sym_nonascii]["max_abs_diff"]["close"] == pytest.approx(
                1e-5, rel=1e-3
            )
            assert audit_bad["passed"] is False

            # Checksum mismatch in audit records passed=False without crashing
            audit_ck = await audit_spot_day(
                pool,
                dl,
                d_dec,
                sample_size=10,
                seed=1,
                symbols=[sym_badck],
            )
            assert audit_ck["passed"] is False
            assert "checksum" in audit_ck["pairs"][0]["error"].lower()

            # Archive taker_buy_quote_volume > quote_volume fails audit gate
            bad_taker_zip = _make_zip_bytes(
                "bt.csv",
                _spot_us_csv_lines(
                    dec_mins,
                    quote_vol=Decimal("100.0"),
                    taker_buy_qvol=Decimal("150.0"),
                ),
            )
            archive_map[
                spot_kline_archive_url(spot_valid, "2026-12-20", monthly=False)
            ] = (bad_taker_zip, hashlib.sha256(bad_taker_zip).hexdigest())
            audit_tb = await audit_spot_day(
                pool,
                dl,
                d_dec,
                sample_size=10,
                seed=1,
                symbols=[sym_valid],
            )
            assert audit_tb["passed"] is False
            assert audit_tb["total_taker_buy_gt_quote_volume_archive"] == 3
    finally:
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM public.bn_spot_kline_1m WHERE symbol = ANY($1::text[])",
                all_perp_syms,
            )
            await conn.execute(
                "DELETE FROM public.bn_spot_pairs WHERE perp_symbol = ANY($1::text[])",
                all_perp_syms,
            )
            await conn.execute(
                "DELETE FROM public.bn_symbols WHERE symbol = ANY($1::text[])",
                all_perp_syms,
            )
        await pool.close()
