"""Decimal band boundaries and offline adaptive endpoint scheduling."""

import json
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, urlsplit

import pytest
from test_book_rest import BTC, CLOSE, ETH, FakeClock, book

from backend.collector.book_depth import book_band_depth
from backend.collector.book_rest import BookPacer, BookRestSampler
from backend.collector.rest import RestClient
from backend.config.settings import Settings


def test_hand_calculated_inclusive_edges():
    row = {
        "bids": [
            ["99.99", "2"],
            ["99.95", "4"],
            ["99.90", "5"],
            ["99.75", "7"],
            ["99.70", "11"],
        ],
        "asks": [
            ["100.01", "3"],
            ["100.05", "6"],
            ["100.10", "8"],
            ["100.25", "9"],
            ["100.30", "13"],
        ],
    }
    result = book_band_depth(row, 5)
    assert result.required_10 == 3
    assert result.values["mid"] == 100
    assert result.values["bid_covered_bps"] == result.values["ask_covered_bps"] == 30
    for b, bid, ask in [
        (5, "599.78", "900.33"),
        (10, "1099.28", "1701.13"),
        (25, "1797.53", "2603.38"),
    ]:
        assert result.values[f"bid_qty_px_{b}bps"] == Decimal(bid)
        assert result.values[f"ask_qty_px_{b}bps"] == Decimal(ask)


def test_exhausted_zero_uncovered_and_historical_null():
    row = book()
    thin = book_band_depth(row, 400).values
    assert thin["mid"] == 100
    assert thin["bid_exhausted"] and thin["bid_covered_bps"] is None
    assert thin["bid_qty_px_10bps"] == thin["ask_qty_px_10bps"] == 0
    narrow = book(bids=[["99.99", "2"]], asks=[["100.01", "3"]])
    incomplete = book_band_depth(narrow, 1).values
    assert not incomplete["bid_exhausted"]
    assert incomplete["bid_covered_bps"] == 1
    assert incomplete["bid_qty_px_5bps"] is None
    all_returned = book_band_depth(narrow, 400).values
    assert all_returned["bid_qty_px_25bps"] == Decimal("199.98")


@pytest.mark.parametrize(
    "row",
    [
        book(bids=[]),
        book(asks=[]),
        book(asks=[["98", "1"]]),
        book(bids=[["NaN", "1"]]),
        book(bids=[["99", "1"], ["100", "2"]]),
    ],
)
def test_invalid_books_are_missing(row):
    assert book_band_depth(row, 400) is None


def dense():
    return book(
        bids=[
            [str(Decimal("99.999") - Decimal(".00001") * i), "1"] for i in range(400)
        ],
        asks=[
            [str(Decimal("100.001") + Decimal(".00001") * i), "1"] for i in range(400)
        ],
    )


async def test_adaptive_next_minute_and_return_without_uncovered_probe():
    cheap = SimpleNamespace(get=AsyncMock(return_value=[dense()]), pacer=BookPacer())
    full = SimpleNamespace(get=AsyncMock(return_value=[dense()]), pacer=BookPacer(1.1))
    full.pacer.reserve = AsyncMock()
    o = BookRestSampler(cheap, lambda: {BTC}, AsyncMock(), full_rest=full)
    with patch("backend.collector.book_rest.time", return_value=CLOSE - 1):
        await o.sweep(CLOSE)
    assert cheap.get.await_count == 1 and full.get.await_count == 0
    assert o.status()["not_covered_10bps"] == [BTC]
    assert o.full_choices[BTC]["size"] == 1000
    with patch("backend.collector.book_rest.time", return_value=CLOSE + 59):
        await o.sweep(CLOSE + 60)
    assert full.get.await_count == 1 and cheap.get.await_count == 1
    assert "sz=1000" in full.get.call_args.args[0]
    assert BTC in o.full_choices  # Full still needs >400 levels with margin.
    full.get.return_value = [book()]
    with patch("backend.collector.book_rest.time", return_value=CLOSE + 3599):
        await o.sweep(CLOSE + 3600)
    assert cheap.get.await_count == 1 and full.get.await_count == 2
    assert BTC not in o.full_choices
    assert o.status()["not_covered_10bps"] == []
    cheap.get.return_value = [book()]
    with patch("backend.collector.book_rest.time", return_value=CLOSE + 3659):
        await o.sweep(CLOSE + 3660)
    assert cheap.get.await_count == 2 and full.get.await_count == 2
    assert o.status()["not_covered_10bps"] == []


async def test_full_pacer_early_schedule_and_preclose_guard():
    clock = FakeClock(CLOSE - 24)
    normal = RestClient("https://invalid.local", BookPacer())
    full = RestClient("https://invalid.local", BookPacer(1.1))
    starts = []

    async def read(address):
        starts.append(clock.now)
        await clock.sleep(0.8)
        return json.dumps(
            {"code": "0", "data": [book(ts=str(int((clock.now - 0.1) * 1000)))]}
        )

    full.http.read = read
    o = BookRestSampler(normal, lambda: {BTC, ETH}, AsyncMock(), full_rest=full)
    o.full_choices = {s: {"size": 1000} for s in (BTC, ETH)}
    try:
        await clock.run(o.sweep(CLOSE))
        assert len(starts) == 2 and starts[1] - starts[0] >= 1.099
        assert max(starts) < CLOSE - 3
        assert o.publish.await_count == 2
        assert o.status()["endpoint_requests"] == {"books-full": 2}
        assert o.status()["phase_seconds"]["full"] >= 1.8
        assert all(
            c.args[0].book_timestamp.timestamp() <= CLOSE
            for c in o.publish.call_args_list
        )
    finally:
        await normal.close()
        await full.close()


@pytest.mark.parametrize("use_full", [False, True])
async def test_postclose_rejected_both_endpoints(use_full):
    normal = SimpleNamespace(
        get=AsyncMock(return_value=[book(ts=str((CLOSE + 1) * 1000))]),
        pacer=BookPacer(),
    )
    full = SimpleNamespace(
        get=AsyncMock(return_value=[book(ts=str((CLOSE + 1) * 1000))]),
        pacer=BookPacer(1.1),
    )
    o = BookRestSampler(normal, lambda: {BTC}, AsyncMock(), full_rest=full)
    if use_full:
        o.full_choices[BTC] = {"size": 1000}
    clock = FakeClock(CLOSE - 6)
    await clock.run(o.sweep(CLOSE))
    o.publish.assert_not_awaited()
    assert o.status()["after_close"] >= 1


async def test_depth20_full_disabled_is_original_request_path():
    normal = SimpleNamespace(get=AsyncMock(return_value=[book()]), pacer=BookPacer())
    full = SimpleNamespace(get=AsyncMock(), pacer=BookPacer(1.1))
    o = BookRestSampler(
        normal,
        lambda: {BTC},
        AsyncMock(),
        full_rest=full,
        depth_sz=20,
        full_enabled=False,
    )
    o.full_choices[BTC] = {"size": 1000}
    with patch("backend.collector.book_rest.time", return_value=CLOSE - 1):
        await o.sweep(CLOSE)
    assert parse_qs(urlsplit(normal.get.call_args.args[0]).query)["sz"] == ["20"]
    full.get.assert_not_awaited()
    assert o.publish.call_args.args[0].depth_source == "books:20"
    assert Settings(_env_file=None).book_depth_sz == 400
    assert Settings(_env_file=None).book_full_enabled


async def test_bands_use_entire_response_while_raw_stays_top20():
    row = book(
        bids=[[str(Decimal("99.999") - Decimal(".001") * i), "1"] for i in range(30)],
        asks=[[str(Decimal("100.001") + Decimal(".001") * i), "1"] for i in range(30)],
    )
    rest = SimpleNamespace(get=AsyncMock(return_value=[row]), pacer=BookPacer())
    publish = AsyncMock()
    sampler = BookRestSampler(rest, lambda: {BTC}, publish)
    with patch("backend.collector.book_rest.time", return_value=CLOSE - 1):
        await sampler.sweep(CLOSE)
    event = publish.call_args.args[0]
    assert len(event.bids) == len(event.asks) == 20
    assert event.bid_qty_px_10bps == sum(Decimal(p) for p, q in row["bids"])
    assert event.ask_qty_px_10bps == sum(Decimal(p) for p, q in row["asks"])


@pytest.mark.parametrize(
    "row,reason",
    [
        (book(bids=[[str(99 - i), "1"] for i in range(21)]), "level_count"),
        (
            book(bids=[[str(99 - i), "1"] for i in range(20)] + [["NaN", "1"]]),
            "nonfinite",
        ),
        (
            book(bids=[[str(99 - i), "1"] for i in range(20)] + [["79", "0"]]),
            "nonpositive",
        ),
        (
            book(bids=[[str(99 - i), "1"] for i in range(20)] + [["80", "1"]]),
            "unordered",
        ),
        (book(bids=[[str(99 - i), "1"] for i in range(20)] + [["79"]]), "malformed"),
    ],
)
async def test_invalid_bands_preserve_raw_row_and_existing_features(row, reason):
    from test_source_status import complete_sources

    from backend.features.calculator import calculate_features
    from backend.storage.models import utc_timestamp

    rest = SimpleNamespace(get=AsyncMock(return_value=[row]), pacer=BookPacer())
    publish = AsyncMock()
    sampler = BookRestSampler(
        rest, lambda: {BTC}, publish, depth_sz=20 if reason == "level_count" else 400
    )
    with patch("backend.collector.book_rest.time", return_value=CLOSE - 1):
        await sampler.sweep(CLOSE)
    assert rest.get.await_count == publish.await_count == 1
    assert sampler.status()["band_invalid"] == {reason: 1}
    assert sampler.status()["failures"] == 0
    event = publish.call_args.args[0]
    assert event.mid is event.bid_exhausted is event.ask_exhausted is None
    assert all(
        v is None
        for k, v in event.model_dump().items()
        if "qty_px" in k or "covered_bps" in k
    )
    sources = complete_sources()
    minute = utc_timestamp(CLOSE - 60)
    raw = dict(
        time=event.time,
        book_timestamp=event.book_timestamp,
        bids=[v[:2] for v in row["bids"][:20]],
        asks=[v[:2] for v in row["asks"][:20]],
    )
    sources["book"] = raw
    # This collector regression compares the pre-OBI feature contract. The new
    # band status intentionally distinguishes an untagged raw fixture (NO_BAND)
    # from the tagged invalid-band event (INVALID).
    new_fields = {
        "bid_depth_10bps_usd",
        "ask_depth_10bps_usd",
        "obi_10bps",
        "obi_10bps_status",
    }
    before = calculate_features(BTC, minute, sources, 1).model_dump(exclude=new_fields)
    sources["book"] = event.model_dump()
    after = calculate_features(BTC, minute, sources, 1).model_dump(exclude=new_fields)
    assert before == after


def test_covered_bps_round_down_four_places():
    row = book(bids=[["99", "1"]], asks=[["102", "1"]])
    values = book_band_depth(row, 1).values
    assert values["bid_covered_bps"] == Decimal("149.2537")
    assert values["ask_covered_bps"] == Decimal("149.2537")
    assert values["bid_covered_bps"].as_tuple().exponent == -4


@pytest.mark.parametrize("use_full", [False, True])
@pytest.mark.parametrize(
    "row", [book(bids=[]), book(asks=[]), book(asks=[["98", "1"]])]
)
async def test_model_rejection_never_reaches_calculator(row, use_full):
    calculator = AsyncMock()
    publish = AsyncMock(side_effect=calculator)
    normal = SimpleNamespace(get=AsyncMock(return_value=[row]), pacer=BookPacer())
    full = SimpleNamespace(get=AsyncMock(return_value=[row]), pacer=BookPacer(1.1))
    full.pacer.reserve = AsyncMock()
    sampler = BookRestSampler(normal, lambda: {BTC}, publish, full_rest=full)
    if use_full:
        sampler.full_choices[BTC] = {"size": 1000}
    with patch("backend.collector.book_rest.time", return_value=CLOSE - 1):
        await sampler.sweep(CLOSE)
    endpoint = "books-full" if use_full else "books"
    assert sampler.status()["endpoint_requests"] == {endpoint: 2}
    assert sampler.status()["endpoint_failures"][endpoint] == {"validation": 2}
    assert sampler.status()["failures"] == 1
    assert sampler.status()["rows"] == 0
    assert sampler.status()["band_invalid"] == {}
    publish.assert_not_awaited()
    calculator.assert_not_awaited()
