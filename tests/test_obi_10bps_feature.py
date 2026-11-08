"""Seven ordered band statuses and Decimal-only USD arithmetic."""

from decimal import Decimal

import pytest
from pydantic import ValidationError
from test_source_status import MINUTE, complete_sources

from backend.features.calculator import book_band_features, calculate_features
from backend.features.models import MarketFeature1Min

FIELDS = {"bid_depth_10bps_usd", "ask_depth_10bps_usd", "obi_10bps", "obi_10bps_status"}


def band(**updates):
    return dict(
        depth_source="books:400",
        mid=Decimal(100),
        bid_qty_px_10bps=Decimal(100),
        ask_qty_px_10bps=Decimal(200),
        **updates,
    )


@pytest.mark.parametrize(
    "status,book,source",
    [
        ("MISSING", None, "MISSING"),
        ("STALE", {}, "STALE"),
        ("NO_BAND", {}, "VALID"),
        ("INVALID", {"depth_source": "books:400", "mid": None}, "VALID"),
        (
            "UNCOVERED",
            {
                "depth_source": "books:400",
                "mid": 100,
                "bid_qty_px_10bps": None,
                "ask_qty_px_10bps": 1,
            },
            "VALID",
        ),
        (
            "ZERO",
            {
                "depth_source": "books:400",
                "mid": 100,
                "bid_qty_px_10bps": 0,
                "ask_qty_px_10bps": 0,
            },
            "VALID",
        ),
        ("VALID", band(), "VALID"),
    ],
)
def test_status_order(status, book, source):
    result = book_band_features(book, source, Decimal(".01"))
    assert result["obi_10bps_status"] == status
    if status not in ("ZERO", "VALID"):
        assert all(result[k] is None for k in FIELDS - {"obi_10bps_status"})
    if status == "ZERO":
        assert result["bid_depth_10bps_usd"] == result["ask_depth_10bps_usd"] == 0
        assert result["obi_10bps"] is None


@pytest.mark.parametrize("bid,ask,want", [(0, 2, -1), (2, 0, 1)])
def test_one_side_zero_is_valid(bid, ask, want):
    row = band()
    row.update(bid_qty_px_10bps=bid, ask_qty_px_10bps=ask)
    result = book_band_features(row, "VALID", Decimal(".25"))
    assert result["obi_10bps_status"] == "VALID"
    assert result["obi_10bps"] == want


def test_exact_usd_and_exhaustion():
    row = band()
    row.update(
        bid_qty_px_10bps=Decimal("123.45"),
        ask_qty_px_10bps=Decimal("67.89"),
        bid_exhausted=True,
        ask_exhausted=True,
        bid_covered_bps=None,
        ask_covered_bps=None,
    )
    result = book_band_features(row, "VALID", Decimal(".2"))
    assert result["bid_depth_10bps_usd"] == 24.69
    assert result["ask_depth_10bps_usd"] == 13.578
    assert result["obi_10bps_status"] == "VALID"
    assert result["obi_10bps"] == float(
        (Decimal("24.69") - Decimal("13.578")) / Decimal("38.268")
    )


def test_decimal_ratio_precedes_float_conversion():
    row = band()
    row.update(
        bid_qty_px_10bps=Decimal("10000000000000001"),
        ask_qty_px_10bps=Decimal("10000000000000000"),
    )
    result = book_band_features(row, "VALID", Decimal(".1"))
    assert float(row["bid_qty_px_10bps"]) == float(row["ask_qty_px_10bps"])
    assert result["obi_10bps"] == float(Decimal(1) / Decimal("20000000000000001"))
    assert result["obi_10bps"] > 0


def test_band_does_not_change_old_fields_even_when_stale():
    sources = complete_sources()
    baseline = calculate_features("BTC-USDT-SWAP", MINUTE, sources, Decimal(".1"))
    sources["book"].update(band())
    new = calculate_features("BTC-USDT-SWAP", MINUTE, sources, Decimal(".1"))
    assert new.model_dump(exclude=FIELDS) == baseline.model_dump(exclude=FIELDS)
    from datetime import timedelta

    sources["book"]["book_timestamp"] -= timedelta(seconds=60)
    stale = calculate_features("BTC-USDT-SWAP", MINUTE, sources, Decimal(".1"))
    assert stale.book_status == stale.obi_10bps_status == "STALE"
    assert stale.obi == baseline.obi and stale.bid_depth_10 == baseline.bid_depth_10
    assert (
        stale.obi_10bps
        is stale.bid_depth_10bps_usd
        is stale.ask_depth_10bps_usd
        is None
    )


@pytest.mark.parametrize(
    "updates",
    [dict(obi_10bps_status="UNKNOWN"), dict(obi_10bps=-1.01), dict(obi_10bps=1.01)],
)
def test_model_boundaries(updates):
    feature = calculate_features(
        "BTC-USDT-SWAP", MINUTE, dict(candles=[]), 1
    ).model_dump()
    with pytest.raises(ValidationError):
        MarketFeature1Min.model_validate(dict(feature, **updates))
    for key in FIELDS:
        feature.pop(key)
    assert MarketFeature1Min.model_validate(feature).obi_10bps_status is None
