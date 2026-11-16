"""Read-time depth base guards shared by rolling and SQL-backed cross sections."""

from datetime import timedelta

import pytest
from pydantic import ValidationError
from test_rolling_features import T, history, minute

from backend.config.settings import Settings
from backend.features.cross_section import cross_section
from backend.features.rolling import WINDOWS, rolling


@pytest.mark.parametrize("side", ["bid", "ask"])
@pytest.mark.parametrize(
    "base,end,status",
    [
        (999.99, 2000, "LOW_BASE"),
        (1000, 2000, "VALID"),
        (0, 2000, "ZERO_BASE"),
        (50000, 200, "VALID"),
    ],
)
def test_depth_base_boundary_per_side_and_thin_end(side, base, end, status):
    other = "ask" if side == "bid" else "bid"
    rows = history()
    rows[0][f"{side}_depth_10bps_usd"] = base
    rows[-1][f"{side}_depth_10bps_usd"] = end
    now = T + timedelta(hours=2)
    reference = rolling(rows, (15,), T, T, now)[0].model_dump()
    snapshot = cross_section([], [rows[0], rows[-1]], (15,), T, now)[0].model_dump()
    key = f"{side}_depth_10bps_change_pct_15m"
    for result in (reference, snapshot):
        assert result[key + "_status"] == status
        assert result[f"{other}_depth_10bps_change_pct_15m_status"] == "VALID"
        if status == "VALID":
            assert result[key] == pytest.approx((end / base - 1) * 100)
        else:
            assert result[key] is None
    assert snapshot[key] == reference[key]


@pytest.mark.parametrize(
    "changes,missing,status",
    [
        ({"book_status": "STALE"}, True, "ENDPOINT_MISSING"),
        ({"book_status": "STALE"}, False, "ENDPOINT_STALE"),
        ({"book_status": "INVALID"}, False, "ENDPOINT_INVALID"),
        ({"ask_depth_10bps_usd": None}, False, "ENDPOINT_INVALID"),
    ],
)
def test_source_precedence_before_low_base(changes, missing, status):
    rows = history()
    rows[0]["ask_depth_10bps_usd"] = 1
    rows[-1].update(changes)
    if missing:
        rows = rows[1:]
    now = T + timedelta(hours=2)
    key = "ask_depth_10bps_change_pct_15m"
    for result in (
        rolling(rows, (15,), T, T, now)[0],
        cross_section([], rows, (15,), T, now)[0],
    ):
        assert getattr(result, key + "_status") == status
        assert getattr(result, key) is None


def test_all_windows_use_configured_threshold_without_gating_price_or_oi():
    rows = [minute(0)]
    for w in WINDOWS:
        rows.append(minute(-w, bid_depth_10bps_usd=1200, price_close=1, oi=2))
    now = T + timedelta(hours=2)
    for threshold, status in ((1000, "VALID"), (1500, "LOW_BASE")):
        for result in (
            rolling(rows, WINDOWS, T, T, now, depth_change_min_base_usd=threshold)[0],
            cross_section(
                [], rows, WINDOWS, T, now, depth_change_min_base_usd=threshold
            )[0],
        ):
            for label in WINDOWS.values():
                key = f"bid_depth_10bps_change_pct_{label}"
                assert getattr(result, key + "_status") == status
                assert (getattr(result, key) is None) == (status == "LOW_BASE")
                assert getattr(result, f"price_change_pct_{label}_status") == "VALID"
                assert getattr(result, f"oi_change_pct_{label}_status") == "VALID"


def test_depth_setting_default_and_environment(monkeypatch):
    monkeypatch.delenv("DEPTH_CHANGE_MIN_BASE_USD", raising=False)
    assert Settings(_env_file=None).depth_change_min_base_usd == 1000
    monkeypatch.setenv("DEPTH_CHANGE_MIN_BASE_USD", "2500")
    assert Settings(_env_file=None).depth_change_min_base_usd == 2500


@pytest.mark.parametrize("value", [0, -1, float("nan"), float("inf")])
def test_depth_setting_rejects_nonpositive_or_nonfinite(value):
    with pytest.raises(ValidationError):
        Settings(_env_file=None, depth_change_min_base_usd=value)


def test_low_base_is_only_in_depth_response_statuses():
    from backend.features.cross_section import CrossSectionFeature
    from backend.features.rolling import RollingFeature

    for model in (RollingFeature, CrossSectionFeature):
        properties = model.model_json_schema()["properties"]
        for name, schema in properties.items():
            if name.endswith("_status") and "change_pct" in name:
                choices = next(p["enum"] for p in schema["anyOf"] if "enum" in p)
                assert ("LOW_BASE" in choices) == name.startswith(
                    ("bid_depth_10bps_", "ask_depth_10bps_")
                )
