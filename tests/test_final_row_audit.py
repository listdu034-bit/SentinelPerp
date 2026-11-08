"""Comparison semantics independent of the database."""

from datetime import datetime, timedelta, timezone

import pytest

from backend.features.audit import ABS_TOL, audit_window, differences
from backend.features.models import MarketFeature1Min


def row():
    return MarketFeature1Min(
        symbol="BTC-USDT-SWAP",
        time=datetime(2026, 11, 8, tzinfo=timezone.utc),
        coverage=0,
        quality=0,
        source_flags=0,
        age_seconds=600,
    ).model_dump()


@pytest.mark.parametrize(
    "column,left,right",
    [
        ("basis_status", "MISSING", "VALID"),
        ("book_status", "VALID", "STALE"),
        ("basis_mark_index_bps", 0.0, None),
        ("basis_mark_index_bps", 0.0, ABS_TOL / 2),
        ("account_ls_status", None, "MISSING"),
    ],
)
def test_exact_semantic_changes(column, left, right):
    a, b = row(), row()
    a[column], b[column] = left, right
    assert set(differences(a, b)) == {column}


def test_float_tolerance_and_only_counter_ignored():
    a, b = row(), row()
    a["price_close"], b["price_close"] = 100, 100.00000001
    a["revision_count"], b["revision_count"] = 1, 99
    assert differences(a, b) == {}
    b["price_close"] = 100.001
    assert set(differences(a, b)) == {"price_close"}


def test_window_defaults_clamp_and_history_dependencies():
    now = datetime(2026, 11, 8, 23, tzinfo=timezone.utc)
    start, end = audit_window(None, None, now)
    assert end == now - timedelta(minutes=30)
    assert end - start == timedelta(hours=24)
    start, _ = audit_window(now - timedelta(days=30), None, now)
    assert start >= now - timedelta(days=7, hours=-1)
    assert start - timedelta(hours=9) >= now - timedelta(days=7)
    assert start.replace(hour=0, minute=0) >= now - timedelta(days=7)


def test_python_sample_is_seeded_stratified_and_bounded():
    from backend.features.audit import KEY_QUERY, sample_keys

    start = datetime(2026, 11, 8, tzinfo=timezone.utc)
    args = (
        ["BTC-USDT-SWAP", "ETH-USDT-SWAP"],
        start,
        start + timedelta(hours=2),
        123,
        8,
    )
    first, second = list(sample_keys(*args)), list(sample_keys(*args))
    assert first == second and len(first) == 8
    assert len({(r["symbol"], r["time"].hour) for r in first[:4]}) == 4
    assert len({(r["symbol"], r["time"]) for r in first}) == 8
    assert "WHERE time=$1 AND symbol=$2" in KEY_QUERY
    assert all(word not in KEY_QUERY for word in ("row_number", "md5", "GROUP BY"))
