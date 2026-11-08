"""Same-minute event-time basis, independent quality and bounded late commits."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from backend.features.calculator import calculate_features
from backend.features.invalidation import invalidate_basis
from backend.features.models import MarketFeature1Min
from backend.storage.models import MarkIndexCandle

M = datetime(2026, 11, 8, 1, tzinfo=timezone.utc)
FIELDS = {"mark_close", "index_close", "basis_mark_index_bps", "basis_status"}


def feature(basis):
    return calculate_features("BTC-USDT-SWAP", M, dict(candles=[], basis=basis), 1)


@pytest.mark.parametrize(
    "mark,index,want",
    [(101, 100, 100), (99, 100, -100), (100, 100, 0), (10000, 1, 99990000)],
)
def test_valid_includes_zero_and_unbounded_signal(mark, index, want):
    r = feature(
        dict(
            mark=dict(close=mark, revised=False), index=dict(close=index, revised=False)
        )
    )
    assert r.basis_status == "VALID" and r.basis_mark_index_bps == want
    assert r.mark_close == mark and r.index_close == index
    assert r.model_dump(exclude=FIELDS) == feature({}).model_dump(exclude=FIELDS)
    if want == 0:
        assert '"basis_mark_index_bps":0.0' in r.model_dump_json()


@pytest.mark.parametrize(
    "basis,mark,index",
    [
        ({}, None, None),
        ({"mark": dict(close=100, revised=True)}, 100, None),
        ({"index": dict(close=99, revised=False)}, None, 99),
    ],
)
def test_missing_keeps_available_close(basis, mark, index):
    r = feature(basis)
    assert r.basis_status == "MISSING" and r.basis_mark_index_bps is None
    assert (r.mark_close, r.index_close) == (mark, index)


@pytest.mark.parametrize("source", ["mark", "index"])
def test_either_revision_invalidates_basis(source):
    r = feature({k: dict(close=100, revised=k == source) for k in ["mark", "index"]})
    assert r.basis_status == "INVALID" and r.basis_mark_index_bps is None
    assert r.mark_close == r.index_close == 100


def test_literal_status_and_old_row_defaults():
    r = feature({}).model_dump(exclude=FIELDS)
    assert MarketFeature1Min(**r).basis_status is None
    with pytest.raises(ValidationError):
        MarketFeature1Min(**r, basis_status="STALE")


async def test_late_guard_uses_commit_clock_not_receipt(monkeypatch):
    from backend.features import invalidation

    row = MarkIndexCandle(
        time=M,
        symbol="BTC-USDT-SWAP",
        source="mark",
        open=1,
        high=1,
        low=1,
        close=1,
        receipt_timestamp=M,
    )
    db = SimpleNamespace(execute=AsyncMock())
    clock = [M + timedelta(minutes=6)]  # C+5m exactly: not late
    monkeypatch.setattr(
        invalidation, "datetime", SimpleNamespace(now=lambda tz: clock[0])
    )
    await invalidate_basis(db, [row])
    db.execute.assert_not_awaited()
    clock[0] += timedelta(microseconds=1)
    await invalidate_basis(db, [row])
    assert db.execute.await_count == 1
    assert "f.basis_status='MISSING'" in db.execute.call_args.args[0]
    assert db.execute.call_args.args[1:] == ([M], ["BTC-USDT-SWAP"])
