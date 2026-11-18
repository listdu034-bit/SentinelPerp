"""Recent integrity checks and failure isolation on the API scheduler."""

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from backend.config.settings import Settings
from backend.features.integrity import CHECKS, SCOPE_TABLES, IntegrityChecks


async def test_integrity_good_is_silent_and_one_query_error_is_isolated():
    context = AsyncMock()
    db = SimpleNamespace(
        fetch=AsyncMock(return_value=[]),
        fetchrow=AsyncMock(return_value={"count": 0, "symbols": []}),
        execute=AsyncMock(),
    )
    context.__aenter__.return_value = db
    checks = IntegrityChecks(
        SimpleNamespace(acquire=lambda: context), Settings(_env_file=None)
    )
    result = await checks.run({"BTC-USDT-SWAP"})
    assert not result["failures"] and not result["errors"]
    assert db.fetchrow.await_count == len(CHECKS)
    db.execute.assert_not_awaited()
    db.fetchrow.reset_mock()
    db.fetchrow.side_effect = [ValueError("query failed")] + [
        {"count": 0, "symbols": []}
    ] * 7
    result = await checks.run({"BTC-USDT-SWAP"})
    assert list(result["errors"]) == ["duplicate_liquidations"]
    assert db.fetchrow.await_count == len(CHECKS)
    assert db.execute.call_args.args[3] == "integrity_duplicate_liquidations"


@pytest.mark.parametrize("band", [15, 30, 240])
async def test_aged_trade_gap_reports_the_actual_checked_window(band):
    context = AsyncMock()
    values = [{"count": 0, "symbols": []} for _ in CHECKS]
    values[list(CHECKS).index("trade_gap_unrepaired")] = {
        "count": 1,
        "symbols": ["BTC-USDT-SWAP"],
    }
    db = SimpleNamespace(
        fetch=AsyncMock(return_value=[]),
        fetchrow=AsyncMock(side_effect=values),
        execute=AsyncMock(),
    )
    context.__aenter__.return_value = db
    floor = datetime(2026, 11, 4, tzinfo=timezone.utc)
    floors = SimpleNamespace(load=AsyncMock(return_value={"BTC-USDT-SWAP": floor}))
    checks = IntegrityChecks(
        SimpleNamespace(acquire=lambda: context),
        Settings(_env_file=None, integrity_trade_gap_band_minutes=band),
        floors=floors,
    )
    now = datetime(2026, 11, 5, 12, 7, 39, tzinfo=timezone.utc)
    await checks.run({"BTC-USDT-SWAP"}, now=now)
    details = json.loads(db.execute.call_args.args[4])
    minute = now.replace(second=0, microsecond=0)
    repair_start = minute - timedelta(hours=2, minutes=2)
    expected_start = repair_start - timedelta(minutes=band)
    assert details["end"] == repair_start.isoformat()
    assert details["start"] == expected_start.isoformat()
    gap = next(
        call.args
        for call in db.fetchrow.call_args_list
        if "coalesce(t.volume,0)<c.volume" in call.args[0]
    )
    assert gap[1:3] == (expected_start, repair_start)
    assert gap[5] == repair_start and gap[7] == [floor]
    assert "unnest($3::text[],$7::timestamptz[])" in gap[0]
    assert "c.time < $5" in gap[0]
    over = next(
        call.args
        for call in db.fetchrow.call_args_list
        if "t.volume>c.volume" in call.args[0]
    )
    assert over[1:3] == (
        minute - timedelta(hours=2, minutes=2),
        minute - timedelta(minutes=2),
    )


async def test_failed_floor_lookup_does_not_cancel_unrelated_checks():
    context = AsyncMock()
    db = SimpleNamespace(
        fetch=AsyncMock(side_effect=[ValueError("floor unavailable"), []]),
        fetchrow=AsyncMock(return_value={"count": 0, "symbols": []}),
        execute=AsyncMock(),
    )
    context.__aenter__.return_value = db
    checks = IntegrityChecks(
        SimpleNamespace(acquire=lambda: context), Settings(_env_file=None)
    )
    result = await checks.run({"BTC-USDT-SWAP"})
    assert set(result["errors"]) == {"trade_gap_unrepaired"}
    assert db.fetchrow.await_count == len(CHECKS) - 1


def test_scope_branches_fence_distinct_before_any_and_keep_every_source():
    branches = CHECKS["outside_crypto_scope"].split(" UNION ALL ")
    assert len(branches) == len(SCOPE_TABLES)
    assert "liquidations" in SCOPE_TABLES
    for table, branch in zip(SCOPE_TABLES, branches):
        assert branch == (
            "SELECT symbol FROM ("
            f"SELECT DISTINCT symbol FROM {table} "
            "WHERE time >= $1 AND time < $2 OFFSET 0"
            ") d WHERE NOT (symbol=ANY($3::text[]))"
        )
        assert branch.index("OFFSET 0)") < branch.index("ANY(")


@pytest.mark.parametrize("band", [14, 241])
def test_trade_gap_band_setting_rejects_out_of_range_values(band):
    with pytest.raises(ValidationError):
        Settings(_env_file=None, integrity_trade_gap_band_minutes=band)


def test_trade_gap_band_default_is_thirty_minutes():
    assert Settings(_env_file=None).integrity_trade_gap_band_minutes == 30
