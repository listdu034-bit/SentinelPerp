"""Recent integrity checks and failure isolation on the API scheduler."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

from backend.config.settings import Settings
from backend.features.integrity import CHECKS, IntegrityChecks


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


async def test_aged_trade_gap_reports_the_actual_checked_window():
    import json
    from datetime import datetime, timedelta, timezone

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
    checks = IntegrityChecks(
        SimpleNamespace(acquire=lambda: context), Settings(_env_file=None)
    )
    now = datetime(2026, 11, 5, 12, tzinfo=timezone.utc)
    await checks.run({"BTC-USDT-SWAP"}, now=now)
    details = json.loads(db.execute.call_args.args[4])
    assert details["end"] == (now - timedelta(hours=2, minutes=2)).isoformat()
    assert details["start"] == (now - timedelta(hours=4, minutes=2)).isoformat()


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
