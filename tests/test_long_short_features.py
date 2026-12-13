"""Five-minute account sources never change minute-source quality or formulas."""

from datetime import datetime, timedelta, timezone

import pytest

from backend.features.calculator import calculate_features
from backend.features.models import MarketFeature1Min

M = datetime(2026, 11, 7, 10, tzinfo=timezone.utc)
C = M + timedelta(minutes=1)
FIELDS = {
    "account_ls_ratio",
    "top_account_ls_ratio",
    "account_ls_status",
    "top_account_ls_status",
    "account_ls_time",
    "top_account_ls_time",
    "top_position_ls_ratio",
    "top_position_ls_status",
    "top_position_ls_time",
}


def sources():
    return dict(
        candles=[dict(time=M, open=100, high=101, low=99, close=100, volume=10)],
        trades=dict(
            time=M, trade_count=2, quantity=10, buy_notional=600, sell_notional=400
        ),
        cvd=100,
        oi=dict(time=C - timedelta(seconds=10), open_interest=5),
        funding=dict(time=C - timedelta(seconds=50), funding_rate=0.001),
        book=dict(
            time=C - timedelta(microseconds=1),
            book_timestamp=C - timedelta(seconds=24),
            bids=[[99, 1]],
            asks=[[101, 1]],
        ),
    )


@pytest.mark.parametrize(
    "metric,prefix",
    [
        ("all_accounts", "account_ls"),
        ("top_accounts", "top_account_ls"),
        ("top_positions", "top_position_ls"),
    ],
)
@pytest.mark.parametrize("age,status", [(600, "VALID"), (601, "STALE")])
def test_freshness_boundaries_and_independent_metrics(metric, prefix, age, status):
    data = sources()
    base = calculate_features("BTC-USDT-SWAP", M, data, 1)
    stamp = C - timedelta(seconds=age)
    data["long_short"] = {metric: dict(time=stamp, ratio="1.25")}
    result = calculate_features("BTC-USDT-SWAP", M, data, 1)
    assert getattr(result, prefix + "_status") == status
    assert getattr(result, prefix + "_time") == stamp
    assert getattr(result, prefix + "_ratio") == (1.25 if status == "VALID" else None)
    other = "top_account_ls" if prefix == "account_ls" else "account_ls"
    assert getattr(result, other + "_status") == "MISSING"
    assert getattr(result, other + "_ratio") is getattr(result, other + "_time") is None
    assert result.model_dump(exclude=FIELDS) == base.model_dump(exclude=FIELDS)


def test_missing_and_old_schema_api_defaults():
    result = calculate_features("BTC-USDT-SWAP", M, sources(), 1)
    assert result.account_ls_status == result.top_account_ls_status == "MISSING"
    assert result.account_ls_time is result.top_account_ls_time is None
    assert result.top_position_ls_status == "MISSING"
    assert result.top_position_ls_ratio is result.top_position_ls_time is None
    old = result.model_dump(exclude=FIELDS)
    historical = MarketFeature1Min(**old)
    assert all(getattr(historical, f) is None for f in FIELDS)


def test_position_ratio_is_not_collected_in_candles_only_mode():
    data = sources()
    data["candles_only"] = True
    data["long_short"] = {"top_positions": dict(time=M, ratio="1.25")}
    result = calculate_features("BTC-USDT-SWAP", M, data, 1)
    assert result.top_position_ls_status == "NOT_COLLECTED"
    assert result.top_position_ls_ratio is result.top_position_ls_time is None


def test_delayed_observation_invalidation_range_and_normal_noop():
    from backend.features.invalidation import affected_range
    from backend.storage.models import LongShortRatio

    now = M + timedelta(minutes=12, seconds=45)
    slot = M + timedelta(minutes=5)
    row = LongShortRatio(
        time=slot,
        symbol="BTC-USDT-SWAP",
        metric="all_accounts",
        ratio=1,
        receipt_timestamp=now - timedelta(minutes=6),
    )
    assert affected_range(row, now) == (
        M + timedelta(minutes=6),
        M + timedelta(minutes=11),
    )
    assert (
        affected_range(
            row.model_copy(update={"receipt_timestamp": now - timedelta(minutes=2)}),
            now,
        )
        is None
    )
    assert (
        affected_range(
            row.model_copy(update={"receipt_timestamp": now - timedelta(minutes=5)}),
            now,
        )
        is None
    )
    assert (
        affected_range(row.model_copy(update={"time": M - timedelta(hours=1)}), now)
        is None
    )


async def test_delayed_observations_coalesce_and_normal_batch_has_no_statement(
    monkeypatch,
):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from backend.features.invalidation import invalidate
    from backend.storage.models import LongShortRatio

    # Relative wall time ensures this exercises the same post-INSERT clock path.
    now = datetime.now(timezone.utc)
    from backend.features import invalidation

    monkeypatch.setattr(invalidation, "datetime", SimpleNamespace(now=lambda tz: now))
    slot = now.replace(second=0, microsecond=0) - timedelta(minutes=10)
    receipts = [now - timedelta(minutes=8), now - timedelta(minutes=6)]
    rows = [
        LongShortRatio(
            time=slot,
            symbol="BTC-USDT-SWAP",
            metric=metric,
            ratio=1,
            receipt_timestamp=receipt,
        )
        for metric, receipt in zip(["all_accounts", "top_accounts"], receipts)
    ]
    db = SimpleNamespace(execute=AsyncMock())
    await invalidate(db, rows)
    assert db.execute.await_count == 1
    sql, symbols, starts, ends = db.execute.call_args.args
    assert "JOIN market_features_1m" in sql and "GROUP BY r.symbol" in sql
    assert symbols == ["BTC-USDT-SWAP"]
    assert starts == [receipts[0].replace(second=0, microsecond=0)]
    assert ends == [now.replace(second=0, microsecond=0) - timedelta(minutes=1)]
    db.execute.reset_mock()
    await invalidate(
        db,
        [rows[0].model_copy(update={"receipt_timestamp": now - timedelta(minutes=2)})],
    )
    db.execute.assert_not_awaited()
