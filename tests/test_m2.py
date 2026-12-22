"""Deterministic M2 feature tests; no billable model calls or production services."""

from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from backend.api.auth import current_user
from backend.api.dependencies import get_db
from backend.api.main import create_app
from backend.config.settings import Settings
from backend.features.calculator import calculate_features
from backend.features.runtime import M2Runtime

NOW = datetime(2026, 10, 30, 12, 30, tzinfo=timezone.utc)
SYMBOL = "BTC-USDT-SWAP"


def sources():
    return dict(
        candles=[
            dict(
                time=NOW - timedelta(minutes=i),
                open=100,
                high=110,
                low=90,
                close=105 - i,
                volume=20,
            )
            for i in (2, 1, 0)
        ],
        trades=dict(
            time=NOW + timedelta(seconds=59),
            trade_count=5,
            quantity=20,
            buy_notional=300,
            sell_notional=100,
        ),
        cvd=1000,
        oi=dict(time=NOW + timedelta(seconds=59), open_interest=50),
        previous_oi=dict(open_interest=40),
        funding=dict(time=NOW + timedelta(seconds=59), funding_rate=0.001),
        previous_funding=dict(funding_rate=0.0008),
        book=dict(
            time=NOW + timedelta(seconds=59), bids="[[99, 3]]", asks="[[101, 1]]"
        ),
        liquidations=dict(
            time=NOW + timedelta(seconds=59),
            liq_count=2,
            long_notional=100,
            short_notional=200,
        ),
    )


def feature():
    return calculate_features(SYMBOL, NOW, sources(), 0.01)


def test_seven_categories_contract_units_and_quality():
    result = feature()
    assert result.price_change_pct == pytest.approx(5)
    assert result.amplitude_pct == 20
    assert result.volatility > 0
    assert result.volume_usd == 4 and result.delta_usd == 2
    assert result.cvd == 10 and result.buy_sell_ratio == 3
    assert result.avg_trade_size_usd == 0.8
    assert result.oi_usd == 52.5 and result.oi_delta == 10
    assert result.oi_change_pct == 25 and result.oi_volume_ratio == 2.5
    assert result.funding_trend == pytest.approx(0.0002)
    assert result.obi == pytest.approx((2.97 - 1.01) / (2.97 + 1.01))
    assert result.spread_bps == 200
    assert result.long_liq_usd == 1 and result.short_liq_usd == 2
    assert result.liquidation_intensity == 0.75
    assert result.liquidation_long_short_ratio == 0.5
    assert result.source_flags == 63 and result.coverage == 1
    assert result.quality > 0.9
    assert not result.is_final


def test_missing_stale_zero_and_candle_gap():
    data = sources()
    data["candles"].pop(1)
    data["trades"]["sell_notional"] = 0
    data["previous_oi"]["open_interest"] = 0
    data["funding"]["time"] = NOW - timedelta(hours=8)
    result = calculate_features(SYMBOL, NOW, data, 0.01)
    assert result.volatility is None and result.buy_sell_ratio is None
    assert result.oi_change_pct is None and result.quality < 0.9
    result = calculate_features(SYMBOL, NOW, dict(candles=[]), 0.01)
    assert result.coverage == 0 and result.price_close is None
    assert result.liq_count is None and result.cvd is None
    with pytest.raises(ValueError):
        calculate_features(SYMBOL, NOW, sources(), 0)


def pool():
    return SimpleNamespace(
        fetch=AsyncMock(return_value=[feature().model_dump()]),
        execute=AsyncMock(),
        fetchval=AsyncMock(return_value=uuid4()),
    )


class Connection:
    def __init__(self):
        self.fetchrow = AsyncMock(return_value={"id": uuid4()})
        self.execute = AsyncMock()
        self.fetchval = AsyncMock(return_value=True)

    @asynccontextmanager
    async def transaction(self, **kwargs):
        yield


class Pool:
    def __init__(self, db):
        self.db = db

    @asynccontextmanager
    async def acquire(self):
        yield self.db


async def test_scheduler_job_registration_and_shutdown():
    runtime = M2Runtime(
        Pool(Connection()),
        None,
        Settings(_env_file=None),
    )
    runtime.start()
    jobs = {job.id: job for job in runtime.scheduler.get_jobs()}
    expected = {
        "features",
        "integrity",
        "pipeline_hours",
        "hourly",
        "cycle_analysis",
        "cycle_watch",
        "cycle_library",
        "case_anchors",
    }
    assert set(jobs) == expected
    source = (
        Path(__file__).parents[1].joinpath("backend/features/runtime.py").read_text()
    )
    assert "420211" in source
    assert "opportunity_tick" not in source
    assert jobs["features"].max_instances == 1
    assert "*/1" in str(jobs["features"].trigger)
    assert "second='10'" in str(jobs["features"].trigger)
    assert jobs["integrity"].max_instances == 1
    assert "*/15" in str(jobs["integrity"].trigger)
    for retired in (
        "movers",
        "mover_cases",
        "opportunity_score",
        "consensus_daily",
        "consensus_backtest",
        "coin_picks",
        "top_warning",
        "top_watch",
        "pick_slots",
        "phase_hourly",
    ):
        assert retired not in jobs
    assert "second='52'" in str(jobs["cycle_watch"].trigger)
    assert "minute='16'" in str(jobs["cycle_library"].trigger)
    assert "minute='18'" in str(jobs["case_anchors"].trigger)
    assert "second='0'" in str(jobs["case_anchors"].trigger)
    assert '"case_anchors": CASE_ANCHORS_LOCK' in source
    hourly = jobs["hourly"]
    assert hourly.max_instances == 1 and hourly.coalesce
    assert hourly.misfire_grace_time == 30
    assert "minute='12'" in str(hourly.trigger)
    assert "second='10'" in str(hourly.trigger)
    assert "*/12" not in str(hourly.trigger)
    warm = jobs["pipeline_hours"]
    assert warm.max_instances == 1 and warm.coalesce
    assert warm.misfire_grace_time == 30
    assert "*/5" in str(warm.trigger) and "second='40'" in str(warm.trigger)
    assert warm.next_run_time.second == 40
    assert 0 < (warm.next_run_time - datetime.now(timezone.utc)).total_seconds() <= 60
    await runtime.close()


@pytest.fixture
def api():
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)
    app = create_app(
        Settings(_env_file=None, m2_scheduler_enabled=False, api_docs_enabled=True)
    )
    app.dependency_overrides[current_user] = lambda: {"sub": "operator"}
    db = pool()
    db.fetchrow = AsyncMock(return_value=None)
    runtime = SimpleNamespace()

    async def database():
        yield db

    app.dependency_overrides[get_db] = database
    yield TestClient(app), db, runtime
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


def test_features_api_and_openapi(api):
    client, db, _ = api
    response = client.get(f"/api/features/{SYMBOL}")
    assert response.status_code == 200, response.text
    assert response.json()[0]["coverage"] == 1
    for query in (
        "limit=0",
        "min_quality=2",
        "start_time=2026-11-01T00:00:00",
        "start_time=2026-11-02T00:00:00Z&end_time=2026-11-01T00:00:00Z",
    ):
        assert client.get(f"/api/features/{SYMBOL}?{query}").status_code == 422
    schema = client.get("/openapi.json").json()
    assert "/api/features/{symbol}" in schema["paths"]
    assert "/api/features/{symbol}/rolling" in schema["paths"]
    assert "MarketFeature1Min" in schema["components"]["schemas"]
    assert "/api/analysis/create" not in schema["paths"]
    assert "/api/cases/search" not in schema["paths"]


def test_features_api_builds_dynamic_time_bounds(api):
    client, db, _ = api
    # Unbounded: no IS NULL time predicates.
    assert client.get(f"/api/features/{SYMBOL}").status_code == 200
    sql, *args = db.fetch.call_args.args
    assert "IS NULL" not in sql
    assert "time >=" not in sql and "time <" not in sql
    assert "is_final" not in sql
    assert args == [SYMBOL, 0, 1000]

    # Start bound only: direct time >= $2 without OR IS NULL.
    start = "2026-11-01T00:00:00Z"
    assert client.get(f"/api/features/{SYMBOL}?start_time={start}").status_code == 200
    sql, *args = db.fetch.call_args.args
    assert "IS NULL" not in sql
    assert "time >= $2" in sql and "time <" not in sql
    assert args == [SYMBOL, datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc), 0, 1000]

    # Both bounds + only_final: direct time >= $2 AND time < $3 AND is_final.
    end = "2026-11-02T00:00:00Z"
    assert (
        client.get(
            f"/api/features/{SYMBOL}?start_time={start}&end_time={end}&only_final=true"
        ).status_code
        == 200
    )
    sql, *args = db.fetch.call_args.args
    assert "IS NULL" not in sql
    assert "time >= $2" in sql and "time < $3" in sql
    assert "quality >= $4" in sql and "AND is_final" in sql and "LIMIT $5" in sql
    assert args == [
        SYMBOL,
        datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 11, 2, 0, 0, tzinfo=timezone.utc),
        0,
        1000,
    ]


def test_legacy_opportunity_routes_are_gone(api):
    client, _, _ = api
    assert client.get("/api/opportunities").status_code == 404
    assert client.get(f"/api/opportunities/{SYMBOL}").status_code == 404


def test_error_quality_logs_reduce_score():
    data = sources()
    normal = calculate_features(SYMBOL, NOW, data, 0.01)
    anomalous = calculate_features(SYMBOL, NOW, dict(data, has_anomalies=True), 0.01)
    assert normal.quality - anomalous.quality == pytest.approx(0.2)


def test_scheduler_requires_pool_capacity():
    with pytest.raises(ValueError, match="db_pool_size >= 3"):
        Settings(_env_file=None, db_pool_size=1, db_pool_min_size=1)
