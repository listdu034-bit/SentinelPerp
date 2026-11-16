"""Auth, route order, bounded queries, time selection and response contract."""

from datetime import datetime, timedelta

import pytest
from test_m2 import api as api_fixture
from test_rolling_features import T, minute

from backend.api.auth import current_user
from backend.api.routes import m2
from backend.config.settings import Settings, get_settings
from backend.features.cross_section import (
    LATEST_QUERY,
    POINT_QUERY,
    aggregate_query,
    read_bounds,
    settle_from,
)

api = api_fixture
PATH = "/api/features/cross-section"


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return T + timedelta(minutes=10)

    monkeypatch.setattr(m2, "datetime", Clock)


@pytest.mark.parametrize(
    "windows,count", [("15m", 2), ("24h,72h", 2), ("15m,1h,6h,24h,72h", 2)]
)
def test_route_not_shadowed_and_bounded_queries(api, windows, count):
    client, db, _ = api
    selected = m2.parse_windows(windows)
    endpoint_rows = [minute(0), minute(-4320)]
    db.fetch.side_effect = [[], endpoint_rows] if count == 2 else [endpoint_rows]
    response = client.get(PATH, params={"time": T.isoformat(), "windows": windows})
    assert response.status_code == 200, response.text
    row = response.json()[0]
    assert (
        row["price_change_pct_15m_status"] == "ENDPOINT_MISSING"
        if windows == "15m"
        else row["price_change_pct_72h_status"] == "VALID"
    )
    assert db.fetch.await_count == count
    db.fetchval.assert_not_awaited()
    lower, points = read_bounds(T, selected)
    if count == 2:
        assert db.fetch.call_args_list[0].args == (
            aggregate_query(selected),
            T,
            lower,
            settle_from(T + timedelta(minutes=10)),
        )
    assert db.fetch.call_args_list[-1].args == (POINT_QUERY, points)
    assert ("delta_usd_24h" in row) == (1440 in selected)
    assert "funding_percentile_7d" not in row


def test_default_time_lookup_and_no_recent_final(api):
    client, db, _ = api
    db.fetchval.return_value = T
    db.fetch.side_effect = [[], [minute(0)]]
    response = client.get(PATH)
    assert response.status_code == 200
    assert response.json()[0]["time"] == T.isoformat().replace("+00:00", "Z")
    assert db.fetch.await_count + db.fetchval.await_count == 3
    assert db.fetchval.call_args.args == (
        LATEST_QUERY,
        T - timedelta(minutes=20),
        T + timedelta(minutes=10),
    )
    db.fetchval.return_value = None
    db.fetch.reset_mock()
    response = client.get(PATH)
    assert response.status_code == 404
    assert "final" in response.text
    db.fetch.assert_not_awaited()


@pytest.mark.parametrize(
    "params",
    [
        {"time": (T + timedelta(minutes=11)).isoformat()},
        {"time": T.replace(tzinfo=None).isoformat()},
        {"time": (T + timedelta(seconds=1)).isoformat()},
        {"windows": "5m"},
    ],
)
def test_invalid_time_or_windows(api, params):
    client, db, _ = api
    assert client.get(PATH, params=params).status_code == 422
    db.fetch.assert_not_awaited()
    db.fetchval.assert_not_awaited()


def test_empty_and_auth_and_openapi(api):
    client, db, _ = api
    db.fetch.return_value = []
    assert client.get(PATH, params={"time": T.isoformat()}).json() == []
    fields = client.app.openapi()["components"]["schemas"]["CrossSectionFeature"][
        "properties"
    ]
    assert "price_change_pct_72h" in fields
    assert "oi_acceleration_24h" in fields
    assert "trade_status_24h" in fields
    assert not any("funding" in key for key in fields)
    assert "delta_usd_72h" in fields
    del client.app.dependency_overrides[current_user]
    db.fetch.reset_mock()
    assert client.get(PATH).status_code == 401
    db.fetch.assert_not_awaited()


@pytest.mark.parametrize("threshold,status", [(1000, "VALID"), (1500, "LOW_BASE")])
def test_route_uses_configured_depth_base(api, threshold, status):
    client, db, _ = api
    client.app.dependency_overrides[get_settings] = lambda: Settings(
        _env_file=None, depth_change_min_base_usd=threshold
    )
    db.fetch.side_effect = [
        [],
        [minute(-15, bid_depth_10bps_usd=1200), minute(0)],
    ]
    response = client.get(PATH, params={"time": T.isoformat(), "windows": "15m"})
    assert response.status_code == 200, response.text
    result = response.json()[0]
    assert result["bid_depth_10bps_change_pct_15m_status"] == status
    assert (result["bid_depth_10bps_change_pct_15m"] is None) == (status == "LOW_BASE")
    assert result["ask_depth_10bps_change_pct_15m_status"] == "VALID"
    assert db.fetch.await_count == 2
