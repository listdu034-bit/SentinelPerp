"""Authenticated read-only rolling route and one range query per request."""

from datetime import datetime, timedelta
from unittest.mock import patch

import pytest
from test_m2 import api as api_fixture
from test_rolling_features import SYMBOL, T, history

from backend.api.auth import current_user
from backend.api.routes import m2
from backend.config.settings import Settings, get_settings
from backend.features import rolling_read

api = api_fixture

PATH = f"/api/features/{SYMBOL}/rolling"
PARAMS = {"start": T.isoformat(), "end": T.isoformat()}


@pytest.fixture(autouse=True)
def route_clock(monkeypatch):
    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return T + timedelta(hours=2)

    monkeypatch.setattr(m2, "datetime", FrozenDatetime)


def test_default_windows_one_query_and_oldest_endpoint(api):
    client, db, _ = api
    db.fetch.return_value = history(4320)
    # The first output needs the row exactly at start-maxW, not just after it.
    assert db.fetch.return_value[0]["time"] == T - timedelta(minutes=4320)
    response = client.get(PATH, params=PARAMS)
    assert response.status_code == 200, response.text
    rows = response.json()
    assert len(rows) == 1
    assert rows[0]["symbol"] == SYMBOL
    assert rows[0]["is_final"] is True
    for label in ("15m", "1h", "6h", "24h", "72h"):
        assert rows[0][f"trade_status_{label}"] == "VALID"
        assert rows[0][f"price_change_pct_{label}_status"] == "VALID"
    assert rows[0]["price_change_pct_72h"] == pytest.approx(
        (100 / (100 - 4320) - 1) * 100
    )
    assert db.fetch.await_count == 2
    sql, symbol, lower, upper = db.fetch.call_args_list[0].args
    assert symbol == SYMBOL
    assert lower == T - timedelta(minutes=4320)
    assert upper == T
    assert "time >= $2" in sql and "time <= $3" in sql
    assert sql.count("FROM market_features_1m") == 1
    assert sql.count("FROM collection_modes") == 1
    assert "WITH modes AS MATERIALIZED" in sql and "LEFT JOIN modes" in sql
    assert "EXISTS" not in sql
    assert "ORDER BY time" in sql


def test_requested_windows_empty_history_and_inclusive_range(api):
    client, db, _ = api
    db.fetch.return_value = []
    response = client.get(
        PATH,
        params=PARAMS
        | {"end": (T + timedelta(minutes=1)).isoformat(), "windows": "1h,15m,1h"},
    )
    assert response.status_code == 200, response.text
    rows = response.json()
    assert len(rows) == 2
    assert rows[0]["symbol"] == SYMBOL
    assert rows[0]["trade_status_15m"] == "MISSING"
    assert rows[0]["delta_usd_15m"] is None
    assert "delta_usd_72h" not in rows[0]
    assert rows[0]["price_change_pct_1h_status"] == "ENDPOINT_MISSING"
    assert rows[0]["is_final"]
    assert db.fetch.await_count == 2


@pytest.mark.parametrize(
    "changes",
    [
        {"end": (T + timedelta(days=1, minutes=1)).isoformat()},
        {"end": (T - timedelta(minutes=1)).isoformat()},
        {"start": T.replace(tzinfo=None).isoformat()},
        {"end": (T + timedelta(seconds=1)).isoformat()},
        {"windows": ""},
        {"windows": "5m"},
        {"windows": "15m,"},
        {"windows": "15"},
    ],
)
def test_bad_range_or_windows_do_not_query(api, changes):
    client, db, _ = api
    assert client.get(PATH, params=PARAMS | changes).status_code == 422
    db.fetch.assert_not_awaited()


def test_exact_24h_range_accepted(api):
    client, db, _ = api
    db.fetch.return_value = []
    response = client.get(
        PATH,
        params=PARAMS | {"end": (T + timedelta(days=1)).isoformat(), "windows": "15m"},
    )
    assert response.status_code == 200, response.text
    assert len(response.json()) == 1441
    assert db.fetch.await_count == 2


def test_existing_auth_applies(api):
    client, db, _ = api
    del client.app.dependency_overrides[current_user]
    assert client.get(PATH, params=PARAMS).status_code == 401
    db.fetch.assert_not_awaited()


def test_route_passes_explicit_aware_now(api):
    client, db, _ = api
    db.fetch.return_value = []
    with patch.object(rolling_read, "rolling", wraps=rolling_read.rolling) as calculate:
        response = client.get(PATH, params=PARAMS)
    assert response.status_code == 200
    calculate.assert_called_once()
    assert calculate.call_args.args[4] == T + timedelta(hours=2)
    assert calculate.call_args.args[4].utcoffset() == timedelta(0)


@pytest.mark.parametrize("threshold,status", [(1000, "VALID"), (1500, "LOW_BASE")])
def test_route_uses_configured_depth_base(api, threshold, status):
    client, db, _ = api
    client.app.dependency_overrides[get_settings] = lambda: Settings(
        _env_file=None, depth_change_min_base_usd=threshold
    )
    rows = history()
    rows[0]["bid_depth_10bps_usd"] = 1200
    db.fetch.side_effect = [rows, []]
    response = client.get(PATH, params=PARAMS | {"windows": "15m"})
    assert response.status_code == 200, response.text
    result = response.json()[0]
    assert result["bid_depth_10bps_change_pct_15m_status"] == status
    assert (result["bid_depth_10bps_change_pct_15m"] is None) == (status == "LOW_BASE")
    assert result["ask_depth_10bps_change_pct_15m_status"] == "VALID"


def test_reference_minute_suppresses_trade_window_but_keeps_other_groups(api):
    client, db, _ = api
    rows = history(15)
    rows[-2]["trade_status"] = "NOT_COLLECTED"
    db.fetch.side_effect = [rows, []]
    response = client.get(PATH, params=PARAMS | {"windows": "15m"})
    assert response.status_code == 200, response.text
    result = response.json()[0]
    assert result["trade_status_15m"] == "NOT_COLLECTED"
    assert result["trade_valid_minutes_15m"] == 14
    for field in ["delta_usd", "volume_usd", "buy_volume_usd", "sell_volume_usd"]:
        assert result[field + "_15m"] is None
    assert result["liq_status_15m"] == "VALID"
    assert result["price_change_pct_15m_status"] == "VALID"
    assert db.fetch.await_count == 2
