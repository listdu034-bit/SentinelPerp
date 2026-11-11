"""Three exact OI endpoints, status precedence and read-time response selection."""

from datetime import timedelta
from math import isfinite, log

import pytest
from test_m2 import api as api_fixture
from test_rolling_features import SYMBOL, T, history, minute

from backend.features.rolling import WINDOWS, rolling

api = api_fixture
OFFSETS = (0, -720, -1440)
FIELDS = ("oi_acceleration_24h", "oi_acceleration_24h_status")


def data(w=1440):
    return [dict(row, oi=100, oi_usd=999999) for row in history(w)]


def result(rows, windows=(1440,)):
    return rolling(rows, windows, T, T, T + timedelta(hours=2))[0].model_dump(
        exclude_unset=True
    )


def endpoint(rows, offset):
    return next(row for row in rows if row["time"] == T + timedelta(minutes=offset))


@pytest.mark.parametrize(
    "values,expected",
    [
        ((100, 110, 132), (log(1.2) - log(1.1)) * 100),
        ((100, 120, 132), (log(1.1) - log(1.2)) * 100),
        ((100, 110, 121), 0),
    ],
)
def test_hand_computed_log_changes(values, expected):
    rows = data()
    for offset, value in zip(reversed(OFFSETS), values):
        endpoint(rows, offset)["oi"] = value
    got = result(rows)
    assert got[FIELDS[1]] == "VALID"
    assert got[FIELDS[0]] == pytest.approx(expected, abs=1e-9, rel=0)


@pytest.mark.parametrize("offset", OFFSETS)
@pytest.mark.parametrize(
    "state,expected",
    [
        ("ABSENT", "ENDPOINT_MISSING"),
        ("STALE", "ENDPOINT_STALE"),
        (None, "ENDPOINT_INVALID"),
        ("INVALID", "ENDPOINT_INVALID"),
        ("MISSING", "ENDPOINT_INVALID"),
        ("NAN", "ENDPOINT_INVALID"),
        ("INF", "ENDPOINT_INVALID"),
        ("NULL_OI", "ENDPOINT_INVALID"),
        ("ZERO", "ZERO_BASE"),
        ("NEGATIVE", "ZERO_BASE"),
    ],
)
def test_status_from_every_endpoint(offset, state, expected):
    rows = data()
    row = endpoint(rows, offset)
    if state == "ABSENT":
        rows.remove(row)
    elif state in ("NAN", "INF", "NULL_OI", "ZERO", "NEGATIVE"):
        row["oi"] = {
            "NAN": float("nan"),
            "INF": float("inf"),
            "NULL_OI": None,
            "ZERO": 0,
            "NEGATIVE": -1,
        }[state]
    else:
        row["oi_status"] = state
    got = result(rows)
    assert got[FIELDS[1]] == expected
    assert got[FIELDS[0]] is None


@pytest.mark.parametrize("rotate", range(3))
def test_mixed_endpoint_precedence(rotate):
    order = OFFSETS[rotate:] + OFFSETS[:rotate]
    rows = data()
    endpoint(rows, order[1])["oi_status"] = "STALE"
    endpoint(rows, order[2])["oi_status"] = None
    rows.remove(endpoint(rows, order[0]))
    assert result(rows)[FIELDS[1]] == "ENDPOINT_MISSING"
    rows = data()
    endpoint(rows, order[0])["oi"] = 0
    endpoint(rows, order[1])["oi_status"] = "STALE"
    endpoint(rows, order[2])["oi_status"] = None
    assert result(rows)[FIELDS[1]] == "ENDPOINT_STALE"
    endpoint(rows, order[1])["oi_status"] = "VALID"
    assert result(rows)[FIELDS[1]] == "ENDPOINT_INVALID"


def test_exact_half_endpoints_no_lookahead_and_finality():
    rows = data()
    endpoint(rows, -1440)["oi"] = 100
    endpoint(rows, -720)["oi"] = 110
    endpoint(rows, 0)["oi"] = 132
    endpoint(rows, -721)["oi"] = 1e100
    got = result(rows)
    assert got[FIELDS[0]] == pytest.approx((log(1.2) - log(1.1)) * 100, abs=1e-9, rel=0)
    assert result(rows + [minute(1, oi=1, is_final=False)]) == got
    assert result(rows + [minute(-1441, oi=1, is_final=False)]) == got
    rows.remove(endpoint(rows, -721))
    assert result(rows)[FIELDS[0]] == got[FIELDS[0]]
    assert result(rows)["is_final"]  # Old absent non-endpoint remains settled.
    endpoint(rows, -720)["is_final"] = False
    assert not result(rows)["is_final"]
    assert result(rows)[FIELDS[0]] == got[FIELDS[0]]


@pytest.mark.parametrize(
    "windows,present",
    [((60, 360), False), ((4320,), False), ((1440,), True), (WINDOWS, True)],
)
def test_only_explicit_24h_selection_emits_fields(windows, present):
    got = result(data(max(windows)), windows)
    assert all((field in got) is present for field in FIELDS)


def test_extreme_positive_double_values_do_not_overflow_ratios():
    rows = data()
    endpoint(rows, 0)["oi"] = 1e308
    endpoint(rows, -720)["oi"] = 5e-324
    endpoint(rows, -1440)["oi"] = 1e308
    got = result(rows)
    assert got[FIELDS[1]] == "VALID" and isfinite(got[FIELDS[0]])


@pytest.mark.parametrize(
    "windows,present", [(None, True), ("24h", True), ("1h,6h", False), ("72h", False)]
)
def test_api_selection_preserves_one_sql_statement(api, windows, present):
    client, db, _ = api
    db.fetch.return_value = data(4320)
    params = {"start": T.isoformat(), "end": T.isoformat()}
    if windows:
        params["windows"] = windows
    response = client.get(f"/api/features/{SYMBOL}/rolling", params=params)
    assert response.status_code == 200, response.text
    value = response.json()[0]
    assert all((field in value) is present for field in FIELDS)
    if present:
        assert value[FIELDS[1]] == "VALID" and value[FIELDS[0]] == pytest.approx(
            0, abs=1e-9
        )
    assert db.fetch.await_count == 2
