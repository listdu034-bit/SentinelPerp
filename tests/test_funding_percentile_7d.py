"""Exact mid-ranks, sample eligibility, seven-day boundaries and finality."""

import math
import random
from datetime import timedelta

import pytest
from test_rolling_features import SYMBOL, T, history, minute

from backend.features.rolling import (
    FUNDING_PERCENTILE_MIN_SAMPLES as MIN_SAMPLES,
)
from backend.features.rolling import (
    FUNDING_PERCENTILE_MINUTES as W,
)
from backend.features.rolling import (
    WINDOWS,
    rolling,
)

MINUTE = timedelta(minutes=1)
VALUE = "funding_percentile_7d"
STATUS = "funding_percentile_7d_status"


def funding(end=T, length=W, rate=0.0001):
    return [
        dict(
            time=end - (length - i - 1) * MINUTE,
            symbol=SYMBOL,
            funding_rate=rate,
            funding_status="VALID",
            is_final=True,
        )
        for i in range(length)
    ]


def compute(rows, *, at=T, now=None, windows=(15,)):
    main = [dict(r, time=r["time"] + (at - T)) for r in history(max(windows))]
    return rolling(
        main, windows, at, at, now or at + timedelta(hours=2), funding_rows=rows
    )[0].model_dump(exclude_unset=True)


@pytest.mark.parametrize("case", ["ties", "equal", "max", "min", "exact_double"])
def test_exact_mid_rank(case):
    rows = funding(rate=0)
    expected = 50.0
    if case == "ties":
        for row in rows[:5040]:
            row["funding_rate"] = -1
        for row in rows[5040:7560]:
            row["funding_rate"] = 1
        expected = 62.5
    elif case == "max":
        rows[-1]["funding_rate"] = 1
        expected = 100 * (W - 0.5) / W
    elif case == "min":
        rows[-1]["funding_rate"] = -1
        expected = 100 * 0.5 / W
    elif case == "exact_double":
        for row in rows:
            row["funding_rate"] = 0.1
        rows[0]["funding_rate"] = math.nextafter(0.1, -math.inf)
        expected = 100 * (1 + 0.5 * (W - 1)) / W
    result = compute(rows)
    assert result[STATUS] == "VALID" and result[VALUE] == expected
    assert 0 < result[VALUE] < 100


def test_exact_window_boundary_and_no_lookahead():
    rows = funding(length=MIN_SAMPLES - 1)
    included = funding()[0]  # exactly T-10079, with T included.
    assert included["time"] == T - (W - 1) * MINUTE
    assert compute(rows)[STATUS] == "INSUFFICIENT_HISTORY"
    assert compute([included, *rows])[STATUS] == "VALID"
    excluded = dict(included, time=T - W * MINUTE, is_final=False)
    future = dict(included, time=T + MINUTE, is_final=False)
    assert compute([excluded, future, *rows]) == compute(rows)
    assert compute([excluded, future, included, *rows]) == compute([included, *rows])


@pytest.mark.parametrize("n,status", [(9071, "INSUFFICIENT_HISTORY"), (9072, "VALID")])
def test_sample_threshold(n, status):
    result = compute(funding(length=n))
    assert result[STATUS] == status
    assert result[VALUE] == (50 if status == "VALID" else None)


@pytest.mark.parametrize(
    "state,expected",
    [
        ("ABSENT", "ENDPOINT_MISSING"),
        ("STALE", "ENDPOINT_STALE"),
        (None, "ENDPOINT_INVALID"),
        ("MISSING", "ENDPOINT_INVALID"),
        ("INVALID", "ENDPOINT_INVALID"),
        ("NAN", "ENDPOINT_INVALID"),
        ("INF", "ENDPOINT_INVALID"),
        ("NULL_RATE", "ENDPOINT_INVALID"),
    ],
)
def test_current_endpoint_precedes_insufficient_history(state, expected):
    rows = funding(length=1)
    if state == "ABSENT":
        rows = []
    elif state in ("NAN", "INF", "NULL_RATE"):
        rows[-1]["funding_rate"] = {
            "NAN": float("nan"),
            "INF": float("inf"),
            "NULL_RATE": None,
        }[state]
    else:
        rows[-1].update(funding_status=state, funding_rate=float("nan"))
    result = compute(rows)
    assert result[STATUS] == expected and result[VALUE] is None


def test_stale_null_invalid_nonfinite_and_absent_rows_never_count():
    rows = funding()
    for row in rows[: W - MIN_SAMPLES]:
        row["funding_status"] = None
    assert compute(rows)[STATUS] == "VALID"  # Exactly 9072 samples.
    for bad in ("STALE", None, "INVALID", "NAN", "ABSENT"):
        changed = [dict(r) for r in rows]
        if bad == "NAN":
            changed[-2]["funding_rate"] = float("nan")
        elif bad == "ABSENT":
            del changed[-2]
        else:
            changed[-2]["funding_status"] = bad
        assert compute(changed)[STATUS] == "INSUFFICIENT_HISTORY"


def test_finality_tracks_present_provisional_even_when_not_a_sample():
    end = T + timedelta(days=2)
    rows = funding(end=end, length=W + 2880)
    stamp = T - timedelta(days=5)
    item = next(r for r in rows if r["time"] == stamp)
    item.update(is_final=False, funding_status="STALE")
    assert not compute(rows)["is_final"]
    assert not compute(rows, at=end - MINUTE)["is_final"]
    assert compute(rows, at=end)["is_final"]  # Strict left bound has passed it.


def test_old_absent_settled_recent_absent_not_settled_and_none_unchanged():
    rows = funding()
    rows = [r for r in rows if r["time"] != T - timedelta(days=5)]
    assert compute(rows)["is_final"]
    rows = [r for r in rows if r["time"] != T - 10 * MINUTE]
    boundary = T + 51 * MINUTE
    assert not compute(rows, now=boundary - timedelta(microseconds=1))["is_final"]
    assert compute(rows, now=boundary)["is_final"]
    main = history(15)
    plain = rolling(main, (15,), T, T, T + 30 * MINUTE)[0]
    assert plain.is_final
    assert VALUE not in plain.model_dump(exclude_unset=True)
    assert STATUS not in plain.model_dump(exclude_unset=True)
    assert not compute(rows, now=T + 30 * MINUTE)["is_final"]


def test_window_independence_and_source_row_validation():
    rows = funding()
    small, default = compute(rows), compute(rows, windows=WINDOWS)
    assert (small[VALUE], small[STATUS]) == (default[VALUE], default[STATUS])
    assert small[STATUS] == "VALID"
    # The SQL projection omits symbol; its WHERE clause scopes the symbol.
    assert (
        compute([{k: v for k, v in r.items() if k != "symbol"} for r in rows])[VALUE]
        == 50
    )
    for bad in (
        [*rows, rows[-1]],
        [dict(rows[-1], time=T.replace(tzinfo=None))],
        [dict(rows[-1], time=T + timedelta(seconds=1))],
        [dict(rows[-1], symbol="ETH-USDT-SWAP")],
        [dict(rows[-2], symbol="ETH-USDT-SWAP"), rows[-1]],
    ):
        with pytest.raises(ValueError):
            compute(bad)


def test_randomized_sliding_matches_brute_force_with_ties_gaps_and_statuses():
    rng = random.Random(5547)
    rows = funding(end=T + 59 * MINUTE, length=W + 59)
    for row in rows:
        row["funding_rate"] = rng.choice([-0.001, 0, 0.0001, 0.0001, 0.0001, 0.002])
        row["funding_status"] = rng.choices(["VALID", "STALE", None], [96, 2, 2])[0]
    rows = [r for r in rows if rng.random() > 0.02]
    by_time = {r["time"]: r for r in rows}
    main = [minute(i) for i in range(-15, 60)]
    got = rolling(
        main, (15,), T, T + 59 * MINUTE, T + timedelta(days=2), funding_rows=rows
    )
    for output in got:
        cur = by_time.get(output.time)
        if cur is None:
            expected_status = "ENDPOINT_MISSING"
        elif cur["funding_status"] == "STALE":
            expected_status = "ENDPOINT_STALE"
        elif cur["funding_status"] != "VALID":
            expected_status = "ENDPOINT_INVALID"
        else:
            expected_status = "VALID"
        samples = [
            r["funding_rate"]
            for r in rows
            if output.time - W * MINUTE < r["time"] <= output.time
            and r["funding_status"] == "VALID"
            and math.isfinite(r["funding_rate"])
        ]
        if expected_status == "VALID" and len(samples) < MIN_SAMPLES:
            expected_status = "INSUFFICIENT_HISTORY"
        assert getattr(output, STATUS) == expected_status
        if expected_status == "VALID":
            value = cur["funding_rate"]
            reference = (
                100
                * (
                    sum(v < value for v in samples)
                    + 0.5 * sum(v == value for v in samples)
                )
                / len(samples)
            )
            assert getattr(output, VALUE) == reference
        else:
            assert getattr(output, VALUE) is None


def test_funding_openapi_enum_adds_only_not_collected():
    """NOT_COLLECTED is the only addition to these OpenAPI status enums."""
    from backend.features.rolling import RollingFeature

    properties = RollingFeature.model_json_schema()["properties"]

    def choices(name):
        return next(
            set(part["enum"]) for part in properties[name]["anyOf"] if "enum" in part
        )

    assert choices(STATUS) == {
        "ENDPOINT_MISSING",
        "ENDPOINT_STALE",
        "ENDPOINT_INVALID",
        "INSUFFICIENT_HISTORY",
        "VALID",
        "NOT_COLLECTED",
    }
    assert choices("oi_change_pct_24h_status") == {
        "VALID",
        "ENDPOINT_MISSING",
        "ENDPOINT_STALE",
        "ENDPOINT_INVALID",
        "ZERO_BASE",
        "NOT_COLLECTED",
    }
