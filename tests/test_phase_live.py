from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from backend.opportunities.phase import PhaseDay
from backend.opportunities.phase_live import evaluate_live

NOW = datetime(2026, 12, 13, 12, tzinfo=timezone.utc)
RALLY = PhaseDay(NOW, phase="rally", launch_bar=NOW, base=1, peak_close=2)
RANGE = PhaseDay(NOW, phase="range", base_next=1, above=False)


@pytest.mark.parametrize(
    ("row", "price", "age", "phase", "drawdown", "changed"),
    [
        (RALLY, 1.41, 1, "pullback", -0.295, True),
        (replace(RALLY, phase=None, base_next=1), 1.41, 1, "pullback", -0.295, True),
        (RALLY, 1.7, 1, "pullback", -0.15, True),
        (RALLY, 1.4, 1, "decline", -0.3, True),
        (RALLY, 1.1, 1, "ended", -0.45, True),
        (RALLY, 2.2, 1, "rally", 0, False),
        (RANGE, 1.3, 5, "launch", None, True),
        (replace(RANGE, above=True), 1.3, 1, "range", None, False),
        (replace(RANGE, above=None), 1.3, 1, "range", None, False),
        (RANGE, 1.29, 1, "range", None, False),
        (RALLY, 1.25, 6, "unknown", None, False),
        (RALLY, None, 1, "unknown", None, False),
        (RALLY, 1.25, None, "unknown", None, False),
        (PhaseDay(NOW), 1.25, 1, "unknown", None, False),
    ],
)
def test_evaluate_live(row, price, age, phase, drawdown, changed):
    at = NOW - timedelta(minutes=age) if age is not None else None
    result = evaluate_live(row, price, at, NOW)
    assert (result.phase, result.changed) == (phase, changed)
    if drawdown is None:
        assert result.drawdown is None
    else:
        assert result.drawdown == pytest.approx(drawdown)
    if phase != "unknown":
        assert (result.price, result.x, result.at) == (price, price, at)
