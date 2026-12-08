"""Eligibility, marker flooring, the 336 hour cap, and the automatic title."""

from datetime import datetime, timedelta, timezone

from backend.library.cases import case_title
from backend.library.mover_cases import floor_minute, plan_case

UTC = timezone.utc
CST = timezone(timedelta(hours=8))
HOUR = timedelta(hours=1)
MINUTE = timedelta(minutes=1)


def at(hours=0, minutes=0, seconds=0):
    return datetime(2026, 11, 30, 7, tzinfo=UTC) + timedelta(
        hours=hours, minutes=minutes, seconds=seconds
    )


def event(**changes):
    base = {
        "status": "back",
        "low_at": at(),
        "peak_at": at(hours=4),
        "peak_price": 10.0,
        "trough_at": at(hours=8),
        "trough_price": 3.0,
        "back_at": at(hours=8),
        "ended_at": None,
    }
    base.update(changes)
    return base


def test_back_waits_for_twelve_hours_then_uses_back_at():
    latest = at(hours=19)
    assert plan_case(event(), oldest=at(hours=-48), latest=latest)["action"] == "wait"
    ready = plan_case(event(), oldest=at(hours=-48), latest=at(hours=20))
    assert ready["action"] == "ready"
    assert ready["bottom"] == at()
    assert ready["top"] == at(hours=4)
    assert ready["end_bottom"] == at(hours=8)
    assert ready["start"] == at(hours=-24)
    assert ready["end"] == at(hours=20)


def test_markers_floor_to_the_minute():
    raw = event(
        low_at=at(seconds=40),
        peak_at=at(hours=4, seconds=59),
        back_at=at(hours=8, minutes=1, seconds=1),
    )
    planned = plan_case(raw, oldest=at(hours=-48), latest=at(hours=30))
    assert planned["bottom"] == floor_minute(raw["low_at"]) == at()
    assert planned["top"] == at(hours=4)
    assert planned["end_bottom"] == at(hours=8, minutes=1)
    assert planned["end"] == at(hours=20, minutes=1)


def test_ended_fall_uses_the_earlier_of_trough_and_ended():
    # trough is 10h after ended, so eligibility follows ended_at + 12h.
    trough = at(hours=10)
    ended = at()
    body = event(
        status="ended",
        back_at=None,
        trough_at=trough,
        trough_price=8.0,
        peak_price=10.0,
        ended_at=ended,
    )
    waiting = plan_case(body, oldest=at(hours=-48), latest=at(hours=11))
    assert waiting["action"] == "wait"
    planned = plan_case(body, oldest=at(hours=-48), latest=at(hours=12))
    assert planned["action"] == "ready"
    assert planned["end_bottom"] == trough
    # The natural end is trough + 12h, which is past the latest final minute.
    assert planned["end"] == at(hours=12) + MINUTE


def test_ended_without_a_twenty_percent_fall_is_no_fall():
    body = event(status="ended", back_at=None, trough_price=8.1, peak_price=10.0)
    assert plan_case(body, oldest=at(hours=-48), latest=at(hours=40)) == {
        "action": "skip",
        "reason": "no_fall",
    }
    missing = event(status="ended", back_at=None, trough_price=None)
    assert plan_case(missing, oldest=None, latest=None)["reason"] == "no_fall"


def test_open_events_wait():
    for status in ("rising", "falling"):
        body = event(status=status, back_at=None, trough_price=1.0)
        assert plan_case(body, oldest=at(hours=-48), latest=at(hours=40)) == {
            "action": "wait"
        }


def test_start_clips_up_to_the_oldest_minute_and_not_past_the_bottom():
    planned = plan_case(event(), oldest=at(hours=-5), latest=at(hours=30))
    assert planned["start"] == at(hours=-5)
    assert planned["start"] <= planned["bottom"]
    # Oldest is after the bottom: keep the bottom. Saving then fails bounds.
    kept = plan_case(event(), oldest=at(hours=2), latest=at(hours=30))
    assert kept["start"] == kept["bottom"]


def test_long_window_shortens_only_the_after_part_when_that_is_enough():
    bottom = at()
    end_bottom = bottom + timedelta(hours=310)
    body = event(low_at=bottom, peak_at=bottom + HOUR, back_at=end_bottom)
    planned = plan_case(
        body,
        oldest=bottom - timedelta(hours=48),
        latest=end_bottom + timedelta(hours=24),
    )
    assert planned["start"] == bottom - timedelta(hours=24)
    assert planned["end"] == planned["start"] + timedelta(hours=336)
    assert planned["end"] - end_bottom > MINUTE


def test_long_window_shortens_the_after_part_before_the_pre_part():
    bottom = at()
    # 320h from bottom to end leaves no full 12h after inside 336h.
    end_bottom = bottom + timedelta(hours=320)
    body = event(low_at=bottom, peak_at=bottom + HOUR, back_at=end_bottom)
    planned = plan_case(
        body,
        oldest=bottom - timedelta(hours=48),
        latest=end_bottom + timedelta(hours=24),
    )
    assert planned["action"] == "ready"
    assert planned["end"] - planned["end_bottom"] == MINUTE
    assert planned["start"] == planned["end"] - timedelta(hours=336)
    assert planned["start"] <= bottom
    assert planned["end"] - planned["start"] == timedelta(hours=336)


def test_span_from_bottom_to_end_with_no_room_is_too_long():
    bottom = at()
    end_bottom = bottom + timedelta(hours=336)
    body = event(low_at=bottom, peak_at=bottom + HOUR, back_at=end_bottom)
    planned = plan_case(
        body,
        oldest=bottom - timedelta(hours=48),
        latest=end_bottom + timedelta(hours=24),
    )
    assert planned == {"action": "skip", "reason": "too_long"}


def test_title_uses_the_utc8_date_and_a_minus_sign():
    bottom = datetime(2026, 11, 29, 16, 30, tzinfo=UTC)
    assert bottom.astimezone(CST).strftime("%m-%d") == "11-30"
    title = case_title("RIVER-USDT-SWAP", bottom, 1.74, -0.69)
    assert title == "RIVER 11-30 +174% / −69%"
    assert "−" in case_title("RIVER-USDT-SWAP", bottom, 1.74, -0.69)
    assert "-" not in case_title("RIVER-USDT-SWAP", bottom, 1.74, -0.69).split("/")[1]
    long = case_title("X" * 90 + "-USDT-SWAP", bottom, 1.74, -0.69)
    assert len(long) == 80
