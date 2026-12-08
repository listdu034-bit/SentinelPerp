"""Turn a finished mover event into a library-case window.

The attempt counter for a validation failure lives on the runtime, in memory.
A process restart tries a failing event three more times before skipping it.
"""

from datetime import datetime, timedelta, timezone

from backend.library.cases import MINUTE

PRE = timedelta(hours=24)
AFTER = timedelta(hours=12)
MAX_WINDOW = timedelta(hours=336)
MIN_AFTER = MINUTE


def floor_minute(value):
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).replace(second=0, microsecond=0)


def _fell(event):
    peak, trough = event.get("peak_price"), event.get("trough_price")
    if not isinstance(peak, (int, float)) or not isinstance(trough, (int, float)):
        return False
    if peak != peak or trough != trough or peak <= 0:
        return False
    return trough <= peak * 0.8


def _ready_at(event):
    """When the copied window can end. None means this event is not a candidate."""
    if event.get("back_at") is not None:
        return event["back_at"] + AFTER
    if event.get("status") != "ended":
        return None
    if not _fell(event) or event.get("trough_at") is None:
        return None
    ready = event["trough_at"] + AFTER
    ended = event.get("ended_at")
    if ended is not None:
        ready = min(ready, ended + AFTER)
    return ready


def _window(bottom, end_bottom, oldest, latest):
    """Return (start, end) or a skip reason. ``end`` is exclusive."""
    start = bottom - PRE
    end = end_bottom + AFTER
    if oldest is not None and start < oldest:
        start = oldest if oldest <= bottom else bottom
    if latest is None:
        return "wait", None, None
    limit = latest + MINUTE
    if end > limit:
        end = limit
    if end < end_bottom + MIN_AFTER:
        return "wait", None, None
    if (end_bottom + MIN_AFTER) - bottom > MAX_WINDOW:
        return "too_long", None, None
    if end - start > MAX_WINDOW:
        shortest_end = end_bottom + MIN_AFTER
        if start + MAX_WINDOW >= shortest_end:
            end = start + MAX_WINDOW
        else:
            end = shortest_end
            start = end - MAX_WINDOW
            if start > bottom:
                return "too_long", None, None
    if end > limit:
        end = limit
    if end < end_bottom + MIN_AFTER or start > bottom:
        return "too_long", None, None
    return "ready", start, end


def plan_case(event, *, oldest, latest):
    """Decide wait, skip, or the minute window for one mover event.

    ``oldest`` is the symbol's oldest retained minute. ``latest`` is its latest
    final minute. Both may be None when the symbol has no rows yet.
    """
    if event.get("back_at") is None and event.get("status") == "ended" and not _fell(
        event
    ):
        return {"action": "skip", "reason": "no_fall"}
    ready = _ready_at(event)
    if ready is None or latest is None or ready > latest:
        return {"action": "wait"}
    bottom = floor_minute(event["low_at"])
    top = floor_minute(event["peak_at"])
    end_raw = event["back_at"] if event.get("back_at") is not None else event["trough_at"]
    end_bottom = floor_minute(end_raw)
    action, start, end = _window(bottom, end_bottom, oldest, latest)
    if action == "wait":
        return {"action": "wait"}
    if action == "too_long":
        return {"action": "skip", "reason": "too_long"}
    return {
        "action": "ready",
        "bottom": bottom,
        "top": top,
        "end_bottom": end_bottom,
        "start": start,
        "end": end,
    }
