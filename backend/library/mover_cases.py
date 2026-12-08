"""Turn a finished mover event into a library-case window.

The attempt counter for a validation failure lives on the runtime, in memory.
A process restart tries a failing event three more times before skipping it.
"""

import logging
from datetime import timedelta, timezone

from backend.library.cases import MINUTE, CaseError, context_symbols, create_case

log = logging.getLogger(__name__)
RETRY_KINDS = frozenset({"non_final", "no_close", "bounds", "no_symbol"})
CANDIDATES_SQL = """
SELECT id, symbol, opened_at, status, low_at, peak_at, peak_price,
       trough_at, trough_price, back_at, ended_at
FROM mover_events
WHERE case_id IS NULL
  AND case_dismissed_at IS NULL
  AND case_skip_reason IS NULL
  AND (back_at IS NOT NULL OR status = 'ended')
ORDER BY opened_at, id
"""
BOUNDS_SQL = """
SELECT
    (SELECT time FROM market_features_1m
     WHERE symbol=$1 ORDER BY time LIMIT 1) AS oldest,
    (SELECT time FROM market_features_1m
     WHERE symbol=$1 AND is_final IS TRUE
     ORDER BY time DESC LIMIT 1) AS latest
"""
LOCK_SQL = """
SELECT id FROM mover_events
WHERE id=$1 AND symbol=$2
  AND case_id IS NULL
  AND case_dismissed_at IS NULL
  AND case_skip_reason IS NULL
FOR UPDATE SKIP LOCKED
"""
SKIP_SQL = """
UPDATE mover_events
SET case_skip_reason=$2, updated_at=now()
WHERE id=$1
  AND case_id IS NULL
  AND case_dismissed_at IS NULL
  AND case_skip_reason IS NULL
"""
QUEUED_SQL = """
SELECT c.id FROM library_cases c
WHERE c.source='mover'
  AND NOT EXISTS (
      SELECT 1 FROM library_case_analyses a WHERE a.case_id=c.id
  )
ORDER BY c.created_at, c.id
LIMIT 1
"""
PENDING_SQL = """
SELECT count(*) FROM mover_events
WHERE case_id IS NULL
  AND case_dismissed_at IS NULL
  AND case_skip_reason IS NULL
  AND (back_at IS NOT NULL OR status = 'ended')
"""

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
    if (
        event.get("back_at") is None
        and event.get("status") == "ended"
        and not _fell(event)
    ):
        return {"action": "skip", "reason": "no_fall"}
    ready = _ready_at(event)
    if ready is None or latest is None or ready > latest:
        return {"action": "wait"}
    bottom = floor_minute(event["low_at"])
    top = floor_minute(event["peak_at"])
    if event.get("back_at") is not None:
        end_raw = event["back_at"]
    else:
        end_raw = event["trough_at"]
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


def _timeout(error):
    return type(error).__name__ == "QueryCanceledError"


async def _bounds(db, symbol, cache):
    if symbol not in cache:
        row = await db.fetchrow(BOUNDS_SQL, symbol)
        cache[symbol] = (row["oldest"], row["latest"])
    return cache[symbol]


async def _skip(db, event_id, symbol, reason):
    async with db.transaction():
        await db.execute("SET LOCAL statement_timeout = '8s'")
        result = await db.execute(SKIP_SQL, event_id, reason)
    skipped = result != "UPDATE 0"
    if skipped:
        log.info(
            "mover_cases skip event_id=%s symbol=%s reason=%s",
            event_id,
            symbol,
            reason,
        )
    return skipped


async def _insert(db, event, plan, settings):
    async with db.transaction(isolation="repeatable_read"):
        await db.execute("SET LOCAL statement_timeout = '30s'")
        locked = await db.fetchrow(LOCK_SQL, event["id"], event["symbol"])
        if locked is None:
            return None
        return await create_case(
            db,
            {
                "symbol": event["symbol"],
                "window_start": plan["start"],
                "window_end": plan["end"],
                "bottom_at": plan["bottom"],
                "top_at": plan["top"],
                "end_bottom_at": plan["end_bottom"],
                "title": "待定",
                "tags": [],
                "notes": None,
            },
            context=context_symbols(settings.library_context_symbols, event["symbol"]),
            source="mover",
            review="pending",
            mover_event_id=event["id"],
            fill_title=True,
            statement_timeout="30s",
        )


async def _remember(analyses, case_id):
    if analyses is None:
        return
    try:
        await analyses.persist(case_id)
    except Exception as error:
        log.warning(
            "mover_cases digest_failed case_id=%s error_type=%s",
            case_id,
            type(error).__name__,
        )


async def _on_case_error(db, event, error, attempts):
    if error.kind not in RETRY_KINDS:
        return "none"
    event_id = event["id"]
    attempt = attempts.get(event_id, 0) + 1
    attempts[event_id] = attempt
    log.warning(
        "mover_cases create_failed event_id=%s symbol=%s kind=%s attempt=%s",
        event_id,
        event["symbol"],
        error.kind,
        attempt,
    )
    if attempt < 3:
        return "none"
    attempts.pop(event_id, None)
    if await _skip(db, event_id, event["symbol"], error.kind):
        return "skipped"
    return "none"


async def _create(db, event, plan, settings, attempts, analyses):
    try:
        saved = await _insert(db, event, plan, settings)
    except CaseError as error:
        return await _on_case_error(db, event, error, attempts)
    if saved is None:
        return "none"
    attempts.pop(event["id"], None)
    await _remember(analyses, saved["id"])
    return "created"


async def _visit(db, event, settings, attempts, analyses, bounds, created, limit):
    oldest, latest = await _bounds(db, event["symbol"], bounds)
    plan = plan_case(event, oldest=oldest, latest=latest)
    if plan["action"] == "wait":
        return "none"
    if plan["action"] == "skip":
        if await _skip(db, event["id"], event["symbol"], plan["reason"]):
            return "skipped"
        return "none"
    if created >= limit:
        return "none"
    return await _create(db, event, plan, settings, attempts, analyses)


async def _queued_case(db, analyses):
    if analyses is None or not analyses.configured():
        return None
    try:
        return await db.fetchval(QUEUED_SQL)
    except Exception:
        log.exception("mover_cases analysis_failed")
        return None


async def request_queued_case(analyses, case_id):
    """Ask for one analysis. The caller must not hold a pool connection."""
    if analyses is None or case_id is None:
        return 0
    try:
        await analyses.request(case_id)
    except OverflowError:
        log.info("mover_cases analysis_skipped reason=overflow")
        return 0
    except Exception as error:
        log.warning(
            "mover_cases analysis_failed case_id=%s error_type=%s",
            case_id,
            type(error).__name__,
        )
        return 0
    return 1


async def prepare_mover_cases(db, settings, analyses, attempts):
    """Save finished events and look up one queued case. Does not call the AI.

    ``attempts`` maps an event id to how many validation failures this process
    has already seen. The caller keeps that map across runs and must release
    ``db`` before ``request_queued_case``.
    """
    created = 0
    skipped = 0
    limit = settings.mover_cases_per_run
    bounds = {}
    for event in await db.fetch(CANDIDATES_SQL):
        try:
            outcome = await _visit(
                db, event, settings, attempts, analyses, bounds, created, limit
            )
        except Exception as error:
            if _timeout(error):
                log.warning("mover_cases create_timeout event_id=%s", event["id"])
            else:
                log.exception("mover_cases create_error event_id=%s", event["id"])
            continue
        if outcome == "created":
            created += 1
        elif outcome == "skipped":
            skipped += 1
    return {
        "created": created,
        "skipped": skipped,
        "pending_events": await db.fetchval(PENDING_SQL),
        "queued_case_id": await _queued_case(db, analyses),
    }


async def run_mover_cases(db, settings, analyses, attempts):
    """Save finished events, then request one analysis on the caller's connection.

    The scheduler tick uses ``prepare_mover_cases`` and ``request_queued_case``
    so the pool connection is back before the provider wait. Tests that already
    hold a connection call this helper.
    """
    prepared = await prepare_mover_cases(db, settings, analyses, attempts)
    case_id = prepared.pop("queued_case_id")
    prepared["analysed"] = await request_queued_case(analyses, case_id)
    return prepared
