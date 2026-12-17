"""Read-only HTTP routes for the coin pick agent journal and 8 live pick slots."""

import json
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel

from backend.api.dependencies import get_db, get_redis
from backend.api.routes.opportunity_model import parse_days
from backend.opportunities.chooser import (
    LATEST_DECISION_SQL,
    ChosenPick,
    ShadowScoreboard,
    _parse_pick_list,
    read_jev_scoreboard,
)
from backend.opportunities.cycle_watch_read import (
    PaperShortSummary,
    read_paper_short_summary,
)
from backend.opportunities.picks import (
    CurrentPicksResponse,
    HistoryPicksResponse,
    Track,
    finite,
    read_current_picks,
    read_history_picks,
)
from backend.opportunities.slots import (
    ACTIVE_SLOT_EVENTS_SQL,
    MATURED_SLOT_COUNT_SQL,
    MAX_SLOTS,
    PICK_SLOTS_REDIS_KEY,
    SLOT_MINUTE_FRESHNESS,
    ActiveSlot,
    SlotItem,
    SlotJournalSummary,
    _parse_json,
    read_slot_journal_summary,
    slot_to_item,
)

router = APIRouter(prefix="/picks")
CURRENT_CACHE_PREFIX = "api:picks:current:v4"
CURRENT_CACHE_TTL = 30
SLOTS_CACHE_KEY = "api:picks:slots:v2"
SLOTS_CACHE_TTL = 10
SLOT_JOURNAL_CACHE_KEY = "api:picks:slot_journal:v1"
SLOT_JOURNAL_CACHE_TTL = 60
PAPER_SHORT_CACHE_KEY = "api:picks:paper_short:v1"
PAPER_SHORT_CACHE_TTL = 60

SLOTS_LIVE_PRICES_SQL = """
SELECT DISTINCT ON (symbol) symbol, price_close AS price
FROM market_features_1m
WHERE symbol = ANY($1::text[])
  AND time >= $2
  AND price_close > 0 AND price_close < 'Infinity'
ORDER BY symbol, time DESC
"""


class JevSnapshot(BaseModel):
    configured: bool
    status: str | None = None
    decided_at: datetime | None = None
    model_id: str | None = None
    picks: list[ChosenPick] = []
    scoreboard: ShadowScoreboard = ShadowScoreboard()


class PickSlotsResponse(BaseModel):
    generated_at: datetime
    updated_at: datetime | None = None
    max_slots: int = MAX_SLOTS
    slots: list[SlotItem]
    jev: JevSnapshot


@router.get("/current", response_model=CurrentPicksResponse)
async def current_picks(
    track: Track = "r1", db=Depends(get_db), redis=Depends(get_redis)
):
    cache_key = f"{CURRENT_CACHE_PREFIX}:{track}"
    cached = await redis.get(cache_key)
    if cached:
        return CurrentPicksResponse.model_validate_json(cached)
    result = await read_current_picks(db, datetime.now(timezone.utc), track)
    await redis.set(cache_key, result.model_dump_json(), ex=CURRENT_CACHE_TTL)
    return result


@router.get("/history", response_model=HistoryPicksResponse)
async def history_picks(days: str = "7", track: Track = "r1", db=Depends(get_db)):
    window = parse_days(days)
    return await read_history_picks(db, datetime.now(timezone.utc), window, track)


@router.get("/paper-short", response_model=PaperShortSummary)
async def paper_short_summary(db=Depends(get_db), redis=Depends(get_redis)):
    if redis is not None:
        cached = await redis.get(PAPER_SHORT_CACHE_KEY)
        if cached:
            return PaperShortSummary.model_validate_json(cached)
    result = await read_paper_short_summary(db)
    if redis is not None:
        await redis.set(
            PAPER_SHORT_CACHE_KEY,
            result.model_dump_json(),
            ex=PAPER_SHORT_CACHE_TTL,
        )
    return result


@router.get("/slot-journal", response_model=SlotJournalSummary)
async def slot_journal_summary(db=Depends(get_db), redis=Depends(get_redis)):
    if redis is not None:
        cached = await redis.get(SLOT_JOURNAL_CACHE_KEY)
        if cached:
            return SlotJournalSummary.model_validate_json(cached)
    result = await read_slot_journal_summary(db)
    if redis is not None:
        await redis.set(
            SLOT_JOURNAL_CACHE_KEY,
            result.model_dump_json(),
            ex=SLOT_JOURNAL_CACHE_TTL,
        )
    return result


@router.get("/slots", response_model=PickSlotsResponse)
async def pick_slots(request: Request, db=Depends(get_db), redis=Depends(get_redis)):
    cached = await redis.get(SLOTS_CACHE_KEY)
    if cached:
        return PickSlotsResponse.model_validate_json(cached)

    now = datetime.now(timezone.utc)
    configured = request.app.state.settings.jev_config() is not None
    latest_dec = await db.fetchrow(LATEST_DECISION_SQL)
    scoreboard = await read_jev_scoreboard(db)

    jev_picks: list[ChosenPick] = []
    jev_pick_map: dict[tuple[str, str], dict] = {}
    if latest_dec is not None:
        for item in _parse_pick_list(latest_dec["picks"]):
            try:
                cp = ChosenPick.model_validate(item)
                jev_picks.append(cp)
                jev_pick_map[(cp.symbol, cp.direction)] = item
            except Exception:
                continue

    updated_at: datetime | None = None
    items: list[SlotItem] = []
    raw_redis = await redis.get(PICK_SLOTS_REDIS_KEY)
    if raw_redis:
        try:
            snap = json.loads(raw_redis)
            if snap.get("updated_at"):
                updated_at = datetime.fromisoformat(snap["updated_at"])
            for raw_item in snap.get("slots", []):
                item = SlotItem.model_validate(raw_item)
                pick_info = jev_pick_map.get((item.symbol, item.direction))
                item.jev_chosen = pick_info is not None
                item.jev_prob = finite(pick_info.get("prob")) if pick_info else None
                item.jev_tp_prob = (
                    finite(pick_info.get("tp_prob")) if pick_info else None
                )
                items.append(item)
        except Exception:
            items = []

    if not items:
        active_rows = await db.fetch(ACTIVE_SLOT_EVENTS_SQL)
        sample_n = int(await db.fetchval(MATURED_SLOT_COUNT_SQL) or 0)
        prices: dict[str, float] = {}
        if active_rows:
            syms = sorted({r["symbol"] for r in active_rows})
            for pr in await db.fetch(
                SLOTS_LIVE_PRICES_SQL,
                syms,
                now - SLOT_MINUTE_FRESHNESS - timedelta(hours=1),
            ):
                prices[pr["symbol"]] = float(pr["price"])
        for row in active_rows:
            slot = ActiveSlot(
                event_id=int(row["id"]),
                slot_index=int(row["slot_index"]),
                symbol=row["symbol"],
                direction=row["direction"],
                entered_at=row["entered_at"],
                enter_reason=row["enter_reason"],
                rule_tier=int(row["rule_tier"]),
                rule_sources=list(_parse_json(row["rule_sources"], [])),
                rule_tags=list(_parse_json(row["rule_tags"], [])),
                strength=float(row["strength"]),
                price_at_enter=finite(row["price_at_enter"]),
                current_price=prices.get(row["symbol"], finite(row["price_at_enter"])),
                snapshot=dict(_parse_json(row["snapshot"], {})),
            )
            items.append(
                slot_to_item(slot, sample_n=sample_n, jev_pick_map=jev_pick_map)
            )
        if active_rows:
            updated_at = now

    items.sort(key=lambda s: s.slot_index)
    result = PickSlotsResponse(
        generated_at=now,
        updated_at=updated_at,
        max_slots=MAX_SLOTS,
        slots=items[:MAX_SLOTS],
        jev=JevSnapshot(
            configured=configured,
            status=latest_dec["status"]
            if latest_dec
            else ("no_key" if not configured else None),
            decided_at=latest_dec["decided_at"] if latest_dec else None,
            model_id=latest_dec["model_id"] if latest_dec else None,
            picks=jev_picks,
            scoreboard=scoreboard,
        ),
    )
    await redis.set(SLOTS_CACHE_KEY, result.model_dump_json(), ex=SLOTS_CACHE_TTL)
    return result
