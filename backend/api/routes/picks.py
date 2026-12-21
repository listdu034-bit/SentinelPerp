"""Read-only HTTP routes for the live rule candidate pool and paper journals."""

import json
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, Field

from backend.api.dependencies import get_db, get_redis
from backend.api.pipeline import request_venue
from backend.config.settings import venue_cache_key
from backend.library.case_anchors import CaseSignalsSummary, read_case_signals_summary
from backend.opportunities.chooser import (
    LATEST_DECISION_SQL,
    ChosenPick,
    ShadowScoreboard,
    _parse_pick_list,
    read_jev_scoreboard,
)
from backend.opportunities.common import finite
from backend.opportunities.cycle_watch_read import (
    PaperShortSummary,
    read_paper_short_summary,
)
from backend.opportunities.slots import JEV_POOL_CAP, PICK_SLOTS_REDIS_KEY, SlotItem

router = APIRouter(prefix="/picks")
SLOTS_CACHE_KEY = "api:picks:slots:v5"
SLOTS_CACHE_TTL = 10
PAPER_SHORT_CACHE_KEY = "api:picks:paper_short:v1"
PAPER_SHORT_CACHE_TTL = 60
CASE_SIGNALS_CACHE_KEY = "api:picks:case_signals:v1"
CASE_SIGNALS_CACHE_TTL = 60


class JevSnapshot(BaseModel):
    configured: bool
    status: str | None = None
    decided_at: datetime | None = None
    model_id: str | None = None
    picks: list[ChosenPick] = []
    scoreboard: ShadowScoreboard = ShadowScoreboard()


class SlotSampleCounts(BaseModel):
    long: int = 0
    short: int = 0


class PickSlotsResponse(BaseModel):
    generated_at: datetime
    updated_at: datetime | None = None
    venue: str | None = None
    trading_disabled: bool = False
    max_slots: int | None = None
    max_short: int | None = None
    jev_pool_cap: int = JEV_POOL_CAP
    total_candidates: int = 0
    sample_n: SlotSampleCounts = Field(default_factory=SlotSampleCounts)
    slots: list[SlotItem] = []
    jev: JevSnapshot


@router.get("/paper-short", response_model=PaperShortSummary)
async def paper_short_summary(
    request: Request, db=Depends(get_db), redis=Depends(get_redis)
):
    cache_key = venue_cache_key(PAPER_SHORT_CACHE_KEY, request_venue(request))
    if redis is not None:
        cached = await redis.get(cache_key)
        if cached:
            return PaperShortSummary.model_validate_json(cached)
    result = await read_paper_short_summary(db)
    if redis is not None:
        await redis.set(
            cache_key,
            result.model_dump_json(),
            ex=PAPER_SHORT_CACHE_TTL,
        )
    return result


@router.get("/case-signals", response_model=CaseSignalsSummary)
async def case_signals_summary(
    request: Request, db=Depends(get_db), redis=Depends(get_redis)
):
    cache_key = venue_cache_key(CASE_SIGNALS_CACHE_KEY, request_venue(request))
    if redis is not None:
        cached = await redis.get(cache_key)
        if cached:
            return CaseSignalsSummary.model_validate_json(cached)
    result = await read_case_signals_summary(db)
    if redis is not None:
        await redis.set(
            cache_key,
            result.model_dump_json(),
            ex=CASE_SIGNALS_CACHE_TTL,
        )
    return result


@router.get("/slots", response_model=PickSlotsResponse)
async def pick_slots(request: Request, db=Depends(get_db), redis=Depends(get_redis)):
    venue = request_venue(request)
    cache_key = venue_cache_key(SLOTS_CACHE_KEY, venue)
    slots_key = venue_cache_key(PICK_SLOTS_REDIS_KEY, venue)
    if redis is not None:
        cached = await redis.get(cache_key)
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
    slot_entries: list[tuple[SlotItem, bool]] = []
    long_sample_n = 0
    short_sample_n = 0
    raw_redis = await redis.get(slots_key) if redis is not None else None
    if raw_redis:
        try:
            snap = json.loads(raw_redis)
            if isinstance(snap, dict) and isinstance(snap.get("slots"), list):
                if snap.get("updated_at"):
                    updated_at = datetime.fromisoformat(snap["updated_at"])
                raw_samples = snap.get("sample_n")
                if isinstance(raw_samples, dict):
                    long_sample_n = int(raw_samples.get("long") or 0)
                    short_sample_n = int(raw_samples.get("short") or 0)
                elif raw_samples is not None:
                    long_sample_n = int(raw_samples)
                    short_sample_n = int(snap.get("short_sample_n") or 0)
                for raw_item in snap["slots"]:
                    has_vis = isinstance(raw_item, dict) and "jev_visible" in raw_item
                    item = SlotItem.model_validate(raw_item)
                    pick_info = jev_pick_map.get((item.symbol, item.direction))
                    item.jev_chosen = pick_info is not None
                    item.jev_prob = finite(pick_info.get("prob")) if pick_info else None
                    item.jev_tp_prob = (
                        finite(pick_info.get("pnet") or pick_info.get("tp_prob"))
                        if pick_info
                        else None
                    )
                    slot_entries.append((item, has_vis))
        except Exception:
            slot_entries = []
            updated_at = None

    slot_entries.sort(key=lambda pair: pair[0].slot_index)
    slot_items: list[SlotItem] = []
    for idx, (item, has_vis) in enumerate(slot_entries, start=1):
        item.slot_index = idx
        if item.not_listed is not None or item.held or item.thin_book:
            item.jev_visible = False
        elif not has_vis:
            item.jev_visible = idx <= JEV_POOL_CAP
        slot_items.append(item)

    result = PickSlotsResponse(
        generated_at=now,
        updated_at=updated_at,
        venue=venue,
        trading_disabled=(venue == "binance"),
        max_slots=None,
        max_short=None,
        jev_pool_cap=JEV_POOL_CAP,
        total_candidates=len(slot_items),
        sample_n=SlotSampleCounts(long=long_sample_n, short=short_sample_n),
        slots=slot_items,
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
    if redis is not None:
        await redis.set(cache_key, result.model_dump_json(), ex=SLOTS_CACHE_TTL)
    return result
