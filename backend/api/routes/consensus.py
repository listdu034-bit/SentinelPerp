"""Library consensus conditions: the current run, a new extraction, and the switch."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict

from backend.api.dependencies import get_db
from backend.api.routes.m2 import get_runtime
from backend.library.consensus_service import (
    ConsensusBusy,
    ConsensusTooFew,
    ConsensusUnconfigured,
)

router = APIRouter(prefix="/library/consensus")
DB = Annotated[object, Depends(get_db)]
Runtime = Annotated[object, Depends(get_runtime)]


class EnableRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool


def _raise(exc):
    if isinstance(exc, ConsensusBusy):
        raise HTTPException(409, exc.message) from exc
    if isinstance(exc, ConsensusUnconfigured):
        raise HTTPException(503, exc.message) from exc
    if isinstance(exc, ConsensusTooFew):
        raise HTTPException(422, exc.message) from exc
    raise exc


@router.get("")
async def read_consensus(db: DB, runtime: Runtime):
    return await runtime.consensus.view(db)


@router.post("/runs", status_code=202)
async def start_consensus(runtime: Runtime):
    try:
        return await runtime.consensus.start_manual()
    except (ConsensusBusy, ConsensusUnconfigured, ConsensusTooFew) as exc:
        _raise(exc)


@router.patch("/conditions/{condition_id}")
async def set_condition_enabled(
    condition_id: UUID, body: EnableRequest, db: DB, runtime: Runtime
):
    row = await runtime.consensus.set_enabled(db, condition_id, body.enabled)
    if row is None:
        raise HTTPException(404, "没有这条共识条件。")
    return row
