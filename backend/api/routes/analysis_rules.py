"""Authenticated rules and archived explanations, separate from legacy analysis."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import AwareDatetime, Field

from backend.analysis.explain import ExplanationRow
from backend.analysis.rules import StrictModel
from backend.analysis.snapshot import AnalysisSnapshot, NoData, NotFinal, build_snapshot
from backend.api.dependencies import get_db
from backend.config.settings import Settings, get_settings

router = APIRouter()
SYMBOL_PATTERN = r"^[A-Z0-9]+-USDT-SWAP$"
QuerySymbol = Annotated[str, Query(pattern=SYMBOL_PATTERN, max_length=80)]


class ExplanationRequest(StrictModel):
    symbol: str = Field(pattern=SYMBOL_PATTERN, max_length=80)
    time: AwareDatetime | None = None


def translate(error):
    if isinstance(error, NotFinal):
        return HTTPException(409, "该时点尚未最终确定")
    if isinstance(error, NoData):
        return HTTPException(404, "没有可用数据")
    if isinstance(error, OverflowError):
        return HTTPException(429, "解释队列已满或正在关闭")
    return HTTPException(422, "分析时点必须是过去的完整分钟")


def explain_service(request: Request):
    service = request.app.state.m2.explanations
    if not service.configured():
        raise HTTPException(503, "AI 服务未配置")
    return service


@router.get("/analysis/rules", response_model=AnalysisSnapshot)
async def rules(
    symbol: QuerySymbol,
    time: AwareDatetime | None = None,
    db=Depends(get_db),
    settings: Settings = Depends(get_settings),
):
    try:
        return await build_snapshot(db, symbol, time, settings)
    except (NoData, NotFinal, ValueError) as error:
        raise translate(error) from None


@router.post(
    "/analysis/explanations",
    response_model=ExplanationRow,
    response_model_exclude_unset=True,
)
async def create_explanation(
    body: ExplanationRequest, response: Response, service=Depends(explain_service)
):
    try:
        row = await service.request(body.symbol, body.time)
    except (NoData, NotFinal, ValueError, OverflowError) as error:
        raise translate(error) from None
    except RuntimeError:
        raise HTTPException(503, "AI 服务未配置") from None
    response.status_code = 200 if row.cached else 202
    return row


@router.get(
    "/analysis/explanations",
    response_model=list[ExplanationRow],
    response_model_exclude_unset=True,
)
async def recent_explanations(
    limit: int = Query(20, ge=1, le=100), service=Depends(explain_service)
):
    return await service.recent(limit)


@router.get(
    "/analysis/explanations/{task_id}",
    response_model=ExplanationRow,
    response_model_exclude_unset=True,
)
async def get_explanation(
    task_id: UUID, include_input: bool = False, service=Depends(explain_service)
):
    row = await service.get(task_id, include_input)
    if row is None:
        raise HTTPException(404, "解读不存在")
    return row
