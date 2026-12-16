"""Authenticated Jev API key settings; credentials never appear in responses."""

from fastapi import APIRouter, Depends, Request, Response

from backend.api.auth import current_user
from backend.config.jev_key_store import JevConfig, mask_jev_key

router = APIRouter(prefix="/settings/jev-config", dependencies=[Depends(current_user)])


def jev_status(config: JevConfig | None) -> dict:
    if config is None:
        return {
            "configured": False,
            "masked_api_key": None,
            "base_url": None,
            "model": None,
        }
    return {
        "configured": True,
        "masked_api_key": mask_jev_key(config),
        "base_url": config.base_url,
        "model": config.model,
    }


@router.get("/status")
async def status(request: Request, response: Response):
    response.headers["Cache-Control"] = "no-store"
    return jev_status(request.app.state.settings.jev_config())


@router.post("")
async def save(config: JevConfig, request: Request, response: Response):
    request.app.state.settings.jev_store().save(config)
    response.headers["Cache-Control"] = "no-store"
    return jev_status(config)


@router.delete("", status_code=204)
async def delete(request: Request):
    request.app.state.settings.jev_store().delete()
    return Response(status_code=204, headers={"Cache-Control": "no-store"})
