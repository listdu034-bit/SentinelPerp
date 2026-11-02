"""Authenticated operator API key management. Never return or log credentials."""

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from openai import AsyncOpenAI, OpenAIError
from pydantic import BaseModel, SecretStr, field_validator

from backend.api.auth import current_user
from backend.config.key_store import KeyStore

router = APIRouter(dependencies=[Depends(current_user)])


class KeyInput(BaseModel):
    key: SecretStr

    @field_validator("key")
    @classmethod
    def validate_key(cls, value):
        import re

        if not re.fullmatch(r"sk-[A-Za-z0-9_-]{20,250}", value.get_secret_value()):
            raise ValueError("请输入 sk- 开头的有效 API Key（不含空格）")
        return value


def stored_key(request):
    settings = request.app.state.settings
    try:
        override = KeyStore(settings).read()
    except (ValueError, OSError):
        raise HTTPException(503, "无法读取加密配置，请联系管理员检查配置") from None
    return settings.openai_api_key.get_secret_value() if override is None else override


def status(request, response):
    response.headers["Cache-Control"] = "no-store"
    key = stored_key(request)
    active = request.app.state.settings.openai_api_key.get_secret_value()
    return {
        "configured": bool(key),
        "masked_key": "sk-***" + key[-3:] if key else None,
        "ai_enabled": bool(active),
        "restart_required": key != active,
    }


@router.get("/openai-key/status")
async def key_status(request: Request, response: Response):
    return status(request, response)


def persist(request, key):
    try:
        KeyStore(request.app.state.settings).write(key)
    except (ValueError, OSError):
        raise HTTPException(
            503, "保存失败，请联系管理员检查加密主密钥及配置目录权限"
        ) from None


@router.post("/openai-key")
async def save_key(body: KeyInput, request: Request, response: Response):
    persist(request, body.key.get_secret_value())
    return status(request, response)


@router.delete("/openai-key")
async def delete_key(request: Request, response: Response):
    persist(request, "")
    return status(request, response)


@router.post("/openai-key/test")
async def test_key(request: Request, response: Response, body: KeyInput | None = None):
    response.headers["Cache-Control"] = "no-store"
    key = body.key.get_secret_value() if body else stored_key(request)
    if not key:
        raise HTTPException(400, "请先输入或保存 API Key")
    try:
        async with AsyncOpenAI(api_key=key, timeout=10, max_retries=0) as client:
            await client.models.retrieve(
                request.app.state.settings.openai_analysis_model
            )
    except OpenAIError:
        raise HTTPException(
            400, "连接验证失败，请检查 Key、模型访问权限、账户状态及网络连接"
        ) from None
    return {"valid": True, "message": "连接验证成功"}
