"""Authenticated AI configuration; credentials never appear in response bodies."""

import asyncio

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, Response

from backend.api.auth import current_user
from backend.config.key_store import MODELS, AIConfig

router = APIRouter(prefix="/settings/ai-config", dependencies=[Depends(current_user)])


def config_status(config):
    if config is None:
        return {
            "configured": False,
            "ai_enabled": False,
            "provider": None,
            "model": None,
            "base_url": None,
            "masked_api_key": None,
        }
    return {
        "configured": True,
        "ai_enabled": True,
        "provider": config.provider,
        "model": config.model,
        "base_url": config.base_url,
        "masked_api_key": "••••••••" + config.api_key.get_secret_value()[-4:],
        "embeddings_enabled": config.provider == "openai",
    }


@router.get("/status")
async def status(request: Request, response: Response):
    response.headers["Cache-Control"] = "no-store"
    return config_status(request.app.state.settings.ai_config())


@router.post("")
async def save(config: AIConfig, request: Request):
    request.app.state.settings.ai_store().save(config)
    return config_status(config)


@router.delete("", status_code=204)
async def delete(request: Request):
    request.app.state.settings.ai_store().delete()
    return Response(status_code=204)


async def fetch_models(config, timeout_seconds=60):
    if config.provider == "claude":
        return {"models": MODELS["claude"], "source": "predefined"}
    if config.provider not in ("openai", "deepseek"):
        raise ValueError("Unsupported AI provider")
    try:
        async with (
            asyncio.timeout(timeout_seconds),
            httpx.AsyncClient(
                timeout=timeout_seconds, follow_redirects=False
            ) as client,
        ):
            response = await client.get(
                config.base_url + "/models",
                headers={
                    "Authorization": "Bearer " + config.api_key.get_secret_value()
                },
            )
            response.raise_for_status()
            models = sorted(
                {
                    item["id"]
                    for item in response.json()["data"]
                    if isinstance(item.get("id"), str) and item["id"]
                }
            )
            if not models:
                raise ValueError("Empty model list")
            return {"models": models, "source": "api"}
    except TimeoutError:
        return {
            "models": MODELS[config.provider],
            "source": "fallback",
            "warning": "获取模型列表超时，已显示常用模型；请稍后重试。",
        }
    except (httpx.HTTPError, ValueError, KeyError, TypeError, AttributeError):
        return {
            "models": MODELS[config.provider],
            "source": "fallback",
            "warning": "获取模型列表失败，已显示常用模型；请检查地址、Key 和网络。",
        }


@router.get("/models")
async def models(request: Request):
    config = request.app.state.settings.ai_config()
    if config is None:
        raise HTTPException(400, "请先保存 AI 配置")
    return await fetch_models(
        config, request.app.state.settings.ai_sync_timeout_seconds
    )


@router.post("/models")
async def draft_models(config: AIConfig, request: Request):
    return await fetch_models(
        config, request.app.state.settings.ai_sync_timeout_seconds
    )


@router.post("/test")
async def test(config: AIConfig, request: Request):
    try:
        async with (
            asyncio.timeout(request.app.state.settings.ai_sync_timeout_seconds),
            httpx.AsyncClient(
                timeout=request.app.state.settings.ai_sync_timeout_seconds,
                follow_redirects=False,
            ) as client,
        ):
            if config.provider in ("openai", "deepseek"):
                body = {
                    "model": config.model,
                    "messages": [{"role": "user", "content": "Say OK"}],
                    "max_tokens": 8,
                }
                if config.provider == "deepseek":
                    body["thinking"] = {"type": "disabled"}
                response = await client.post(
                    config.base_url + "/chat/completions",
                    headers={
                        "Authorization": "Bearer " + config.api_key.get_secret_value()
                    },
                    json=body,
                )
            elif config.provider == "claude":
                response = await client.post(
                    config.base_url + "/v1/messages",
                    headers={
                        "x-api-key": config.api_key.get_secret_value(),
                        "anthropic-version": "2023-06-01",
                    },
                    json={
                        "model": config.model,
                        "max_tokens": 8,
                        "messages": [{"role": "user", "content": "Say OK"}],
                    },
                )
            else:
                raise HTTPException(400, "Unsupported AI provider")
            response.raise_for_status()
        return {"success": True, "message": "连接成功，模型可用"}
    except TimeoutError:
        raise HTTPException(502, "连接测试超时，请稍后重试") from None
    except httpx.HTTPError:
        raise HTTPException(
            502, "连接测试失败，请检查 API Key、Base URL、模型名称和网络"
        ) from None
