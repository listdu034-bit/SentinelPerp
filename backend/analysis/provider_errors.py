"""Map provider HTTP failures to a stable user-facing reason.

Logs and the stored text keep the status and provider code only. They never
include the response body, request headers, or API key.
"""

import json
import re
from typing import NamedTuple

import httpx
from openai import APIConnectionError, APIStatusError, APITimeoutError

TIMEOUT_TEXT = "分析超时，请重试。"
GENERIC_TEXT = "模型服务没有返回结果，请重试。"
BALANCE_TEXT = "AI 账户余额不足，请充值后重试。"
AUTH_TEXT = "AI 密钥无效或无权限，请在设置页检查。"
RATE_TEXT = "AI 服务请求过于频繁或额度已用完，请稍后重试。"
UNAVAILABLE_TEXT = "AI 服务暂时不可用，请稍后重试。"
_CODE = re.compile(r"^[A-Za-z0-9_.-]{1,80}$")


class ProviderFailure(NamedTuple):
    kind: str
    text: str
    status: int | None
    provider_code: str | None


def _token(value):
    if isinstance(value, str) and _CODE.fullmatch(value) and value != "error":
        return value
    return None


def _mapping(body):
    if isinstance(body, str):
        try:
            body = json.loads(body)
        except json.JSONDecodeError:
            return None
    return body if isinstance(body, dict) else None


def _provider_code(body):
    parsed = _mapping(body)
    if parsed is None:
        return None
    error = parsed.get("error")
    sources = []
    if isinstance(error, dict):
        sources.append(error)
    sources.append(parsed)
    for source in sources:
        for key in ("code", "type"):
            token = _token(source.get(key))
            if token:
                return token
    return None


def _body(exc):
    body = getattr(exc, "body", None)
    if _mapping(body) is not None:
        return body
    response = getattr(exc, "response", None)
    if response is None:
        return None
    try:
        return response.json()
    except (json.JSONDecodeError, ValueError, UnicodeError):
        return None


def _text(status, code):
    folded = (code or "").lower()
    if status == 402 or "insufficient_balance" in folded:
        return BALANCE_TEXT
    if status in {401, 403}:
        return AUTH_TEXT
    if status == 429 or "rate_limit" in folded:
        return RATE_TEXT
    if status is None or 500 <= status <= 599:
        return UNAVAILABLE_TEXT
    return GENERIC_TEXT


def classify_provider(exc):
    """Return a provider failure, or None when ``exc`` is not one."""
    if isinstance(exc, (TimeoutError, APITimeoutError, httpx.TimeoutException)):
        return ProviderFailure("timeout", TIMEOUT_TEXT, None, None)
    status = code = None
    if isinstance(exc, APIStatusError):
        status = exc.status_code
        code = _provider_code(_body(exc))
    elif isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        code = _provider_code(_body(exc))
    elif isinstance(exc, (APIConnectionError, httpx.TransportError)):
        status = code = None
    else:
        return None
    return ProviderFailure("provider_error", _text(status, code), status, code)
