"""Read-only AI status and quota panel data for the desk.

Reads host-published Redis keys for Claude subscription (`ai:status:claude`) and
Gemini agy agents (`ai:status:gemini`), and optionally queries DeepSeek's
server-side balance endpoint when a DeepSeek API key is configured.
Never exposes API keys, tokens, or container access to host tools.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from math import isfinite
from typing import Any, Literal

import httpx
from pydantic import BaseModel

from backend.config.key_store import AIConfig

log = logging.getLogger(__name__)

AI_STATUS_CLAUDE_KEY = "ai:status:claude"
AI_STATUS_GEMINI_KEY = "ai:status:gemini"
DEEPSEEK_BALANCE_CACHE_KEY = "api:desk:ai:deepseek_balance:v1"
DEEPSEEK_BALANCE_CACHE_TTL = 600
DEEPSEEK_BALANCE_URL = "https://api.deepseek.com/user/balance"
CLAUDE_STALE_AGE = timedelta(minutes=40)
GEMINI_STALE_AGE = timedelta(minutes=5)
DEFAULT_GEMINI_AGENTS: tuple[str, ...] = (
    "advisor",
    "writer2",
    "writer3",
    "antigravity",
)
UNQUERYABLE_QUOTA_TEXT = "额度无法直接查询"


class AIAgentState(BaseModel):
    name: str
    status: str = "offline"


class AIProviderStatus(BaseModel):
    id: Literal["claude", "gemini", "deepseek"]
    name: str
    subtitle: str
    roles: list[str]
    models: list[str] = []
    state: str
    state_label: str
    quota_text: str
    calls_today: int | None = None
    last_call_at: str | None = None
    last_success_at: str | None = None
    last_limit_at: str | None = None
    last_limit_reset: str | None = None
    agents: list[AIAgentState] = []
    balance: float | None = None
    currency: str | None = None
    updated_at: str | None = None
    detail: str | None = None


class DeskAIStatusResponse(BaseModel):
    as_of: datetime
    providers: list[AIProviderStatus]


def _parse_iso(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return (
        dt.replace(tzinfo=timezone.utc)
        if dt.tzinfo is None
        else dt.astimezone(timezone.utc)
    )


def _finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if isfinite(num) else None


def _load_json_dict(raw: Any) -> dict[str, Any] | None:
    if not raw:
        return None
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str):
        return None
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def parse_claude_redis_status(raw: Any, *, now: datetime) -> AIProviderStatus:
    """Parse host-published ai:status:claude JSON into an AIProviderStatus."""
    doc = _load_json_dict(raw)
    base_roles = ["周期审核", "写报告", "报告审核"]
    if not doc:
        return AIProviderStatus(
            id="claude",
            name="Claude",
            subtitle="订阅 · 主机后台",
            roles=base_roles,
            models=[],
            state="offline",
            state_label="暂无心跳",
            quota_text=UNQUERYABLE_QUOTA_TEXT,
            calls_today=None,
            detail="等待主机后台上报状态",
        )

    updated_at_dt = _parse_iso(doc.get("updated_at"))
    stale = updated_at_dt is not None and (now - updated_at_dt) > CLAUDE_STALE_AGE
    raw_state = str(doc.get("state") or "sleeping").strip().lower()
    if stale:
        state = "offline"
        state_label = "心跳超时"
    elif raw_state == "running":
        state = "running"
        state_label = "运行中"
    elif raw_state == "rate_limited":
        state = "rate_limited"
        state_label = "触发上限·休眠"
    elif raw_state == "stopped":
        state = "offline"
        state_label = "已停止"
    else:
        state = "sleeping"
        state_label = "待命休眠"

    models_obj = doc.get("models")
    models: list[str] = []
    if isinstance(models_obj, dict):
        writer = str(models_obj.get("writer") or "").strip()
        auditor = str(models_obj.get("auditor") or "").strip()
        if writer:
            models.append(f"写: {writer}")
        if auditor:
            models.append(f"审: {auditor}")

    today_utc = now.astimezone(timezone.utc).strftime("%Y-%m-%d")
    calls_date = str(doc.get("calls_date") or "")
    raw_calls = doc.get("calls_today")
    if isinstance(raw_calls, (int, float)) and not isinstance(raw_calls, bool):
        calls_today = int(raw_calls) if calls_date == today_utc else 0
    else:
        calls_today = 0

    last_call_at = (
        str(doc["last_call_at"]) if isinstance(doc.get("last_call_at"), str) else None
    )
    last_success_at = (
        str(doc["last_success_at"])
        if isinstance(doc.get("last_success_at"), str)
        else None
    )
    last_limit_at = (
        str(doc["last_limit_at"]) if isinstance(doc.get("last_limit_at"), str) else None
    )
    last_limit_reset = (
        str(doc["last_limit_reset"]).strip()[:120]
        if isinstance(doc.get("last_limit_reset"), str)
        and doc["last_limit_reset"].strip()
        else None
    )

    return AIProviderStatus(
        id="claude",
        name="Claude",
        subtitle="订阅 · 主机后台",
        roles=base_roles,
        models=models,
        state=state,
        state_label=state_label,
        quota_text=UNQUERYABLE_QUOTA_TEXT,
        calls_today=max(0, calls_today),
        last_call_at=last_call_at,
        last_success_at=last_success_at,
        last_limit_at=last_limit_at,
        last_limit_reset=last_limit_reset,
        updated_at=updated_at_dt.isoformat() if updated_at_dt else None,
    )


def parse_gemini_redis_status(raw: Any, *, now: datetime) -> AIProviderStatus:
    """Parse host-published ai:status:gemini JSON into an AIProviderStatus."""
    doc = _load_json_dict(raw)
    base_roles = ["顾问", "写手"]
    if not doc:
        return AIProviderStatus(
            id="gemini",
            name="Gemini",
            subtitle="agy · 顾问 / 写手",
            roles=base_roles,
            models=[],
            state="offline",
            state_label="暂无心跳",
            quota_text=UNQUERYABLE_QUOTA_TEXT,
            agents=[
                AIAgentState(name=a, status="offline") for a in DEFAULT_GEMINI_AGENTS
            ],
            detail="等待主机上报代理状态",
        )

    updated_at_dt = _parse_iso(doc.get("updated_at"))
    stale = updated_at_dt is not None and (now - updated_at_dt) > GEMINI_STALE_AGE
    raw_agents = doc.get("agents")
    agents: list[AIAgentState] = []
    if isinstance(raw_agents, list):
        for entry in raw_agents:
            if not isinstance(entry, dict):
                continue
            name = str(entry.get("name") or "").strip()
            if not name:
                continue
            st = str(entry.get("status") or "offline").strip().lower()
            agents.append(AIAgentState(name=name, status="offline" if stale else st))
    if not agents:
        agents = [AIAgentState(name=a, status="offline") for a in DEFAULT_GEMINI_AGENTS]

    working = sum(1 for a in agents if a.status == "working")
    blocked = sum(1 for a in agents if a.status == "blocked")
    online = sum(1 for a in agents if a.status not in ("offline", "unknown"))

    if stale or online == 0:
        state = "offline"
        state_label = "离线" if not stale else "心跳超时"
    elif blocked > 0:
        state = "blocked"
        state_label = f"{blocked} 个阻塞"
    elif working > 0:
        state = "running"
        state_label = f"{working}/{len(agents)} 工作中"
    else:
        state = "idle"
        state_label = f"{online}/{len(agents)} 待命"

    return AIProviderStatus(
        id="gemini",
        name="Gemini",
        subtitle="agy · 顾问 / 写手",
        roles=base_roles,
        models=[],
        state=state,
        state_label=state_label,
        quota_text=UNQUERYABLE_QUOTA_TEXT,
        agents=agents,
        updated_at=updated_at_dt.isoformat() if updated_at_dt else None,
    )


def parse_deepseek_balance_payload(
    payload: Any,
) -> tuple[float | None, str | None, bool]:
    """Extract (total_balance, currency, is_available) from DeepSeek balance JSON."""
    if not isinstance(payload, dict):
        return None, None, False
    available = bool(payload.get("is_available"))
    infos = payload.get("balance_infos")
    if isinstance(infos, list) and infos:
        preferred = next(
            (
                item
                for item in infos
                if isinstance(item, dict)
                and str(item.get("currency") or "").upper() in ("CNY", "USD")
            ),
            infos[0] if isinstance(infos[0], dict) else None,
        )
        if isinstance(preferred, dict):
            bal = _finite(preferred.get("total_balance"))
            ccy = str(preferred.get("currency") or "").strip().upper() or None
            return bal, ccy, available
    return None, None, available


async def fetch_deepseek_status(
    config: AIConfig | None,
    redis: Any,
    *,
    now: datetime,
    transport: httpx.AsyncBaseTransport | None = None,
) -> AIProviderStatus:
    """Query DeepSeek balance server-side (10 min Redis cache) if key is configured."""
    base_roles = ["特征分析"]
    if config is None or config.provider != "deepseek":
        return AIProviderStatus(
            id="deepseek",
            name="DeepSeek",
            subtitle="API · 按量计费",
            roles=base_roles,
            models=[],
            state="unconfigured",
            state_label="未配置",
            quota_text="未配置",
        )

    models = [config.model] if config.model else []
    cached = None
    if redis is not None:
        try:
            cached = _load_json_dict(await redis.get(DEEPSEEK_BALANCE_CACHE_KEY))
        except Exception:
            cached = None

    if cached is not None:
        bal = _finite(cached.get("balance"))
        ccy = str(cached.get("currency") or "").strip() or None
        err = str(cached.get("error") or "").strip() or None
        if err:
            return AIProviderStatus(
                id="deepseek",
                name="DeepSeek",
                subtitle="API · 按量计费",
                roles=base_roles,
                models=models,
                state="error",
                state_label="读取失败",
                quota_text=f"读取失败: {err}",
                updated_at=cached.get("updated_at"),
            )
        quota_text = (
            f"{bal:.2f} {ccy or ''}".strip() if bal is not None else "余额未知"
        )
        return AIProviderStatus(
            id="deepseek",
            name="DeepSeek",
            subtitle="API · 按量计费",
            roles=base_roles,
            models=models,
            state="configured",
            state_label="已配置",
            quota_text=quota_text,
            balance=bal,
            currency=ccy,
            updated_at=cached.get("updated_at"),
        )

    api_key = config.api_key.get_secret_value()
    err_text: str | None = None
    bal: float | None = None
    ccy: str | None = None
    try:
        async with httpx.AsyncClient(timeout=5.0, transport=transport) as client:
            resp = await client.get(
                DEEPSEEK_BALANCE_URL,
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "Accept": "application/json",
                },
            )
        if resp.status_code != 200:
            err_text = f"HTTP {resp.status_code}"
        else:
            bal, ccy, _ = parse_deepseek_balance_payload(resp.json())
            if bal is None:
                err_text = "响应缺少余额字段"
    except (httpx.HTTPError, ValueError, OSError) as exc:
        err_text = type(exc).__name__
        log.warning("DeepSeek balance check failed: %s", err_text)

    updated_iso = now.astimezone(timezone.utc).isoformat()
    cache_doc = {
        "balance": bal,
        "currency": ccy,
        "error": err_text,
        "updated_at": updated_iso,
    }
    if redis is not None:
        try:
            await redis.set(
                DEEPSEEK_BALANCE_CACHE_KEY,
                json.dumps(cache_doc, ensure_ascii=False),
                ex=DEEPSEEK_BALANCE_CACHE_TTL,
            )
        except Exception:
            log.debug("Failed to cache DeepSeek balance in Redis", exc_info=True)

    if err_text:
        return AIProviderStatus(
            id="deepseek",
            name="DeepSeek",
            subtitle="API · 按量计费",
            roles=base_roles,
            models=models,
            state="error",
            state_label="读取失败",
            quota_text=f"读取失败: {err_text}",
            updated_at=updated_iso,
        )

    quota_text = f"{bal:.2f} {ccy or ''}".strip() if bal is not None else "余额未知"
    return AIProviderStatus(
        id="deepseek",
        name="DeepSeek",
        subtitle="API · 按量计费",
        roles=base_roles,
        models=models,
        state="configured",
        state_label="已配置",
        quota_text=quota_text,
        balance=bal,
        currency=ccy,
        updated_at=updated_iso,
    )


async def read_desk_ai_status(
    settings: Any,
    redis: Any,
    *,
    now: datetime | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> DeskAIStatusResponse:
    """Assemble Claude, Gemini, and DeepSeek statuses for the desk AI panel."""
    as_of = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    claude_raw = None
    gemini_raw = None
    if redis is not None:
        try:
            claude_raw = await redis.get(AI_STATUS_CLAUDE_KEY)
        except Exception:
            claude_raw = None
        try:
            gemini_raw = await redis.get(AI_STATUS_GEMINI_KEY)
        except Exception:
            gemini_raw = None

    claude = parse_claude_redis_status(claude_raw, now=as_of)
    gemini = parse_gemini_redis_status(gemini_raw, now=as_of)

    try:
        ai_cfg = settings.ai_config()
    except Exception:
        ai_cfg = None
    deepseek = await fetch_deepseek_status(
        ai_cfg, redis, now=as_of, transport=transport
    )
    return DeskAIStatusResponse(as_of=as_of, providers=[claude, gemini, deepseek])
