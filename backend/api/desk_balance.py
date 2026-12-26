"""Binance USDⓈ-M read-only account balance snapshots and desk balance API."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from math import isfinite
from typing import Any, Literal

from pydantic import BaseModel

from backend.exchange.binance_client import (
    BinanceReadOnlyClient,
    create_binance_client,
)
from backend.exchange.key_store import Credentials, ExchangeKeyStore

log = logging.getLogger(__name__)

BalanceRange = Literal["24h", "7d", "30d"]
BALANCE_RANGES: dict[BalanceRange, timedelta] = {
    "24h": timedelta(hours=24),
    "7d": timedelta(days=7),
    "30d": timedelta(days=30),
}
BALANCE_SNAPSHOT_INTERVAL_SECONDS = 300
BALANCE_STATUS_REDIS_KEY = "api:desk:balance:status:v1"
BALANCE_STATUS_REDIS_TTL = 3600
BALANCE_TIMEOUT_SQL = "SET LOCAL statement_timeout = '3s'"
BALANCE_MAX_CHART_POINTS = 180

BALANCE_TABLE_EXISTS_SQL = (
    "SELECT to_regclass('bn.account_balance_snapshots') IS NOT NULL"
)

INSERT_BALANCE_SNAPSHOT_SQL = """
INSERT INTO bn.account_balance_snapshots
    (time, exchange, env, wallet, upl, equity, available)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (exchange, env, time) DO UPDATE SET
    wallet = EXCLUDED.wallet,
    upl = EXCLUDED.upl,
    equity = EXCLUDED.equity,
    available = EXCLUDED.available
"""

SELECT_BALANCE_RANGE_SQL = """
SELECT time, wallet, upl, equity, available
FROM bn.account_balance_snapshots
WHERE exchange = $1
  AND env = $2
  AND time >= $3::timestamptz
  AND time <= $4::timestamptz
ORDER BY time ASC
LIMIT 10000
"""

SELECT_BALANCE_LATEST_SQL = """
SELECT time, wallet, upl, equity, available
FROM bn.account_balance_snapshots
WHERE exchange = $1
  AND env = $2
ORDER BY time DESC
LIMIT 1
"""


class BalancePoint(BaseModel):
    time: datetime
    wallet: float | None = None
    upl: float | None = None
    equity: float | None = None
    available: float | None = None


class DeskBalanceResponse(BaseModel):
    exchange: Literal["binance"] = "binance"
    range: BalanceRange = "24h"
    status: str = "ok"
    configured: bool = False
    latest: BalancePoint | None = None
    change_usdt: float | None = None
    change_pct: float | None = None
    points: list[BalancePoint] = []


def _finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if isfinite(num) else None


def downsample_balance_points(
    points: Sequence[BalancePoint], max_points: int = BALANCE_MAX_CHART_POINTS
) -> list[BalancePoint]:
    """Uniformly downsample ordered points to at most max_points, keeping endpoints."""
    total = len(points)
    limit = max(2, int(max_points))
    if total <= limit:
        return list(points)
    step = (total - 1) / (limit - 1)
    indices = [round(i * step) for i in range(limit)]
    indices[0] = 0
    indices[-1] = total - 1
    seen: set[int] = set()
    out: list[BalancePoint] = []
    for idx in indices:
        if idx not in seen:
            seen.add(idx)
            out.append(points[idx])
    return out


def compute_balance_change(
    points: Sequence[BalancePoint], latest: BalancePoint | None
) -> tuple[float | None, float | None]:
    """Compute (change_usdt, change_pct) from first to last equity in range."""
    equities = [p.equity for p in points if p.equity is not None]
    if not equities:
        return None, None
    start_eq = equities[0]
    end_eq = (
        latest.equity
        if latest is not None and latest.equity is not None
        else equities[-1]
    )
    delta = end_eq - start_eq
    pct = (delta / start_eq) if start_eq > 0 else None
    return delta, pct


async def _write_balance_status(
    redis: Any, *, ok: bool, error: str | None, at: datetime
) -> None:
    if redis is None:
        return
    payload = json.dumps(
        {"ok": ok, "error": error, "at": at.isoformat()},
        ensure_ascii=False,
    )
    try:
        await redis.set(BALANCE_STATUS_REDIS_KEY, payload, ex=BALANCE_STATUS_REDIS_TTL)
    except Exception:
        log.debug("Failed to cache balance snapshot status in Redis", exc_info=True)


async def _read_balance_status(redis: Any) -> dict[str, Any] | None:
    if redis is None:
        return None
    try:
        raw = await redis.get(BALANCE_STATUS_REDIS_KEY)
    except Exception:
        return None
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _load_binance_keys(settings: Any) -> Credentials | None:
    try:
        record = ExchangeKeyStore(settings.ai_store()).load("binance", "live")
    except Exception:
        log.warning("Failed to load Binance keys from key store", exc_info=True)
        return None
    return record.keys if record is not None else None


async def capture_binance_balance_snapshot(
    settings: Any,
    pool: Any,
    redis: Any = None,
    *,
    now: datetime | None = None,
    client_factory: Callable[[Any, Credentials, str], BinanceReadOnlyClient]
    | None = None,
) -> dict[str, Any]:
    """Capture one read-only Binance futures balance snapshot if keys exist.

    Never raises: errors are logged and stored as status in Redis.
    """
    ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    keys = _load_binance_keys(settings)
    if keys is None:
        return {"status": "no_keys"}

    factory = client_factory or create_binance_client
    try:
        client = factory(settings, keys, "live")
        snap = await client.fetch_futures_balance()
    except Exception as exc:
        err = f"{str(exc).strip() or type(exc).__name__}"[:180]
        log.warning("Binance balance snapshot fetch failed: %s", err)
        await _write_balance_status(redis, ok=False, error=err, at=ts)
        return {"status": "error", "error": err}

    if pool is None:
        err = "数据库暂不可用"
        log.warning("Binance balance snapshot skipped: database pool unavailable")
        await _write_balance_status(redis, ok=False, error=err, at=ts)
        return {"status": "error", "error": err}

    snap_time = ts.replace(second=0, microsecond=0)
    try:
        if hasattr(pool, "acquire"):
            async with pool.acquire(timeout=3) as conn:
                await _store_snapshot(conn, snap_time, snap)
        else:
            await _store_snapshot(pool, snap_time, snap)
    except Exception as exc:
        err = f"{type(exc).__name__}: {str(exc).strip()}"[:180]
        log.warning("Binance balance snapshot DB write failed: %s", err)
        await _write_balance_status(redis, ok=False, error=err, at=ts)
        return {"status": "error", "error": err}

    await _write_balance_status(redis, ok=True, error=None, at=ts)
    return {"status": "ok", "time": snap_time.isoformat(), **snap}


async def _store_snapshot(conn: Any, snap_time: datetime, snap: dict[str, Any]) -> None:
    async with conn.transaction():
        await conn.execute(BALANCE_TIMEOUT_SQL)
        exists = await conn.fetchval(BALANCE_TABLE_EXISTS_SQL)
        if not exists:
            return
        await conn.execute(
            INSERT_BALANCE_SNAPSHOT_SQL,
            snap_time,
            "binance",
            "live",
            _finite(snap.get("wallet")),
            _finite(snap.get("upl")),
            _finite(snap.get("equity")),
            _finite(snap.get("available")),
        )


async def balance_snapshot_loop(
    app: Any, *, interval_seconds: float = BALANCE_SNAPSHOT_INTERVAL_SECONDS
) -> None:
    """Periodic 5-minute Binance balance snapshot task inside API lifespan."""
    while True:
        try:
            settings = app.state.settings
            database = getattr(app.state, "database", None)
            pool = getattr(database, "pool", None)
            redis_client = getattr(app.state, "redis", None)
            redis_conn = (
                redis_client.connection()
                if redis_client is not None and hasattr(redis_client, "connection")
                else None
            )
            await capture_binance_balance_snapshot(settings, pool, redis_conn)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.warning("Unexpected error in balance_snapshot_loop", exc_info=True)
        await asyncio.sleep(interval_seconds)


async def read_desk_balance(
    settings: Any,
    db: Any,
    redis: Any,
    range_key: BalanceRange = "24h",
    *,
    now: datetime | None = None,
) -> DeskBalanceResponse:
    """Read bounded Binance balance curve + latest point + status for the desk."""
    keys = _load_binance_keys(settings)
    if keys is None:
        return DeskBalanceResponse(
            range=range_key,
            status="未填写币安密钥",
            configured=False,
            latest=None,
            change_usdt=None,
            change_pct=None,
            points=[],
        )

    as_of = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    start = as_of - BALANCE_RANGES[range_key]

    rows: list[Any] = []
    latest_row: Any = None
    db_error: str | None = None
    try:
        async with db.transaction(isolation="repeatable_read", readonly=True):
            await db.execute(BALANCE_TIMEOUT_SQL)
            has_table = await db.fetchval(BALANCE_TABLE_EXISTS_SQL)
            if has_table:
                rows = await db.fetch(
                    SELECT_BALANCE_RANGE_SQL,
                    "binance",
                    "live",
                    start,
                    as_of,
                    timeout=3,
                )
                latest_row = await db.fetchrow(
                    SELECT_BALANCE_LATEST_SQL,
                    "binance",
                    "live",
                    timeout=3,
                )
    except Exception as exc:
        db_error = f"{type(exc).__name__}: {str(exc).strip()}"[:140]
        log.warning("Failed to query bn.account_balance_snapshots: %s", db_error)

    raw_points = [
        BalancePoint(
            time=row["time"],
            wallet=_finite(row["wallet"]),
            upl=_finite(row["upl"]),
            equity=_finite(row["equity"]),
            available=_finite(row["available"]),
        )
        for row in rows
    ]
    latest = (
        BalancePoint(
            time=latest_row["time"],
            wallet=_finite(latest_row["wallet"]),
            upl=_finite(latest_row["upl"]),
            equity=_finite(latest_row["equity"]),
            available=_finite(latest_row["available"]),
        )
        if latest_row is not None
        else (raw_points[-1] if raw_points else None)
    )
    change_usdt, change_pct = compute_balance_change(raw_points, latest)
    points = downsample_balance_points(raw_points)

    status = "ok"
    if db_error:
        status = f"读取失败: {db_error}"
    else:
        cached_status = await _read_balance_status(redis)
        if cached_status and cached_status.get("ok") is False:
            err_msg = str(cached_status.get("error") or "未知错误").strip()
            status = f"读取失败: {err_msg}"

    return DeskBalanceResponse(
        range=range_key,
        status=status,
        configured=True,
        latest=latest,
        change_usdt=change_usdt,
        change_pct=change_pct,
        points=points,
    )
