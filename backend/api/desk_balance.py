"""Multi-exchange read-only account balance snapshots (60s) and desk balance API.

Strictly read-only toward every exchange: zero write endpoints, zero order code.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from math import isfinite
from typing import Any, Literal

from pydantic import BaseModel

from backend.exchange.binance_client import create_binance_client
from backend.exchange.contracts import ExchangeError
from backend.exchange.key_store import Credentials, ExchangeKeyStore, SavedExchangeKeys
from backend.exchange.okx_adapter import OkxAdapter
from backend.exchange.okx_keys import OkxKeys

log = logging.getLogger(__name__)

BalanceRange = Literal["24h", "7d", "30d"]
BALANCE_RANGES: dict[BalanceRange, timedelta] = {
    "24h": timedelta(hours=24),
    "7d": timedelta(days=7),
    "30d": timedelta(days=30),
}
BALANCE_BUCKET_SECONDS: dict[BalanceRange, int] = {
    "24h": 300,  # 5 min -> <= 288 buckets
    "7d": 2400,  # 40 min -> <= 252 buckets
    "30d": 9000,  # 150 min -> <= 288 buckets
}
BALANCE_FINE_SPAN_SECONDS = 300 * 60  # <= 5 hours -> exact 60s resolution
BALANCE_SNAPSHOT_INTERVAL_SECONDS = 60
BALANCE_FETCH_TIMEOUT_SECONDS = 8.0
BALANCE_REMOVED_GRACE = timedelta(minutes=15)
BALANCE_STATUS_REDIS_PREFIX = "api:desk:balance:status:v2:"
BALANCE_STATUS_REDIS_TTL = 3600
BALANCE_TIMEOUT_SQL = "SET LOCAL statement_timeout = '3s'"

_IPV4_RE = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
_IPV6_RE = re.compile(r"\b(?:[0-9a-fA-F]{0,4}:){2,7}[0-9a-fA-F]{0,4}\b")
_LONG_TOKEN_RE = re.compile(r"[A-Za-z0-9+/_-]{16,}=*")
_UID_RE = re.compile(r"\buid\s*[:=#]?\s*[0-9A-Za-z_-]+", re.IGNORECASE)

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

SELECT_EXCHANGE_BOUNDS_SQL = """
SELECT
    e.ex AS exchange,
    first_s.time AS first_time,
    last_s.time AS last_time,
    last_s.equity AS last_equity,
    last_s.available AS last_available,
    last_s.upl AS last_upl,
    last_s.wallet AS last_wallet
FROM unnest($1::text[]) AS e(ex)
LEFT JOIN LATERAL (
    SELECT time
    FROM bn.account_balance_snapshots
    WHERE exchange = e.ex
      AND env = 'live'
      AND equity IS NOT NULL
    ORDER BY time ASC
    LIMIT 1
) first_s ON TRUE
LEFT JOIN LATERAL (
    SELECT time, equity, available, upl, wallet
    FROM bn.account_balance_snapshots
    WHERE exchange = e.ex
      AND env = 'live'
      AND equity IS NOT NULL
    ORDER BY time DESC
    LIMIT 1
) last_s ON TRUE
"""

SELECT_EXCHANGE_RANGE_FIRST_LAST_SQL = """
WITH windows AS (
    SELECT ex, first_t, until_t
    FROM unnest($1::text[], $2::timestamptz[], $3::timestamptz[])
         AS w(ex, first_t, until_t)
)
SELECT
    w.ex AS exchange,
    first_r.equity AS first_equity,
    first_r.time AS first_time,
    last_r.equity AS last_equity,
    last_r.time AS last_time
FROM windows w
LEFT JOIN LATERAL (
    SELECT time, equity
    FROM bn.account_balance_snapshots
    WHERE exchange = w.ex
      AND env = 'live'
      AND equity IS NOT NULL
      AND time >= greatest($4::timestamptz, w.first_t)
      AND time <= least($5::timestamptz, coalesce(w.until_t, $5::timestamptz))
    ORDER BY time ASC
    LIMIT 1
) first_r ON TRUE
LEFT JOIN LATERAL (
    SELECT time, equity
    FROM bn.account_balance_snapshots
    WHERE exchange = w.ex
      AND env = 'live'
      AND equity IS NOT NULL
      AND time >= greatest($4::timestamptz, w.first_t)
      AND time <= least($5::timestamptz, coalesce(w.until_t, $5::timestamptz))
    ORDER BY time DESC
    LIMIT 1
) last_r ON TRUE
"""

SELECT_TOTAL_BALANCE_BUCKETED_SQL = """
WITH windows AS (
    SELECT ex, first_t, until_t
    FROM unnest($1::text[], $2::timestamptz[], $3::timestamptz[])
         AS w(ex, first_t, until_t)
),
raw_snaps AS (
    SELECT s.time, s.exchange, s.equity, s.available, s.upl, s.wallet
    FROM bn.account_balance_snapshots s
    JOIN windows w ON w.ex = s.exchange
    WHERE s.env = 'live'
      AND s.equity IS NOT NULL
      AND s.time >= greatest($4::timestamptz, w.first_t)
      AND s.time <= least($5::timestamptz, coalesce(w.until_t, $5::timestamptz))
),
per_min AS (
    SELECT
        r.time,
        count(*) AS present_cnt,
        sum(r.equity) AS total_equity,
        CASE WHEN bool_and(r.available IS NOT NULL) THEN sum(r.available) END
            AS total_available,
        CASE WHEN bool_and(r.upl IS NOT NULL) THEN sum(r.upl) END AS total_upl,
        CASE WHEN bool_and(r.wallet IS NOT NULL) THEN sum(r.wallet) END
            AS total_wallet
    FROM raw_snaps r
    GROUP BY r.time
),
complete_min AS (
    SELECT
        p.time,
        p.total_equity AS equity,
        p.total_available AS available,
        p.total_upl AS upl,
        p.total_wallet AS wallet
    FROM per_min p
    WHERE p.present_cnt = (
        SELECT count(*)
        FROM windows w
        WHERE w.first_t <= p.time
          AND (w.until_t IS NULL OR p.time <= w.until_t)
    )
),
bounds AS (
    SELECT min(equity) AS lo, max(equity) AS hi
    FROM complete_min
),
with_bucket AS (
    SELECT
        floor(extract(epoch FROM c.time) / $6::double precision)::bigint
            AS bucket_idx,
        c.time,
        c.equity,
        c.available,
        c.upl,
        c.wallet
    FROM complete_min c
),
bucketed AS (
    SELECT DISTINCT ON (bucket_idx)
        bucket_idx,
        time,
        equity,
        available,
        upl,
        wallet
    FROM with_bucket
    ORDER BY bucket_idx ASC, time DESC
)
SELECT
    b.bucket_idx,
    b.time,
    b.equity,
    b.available,
    b.upl,
    b.wallet,
    bd.lo,
    bd.hi
FROM bucketed b
CROSS JOIN bounds bd
ORDER BY b.time ASC
"""


class BalancePoint(BaseModel):
    time: datetime
    wallet: float | None = None
    upl: float | None = None
    equity: float | None = None
    available: float | None = None


class ExchangeBalanceItem(BaseModel):
    id: str
    name: str
    configured: bool = False
    equity: float | None = None
    available: float | None = None
    upl: float | None = None
    time: datetime | None = None
    status: str = "unconfigured"
    error: str | None = None


class DeskBalanceResponse(BaseModel):
    exchange: Literal["all"] = "all"
    range: BalanceRange = "24h"
    status: str = "ok"
    configured: bool = False
    latest: BalancePoint | None = None
    lo: float | None = None
    hi: float | None = None
    change_usdt: float | None = None
    change_pct: float | None = None
    points: list[BalancePoint] = []
    exchanges: list[ExchangeBalanceItem] = []


BalanceFetcher = Callable[[Any, Credentials], Awaitable[dict[str, float | None]]]


@dataclass(frozen=True)
class BalanceExchangeSpec:
    """Registry entry for one read-only live balance source."""

    id: str
    name: str
    fetch_balance: BalanceFetcher


def _finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if isfinite(num) else None


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def floor_minute(dt: datetime) -> datetime:
    return _to_utc(dt).replace(second=0, microsecond=0)


async def _fetch_okx_balance(
    settings: Any, keys: Credentials
) -> dict[str, float | None]:
    okx_url = getattr(settings, "okx_rest_url", "https://www.okx.com")
    adapter = OkxAdapter(
        okx_url,
        OkxKeys(**keys),
        "live",
        allow_live_writes=False,
        venue="okx",
    )
    bal = await adapter.balance()
    equity = _finite(bal.get("total_eq"))
    if equity is None:
        raise RuntimeError("OKX 返回余额为空")
    return {
        "equity": equity,
        "available": _finite(bal.get("avail_usdt")),
        "upl": _finite(bal.get("upl")),
        "wallet": None,
    }


async def _fetch_binance_balance(
    settings: Any, keys: Credentials
) -> dict[str, float | None]:
    client = create_binance_client(settings, keys, "live")
    snap = await client.fetch_futures_balance()
    equity = _finite(snap.get("equity"))
    if equity is None:
        raise RuntimeError("币安返回余额为空")
    return {
        "equity": equity,
        "available": _finite(snap.get("available")),
        "upl": _finite(snap.get("upl")),
        "wallet": _finite(snap.get("wallet")),
    }


# Small registry: adding a third exchange is one BalanceExchangeSpec entry.
BALANCE_EXCHANGES: tuple[BalanceExchangeSpec, ...] = (
    BalanceExchangeSpec(id="okx", name="OKX", fetch_balance=_fetch_okx_balance),
    BalanceExchangeSpec(
        id="binance", name="币安", fetch_balance=_fetch_binance_balance
    ),
)


def _extract_secret_values(saved: SavedExchangeKeys | None) -> list[str]:
    if saved is None:
        return []
    out: list[str] = []
    for raw in saved.keys.values():
        val = (
            raw.get_secret_value()
            if hasattr(raw, "get_secret_value")
            else str(raw or "")
        )
        if isinstance(val, str) and len(val) >= 4:
            out.append(val)
    for extra in (saved.uid, saved.ip):
        if isinstance(extra, str) and extra.strip():
            out.append(extra.strip())
    return sorted(set(out), key=len, reverse=True)


def sanitize_balance_error(
    exc: BaseException,
    *,
    saved: SavedExchangeKeys | None = None,
) -> str:
    """Return a short error string guaranteed free of keys, secrets, uid, and IP."""
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError)):
        return "请求超时"
    if isinstance(exc, ExchangeError) and getattr(exc, "auth_error", False):
        return "密钥认证失败"
    raw = str(exc).strip() or type(exc).__name__
    for secret in _extract_secret_values(saved):
        raw = raw.replace(secret, "")
    raw = _UID_RE.sub("", raw)
    raw = _IPV4_RE.sub("", raw)
    raw = _IPV6_RE.sub("", raw)
    raw = _LONG_TOKEN_RE.sub("", raw)
    raw = re.sub(r"\s+", " ", raw).strip(" :;,.-")
    if not raw:
        return "读取失败"
    return raw[:100]


def _status_redis_key(exchange_id: str) -> str:
    return f"{BALANCE_STATUS_REDIS_PREFIX}{exchange_id}"


async def clear_exchange_balance_status(redis: Any, exchange_id: str) -> None:
    """Clear cached balance status in Redis for one exchange (okx, binance, etc.)."""
    if redis is None or not isinstance(exchange_id, str) or not exchange_id:
        return
    try:
        await redis.delete(_status_redis_key(exchange_id))
    except Exception:
        log.debug(
            "Failed to clear balance status cache for %s",
            exchange_id,
            exc_info=True,
        )


async def _write_exchange_status(
    redis: Any,
    exchange_id: str,
    *,
    ok: bool,
    error: str | None,
    at: datetime,
) -> None:
    if redis is None:
        return
    payload = json.dumps(
        {"ok": ok, "error": error, "at": _to_utc(at).isoformat()},
        ensure_ascii=False,
    )
    try:
        await redis.set(
            _status_redis_key(exchange_id), payload, ex=BALANCE_STATUS_REDIS_TTL
        )
    except Exception:
        log.debug(
            "Failed to cache balance status for %s in Redis",
            exchange_id,
            exc_info=True,
        )


async def _read_exchange_status(redis: Any, exchange_id: str) -> dict[str, Any] | None:
    if redis is None:
        return None
    try:
        raw = await redis.get(_status_redis_key(exchange_id))
    except Exception:
        return None
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _load_saved_live_keys(
    settings: Any,
    registry: Sequence[BalanceExchangeSpec] = BALANCE_EXCHANGES,
) -> dict[str, SavedExchangeKeys | None]:
    result: dict[str, SavedExchangeKeys | None] = {}
    try:
        key_store = ExchangeKeyStore(settings.ai_store())
    except Exception:
        log.warning("Failed to open ExchangeKeyStore", exc_info=True)
        return {spec.id: None for spec in registry}
    for spec in registry:
        try:
            result[spec.id] = key_store.load(spec.id, "live")
        except Exception:
            log.warning("Failed to load live keys for %s", spec.id, exc_info=True)
            result[spec.id] = None
    return result


async def _store_exchange_snapshot(
    pool: Any,
    snap_time: datetime,
    exchange_id: str,
    snap: Mapping[str, float | None],
) -> None:
    async def _write(conn: Any) -> None:
        async with conn.transaction():
            await conn.execute(BALANCE_TIMEOUT_SQL)
            exists = await conn.fetchval(BALANCE_TABLE_EXISTS_SQL)
            if not exists:
                return
            await conn.execute(
                INSERT_BALANCE_SNAPSHOT_SQL,
                snap_time,
                exchange_id,
                "live",
                _finite(snap.get("wallet")),
                _finite(snap.get("upl")),
                _finite(snap.get("equity")),
                _finite(snap.get("available")),
            )

    if hasattr(pool, "acquire"):
        async with pool.acquire(timeout=3) as conn:
            await _write(conn)
    else:
        await _write(pool)


async def capture_all_balance_snapshots(
    settings: Any,
    pool: Any,
    redis: Any = None,
    *,
    now: datetime | None = None,
    registry: Sequence[BalanceExchangeSpec] = BALANCE_EXCHANGES,
    fetchers: Mapping[str, BalanceFetcher] | None = None,
    timeout_seconds: float = BALANCE_FETCH_TIMEOUT_SECONDS,
) -> dict[str, dict[str, Any]]:
    """Capture one 60s snapshot concurrently for all exchanges with stored LIVE keys.

    All succeeding exchanges are stored under the exact same floored minute.
    One exchange failing never stops another. Never raises.
    """
    ts = _to_utc(now or datetime.now(timezone.utc))
    snap_time = floor_minute(ts)
    saved_map = _load_saved_live_keys(settings, registry)
    connected = [spec for spec in registry if saved_map.get(spec.id) is not None]
    if not connected:
        return {}

    store_lock = asyncio.Lock()

    async def _sample_one(spec: BalanceExchangeSpec) -> tuple[str, dict[str, Any]]:
        saved = saved_map[spec.id]
        assert saved is not None
        fetch_fn = (fetchers or {}).get(spec.id, spec.fetch_balance)
        try:
            snap = await asyncio.wait_for(
                fetch_fn(settings, saved.keys), timeout=timeout_seconds
            )
            equity = _finite(snap.get("equity"))
            if equity is None:
                raise RuntimeError("余额为空")
        except Exception as exc:
            err = sanitize_balance_error(exc, saved=saved)
            log.warning(
                "Balance snapshot fetch failed exchange=%s err=%s", spec.id, err
            )
            await _write_exchange_status(redis, spec.id, ok=False, error=err, at=ts)
            return spec.id, {"status": "error", "error": err}

        if pool is None:
            err = "数据库暂不可用"
            log.warning(
                "Balance snapshot skipped exchange=%s: pool unavailable", spec.id
            )
            await _write_exchange_status(redis, spec.id, ok=False, error=err, at=ts)
            return spec.id, {"status": "error", "error": err}

        try:
            async with store_lock:
                await _store_exchange_snapshot(pool, snap_time, spec.id, snap)
        except Exception as exc:
            err = sanitize_balance_error(exc, saved=saved)
            log.warning(
                "Balance snapshot DB write failed exchange=%s err=%s", spec.id, err
            )
            await _write_exchange_status(redis, spec.id, ok=False, error=err, at=ts)
            return spec.id, {"status": "error", "error": err}

        await _write_exchange_status(redis, spec.id, ok=True, error=None, at=ts)
        return spec.id, {"status": "ok", "time": snap_time.isoformat(), **snap}

    pairs = await asyncio.gather(*(_sample_one(spec) for spec in connected))
    return dict(pairs)


async def balance_snapshot_loop(
    app: Any,
    *,
    interval_seconds: float = BALANCE_SNAPSHOT_INTERVAL_SECONDS,
) -> None:
    """Minute-aligned 60s balance sampling loop: no drift, no overlap."""
    step = max(1.0, float(interval_seconds))
    next_tick: datetime | None = None
    while True:
        try:
            now = datetime.now(timezone.utc)
            if next_tick is not None:
                wait_s = (next_tick - now).total_seconds()
                if wait_s > 0:
                    await asyncio.sleep(wait_s)
                now = datetime.now(timezone.utc)
            settings = app.state.settings
            database = getattr(app.state, "database", None)
            pool = getattr(database, "pool", None)
            redis_client = getattr(app.state, "redis", None)
            redis_conn = (
                redis_client.connection()
                if redis_client is not None and hasattr(redis_client, "connection")
                else None
            )
            await capture_all_balance_snapshots(settings, pool, redis_conn, now=now)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.warning("Unexpected error in balance_snapshot_loop", exc_info=True)
        # Advance to the next exact wall-clock minute boundary (no drift, no pileup).
        after = datetime.now(timezone.utc)
        if step == 60.0:
            next_tick = floor_minute(after) + timedelta(minutes=1)
        else:
            next_tick = after + timedelta(seconds=step)


@dataclass(frozen=True)
class ExchangeWindow:
    exchange: str
    first_time: datetime
    until_time: datetime | None  # None = still connected


def compute_exchange_windows(
    bounds_by_ex: Mapping[str, Mapping[str, Any]],
    has_key_now: Mapping[str, bool],
    *,
    now: datetime,
) -> dict[str, ExchangeWindow]:
    """Compute each exchange's connected window [first_seen, connected_until].

    Connected = from first stored snapshot until key was removed
    (last snapshot older than 15 min AND no live key stored now).
    """
    now_utc = _to_utc(now)
    windows: dict[str, ExchangeWindow] = {}
    for ex_id, row in bounds_by_ex.items():
        first_t = row.get("first_time")
        last_t = row.get("last_time")
        if not isinstance(first_t, datetime) or not isinstance(last_t, datetime):
            continue
        first_utc = _to_utc(first_t)
        last_utc = _to_utc(last_t)
        removed = (not has_key_now.get(ex_id, False)) and (
            now_utc - last_utc > BALANCE_REMOVED_GRACE
        )
        windows[ex_id] = ExchangeWindow(
            exchange=ex_id,
            first_time=first_utc,
            until_time=last_utc if removed else None,
        )
    return windows


def compute_total_balance_change(
    range_first_last: Sequence[Mapping[str, Any]],
) -> tuple[float | None, float | None]:
    """Compute total change = sum_e(last_e - first_e), pct = delta / sum_e(first_e).

    Connecting a new exchange mid-range starts its own (last - first) at 0,
    preventing fake profit; removing an exchange stops its contribution cleanly.
    """
    sum_delta = 0.0
    sum_first = 0.0
    count = 0
    for row in range_first_last:
        first_eq = _finite(row.get("first_equity"))
        last_eq = _finite(row.get("last_equity"))
        if first_eq is None or last_eq is None:
            continue
        sum_delta += last_eq - first_eq
        sum_first += first_eq
        count += 1
    if count == 0:
        return None, None
    pct = (sum_delta / sum_first) if sum_first > 0 else None
    return round(sum_delta, 6), pct


def choose_bucket_seconds(
    range_key: BalanceRange,
    *,
    earliest_in_range: datetime | None,
    latest_in_range: datetime | None,
) -> int:
    if earliest_in_range is not None and latest_in_range is not None:
        span_sec = (
            _to_utc(latest_in_range) - _to_utc(earliest_in_range)
        ).total_seconds()
        if span_sec <= BALANCE_FINE_SPAN_SECONDS:
            return 60
    return BALANCE_BUCKET_SECONDS[range_key]


def build_points_with_gaps(
    bucket_rows: Sequence[Mapping[str, Any]],
    *,
    bucket_seconds: int,
) -> tuple[list[BalancePoint], BalancePoint | None, float | None, float | None]:
    """Convert SQL bucket rows into ordered BalancePoints with gap markers + lo/hi."""
    if not bucket_rows:
        return [], None, None, None

    lo = _finite(bucket_rows[0].get("lo"))
    hi = _finite(bucket_rows[0].get("hi"))
    points: list[BalancePoint] = []
    prev_bucket_idx: int | None = None
    prev_time: datetime | None = None
    last_complete: BalancePoint | None = None

    for row in bucket_rows:
        b_idx = int(row["bucket_idx"])
        t = _to_utc(row["time"])
        pt = BalancePoint(
            time=t,
            wallet=_finite(row.get("wallet")),
            upl=_finite(row.get("upl")),
            equity=_finite(row.get("equity")),
            available=_finite(row.get("available")),
        )
        if (
            prev_bucket_idx is not None
            and prev_time is not None
            and b_idx - prev_bucket_idx > 1
        ):
            points.append(
                BalancePoint(
                    time=prev_time + (t - prev_time) / 2,
                    equity=None,
                )
            )
        points.append(pt)
        if pt.equity is not None:
            last_complete = pt
        prev_bucket_idx = b_idx
        prev_time = t

    if lo is None or hi is None:
        known = [p.equity for p in points if p.equity is not None]
        if known:
            lo = min(known) if lo is None else lo
            hi = max(known) if hi is None else hi

    return points, last_complete, lo, hi


async def read_desk_balance(
    settings: Any,
    db: Any,
    redis: Any,
    range_key: BalanceRange = "24h",
    *,
    now: datetime | None = None,
    registry: Sequence[BalanceExchangeSpec] = BALANCE_EXCHANGES,
) -> DeskBalanceResponse:
    """Read multi-exchange total balance curve, lo/hi, change & exchange statuses."""
    saved_map = _load_saved_live_keys(settings, registry)
    has_key_now = {spec.id: saved_map.get(spec.id) is not None for spec in registry}
    any_configured = any(has_key_now.values())

    if not any_configured:
        return DeskBalanceResponse(
            exchange="all",
            range=range_key,
            status="未连接交易所",
            configured=False,
            latest=None,
            lo=None,
            hi=None,
            change_usdt=None,
            change_pct=None,
            points=[],
            exchanges=[
                ExchangeBalanceItem(
                    id=spec.id,
                    name=spec.name,
                    configured=False,
                    status="unconfigured",
                )
                for spec in registry
            ],
        )

    as_of = _to_utc(now or datetime.now(timezone.utc))
    start = as_of - BALANCE_RANGES[range_key]
    ex_ids = [spec.id for spec in registry]

    bounds_by_ex: dict[str, Mapping[str, Any]] = {}
    range_first_last: list[Mapping[str, Any]] = []
    bucket_rows: list[Mapping[str, Any]] = []
    bucket_seconds = BALANCE_BUCKET_SECONDS[range_key]
    db_error: str | None = None

    if db is None:
        db_error = "数据库暂不可用"
    else:
        try:
            async with db.transaction(readonly=True):
                await db.execute(BALANCE_TIMEOUT_SQL)
                has_table = await db.fetchval(BALANCE_TABLE_EXISTS_SQL)
                if has_table:
                    bound_rows = await db.fetch(
                        SELECT_EXCHANGE_BOUNDS_SQL, ex_ids, timeout=3
                    )
                    for r in bound_rows or ():
                        rm = dict(r)
                        bounds_by_ex[str(rm["exchange"])] = rm

                    windows = compute_exchange_windows(
                        bounds_by_ex, has_key_now, now=as_of
                    )
                    active_windows = [
                        w
                        for w in windows.values()
                        if w.first_time <= as_of
                        and (w.until_time is None or w.until_time >= start)
                    ]
                    if active_windows:
                        w_ex = [w.exchange for w in active_windows]
                        w_first = [w.first_time for w in active_windows]
                        w_until = [w.until_time for w in active_windows]

                        range_first_last = [
                            dict(r)
                            for r in (
                                await db.fetch(
                                    SELECT_EXCHANGE_RANGE_FIRST_LAST_SQL,
                                    w_ex,
                                    w_first,
                                    w_until,
                                    start,
                                    as_of,
                                    timeout=3,
                                )
                                or ()
                            )
                        ]
                        first_ts = [
                            r["first_time"]
                            for r in range_first_last
                            if isinstance(r.get("first_time"), datetime)
                        ]
                        last_ts = [
                            r["last_time"]
                            for r in range_first_last
                            if isinstance(r.get("last_time"), datetime)
                        ]
                        bucket_seconds = choose_bucket_seconds(
                            range_key,
                            earliest_in_range=min(first_ts) if first_ts else None,
                            latest_in_range=max(last_ts) if last_ts else None,
                        )
                        bucket_rows = [
                            dict(r)
                            for r in (
                                await db.fetch(
                                    SELECT_TOTAL_BALANCE_BUCKETED_SQL,
                                    w_ex,
                                    w_first,
                                    w_until,
                                    start,
                                    as_of,
                                    float(bucket_seconds),
                                    timeout=3,
                                )
                                or ()
                            )
                        ]
        except Exception as exc:
            db_error = sanitize_balance_error(exc)
            log.warning("Failed to query bn.account_balance_snapshots: %s", db_error)

    points, latest, lo, hi = build_points_with_gaps(
        bucket_rows, bucket_seconds=bucket_seconds
    )
    change_usdt, change_pct = compute_total_balance_change(range_first_last)

    exchange_items: list[ExchangeBalanceItem] = []
    any_exchange_error = False
    for spec in registry:
        is_conf = has_key_now.get(spec.id, False)
        if not is_conf:
            exchange_items.append(
                ExchangeBalanceItem(
                    id=spec.id,
                    name=spec.name,
                    configured=False,
                    status="unconfigured",
                )
            )
            continue

        b_row = bounds_by_ex.get(spec.id, {})
        last_t = b_row.get("last_time")
        last_eq = _finite(b_row.get("last_equity"))
        last_av = _finite(b_row.get("last_available"))
        last_upl = _finite(b_row.get("last_upl"))
        cached = await _read_exchange_status(redis, spec.id)
        if cached and cached.get("ok") is False:
            any_exchange_error = True
            err_msg = str(cached.get("error") or "读取失败").strip()
            ex_status = "error"
        elif last_eq is not None:
            err_msg = None
            ex_status = "ok"
        else:
            err_msg = None
            ex_status = "waiting"

        exchange_items.append(
            ExchangeBalanceItem(
                id=spec.id,
                name=spec.name,
                configured=True,
                equity=last_eq,
                available=last_av,
                upl=last_upl,
                time=_to_utc(last_t) if isinstance(last_t, datetime) else None,
                status=ex_status,
                error=err_msg,
            )
        )

    if db_error:
        overall_status = f"读取失败: {db_error}"
    elif any_exchange_error:
        overall_status = "partial_error"
    else:
        overall_status = "ok"

    return DeskBalanceResponse(
        exchange="all",
        range=range_key,
        status=overall_status,
        configured=True,
        latest=latest,
        lo=lo,
        hi=hi,
        change_usdt=change_usdt,
        change_pct=change_pct,
        points=points,
        exchanges=exchange_items,
    )
