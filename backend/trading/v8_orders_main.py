"""Standalone service entry point for ``bn-orders`` (V8 OKX automated orders).

Runs a single instance guarded by a PostgreSQL session advisory lock
(``V8_ORDERS_INSTANCE_LOCK``) verified on every loop (exits if the lock or
connection is lost), reads ``bn.v8_trades`` (read-only), and publishes a Redis
heartbeat ONLY after a tick that successfully read the DB, key, lock, and OKX.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import sys
from datetime import UTC, datetime
from typing import Any

import asyncpg
import redis.asyncio as aioredis

from backend.config.settings import get_settings
from backend.trading.v8_orders import (
    ORDERS_HEARTBEAT_REDIS_KEY,
    ORDERS_HEARTBEAT_TTL_SECONDS,
    V8_ORDERS_INSTANCE_LOCK,
    V8OrderRunner,
)

log = logging.getLogger("backend.trading.v8_orders_main")

CHECK_INSTANCE_LOCK_SQL = """
SELECT EXISTS (
    SELECT 1
    FROM pg_locks
    WHERE locktype = 'advisory'
      AND pid = pg_backend_pid()
      AND granted = TRUE
      AND ((classid::bigint << 32) | (objid::bigint & 4294967295)) = $1::bigint
)
"""


async def check_instance_lock(lock_conn: Any) -> bool:
    """Verify the dedicated lock connection is alive and still holds our lock."""
    try:
        ping = await lock_conn.fetchval("SELECT 1")
        if ping != 1:
            return False
        held = await lock_conn.fetchval(
            CHECK_INSTANCE_LOCK_SQL, V8_ORDERS_INSTANCE_LOCK
        )
        return bool(held)
    except Exception:
        log.error("bn-orders instance lock check failed", exc_info=True)
        return False


async def _publish_heartbeat(redis_conn: Any) -> None:
    payload = json.dumps(
        {
            "ts": datetime.now(UTC).isoformat(),
            "pid": os.getpid(),
            "ok": True,
        }
    )
    try:
        await redis_conn.set(
            ORDERS_HEARTBEAT_REDIS_KEY,
            payload,
            ex=ORDERS_HEARTBEAT_TTL_SECONDS,
        )
    except Exception:
        log.warning("Failed to write bn-orders heartbeat to Redis", exc_info=True)


async def run_one_iteration(
    *,
    lock_conn: Any,
    pool: Any,
    redis_conn: Any,
    runner: V8OrderRunner,
    now: datetime | None = None,
) -> tuple[bool, float]:
    """Run one verified loop iteration.

    Returns ``(keep_running, next_sleep_seconds)``.
    If ``lock_conn`` lost its connection or advisory lock, returns ``(False, 0.0)``
    so the process exits immediately. Publishes Redis heartbeat ONLY after a
    tick that successfully read lock + DB + key without an OKX outage.
    """
    if not await check_instance_lock(lock_conn):
        log.critical("bn-orders lost instance advisory lock; exiting")
        return False, 0.0

    try:
        report = await runner.tick(pool, now=now)
    except Exception:
        log.exception("Unhandled error in bn-orders tick")
        return True, runner.next_sleep_seconds()

    if report.db_ok and report.key_ok and not report.exchange_outage:
        await _publish_heartbeat(redis_conn)
    return True, runner.next_sleep_seconds()


async def run_service() -> int:
    settings = get_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    dsn = settings.database_url.get_secret_value()
    redis_url = settings.redis_url.get_secret_value()

    lock_conn = await asyncpg.connect(dsn)
    acquired = await lock_conn.fetchval(
        "SELECT pg_try_advisory_lock($1::bigint)", V8_ORDERS_INSTANCE_LOCK
    )
    if not acquired:
        log.error(
            "Another bn-orders instance already holds advisory lock %s; exiting",
            V8_ORDERS_INSTANCE_LOCK,
        )
        await lock_conn.close()
        return 2

    pool = await asyncpg.create_pool(
        dsn,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_size,
        command_timeout=settings.db_command_timeout,
    )
    redis_conn = aioredis.from_url(redis_url, decode_responses=True)
    runner = V8OrderRunner(settings)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    exit_code = 0
    log.info("bn-orders started (lock=%s)", V8_ORDERS_INSTANCE_LOCK)
    try:
        while not stop_event.is_set():
            keep_running, sleep_sec = await run_one_iteration(
                lock_conn=lock_conn,
                pool=pool,
                redis_conn=redis_conn,
                runner=runner,
            )
            if not keep_running:
                exit_code = 3
                break
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=sleep_sec)
            except TimeoutError:
                pass
    finally:
        log.info("bn-orders shutting down (exit_code=%s)", exit_code)
        await redis_conn.aclose()
        await pool.close()
        try:
            await lock_conn.fetchval(
                "SELECT pg_advisory_unlock($1::bigint)", V8_ORDERS_INSTANCE_LOCK
            )
        except Exception:
            pass
        try:
            await lock_conn.close()
        except Exception:
            pass
    return exit_code


def main() -> None:
    raise SystemExit(asyncio.run(run_service()))


if __name__ == "__main__":
    sys.exit(main())
