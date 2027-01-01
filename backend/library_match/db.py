"""Asyncpg pool/connection helpers and advisory-lock liveness checks."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import asyncpg


def is_pool(db: Any) -> bool:
    """True when ``db`` is an asyncpg.Pool (or pool-like object with acquire())."""
    return callable(getattr(db, "acquire", None))


@asynccontextmanager
async def db_connection(db: Any) -> AsyncIterator[Any]:
    """Acquire one connection from a pool, or yield an existing connection directly."""
    if is_pool(db):
        async with db.acquire() as conn:
            yield conn
    else:
        yield db


@asynccontextmanager
async def db_transaction(db: Any, *, readonly: bool = False) -> AsyncIterator[Any]:
    """Acquire a connection (if pool) and open a transaction on that connection."""
    async with db_connection(db) as conn:
        async with conn.transaction(readonly=readonly):
            yield conn


async def acquire_service_lock(conn: Any, lock_id: int) -> bool:
    """Try session-level PostgreSQL advisory lock on a dedicated connection."""
    return bool(await conn.fetchval("SELECT pg_try_advisory_lock($1)", int(lock_id)))


async def verify_service_lock(conn: Any, lock_id: int) -> bool:
    """Return True iff ``conn`` is open and still holds our session advisory lock."""
    if getattr(conn, "is_closed", lambda: False)():
        return False
    try:
        held = await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_locks
                WHERE locktype = 'advisory'
                  AND pid = pg_backend_pid()
                  AND granted IS TRUE
                  AND ((classid::bigint << 32) | (objid::bigint & 4294967295)) = $1
            )
            """,
            int(lock_id),
        )
        return bool(held)
    except (asyncpg.PostgresError, OSError):
        return False


async def release_service_lock(conn: Any, lock_id: int) -> None:
    try:
        if not getattr(conn, "is_closed", lambda: False)():
            await conn.fetchval("SELECT pg_advisory_unlock($1)", int(lock_id))
    except Exception:
        pass
