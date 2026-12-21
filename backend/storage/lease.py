"""Neutral Redis lease primitive shared by OKX and Binance collectors."""

import asyncio
import json
import os
import socket
from time import time

import structlog

log = structlog.get_logger(__name__)

OWNER_KEY = "collector:books:owner"
OWNER_TTL = 30


class CollectorLease:
    """Renew and release a Redis lease only while its value matches."""

    def __init__(self, redis, process, key=OWNER_KEY):
        self.redis = redis
        self.key = key
        self.holder = None
        self.owner = False
        self.ready = asyncio.Event()
        self.identity = {
            "process": process,
            "pid": os.getpid(),
            "hostname": socket.gethostname(),
            "started_at": time(),
        }
        self.value = json.dumps(self.identity)

    async def refresh(self, *, reacquire=True):
        redis = self.redis.connection()
        async with asyncio.timeout(2):
            owned = self.owner
            owner = False
            if owned or await redis.get(self.key) == self.value:
                owner = bool(
                    await redis.eval(
                        "if redis.call('GET', KEYS[1]) == ARGV[1] then "
                        "return redis.call('EXPIRE', KEYS[1], ARGV[2]) end return 0",
                        1,
                        self.key,
                        self.value,
                        OWNER_TTL,
                    )
                )
            if not owner and (reacquire or not owned):
                owner = bool(
                    await redis.set(self.key, self.value, nx=True, ex=OWNER_TTL)
                )
            if owner:
                holder = self.identity
            elif owned and not reacquire:
                # A rejected renewal is definitive even if Redis fails again.
                holder = None
            else:
                value = await redis.get(self.key)
                holder = json.loads(value) if value else None
            self.owner, self.holder = owner, holder
        self.ready.set()

    async def close(self):
        try:
            async with asyncio.timeout(2):
                await self.redis.connection().eval(
                    "if redis.call('GET', KEYS[1]) == ARGV[1] then "
                    "return redis.call('DEL', KEYS[1]) end return 0",
                    1,
                    self.key,
                    self.value,
                )
        except Exception:
            log.warning("collector_lease_release_failed", key=self.key, exc_info=True)
