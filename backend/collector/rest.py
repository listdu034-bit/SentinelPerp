"""One priority-aware, non-bursting REST budget for collector HTTP work."""

import asyncio
import json
from collections import defaultdict
from contextlib import suppress
from itertools import count
from time import monotonic

from cryptofeed.connection import HTTPAsyncConn


class RestPacer:
    """Grant at most five starts per second, with a shared rate-limit cooldown."""

    def __init__(self, interval=0.205):
        self.interval = interval
        self.waiters = asyncio.PriorityQueue()
        self.sequence = count()
        self.worker = None
        self.next_request = 0.0
        self.counts = defaultdict(int, requests=0, failures=0, rate_limits=0)

    async def acquire(self, priority):
        future = asyncio.get_running_loop().create_future()
        await self.waiters.put((priority, next(self.sequence), future))
        if self.worker is None or self.worker.done():
            self.worker = asyncio.create_task(self._run())
        try:
            await future
        finally:
            if not future.done():
                future.cancel()

    async def _run(self):
        loop = asyncio.get_running_loop()
        while not self.waiters.empty():
            while self.next_request > loop.time():
                await asyncio.sleep(self.next_request - loop.time())
            _, _, future = self.waiters.get_nowait()
            if future.done():
                continue
            self.next_request = loop.time() + self.interval
            self.counts["requests"] += 1
            future.set_result(None)

    def backoff(self, seconds=2):
        self.counts["rate_limits"] += 1
        self.next_request = max(
            self.next_request, asyncio.get_running_loop().time() + seconds
        )

    async def close(self):
        if self.worker:
            self.worker.cancel()
            with suppress(asyncio.CancelledError):
                await self.worker
        while not self.waiters.empty():
            self.waiters.get_nowait()[2].cancel()


class OkxError(ValueError):
    """Keep the exchange code available for bounded operational counters."""

    def __init__(self, code):
        self.code = str(code)
        super().__init__(f"OKX error {self.code}")


class RestClient:
    """Use Cryptofeed's HTTP client; all callers share the same pacer."""

    def __init__(self, base_url, pacer):
        self.base_url = base_url.rstrip("/")
        self.pacer = pacer
        self.http = HTTPAsyncConn("collection-repair")

    async def get(self, path, priority=2, *, timings=None):
        started = monotonic()
        try:
            await self.pacer.acquire(priority)
        finally:
            if timings is not None:
                timings["pacer_wait"] = monotonic() - started
        started = monotonic()
        try:
            async with asyncio.timeout(15):
                payload = json.loads(await self.http.read(self.base_url + path))
            if str(payload.get("code")) == "50011":
                self.pacer.backoff()
            if str(payload.get("code", "0")) != "0":
                raise OkxError(payload.get("code"))
            return payload["data"]
        except Exception as error:
            self.pacer.counts["failures"] += 1
            if getattr(error, "status", None) == 429:
                self.pacer.backoff()
            raise
        finally:
            if timings is not None:
                timings["http"] = monotonic() - started

    async def close(self):
        await self.http.close()
