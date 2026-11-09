"""One priority-aware, non-bursting REST budget for collector HTTP work."""

import asyncio
import json
from collections import defaultdict
from contextlib import suppress
from itertools import count
from time import monotonic

from aiohttp import ClientSession, TCPConnector, TraceConfig
from cryptofeed.connection import HTTPAsyncConn

from backend.collector.diagnostics import BOOK_REQUEST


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


class TimedHTTPConn(HTTPAsyncConn):
    """Retain Cryptofeed read/error behavior; observe aiohttp header completion."""

    def __init__(self, conn_id, keepalive_seconds=None):
        super().__init__(conn_id)
        self.keepalive_seconds = keepalive_seconds

    async def _open(self):
        if self.keepalive_seconds is None:
            await super()._open()
        else:
            # Hedge-only pool. Preserve Cryptofeed GET lifecycle/counters while
            # keeping idle sockets across minute boundaries (default pool: 15s).
            self.conn = ClientSession(
                connector=TCPConnector(keepalive_timeout=self.keepalive_seconds)
            )
            self.sent = self.received = 0
            self.last_message = None
        trace = TraceConfig()

        async def headers(session, context, params):
            observation = BOOK_REQUEST.get()
            if observation is not None:
                observation.headers()

        trace.on_request_end.append(headers)
        trace.freeze()
        self.conn.trace_configs.append(trace)


class RestClient:
    """Use Cryptofeed's HTTP client; all callers share the same pacer."""

    def __init__(self, base_url, pacer, *, observe_http=False, keepalive_seconds=None):
        self.base_url = base_url.rstrip("/")
        self.pacer = pacer
        self.http = (
            TimedHTTPConn("collection-repair", keepalive_seconds)
            if observe_http
            else HTTPAsyncConn("collection-repair")
        )

    async def get(self, path, priority=2, *, timings=None):
        started = monotonic()
        try:
            await self.pacer.acquire(priority)
        finally:
            if timings is not None:
                timings["pacer_wait"] = monotonic() - started
        mark_started = getattr(self.pacer, "mark_started", None)
        if mark_started is not None:
            mark_started()
        started = monotonic()
        observation = BOOK_REQUEST.get()
        if observation is not None:
            observation.start()
        try:
            async with asyncio.timeout(15):
                raw = await self.http.read(self.base_url + path)
                if observation is not None:
                    observation.body()
                payload = json.loads(raw)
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
            if observation is not None and not observation.body_received:
                observation.sweep.endpoints[observation.endpoint][
                    "http_incomplete"
                ].add(monotonic() - observation.started)
            if timings is not None:
                timings["http"] = monotonic() - started

    async def close(self):
        await self.http.close()
