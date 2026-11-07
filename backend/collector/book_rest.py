"""Pre-close REST books: no stored row may contain post-close state."""

import asyncio
from collections import Counter, deque
from contextvars import ContextVar
from math import isfinite
from time import time
from urllib.parse import urlencode

import structlog

from backend.storage.models import OrderBookSnapshot, utc_timestamp

log = structlog.get_logger(__name__)

# OKX Get order book: 40 requests/2s, rule IP (docs checked 2026-11-07).
# https://www.okx.com/docs-v5/en/ — reserve network/scheduling jitter margin:
# 15/s is 30/2s (75%), rather than the previous 39/2s near the limit.
# 269 cold starts take 17.9s at 15/s, 19.6s at the measured low of 13.7/s;
# a 24s lead leaves 21.5s before hot. Twenty hot starts take about 1.3s,
# starting 2.5s before close to leave response/slip margin.
COLD_LEAD_SECONDS = 24
HOT_LEAD_SECONDS = 2.5
HOT_COUNT = 20
RESPONSE_GRACE_SECONDS = 5
MAX_IN_FLIGHT = 16  # Per phase: slow cold responses cannot occupy hot slots.
REQUEST_INTERVAL = 1 / 15
_PREPAID = ContextVar("book_pacer_prepaid", default=None)


class BookPacer:
    """Non-bursting endpoint budget; grant inline so delayed tasks cannot bunch."""

    def __init__(self):
        self.interval = REQUEST_INTERVAL
        self.lock = asyncio.Lock()
        self.next_request = 0.0
        self.next_send = 0.0
        self.cooldown_until = 0.0
        self.counts = Counter(requests=0, failures=0, rate_limits=0)

    async def acquire(self, priority=0):
        # The single sweep dispatcher reserves a start before choosing its phase.
        # Only that request task consumes this ticket; RestClient stays unchanged.
        ticket = _PREPAID.get()
        if ticket is not None and ticket[0] is self:
            _PREPAID.set(None)
            try:
                async with asyncio.timeout(max(0, ticket[1] - time())):
                    async with self.lock:
                        loop = asyncio.get_running_loop()
                        while max(self.next_send, self.cooldown_until) > loop.time():
                            await asyncio.sleep(
                                max(self.next_send, self.cooldown_until) - loop.time()
                            )
                        if time() >= ticket[1]:
                            raise BookResponseError("not_reached")
                        # Anchor at consumption, not reservation. No await from
                        # this point to RestClient's HTTP call: delayed tickets
                        # cannot catch up or bypass a new shared cooldown.
                        self.next_send = loop.time() + self.interval
                        self.next_request = max(self.next_request, self.next_send)
            except TimeoutError:
                raise BookResponseError("not_reached") from None
            return
        async with self.lock:
            loop = asyncio.get_running_loop()
            while self.next_request > loop.time():
                await asyncio.sleep(self.next_request - loop.time())
            self.next_request = loop.time() + self.interval
            self.counts["requests"] += 1

    def backoff(self, seconds=2):
        self.counts["rate_limits"] += 1
        self.cooldown_until = max(
            self.cooldown_until, asyncio.get_running_loop().time() + seconds
        )
        self.next_request = max(self.next_request, self.cooldown_until)

    async def close(self):
        pass


class BookResponseError(ValueError):
    """A response that belongs outside the accepted sweep bounds."""

    def __init__(self, reason):
        self.reason = reason
        super().__init__(reason)


def failure_reason(error):
    if isinstance(error, BookResponseError):
        return error.reason
    if getattr(error, "status", None) is not None:
        return f"http_{error.status}"
    if getattr(error, "code", None) is not None:
        return f"okx_{error.code}"
    if isinstance(error, TimeoutError):
        return "timeout"
    if isinstance(error, (ValueError, TypeError, KeyError, IndexError, OverflowError)):
        return "validation"
    return "transport"


class BookRestSampler:
    """One sweep per absolute UTC close, independent of the repair REST budget."""

    def __init__(self, rest, symbols, publish, rank=None):
        self.rest, self.symbols, self.publish = rest, symbols, publish
        self.rank = rank
        self.priority = {}
        self.counts = Counter(
            sweeps=0,
            rows=0,
            rows_before_close=0,
            failures=0,
            after_close=0,
            not_reached=0,
            minutes_missed=0,
            last_sweep_seconds=0,
        )

    def status(self):
        return {**self.counts, "rate_limits": self.rest.pacer.counts["rate_limits"]}

    def ordered_symbols(self):
        return sorted(
            self.symbols(),
            key=lambda s: (
                -self.priority.get(s, 0),
                {"BTC-USDT-SWAP": 0, "ETH-USDT-SWAP": 1}.get(s, 2),
                s,
            ),
        )

    async def refresh_priority(self):
        while True:
            if self.rank:
                try:
                    async with asyncio.timeout(5):
                        self.priority = await self.rank()
                except Exception:
                    log.warning("book_priority_refresh_failed")
            await asyncio.sleep(3600)

    async def sweep(self, close):
        """Dispatch cold/hot starts before close; drain only in-flight responses."""
        started = time()
        self.counts["sweeps"] += 1
        ranked = self.ordered_symbols()
        # Explicitly give BTC/ETH the hot phase's largest slip margin when active.
        majors = [s for s in ("BTC-USDT-SWAP", "ETH-USDT-SWAP") if s in ranked]
        hot = (majors + [s for s in ranked if s not in majors])[:HOT_COUNT]
        hot_set = set(hot)
        cold = [s for s in reversed(ranked) if s not in hot_set]
        pending = set(ranked)
        attempts = Counter()
        reasons = Counter()
        queues = {"hot": deque(hot), "cold": deque(cold)}
        retries = {"hot": deque(), "cold": deque()}
        inflight = {"hot": set(), "cold": set()}
        hot_at = close - HOT_LEAD_SECONDS

        async def request(symbol):
            # A task may have been runnable before a loop stall. Check at the
            # actual call, not only when the dispatcher reserved its budget.
            if time() >= close:
                return None
            attempts[symbol] += 1
            try:
                data = await self.rest.get(
                    "/api/v5/market/books?" + urlencode({"instId": symbol, "sz": 20})
                )
            except BookResponseError as error:
                if error.reason == "not_reached":
                    attempts[symbol] -= 1
                    if not attempts[symbol]:
                        del attempts[symbol]
                raise
            receipt = time()
            row = data[0]
            source = float(row["ts"]) / 1000
            if not isfinite(source):
                raise ValueError("nonfinite book timestamp")
            if source > close:
                raise BookResponseError("after_close")
            return OrderBookSnapshot(
                symbol=symbol,
                time=utc_timestamp(close - 0.000001),
                receipt_timestamp=utc_timestamp(receipt),
                book_timestamp=utc_timestamp(source),
                bids=[(p[0], p[1]) for p in row["bids"][:20]],
                asks=[(p[0], p[1]) for p in row["asks"][:20]],
            )

        async def attempt(symbol, phase):
            try:
                event = await request(symbol)
            except Exception as error:
                reason = failure_reason(error)
                if reason == "not_reached":
                    return  # Final accounting counts symbols, not expired tickets.
                reasons[reason] += 1
                if reason == "after_close":
                    self.counts["after_close"] += 1
                if attempts[symbol] == 1:
                    retries[phase].append(symbol)
                return
            if event is None:
                return
            # Persistence errors still terminate the owner, rather than fill gaps.
            await self.publish(event)
            pending.remove(symbol)
            self.counts["rows"] += 1
            if event.book_timestamp.timestamp() < close:
                self.counts["rows_before_close"] += 1

        def choose(now):
            phases = ("hot", "cold") if now >= hot_at else ("cold",)
            for phase in phases:
                if len(inflight[phase]) >= MAX_IN_FLIGHT:
                    # Hot owns separate capacity; cold may resume once hot starts
                    # have been dispatched, never in front of an eligible hot item.
                    if phase == "hot" and (queues[phase] or retries[phase]):
                        return None
                    continue
                for queue in (queues[phase], retries[phase]):
                    if queue:
                        return phase, queue
            return None

        try:
            async with asyncio.timeout(max(0, close + RESPONSE_GRACE_SECONDS - time())):
                async with asyncio.TaskGroup() as group:
                    while time() < close:
                        choice = choose(time())
                        if choice is None:
                            active = inflight["hot"] | inflight["cold"]
                            if (
                                not active
                                and not any(queues.values())
                                and not any(retries.values())
                            ):
                                break
                            # Wake independently of cold completion at the hot edge.
                            edge = hot_at if time() < hot_at else close
                            delay = max(0, edge - time())
                            if active:
                                await asyncio.wait(
                                    active,
                                    timeout=delay,
                                    return_when=asyncio.FIRST_COMPLETED,
                                )
                            else:
                                await asyncio.sleep(delay)
                            continue
                        # Do not enqueue cold starts behind the limiter. Choose
                        # again after the grant, since the hot edge may have passed.
                        try:
                            async with asyncio.timeout(max(0, close - time())):
                                await self.rest.pacer.acquire(0)
                        except TimeoutError:
                            break
                        if time() >= close:
                            break
                        choice = choose(time())
                        if choice is None:
                            continue
                        phase, queue = choice
                        symbol = queue.popleft()
                        token = _PREPAID.set((self.rest.pacer, close))
                        try:
                            task = group.create_task(attempt(symbol, phase))
                        finally:
                            _PREPAID.reset(token)
                        inflight[phase].add(task)
                        task.add_done_callback(inflight[phase].discard)
                        await asyncio.sleep(0)
                    # TaskGroup waits only for already-started work, bounded by
                    # close+5s above; no retries/starts are dispatched in the drain.
        except TimeoutError:
            reasons["deadline"] += len(pending & set(attempts))
        finally:
            not_reached = pending - set(attempts)
            self.counts["not_reached"] += len(not_reached)
            if ranked and not attempts:
                self.counts["minutes_missed"] += 1
            if not_reached:
                reasons["not_reached"] += len(not_reached)
            self.counts["failures"] += len(pending)
            self.counts["last_sweep_seconds"] = time() - started
            if pending:
                log.warning(
                    "book_sweep_incomplete",
                    close=close,
                    missing=len(pending),
                    failure_reasons=dict(reasons),
                    **self.status(),
                )

    async def run(self):
        # Startup inside the cold window joins the upcoming close immediately.
        close = (int(time()) // 60 + 1) * 60
        while True:
            await asyncio.sleep(max(0, close - COLD_LEAD_SECONDS - time()))
            now = time()
            if now >= close:
                missed = int((now - close) // 60) + 1
                self.counts["minutes_missed"] += missed
                close += missed * 60
                continue
            await self.sweep(close)
            close += 60
