"""Pre-close REST books: no stored row may contain post-close state."""

import asyncio
from collections import Counter, deque
from contextvars import ContextVar
from math import ceil, isfinite
from time import monotonic, time
from urllib.parse import urlencode

import structlog

from backend.collector.book_depth import band_invalid_reason, book_band_depth
from backend.collector.book_hedge import BookHedges
from backend.collector.diagnostics import (
    BOOK_REQUEST,
    BOOK_WRITE,
    RequestTiming,
    SweepTimings,
)
from backend.storage.models import OrderBookSnapshot, utc_timestamp

log = structlog.get_logger(__name__)

# Books: nominal 15 starts/s on an anchored slot schedule, including hedges.
# Up to 0.2s (three ordinary slots) of wake lateness may be recovered; older
# debt is discarded. An actual-send rolling gate caps every 2s at 32 starts,
# below the OKX 40/2s IP limit. Reservations do not consume that rolling budget.
# Cooldown resets both schedules to its end; no pre-cooldown debt is repaid.
# Full uses the same rule at 1.1s/slot. Cold/hot windows remain 24s/2.5s.
COLD_LEAD_SECONDS = 24
CLAIM_LEAD_SECONDS = 2
HOT_LEAD_SECONDS = 2.5
HOT_COUNT = 20
RESPONSE_GRACE_SECONDS = 5
MAX_IN_FLIGHT = 16  # Per phase: slow cold responses cannot occupy hot slots.
REQUEST_INTERVAL = 1 / 15
_PREPAID = ContextVar("book_pacer_prepaid", default=None)
_PACING_DEMAND = ContextVar("book_pacing_demand", default=None)


class BookPacer:
    """Anchored slots with bounded catch-up and a hard actual-send window."""

    def __init__(self, interval=REQUEST_INTERVAL):
        self.interval = interval
        self.catchup_seconds = min(0.2, 3 * interval)
        self.lock = asyncio.Lock()
        self.next_request = 0.0
        self.next_send = 0.0
        self.cooldown_until = 0.0
        self.cooldown_seen = 0.0
        self.sent = deque()
        self.send_close = None
        self.counts = Counter(requests=0, failures=0, rate_limits=0)

    async def reserve(self, priority=0):
        """Dispatcher/hedge reservation only; actual consumption is acquire()."""
        await self._grant(sending=False, count=True)

    async def acquire(self, priority=0):
        ticket = _PREPAID.get()
        if ticket is not None and ticket[0] is self:
            _PREPAID.set(None)
            try:
                async with asyncio.timeout(max(0, ticket[1] - time())):
                    await self._grant(sending=True, count=False, close=ticket[1])
            except TimeoutError:
                raise BookResponseError("not_reached") from None
        else:
            # RestClient without a sampler reservation still uses the send gate.
            await self._grant(sending=True, count=True)

    async def _grant(self, *, sending, count, close=None):
        async with self.lock:
            loop = asyncio.get_running_loop()
            while True:
                now = loop.time()
                if self.cooldown_until > self.cooldown_seen:
                    self.next_request = max(self.next_request, self.cooldown_until)
                    self.next_send = max(self.next_send, self.cooldown_until)
                    self.cooldown_seen = self.cooldown_until
                slot = self.next_send if sending else self.next_request
                slot = max(slot, self.cooldown_until)
                forgiven_slot = slot if now - slot > self.catchup_seconds else None
                if forgiven_slot is not None:
                    slot = now  # Forgive old debt; no long-stall repayment burst.
                wake = slot
                if sending:
                    # Inclusive rolling window, with a small boundary guard.
                    while self.sent and self.sent[0] < now - 2:
                        self.sent.popleft()
                    if len(self.sent) >= 32:
                        wake = max(wake, self.sent[0] + 2.001)
                if wake > now:
                    await asyncio.sleep(wake - now)
                    continue  # Recheck cooldown, lateness, window and close.
                if close is not None and time() >= close:
                    raise BookResponseError("not_reached")
                if forgiven_slot is not None:
                    self.record_forgiveness(now, forgiven_slot)
                if sending:
                    self.sent.append(now)
                    self.send_close = close
                    self.next_send = slot + self.interval
                    self.next_request = max(self.next_request, self.next_send)
                else:
                    self.next_request = slot + self.interval
                if count:
                    self.counts["requests"] += 1
                # No await between this gate and RestClient's HTTP call.
                return

    def mark_started(self):
        """Confirm the latest send at HTTP entry, with no intervening await.

        A synchronous loop block after acquire must not leave an early timestamp
        in the rolling window or carry old debt across that block.
        """
        if not self.sent:
            return
        now = asyncio.get_running_loop().time()
        if self.send_close is not None and time() >= self.send_close:
            self.sent.pop()  # Expired before HTTP entry: this was not a start.
            raise BookResponseError("not_reached")
        granted = self.sent[-1]
        self.sent[-1] = now
        if now - granted > self.catchup_seconds:
            self.record_forgiveness(now, granted)
            self.next_send = max(self.next_send, now + self.interval)
            self.next_request = max(self.next_request, self.next_send)

    def record_forgiveness(self, now, slot):
        active = _PACING_DEMAND.get()
        if active is not None:
            diagnostics, ready = active
            # Only charge lateness while a phase has work waiting for a slot.
            # Backpressure at MAX_IN_FLIGHT can count; see the phase peak.
            debt = now - max(slot, ready)
            if debt > self.catchup_seconds:
                diagnostics.forgiven_count += 1
                diagnostics.forgiven_seconds += debt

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

    def __init__(
        self,
        rest,
        symbols,
        publish,
        rank=None,
        *,
        full_rest=None,
        depth_sz=400,
        full_enabled=True,
        loop_health=None,
        hedge_rest=None,
        full_hedge_rest=None,
        hedge_enabled=True,
        hedge_after=1.0,
        hedge_max=30,
        full_hedge_after=2.5,
    ):
        self.rest, self.symbols, self.publish = rest, symbols, publish
        self.rank = rank
        self.full_rest = full_rest
        self.depth_sz, self.full_enabled = depth_sz, full_enabled
        self.hedge_clients = {"books": hedge_rest, "books-full": full_hedge_rest}
        for original, hedge in ((rest, hedge_rest), (full_rest, full_hedge_rest)):
            if hedge is not None and (
                original is None
                or hedge is original
                or hedge.pacer is not original.pacer
            ):
                raise ValueError("hedge must share the endpoint pacer")
        self.hedge_enabled = hedge_enabled
        self.hedge_after, self.hedge_max = hedge_after, hedge_max
        self.full_hedge_after = full_hedge_after
        self.last_hedges = BookHedges()
        self.loop_health = loop_health
        self.last_diagnostics = SweepTimings(None)
        self.write_tasks = set()
        self.last_write_pending = set()
        self.full_choices = {}
        self.last_depth_sources = Counter()
        self.last_uncovered_10 = []
        self.last_phase_seconds = {}
        self.last_endpoint_rate_limits = {}
        self.band_invalid = Counter()
        self.endpoint_requests = Counter()
        self.endpoint_failures = {"books": Counter(), "books-full": Counter()}
        self.max_in_flight = dict.fromkeys(("cold", "hot", "full"), 0)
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
            forgiven_count=0,
            forgiven_seconds=0.0,
        )

    def status(self):
        return {
            **self.counts,
            "max_in_flight": dict(self.max_in_flight),
            "rate_limits": self.rest.pacer.counts["rate_limits"]
            + (self.full_rest.pacer.counts["rate_limits"] if self.full_rest else 0),
            "hedges": {k: dict(v) for k, v in self.last_hedges.counts.items()},
            "diagnostics": self.last_diagnostics.status(),
            "fetched_write_pending": len(self.last_write_pending),
            "write_admissions_pending": sum(not t.done() for t in self.write_tasks),
            "band_invalid": dict(self.band_invalid),
            "last_depth_sources": dict(self.last_depth_sources),
            "not_covered_10bps": list(self.last_uncovered_10),
            "not_covered_10bps_count": len(self.last_uncovered_10),
            "phase_seconds": dict(self.last_phase_seconds),
            "endpoint_requests": dict(self.endpoint_requests),
            "endpoint_failures": {
                k: dict(v) for k, v in self.endpoint_failures.items()
            },
            "endpoint_rate_limits": dict(self.last_endpoint_rate_limits),
        }

    def route(self, symbol, close):
        choice = self.full_choices.get(symbol)
        if self.full_enabled and self.full_rest and choice:
            return self.full_rest, "books-full", choice["size"]
        return self.rest, "books", self.depth_sz

    def observe_depth(self, symbol, endpoint, size, result, close):
        covered = all(
            result.values[f"{s}_qty_px_10bps"] is not None for s in ("bid", "ask")
        )
        if self.full_enabled and self.full_rest:
            if endpoint == "books":
                if covered:
                    self.full_choices.pop(symbol, None)
                else:
                    self.full_choices[symbol] = {
                        "size": max(
                            1000, self.full_choices.get(symbol, {}).get("size", 1000)
                        ),
                    }
            else:
                next_size = max(
                    1000, ceil((result.required_10 if covered else size) * 1.5)
                )
                if covered and result.required_10 * 1.5 <= self.depth_sz:
                    self.full_choices.pop(symbol, None)
                else:
                    self.full_choices[symbol]["size"] = min(5000, next_size)
        return covered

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
        hedges = self.last_hedges = BookHedges()
        diagnostics = self.last_diagnostics = SweepTimings(close)
        diagnostics.hedges = hedges.counts
        if self.loop_health is not None:
            self.loop_health.active_sweep = diagnostics
        self.band_invalid = Counter()
        self.endpoint_requests = Counter()
        self.endpoint_failures = {"books": Counter(), "books-full": Counter()}
        rate_before = {
            "books": self.rest.pacer.counts["rate_limits"],
            "books-full": self.full_rest.pacer.counts["rate_limits"]
            if self.full_rest
            else 0,
        }
        self.counts["sweeps"] += 1
        ranked = self.ordered_symbols()
        # Explicitly give BTC/ETH the hot phase's largest slip margin when active.
        majors = [s for s in ("BTC-USDT-SWAP", "ETH-USDT-SWAP") if s in ranked]
        hot = (majors + [s for s in ranked if s not in majors])[:HOT_COUNT]
        hot_set = set(hot)
        cold = [s for s in reversed(ranked) if s not in hot_set]
        self.full_choices = {s: v for s, v in self.full_choices.items() if s in ranked}
        routes = {s: self.route(s, close) for s in ranked}
        full = [s for s in ranked if routes[s][1] == "books-full"]
        hot = [s for s in hot if s not in full]
        cold = [s for s in cold if s not in full]
        depth_sources = Counter()
        uncovered = set()
        phase_first, phase_last = {}, {}
        pending = set(ranked)
        writing = self.last_write_pending = set()
        attempts = Counter()
        reasons = Counter()
        queues = {"hot": deque(hot), "cold": deque(cold)}
        retries = {"hot": deque(), "cold": deque(), "full": deque()}
        inflight = {"hot": set(), "cold": set(), "full": set()}
        hot_at = close - HOT_LEAD_SECONDS
        loop = asyncio.get_running_loop()
        demand_since = {
            phase: loop.time() + max(0, edge - time())
            for phase, edge in (("cold", started), ("hot", hot_at))
            if queues[phase]
        }

        async def reserve(pacer, ready):
            token = _PACING_DEMAND.set((diagnostics, ready))
            try:
                async with asyncio.timeout(max(0, close - time())):
                    await pacer.reserve(0)
            finally:
                _PACING_DEMAND.reset(token)

        async def request(symbol, replacement=None):
            # A task may have been runnable before a loop stall. Check at the
            # actual call, not only when the dispatcher reserved its budget.
            if time() >= close:
                return None
            if replacement is None:
                attempts[symbol] += 1
            client, endpoint, size = routes[symbol]
            client = replacement or client
            self.endpoint_requests[endpoint] += 1
            try:
                data = await client.get(
                    "/api/v5/market/"
                    + endpoint
                    + "?"
                    + urlencode({"instId": symbol, "sz": size})
                )
            except BookResponseError as error:
                if error.reason == "not_reached":
                    self.endpoint_requests[endpoint] -= 1
                    if replacement is None:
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
            # Validate the legacy row first: band failures cannot relax the
            # existing empty/crossed/top20 validation or its retry behavior.
            event = OrderBookSnapshot(
                depth_source=f"{endpoint}:{size}",
                symbol=symbol,
                time=utc_timestamp(close - 0.000001),
                receipt_timestamp=utc_timestamp(receipt),
                book_timestamp=utc_timestamp(source),
                bids=[(p[0], p[1]) for p in row["bids"][:20]],
                asks=[(p[0], p[1]) for p in row["asks"][:20]],
            )
            result = book_band_depth(row, size)
            return event, result, row

        def record_failure(symbol, error):
            reason = failure_reason(error)
            endpoint = routes[symbol][1]
            diagnostics.reasons[endpoint][reason] += 1
            if reason != "not_reached":
                reasons[reason] += 1
                self.endpoint_failures[endpoint][reason] += 1
                if reason == "after_close":
                    self.counts["after_close"] += 1

        async def fetch(symbol, replacement=None):
            try:
                return await request(symbol, replacement)
            except Exception as error:
                record_failure(symbol, error)
                raise

        async def attempt(symbol, phase, chosen, granted):
            phase_first.setdefault(phase, time())
            endpoint = routes[symbol][1]
            observation = RequestTiming(diagnostics, endpoint, chosen)
            token = BOOK_REQUEST.set(observation)
            demand = _PACING_DEMAND.set((diagnostics, granted))
            try:
                try:
                    client = (
                        self.hedge_clients[endpoint] if self.hedge_enabled else None
                    )
                    if client is None:
                        value = await fetch(symbol)
                    else:

                        async def hedge_fetch(sent, obsolete):
                            # The child inherited the original's unused prepaid
                            # context. Reserve a NEW grant, never spend that ticket.
                            _PREPAID.set(None)
                            try:
                                await reserve(client.pacer, loop.time())
                            except TimeoutError:
                                return None
                            if time() >= close or obsolete():
                                return None
                            hedge_observation = RequestTiming(
                                diagnostics, endpoint, monotonic()
                            )
                            hedge_observation.on_start = sent
                            prepaid = _PREPAID.set((client.pacer, close))
                            tracing = BOOK_REQUEST.set(hedge_observation)
                            hedge_demand = _PACING_DEMAND.set(
                                (diagnostics, loop.time())
                            )
                            try:
                                return await fetch(symbol, client)
                            finally:
                                _PACING_DEMAND.reset(hedge_demand)
                                BOOK_REQUEST.reset(tracing)
                                _PREPAID.reset(prepaid)

                        value = await hedges.race(
                            symbol=symbol,
                            endpoint=endpoint,
                            group=group,
                            observation=observation,
                            fetch=lambda: fetch(symbol),
                            hedge_fetch=hedge_fetch,
                            threshold=self.hedge_after
                            if endpoint == "books"
                            else self.full_hedge_after,
                            maximum=self.hedge_max if endpoint == "books" else 2,
                        )
                finally:
                    _PACING_DEMAND.reset(demand)
                    BOOK_REQUEST.reset(token)
            except Exception as error:
                reason = failure_reason(error)
                if reason == "not_reached":
                    return  # Original final accounting remains symbol-based.
                phase_last[phase] = time()
                if attempts[symbol] == 1:
                    retries[phase].append(symbol)
                    demand_since.setdefault(phase, loop.time())
                return
            phase_last[phase] = time()
            if value is None:
                return
            event, result, row = value
            if result is None:
                self.band_invalid[band_invalid_reason(row, routes[symbol][2])] += 1
            else:
                self.observe_depth(symbol, endpoint, routes[symbol][2], result, close)
                event = event.model_copy(update=result.values)
            # Free the HTTP slot now. Admission belongs to a separate owner,
            # never to the dispatcher's TaskGroup or its C+5 cancellation scope.
            writing.add(symbol)
            task = asyncio.create_task(deliver(symbol, event, observation))
            self.write_tasks.add(task)
            task.add_done_callback(self.write_tasks.discard)

        async def deliver(symbol, event, observation):
            token = BOOK_WRITE.set(observation)
            try:
                await self.publish(event)
            except Exception:
                reasons["write_admission"] += 1
                diagnostics.reasons[routes[symbol][1]]["write_admission"] += 1
                if diagnostics.finished:
                    self.counts["failures"] += 1
                log.warning("book_write_admission_failed", symbol=symbol, close=close)
                return
            finally:
                BOOK_WRITE.reset(token)
                writing.discard(symbol)
            # Only successful admission is delivery. A late admission updates
            # the original sweep's counters/coverage, never a newer sweep's.
            pending.remove(symbol)
            self.counts["rows"] += 1
            depth_sources[event.depth_source] += 1
            if any(
                getattr(event, f"{side}_qty_px_10bps") is None
                for side in ("bid", "ask")
            ):
                uncovered.add(symbol)
            if event.book_timestamp.timestamp() < close:
                self.counts["rows_before_close"] += 1

            if diagnostics.finished:
                hedges.finish(set(hedges.saved_candidates) - {symbol})
                if self.last_diagnostics is diagnostics:
                    self.last_uncovered_10 = sorted(uncovered | pending)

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

        async def full_phase(group):
            if not full:
                return
            wake = max(close - COLD_LEAD_SECONDS, close - (len(full) * 1.1 + 4))
            delay = max(0, wake - time())
            demand_since["full"] = loop.time() + delay
            await asyncio.sleep(delay)
            work = deque(full)
            while time() < close:
                if len(inflight["full"]) >= 2 or not (work or retries["full"]):
                    if not inflight["full"]:
                        break
                    await asyncio.wait(
                        inflight["full"], return_when=asyncio.FIRST_COMPLETED
                    )
                    continue
                try:
                    await reserve(
                        self.full_rest.pacer, demand_since.get("full", loop.time())
                    )
                except TimeoutError:
                    break
                if time() >= close:
                    break
                symbol = (work if work else retries["full"]).popleft()
                granted = loop.time()
                if work or retries["full"]:
                    demand_since["full"] = granted
                else:
                    demand_since.pop("full", None)
                token = _PREPAID.set((self.full_rest.pacer, close))
                try:
                    task = group.create_task(
                        attempt(symbol, "full", monotonic(), granted)
                    )
                finally:
                    _PREPAID.reset(token)
                inflight["full"].add(task)
                diagnostics.max_in_flight["full"] = max(
                    diagnostics.max_in_flight["full"], len(inflight["full"])
                )
                task.add_done_callback(inflight["full"].discard)
                await asyncio.sleep(0)

        try:
            async with asyncio.timeout(max(0, close + RESPONSE_GRACE_SECONDS - time())):
                async with asyncio.TaskGroup() as group:
                    group.create_task(full_phase(group))
                    while time() < close:
                        choice = choose(time())
                        if choice is None:
                            active = inflight["hot"] | inflight["cold"]
                            if (
                                not active
                                and not any(queues.values())
                                and not (retries["hot"] or retries["cold"])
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
                            await reserve(
                                self.rest.pacer,
                                demand_since.get(choice[0], loop.time()),
                            )
                        except TimeoutError:
                            break
                        if time() >= close:
                            break
                        choice = choose(time())
                        if choice is None:
                            continue
                        phase, queue = choice
                        symbol = queue.popleft()
                        granted = loop.time()
                        if queues[phase] or retries[phase]:
                            demand_since[phase] = granted
                        else:
                            demand_since.pop(phase, None)
                        token = _PREPAID.set((self.rest.pacer, close))
                        try:
                            task = group.create_task(
                                attempt(symbol, phase, monotonic(), granted)
                            )
                        finally:
                            _PREPAID.reset(token)
                        inflight[phase].add(task)
                        diagnostics.max_in_flight[phase] = max(
                            diagnostics.max_in_flight[phase], len(inflight[phase])
                        )
                        task.add_done_callback(inflight[phase].discard)
                        await asyncio.sleep(0)
                    # TaskGroup waits only for already-started work, bounded by
                    # close+5s above; no retries/starts are dispatched in the drain.
                # Preserve the same outer C+5 limit for ignored originals, with
                # one sweep-level wait rather than per-request joiner tasks.
                await hedges.drain()
        except TimeoutError:
            reasons["deadline"] += len((pending - writing) & set(attempts))
            for symbol in (pending - writing) & set(attempts):
                diagnostics.reasons[routes[symbol][1]]["deadline"] += 1
        finally:
            await hedges.close()
            hedges.finish(pending)
            diagnostics.finished = True
            self.last_endpoint_rate_limits = {
                "books": self.rest.pacer.counts["rate_limits"] - rate_before["books"],
                "books-full": (
                    self.full_rest.pacer.counts["rate_limits"] if self.full_rest else 0
                )
                - rate_before["books-full"],
            }
            self.last_depth_sources = depth_sources
            self.last_uncovered_10 = sorted(uncovered | pending)
            self.last_phase_seconds = {
                p: max(0, phase_last.get(p, time()) - t) for p, t in phase_first.items()
            }
            not_reached = pending - set(attempts)
            # Keep diagnostic not_reached symbol-based, like the original total.
            for endpoint in diagnostics.reasons:
                diagnostics.reasons[endpoint].pop("not_reached", None)
            for symbol in not_reached:
                diagnostics.reasons[routes[symbol][1]]["not_reached"] += 1
            if self.loop_health is not None:
                expected = self.loop_health.expected
                if expected is not None:
                    diagnostics.loop_lag_max = max(
                        diagnostics.loop_lag_max, monotonic() - expected
                    )
                self.loop_health.active_sweep = None
            self.counts["not_reached"] += len(not_reached)
            if ranked and not attempts:
                self.counts["minutes_missed"] += 1
            if not_reached:
                reasons["not_reached"] += len(not_reached)
            self.counts["failures"] += len(pending - writing)
            self.counts["last_sweep_seconds"] = time() - started
            self.counts["forgiven_count"] += diagnostics.forgiven_count
            self.counts["forgiven_seconds"] += diagnostics.forgiven_seconds
            for phase, peak in diagnostics.max_in_flight.items():
                self.max_in_flight[phase] = max(self.max_in_flight[phase], peak)
            if pending - writing:
                log.warning(
                    "book_sweep_incomplete",
                    close=close,
                    missing=len(pending),
                    write_pending=len(writing),
                    loop_lag_max_seconds=diagnostics.loop_lag_max,
                    failure_reasons=dict(reasons),
                    **self.status(),
                )

    async def close(self):
        """Sources stop first; do not discard fetched books during shutdown."""
        while self.write_tasks:
            await asyncio.gather(*list(self.write_tasks))

    async def run(self, *, before_sweep=None):
        # Startup inside the cold window joins the upcoming close immediately.
        close = (int(time()) // 60 + 1) * 60
        while True:
            cold_at = close - COLD_LEAD_SECONDS
            claimed = True
            if before_sweep is not None:
                await asyncio.sleep(max(0, cold_at - CLAIM_LEAD_SECONDS - time()))
                claimed = time() < close and await before_sweep(close)
            delay = cold_at - time()
            if before_sweep is None or delay > 0:
                await asyncio.sleep(max(0, delay))
            now = time()
            if now >= close:
                missed = int((now - close) // 60) + 1
                self.counts["minutes_missed"] += missed
                close += missed * 60
                continue
            if claimed:
                await self.sweep(close)
            close += 60
