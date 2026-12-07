"""Confirmed event-time OHLC, independently paced live and database-led repair."""

import asyncio
import json
from collections import Counter, deque
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from time import monotonic, time
from urllib.parse import urlencode
from uuid import uuid4

import asyncpg
import structlog
from pydantic import ValidationError

from backend.collector.minute_attempts import MinuteAttempts
from backend.collector.rest import RestClient
from backend.features.invalidation import invalidate_basis, invalidate_basis_revisions
from backend.storage.collection_modes import candles_only
from backend.storage.models import MarkIndexCandle, utc_timestamp

log = structlog.get_logger(__name__)
MINUTE = timedelta(minutes=1)
LIVE_QUEUE_LIMIT = 256
LIVE_FLUSH_SECONDS = 1.0
TIMING_WINDOW = 300
LIVE_FLUSH_BACKOFF = (1.0, 2.0)
WRITER_RESTART_BACKOFF = 1.0
_NO_EVENT = object()
LIVE_OFFSET = 5
LIVE_LIMIT = 3  # Current unconfirmed minute plus the last two closed minutes.
ENDPOINTS = {
    "mark": "/api/v5/market/mark-price-candles",
    "index": "/api/v5/market/index-candles",
}
HISTORY = {
    "mark": "/api/v5/market/history-mark-price-candles",
    "index": "/api/v5/market/history-index-candles",
}


def endpoint_pacer(endpoint):
    """History budgets are 2/s each; recent repair shares the live 6/s client."""
    return CandlePacer(0.5 if endpoint in HISTORY.values() else 1 / 6)


def minute_now():
    return datetime.now(timezone.utc).replace(second=0, microsecond=0)


def storage_failure_reason(error):
    if isinstance(error, (TimeoutError, asyncpg.QueryCanceledError)):
        return "timeout"
    if isinstance(error, OSError):
        return "transport"
    if isinstance(error, (asyncpg.PostgresConnectionError, asyncpg.InterfaceError)):
        return "connection"
    if isinstance(error, asyncpg.TransactionRollbackError):
        return "transaction_rollback"
    if isinstance(error, asyncpg.InsufficientResourcesError):
        return "resources"
    if isinstance(error, asyncpg.OperatorInterventionError):
        return "operator_intervention"
    if (getattr(error, "sqlstate", None) or "").startswith("58"):
        return "postgres_io"
    return None


def timing_summary(samples):
    values = sorted(samples)
    if not values:
        return {"count": 0, "p50": None, "p95": None, "max": None}

    def percentile(p):
        index = (len(values) - 1) * p
        low = int(index)
        return values[low] + (values[min(low + 1, len(values) - 1)] - values[low]) * (
            index - low
        )

    return {
        "count": len(values),
        "p50": percentile(0.5),
        "p95": percentile(0.95),
        "max": values[-1],
    }


async def finish_shielded(task):
    """Finish accepted work even if shutdown cancellation is repeated."""
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    result = task.result()
    if cancelled:
        raise asyncio.CancelledError
    return result


class GapRows(list):
    """Keep raw gap visibility local to a scan when both repair lanes run."""

    def __init__(self, rows=(), *, had_gaps=False):
        super().__init__(rows)
        self.had_gaps = had_gaps


class RateLimitStop(RuntimeError):
    """Stop this owner on the first exchange rate-limit response."""


class CandlePacer:
    """Caller-anchored pacing without catch-up credit; one per endpoint."""

    def __init__(self, interval=1 / 6):
        self.interval = interval
        self.lock = asyncio.Lock()
        self.next_request = 0.0
        self.counts = Counter(requests=0, failures=0, rate_limits=0)

    async def acquire(self, priority=0):
        async with self.lock:
            while self.next_request > monotonic():
                await asyncio.sleep(self.next_request - monotonic())
            self.next_request = monotonic() + self.interval
            self.counts["requests"] += 1

    def backoff(self, seconds=2):
        self.counts["rate_limits"] += 1
        self.next_request = max(self.next_request, monotonic() + seconds)

    async def close(self):
        pass


def parse_rows(payload, symbol, source, receipt):
    events, reasons = [], Counter()
    if not isinstance(payload, list) or len(payload) > 100:
        return events, Counter(shape=1)
    for row in payload:
        if not isinstance(row, list) or len(row) != 6:
            reasons["shape"] += 1
            continue
        if str(row[5]) == "0":
            continue
        if str(row[5]) != "1":
            reasons["confirm"] += 1
            continue
        try:
            if not str(row[0]).isdigit() or int(row[0]) <= 0 or int(row[0]) % 60000:
                raise ValueError("unaligned timestamp")
            stamp = utc_timestamp(int(row[0]) / 1000)
            if stamp + MINUTE > receipt:
                reasons["future_close"] += 1
                continue
            events.append(
                MarkIndexCandle(
                    time=stamp,
                    symbol=symbol,
                    source=source,
                    open=row[1],
                    high=row[2],
                    low=row[3],
                    close=row[4],
                    receipt_timestamp=receipt,
                )
            )
        except (ValidationError, ValueError, OverflowError, OSError):
            reasons["invalid_row"] += 1
    return events, reasons


def candles_only_slots(modes, symbol, first, end):
    """Minutes inside [first, end) covered by a candles_only interval."""
    total = 0
    for row in modes:
        if row["symbol"] != symbol or row.get("mode") != "candles_only":
            continue
        start = row["valid_from"]
        stop = row["valid_to"] or end
        lo = max(first, start)
        hi = min(end, stop)
        if hi > lo:
            total += int((hi - lo) / MINUTE)
    return total


def _candles_only_exclusion(symbol, stamp):
    # Alias cm: the gap scan already uses m for the generated minute.
    return (
        f"NOT EXISTS (SELECT 1 FROM collection_modes cm WHERE cm.symbol={symbol} "
        f"AND cm.mode='candles_only' AND cm.valid_from<={stamp} "
        f"AND (cm.valid_to IS NULL OR {stamp}<cm.valid_to))"
    )


class MarkIndexCandleCollector:
    def __init__(self, database, clients, symbols, listing_times=None, modes=None):
        self.database, self.clients, self.symbols = database, clients, symbols
        self.listing_times = listing_times or (lambda: {})
        self.modes = modes or (lambda: [])
        self.idle = asyncio.Event()
        self.idle.set()
        self.stopped = False
        self.counts = Counter(
            requests=0,
            failures=0,
            revisions=0,
            gaps_pending=0,
            last_pass_seconds=0,
            writer_failures=0,
            writer_restarts=0,
            writer_dropped_rows=0,
            late_passes=0,
            skipped_slots=0,
            last_start_delay_seconds=0,
        )
        self.rows = Counter(mark=0, index=0)
        self.reasons = Counter()
        self.attempts = {s: MinuteAttempts() for s in ENDPOINTS}
        self.repair_cursor = None
        self.repair_pass_floor = None
        self.repair_pass_had_gaps = False
        self.repair_slow_walk = False
        self.repair_history_due = 0.0
        self.repair_passes = 0
        self.recent_scan_seen = False
        self.recent_has_gaps = False
        self.history_wake = asyncio.Event()
        self.pending_by_lane = {"recent": 0, "history": 0}
        self.repair_slots = {
            endpoint: asyncio.Semaphore(3)
            for endpoint in [*ENDPOINTS.values(), *HISTORY.values()]
        }

        self.timings = {
            lane: {
                metric: deque(maxlen=TIMING_WINDOW)
                for metric in ("http", "pacer_wait", "persist")
            }
            for lane in ("live", "recent_repair", "history_repair")
        }
        self.live_queue = asyncio.Queue(maxsize=LIVE_QUEUE_LIMIT)
        self.live_lock = asyncio.Lock()
        self.live_writer_task = None
        self.writer_closing = False
        self.live_batch = []
        self.live_pending_event = _NO_EVENT
        self.writer_stop_requested = False
        self.writer_flush_failures = Counter()
        self.last_live_slot = None
        self.writer_lag = deque(maxlen=TIMING_WINDOW)
        self.writer_stats = Counter(
            queue_peak=0, inflight=0, batches=0, max_lag=0, fetch_seconds=0
        )

    @staticmethod
    def lane(repair=False, history=False):
        return "history_repair" if history else "recent_repair" if repair else "live"

    def status(self):
        return {
            **self.counts,
            "writer_flush_failures": dict(self.writer_flush_failures),
            "timings_seconds": {
                lane: {
                    metric: timing_summary(samples)
                    for metric, samples in metrics.items()
                }
                for lane, metrics in self.timings.items()
            },
            "live_writer": {
                **self.writer_stats,
                "queue_depth": self.live_queue.qsize(),
                "queue_limit": self.live_queue.maxsize,
                "receipt_to_commit_seconds": timing_summary(self.writer_lag),
            },
            "repair_pass_state": (
                "walking"
                if self.repair_cursor is not None
                else "not_started"
                if not self.repair_passes
                else "complete_with_gaps"
                if self.repair_pass_had_gaps
                else "complete_clean"
            ),
            "repair_cursor": self.repair_cursor.isoformat()
            if self.repair_cursor
            else None,
            "repair_pass_floor": self.repair_pass_floor.isoformat()
            if self.repair_pass_floor
            else None,
            "repair_pass_had_gaps": self.repair_pass_had_gaps,
            "repair_slow_walk": self.repair_slow_walk,
            "repair_passes": self.repair_passes,
            "repair_history_due_in_seconds": max(
                0, self.repair_history_due - monotonic()
            ),
            "rows_by_source": dict(self.rows),
            "failures_by_reason": dict(self.reasons),
            "rate_limits": sum(
                c.pacer.counts["rate_limits"] for c in self.clients.values()
            ),
        }

    async def wait_for_live(self, repair=False, history=False):
        pause = repair and not history
        while True:
            if pause:
                await self.idle.wait()
            await self.database.wait_for_background()
            if not pause or self.idle.is_set():
                return

    async def request(self, symbol, source, *, history=False, repair=False, **query):
        endpoint = (HISTORY if history else ENDPOINTS)[source]
        if repair:
            async with self.repair_slots[endpoint]:
                return await self._request(
                    symbol, source, history=history, repair=True, **query
                )
        return await self._request(symbol, source, history=history, **query)

    async def _request(self, symbol, source, *, history=False, repair=False, **query):
        await self.wait_for_live(repair, history)
        if self.stopped:
            raise RateLimitStop("mark/index REST stopped")
        endpoint = (HISTORY if history else ENDPOINTS)[source]
        client = self.clients[endpoint]
        params = dict(
            instId=symbol if source == "mark" else symbol.removesuffix("-SWAP"),
            bar="1m",
            **query,
        )
        self.counts["requests"] += 1
        measured = {}
        began = monotonic()
        try:
            kwargs = {"timings": measured} if isinstance(client, RestClient) else {}
            payload = await client.get(
                endpoint + "?" + urlencode(params), 3 if repair else 0, **kwargs
            )
        except Exception as error:
            reason = (
                f"http_{error.status}"
                if getattr(error, "status", None)
                else f"okx_{error.code}"
                if getattr(error, "code", None)
                else "transport"
            )
            self.counts["failures"] += 1
            self.reasons[reason] += 1
            if (
                getattr(error, "status", None) == 429
                or str(getattr(error, "code", "")) == "50011"
            ):
                self.stopped = True
                raise RateLimitStop(reason) from error
            raise
        finally:
            lane = self.lane(repair, history)
            if "http" in measured or not isinstance(client, RestClient):
                self.timings[lane]["http"].append(
                    measured.get("http", monotonic() - began)
                )
            self.timings[lane]["pacer_wait"].append(measured.get("pacer_wait", 0))
        receipt = datetime.now(timezone.utc)
        events, reasons = parse_rows(payload, symbol, source, receipt)
        self.reasons.update(reasons)
        self.counts["failures"] += sum(reasons.values())
        return events, payload

    async def persist(self, events, repair=False, history=False):
        try:
            await self._persist(events, repair, history)
        except Exception:
            self.counts["failures"] += 1
            self.reasons["storage"] += 1
            raise

    @asynccontextmanager
    async def timed_transaction(self, repair=False, history=False):
        started = monotonic()
        try:
            async with self.database.transaction() as db:
                yield db
        finally:
            self.timings[self.lane(repair, history)]["persist"].append(
                monotonic() - started
            )

    async def _persist(self, events, repair=False, history=False):
        # Deduplicate a malformed repeated key before array INSERT.
        events = list({(e.time, e.symbol, e.source): e for e in events}.values())
        if not events:
            return
        await self.wait_for_live(repair, history)
        async with self.timed_transaction(repair, history) as db:
            inserted = await db.fetch(
                "INSERT INTO mark_index_candles"
                " (time,symbol,source,open,high,low,close,receipt_timestamp) "
                "SELECT * FROM unnest($1::timestamptz[],$2::text[],$3::text[],"
                "$4::numeric[],$5::numeric[],$6::numeric[],$7::numeric[],"
                "$8::timestamptz[]) "
                "ON CONFLICT DO NOTHING RETURNING time,symbol,source",
                [e.time for e in events],
                [e.symbol for e in events],
                [e.source for e in events],
                [e.open for e in events],
                [e.high for e in events],
                [e.low for e in events],
                [e.close for e in events],
                [e.receipt_timestamp for e in events],
            )
            # A second statement sees concurrent committed winners after conflict wait.
            revised = await db.fetch(
                "SELECT c.time,c.symbol,c.source,c.open,c.high,c.low,c.close "
                "FROM mark_index_candles c JOIN unnest($1::timestamptz[],$2::text[],"
                "$3::text[],$4::numeric[],$5::numeric[],$6::numeric[],$7::numeric[]) "
                "r(time,symbol,source,open,high,low,close) "
                "ON (c.time,c.symbol,c.source)=(r.time,r.symbol,r.source) "
                "WHERE (c.open,c.high,c.low,c.close) IS DISTINCT FROM "
                "(r.open,r.high,r.low,r.close)",
                [e.time for e in events],
                [e.symbol for e in events],
                [e.source for e in events],
                [e.open for e in events],
                [e.high for e in events],
                [e.low for e in events],
                [e.close for e in events],
            )
            first_revisions = []
            for row in revised:
                key = row["time"], row["symbol"], row["source"]
                claim = await db.fetchval(
                    "INSERT INTO mark_index_candle_revisions(time,symbol,source) "
                    "VALUES ($1,$2,$3) ON CONFLICT DO NOTHING RETURNING true",
                    *key,
                )
                if claim:
                    first_revisions.append((row["time"], row["symbol"]))
                    incoming = next(
                        e for e in events if (e.time, e.symbol, e.source) == key
                    )
                    await db.execute(
                        "INSERT INTO"
                        " quality_logs(time,event_id,data_type,symbol,"
                        "issue_type,severity,details) "
                        "VALUES"
                        " ($1,$2,'mark_index_candles',$3,"
                        "'confirmed_revision','warning',$4::jsonb)",
                        datetime.now(timezone.utc),
                        uuid4(),
                        row["symbol"],
                        json.dumps(
                            {
                                "minute": row["time"].isoformat(),
                                "source": row["source"],
                                "stored": [
                                    str(row[k])
                                    for k in ("open", "high", "low", "close")
                                ],
                                "incoming": [
                                    str(getattr(incoming, k))
                                    for k in ("open", "high", "low", "close")
                                ],
                            }
                        ),
                    )
            await invalidate_basis_revisions(db, first_revisions)
            accepted = {(r["time"], r["symbol"], r["source"]) for r in inserted}
            await invalidate_basis(
                db, [e for e in events if (e.time, e.symbol, e.source) in accepted]
            )
        self.rows.update(r["source"] for r in inserted)
        self.counts["revisions"] += len(revised)

    async def enqueue_live(self, events):
        self.check_live_writer()
        if self.writer_closing:
            raise RuntimeError("Live writer is shutting down")
        # Preserve _persist's per-response malformed duplicate handling.
        events = list({(e.time, e.symbol, e.source): e for e in events}.values())

        async def handoff():
            for event in events:
                if self.live_writer_task is None:
                    await self.live_queue.put(event)
                else:
                    put = asyncio.create_task(self.live_queue.put(event))
                    try:
                        await asyncio.wait(
                            {put, self.live_writer_task},
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        if self.live_writer_task.done():
                            self.check_live_writer()
                        await put
                    finally:
                        if not put.done():
                            put.cancel()
                        await asyncio.gather(put, return_exceptions=True)
                self.writer_stats["queue_peak"] = max(
                    self.writer_stats["queue_peak"], self.live_queue.qsize()
                )

        await finish_shielded(asyncio.create_task(handoff()))

    async def live_writer(self):
        # Retain accepted data when the supervisor restarts after a real bug.
        batch = self.live_batch
        keys = {(e.time, e.symbol, e.source) for e in batch}
        deadline = monotonic() + LIVE_FLUSH_SECONDS
        stopped = self.writer_stop_requested

        async def flush():
            nonlocal deadline
            if not batch:
                return
            started = monotonic()
            self.writer_stats["inflight"] = len(batch)
            stored = False
            for attempt in range(len(LIVE_FLUSH_BACKOFF) + 1):
                try:
                    await self.persist(batch)
                    stored = True
                    break
                except Exception as error:
                    reason = storage_failure_reason(error)
                    if reason is None:
                        raise
                    self.writer_flush_failures[reason] += 1
                    log.warning(
                        "mark_index_candles_live_flush_failed",
                        reason=reason,
                        attempt=attempt + 1,
                        rows=len(batch),
                        error=str(error),
                    )
                    if attempt < len(LIVE_FLUSH_BACKOFF):
                        await asyncio.sleep(LIVE_FLUSH_BACKOFF[attempt])
            if not stored:
                self.counts["writer_dropped_rows"] += len(batch)
                log.error("mark_index_candles_live_batch_dropped", rows=len(batch))
            committed = datetime.now(timezone.utc)
            for event in batch:
                if stored:
                    lag = max(0, (committed - event.receipt_timestamp).total_seconds())
                    self.writer_lag.append(lag)
                    self.writer_stats["max_lag"] = max(
                        self.writer_stats["max_lag"], lag
                    )
                self.live_queue.task_done()
            self.writer_stats["batches"] += int(stored)
            self.writer_stats["inflight"] = 0
            batch.clear()
            keys.clear()
            deadline = started + LIVE_FLUSH_SECONDS

        if stopped:
            await flush()
        while not stopped:
            if self.live_pending_event is not _NO_EVENT:
                event = self.live_pending_event
            elif not batch:
                event = await self.live_queue.get()
                deadline = max(deadline, monotonic())
            else:
                try:
                    if not self.live_queue.empty():
                        event = self.live_queue.get_nowait()
                    else:
                        event = await asyncio.wait_for(
                            self.live_queue.get(), max(0, deadline - monotonic())
                        )
                except TimeoutError:
                    await flush()
                    continue
            self.live_pending_event = event
            if event is None:
                self.writer_stop_requested = True
                self.live_queue.task_done()
                self.live_pending_event = _NO_EVENT
                stopped = True
            else:
                key = event.time, event.symbol, event.source
                if key in keys:
                    await flush()
                batch.append(event)
                keys.add(key)
                self.live_pending_event = _NO_EVENT
            if (
                stopped
                or len(batch) >= self.live_queue.maxsize
                or (monotonic() >= deadline and self.live_queue.empty())
            ):
                await flush()

    async def fetch_live(self):
        async def source_pass(source):
            work = asyncio.Queue()
            for symbol in sorted(self.symbols()):
                work.put_nowait(symbol)

            async def worker():
                while not work.empty():
                    symbol = work.get_nowait()
                    try:
                        events, _ = await self.request(symbol, source, limit=LIVE_LIMIT)
                        await self.enqueue_live(events)
                    except RateLimitStop:
                        raise
                    except Exception:
                        log.exception(
                            "mark_index_candles_live_failed",
                            symbol=symbol,
                            source=source,
                        )

            async with asyncio.TaskGroup() as tasks:
                for _ in range(min(3, work.qsize())):
                    tasks.create_task(worker())

        async with asyncio.TaskGroup() as tasks:
            for source in ENDPOINTS:
                tasks.create_task(source_pass(source))

    def check_live_writer(self):
        if self.live_writer_task is None:
            raise RuntimeError("Live writer has not been started")
        if self.live_writer_task.done():
            if self.writer_closing:
                self.live_writer_task.result()
                raise RuntimeError("Live writer has stopped")
            # Guard the supervisor itself too (e.g. cancellation before entry).
            try:
                self.live_writer_task.result()
            except (Exception, asyncio.CancelledError):
                log.exception("mark_index_candles_live_writer_task_restarting")
            else:
                log.error("mark_index_candles_live_writer_task_exited")
            self.counts["writer_failures"] += 1
            self.counts["writer_restarts"] += 1
            self.reasons["live_writer"] += 1
            self.live_writer_task = None
            self.start_live_writer()

    def start_live_writer(self):
        if self.live_writer_task is not None:
            self.check_live_writer()
            return self.live_writer_task
        self.writer_closing = False
        self.writer_stop_requested = False

        async def supervise():
            failures = 0
            while True:
                try:
                    await self.live_writer()
                    if not self.writer_closing:
                        raise RuntimeError("Live writer exited unexpectedly")
                    return
                except (Exception, asyncio.CancelledError):
                    self.counts["writer_failures"] += 1
                    self.counts["writer_restarts"] += 1
                    self.reasons["live_writer"] += 1
                    log.exception("mark_index_candles_live_writer_restarting")
                    failures += 1
                    await asyncio.sleep(
                        min(30, WRITER_RESTART_BACKOFF * 2 ** min(failures - 1, 5))
                    )

        self.live_writer_task = asyncio.create_task(
            supervise(), name="mark-index-live-writer"
        )
        return self.live_writer_task

    async def stop_live_writer(self):
        """Called after producers stop; shield all accepted rows through commit."""
        task = self.live_writer_task
        if task is None:
            return
        self.writer_closing = True

        async def drain():
            if not task.done():
                put = asyncio.create_task(self.live_queue.put(None))
                try:
                    await asyncio.wait({put, task}, return_when=asyncio.FIRST_COMPLETED)
                    if task.done():
                        task.result()
                    await put
                finally:
                    if not put.done():
                        put.cancel()
                    await asyncio.gather(put, return_exceptions=True)
            await task

        await finish_shielded(asyncio.create_task(drain()))
        # Failed tasks remain attached, so a subsequent pass cannot overlook them.
        self.live_writer_task = None

    def record_live_slot(self, scheduled, actual):
        scheduled_slot = int((scheduled - LIVE_OFFSET) // 60)
        actual_slot = max(scheduled_slot, int((actual - LIVE_OFFSET) // 60))
        previous = self.last_live_slot
        if previous is None:
            previous = scheduled_slot - 1
        self.counts["skipped_slots"] += max(0, actual_slot - previous - 1)
        self.last_live_slot = actual_slot
        delay = max(0, actual - scheduled)
        self.counts["last_start_delay_seconds"] = delay
        # Ignore ordinary sub-second asyncio wakeup jitter.
        self.counts["late_passes"] += int(delay >= 1)

    async def live_pass(self, *, scheduled_at=None):
        async with self.live_lock:
            self.check_live_writer()
            if self.writer_closing:
                raise RuntimeError("Live writer is shutting down")
            if scheduled_at is not None:
                self.record_live_slot(scheduled_at, time())
            started = monotonic()
            self.idle.clear()
            fetchers = asyncio.create_task(self.fetch_live())
            try:
                done, _ = await asyncio.wait(
                    {self.live_writer_task, fetchers},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if self.live_writer_task in done:
                    self.check_live_writer()
                await fetchers
                self.check_live_writer()
            finally:

                async def finish_fetchers():
                    fetchers.cancel()
                    await asyncio.gather(fetchers, return_exceptions=True)

                try:
                    await finish_shielded(asyncio.create_task(finish_fetchers()))
                finally:
                    self.idle.set()
                    elapsed = monotonic() - started
                    self.writer_stats["fetch_seconds"] = elapsed
                    self.counts["last_pass_seconds"] = elapsed

    async def gaps(self, start, end):
        """One index-only aggregate for complete windows; enumerate short pairs only."""
        await self.wait_for_live(True, start < minute_now() - timedelta(hours=23))
        symbols = sorted(self.symbols())
        for attempts in self.attempts.values():
            attempts.retain_symbols(set(symbols))
        floors = self.listing_times()
        mode_rows = self.modes()
        starts = []
        expected, full_expected, exhausted = {}, {}, {}
        for symbol in symbols:
            listed = floors.get(symbol, start)
            if listed.second or listed.microsecond:
                listed = listed.replace(second=0, microsecond=0) + MINUTE
            first = max(start, listed)
            starts.append(first)
            raw_slots = max(0, int((end - first) / MINUTE))
            slots = max(
                0, raw_slots - candles_only_slots(mode_rows, symbol, first, end)
            )
            for source in ENDPOINTS:
                key = symbol, source
                full_expected[key] = slots
                exhausted[key] = self.attempts[source].exhausted(symbol, first, end)
                counted = sum(
                    1
                    for minute in exhausted[key]
                    if not candles_only(mode_rows, symbol, minute)
                )
                expected[key] = slots - counted
        if not symbols or not any(full_expected.values()):
            return GapRows()
        args = [start, end, symbols]
        joins = ""
        if any(first > start for first in starts):
            args.append(starts)
            joins += (
                " JOIN unnest($3::text[],$4::timestamptz[]) f(symbol,first) "
                "ON c.symbol=f.symbol AND c.time>=f.first "
            )
        excluded = [
            (symbol, source, minute)
            for (symbol, source), minutes in exhausted.items()
            for minute in minutes
        ]
        eligible_count = ""
        if excluded:
            first_arg = len(args) + 1
            args.extend([list(v) for v in zip(*excluded)])
            joins += (
                f" LEFT JOIN unnest(${first_arg}::text[],${first_arg + 1}::text[],"
                f"${first_arg + 2}::timestamptz[]) x(symbol,source,time) "
                "ON (c.symbol,c.source,c.time)=(x.symbol,x.source,x.time) "
            )
            # Exclude exhausted slots from both numerator and denominator, even
            # if another writer has since filled an exhausted slot.
            eligible_count = ",count(*) FILTER (WHERE x.time IS NULL) AS eligible_n"
        async with self.database.transaction() as db:
            counts = await db.fetch(
                "SELECT c.symbol,c.source,count(*) AS n"
                + eligible_count
                + " FROM mark_index_candles c "
                + joins
                + " WHERE c.time >= $1 AND c.time < $2 "
                "AND c.symbol=ANY($3::text[]) AND "
                + _candles_only_exclusion("c.symbol", "c.time")
                + " GROUP BY 1,2",
                *args,
            )
            found = {(r["symbol"], r["source"]): r for r in counts}
            had_gaps = any(
                found.get(key, {}).get("n", 0) < slots
                for key, slots in full_expected.items()
            )
            short = [
                key
                for key, slots in expected.items()
                if found.get(key, {}).get("eligible_n", found.get(key, {}).get("n", 0))
                < slots
            ]
            if not short:
                return GapRows(had_gaps=had_gaps)
            first_by_symbol = dict(zip(symbols, starts))
            rows = await db.fetch(
                "SELECT p.symbol,p.source,m AS time FROM "
                "unnest($1::text[],$2::text[],$3::timestamptz[]) "
                "p(symbol,source,first) CROSS JOIN LATERAL "
                "generate_series(p.first,$4::timestamptz-interval '1 minute',"
                "interval '1 minute') m WHERE NOT EXISTS "
                "(SELECT 1 FROM mark_index_candles c WHERE c.symbol=p.symbol "
                "AND c.source=p.source AND c.time=m AND c.time >= $5 "
                "AND c.time<$4) AND "
                + _candles_only_exclusion("p.symbol", "m")
                + " ORDER BY m DESC,p.symbol,p.source",
                [key[0] for key in short],
                [key[1] for key in short],
                [first_by_symbol[key[0]] for key in short],
                end,
                start,
            )
        return GapRows(
            [
                r
                for r in rows
                if self.attempts[r["source"]].get((r["symbol"], r["time"])) < 3
            ],
            had_gaps=had_gaps,
        )

    async def repair_page(self, symbol, source, missing):
        now = minute_now()
        missing = sorted(
            m
            for m in missing
            if now - timedelta(days=7) <= m < now - 2 * MINUTE
            and self.attempts[source].get((symbol, m)) < 3
        )
        if not missing:
            return
        newest = missing[-1]
        # A page cannot span more than 100 slots. Requery remaining holes next sweep.
        wanted = {m for m in missing if m >= newest - 99 * MINUTE}
        history = min(wanted) < now - timedelta(hours=23)
        events, payload = await self.request(
            symbol,
            source,
            history=history,
            repair=True,
            limit=100,
            after=int((newest + MINUTE).timestamp() * 1000),
        )
        accepted = [e for e in events if e.time in wanted]
        await self.persist(accepted, True, history=history)
        present = {e.time for e in accepted}
        # Count only missing minutes on successful responses, never transport failures.
        # Three empty/omitting pages exhaust these slots, like candle_page.
        for minute in wanted - present:
            self.attempts[source].increment(symbol, minute)
        if payload == []:
            self.reasons["empty_repair_page"] += 1
        return present

    async def repair_sweep(self, start, end, lane="recent"):
        rows = await self.gaps(start, end)
        self.pending_by_lane[lane] = len(rows)
        self.counts["gaps_pending"] = sum(self.pending_by_lane.values())
        found = getattr(rows, "had_gaps", bool(rows))
        groups = {}
        for row in rows:
            groups.setdefault((row["symbol"], row["source"]), []).append(row["time"])

        async def source_repair(source):
            work = asyncio.Queue()
            for (symbol, kind), missing in groups.items():
                if kind == source:
                    work.put_nowait((symbol, missing))

            async def worker():
                while not work.empty():
                    symbol, missing = work.get_nowait()
                    try:
                        accepted = await self.repair_page(symbol, source, missing)
                        self.pending_by_lane[lane] -= len(accepted or ())
                        self.counts["gaps_pending"] = sum(self.pending_by_lane.values())
                    except RateLimitStop:
                        raise
                    except Exception:
                        log.exception(
                            "mark_index_candles_repair_failed",
                            symbol=symbol,
                            source=source,
                        )

            async with asyncio.TaskGroup() as tasks:
                for _ in range(min(3, work.qsize())):
                    tasks.create_task(worker())

        async with asyncio.TaskGroup() as tasks:
            for source in ENDPOINTS:
                tasks.create_task(source_repair(source))

        return found

    async def recent_repair_iteration(self):
        end = minute_now() - 2 * MINUTE
        recent_gaps = await self.repair_sweep(end - 100 * MINUTE, end, lane="recent")
        self.recent_scan_seen = True
        self.recent_has_gaps = bool(recent_gaps)
        if recent_gaps:
            was_slow = self.repair_slow_walk
            self.repair_slow_walk = False
            self.repair_history_due = 0.0
            self.repair_pass_had_gaps = True
            if was_slow:
                self.history_wake.set()

    async def history_repair_iteration(self):
        if monotonic() < self.repair_history_due:
            return
        end = minute_now() - 2 * MINUTE
        lower = minute_now() - timedelta(days=7)
        top = end - 100 * MINUTE
        if self.repair_cursor is None:
            self.repair_cursor = top
            self.repair_pass_floor = lower
            self.repair_pass_had_gaps = self.recent_has_gaps
        cursor = min(self.repair_cursor, top)
        floor = max(lower, self.repair_pass_floor)
        if cursor > floor:
            start = max(floor, cursor - 100 * MINUTE)
            historical_gaps = await self.repair_sweep(start, cursor, lane="history")
            self.repair_pass_had_gaps |= bool(historical_gaps)
            self.repair_cursor = start
        if self.repair_cursor <= floor:
            self.repair_passes += 1
            self.repair_slow_walk = (
                self.recent_scan_seen
                and not self.repair_pass_had_gaps
                and not self.recent_has_gaps
            )
            self.repair_cursor = None
        self.repair_history_due = monotonic() + (300 if self.repair_slow_walk else 0)

    async def repair_iteration(self):
        # Also useful for deterministic one-iteration operational checks/tests.
        await asyncio.gather(
            self.recent_repair_iteration(), self.history_repair_iteration()
        )

    async def repair_loop(self):
        async def lane_loop(history):
            while True:
                if history:
                    self.history_wake.clear()
                try:
                    await (
                        self.history_repair_iteration()
                        if history
                        else self.recent_repair_iteration()
                    )
                except Exception:
                    if self.stopped:
                        raise
                    self.counts["failures"] += 1
                    self.reasons["gap_scan"] += 1
                    log.exception("mark_index_candles_gap_scan_failed", history=history)
                if history:
                    delay = max(30, self.repair_history_due - monotonic())
                    try:
                        await asyncio.wait_for(self.history_wake.wait(), delay)
                    except TimeoutError:
                        pass
                else:
                    await asyncio.sleep(30)

        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(lane_loop(False))
            tasks.create_task(lane_loop(True))

    async def live_loop(self):
        while True:
            # Absolute slots; startup joins at the next C+5, no catch-up burst.
            now = time()
            wake = (int((now - LIVE_OFFSET) // 60) + 1) * 60 + LIVE_OFFSET
            await asyncio.sleep(max(0, wake - now))
            await self.live_pass(scheduled_at=wake)

    async def run(self):
        writer = self.start_live_writer()

        async def lanes():
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(self.live_loop())
                tasks.create_task(self.repair_loop())

        workers = asyncio.create_task(lanes())
        try:
            while True:
                writer = self.live_writer_task
                done, _ = await asyncio.wait(
                    {writer, workers}, return_when=asyncio.FIRST_COMPLETED
                )
                if workers in done:
                    await workers
                    return
                self.check_live_writer()
        finally:

            async def shutdown():
                workers.cancel()
                await asyncio.gather(workers, return_exceptions=True)
                await self.stop_live_writer()

            await finish_shielded(asyncio.create_task(shutdown()))
