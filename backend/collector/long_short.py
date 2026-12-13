"""Bounded collector for OKX account and top-trader position ratios."""

import asyncio
from collections import Counter, deque
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from math import ceil
from time import monotonic, time
from urllib.parse import urlencode

import structlog
from pydantic import ValidationError

from backend.features.invalidation import invalidate
from backend.storage.collection_modes import candles_only
from backend.storage.models import LongShortRatio, utc_timestamp

log = structlog.get_logger(__name__)
PERIOD_SECONDS = 300
FIRST_LIMIT = 12  # One hour on an empty installation.
MAX_LIMIT = 100  # Official per-request cap; ~8h20m of five-minute samples.
REQUEST_INTERVAL = 0.21  # ~4.76/s globally.
CONCURRENCY = 4
# Probe first publication at ts+8..40s (2026-11-07); allow extra margin.
POLL_OFFSET_SECONDS = 60
LATE_START_TOLERANCE_SECONDS = 5  # Ignore normal wake-up jitter.
CATCHUP_DELAY_SECONDS = 90
CATCHUP_STOP_MARGIN_SECONDS = 20
BASE_PATH = "/api/v5/rubik/stat/contracts/long-short-account-ratio-contract"
ENDPOINTS = {
    "all_accounts": BASE_PATH,
    "top_accounts": BASE_PATH + "-top-trader",
    "top_positions": (
        "/api/v5/rubik/stat/contracts/long-short-position-ratio-contract-top-trader"
    ),
}

_request_symbol = ContextVar("long_short_request_symbol", default=None)


class LongShortPacer:
    """Anchor at the HTTP caller, with no task-hop grants or catch-up credits.

    OKX allows 5 requests per 2s per IP + instrument. Each round has at most
    three main and three catch-up calls per instrument. Metric-major ordering
    spaces main requests and full catch-up requests about 60s apart with 289
    symbols, outside the same 2s window. The per-instrument limit also covers
    sparse retries, small universes and late rounds.
    """

    def __init__(self):
        self.lock = asyncio.Lock()
        self.next_request = 0.0
        self.recent_requests = deque()
        self.counts = Counter(requests=0, failures=0, rate_limits=0)

    async def acquire(self, priority=0):
        async with self.lock:
            symbol = _request_symbol.get()
            while True:
                now = monotonic()
                while self.recent_requests and self.recent_requests[0][0] + 2 <= now:
                    self.recent_requests.popleft()
                matching = [
                    stamp
                    for stamp, instrument in self.recent_requests
                    if instrument == symbol
                ]
                due = self.next_request
                if len(matching) >= 5:
                    due = max(due, matching[0] + 2)
                if due <= now:
                    break
                await asyncio.sleep(due - now)
            if symbol is not None:
                self.recent_requests.append((now, symbol))
            self.next_request = now + REQUEST_INTERVAL
            self.counts["requests"] += 1

    def backoff(self, seconds=2):
        self.counts["rate_limits"] += 1
        self.next_request = max(self.next_request, monotonic() + seconds)

    async def close(self):
        pass


def parse_rows(payload, symbol, metric, receipt):
    """Keep raw Decimal ratios, reject bad rows individually, never clamp."""
    rows, reasons = [], Counter()
    if not isinstance(payload, list) or len(payload) > MAX_LIMIT:
        return rows, Counter(shape=1)
    for row in payload:
        if not isinstance(row, list) or len(row) != 2:
            reasons["shape"] += 1
            continue
        stamp, value = row
        try:
            if not str(stamp).isdigit():
                raise ValueError("not integer milliseconds")
            milliseconds = int(stamp)
            if milliseconds <= 0 or milliseconds % (PERIOD_SECONDS * 1000):
                raise ValueError("not a five-minute timestamp")
            source = utc_timestamp(milliseconds / 1000)
        except (ValueError, OverflowError, OSError):
            reasons["timestamp"] += 1
            continue
        if source > receipt:
            reasons["future_ts"] += 1
            continue
        try:
            rows.append(
                LongShortRatio(
                    time=source,
                    symbol=symbol,
                    metric=metric,
                    period="5m",
                    ratio=value,
                    receipt_timestamp=receipt,
                )
            )
        except ValidationError:
            reasons["ratio"] += 1
    return rows, reasons


def round_slot(now):
    """Most recent scheduled slot due at +60s, including immediate restart rounds."""
    seconds = int((now - POLL_OFFSET_SECONDS) // PERIOD_SECONDS) * PERIOD_SECONDS
    return datetime.fromtimestamp(seconds, timezone.utc)


class LongShortCollector:
    def __init__(self, database, rest, symbols, modes=None):
        self.database, self.rest, self.symbols = database, rest, symbols
        self.modes = modes or (lambda: [])
        self.latest = {}
        self.values = {}  # Last committed ratio per recent slot; empty on restart.
        self.known = set()
        self.started_slot = None
        self.counts = Counter(
            rounds=0,
            slots_started_late=0,
            rows=0,
            duplicates=0,
            failures=0,
            requests=0,
            last_round_seconds=0,
            catchup_requests=0,
            catchup_recovered=0,
            catchup_still_missing=0,
        )
        self.reasons = Counter()
        self.last_round = {
            "slot": None,
            "start_delay_seconds": None,
            "round_seconds": 0,
            "overrun": False,
        }

    def status(self):
        return {
            **self.counts,
            **self.last_round,
            "failures_by_reason": dict(self.reasons),
            "rate_limits": self.rest.pacer.counts["rate_limits"],
        }

    # This is a live source: its small pool transactions must not wait on the
    # trade writer's background latch. Repairs/history retain that latch.
    async def load_latest(self, symbols):
        # Index probes, not a seven-day aggregate scan. Restart recovery needs
        # only persisted source watermarks; normal rounds reuse these in memory.
        new = sorted(set(symbols) - self.known)
        if not new:
            return
        async with self.database.transaction() as db:
            rows = await db.fetch(
                "SELECT s.symbol,m.metric,r.time FROM unnest($1::text[]) s(symbol) "
                "CROSS JOIN unnest($2::text[]) m(metric) LEFT JOIN LATERAL "
                "(SELECT time FROM long_short_ratios WHERE symbol=s.symbol "
                "AND metric=m.metric AND period='5m' AND time >= $3 "
                "ORDER BY time DESC LIMIT 1) r ON true",
                new,
                list(ENDPOINTS),
                datetime.now(timezone.utc) - timedelta(days=7),
            )
        for row in rows:
            if row["time"] is not None:
                self.latest[(row["symbol"], row["metric"])] = row["time"]
        self.known.update(new)

    def request_limit(self, symbol, metric, now):
        last = self.latest.get((symbol, metric))
        return (
            min(
                MAX_LIMIT,
                max(2, ceil((now - last).total_seconds() / PERIOD_SECONDS) + 2),
            )
            if last
            else FIRST_LIMIT
        )

    async def persist(self, events):
        modes = self.modes()
        events = [
            event
            for event in events
            if not candles_only(modes, event.symbol, event.time)
        ]
        if not events:
            return
        # Only suppress consecutive equal observations, never a return to an
        # earlier ratio. Publish cache changes only after the batch commits.
        values = self.values.copy()
        changed, receipts = [], set()
        for e in events:
            key = e.time, e.symbol, e.metric, e.period
            identity = (*key, e.receipt_timestamp)
            if identity in receipts:
                continue
            receipts.add(identity)
            if values.get(key) != e.ratio:
                changed.append(e)
                values[key] = e.ratio
        inserted = []
        if changed:
            async with self.database.transaction() as db:
                inserted = await db.fetch(
                    "INSERT INTO long_short_ratios "
                    "(time,symbol,metric,period,ratio,receipt_timestamp) "
                    "SELECT * FROM unnest($1::timestamptz[],$2::text[],$3::text[],"
                    "$4::text[],$5::numeric[],$6::timestamptz[]) "
                    "ON CONFLICT DO NOTHING RETURNING time,symbol,metric,period,"
                    "receipt_timestamp",
                    [e.time for e in changed],
                    [e.symbol for e in changed],
                    [e.metric for e in changed],
                    [e.period for e in changed],
                    [e.ratio for e in changed],
                    [e.receipt_timestamp for e in changed],
                )
                accepted = {
                    (
                        r["time"],
                        r["symbol"],
                        r["metric"],
                        r["period"],
                        r["receipt_timestamp"],
                    )
                    for r in inserted
                }
                await invalidate(
                    db,
                    [
                        e
                        for e in changed
                        if (e.time, e.symbol, e.metric, e.period, e.receipt_timestamp)
                        in accepted
                    ],
                )
        self.counts["rows"] += len(inserted)
        self.counts["duplicates"] += len(events) - len(inserted)
        fetched = {(e.time, e.symbol, e.metric, e.period) for e in events}
        pairs = {(e.symbol, e.metric, e.period) for e in events}
        # Retain only fetched slots for successful pairs (at most 100 each).
        # Failed pairs keep their last committed values until a later round.
        self.values = {
            k: v
            for k, v in values.items()
            if (k[1], k[2], k[3]) not in pairs or k in fetched
        }
        for e in events:
            key = e.symbol, e.metric
            self.latest[key] = max(e.time, self.latest.get(key, e.time))

    async def round(self):
        started, wall_started = monotonic(), time()
        expected = round_slot(wall_started)
        self.started_slot = expected
        slot = expected.timestamp()
        delay = wall_started - (slot + POLL_OFFSET_SECONDS)
        self.last_round.update(
            slot=expected.isoformat(),
            start_delay_seconds=delay,
            round_seconds=0,
            overrun=False,
        )
        self.counts["slots_started_late"] += int(delay > LATE_START_TOLERANCE_SECONDS)
        catchup_at = started + (
            slot + POLL_OFFSET_SECONDS + CATCHUP_DELAY_SECONDS - wall_started
        )
        stop = started + (
            slot + PERIOD_SECONDS - CATCHUP_STOP_MARGIN_SECONDS - wall_started
        )
        missing, recovered = set(), set()
        self.counts["rounds"] += 1
        symbols = sorted(self.symbols())
        # Drop inactive in-memory identities; reactivation reads durable history.
        self.known.intersection_update(symbols)
        self.latest = {k: v for k, v in self.latest.items() if k[0] in self.known}
        self.values = {k: v for k, v in self.values.items() if k[1] in self.known}
        try:
            await self.load_latest(symbols)

            async def fetch_pair(symbol, metric, events, catchup):
                if catchup and monotonic() >= stop:
                    return
                limit = self.request_limit(symbol, metric, datetime.now(timezone.utc))
                self.counts["requests"] += 1
                if catchup:
                    self.counts["catchup_requests"] += 1
                token = _request_symbol.set(symbol)
                try:
                    data = await self.rest.get(
                        ENDPOINTS[metric]
                        + "?"
                        + urlencode(dict(instId=symbol, period="5m", limit=limit))
                    )
                except Exception as error:
                    status = getattr(error, "status", None)
                    code = getattr(error, "code", None)
                    reason = (
                        "http_" + str(status)
                        if status
                        else "okx_" + str(code)
                        if code
                        else "transport"
                    )
                    self.counts["failures"] += 1
                    self.reasons[reason] += 1
                    log.warning(
                        "long_short_request_failed",
                        symbol=symbol,
                        metric=metric,
                        reason=reason,
                    )
                    if not catchup and (
                        reason == "transport" or status in range(500, 600)
                    ):
                        missing.add((symbol, metric))
                    return  # Never retry 429/50011, or retry a catch-up attempt.
                finally:
                    _request_symbol.reset(token)
                rows, reasons = parse_rows(
                    data, symbol, metric, datetime.now(timezone.utc)
                )
                if data == []:
                    reasons["empty"] += 1
                self.reasons.update(reasons)
                self.counts["failures"] += sum(reasons.values())
                events.extend(rows)
                latest = max((row.time for row in rows), default=None)
                if catchup:
                    if latest is not None and latest >= expected:
                        recovered.add((symbol, metric))
                elif data == [] or (latest is not None and latest < expected):
                    missing.add((symbol, metric))

            async def fetch_pass(pairs, events, catchup=False):
                work = asyncio.Queue()
                for pair in pairs:
                    work.put_nowait(pair)

                async def worker():
                    while not work.empty():
                        if catchup and monotonic() >= stop:
                            return
                        symbol, metric = work.get_nowait()
                        await fetch_pair(symbol, metric, events, catchup)

                async with asyncio.TaskGroup() as tasks:
                    for _ in range(min(CONCURRENCY, work.qsize())):
                        tasks.create_task(worker())

            pairs = [(symbol, metric) for metric in ENDPOINTS for symbol in symbols]
            events = []
            await fetch_pass(pairs, events)
            # Commit the main pass immediately; catch-up uses the same batched path.
            # Delayed commits still share feature invalidations and real receipts.
            await self.persist(events)
            if missing and monotonic() < stop:
                events = []
                try:
                    # Includes pacing/backoff and HTTP reads.
                    # Cancellation prevents a pacer waiter sending after the cutoff.
                    async with asyncio.timeout(stop - monotonic()):
                        await asyncio.sleep(max(0, catchup_at - monotonic()))
                        catchup_pairs = [pair for pair in pairs if pair in missing]
                        await fetch_pass(catchup_pairs, events, catchup=True)
                except TimeoutError:
                    pass  # Remaining pairs carry into catchup_still_missing.
                # Leave 20s after the request cutoff for the existing atomic batch.
                # If storage cannot finish by the next slot, propagate its timeout.
                async with asyncio.timeout(
                    stop + CATCHUP_STOP_MARGIN_SECONDS - monotonic()
                ):
                    await self.persist(events)
        finally:
            self.counts["catchup_recovered"] += len(recovered)
            self.counts["catchup_still_missing"] += len(missing - recovered)
            self.counts["last_round_seconds"] = monotonic() - started
            self.last_round.update(
                round_seconds=self.counts["last_round_seconds"],
                overrun=time() > slot + PERIOD_SECONDS + POLL_OFFSET_SECONDS,
            )
            log.info("long_short_round", **self.status())

    async def run(self):
        # Join the latest due slot on restart. An overrun joins the newer due
        # slot immediately; sleeping first would skip its live observations.
        last_slot = None
        while True:
            now = time()
            slot = round_slot(now)
            if last_slot is not None and slot <= last_slot:
                wake = last_slot.timestamp() + PERIOD_SECONDS + POLL_OFFSET_SECONDS
                await asyncio.sleep(max(0, wake - now))
                continue  # Recheck the wall clock; never repeat a started slot.
            last_slot = slot
            try:
                await self.round()
            except Exception:
                self.counts["failures"] += 1
                self.reasons["storage"] += 1
                log.exception("long_short_round_failed")
            finally:
                # round() samples its own start; the due boundary may have
                # crossed since the scheduling check immediately above.
                if self.started_slot is not None:
                    last_slot = max(last_slot, self.started_slot)
