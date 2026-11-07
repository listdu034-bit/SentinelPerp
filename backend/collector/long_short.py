"""One independent, bounded owner for OKX account counts (not position value)."""

import asyncio
from collections import Counter
from datetime import datetime, timedelta, timezone
from math import ceil
from time import monotonic, time
from urllib.parse import urlencode

import structlog
from pydantic import ValidationError

from backend.features.invalidation import invalidate
from backend.storage.models import LongShortRatio, utc_timestamp

log = structlog.get_logger(__name__)
PERIOD_SECONDS = 300
FIRST_LIMIT = 12  # One hour on an empty installation.
MAX_LIMIT = 100  # Official per-request cap; ~8h20m of five-minute samples.
REQUEST_INTERVAL = 0.21  # ~4.76/s globally; each instrument only has two calls/round.
CONCURRENCY = 4
# Probe first publication at ts+8..40s (2026-11-07); allow extra margin.
POLL_OFFSET_SECONDS = 60
BASE_PATH = "/api/v5/rubik/stat/contracts/long-short-account-ratio-contract"
ENDPOINTS = {"all_accounts": BASE_PATH, "top_accounts": BASE_PATH + "-top-trader"}


class LongShortPacer:
    """Anchor at the HTTP caller, with no task-hop grants or catch-up credits.

    OKX documents 5/2s per IP + Instrument ID. Both metrics share this pacer;
    two calls per instrument per five-minute round leave substantial margin.
    """

    def __init__(self):
        self.lock = asyncio.Lock()
        self.next_request = 0.0
        self.counts = Counter(requests=0, failures=0, rate_limits=0)

    async def acquire(self, priority=0):
        async with self.lock:
            while self.next_request > monotonic():
                await asyncio.sleep(self.next_request - monotonic())
            self.next_request = monotonic() + REQUEST_INTERVAL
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


class LongShortCollector:
    def __init__(self, database, rest, symbols):
        self.database, self.rest, self.symbols = database, rest, symbols
        self.latest = {}
        self.values = {}  # Last committed ratio per recent slot; empty on restart.
        self.known = set()
        self.counts = Counter(
            rounds=0, rows=0, duplicates=0, failures=0, requests=0, last_round_seconds=0
        )
        self.reasons = Counter()

    def status(self):
        return {
            **self.counts,
            "failures_by_reason": dict(self.reasons),
            "rate_limits": self.rest.pacer.counts["rate_limits"],
        }

    async def wait_for_live(self):
        await self.database.wait_for_background()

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
            await self.wait_for_live()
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
        started = monotonic()
        self.counts["rounds"] += 1
        symbols = sorted(self.symbols())
        # Drop inactive in-memory identities; reactivation reads durable history.
        self.known.intersection_update(symbols)
        self.latest = {k: v for k, v in self.latest.items() if k[0] in self.known}
        self.values = {k: v for k, v in self.values.items() if k[1] in self.known}
        events = []
        try:
            await self.wait_for_live()
            await self.load_latest(symbols)
            work = asyncio.Queue()
            for symbol in symbols:
                for metric in ENDPOINTS:
                    work.put_nowait((symbol, metric))

            async def worker():
                while not work.empty():
                    symbol, metric = work.get_nowait()
                    await self.wait_for_live()
                    limit = self.request_limit(
                        symbol, metric, datetime.now(timezone.utc)
                    )
                    self.counts["requests"] += 1
                    try:
                        data = await self.rest.get(
                            ENDPOINTS[metric]
                            + "?"
                            + urlencode(dict(instId=symbol, period="5m", limit=limit))
                        )
                    except Exception as error:
                        reason = (
                            "http_" + str(error.status)
                            if getattr(error, "status", None)
                            else "okx_" + str(error.code)
                            if getattr(error, "code", None)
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
                        continue  # At most one attempt for each symbol/metric/round.
                    rows, reasons = parse_rows(
                        data, symbol, metric, datetime.now(timezone.utc)
                    )
                    if data == []:
                        reasons["empty"] += 1
                    self.reasons.update(reasons)
                    self.counts["failures"] += sum(reasons.values())
                    events.extend(rows)

            async with asyncio.TaskGroup() as tasks:
                for _ in range(min(CONCURRENCY, work.qsize())):
                    tasks.create_task(worker())
            # One batched INSERT/transaction for the round; never Redis latest,
            # never the live writer queue. Delayed commits share feature invalidations.
            await self.persist(events)
        finally:
            self.counts["last_round_seconds"] = monotonic() - started
            log.info("long_short_round", **self.status())

    async def run(self):
        # Join immediately for recovery, then use absolute five-minute slots.
        while True:
            try:
                await self.round()
            except Exception:
                self.counts["failures"] += 1
                self.reasons["storage"] += 1
                log.exception("long_short_round_failed")
            now = time()
            wake = (
                int((now - POLL_OFFSET_SECONDS) // PERIOD_SECONDS) + 1
            ) * PERIOD_SECONDS + POLL_OFFSET_SECONDS
            await asyncio.sleep(max(0, wake - now))
