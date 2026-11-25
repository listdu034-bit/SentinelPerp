"""Bounded, observational collector timings. No scheduling/admission decisions."""

import asyncio
from collections import Counter, deque
from contextvars import ContextVar
from math import ceil
from time import monotonic, process_time

import structlog

log = structlog.get_logger(__name__)

BOOK_REQUEST = ContextVar("book_request_diagnostics", default=None)
BOOK_WRITE = ContextVar("book_write_diagnostics", default=None)


class Samples:
    """Exact counts/max; percentiles of at most the latest 2048 samples."""

    def __init__(self):
        self.values = deque(maxlen=2048)
        self.count = 0
        self.maximum = 0.0
        self.over = [0, 0, 0]

    def add(self, seconds):
        seconds = max(0.0, seconds)
        self.values.append(seconds)
        self.count += 1
        self.maximum = max(self.maximum, seconds)
        for i, threshold in enumerate((0.1, 0.5, 1.0)):
            self.over[i] += seconds > threshold

    def status(self):
        ordered = sorted(self.values)

        def percentile(p):
            return ordered[max(0, ceil(len(ordered) * p) - 1)] if ordered else None

        return dict(
            count=self.count,
            p50_seconds=percentile(0.5),
            p95_seconds=percentile(0.95),
            max_seconds=self.maximum,
            over_100ms=self.over[0],
            over_500ms=self.over[1],
            over_1s=self.over[2],
        )


class LoopHealth:
    def __init__(self):
        self.samples = Samples()
        self.expected = None
        self.active_sweep = None
        self.wall = monotonic()
        self.cpu = process_time()
        self.last = dict(
            loop_lag=self.samples.status(),
            process_cpu_percent=None,
            interval_seconds=0.0,
        )

    def record(self, delay):
        self.samples.add(delay)
        if self.active_sweep is not None:
            self.active_sweep.loop_lag_max = max(self.active_sweep.loop_lag_max, delay)

    async def run(self):
        # Re-anchor after each wake: a block produces one sample, no catch-up burst.
        while True:
            self.expected = monotonic() + 0.1
            await asyncio.sleep(0.1)
            self.record(monotonic() - self.expected)

    def snapshot_interval(self):
        wall, cpu = monotonic(), process_time()
        elapsed = wall - self.wall
        self.last = dict(
            loop_lag=self.samples.status(),
            interval_seconds=elapsed,
            process_cpu_percent=100 * (cpu - self.cpu) / elapsed
            if elapsed > 0
            else None,
        )
        self.samples = Samples()
        self.wall, self.cpu = wall, cpu

    def status(self):
        return self.last


class SweepTimings:
    def __init__(self, close):
        self.close = close
        self.hedges = {}
        self.loop_lag_max = 0.0
        self.forgiven_count = 0
        self.forgiven_seconds = 0.0
        self.max_in_flight = dict.fromkeys(("cold", "hot", "full"), 0)
        self.reasons = {name: Counter() for name in ("books", "books-full")}
        self.endpoints = {
            name: {
                metric: Samples()
                for metric in (
                    "dispatch_delay",
                    "headers",
                    "body",
                    "enqueue_to_commit",
                    "publish_to_commit",
                    "admission_wait",
                    "http_incomplete",
                )
            }
            for name in ("books", "books-full")
        }
        self.write_waiting = Counter()
        self.write_failures = Counter()
        self.pending_writes = 0
        self.finished = False

    def status(self):
        return dict(
            close=self.close,
            hedges={k: dict(v) for k, v in self.hedges.items()},
            pending_writes=self.pending_writes,
            loop_lag_max_seconds=self.loop_lag_max,
            forgiven_count=self.forgiven_count,
            forgiven_seconds=self.forgiven_seconds,
            max_in_flight=dict(self.max_in_flight),
            endpoints={
                name: dict(
                    timings={k: v.status() for k, v in metrics.items()},
                    reasons=dict(self.reasons[name]),
                    writes_waited_backpressure=self.write_waiting[name],
                    write_failures=self.write_failures[name],
                )
                for name, metrics in self.endpoints.items()
            },
        )

    def write_finished(self, endpoint, committed):
        self.pending_writes -= 1
        if not committed:
            self.write_failures[endpoint] += 1
        if self.finished and self.pending_writes == 0:
            # A delayed durable write can outlive last_sweep; one bounded summary
            # on drain preserves its measurements, without retaining history.
            log.info("book_sweep_writes_drained", **self.status())


class RequestTiming:
    def __init__(self, sweep, endpoint, chosen):
        self.sweep, self.endpoint, self.chosen = sweep, endpoint, chosen
        self.started = None
        self.body_received = False
        self.headers_received = False
        self.on_start = None

    def start(self):
        self.started = monotonic()
        if self.on_start is not None:
            self.on_start()
        self.sweep.endpoints[self.endpoint]["dispatch_delay"].add(
            self.started - self.chosen
        )

    def headers(self):
        self.headers_received = True
        if self.started is not None:
            self.sweep.endpoints[self.endpoint]["headers"].add(
                monotonic() - self.started
            )

    def body(self):
        if self.started is not None and not self.body_received:
            self.body_received = True
            self.sweep.endpoints[self.endpoint]["body"].add(monotonic() - self.started)


class WriteTiming:
    def __init__(self, request):
        self.sweep, self.endpoint = request.sweep, request.endpoint
        self.started = monotonic()
        self.enqueued = None
        self.sweep.pending_writes += 1
        self.durable = False

    def admitted(self):
        self.enqueued = monotonic()
        self.sweep.endpoints[self.endpoint]["admission_wait"].add(
            self.enqueued - self.started
        )

    def committed(self):
        self.durable = True
        now = monotonic()
        metrics = self.sweep.endpoints[self.endpoint]
        metrics["publish_to_commit"].add(now - self.started)
        if self.enqueued is not None:
            metrics["enqueue_to_commit"].add(now - self.enqueued)

    def finish(self):
        self.sweep.write_finished(self.endpoint, self.durable)
