"""One bounded replacement per symbol, sharing the endpoint's existing budget."""

import asyncio
from dataclasses import dataclass


@dataclass
class Outcome:
    value: object = None
    error: Exception | None = None
    finished: float = 0.0


class BookHedges:
    def __init__(self):
        self.reserved = {name: set() for name in ("books", "books-full")}
        self.saved_candidates = {}
        self.originals = set()
        self.counts = {
            name: dict(
                started=0,
                won=0,
                original_won_after_hedge=0,
                failed=0,
                rows_saved=0,
                original_timeouts=0,
            )
            for name in ("books", "books-full")
        }

    async def race(
        self,
        *,
        symbol,
        endpoint,
        group,
        observation,
        fetch,
        hedge_fetch,
        threshold,
        maximum,
    ):
        """Return first valid response. Keep losing originals for an honest saved count.

        Both request tasks return Outcome, so one failure cannot abort the race
        before the other response is considered. Per-sweep ownership drains all
        originals through the existing outer C+5 deadline.
        """
        from time import monotonic

        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        started_at = None

        def on_start():
            nonlocal started_at
            started_at = loop.time()
            started.set()

        observation.on_start = on_start
        eligible = False
        hedge_started = False

        async def original():
            try:
                return Outcome(value=await fetch(), finished=monotonic())
            except Exception as error:
                if isinstance(error, TimeoutError):
                    self.counts[endpoint]["original_timeouts"] += 1
                return Outcome(error=error, finished=monotonic())

        # Python 3.12 eager_start runs the fetch inline through its first await:
        # consume the original prepaid ticket before the dispatcher can reserve
        # again. No global task factory, extra startup hop or dispatcher wait.
        original_task = asyncio.Task(original(), loop=loop, eager_start=True)
        self.originals.add(original_task)
        original_task.add_done_callback(self.originals.discard)

        # Losing originals are owned by this per-sweep set and the single
        # outer drain, not by an extra per-request joiner task.

        async def hedge():
            nonlocal eligible, hedge_started
            await started.wait()
            await asyncio.sleep(max(0, threshold - (loop.time() - started_at)))
            if observation.headers_received or original_task.done():
                return Outcome()
            eligible = True
            reserved = self.reserved[endpoint]
            if symbol in reserved or len(reserved) >= maximum:
                return Outcome()
            reserved.add(symbol)  # Includes waiting reservations; never overspend.

            def sent():
                nonlocal hedge_started
                hedge_started = True
                self.counts[endpoint]["started"] += 1

            try:
                value = await hedge_fetch(
                    sent,
                    lambda: (
                        observation.headers_received
                        or (
                            original_task.done()
                            and original_task.result().error is None
                        )
                    ),
                )
                return Outcome(value=value, finished=monotonic())
            except Exception as error:
                if hedge_started:
                    self.counts[endpoint]["failed"] += 1
                return Outcome(error=error, finished=monotonic())

        hedge_task = group.create_task(hedge())
        try:
            waiting = {original_task, hedge_task}
            original_error = None
            while waiting:
                done, waiting = await asyncio.wait(
                    waiting, return_when=asyncio.FIRST_COMPLETED
                )
                for task in sorted(done, key=lambda t: t.result().finished):
                    result = task.result()
                    if result.value is not None:
                        if task is original_task:
                            if hedge_started:
                                self.counts[endpoint]["original_won_after_hedge"] += 1
                            hedge_task.cancel()
                        else:
                            self.counts[endpoint]["won"] += 1
                            self.saved_candidates[symbol] = (endpoint, original_task)
                            # Do not cancel original: it may complete within the
                            # window, and can return its connection to the pool.
                        return result.value
                    if task is original_task:
                        if result.error is None:
                            hedge_task.cancel()
                            return None
                        original_error = result.error
                        if not eligible:
                            hedge_task.cancel()
                            raise original_error  # Preserve the early retry path.
            if original_error is not None:
                raise original_error
            return None
        finally:
            if not hedge_task.done():
                hedge_task.cancel()
            # Never detach cancellation cleanup or leak unobserved exceptions.
            await asyncio.gather(hedge_task, return_exceptions=True)

    def finish(self, pending):
        for symbol, (endpoint, original) in self.saved_candidates.items():
            if symbol not in pending and (
                original.cancelled()
                or not original.done()
                or original.result().error is not None
                or original.result().value is None
            ):
                self.counts[endpoint]["rows_saved"] += 1

    async def drain(self):
        remaining = [task for task in self.originals if not task.done()]
        if remaining:
            await asyncio.wait(remaining)

    async def close(self):
        remaining = [task for task in self.originals if not task.done()]
        for task in remaining:
            task.cancel()
        if remaining:
            await asyncio.gather(*remaining, return_exceptions=True)
