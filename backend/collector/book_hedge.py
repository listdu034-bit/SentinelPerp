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

        All children return Outcome, so a failed HTTP child cannot abort the owner
        TaskGroup before the other response is considered. Cancellation still drains
        through the existing outer C+5 deadline.
        """
        from time import monotonic

        started = asyncio.Event()
        handoff = observation.on_start

        def on_start():
            started.set()
            if handoff is not None:
                handoff()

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

        original_task = group.create_task(original())

        async def hedge():
            nonlocal eligible, hedge_started
            await started.wait()
            await asyncio.sleep(threshold)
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
