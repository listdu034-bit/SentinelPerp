"""TimescaleDB pooling and bounded, retryable batches."""

import asyncio
import json
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from datetime import datetime
from operator import attrgetter
from typing import AsyncIterator

import asyncpg
from pydantic import BaseModel

from backend.config.settings import Settings
from backend.features.invalidation import invalidate
from backend.storage.models import EVENT_TABLES, MarketEvent, Trade
from backend.utils.retry import io_retry

BOOK_WRITE_CAPACITY = 2 * 289


class TimescaleClient:
    """Flush at the row limit or deadline, retaining failed batches for retry.

    submit() returns a durability future. Callers acknowledge dedup only after
    that future completes. The queue is bounded to apply backpressure.
    """

    def __init__(self, settings: Settings):
        self.settings = settings
        self.pool: asyncpg.Pool | None = None
        self.queue: asyncio.Queue = asyncio.Queue(settings.buffer_max_size)
        self.worker: asyncio.Task | None = None
        self.book_queue: asyncio.Queue = asyncio.Queue(BOOK_WRITE_CAPACITY)
        self.book_worker: asyncio.Task | None = None
        self.accepting = False
        self.inserted_rows = 0
        self.duplicate_rows = 0
        self.pending_writes = lambda: 0
        self.remote_write_pressures = tuple
        self.background_paused = False
        self.background_pause_count = 0
        if settings.trade_ingest_mode == "batch":
            self.committed_trades = asyncio.Queue()
            self.uncommitted_trade_rows = 0
            self.post_commit_queue_rows = 0
            self.trade_queue_space = asyncio.Event()
            self.trade_queue_waiters = deque()

    def background_status(self) -> dict:
        """Latch historical work off until the live queue drains below low water."""
        depth = self.queue.qsize()
        pending = self.pending_writes()
        pressure = max(depth, pending)  # The queue is a subset, not extra work.
        pressures = [
            (pressure, self.settings.buffer_max_size),
            *self.remote_write_pressures(),
        ]
        if any(
            rows >= max(1, int(capacity * self.settings.background_pause_ratio))
            for rows, capacity in pressures
        ):
            if not self.background_paused:
                self.background_pause_count += 1
            self.background_paused = True
        elif all(
            rows <= int(capacity * self.settings.background_resume_ratio)
            for rows, capacity in pressures
        ):
            self.background_paused = False
        return {
            "paused": self.background_paused,
            "pause_count": self.background_pause_count,
            "queue_size": depth,
            "pending_writes": pending,
            "pressure": pressure,
            "queue_capacity": self.settings.buffer_max_size,
        }

    async def wait_for_background(self):
        while self.background_status()["paused"]:
            await asyncio.sleep(0.1)

    async def connect(self, *, search_path: str | None = None) -> None:
        """Open the shared pool and start the shared and REST-book writers."""
        pool_kwargs = {}
        if search_path:
            pool_kwargs["server_settings"] = {"search_path": search_path}
        async for attempt in io_retry(self.settings):
            with attempt:
                self.pool = await asyncpg.create_pool(
                    self.settings.database_url.get_secret_value(),
                    min_size=self.settings.db_pool_min_size,
                    max_size=self.settings.db_pool_size,
                    command_timeout=self.settings.db_command_timeout,
                    **pool_kwargs,
                )
        self.accepting = True
        self.worker = asyncio.create_task(self._writer(), name="db-writer")
        self.book_worker = asyncio.create_task(
            self._writer(self.book_queue), name="db-book-writer"
        )

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[asyncpg.Connection]:
        """Expose an acquired connection within an atomic transaction."""
        if self.pool is None:
            raise RuntimeError("Database is not connected")
        async with self.pool.acquire() as connection:
            async with connection.transaction():
                yield connection

    async def insert_batch(
        self, events: list[BaseModel]
    ) -> set[tuple[datetime, str, str]]:
        """Insert a heterogeneous batch atomically and idempotently."""
        groups: dict[type, list] = defaultdict(list)
        for event in events:
            if type(event) not in EVENT_TABLES:
                raise ValueError("Unsupported event model")
            groups[type(event)].append(event)
        async for attempt in io_retry(self.settings):
            with attempt:
                async with self.transaction() as connection:
                    inserted = []
                    accepted_trades = set()
                    # Shared symbol locks exclude CVD backfill; minute locks exclude
                    # replacement without blocking current-minute live traffic.
                    trade_symbols = sorted(
                        {e.symbol for e in events if isinstance(e, Trade)}
                    )
                    if trade_symbols:
                        # One round trip for the sorted lock set, not one per symbol.
                        await connection.execute(
                            "SELECT pg_advisory_xact_lock_shared(symbol) "
                            "FROM (SELECT DISTINCT hashtext(s) AS symbol "
                            "FROM unnest($1::text[]) AS s ORDER BY symbol) locks",
                            trade_symbols,
                        )
                    if trade_symbols:
                        trade_minutes = {
                            (e.symbol, int(e.time.timestamp()) // 60)
                            for e in events
                            if isinstance(e, Trade)
                        }
                        await connection.execute(
                            "SELECT pg_advisory_xact_lock(symbol,minute) "
                            "FROM (SELECT DISTINCT hashtext(s) AS symbol,m AS minute "
                            "FROM unnest($1::text[],$2::integer[]) r(s,m) "
                            "ORDER BY symbol,minute) locks",
                            [s for s, _ in trade_minutes],
                            [m for _, m in trade_minutes],
                        )
                    repaired = set()
                    if trade_symbols:
                        first = min(e.time for e in events if isinstance(e, Trade))
                        last = max(e.time for e in events if isinstance(e, Trade))
                        repaired = {
                            (r["symbol"], r["time"])
                            for r in await connection.fetch(
                                "SELECT symbol,time FROM trade_repaired_minutes "
                                "WHERE symbol=ANY($1::text[]) "
                                "AND time >= date_trunc('minute',$2::timestamptz) "
                                "AND time <= $3",
                                trade_symbols,
                                first,
                                last,
                            )
                        }
                    for model, rows in groups.items():
                        if model is Trade:
                            rows = [
                                r
                                for r in rows
                                if (r.symbol, r.time.replace(second=0, microsecond=0))
                                not in repaired
                            ]
                            if not rows:
                                continue
                        columns = list(model.model_fields)
                        placeholders = ", ".join(
                            f"${i}" for i in range(1, len(columns) + 1)
                        )
                        sql = (
                            f"INSERT INTO {EVENT_TABLES[model]} "
                            f"({', '.join(chr(34) + c + chr(34) for c in columns)}) "
                            f"VALUES ({placeholders}) ON CONFLICT DO NOTHING"
                        )
                        if model is Trade:
                            trade_values = attrgetter(*columns)
                            values = [trade_values(row) for row in rows]
                        else:
                            values = []
                            for row in rows:
                                data = row.model_dump()
                                values.append(
                                    tuple(
                                        json.dumps(row.model_dump(mode="json")[c])
                                        if isinstance(data[c], (dict, list))
                                        else data[c]
                                        for c in columns
                                    )
                                )
                        if issubclass(model, MarketEvent):
                            # One INSERT per chunk, with RETURNING: rejected PK
                            # duplicates must never schedule feature repair.
                            representatives = {(r.time, r.symbol): r for r in rows}
                            chunk_size = min(1000, 32767 // len(columns))
                            for offset in range(0, len(values), chunk_size):
                                chunk = values[offset : offset + chunk_size]
                                tuples = [
                                    "("
                                    + ", ".join(
                                        f"${i * len(columns) + j + 1}"
                                        for j in range(len(columns))
                                    )
                                    + ")"
                                    for i in range(len(chunk))
                                ]
                                returning = sql.split("VALUES ")[0] + "VALUES "
                                returning += ", ".join(tuples)
                                returning += (
                                    " ON CONFLICT DO NOTHING RETURNING time, symbol"
                                )
                                if model is Trade:
                                    returning = (
                                        "WITH accepted AS ("
                                        + returning.replace(
                                            "RETURNING time, symbol",
                                            "RETURNING time,symbol,price,quantity,"
                                            "side,trade_count,trade_id",
                                        )
                                        + "), minute_groups AS (SELECT "
                                        "time_bucket('1 minute',time) AS time,symbol,"
                                        "sum(CASE WHEN side='buy' THEN price*quantity "
                                        "ELSE -price*quantity END) AS notional,"
                                        "sum(trade_count) AS n FROM accepted "
                                        "GROUP BY 1,2), rolled AS ("
                                        "INSERT INTO trade_notional_1m "
                                        "SELECT time,symbol,notional,n "
                                        "FROM minute_groups a WHERE NOT EXISTS ("
                                        "SELECT 1 FROM collection_modes cm "
                                        "WHERE cm.symbol=a.symbol "
                                        "AND cm.valid_from<=a.time "
                                        "AND (cm.valid_to IS NULL OR "
                                        "a.time<cm.valid_to)) ORDER BY 2,1 "
                                        "ON CONFLICT (symbol,time) DO UPDATE SET "
                                        "signed_notional=trade_notional_1m.signed_notional"
                                        "+excluded.signed_notional,"
                                        "trade_count=trade_notional_1m.trade_count"
                                        "+excluded.trade_count RETURNING 1) "
                                        "SELECT time,symbol,trade_id FROM accepted"
                                    )
                                accepted = await connection.fetch(
                                    returning, *(v for row in chunk for v in row)
                                )
                                if model is Trade:
                                    accepted_trades.update(
                                        (r["time"], r["symbol"], r["trade_id"])
                                        for r in accepted
                                    )
                                inserted.extend(
                                    representatives[(r["time"], r["symbol"])]
                                    for r in accepted
                                )
                        else:
                            await connection.executemany(sql, values)
                    await invalidate(connection, inserted)
                # Count committed source rows only, including natural-key conflicts.
                self.inserted_rows += len(inserted)
                self.duplicate_rows += sum(
                    isinstance(e, MarketEvent) for e in events
                ) - len(inserted)
                return accepted_trades

    async def _put_live(self, item, worker) -> bool:
        waiters = self.trade_queue_waiters
        if not waiters and not self.queue.full():
            self.queue.put_nowait(item)
            return False

        # Preserve admission order among blocked callbacks and wake on writer exit.
        wake = self.trade_queue_space
        ticket = object()
        waiters.append(ticket)

        def writer_stopped(_):
            wake.set()

        worker.add_done_callback(writer_stopped)
        cancelled = False
        try:
            while (waiters[0] is not ticket or self.queue.full()) and not worker.done():
                wake.clear()
                try:
                    await wake.wait()
                except asyncio.CancelledError:
                    if item is None:
                        raise
                    # The retiring feed still owns this admitted trade.
                    cancelled = True
            if worker.done():
                await worker
                raise RuntimeError("Database writer stopped during admission")
            await self.queue.put(item)
            return cancelled
        finally:
            waiters.remove(ticket)
            wake.set()
            worker.remove_done_callback(writer_stopped)

    async def enqueue_trade(self, event: Trade) -> None:
        worker = self.worker
        if not self.accepting or worker is None:
            raise RuntimeError("Database writer is not running")
        if worker.done():
            await worker
            raise RuntimeError("Database writer stopped")
        cancelled = await self._put_live((event, None), worker)
        self.uncommitted_trade_rows += 1
        self.background_status()
        if cancelled:
            raise asyncio.CancelledError

    async def drain_trade_writer(self) -> None:
        """Flush the shared lane after the wrapper stops its producers."""
        worker = self.worker
        if worker is not None:
            if not worker.done():
                await self._put_live(None, worker)
            await worker

    async def submit(self, event: BaseModel) -> asyncio.Future:
        """Shared lane: keep WS/trade admission and backpressure unchanged."""
        return await self._submit(event, self.queue, self.worker)

    async def submit_book(self, event: BaseModel) -> asyncio.Future:
        """REST books alone use reserved admission and an independent writer."""
        return await self._submit(event, self.book_queue, self.book_worker)

    async def _submit(self, event, queue, worker):
        if not self.accepting or worker is None:
            raise RuntimeError("Database writer is not running")
        if worker.done():
            await worker  # propagate the actual failure
            raise RuntimeError("Database writer stopped")
        future = asyncio.get_running_loop().create_future()
        # Surface failures even if the submitting callback is cancelled.
        future.add_done_callback(
            lambda done: done.exception() if not done.cancelled() else None
        )
        enqueue = asyncio.create_task(queue.put((event, future)))
        try:
            await asyncio.wait([enqueue, worker], return_when=asyncio.FIRST_COMPLETED)
            if worker.done():
                if not enqueue.done():
                    enqueue.cancel()
                await asyncio.gather(enqueue, return_exceptions=True)
                await worker
                raise RuntimeError("Database writer stopped during admission")
            await enqueue
        except BaseException:
            if not enqueue.done():
                enqueue.cancel()
                await asyncio.gather(enqueue, return_exceptions=True)
            raise
        self.background_status()
        return future

    async def store(self, event: BaseModel) -> None:
        """Wait until an event is durably committed."""
        await asyncio.shield(await self.submit(event))

    async def _writer(self, queue=None) -> None:
        queue = self.queue if queue is None else queue
        batch_trades = (
            queue is self.queue and self.settings.trade_ingest_mode == "batch"
        )
        space = self.trade_queue_space if batch_trades else None
        batch = []
        try:
            while True:
                item = await queue.get()
                if space is not None:
                    space.set()
                if item is None:
                    queue.task_done()
                    break
                batch.append(item)
                deadline = asyncio.get_running_loop().time() + (
                    self.settings.batch_flush_seconds
                )
                stopping = False
                while len(batch) < self.settings.batch_size:
                    remaining = deadline - asyncio.get_running_loop().time()
                    if remaining <= 0:
                        break
                    try:
                        item = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        if space is not None:
                            space.set()
                        try:
                            item = await asyncio.wait_for(queue.get(), remaining)
                        except TimeoutError:
                            break
                    if item is None:
                        queue.task_done()
                        stopping = True
                        break
                    batch.append(item)
                if space is not None:
                    space.set()
                accepted = await self.insert_batch([row for row, _ in batch])
                trades = []
                for row, future in batch:
                    if future is None:
                        trades.append(row)
                    elif not future.done():
                        future.set_result(None)
                    queue.task_done()
                if trades:
                    self.uncommitted_trade_rows -= len(trades)
                    self.post_commit_queue_rows += len(trades)
                    self.committed_trades.put_nowait((trades, accepted))
                batch = []
                if stopping:
                    break
        except BaseException as error:
            for _, future in batch:
                if future is None:
                    self.uncommitted_trade_rows -= 1
                elif not future.done():
                    future.set_exception(error)
                queue.task_done()
            while not queue.empty():
                item = queue.get_nowait()
                if item is not None:
                    _, future = item
                    if future is None:
                        self.uncommitted_trade_rows -= 1
                    elif not future.done():
                        future.set_exception(error)
                queue.task_done()
            self.accepting = False
            raise

    async def query(
        self,
        table: str,
        symbol: str,
        start: datetime,
        end: datetime,
        limit: int = 1000,
    ) -> list[dict]:
        """Query a whitelisted table over a half-open UTC time range."""
        if table not in EVENT_TABLES.values():
            raise ValueError("Unsupported table")
        if not 1 <= limit <= 10000 or start >= end:
            raise ValueError("Invalid range or limit")
        if start.tzinfo is None or end.tzinfo is None:
            raise ValueError("Time bounds must have time zones")
        async with self.transaction() as connection:
            rows = await connection.fetch(
                f"SELECT * FROM {table} WHERE symbol=$1 "
                "AND time >= $2 AND time < $3 ORDER BY time LIMIT $4",
                symbol,
                start,
                end,
                limit,
            )
        return [dict(row) for row in rows]

    async def insert_feed_episode(self, row: dict) -> None:
        """Insert one finished episode. A duplicate primary key is a no-op."""
        if self.pool is None:
            raise RuntimeError("Database is not connected")
        await self.pool.execute(
            "INSERT INTO feed_episodes ("
            "started_at, ended_at, kind, process, label, channels, "
            "duration_seconds, max_lag_seconds, frames, catchup_frames, "
            "symbols_sample, first_symbol, reason) "
            "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) "
            "ON CONFLICT DO NOTHING",
            row["started_at"],
            row["ended_at"],
            row["kind"],
            row["process"],
            row["label"],
            row["channels"],
            row["duration_seconds"],
            row.get("max_lag_seconds"),
            row.get("frames"),
            row.get("catchup_frames"),
            row.get("symbols_sample"),
            row.get("first_symbol"),
            row.get("reason"),
        )

    async def close(self) -> None:
        """Drain both isolated lanes, even if one worker has failed."""
        self.accepting = False

        async def drain(queue, worker):
            if queue is self.queue and self.settings.trade_ingest_mode == "batch":
                await self.drain_trade_writer()
                return
            if worker is not None:
                if not worker.done():
                    await queue.put(None)
                await worker

        try:
            results = await asyncio.gather(
                drain(self.queue, self.worker),
                drain(self.book_queue, self.book_worker),
                return_exceptions=True,
            )
            for result in results:
                if isinstance(result, BaseException):
                    raise result
        finally:
            if self.pool is not None:
                await self.pool.close()
                self.pool = None
