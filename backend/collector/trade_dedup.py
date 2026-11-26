"""Bounded recent IDs for live trade admission on a single event loop."""

import asyncio
from collections import deque
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from time import monotonic

import structlog

log = structlog.get_logger(__name__)

SEED_QUERY = """
SELECT s.symbol, t.trade_id
FROM unnest($1::text[]) s(symbol)
CROSS JOIN LATERAL (
    SELECT trade_id, time FROM trades
    WHERE trades.symbol = s.symbol AND time >= $2
    ORDER BY time DESC LIMIT $3
) t
ORDER BY t.time ASC
"""


class RecentTrades:
    def __init__(self, capacity):
        self.order = deque(maxlen=capacity)
        self.ids = set()
        self.admitted_max = None
        self.durable_max = None

    def remember(self, trade_id, number):
        if len(self.order) == self.order.maxlen:
            self.ids.remove(self.order[0])
        self.order.append(trade_id)
        self.ids.add(trade_id)
        if number is not None and (
            self.admitted_max is None or number > self.admitted_max
        ):
            self.admitted_max = number


def numeric(trade_id):
    # Decimal handles Unicode decimal digits and IDs beyond int's string limit.
    return Decimal(trade_id) if trade_id.isdecimal() else None


class TradeDedup:
    def __init__(self, capacity):
        self.capacity = capacity
        self.symbols = {}
        self.pending = {}
        self.received = self.committed = 0
        self.recent_hits = self.non_numeric = 0
        self.below_max_to_pk = self.below_max_inserted = self.below_max_conflict = 0
        self.seed_rows = 0
        self.seed_seconds = 0.0
        self.seed_failed = False
        self.seed_task = None

    def admit(self, symbol, trade_id):
        self.received += 1
        state = self.symbols.get(symbol)
        if state is None:
            state = self.symbols[symbol] = RecentTrades(self.capacity)
        if trade_id in state.ids:
            self.recent_hits += 1
            return False
        number = numeric(trade_id)
        below = False
        if number is None:
            self.non_numeric += 1
        elif state.admitted_max is not None and number <= state.admitted_max:
            self.below_max_to_pk += 1
            below = True
        key = symbol, trade_id
        # Retain admission-time attribution across eviction, pruning and commit.
        self.pending.setdefault(key, deque()).append((state, number, below))
        state.remember(trade_id, number)
        return True

    def commit_batch(self, rows, accepted):
        remaining = set(accepted)
        for row in rows:
            key = row.symbol, row.trade_id
            admissions = self.pending[key]
            state, number, below = admissions.popleft()
            if not admissions:
                del self.pending[key]
            inserted_key = row.time, *key
            inserted = inserted_key in remaining
            if inserted:
                remaining.remove(inserted_key)
                if number is not None and (
                    state.durable_max is None or number > state.durable_max
                ):
                    state.durable_max = number
            if below:
                if inserted:
                    self.below_max_inserted += 1
                else:
                    self.below_max_conflict += 1
        self.committed += len(rows)

    def forget(self, symbol):
        self.symbols.pop(symbol, None)

    def retain_symbols(self, symbols):
        for symbol in self.symbols.keys() - symbols:
            self.forget(symbol)

    async def seed(self, database, symbols, minutes, timeout):
        async def fetch():
            cutoff = datetime.now(timezone.utc) - timedelta(minutes=minutes)
            async with database.transaction() as connection:
                await connection.execute(
                    f"SET LOCAL statement_timeout = {max(1, int(timeout * 1000))}"
                )
                return await connection.fetch(
                    SEED_QUERY, sorted(symbols), cutoff, self.capacity
                )

        start = monotonic()
        self.seed_task = asyncio.create_task(fetch(), name="trade-dedup-seed")
        # Bound startup even if query cancellation or pool release takes longer.
        self.seed_task.add_done_callback(
            lambda task: task.exception() if not task.cancelled() else None
        )
        try:
            async with asyncio.timeout(timeout):
                rows = await asyncio.shield(self.seed_task)
            seeded = {}
            for row in rows:
                symbol, trade_id = row["symbol"], row["trade_id"]
                if symbol not in seeded:
                    seeded[symbol] = RecentTrades(self.capacity)
                state = seeded[symbol]
                if trade_id not in state.ids:
                    state.remember(trade_id, numeric(trade_id))
            self.symbols = seeded
            self.seed_rows = len(rows)
        except Exception as error:
            self.seed_failed = True
            log.warning("trade_dedup_seed_failed", error_type=type(error).__name__)
        finally:
            if not self.seed_task.done():
                self.seed_task.cancel()
            self.seed_seconds = monotonic() - start

    def status(self, post_commit_queue_rows):
        return {
            "mode": "batch",
            "recent_hits": self.recent_hits,
            "below_max_to_pk": self.below_max_to_pk,
            "below_max_inserted": self.below_max_inserted,
            "below_max_conflict": self.below_max_conflict,
            "non_numeric": self.non_numeric,
            "symbols": len(self.symbols),
            "ids_held": sum(len(state.ids) for state in self.symbols.values()),
            "seed_rows": self.seed_rows,
            "seed_seconds": self.seed_seconds,
            "seed_failed": self.seed_failed,
            "post_commit_queue_rows": post_commit_queue_rows,
        }
