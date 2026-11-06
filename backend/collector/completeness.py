"""Minute mark/index samples and bounded, database-led historical repair."""

import asyncio
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from time import monotonic
from urllib.parse import urlencode

import structlog

from backend.collector.minute_attempts import MinuteAttempts
from backend.config.settings import Settings
from backend.features.invalidation import invalidate
from backend.storage.collection_floors import CollectionFloors
from backend.storage.models import Candle, MarkIndexPrice, Trade, utc_timestamp

log = structlog.get_logger(__name__)
MINUTE = timedelta(minutes=1)


def minute_now():
    return datetime.now(timezone.utc).replace(second=0, microsecond=0)


class Completeness:
    """Own one small page per transaction; never put historical work in Redis."""

    def __init__(self, database, rest, quality, symbols, listing_times=None):
        self.database, self.rest, self.quality = database, rest, quality
        self.symbols = symbols
        self.settings = getattr(database, "settings", None) or Settings(_env_file=None)
        self.floors = CollectionFloors(missing_ttl_seconds=3600)
        self.listing_times = listing_times or (lambda: {})
        self.candle_attempts = MinuteAttempts()
        self.counts = Counter(
            {
                "missing_candle_minutes": 0,
                "missing_candle_minutes_recent": 0,
                "short_trade_minutes": 0,
                "candles_written": 0,
                "trade_minutes_repaired": 0,
                "price_poll_failures": 0,
                "candle_failures": 0,
                "trade_repair_failures": 0,
            }
        )
        self.listing_floor = {}
        self.attempts = {}
        self.startup_cursor = None

    def enabled_status(self):
        return {
            "trade_repair": self.settings.trade_repair_enabled,
            "candle_repair": self.settings.candle_repair_enabled,
            "candle_backfill": self.settings.candle_backfill_enabled,
            "mark_index": self.settings.mark_index_enabled,
        }

    def start_tasks(self):
        """Schedule enabled owners only; disabled tasks must not stop live feeds."""
        owners = [
            (self.settings.mark_index_enabled, self.prices_loop, "mark-index"),
            (
                self.settings.candle_repair_enabled
                or self.settings.candle_backfill_enabled,
                self.candles_loop,
                "candle-repair",
            ),
            (self.settings.trade_repair_enabled, self.trades_loop, "trade-repair"),
        ]
        return [
            asyncio.create_task(callback(), name=name)
            for enabled, callback, name in owners
            if enabled
        ]

    async def wait_for_live(self):
        """Pause historical work with hysteresis; prices have an independent loop."""
        gate = getattr(self.database, "wait_for_background", None)
        if gate is not None:
            await gate()

    async def poll_prices(self, sample=None):
        sample = sample or minute_now()
        # Both bulk calls happen even if one fails. Never poll per instrument.
        results = await asyncio.gather(
            self.rest.get("/api/v5/public/mark-price?instType=SWAP", 0),
            self.rest.get("/api/v5/market/index-tickers?quoteCcy=USDT", 0),
            return_exceptions=True,
        )
        marks, indexes = results
        for result in results:
            if isinstance(result, Exception):
                self.counts["price_poll_failures"] += 1
                log.warning("price_poll_failed", error=str(result))
        if isinstance(marks, Exception):
            return
        indexes = (
            {}
            if isinstance(indexes, Exception)
            else {row["instId"]: row for row in indexes}
        )
        events = []
        issues = []
        for row in marks:
            symbol = row["instId"]
            if symbol not in self.symbols():
                continue
            index = indexes.get(symbol.removesuffix("-SWAP"))
            try:
                event = MarkIndexPrice(
                    time=sample,
                    symbol=symbol,
                    receipt_timestamp=datetime.now(timezone.utc),
                    mark_price=row["markPx"],
                    mark_timestamp=utc_timestamp(int(row["ts"]) / 1000),
                    index_price=index["idxPx"] if index else None,
                    index_timestamp=utc_timestamp(int(index["ts"]) / 1000)
                    if index
                    else None,
                )
                events.append(event)
                if event.index_price is None:
                    issues.append(("mark_index", symbol, "missing_index", {}))
                elif abs(event.mark_price / event.index_price - 1) > Decimal(".01"):
                    issues.append(
                        (
                            "mark_index",
                            symbol,
                            "large_basis",
                            {
                                "mark_price": str(event.mark_price),
                                "index_price": str(event.index_price),
                            },
                        )
                    )
            except Exception:
                self.counts["price_poll_failures"] += 1
                log.exception("price_sample_failed", symbol=symbol)

        if events:
            await self.database.insert_batch(events)
            self.counts["price_samples"] += len(events)
        for issue in issues:
            await self.quality.issue(*issue)

    async def prices_loop(self):
        if not self.settings.mark_index_enabled:
            return
        while True:
            sample = minute_now()
            try:
                await self.poll_prices(sample)
            except Exception:
                self.counts["price_poll_failures"] += 1
                log.exception("price_poll_failed")
            # A poll that crosses the boundary owes the next minute immediately.
            # Sleeping to a boundary computed at completion would skip that minute.
            due = sample + MINUTE
            await asyncio.sleep(
                max(0, (due - datetime.now(timezone.utc)).total_seconds())
            )

    def observe_trade(self, event):
        self.floors.observe("trades", event.symbol, event.time)

    def candle_start(self, symbol, start):
        listed = self.listing_times().get(symbol)
        if listed is not None:
            # A genuine exchange listing bound takes precedence over inferred history.
            return max(start, listed)
        inferred = self.listing_floor.get(symbol)
        if inferred:
            floor, expires = inferred
            if monotonic() < expires:
                return max(start, floor)
            del self.listing_floor[symbol]
        return start

    async def candle_gaps(self, start, end, symbols=None):
        symbols = sorted(self.symbols() if symbols is None else symbols)
        if not symbols:
            return []
        async with self.database.transaction() as conn:
            return await conn.fetch(
                "SELECT s.symbol,m AS time FROM unnest($1::text[],$2::timestamptz[]) "
                "s(symbol,first_minute) CROSS JOIN LATERAL generate_series("
                "s.first_minute,$3::timestamptz-interval '1 minute',"
                "interval '1 minute') m WHERE NOT EXISTS (SELECT 1 FROM candles c "
                "WHERE c.symbol=s.symbol AND c.exchange='OKX' AND c.interval='1m' "
                "AND c.time=m AND c.time >= $4 AND c.time < $3) "
                "ORDER BY m DESC,s.symbol",
                symbols,
                [self.candle_start(s, start) for s in symbols],
                end,
                start,
            )

    async def missing_candles(self, symbol, start, end):
        return [r["time"] for r in await self.candle_gaps(start, end, [symbol])]

    def candle_request(self, symbol, missing):
        wanted = {m for m in missing if self.candle_attempts.get((symbol, m)) < 3}
        if not wanted:
            return []
        newest = max(wanted)
        result = [newest]
        while len(result) < 100 and newest - len(result) * MINUTE in wanted:
            result.append(newest - len(result) * MINUTE)
        return result

    async def candle_page(self, symbol, missing, priority):
        await self.wait_for_live()
        requested = self.candle_request(symbol, missing)
        if not requested:
            return False
        newest = requested[0]
        for minute in requested:
            self.candle_attempts.increment(symbol, minute)
        query = urlencode(
            dict(
                instId=symbol,
                bar="1m",
                limit=len(requested),
                after=int((newest + MINUTE).timestamp() * 1000),
            )
        )
        rows = await self.rest.get("/api/v5/market/history-candles?" + query, priority)
        if not rows:
            if symbol not in self.listing_times():
                self.listing_floor[symbol] = (newest + MINUTE, monotonic() + 3600)
            return False
        wanted = set(requested)
        events = [
            Candle(
                time=utc_timestamp(int(r[0]) / 1000),
                symbol=symbol,
                receipt_timestamp=datetime.now(timezone.utc),
                open=r[1],
                high=r[2],
                low=r[3],
                close=r[4],
                volume=r[5],
            )
            for r in rows
            if str(r[8]) == "1" and utc_timestamp(int(r[0]) / 1000) in wanted
        ]
        if events:
            await self.wait_for_live()
            await self.database.insert_batch(events)
            self.counts["candles_written"] += len(events)
        accepted = {e.time for e in events}
        exhausted = sum(
            m not in accepted and self.candle_attempts.get((symbol, m)) == 3
            for m in requested
        )
        if exhausted:
            self.counts["candle_gap_exhausted"] += exhausted
            log.warning("candle_gap_unavailable", symbol=symbol, minutes=exhausted)
        oldest = min(utc_timestamp(int(r[0]) / 1000) for r in rows)
        if oldest > newest and symbol not in self.listing_times():
            self.listing_floor[symbol] = (oldest, monotonic() + 3600)
            return False
        return oldest

    async def candle_sweep(self, start, end, priority=2):
        await self.wait_for_live()
        active = set(self.symbols())
        self.candle_attempts.retain_symbols(active)
        self.listing_floor = {
            s: v for s, v in self.listing_floor.items() if s in active
        }
        gaps = await self.candle_gaps(start, end)
        key = (
            "missing_candle_minutes_recent"
            if priority == 2
            else "missing_candle_minutes"
        )
        self.counts[key] = len(gaps)
        groups = {}
        for row in gaps:
            groups.setdefault(row["symbol"], []).append(row["time"])
        for symbol, missing in groups.items():
            while requested := self.candle_request(symbol, missing):
                self.counts["candle_scan_symbol"] = symbol
                try:
                    await self.candle_page(symbol, missing, priority)
                except Exception:
                    self.counts["candle_failures"] += 1
                    log.exception("candle_repair_failed", symbol=symbol)
                # Each wanted minute is attempted at most once in this sweep,
                # even if OKX omits it or returns a transient empty page.
                attempted = set(requested)
                missing = [m for m in missing if m not in attempted]
                if self.candle_start(symbol, start) > max(requested):
                    break

    async def candles_loop(self):
        if not (
            self.settings.candle_repair_enabled or self.settings.candle_backfill_enabled
        ):
            return
        recent_due = 0.0 if self.settings.candle_repair_enabled else float("inf")
        history_due = 0.0
        cursor = lower_bound = None
        while True:
            try:
                now = monotonic()
                end = minute_now()
                if now >= recent_due:
                    await self.candle_sweep(end - timedelta(hours=2), end, 2)
                    recent_due = (
                        monotonic() + self.settings.repair_recent_interval_seconds
                    )
                elif self.settings.candle_backfill_enabled and cursor is not None:
                    lower_bound = max(lower_bound, end - timedelta(days=7))
                    lower = max(lower_bound, cursor - timedelta(minutes=100))
                    await self.candle_sweep(lower, cursor, 3)
                    cursor = lower
                    if cursor <= lower_bound:
                        cursor = None
                        history_due = (
                            monotonic() + self.settings.candle_history_interval_seconds
                        )
                elif self.settings.candle_backfill_enabled and now >= history_due:
                    # Keep the seven-day scan separate from the recent owner.
                    cursor = end - timedelta(hours=2)
                    lower_bound = end - timedelta(days=7)
                else:
                    wake = (
                        min(recent_due, history_due)
                        if self.settings.candle_backfill_enabled
                        else recent_due
                    )
                    await asyncio.sleep(max(0.1, wake - now))
            except Exception:
                self.counts["candle_sweep_failures"] += 1
                log.exception("candle_gap_query_failed")
                await asyncio.sleep(self.settings.repair_recent_interval_seconds)

    async def short_trade_minutes(self, start, end, limit, symbols=None):
        symbols = set(self.symbols() if symbols is None else symbols)
        async with self.database.transaction() as conn:
            floors = await self.floors.load(conn, "trades", symbols)
            if not floors:
                return []
            symbols = sorted(floors)
            excluded = [k for k, v in self.attempts.items() if v >= 3]
            return await conn.fetch(
                "SELECT c.symbol,c.time,c.volume FROM candles c "
                "JOIN unnest($3::text[],$4::timestamptz[]) f(symbol,first_trade) "
                "ON f.symbol=c.symbol AND c.time>=f.first_trade LEFT JOIN ("
                "SELECT symbol,date_trunc('minute',time) AS minute,"
                "sum(quantity) AS volume "
                "FROM trades WHERE exchange='OKX' AND time >= $1 AND time < $2 "
                "AND symbol=ANY($3::text[]) GROUP BY 1,2) t "
                "ON t.symbol=c.symbol AND t.minute=c.time "
                "WHERE c.exchange='OKX' AND c.interval='1m' AND c.time >= $1 "
                "AND c.time < $2 AND coalesce(t.volume,0)<c.volume "
                "AND NOT EXISTS (SELECT 1 FROM unnest($5::text[],$6::timestamptz[]) "
                "e(symbol,minute) WHERE e.symbol=c.symbol AND e.minute=c.time) "
                "ORDER BY c.time DESC,c.symbol LIMIT $7",
                start,
                end,
                symbols,
                [floors[s] for s in symbols],
                [k[0] for k in excluded],
                [k[1] for k in excluded],
                limit,
            )

    async def short_minutes(self, symbol, start, end):
        return await self.short_trade_minutes(
            start, end, self.settings.trade_repair_minutes_per_sweep, [symbol]
        )

    async def trade_minute(self, symbol, minute):
        """Page by IDs after the first timestamp page; preserve millisecond ties."""
        start = int(minute.timestamp() * 1000)
        query = dict(instId=symbol, type=2, after=start + 60000, limit=100)
        rows_by_id = {}
        for _ in range(200):  # Bound memory and calls even for pathological minutes.
            await self.wait_for_live()
            page = await self.rest.get(
                "/api/v5/market/history-trades?" + urlencode(query), 2
            )
            if not page:
                return list(rows_by_id.values())
            for row in page:
                if start <= int(row["ts"]) < start + 60000:
                    rows_by_id[row["tradeId"]] = row
            if min(int(row["ts"]) for row in page) < start:
                return list(rows_by_id.values())
            cursor = min(int(row["tradeId"]) for row in page)
            if query["type"] == 1 and cursor >= int(query["after"]):
                raise ValueError("trade history cursor did not advance")
            query.update(type=1, after=cursor)
        raise ValueError("trade history page limit exceeded")

    async def repair_trade(self, symbol, minute, volume):
        await self.wait_for_live()
        async with self.database.transaction() as conn:
            floors = await self.floors.load(conn, "trades", {symbol})
        if symbol not in floors or minute < floors[symbol]:
            return False
        key = symbol, minute
        if self.attempts.get(key, 0) >= 3:
            return False
        self.attempts[key] = self.attempts.get(key, 0) + 1
        try:
            rows = await self.trade_minute(symbol, minute)
            events = [
                Trade(
                    time=utc_timestamp(int(r["ts"]) / 1000),
                    symbol=symbol,
                    receipt_timestamp=datetime.now(timezone.utc),
                    trade_id=r["tradeId"],
                    price=r["px"],
                    quantity=r["sz"],
                    side=r["side"],
                )
                for r in rows
            ]
            if sum((e.quantity for e in events), Decimal(0)) != volume:
                raise ValueError("REST volume differs from candle")
            await self.wait_for_live()
            async with self.database.transaction() as conn:
                # The writer takes this same advisory lock for live trades. A late
                # pre-repair WS batch cannot append aggregate rows after replacement.
                await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", symbol)
                candle = await conn.fetchval(
                    "SELECT volume FROM candles WHERE symbol=$1 AND exchange='OKX' "
                    "AND time=$2 AND interval='1m' FOR UPDATE",
                    symbol,
                    minute,
                )
                if candle != volume:
                    raise ValueError("candle changed during repair")
                current = await conn.fetchval(
                    "SELECT coalesce(sum(quantity),0) FROM trades WHERE symbol=$1 "
                    "AND exchange='OKX' AND time >= $2 AND time < $3",
                    symbol,
                    minute,
                    minute + MINUTE,
                )
                if current == volume:
                    return True
                if current > volume:
                    raise ValueError("minute already exceeds candle volume")
                # Array binds keep the statement count and parameter count constant,
                # including REST minutes with up to 20,000 individual executions.
                # The aggregate dependency ensures DELETE precedes INSERT, even
                # when replacement IDs overlap the old WS representation.
                await conn.execute(
                    "WITH deleted AS (DELETE FROM trades "
                    "WHERE symbol=$1 AND exchange='OKX' AND time >= $2 "
                    "AND time < $3 RETURNING 1), written AS ("
                    "INSERT INTO trades (time,exchange,symbol,receipt_timestamp,"
                    "trade_id,trade_count,price,quantity,side) "
                    "SELECT r.time,'OKX',$1,$4,r.id,1,r.price,r.quantity,r.side "
                    "FROM unnest($5::timestamptz[],$6::text[],$7::numeric[],"
                    "$8::numeric[],$9::text[]) r(time,id,price,quantity,side) "
                    "CROSS JOIN (SELECT count(*) FROM deleted) barrier RETURNING 1) "
                    "INSERT INTO trade_repaired_minutes (time,symbol) "
                    "SELECT $2,$1 FROM (SELECT count(*) FROM written) barrier "
                    "ON CONFLICT DO NOTHING",
                    symbol,
                    minute,
                    minute + MINUTE,
                    datetime.now(timezone.utc),
                    [e.time for e in events],
                    [e.trade_id for e in events],
                    [e.price for e in events],
                    [e.quantity for e in events],
                    [e.side for e in events],
                )
                await conn.execute(
                    "DELETE FROM trade_notional_1m WHERE symbol=$1 AND time=$2",
                    symbol,
                    minute,
                )
                await conn.execute(
                    "INSERT INTO trade_notional_1m "
                    "SELECT time_bucket('1 minute',time),symbol,"
                    "sum(CASE WHEN side='buy' THEN price*quantity "
                    "ELSE -price*quantity END),sum(trade_count) FROM trades "
                    "WHERE symbol=$1 AND time >= $2 AND time < $3 GROUP BY 1,2",
                    symbol,
                    minute,
                    minute + MINUTE,
                )
                await invalidate(conn, events)
            self.counts["trade_minutes_repaired"] += 1
            return True
        except Exception as error:
            self.counts["trade_repair_failures"] += 1
            log.warning(
                "trade_repair_failed",
                symbol=symbol,
                minute=str(minute),
                error=str(error),
                attempt=self.attempts[key],
            )
            if self.attempts[key] == 3:
                await self.quality.issue(
                    "trade",
                    symbol,
                    "trade_gap_unrepaired",
                    {"minute": minute.isoformat(), "error": str(error)},
                )
            return False

    async def trade_sweep(self):
        await self.wait_for_live()
        end = minute_now() - 2 * MINUTE
        if self.startup_cursor is None:
            self.startup_cursor = end - timedelta(hours=2)
            self.startup_start = end - timedelta(hours=24)
        self.attempts = {
            k: v for k, v in self.attempts.items() if k[1] >= end - timedelta(hours=24)
        }
        async with self.database.transaction() as conn:
            floors = await self.floors.load(conn, "trades", set(self.symbols()))
        if not floors:
            self.startup_cursor = self.startup_start
            self.counts["short_trade_minutes"] = 0
            self.counts["trade_minutes_attempted_last_sweep"] = 0
            return
        budget = self.settings.trade_repair_minutes_per_sweep
        attempted = set()
        remaining_short = 0

        async def window(start, stop):
            nonlocal budget, remaining_short
            await self.wait_for_live()
            rows = await self.short_trade_minutes(start, stop, budget + 1)
            more = len(rows) > budget
            pending = False
            for row in rows[:budget]:
                key = row["symbol"], row["time"]
                if key in attempted:
                    continue
                attempted.add(key)
                budget -= 1
                if not await self.repair_trade(*key, row["volume"]):
                    remaining_short += 1
                    pending |= self.attempts.get(key, 0) < 3
            return more or pending

        await window(end - timedelta(hours=2), end)
        while budget and self.startup_cursor > max(
            self.startup_start, end - timedelta(hours=24)
        ):
            lower = max(self.startup_start, self.startup_cursor - timedelta(hours=1))
            if await window(lower, self.startup_cursor):
                break  # retry on the next sweep, never burn three attempts at once
            self.startup_cursor = lower
        self.counts["short_trade_minutes"] = remaining_short
        self.counts["trade_minutes_attempted_last_sweep"] = len(attempted)

    async def trades_loop(self):
        if not self.settings.trade_repair_enabled:
            return
        while True:
            try:
                await self.trade_sweep()
            except Exception:
                self.counts["trade_sweep_failures"] += 1
                log.exception("trade_gap_query_failed")
            await asyncio.sleep(self.settings.repair_recent_interval_seconds)
