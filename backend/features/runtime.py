"""APScheduler jobs owned and drained by the API lifespan."""

import asyncio
import logging
from datetime import datetime, timedelta, timezone

from apscheduler.schedulers.asyncio import AsyncIOScheduler

from backend.analysis.service import FeatureExtractionService
from backend.cases.service import CaseService, EmbeddingService
from backend.features.calculator import MarketFeatureCalculator
from backend.opportunities.service import OpportunityFinder

log = logging.getLogger(__name__)


class M2Runtime:
    def __init__(self, pool, discovery, settings):
        self.pool, self.discovery, self.settings = pool, discovery, settings
        self.calculator = MarketFeatureCalculator(pool)
        self.analysis = FeatureExtractionService(pool, settings)
        self.embeddings = EmbeddingService(settings)
        self.cases = CaseService(pool, self.embeddings, settings.openai_embedding_model)
        self.opportunities = OpportunityFinder(pool, self.cases, settings)
        self.scheduler = AsyncIOScheduler(timezone="UTC")
        self.running = set()
        self.stopping = False
        self.catalog_lock = asyncio.Lock()
        self.catalog = {}
        self.catalog_at = None

    async def instruments(self):
        async with self.catalog_lock:
            now = datetime.now(timezone.utc)
            if (
                self.catalog_at
                and (now - self.catalog_at).total_seconds()
                < self.settings.instrument_refresh_seconds
            ):
                return self.catalog
            symbols = await self.discovery.discover_instruments()
            markets = self.discovery.exchange.markets.values()
            self.catalog = {
                m["id"]: float(m["contractSize"])
                for m in markets
                if m["id"] in symbols and m.get("contractSize")
            }
            self.catalog_at = now
            return self.catalog

    async def _job(self, name, callback):
        if self.stopping:
            return
        task = asyncio.current_task()
        self.running.add(task)
        try:
            # Transaction advisory locks release on cancellation/connection failure.
            # Separate job keys permit a scan and a feature tick to run together.
            async with self.pool.acquire() as db:
                async with db.transaction():
                    key = 420210 if name == "features" else 420211
                    if not await db.fetchval(
                        "SELECT pg_try_advisory_xact_lock($1)", key
                    ):
                        return
                    await callback()
        finally:
            self.running.discard(task)

    async def feature_tick(self):
        async def calculate():
            now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
            # Revisit provisional rows through their finalization watermark.
            minutes = [now - timedelta(minutes=i) for i in (2, 7)]
            semaphore = asyncio.Semaphore(self.settings.feature_concurrency)
            catalog = await self.instruments()
            async with self.pool.acquire() as db:
                dirty = await db.fetch("SELECT * FROM feature_invalidations")
                # Recover provisional rows after a scheduler outage as well.
                provisional = await db.fetch(
                    "SELECT symbol, time FROM market_features_1m WHERE NOT is_final "
                    "AND time <= $1 ORDER BY time LIMIT 2000",
                    minutes[-1],
                )
            work = {(s, minutes[0]) for s in catalog}
            work.update(
                (r["symbol"], r["time"]) for r in provisional if r["symbol"] in catalog
            )
            chunks = []
            async with self.pool.acquire() as db:
                for row in dirty:
                    if row["symbol"] not in catalog:
                        continue
                    end = min(
                        row["last_minute"], row["first_minute"] + timedelta(minutes=59)
                    )
                    existing = await db.fetch(
                        "SELECT time FROM market_features_1m WHERE symbol=$1 "
                        "AND time >= $2 AND time <= $3",
                        row["symbol"],
                        row["first_minute"],
                        end,
                    )
                    required = {(row["symbol"], r["time"]) for r in existing}
                    work.update(required)
                    chunks.append((row, end, required))
            succeeded = set()

            async def one(symbol, minute):
                async with semaphore:
                    try:
                        await self.calculator.calculate(symbol, minute, catalog[symbol])
                        succeeded.add((symbol, minute))
                    except Exception:
                        log.exception("Feature calculation failed for %s", symbol)

            ordered = sorted(work, key=lambda item: (-item[1].timestamp(), item[0]))
            await asyncio.gather(*(one(s, m) for s, m in ordered))
            async with self.pool.acquire() as db:
                for row, end, required in chunks:
                    if not required <= succeeded:
                        continue
                    cursor = end + timedelta(minutes=1)
                    if end == row["last_minute"]:
                        await db.execute(
                            "DELETE FROM feature_invalidations "
                            "WHERE symbol=$1 AND generation=$2",
                            row["symbol"],
                            row["generation"],
                        )
                    else:
                        await db.execute(
                            "UPDATE feature_invalidations SET first_minute=$3 "
                            "WHERE symbol=$1 AND generation=$2",
                            row["symbol"],
                            row["generation"],
                            cursor,
                        )

        await self._job("features", calculate)

    async def opportunity_tick(self):
        async def scan():
            if not self.embeddings.configured():
                return
            # Sequential requests bound external API cost/rate, with
            # per-symbol isolation.
            for symbol in await self.instruments():
                try:
                    await self.opportunities.scan_symbol(symbol)
                except Exception:
                    log.exception("Opportunity scan failed for %s", symbol)

        await self._job("opportunities", scan)

    def start(self):
        self.analysis.start()
        if self.settings.m2_scheduler_enabled:
            for identifier, callback, minutes in [
                ("features", self.feature_tick, 1),
                ("opportunities", self.opportunity_tick, 5),
            ]:
                self.scheduler.add_job(
                    callback,
                    "cron",
                    minute=f"*/{minutes}",
                    second=10,
                    id=identifier,
                    max_instances=1,
                    coalesce=True,
                    misfire_grace_time=30,
                )
            self.scheduler.start()

    async def close(self):
        self.stopping = True
        if self.scheduler.running:
            self.scheduler.pause()
        for task in list(self.running):
            task.cancel()
        await asyncio.gather(*list(self.running), return_exceptions=True)
        if self.scheduler.running:
            self.scheduler.shutdown(wait=False)
        await self.analysis.close()
        await self.embeddings.close()
