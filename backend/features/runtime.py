"""APScheduler jobs owned and drained by the API lifespan."""

import asyncio
import json
import logging
import math
from contextlib import suppress
from datetime import datetime, timedelta, timezone
from time import monotonic

from apscheduler.schedulers.asyncio import AsyncIOScheduler

from backend.analysis.explain import ExplanationService
from backend.analysis.service import FeatureExtractionService
from backend.api.pipeline import RECENT_SQL, warm_hours
from backend.api.schemas import PipelineStatusResponse
from backend.cases.service import CaseService, EmbeddingService
from backend.features.calculator import MarketFeatureCalculator
from backend.features.cvd import refresh_query as cvd_refresh_query
from backend.features.hourly import HOURLY_LOCK, complete_window, upsert_hours
from backend.features.integrity import IntegrityChecks
from backend.features.invalidation import (
    FEATURE_HOLE_REPAIR_WINDOW,
    acknowledge_range,
    queue_table,
)
from backend.features.quality_state import queue_snapshot
from backend.library.analysis import CaseAnalysisService
from backend.library.case_anchors import LOCK as CASE_ANCHORS_LOCK
from backend.library.case_anchors import run_case_anchors_hourly
from backend.library.consensus_service import ConsensusService
from backend.library.cycle_analysis import run_pending as run_cycle_analysis
from backend.library.cycles import LOCK as CYCLE_LIBRARY_LOCK
from backend.library.cycles import run as run_cycle_library
from backend.library.mover_cases import prepare_mover_cases, request_queued_case
from backend.movers.live import run_tick
from backend.opportunities.chooser import (
    LATEST_DECISION_SQL,
    OPEN_SHADOW_DECISIONS_SQL,
    CircuitBreaker,
    _parse_pick_list,
    fill_jev_decision_outcomes,
    make_chooser,
    record_jev_decision,
    should_run_chooser,
)
from backend.opportunities.cycle_watch import LOCK as CYCLE_WATCH_LOCK
from backend.opportunities.cycle_watch import run as run_cycle_watch
from backend.opportunities.exit_signals import (
    evaluate_live_exit_signals,
    record_live_exit_observations,
)
from backend.opportunities.live import OPPORTUNITY_SCORE_LOCK
from backend.opportunities.live import run as score_hour
from backend.opportunities.phase_hourly import LOCK as PHASE_HOURLY_LOCK
from backend.opportunities.phase_hourly import run as run_phase
from backend.opportunities.picks import LOCK as COIN_PICKS_LOCK
from backend.opportunities.picks import generate_pick_reasons, record_failed_run
from backend.opportunities.picks import run_db_tick as run_coin_picks
from backend.opportunities.slots import LOCK as PICK_SLOTS_LOCK
from backend.opportunities.slots import (
    RECENT_UNFILLED_X2_SLOT_SYMS_SQL,
    publish_slots_redis,
    run_slots_db_tick,
)
from backend.opportunities.top_warning_live import LOCK as TOP_WARNING_LOCK
from backend.opportunities.top_warning_live import run as run_top_warning
from backend.opportunities.top_watch import LOCK as TOP_WATCH_LOCK
from backend.opportunities.top_watch import run as run_top_watch
from backend.storage.collection_floors import CollectionFloors
from backend.storage.collection_modes import QUERY as MODES_QUERY
from backend.storage.collection_modes import reference_floors
from backend.trading import real_replay
from backend.trading.executor import DemoTrader

log = logging.getLogger(__name__)
BASIS_CLEANUP_BATCH = 100
PIPELINE_HOURS_BUDGET_SECONDS = 30
FEATURE_SUMMARY_LOG_INTERVAL_SECONDS = 900.0
NONFINAL_LOOKBACK = timedelta(hours=24)
# Whitelisted exact-minute queues. Each keeps its own cleanup cursor and backlog.
EXACT_QUEUE_STATE = {
    "basis_feature_invalidations": ("basis_cleanup_cursor", "basis_backlog"),
    "liquidation_feature_invalidations": (
        "liquidation_cleanup_cursor",
        "liquidation_backlog",
    ),
}


def _feature_tick_has_anomaly(
    *,
    scheduled: int,
    completed_count: int,
    exhausted: bool,
    dirty_rows: dict[str, int],
    liquidation_dirty_rows: int,
    basis_backlog: dict,
    liquidation_backlog: dict,
    cvd_stats: dict,
) -> bool:
    if exhausted or completed_count < scheduled:
        return True
    if (
        dirty_rows.get("recent", 0) > 0
        or dirty_rows.get("history", 0) > 0
        or liquidation_dirty_rows > 0
    ):
        return True
    for backlog in (basis_backlog, liquidation_backlog):
        if backlog.get("oldest_pending_since") is not None:
            return True
        for key in ("queue_size", "cleanup_deleted", "no_feature", "not_in_catalog"):
            if (backlog.get(key) or 0) > 0:
                return True
    if cvd_stats.get("oldest_day") is not None:
        return True
    for key in ("markers", "rows", "remaining", "newest_day_remaining"):
        if (cvd_stats.get(key) or 0) > 0:
            return True
    return False


class M2Runtime:
    def __init__(self, pool, discovery, settings, redis=None):
        self.redis = redis
        self.pool, self.discovery, self.settings = pool, discovery, settings
        self.demo_trader = DemoTrader(settings)
        self.calculator = MarketFeatureCalculator(pool)
        self.analysis = FeatureExtractionService(pool, settings)
        self.explanations = ExplanationService(pool, settings, self.analysis.semaphore)
        self.case_analyses = CaseAnalysisService(
            pool, settings, self.analysis.semaphore
        )
        self.consensus = ConsensusService(pool, settings, self.analysis.semaphore)
        self.consensus_recovery = None
        self.embeddings = EmbeddingService(settings)
        self.cases = CaseService(pool, self.embeddings, settings.openai_embedding_model)
        self.scheduler = AsyncIOScheduler(timezone="UTC")
        self.running = set()
        self.stopping = False
        self.catalog_lock = asyncio.Lock()
        self.catalog = {}
        self.catalog_at = None
        self.floors = CollectionFloors()
        self.integrity = IntegrityChecks(pool, settings, self.floors)
        self.startup_cursor = None
        self.startup_end = None
        self.basis_cleanup_cursor = None
        self.basis_backlog = {}
        self.liquidation_cleanup_cursor = None
        self.liquidation_backlog = {}
        self.mover_failures = 0
        self.mover_case_attempts = {}
        self._cycle_watch_state = {}
        self._pick_slots_state = {}
        self._jev_breaker = CircuitBreaker()
        self._feature_summary_logged_at = None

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

    async def _job(self, name, callback, *, with_connection=False):
        if self.stopping:
            return
        task = asyncio.current_task()
        self.running.add(task)
        try:
            # Transaction advisory locks release on cancellation/connection failure.
            # Separate job keys permit a scan and a feature tick to run together.
            # 420211 stays reserved for the removed embedding opportunity scan.
            async with self.pool.acquire() as db:
                async with db.transaction():
                    key = {
                        "features": 420210,
                        "integrity": 420212,
                        "pipeline_hours": 420213,
                        "movers": 420214,
                        "hourly": HOURLY_LOCK,
                        "top_warning": TOP_WARNING_LOCK,
                        "top_watch": TOP_WATCH_LOCK,
                        "cycle_watch": CYCLE_WATCH_LOCK,
                        "pick_slots": PICK_SLOTS_LOCK,
                        "coin_picks": COIN_PICKS_LOCK,
                        "phase_hourly": PHASE_HOURLY_LOCK,
                        "cycle_library": CYCLE_LIBRARY_LOCK,
                        "case_anchors": CASE_ANCHORS_LOCK,
                        "opportunity_score": OPPORTUNITY_SCORE_LOCK,
                    }[name]
                    if not await db.fetchval(
                        "SELECT pg_try_advisory_xact_lock($1)", key
                    ):
                        return
                    if with_connection:
                        await callback(db)
                    else:
                        await callback()
        finally:
            self.running.discard(task)

    async def _feature_holes(self, db, catalog, start, end, limit):
        """Only candle-backed, closed minutes may create a historical feature."""
        floors = await self.floors.load(db, "market_features_1m", set(catalog))
        trades = await self.floors.load(db, "trades", set(catalog))
        intent = reference_floors(
            getattr(getattr(self, "calculator", None), "collection_modes", None) or [],
            set(catalog),
            end,
        )
        for symbol, first in intent.items():
            trades.setdefault(symbol, first)
            floors.setdefault(symbol, first)
        floors = {
            s: max(t, trades[s])
            for s, t in floors.items()
            if s in trades and max(t, trades[s]) < end
        }
        if not floors:
            return []
        symbols = sorted(floors)
        return await db.fetch(
            "SELECT c.symbol,c.time FROM candles c "
            "JOIN unnest($3::text[],$5::timestamptz[]) b(symbol,first_feature) "
            "ON b.symbol=c.symbol AND c.time>=b.first_feature WHERE c.exchange='OKX' "
            "AND c.interval='1m' AND c.time >= $1 AND c.time < $2 "
            "AND NOT EXISTS (SELECT 1 FROM market_features_1m f "
            "WHERE f.symbol=c.symbol AND f.time=c.time "
            "AND f.time >= $1 AND f.time < $2) "
            "ORDER BY c.time,c.symbol LIMIT $4",
            start,
            end,
            symbols,
            limit,
            [floors[s] for s in symbols],
        )

    async def maintain_exact_queue(self, table, catalog, limit=BASIS_CLEANUP_BATCH):
        """Rotate over bounded key batches; retention is actual feature existence.

        Features retain 180 days, not the raw candles' seven. Do not discard an old
        minute while its feature still exists (including delayed chunk removal).
        """
        state = EXACT_QUEUE_STATE.get(table)
        if state is None:
            raise ValueError("Unknown exact feature invalidation table")
        cursor_attr, backlog_attr = state
        cursor = getattr(self, cursor_attr, None)
        args = [*cursor, limit] if cursor else [limit]
        after = "WHERE (time,symbol)>($1::timestamptz,$2::text) " if cursor else ""
        limit_arg = len(args)
        args.append(list(catalog))
        catalog_arg = len(args)
        async with self.pool.acquire() as db:
            result = await db.fetchrow(
                "WITH candidates AS MATERIALIZED ("
                f"SELECT time,symbol FROM {table} "
                + after
                + f"ORDER BY time,symbol LIMIT ${limit_arg} FOR UPDATE SKIP LOCKED), "
                "reasons AS (SELECT c.time,c.symbol,CASE WHEN NOT EXISTS "
                "(SELECT 1 FROM market_features_1m f "
                "WHERE f.time=c.time AND f.symbol=c.symbol) THEN 'no_feature' "
                f"WHEN cardinality(${catalog_arg}::text[])>0 "
                f"AND NOT (q.symbol=ANY(${catalog_arg}::text[])) "
                "AND q.pending_since < clock_timestamp()-interval '24 hours' "
                "THEN 'not_in_catalog' END AS reason FROM candidates c "
                f"JOIN {table} q ON q.time=c.time AND q.symbol=c.symbol), "
                f"deleted AS (DELETE FROM {table} q "
                "USING reasons r WHERE q.time=r.time AND q.symbol=r.symbol "
                "AND r.reason IS NOT NULL RETURNING r.reason) "
                "SELECT (SELECT count(*) FROM candidates) AS scanned,"
                "(SELECT count(*) FROM deleted) AS deleted,"
                "(SELECT count(*) FROM deleted WHERE reason='no_feature') "
                "AS no_feature,"
                "(SELECT count(*) FROM deleted WHERE reason='not_in_catalog') "
                "AS not_in_catalog,"
                "(SELECT time FROM candidates ORDER BY time DESC,symbol DESC "
                "LIMIT 1) AS cursor_time,"
                "(SELECT symbol FROM candidates ORDER BY time DESC,symbol DESC "
                "LIMIT 1) AS cursor_symbol",
                *args,
            )
            setattr(
                self,
                cursor_attr,
                (result["cursor_time"], result["cursor_symbol"])
                if result["scanned"]
                else None,
            )
            backlog = await db.fetchrow(
                "SELECT count(*) AS queue_size,"
                "min(pending_since) AS oldest_pending_since "
                f"FROM {table}"
            )
        value = {
            **dict(backlog),
            "cleanup_scanned": result["scanned"],
            "cleanup_deleted": result["deleted"],
            "no_feature": result["no_feature"],
            "not_in_catalog": result["not_in_catalog"],
        }
        setattr(self, backlog_attr, value)
        return value

    async def maintain_basis_queue(self, catalog, limit=BASIS_CLEANUP_BATCH):
        return await self.maintain_exact_queue(
            "basis_feature_invalidations", catalog, limit
        )

    async def maintain_liquidation_queue(self, catalog, limit=BASIS_CLEANUP_BATCH):
        return await self.maintain_exact_queue(
            "liquidation_feature_invalidations", catalog, limit
        )

    async def _refresh_cvd_queue(self, catalog, stats):
        """Drain newest UTC days first; diagnostics share the processing budget."""
        began = monotonic()
        deadline = began + self.settings.feature_cvd_tick_budget_seconds
        today = datetime.now(timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        # Unknown until the pre-processing queue snapshot completes.
        stats["remaining"] = None
        stats["oldest_day"] = None
        stats["newest_day_remaining"] = None
        try:
            try:
                # Include acquisition, selection, UPDATEs and the count query.
                # Cancel an overlong UPDATE atomically; never ack it.
                async with asyncio.timeout(max(0.0, deadline - monotonic())):
                    async with self.pool.acquire() as db:
                        markers = await db.fetch(
                            "SELECT symbol,day,from_minute,generation "
                            "FROM feature_cvd_invalidations "
                            "WHERE symbol=ANY($1::text[]) "
                            "ORDER BY day DESC,from_minute,symbol LIMIT $2",
                            list(catalog),
                            self.settings.feature_cvd_markers_per_tick,
                        )
                        if markers and monotonic() < deadline:
                            # Snapshot before processing, within the same
                            # deadline as the UPDATE work.
                            # "Newest day" means today's UTC day, not the newest
                            # historical day that happens to remain in the queue.
                            backlog = await db.fetchrow(
                                "SELECT count(*) AS remaining,min(day) AS oldest_day,"
                                "count(*) FILTER (WHERE day=$1::timestamptz) "
                                "AS newest_day_remaining "
                                "FROM feature_cvd_invalidations",
                                today,
                            )
                            if monotonic() < deadline:
                                stats["remaining"] = backlog["remaining"]
                                stats["oldest_day"] = backlog["oldest_day"]
                                stats["newest_day_remaining"] = backlog[
                                    "newest_day_remaining"
                                ]
                        for row in markers:
                            if monotonic() >= deadline:
                                break
                            size = float(catalog[row["symbol"]])
                            if size <= 0 or not math.isfinite(size):
                                raise ValueError(
                                    "A positive linear contract size is required"
                                )
                            # Read readiness before the UPDATE snapshot, as in
                            # calculate(). Source ingestion publishes both.
                            ready = await self.calculator.rollup_ready_from(db)
                            use_rollup = ready is not None and row["day"] >= ready
                            changed = await db.fetchval(
                                cvd_refresh_query(use_rollup),
                                row["symbol"],
                                row["day"],
                                row["from_minute"],
                                row["day"] + timedelta(days=1),
                                size,
                            )
                            stats["markers"] += 1
                            stats["rows"] += changed
                            await db.execute(
                                "DELETE FROM feature_cvd_invalidations "
                                "WHERE symbol=$1 AND day=$2 AND generation=$3",
                                row["symbol"],
                                row["day"],
                                row["generation"],
                            )
            except TimeoutError:
                # Leave in-flight work durable; never query after timeout.
                # Keep any completed pre-processing snapshot visible even when
                # UPDATE processing consumes the rest of the budget.
                pass
        finally:
            stats["seconds"] += monotonic() - began

    async def feature_tick(self):
        began = monotonic()
        completed = set()
        scheduled = 0
        dirty_rows = dict(recent=0, history=0)
        liquidation_dirty_rows = 0
        exhausted = False
        cvd_stats = dict(
            markers=0,
            rows=0,
            seconds=0.0,
            remaining=None,
            oldest_day=None,
            newest_day_remaining=None,
        )

        async def calculate():
            nonlocal scheduled, liquidation_dirty_rows
            now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
            end = now - timedelta(
                minutes=1
            )  # preserve the normal now-2 admission watermark
            recent_start = now - FEATURE_HOLE_REPAIR_WINDOW
            if self.startup_cursor is None:
                self.startup_cursor = now - timedelta(hours=24)
                self.startup_end = end
            catalog = await self.instruments()
            async with self.pool.acquire() as modes_db:
                self.calculator.collection_modes = await modes_db.fetch(MODES_QUERY)
            await self.maintain_basis_queue(catalog)
            await self.maintain_liquidation_queue(catalog)
            if not catalog:
                return
            await self._refresh_cvd_queue(catalog, cvd_stats)
            cap = self.settings.feature_max_calculations_per_tick
            work = []
            identities = set()

            def add(rows):
                for row in rows:
                    key = row["symbol"], row["time"]
                    if key not in identities and len(work) < cap:
                        work.append(key)
                        identities.add(key)

            chunks = []

            async def add_dirty(db, table, lane):
                table = queue_table(table)
                if len(work) >= cap:
                    return
                dirty = await db.fetch(
                    f"SELECT * FROM {table} "
                    "WHERE symbol=ANY($1::text[]) "
                    "ORDER BY first_minute,symbol LIMIT $2",
                    list(catalog),
                    cap - len(work),
                )
                for row in dirty:
                    if len(work) >= cap:
                        break
                    stop = min(
                        row["last_minute"],
                        row["first_minute"]
                        + timedelta(
                            minutes=self.settings.feature_invalidation_chunk_minutes - 1
                        ),
                    )
                    existing = await db.fetch(
                        "SELECT symbol,time FROM market_features_1m "
                        "WHERE symbol=$1 AND time >= $2 AND time <= $3 "
                        "ORDER BY time LIMIT $4",
                        row["symbol"],
                        row["first_minute"],
                        stop,
                        cap - len(work),
                    )
                    if existing:
                        stop = min(stop, existing[-1]["time"])
                    required = {(r["symbol"], r["time"]) for r in existing}
                    before = len(work)
                    add(existing)
                    dirty_rows[lane] += len(work) - before
                    chunks.append((table, row, stop, required))

            basis_dirty = []
            startup_window = None
            async with self.pool.acquire() as db:
                # Recover skipped minutes first, oldest first. A later tick simply
                # re-queries durable holes, so a timeout/restart cannot forget them.
                add(await self._feature_holes(db, catalog, recent_start, end, cap))
                # Only the normal now-2 tick may establish a feature baseline.
                # Stored trades or explicit reference intent establish the baseline.
                trade_floors = await self.floors.load(db, "trades", set(catalog))
                for symbol, first in reference_floors(
                    self.calculator.collection_modes, set(catalog), end
                ).items():
                    trade_floors.setdefault(symbol, first)
                if trade_floors and len(work) < cap:
                    names = sorted(trade_floors)
                    add(
                        await db.fetch(
                            "SELECT c.symbol,c.time FROM candles c "
                            "JOIN unnest($1::text[],$2::timestamptz[]) "
                            "b(symbol,first_trade) "
                            "ON c.symbol=b.symbol AND c.time>=b.first_trade "
                            "WHERE c.time=$3 AND c.interval='1m' AND c.exchange='OKX'",
                            names,
                            [trade_floors[s] for s in names],
                            now - timedelta(minutes=2),
                        )
                    )
                if len(work) < cap:
                    add(
                        await db.fetch(
                            "SELECT symbol,time FROM market_features_1m "
                            "WHERE symbol=ANY($1::text[]) AND NOT is_final "
                            "AND time <= $2 AND time >= $4 "
                            "ORDER BY time,symbol LIMIT $3",
                            list(catalog),
                            now - timedelta(minutes=7),
                            cap - len(work),
                            now - NONFINAL_LOOKBACK,
                        )
                    )
                if len(work) < cap:
                    basis_dirty = await db.fetch(
                        "SELECT time,symbol,generation "
                        "FROM basis_feature_invalidations "
                        "WHERE symbol=ANY($1::text[]) ORDER BY time,symbol LIMIT $2",
                        list(catalog),
                        cap - len(work),
                    )
                    add(basis_dirty)
                liquidation_dirty = []
                if len(work) < cap:
                    liquidation_dirty = await db.fetch(
                        "SELECT time,symbol,generation "
                        "FROM liquidation_feature_invalidations "
                        "WHERE symbol=ANY($1::text[]) ORDER BY time,symbol LIMIT $2",
                        list(catalog),
                        cap - len(work),
                    )
                    before = len(work)
                    add(liquidation_dirty)
                    liquidation_dirty_rows += len(work) - before
                await add_dirty(db, "feature_invalidations_recent", "recent")
                # Startup history uses small slices and a separate quota. Advance
                # only after all selected holes commit; an incomplete slice is
                # queried again next tick rather than skipped.
                for _ in range(6):
                    if self.startup_cursor >= self.startup_end or len(work) >= cap:
                        break
                    stop = min(
                        self.startup_end, self.startup_cursor + timedelta(minutes=10)
                    )
                    limit = min(
                        cap - len(work), self.settings.feature_startup_batch_size
                    )
                    rows = await self._feature_holes(
                        db, catalog, self.startup_cursor, stop, limit
                    )
                    if rows:
                        add(rows)
                        startup_window = (self.startup_cursor, stop)
                        break
                    self.startup_cursor = stop
                await add_dirty(db, "feature_invalidations", "history")
            scheduled = len(work)
            queue = asyncio.Queue()
            for item in work:
                queue.put_nowait(item)

            async def worker():
                while not queue.empty():
                    symbol, minute = queue.get_nowait()
                    try:
                        await self.calculator.calculate(symbol, minute, catalog[symbol])
                        completed.add((symbol, minute))
                        self.floors.observe("market_features_1m", symbol, minute)
                    except Exception:
                        log.exception(
                            "Feature calculation failed for %s at %s", symbol, minute
                        )

            # At most feature_concurrency tasks, never one task per backlog row.
            try:
                await asyncio.gather(
                    *(
                        worker()
                        for _ in range(
                            min(self.settings.feature_concurrency, len(work))
                        )
                    )
                )
            finally:
                # Persist any successfully completed prefix even after a deadline.
                # Otherwise an expensive dirty chunk could retry its first rows forever.
                async with asyncio.timeout(3):
                    async with self.pool.acquire() as db:
                        for row in basis_dirty:
                            if (row["symbol"], row["time"]) in completed:
                                await db.execute(
                                    "DELETE FROM basis_feature_invalidations "
                                    "WHERE time=$1 AND symbol=$2 AND generation=$3",
                                    row["time"],
                                    row["symbol"],
                                    row["generation"],
                                )
                        for row in liquidation_dirty:
                            if (row["symbol"], row["time"]) in completed:
                                await db.execute(
                                    "DELETE FROM liquidation_feature_invalidations "
                                    "WHERE time=$1 AND symbol=$2 AND generation=$3",
                                    row["time"],
                                    row["symbol"],
                                    row["generation"],
                                )
                        for table, row, stop, required in chunks:
                            for symbol, minute in sorted(
                                required, key=lambda item: item[1]
                            ):
                                if (symbol, minute) not in completed:
                                    stop = min(stop, minute - timedelta(minutes=1))
                                    break
                            if stop < row["first_minute"]:
                                continue
                            await acknowledge_range(db, row, stop, table)
                        if startup_window:
                            remaining = await self._feature_holes(
                                db, catalog, *startup_window, 1
                            )
                            if not remaining:
                                self.startup_cursor = startup_window[1]

        try:
            async with asyncio.timeout(self.settings.feature_tick_budget_seconds):
                await self._job("features", calculate)
        except TimeoutError:
            exhausted = True
        finally:
            now_mono = monotonic()
            basis_backlog = getattr(self, "basis_backlog", {})
            liquidation_backlog = getattr(self, "liquidation_backlog", {})
            has_anomaly = _feature_tick_has_anomaly(
                scheduled=scheduled,
                completed_count=len(completed),
                exhausted=exhausted,
                dirty_rows=dirty_rows,
                liquidation_dirty_rows=liquidation_dirty_rows,
                basis_backlog=basis_backlog,
                liquidation_backlog=liquidation_backlog,
                cvd_stats=cvd_stats,
            )
            last_logged = getattr(self, "_feature_summary_logged_at", None)
            due = (
                last_logged is None
                or (now_mono - last_logged) >= FEATURE_SUMMARY_LOG_INTERVAL_SECONDS
            )
            if has_anomaly or due:
                self._feature_summary_logged_at = now_mono
                log.info(
                    "feature_tick_summary duration_seconds=%.3f scheduled=%d "
                    "completed=%d budget_exhausted=%s startup_cursor=%s "
                    "dirty_recent_rows=%d dirty_history_rows=%d "
                    "basis_queue_size=%s basis_oldest_pending_since=%s "
                    "basis_cleanup_deleted=%s basis_cleanup_no_feature=%s "
                    "basis_cleanup_not_in_catalog=%s "
                    "liquidation_dirty_rows=%d liquidation_queue_size=%s "
                    "liquidation_oldest_pending_since=%s "
                    "liquidation_cleanup_deleted=%s liquidation_cleanup_no_feature=%s "
                    "liquidation_cleanup_not_in_catalog=%s cvd_markers=%d cvd_rows=%d "
                    "cvd_duration_seconds=%.3f cvd_remaining=%s "
                    "cvd_oldest_day=%s cvd_newest_day_remaining=%s",
                    now_mono - began,
                    scheduled,
                    len(completed),
                    exhausted,
                    self.startup_cursor,
                    dirty_rows["recent"],
                    dirty_rows["history"],
                    basis_backlog.get("queue_size"),
                    basis_backlog.get("oldest_pending_since"),
                    basis_backlog.get("cleanup_deleted"),
                    basis_backlog.get("no_feature"),
                    basis_backlog.get("not_in_catalog"),
                    liquidation_dirty_rows,
                    liquidation_backlog.get("queue_size"),
                    liquidation_backlog.get("oldest_pending_since"),
                    liquidation_backlog.get("cleanup_deleted"),
                    liquidation_backlog.get("no_feature"),
                    liquidation_backlog.get("not_in_catalog"),
                    cvd_stats["markers"],
                    cvd_stats["rows"],
                    cvd_stats["seconds"],
                    cvd_stats["remaining"],
                    cvd_stats["oldest_day"],
                    cvd_stats["newest_day_remaining"],
                )

    async def integrity_tick(self):
        async def check():
            catalog = await self.instruments()
            if not catalog:
                log.warning("Integrity checks deferred: crypto catalog unavailable")
                return
            listed_at = {}
            crypto_scope = set()
            exchange = getattr(self.discovery, "exchange", None)
            for market in getattr(exchange, "markets", {}).values():
                # Historical observations of a delisted crypto contract are still
                # crypto. Current active subscriptions drive gap expectations only.
                if (
                    market.get("swap")
                    and market.get("linear")
                    and market.get("quote") == "USDT"
                    and market.get("settle") == "USDT"
                    and (market.get("info") or {}).get("instCategory") == "1"
                ):
                    crypto_scope.add(market["id"])
                stamp = (market.get("info") or {}).get("listTime")
                if market.get("id") in catalog and stamp:
                    value = datetime.fromtimestamp(int(stamp) / 1000, timezone.utc)
                    listed_at[market["id"]] = (
                        value + timedelta(seconds=59, microseconds=999999)
                    ).replace(second=0, microsecond=0)
            began = datetime.now(timezone.utc)
            result = await self.integrity.run(
                catalog, listed_at, scope_symbols=crypto_scope or set(catalog)
            )
            finished = datetime.now(timezone.utc)
            await self._record_integrity_run(began, finished, result)

        await self._job("integrity", check)

    async def _record_integrity_run(self, began, finished, result):
        redis = getattr(self, "redis", None)
        if redis is None:
            return
        queue = None
        try:
            async with asyncio.timeout(4):
                async with self.pool.acquire(timeout=1) as db:
                    queue = await queue_snapshot(db)
        except Exception:
            log.exception("Cannot snapshot integrity recompute queues")
        record = {
            "time": began.isoformat(),
            "finished": finished.isoformat(),
            **result,
            "checks": list(result["durations_ms"]),
            "queue": queue,
        }
        try:
            async with asyncio.timeout(2):
                await redis.lpush(
                    "integrity:runs",
                    json.dumps(record, default=lambda value: value.isoformat()),
                )
                await redis.ltrim("integrity:runs", 0, 95)
        except Exception:
            # Observation history must never break a completed integrity job.
            log.exception("Cannot persist integrity run history")

    async def _mover_tick(self, db):
        await db.execute("SET LOCAL statement_timeout = '4s'")
        await run_tick(db, datetime.now(timezone.utc))

    async def mover_tick(self):
        try:
            await self._job("movers", self._mover_tick, with_connection=True)
        except Exception:
            self.mover_failures += 1
            log.exception("mover_tick failed")

    async def mover_cases_tick(self):
        # Not an advisory-lock job: SKIP LOCKED plus one scheduler instance
        # is the race control. A database-wide lock would collide in CI.
        if self.stopping or not self.settings.mover_cases_enabled:
            return
        task = asyncio.current_task()
        self.running.add(task)
        began = monotonic()
        result = {"created": 0, "skipped": 0, "analysed": 0, "pending_events": 0}
        try:
            # The provider call waits 15-60s. Return the connection before it.
            async with self.pool.acquire() as db:
                prepared = await prepare_mover_cases(
                    db,
                    self.settings,
                    self.case_analyses,
                    self.mover_case_attempts,
                )
            case_id = prepared.pop("queued_case_id")
            prepared["analysed"] = await request_queued_case(
                self.case_analyses, case_id
            )
            result = prepared
        except Exception:
            log.exception("mover_cases failed")
        finally:
            self.running.discard(task)
            log.info(
                "mover_cases created=%d skipped=%d analysed=%d "
                "pending_events=%d duration=%.3f",
                result["created"],
                result["skipped"],
                result["analysed"],
                result["pending_events"],
                monotonic() - began,
            )

    async def hourly_tick(self):
        # Features are final six minutes after the minute. At :12 the previous
        # hour is complete; the bucket that contains now is left unwritten.
        began = monotonic()
        summary = None

        async def write(db):
            nonlocal summary
            start, end = complete_window(datetime.now(timezone.utc))
            summary = await upsert_hours(db, start, end)

        try:
            await self._job("hourly", write, with_connection=True)
        except Exception:
            log.exception("hourly failed")
            return
        if summary is None:
            return
        log.info(
            "hourly hours=%d rows_written=%d rows_unchanged=%d duration_seconds=%.3f",
            summary["hours"],
            summary["rows_written"],
            summary["rows_unchanged"],
            monotonic() - began,
        )

    async def top_warning_tick(self):
        async def write(db):
            await run_top_warning(db, datetime.now(timezone.utc))

        try:
            await self._job("top_warning", write, with_connection=True)
        except Exception:
            log.exception("top_warning_tick failed")

    async def top_watch_tick(self):
        async def write(db):
            await run_top_watch(db, datetime.now(timezone.utc))

        try:
            await self._job("top_watch", write, with_connection=True)
        except Exception:
            log.exception("top_watch_tick failed")

    async def cycle_watch_tick(self):
        async def write(db):
            await run_cycle_watch(
                db, datetime.now(timezone.utc), state=self._cycle_watch_state
            )

        try:
            await self._job("cycle_watch", write, with_connection=True)
        except Exception:
            log.exception("cycle_watch_tick failed")

    async def pick_slots_tick(self):
        now = datetime.now(timezone.utc)
        tick_info = None
        last_decided_at = None
        open_demo_count = 0
        open_live_count = 0
        live_armed = False

        async def write(db):
            nonlocal tick_info, last_decided_at
            nonlocal open_demo_count, open_live_count, live_armed
            tick_info = await run_slots_db_tick(
                db,
                now,
                state=self._pick_slots_state,
            )
            open_auto_rows = await db.fetch(
                "SELECT env, symbol, side FROM trade_bot_trades "
                "WHERE exchange = 'okx' AND env IN ('demo', 'live') "
                "AND source IN ('jev', 'rule_top2') "
                "AND status IN ('pending', 'open')"
            )
            open_demo_count = sum(
                1 for r in open_auto_rows if dict(r).get("env", "demo") == "demo"
            )
            open_live_count = sum(
                1 for r in open_auto_rows if dict(r).get("env") == "live"
            )
            live_row = await db.fetchrow(
                "SELECT jev_enabled FROM trade_bot_settings "
                "WHERE exchange = 'okx' AND env = 'live'"
            )
            live_armed = bool(live_row and dict(live_row).get("jev_enabled"))
            obs_syms = {
                r["symbol"]
                for r in open_auto_rows
                if dict(r).get("side", "long") == "long"
            }
            shadow_rows = await db.fetch(
                OPEN_SHADOW_DECISIONS_SQL, now - timedelta(hours=50)
            )
            for sr in shadow_rows:
                for col in ("picks", "random_picks", "rule_top2_picks"):
                    for item in _parse_pick_list(sr[col]):
                        if (
                            item.get("symbol")
                            and item.get("direction", "long") == "long"
                        ):
                            obs_syms.add(item["symbol"])
            slot_obs_rows = await db.fetch(
                RECENT_UNFILLED_X2_SLOT_SYMS_SQL, now - timedelta(hours=49)
            )
            for row in slot_obs_rows:
                if row["symbol"]:
                    obs_syms.add(row["symbol"])
            if obs_syms:
                live_exits = await evaluate_live_exit_signals(db, list(obs_syms), now)
                await record_live_exit_observations(db, live_exits)
            await fill_jev_decision_outcomes(db, now)
            latest = await db.fetchrow(LATEST_DECISION_SQL)
            if latest is not None:
                last_decided_at = latest["decided_at"]

        try:
            await self._job("pick_slots", write, with_connection=True)
        except Exception:
            log.exception("pick_slots_tick failed")
            return
        if tick_info is None or self.stopping:
            return

        slots = tick_info["slots"]
        try:
            await publish_slots_redis(
                self.redis,
                slots,
                updated_at=tick_info["updated_at"],
                sample_n=tick_info["sample_n"],
                short_sample_n=tick_info.get("short_sample_n", 0),
            )
        except Exception:
            log.exception("pick_slots Redis publish failed")

        # Jev v3 evaluates the full unified slot pool (long + short; direction fixed).
        chooser_open_count = (
            min(open_demo_count, open_live_count) if live_armed else open_demo_count
        )
        trigger = should_run_chooser(
            slots=slots,
            membership_changed=bool(tick_info["membership_changed"]),
            last_decided_at=last_decided_at,
            open_positions_count=chooser_open_count,
            now=now,
        )
        decision_id = None
        has_decision_picks = False
        if trigger is not None and not self.stopping:
            task = asyncio.current_task()
            self.running.add(task)
            try:
                chooser = make_chooser(
                    self.settings.jev_config(), breaker=self._jev_breaker
                )
                # HTTP call runs strictly outside any DB transaction or advisory lock.
                result = await chooser.choose(
                    slots, open_positions_count=chooser_open_count, now=now
                )
                async with self.pool.acquire() as db:
                    decision_id, _, rule_top2 = await record_jev_decision(
                        db,
                        decided_at=now,
                        trigger_reason=trigger,
                        slots=slots,
                        result=result,
                    )
                has_decision_picks = bool(result.picks or rule_top2)
                if (has_decision_picks or open_demo_count > 0) and not self.stopping:
                    await self.demo_trader.tick_jev(
                        self.pool, decision_id=decision_id, env="demo"
                    )
            except Exception:
                log.exception("pick_slots chooser failed")
            finally:
                self.running.discard(task)
        elif (open_demo_count > 0 or now.minute % 5 == 0) and not self.stopping:
            task = asyncio.current_task()
            self.running.add(task)
            try:
                await self.demo_trader.tick_jev(self.pool, env="demo")
            except Exception:
                log.exception("pick_slots demo_trader reconcile failed")
            finally:
                self.running.discard(task)

        live_dec_id = decision_id if (decision_id and has_decision_picks) else None
        if (
            live_dec_id is not None or open_live_count > 0 or now.minute % 5 == 0
        ) and not self.stopping:
            task = asyncio.current_task()
            self.running.add(task)
            try:
                await self.demo_trader.tick_jev(
                    self.pool, decision_id=live_dec_id, env="live"
                )
            except Exception:
                log.exception("pick_slots live_trader tick failed")
            finally:
                self.running.discard(task)

    async def coin_picks_tick(self):
        now = datetime.now(timezone.utc)
        new_picks = []

        async def write(db):
            nonlocal new_picks
            new_picks = await run_coin_picks(db, now)

        try:
            await self._job("coin_picks", write, with_connection=True)
        except Exception as exc:
            log.exception("coin_picks_tick failed")
            await record_failed_run(self.pool, now, f"{type(exc).__name__}: {exc}")
            return
        if new_picks and not self.stopping:
            task = asyncio.current_task()
            self.running.add(task)
            try:
                await generate_pick_reasons(self.pool, self.settings, new_picks)
            except Exception:
                log.exception("coin_picks AI reasons failed")
            finally:
                self.running.discard(task)

    async def phase_tick(self):
        async def write(db):
            summary = await run_phase(db, datetime.now(timezone.utc))
            if summary is not None:
                log.info(
                    "phase_hourly symbols=%(symbols)d rows=%(rows_written)d "
                    "cycles=%(cycles)d duration_seconds=%(seconds).3f",
                    summary,
                )

        try:
            await self._job("phase_hourly", write, with_connection=True)
        except Exception:
            log.exception("phase_hourly failed")

    async def cycle_library_tick(self):
        async def write(db):
            summary = await run_cycle_library(db, datetime.now(timezone.utc))
            log.info(
                "cycle_library symbols=%(symbols)d cycles=%(cycles)d "
                "open_profiles=%(open_profiles)d match_seconds=%(match_seconds).3f "
                "duration_seconds=%(seconds).3f",
                summary,
            )

        try:
            await self._job("cycle_library", write, with_connection=True)
        except Exception:
            log.exception("cycle_library failed")

    async def case_anchors_tick(self):
        async def write(db):
            summary = await run_case_anchors_hourly(db, datetime.now(timezone.utc))
            log.info(
                "case_anchors created=%(created)d labeled=%(labeled)d "
                "scored=%(scored)d",
                summary,
            )

        try:
            await self._job("case_anchors", write, with_connection=True)
        except Exception:
            log.exception("case_anchors failed")

    async def cycle_analysis_tick(self):
        if self.stopping:
            return
        task = asyncio.current_task()
        self.running.add(task)
        try:
            async with self.pool.acquire() as db:
                await run_cycle_analysis(db, self.settings)
        finally:
            self.running.discard(task)

    async def opportunity_score_tick(self):
        # At :13, T is the previous hour: floor(now) - 1h. Hourly at :12 has
        # rewritten that hour. The hour that contains now is still open.
        began = monotonic()
        summary = None

        async def write(db):
            nonlocal summary
            summary = await score_hour(
                db, scan_consensus=self.settings.legacy_library_enabled
            )

        try:
            await self._job("opportunity_score", write, with_connection=True)
        except Exception:
            log.exception("opportunity_score failed")
            return
        if summary is None or summary.get("skipped"):
            return
        log.info(
            "opportunity_score hour=%s models=%s symbols=%d eligible=%d "
            "filled=%d duration_seconds=%.3f cpu_seconds=%.3f",
            summary["hour"].isoformat(),
            ",".join(summary["models"]),
            summary["symbols"],
            summary["eligible"],
            summary["filled"],
            monotonic() - began,
            summary["cpu_seconds"],
        )
        run_id = summary.get("scan_run_id")
        if (
            self.settings.legacy_library_enabled
            and run_id is not None
            and not self.stopping
        ):
            await self.demo_trade_tick(hour=summary["hour"], run_id=run_id)

    async def demo_trade_tick(self, *, hour=None, run_id=None):
        if self.stopping:
            return
        task = asyncio.current_task()
        self.running.add(task)
        try:
            # Use a separate, autocommit connection after publishing the scan.
            try:
                await self.demo_trader.tick(self.pool, hour=hour, run_id=run_id)
            except Exception:
                log.exception("demo_trade_bot failed")
            try:
                async with self.pool.acquire() as db:
                    await real_replay.replay(db, datetime.now(timezone.utc))
            except Exception:
                log.exception("demo_trade_bot real replay failed")
        finally:
            self.running.discard(task)

    async def pipeline_hours_tick(self):
        began = monotonic()
        stats = dict(refreshed=0, skipped=0, failed=0, error=None)

        async def warm(db):
            now = datetime.now(timezone.utc)
            recent = await db.fetchrow(
                RECENT_SQL, now - timedelta(minutes=30), now, timeout=2
            )
            result = PipelineStatusResponse(
                time=now,
                latest_minute=recent["latest_minute"],
                latest_final_minute=recent["latest_final_minute"],
            )
            await warm_hours(db, self.redis, result, stats)

        try:
            if self.redis is None:
                return
            async with asyncio.timeout(PIPELINE_HOURS_BUDGET_SECONDS):
                # Reuse the advisory-lock connection, avoiding an extra pool slot.
                await self._job("pipeline_hours", warm, with_connection=True)
        except Exception as error:
            stats["failed"] += 1
            stats["error"] = stats["error"] or type(error).__name__
        finally:
            if stats["failed"]:
                log.warning(
                    "pipeline_hours_warm_failed failed=%d error_type=%s",
                    stats["failed"],
                    stats["error"],
                )
            if stats["refreshed"] > 0 or stats["failed"] > 0:
                log.info(
                    "pipeline_hours_warm refreshed=%d skipped=%d failed=%d "
                    "duration_seconds=%.3f",
                    stats["refreshed"],
                    stats["skipped"],
                    stats["failed"],
                    monotonic() - began,
                )

    async def consensus_daily(self):
        if self.stopping:
            return
        try:
            await self.consensus.maybe_daily()
        except Exception:
            log.exception("consensus_daily failed")

    async def consensus_backtest(self):
        if self.stopping:
            return
        try:
            await self.consensus.refresh_backtest()
        except Exception:
            log.exception("consensus_backtest failed")

    def start(self):
        self.analysis.start()
        self.explanations.start()
        if self.settings.legacy_library_enabled:
            self.case_analyses.start()
            # The loop is running: lifespan and the scheduler test both call start
            # from a coroutine. A crashed pending row must not 409 the next boot.
            self.consensus_recovery = asyncio.create_task(self.consensus.recover())
        if self.settings.m2_scheduler_enabled:
            # Movers runs at second 40 when enabled, after the feature tick at
            # second 10 has rewritten finality.
            periodic = [
                ("features", self.feature_tick, 1, 10),
                ("cycle_analysis", self.cycle_analysis_tick, 1, 55),
                ("top_warning", self.top_warning_tick, 1, 45),
                ("top_watch", self.top_watch_tick, 1, 50),
                ("cycle_watch", self.cycle_watch_tick, 1, 52),
                ("pick_slots", self.pick_slots_tick, 1, 54),
                ("integrity", self.integrity_tick, 15, 10),
            ]
            if self.settings.movers_enabled:
                periodic.append(("movers", self.mover_tick, 1, 40))
            for identifier, callback, minutes, second in periodic:
                self.scheduler.add_job(
                    callback,
                    "cron",
                    minute=f"*/{minutes}",
                    second=second,
                    id=identifier,
                    max_instances=1,
                    coalesce=True,
                    misfire_grace_time=30,
                )
            self.scheduler.add_job(
                self.hourly_tick,
                "cron",
                minute=12,
                second=10,
                id="hourly",
                max_instances=1,
                coalesce=True,
                misfire_grace_time=30,
            )
            if self.settings.coin_picks_enabled:
                self.scheduler.add_job(
                    self.coin_picks_tick,
                    "cron",
                    minute="5,20,35,50",
                    second=20,
                    id="coin_picks",
                    max_instances=1,
                    coalesce=True,
                    misfire_grace_time=30,
                )
            if self.settings.opportunity_score_enabled:
                self.scheduler.add_job(
                    self.opportunity_score_tick,
                    "cron",
                    minute=13,
                    second=30,
                    id="opportunity_score",
                    max_instances=1,
                    coalesce=True,
                    misfire_grace_time=30,
                )
            self.scheduler.add_job(
                self.phase_tick,
                "cron",
                minute=14,
                second=10,
                id="phase_hourly",
                max_instances=1,
                coalesce=True,
                misfire_grace_time=30,
            )
            self.scheduler.add_job(
                self.cycle_library_tick,
                "cron",
                minute=16,
                id="cycle_library",
                max_instances=1,
                coalesce=True,
                misfire_grace_time=30,
            )
            self.scheduler.add_job(
                self.case_anchors_tick,
                "cron",
                minute=18,
                second=0,
                id="case_anchors",
                max_instances=1,
                coalesce=True,
                misfire_grace_time=30,
            )
            if self.settings.legacy_library_enabled:
                self.scheduler.add_job(
                    self.demo_trade_tick,
                    "interval",
                    minutes=5,
                    id="demo_trade_bot",
                    max_instances=1,
                    coalesce=True,
                    misfire_grace_time=30,
                )
            now = datetime.now(timezone.utc)
            first_warm = now.replace(second=40, microsecond=0)
            if first_warm <= now:
                first_warm += timedelta(minutes=1)
            self.scheduler.add_job(
                self.pipeline_hours_tick,
                "cron",
                minute="*/5",
                second=40,
                id="pipeline_hours",
                max_instances=1,
                coalesce=True,
                misfire_grace_time=30,
                next_run_time=first_warm,
            )
            if self.settings.legacy_library_enabled:
                if self.settings.mover_cases_enabled:
                    self.scheduler.add_job(
                        self.mover_cases_tick,
                        "cron",
                        minute="*/2",
                        second=50,
                        id="mover_cases",
                        max_instances=1,
                        coalesce=True,
                        misfire_grace_time=30,
                    )
                self.scheduler.add_job(
                    self.consensus_daily,
                    "cron",
                    hour=2,
                    minute=40,
                    second=0,
                    id="consensus_daily",
                    max_instances=1,
                    coalesce=True,
                    misfire_grace_time=3600,
                )
                self.scheduler.add_job(
                    self.consensus_backtest,
                    "cron",
                    hour=2,
                    minute=50,
                    second=0,
                    id="consensus_backtest",
                    max_instances=1,
                    coalesce=True,
                    misfire_grace_time=3600,
                )
            self.scheduler.start()

    async def close(self):
        self.stopping = True
        recovery = self.consensus_recovery
        if recovery is not None:
            with suppress(Exception):
                await recovery
        if self.scheduler.running:
            self.scheduler.pause()
        for task in list(self.running):
            task.cancel()
        await asyncio.gather(*list(self.running), return_exceptions=True)
        if self.scheduler.running:
            self.scheduler.shutdown(wait=False)
        await self.consensus.close()
        await self.case_analyses.close()
        await self.explanations.close()
        await self.analysis.close()
        await self.embeddings.close()
