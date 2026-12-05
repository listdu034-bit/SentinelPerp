"""Read-only recent integrity checks; persist one system incident per failed check."""

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from time import monotonic
from uuid import uuid4

from backend.storage.collection_floors import CollectionFloors

log = logging.getLogger(__name__)

# One fragment for the stale-row check and its oldest-pending detail.
INVALIDATION_QUEUES = (
    "SELECT symbol,pending_since FROM feature_invalidations "
    "UNION ALL SELECT symbol,pending_since FROM feature_invalidations_recent "
    "UNION ALL SELECT symbol,pending_since "
    "FROM liquidation_feature_invalidations"
)

# Bound every source scan explicitly for Timescale chunk pruning. The scalar
# count and at most twenty example symbols keep incident rows bounded.
CHECKS = {
    "duplicate_liquidations": """
        SELECT symbol FROM liquidations WHERE time >= $1 AND time < $2
        GROUP BY time,exchange,symbol,side,quantity,price HAVING count(*)>1
    """,
    "missing_candles": """
        SELECT s.symbol FROM unnest($3::text[], $4::timestamptz[]) 
            s(symbol, first_minute)
        CROSS JOIN LATERAL generate_series(s.first_minute,
            $2::timestamptz-interval '1 minute', interval '1 minute') m
        WHERE NOT EXISTS (SELECT 1 FROM candles c WHERE c.symbol=s.symbol
            AND c.exchange='OKX' AND c.interval='1m' AND c.time=m
            AND c.time >= $1 AND c.time < $2)
    """,
    "bad_ohlc": """
        SELECT symbol FROM candles WHERE time >= $1 AND time < $2
        AND (open<=0 OR low<=0 OR high<greatest(open,close)
             OR low>least(open,close) OR low>high OR volume<0)
    """,
    "trade_volume_over": """
        SELECT c.symbol FROM candles c LEFT JOIN (
            SELECT date_trunc('minute',time) AS minute,exchange,symbol,
                sum(quantity) AS volume
            FROM trades WHERE time >= $1 AND time < $2 GROUP BY 1,2,3
        ) t ON t.minute=c.time AND t.symbol=c.symbol AND t.exchange=c.exchange
        WHERE c.time >= $1 AND c.time < $2 AND c.interval='1m' AND t.volume>c.volume

            AND NOT EXISTS (SELECT 1 FROM collection_modes cm
                WHERE cm.symbol=c.symbol AND cm.valid_from<=c.time
                AND (cm.valid_to IS NULL OR c.time<cm.valid_to))
    """,
    "trade_gap_unrepaired": """
        SELECT c.symbol FROM candles c
        JOIN unnest($3::text[],$7::timestamptz[]) b(symbol,first_trade)
            ON b.symbol=c.symbol AND c.time>=b.first_trade LEFT JOIN (
            SELECT date_trunc('minute',time) AS minute,exchange,symbol,
                sum(quantity) AS volume
            FROM trades WHERE time >= $1 AND time < $2 GROUP BY 1,2,3
        ) t ON t.minute=c.time AND t.symbol=c.symbol AND t.exchange=c.exchange
        WHERE c.time >= $1 AND c.time < $2 AND c.interval='1m'
            AND c.time < $5 AND coalesce(t.volume,0)<c.volume

            AND NOT EXISTS (SELECT 1 FROM collection_modes cm
                WHERE cm.symbol=c.symbol AND cm.valid_from<=c.time
                AND (cm.valid_to IS NULL OR c.time<cm.valid_to))
    """,
    "missing_features": """
        SELECT c.symbol FROM candles c
        JOIN unnest($3::text[],$8::timestamptz[],$7::timestamptz[])
            b(symbol,first_feature,first_trade)
            ON b.symbol=c.symbol AND c.time>=b.first_feature
            AND c.time>=coalesce(b.first_trade,(SELECT min(cm.valid_from)
                FROM collection_modes cm WHERE cm.symbol=c.symbol))
        WHERE c.time >= $1 AND c.time < $2
            AND c.exchange='OKX' AND c.interval='1m' 
            AND NOT EXISTS (SELECT 1 FROM market_features_1m f
                WHERE f.symbol=c.symbol AND f.time=c.time
                AND f.time >= $1 AND f.time < $2)
    """,
    "oldest_invalidation": (
        "SELECT symbol,pending_since FROM ("
        + INVALIDATION_QUEUES
        + ") queues WHERE pending_since < $6 ORDER BY pending_since LIMIT 1"
    ),
}
SCOPE_TABLES = (
    "trades",
    "candles",
    "funding_rates",
    "open_interest",
    "liquidations",
    "orderbook_snapshots",
    "mark_index_prices",
    "market_features_1m",
)
# OFFSET 0 fences DISTINCT: otherwise ANY is pushed down to every raw row.
# Measured on 1.5M trades: plain nesting 14.5s, fenced distinct symbols 33ms.
CHECKS["outside_crypto_scope"] = " UNION ALL ".join(
    "SELECT symbol FROM ("
    f"SELECT DISTINCT symbol FROM {table} WHERE time >= $1 AND time < $2 OFFSET 0"
    ") d WHERE NOT (symbol=ANY($3::text[]))"
    for table in SCOPE_TABLES
)


class IntegrityChecks:
    def __init__(self, pool, settings, floors=None):
        self.pool, self.settings = pool, settings
        self.floors = floors or CollectionFloors()

    async def run(self, symbols, listed_at=None, now=None, scope_symbols=None):
        now = now or datetime.now(timezone.utc)
        # Give both collector writes and the normal now-2 feature tick time to finish.
        end = now.replace(second=0, microsecond=0) - timedelta(minutes=2)
        start = end - timedelta(hours=self.settings.integrity_lookback_hours)
        repair_start = now.replace(second=0, microsecond=0) - timedelta(
            hours=2, minutes=2
        )
        symbols = sorted(symbols)
        listed_at = listed_at or {}
        starts = [max(start, listed_at.get(symbol, start)) for symbol in symbols]
        args = (
            start,
            end,
            symbols,
            starts,
            repair_start,
            now
            - timedelta(seconds=self.settings.integrity_invalidation_max_age_seconds),
        )
        floor_values, floor_errors = {}, {}
        for table in ("trades", "market_features_1m"):
            try:
                async with asyncio.timeout(
                    self.settings.integrity_check_timeout_seconds
                ):
                    async with self.pool.acquire() as db:
                        floor_values[table] = await self.floors.load(
                            db, table, set(symbols)
                        )
            except Exception as error:
                floor_errors[table] = error
                floor_values[table] = {}
        trade_floors = floor_values["trades"]
        feature_floors = floor_values["market_features_1m"]
        args += (
            [trade_floors.get(s) for s in symbols],
            [feature_floors.get(s) for s in symbols],
        )
        failures, errors, timings = {}, {}, {}
        for name, query in CHECKS.items():
            began = monotonic()
            try:
                dependency = {
                    "trade_gap_unrepaired": "trades",
                    "missing_features": "market_features_1m",
                }.get(name)
                if dependency in floor_errors:
                    raise RuntimeError(
                        "Collection floor lookup failed"
                    ) from floor_errors[dependency]
                async with asyncio.timeout(
                    self.settings.integrity_check_timeout_seconds
                ):
                    async with self.pool.acquire() as db:
                        # Each numbered argument occurs in the stable parameter CTE,
                        # keeping asyncpg's types unambiguous for all eight checks.
                        sql = (
                            "WITH parameters AS (SELECT $1::timestamptz,"
                            "$2::timestamptz,"
                            "$3::text[],$4::timestamptz[],"
                            "$5::timestamptz,$6::timestamptz,"
                            "$7::timestamptz[],$8::timestamptz[]), "
                            f"violations AS ({query}) SELECT count(*) AS count, "
                            "ARRAY(SELECT DISTINCT symbol FROM violations "
                            "ORDER BY symbol LIMIT 20) AS symbols FROM violations"
                        )
                        bounds = args
                        if name == "outside_crypto_scope" and scope_symbols is not None:
                            bounds = (*args[:2], sorted(scope_symbols), *args[3:])
                        if name == "trade_gap_unrepaired":
                            # The aging band must precede the two-hour repair window;
                            # searching only inside that window could never find it.
                            band = timedelta(
                                minutes=self.settings.integrity_trade_gap_band_minutes
                            )
                            bounds = (
                                repair_start - band,
                                repair_start,
                                *args[2:],
                            )
                        row = await db.fetchrow(sql, *bounds)
                        if row["count"]:
                            details = dict(
                                count=row["count"],
                                symbols=list(row["symbols"]),
                                start=bounds[0].isoformat(),
                                end=bounds[1].isoformat(),
                            )
                            if name == "oldest_invalidation":
                                oldest = await db.fetchval(
                                    "SELECT min(pending_since) FROM ("
                                    + INVALIDATION_QUEUES
                                    + ") queues"
                                )
                                details["oldest_pending"] = oldest.isoformat()
                            failures[name] = details
                            await self._incident(db, name, details, now)
            except Exception as error:
                errors[name] = type(error).__name__
                log.exception("Integrity check failed: %s", name)
                # A query error is itself an observable system failure. Use a fresh
                # acquisition/transaction; a timed-out statement must not poison others.
                try:
                    async with asyncio.timeout(
                        self.settings.integrity_check_timeout_seconds
                    ):
                        async with self.pool.acquire() as db:
                            await self._incident(
                                db, name, {"check_error": type(error).__name__}, now
                            )
                except Exception:
                    log.exception("Cannot persist integrity check failure: %s", name)
            timings[name] = round((monotonic() - began) * 1000, 3)
        log.info(
            "integrity_summary failures=%s errors=%s durations_ms=%s",
            {k: v["count"] for k, v in failures.items()},
            errors,
            timings,
        )
        return dict(failures=failures, errors=errors, durations_ms=timings)

    @staticmethod
    async def _incident(db, name, details, now):
        await db.execute(
            "INSERT INTO quality_logs "
            "(time,event_id,data_type,symbol,issue_type,severity,details) "
            "VALUES ($1,$2,'integrity','__system__',$3,'error',$4::jsonb)",
            now,
            uuid4(),
            "integrity_" + name,
            json.dumps(details),
        )
