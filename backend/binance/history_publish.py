"""Binance archive history publish phase (Step S6 v2).

Separates atomic publish of archive hourly aggregates + continuous aggregate
refresh + ANALYZE from the resumable `--phase minutes` backfill runner.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from time import monotonic
from typing import Any

import structlog

from backend.binance import history_sources as src
from backend.binance.features import (
    BN_HOURLY_LOCK,
    LIVE_HOURLY_START,
    LIVE_MINUTE_START,
    verify_bn_schema,
)
from backend.features import hourly as hourly_mod
from backend.features.hourly import AGGREGATE_SQL, _is_pool, _session

log = structlog.get_logger(__name__)

HOURLY_VALUE_COLUMNS = hourly_mod.VALUE_COLUMNS
PUBLISH_LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '5s'"
PUBLISH_STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '300s'"
PUBLISH_COMMAND_TIMEOUT_SECONDS = 360.0
_MONTHLY_CUTOFF = date(2026, 12, 1)
_KLINE_DS = ("klines", "markPriceKlines", "indexPriceKlines", "premiumIndexKlines")

_ACTIVE_SYMBOLS_SQL = (
    "SELECT symbol, binance_symbol, onboard_at FROM public.bn_symbols "
    "WHERE status = 'active' "
    "AND ($1::text[] IS NULL OR symbol = ANY($1::text[])) ORDER BY symbol"
)
_PUBLISH_PROGRESS_SQL = (
    "SELECT symbol, day, state, source_files, error FROM bn.history_progress "
    "WHERE day >= $1 AND day <= $2 "
    "AND ($3::text[] IS NULL OR symbol = ANY($3::text[]))"
)
_PUBLISH_CAGG_REFRESH_SQL = (
    "CALL public.refresh_continuous_aggregate("
    "'bn.market_features_status_1h', $1::timestamptz, $2::timestamptz)"
)
_COMP_JOB_SQL = (
    "SELECT job_id, scheduled FROM timescaledb_information.jobs "
    "WHERE hypertable_schema = 'bn' AND hypertable_name = 'market_features_1m' "
    "AND proc_name = 'policy_compression' LIMIT 1"
)


def _build_archive_hourly_upsert_sql() -> str:
    """Derive atomic archive hourly upsert from hourly.AGGREGATE_SQL with NULL liq."""
    agg = AGGREGATE_SQL
    for old, new in (
        (
            "coalesce(sum(long_liq_usd ORDER BY time), 0) AS long_liq_usd",
            "NULL::double precision AS long_liq_usd",
        ),
        (
            "coalesce(sum(short_liq_usd ORDER BY time), 0) AS short_liq_usd",
            "NULL::double precision AS short_liq_usd",
        ),
        ("sum(liq_count) AS liq_count", "NULL::bigint AS liq_count"),
    ):
        if old not in agg:
            raise RuntimeError(f"Missing expected AGGREGATE_SQL expression: {old}")
        agg = agg.replace(old, new, 1)
    cols = ", ".join(("hour", "symbol", *HOURLY_VALUE_COLUMNS, "computed_at"))
    sel = ", ".join(("hour", "symbol", *HOURLY_VALUE_COLUMNS, "now()"))
    sets = ",\n        ".join(f"{c} = EXCLUDED.{c}" for c in HOURLY_VALUE_COLUMNS)
    dist = "\n        OR ".join(
        f"feature_hourly.{c} IS DISTINCT FROM EXCLUDED.{c}"
        for c in HOURLY_VALUE_COLUMNS
    )
    return (
        f"WITH agg AS (\n{agg}\n), written AS (\n"
        f"    INSERT INTO feature_hourly ({cols})\n    SELECT {sel}\n    FROM agg\n"
        f"    ON CONFLICT (hour, symbol) DO UPDATE SET\n        {sets},\n"
        f"        computed_at = now()\n    WHERE {dist}\n    RETURNING 1\n)\n"
        "SELECT (SELECT count(*)::integer FROM agg) AS rows,\n"
        "       (SELECT count(*)::integer FROM written) AS written"
    )


_ARCHIVE_HOURLY_UPSERT_SQL = _build_archive_hourly_upsert_sql()


def _day_utc(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, tzinfo=timezone.utc)


def _iter_days_asc(since: date, until: date) -> list[date]:
    return (
        []
        if since > until
        else [since + timedelta(days=i) for i in range((until - since).days + 1)]
    )


def _is_not_listed_yet(onboard_at: datetime | None, day: date) -> bool:
    if onboard_at is None:
        return False
    end_excl = min(_day_utc(day) + timedelta(days=1), LIVE_MINUTE_START)
    return end_excl <= onboard_at.astimezone(timezone.utc)


def _expected_archive_filename(
    dataset: str, binance_symbol: str, day: date
) -> str | None:
    if not binance_symbol:
        return None
    try:
        if dataset in _KLINE_DS:
            monthly = day < _MONTHLY_CUTOFF
            period = f"{day:%Y-%m}" if monthly else f"{day:%Y-%m-%d}"
            url = src.archive_url(dataset, binance_symbol, period, monthly=monthly)
        elif dataset == "fundingRate":
            url = src.archive_url(
                "fundingRate", binance_symbol, f"{day:%Y-%m}", monthly=True
            )
        elif dataset == "metrics":
            url = src.archive_url(
                "metrics", binance_symbol, f"{day:%Y-%m-%d}", monthly=False
            )
        else:
            return None
    except ValueError:
        return None
    return url.rsplit("/", 1)[-1]


@asynccontextmanager
async def _conn_ctx(db: Any):
    if _is_pool(db):
        async with db.acquire() as conn:
            yield conn
    else:
        yield db


async def ensure_compression_enabled(conn: Any) -> int | None:
    """Re-enable bn.market_features_1m policy_compression if left paused."""
    async with _conn_ctx(conn) as db:
        row = await db.fetchrow(_COMP_JOB_SQL)
        if row is None:
            return None
        job_id = int(row["job_id"])
        if not bool(row["scheduled"]):
            log.warning("bn_history_compression_job_was_paused", job_id=job_id)
            await db.execute("SELECT public.alter_job($1, scheduled => true)", job_id)
        return job_id


async def _load_active_symbols(
    db: Any, *, symbols: Sequence[str] | None = None
) -> list[dict[str, Any]]:
    async with _conn_ctx(db) as conn:
        rows = await conn.fetch(_ACTIVE_SYMBOLS_SQL, list(symbols) if symbols else None)
    return [dict(r) for r in rows]


async def verify_publish_readiness(
    pool: Any,
    *,
    since: date = src.ARCHIVE_START,
    until: date = LIVE_MINUTE_START.date(),
    symbols: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Verify every active coin-day in [since, until] is done or not listed yet."""
    await verify_bn_schema(pool)
    days = _iter_days_asc(since, until)
    active = await _load_active_symbols(pool, symbols=symbols)
    sym_filter = [str(s["symbol"]) for s in active] if symbols is not None else None
    async with _conn_ctx(pool) as conn:
        prog_rows = (
            await conn.fetch(_PUBLISH_PROGRESS_SQL, since, until, sym_filter)
            if days and (symbols is None or sym_filter)
            else []
        )
    progress: dict[tuple[str, date], dict[str, Any]] = {}
    for row in prog_rows:
        raw_day = row["day"]
        d = raw_day.date() if isinstance(raw_day, datetime) else raw_day
        progress[(str(row["symbol"]), d)] = dict(row)

    done_count = 0
    not_listed_yet_count = 0
    unready: list[dict[str, Any]] = []
    missing_binance_files: list[dict[str, Any]] = []

    for meta in active:
        sym = str(meta["symbol"])
        bsym = str(meta.get("binance_symbol") or "")
        onboard_at = meta.get("onboard_at")
        for day in days:
            not_listed = _is_not_listed_yet(onboard_at, day)
            prog = progress.get((sym, day))
            if prog is not None and prog.get("state") == "done":
                done_count += 1
                sf = prog.get("source_files")
                if isinstance(sf, str):
                    sf = json.loads(sf)
                if (isinstance(sf, Mapping) and sf.get("not_listed_yet")) or not_listed:
                    not_listed_yet_count += 1
                elif isinstance(sf, Mapping):
                    funding_from_rest = bool(sf.get("fundingRate_rest"))
                    for ds, val in sorted(sf.items()):
                        if ds == "fundingRate_rest":
                            continue
                        if ds == "fundingRate" and funding_from_rest:
                            continue
                        if val is None or (
                            isinstance(val, str) and val.strip().lower() == "missing"
                        ):
                            missing_binance_files.append(
                                {
                                    "symbol": sym,
                                    "day": day.isoformat(),
                                    "dataset": str(ds),
                                    "file": _expected_archive_filename(
                                        str(ds), bsym, day
                                    ),
                                }
                            )
            elif not_listed:
                not_listed_yet_count += 1
            else:
                state = str(prog.get("state")) if prog is not None else "missing"
                entry: dict[str, Any] = {
                    "symbol": sym,
                    "day": day.isoformat(),
                    "state": state,
                }
                if prog is not None and prog.get("error"):
                    entry["error"] = str(prog["error"])
                unready.append(entry)

    unready.sort(key=lambda x: (x["day"], x["symbol"]))
    missing_binance_files.sort(key=lambda x: (x["day"], x["symbol"], x["dataset"]))
    start = _day_utc(since)
    end = min(_day_utc(until) + timedelta(days=1), LIVE_HOURLY_START)
    return {
        "ready": len(unready) == 0,
        "since": since.isoformat(),
        "until": until.isoformat(),
        "start": start.isoformat(),
        "end": end.isoformat(),
        "total_symbols": len(active),
        "total_pairs": len(active) * len(days),
        "done_count": done_count,
        "not_listed_yet_count": not_listed_yet_count,
        "unready_count": len(unready),
        "unready": unready,
        "missing_binance_files_count": len(missing_binance_files),
        "missing_binance_files": missing_binance_files,
    }


async def publish_history(
    pool: Any,
    *,
    since: date = src.ARCHIVE_START,
    until: date = LIVE_MINUTE_START.date(),
    symbols: Sequence[str] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Atomically publish archive hours, then refresh cagg & ANALYZE outside txn."""
    if symbols is not None and not dry_run:
        raise RuntimeError(
            "Publish refused: --symbols is only allowed with --dry-run "
            "(publish writes hourly aggregates for all active symbols atomically)"
        )
    readiness = await verify_publish_readiness(
        pool, since=since, until=until, symbols=symbols
    )
    log.info(
        "bn_history_publish_readiness",
        dry_run=dry_run,
        ready=readiness["ready"],
        done_count=readiness["done_count"],
        not_listed_yet_count=readiness["not_listed_yet_count"],
        unready_count=readiness["unready_count"],
        missing_binance_files_count=readiness["missing_binance_files_count"],
        missing_binance_files_sample=readiness["missing_binance_files"][:20],
    )
    if dry_run:
        return {"phase": "publish", "dry_run": True, **readiness}
    await ensure_compression_enabled(pool)
    if not readiness["ready"]:
        sample = ", ".join(
            f"{u['symbol']}@{u['day']}({u['state']})" for u in readiness["unready"][:10]
        )
        extra = (
            f" (+{readiness['unready_count'] - 10} more)"
            if readiness["unready_count"] > 10
            else ""
        )
        raise RuntimeError(
            f"Publish refused: {readiness['unready_count']} unready coin-days: "
            f"{sample}{extra}"
        )

    start = _day_utc(since)
    end = min(_day_utc(until) + timedelta(days=1), LIVE_HOURLY_START)
    if start >= end:
        return {
            "phase": "publish",
            "dry_run": False,
            **readiness,
            "hours": 0,
            "rows": 0,
            "rows_written": 0,
            "rows_unchanged": 0,
            "hours_txn_seconds": 0.0,
            "cagg_refresh_seconds": 0.0,
            "analyze_seconds": 0.0,
            "errors": 0,
        }

    # Step A: ONE atomic transaction under BN_HOURLY_LOCK (no half-published hours).
    t_txn = monotonic()
    async with _session(pool) as conn:
        if not await conn.fetchval(
            "SELECT pg_try_advisory_xact_lock($1)", BN_HOURLY_LOCK
        ):
            raise RuntimeError("BN_HOURLY_LOCK busy")
        await verify_bn_schema(conn)
        await conn.execute("SET LOCAL search_path TO bn, public")
        await conn.execute(PUBLISH_LOCK_TIMEOUT_SQL)
        await conn.execute(PUBLISH_STATEMENT_TIMEOUT_SQL)
        rec = await conn.fetchrow(_ARCHIVE_HOURLY_UPSERT_SQL, start, end)
    hours_txn_seconds = round(monotonic() - t_txn, 3)
    rows, written = int(rec["rows"]), int(rec["written"])

    # Step B — OUTSIDE any transaction: refresh continuous aggregate and ANALYZE.
    async with _conn_ctx(pool) as conn:
        if getattr(conn, "is_in_transaction", lambda: False)():
            raise RuntimeError(
                "publish_history cagg refresh and ANALYZE must run "
                "outside a transaction"
            )
        t_cagg = monotonic()
        await conn.execute(_PUBLISH_CAGG_REFRESH_SQL, start, end)
        cagg_refresh_seconds = round(monotonic() - t_cagg, 3)
        t_analyze = monotonic()
        await conn.execute("ANALYZE bn.market_features_1m")
        await conn.execute("ANALYZE bn.feature_hourly")
        analyze_seconds = round(monotonic() - t_analyze, 3)

    summary = {
        "phase": "publish",
        "dry_run": False,
        **readiness,
        "hours": int((end - start).total_seconds() // 3600),
        "rows": rows,
        "rows_written": written,
        "rows_unchanged": rows - written,
        "hours_txn_seconds": hours_txn_seconds,
        "cagg_refresh_seconds": cagg_refresh_seconds,
        "analyze_seconds": analyze_seconds,
        "errors": 0,
    }
    log.info(
        "bn_history_published",
        start=start.isoformat(),
        end=end.isoformat(),
        hours=summary["hours"],
        rows=rows,
        rows_written=written,
        rows_unchanged=rows - written,
        hours_txn_seconds=hours_txn_seconds,
        cagg_refresh_seconds=cagg_refresh_seconds,
        analyze_seconds=analyze_seconds,
        not_listed_yet_count=readiness["not_listed_yet_count"],
        missing_binance_files_count=readiness["missing_binance_files_count"],
    )
    return summary


__all__ = [
    "PUBLISH_COMMAND_TIMEOUT_SECONDS",
    "PUBLISH_LOCK_TIMEOUT_SQL",
    "PUBLISH_STATEMENT_TIMEOUT_SQL",
    "_ARCHIVE_HOURLY_UPSERT_SQL",
    "ensure_compression_enabled",
    "publish_history",
    "verify_publish_readiness",
]
