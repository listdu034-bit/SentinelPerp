"""Startup schema guard for VENUE=binance (Step S8).

Verifies that when the API runs with ``search_path = 'bn,public'``, every
relation on the fixed Binance venue list resolves strictly to schema ``bn``
(never silently falling back to OKX tables in ``public``), that
``bn.market_features_status_1h`` is a real TimescaleDB continuous aggregate,
and that every explicitly allowlisted ``public`` table exists.
"""

from __future__ import annotations

from typing import Any

# Core S5 tables & S8 continuous aggregate in schema bn.
BN_CORE_RELATIONS: tuple[str, ...] = (
    "market_features_1m",
    "feature_hourly",
    "market_features_status_1h",
)

# Read-only views in schema bn over public.bn_* raw tables (plus empty bn.trades).
BN_VIEWS: tuple[str, ...] = (
    "candles",
    "candles_5m",
    "candles_1h",
    "candles_1d",
    "open_interest",
    "funding_rates",
    "liquidations",
    "long_short_ratios",
    "orderbook_snapshots",
    "mark_index_prices",
    "mark_index_candles",
    "trades",
)

# Empty derived tables copied into schema bn (own sequences, indexes & intra-bn FKs).
BN_DERIVED_TABLES: tuple[str, ...] = (
    "phase_days",
    "phase_runs",
    "phase_cycles",
    "phase_hours",
    "phase_hour_run",
    "top_warning_days",
    "top_warning_runs",
    "top_warning_live",
    "top_warning_events",
    "top_watch_state",
    "top_watch_signals",
    "library_cases",
    "library_case_minutes",
    "library_case_digests",
    "library_case_analyses",
    "library_cycles",
    "library_cycle_legacy_cases",
    "library_cycle_minutes",
    "library_reference_minutes",
    "library_cycle_matches",
    "library_cycle_analyses",
    "cycle_watch_squeeze",
    "cycle_watch_rocket",
    "cycle_type_events",
    "case_anchors",
    "case_signals",
    "jev_decisions",
    "jev_exit_observations",
    "pick_slot_events",
    "quality_logs",
    "feed_episodes",
    "feature_invalidations",
    "feature_invalidations_recent",
    "basis_feature_invalidations",
    "liquidation_feature_invalidations",
    "feature_cvd_invalidations",
    "cvd_rollup_ready",
    "cvd_backfill_days",
    "cvd_backfill_progress",
    "mark_index_candle_revisions",
    "trade_repaired_minutes",
    "trade_notional_1m",
    "feature_analysis_tasks",
    "feature_containers",
    "feature_cases",
    "feature_vectors",
    "analysis_explanations",
    "coin_pick_runs",
    "coin_picks",
    "opportunity_models",
    "opportunity_predictions",
    "consensus_runs",
    "consensus_conditions",
    "consensus_scans",
    "consensus_signals",
    "mover_engine_state",
    "mover_events",
)

BN_REQUIRED_RELATIONS: tuple[str, ...] = (
    BN_CORE_RELATIONS + BN_VIEWS + BN_DERIVED_TABLES
)

# Explicit allowlist of tables that intentionally stay in schema public.
PUBLIC_ALLOWED_TABLES: frozenset[str] = frozenset(
    {
        "collection_modes",
        "trade_bot_settings",
        "trade_bot_trades",
        "manual_trade_settings",
        "manual_trade_actions",
        "bn_symbols",
        "bn_symbol_tier_changes",
        "bn_kline_1m",
        "bn_mark_1m",
        "bn_liquidations",
        "bn_funding",
        "bn_collector_state",
        "bn_open_interest",
        "bn_ratios_5m",
        "bn_book_1m",
    }
)

# Legacy OKX-only rollups in public that are not read by the API or running jobs.
PUBLIC_UNUSED_ROLLUPS: frozenset[str] = frozenset(
    {
        "trades_hourly",
        "orderbook_hourly",
        "oi_daily",
        "funding_daily",
        "liquidations_daily",
    }
)

_RESOLVE_SQL = """
SELECT r.name, n.nspname AS resolved_schema
FROM unnest($1::text[]) AS r(name)
LEFT JOIN pg_class c ON c.oid = to_regclass(r.name)
LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
"""

_PUBLIC_EXISTS_SQL = """
SELECT r.name, to_regclass('public.' || r.name) IS NOT NULL AS present
FROM unnest($1::text[]) AS r(name)
"""

_PUBLIC_RELATIONS_SQL = """
SELECT c.relname AS name
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relkind IN ('r', 'p', 'v', 'm')
  AND NOT EXISTS (
      SELECT 1 FROM pg_depend d
      WHERE d.objid = c.oid AND d.deptype = 'e'
  )
"""

_CAGG_CHECK_SQL = """
SELECT count(*)
FROM _timescaledb_catalog.continuous_agg
WHERE user_view_schema = 'bn'
  AND user_view_name = 'market_features_status_1h'
"""


def _unwrap_target(pool_or_conn: Any) -> Any:
    pool = getattr(pool_or_conn, "pool", None)
    return pool if pool is not None else pool_or_conn


async def _check_connection(conn: Any) -> None:
    overlap = set(BN_REQUIRED_RELATIONS) & PUBLIC_ALLOWED_TABLES
    if overlap:
        raise RuntimeError(
            f"Venue schema config overlap between bn and public allowlist: "
            f"{sorted(overlap)}"
        )

    schemas = list(await conn.fetchval("SELECT current_schemas(false)") or ())
    if not schemas or schemas[0] != "bn":
        raise RuntimeError(
            "VENUE=binance requires search_path starting with 'bn' "
            f"(got current_schemas(false)={schemas!r})"
        )

    resolved_rows = await conn.fetch(_RESOLVE_SQL, list(BN_REQUIRED_RELATIONS))
    missing: list[str] = []
    misrouted: list[str] = []
    for row in resolved_rows:
        name = str(row["name"])
        schema = row["resolved_schema"]
        if schema is None:
            missing.append(name)
        elif schema != "bn":
            misrouted.append(f"{name}->{schema}")

    cagg_count = int(await conn.fetchval(_CAGG_CHECK_SQL) or 0)

    pub_rows = await conn.fetch(_PUBLIC_EXISTS_SQL, sorted(PUBLIC_ALLOWED_TABLES))
    missing_public = [str(r["name"]) for r in pub_rows if not r["present"]]

    pub_rel_rows = await conn.fetch(_PUBLIC_RELATIONS_SQL)
    accounted_public = (
        set(BN_REQUIRED_RELATIONS) | PUBLIC_ALLOWED_TABLES | PUBLIC_UNUSED_ROLLUPS
    )
    unlisted_public = sorted(
        str(r["name"]) for r in pub_rel_rows if str(r["name"]) not in accounted_public
    )

    problems: list[str] = []
    if missing:
        problems.append(f"missing in bn: {', '.join(sorted(missing))}")
    if misrouted:
        problems.append(
            f"resolved outside bn (public fallback): {', '.join(sorted(misrouted))}"
        )
    if cagg_count != 1:
        problems.append(
            "bn.market_features_status_1h is not registered as a TimescaleDB "
            f"continuous aggregate (found {cagg_count})"
        )
    if missing_public:
        problems.append(
            f"missing public allowlisted tables: {', '.join(missing_public)}"
        )
    if unlisted_public:
        problems.append(
            f"unlisted public relations (not in bn or public allowlist): "
            f"{', '.join(unlisted_public)}"
        )
    if problems:
        raise RuntimeError(
            "VENUE=binance schema verification failed: " + "; ".join(problems)
        )


async def verify_binance_venue_schema(pool_or_conn: Any) -> None:
    """Refuse startup if any Binance relation is missing or falls back to public."""
    target = _unwrap_target(pool_or_conn)
    if hasattr(target, "acquire"):
        async with target.acquire() as conn:
            await _check_connection(conn)
    else:
        await _check_connection(target)
