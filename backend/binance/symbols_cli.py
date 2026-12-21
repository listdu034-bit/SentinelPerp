"""CLI for Binance symbol discovery (dry-run by default; --apply writes)."""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from datetime import datetime
from typing import Any, TextIO

import asyncpg

from backend.binance.discovery import OkxPublicSource, RefreshReport, refresh
from backend.binance.rest import BinanceRestClient
from backend.config.settings import get_settings


def format_report(report: RefreshReport) -> str:
    """Format a RefreshReport for human-readable CLI output."""
    mode = "DRY RUN (no writes)" if report.dry_run else "APPLIED"
    lines = [
        f"Mode: {mode}",
        f"Active: {report.active_count} | Excluded: {report.excluded_count} | "
        f"Collisions: {len(report.collisions)}",
        f"Tiers: fast={report.fast_count} slow={report.slow_count}",
        f"Changes: added={report.added} relisted={report.relisted} "
        f"removed={report.removed} promoted={report.promoted} "
        f"demoted={report.demoted} unchanged={report.unchanged}",
        f"Chinese/non-ASCII IDs ({len(report.chinese_ids)}):",
    ]
    for bn_symbol, symbol, display_name in report.chinese_ids:
        lines.append(f"  {bn_symbol} -> {symbol} ({display_name})")

    if report.okx_available:
        lines.append(
            f"OKX matched: {report.okx_matched_count} | "
            f"OKX unmatched ({len(report.okx_unmatched)}): "
            + (", ".join(report.okx_unmatched) if report.okx_unmatched else "none")
        )
    else:
        lines.append(
            f"OKX unavailable (kept previous values); "
            f"matched={report.okx_matched_count}"
        )

    lines.append(f"OKX price-check failures ({len(report.okx_price_failures)}):")
    for fail in report.okx_price_failures:
        bps = f"{fail.diff_bps:.2f}bps" if fail.diff_bps is not None else "n/a"
        lines.append(
            f"  {fail.binance_symbol} vs {fail.okx_symbol} "
            f"(x{fail.mult}, {bps}, {fail.reason})"
        )
    return "\n".join(lines) + "\n"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m backend.binance.symbols_cli",
        description="Discover Binance USDT perpetuals and update bn_symbols.",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write updates to PostgreSQL (default is a read-only dry run).",
    )
    parser.add_argument(
        "--daily",
        action="store_true",
        help="Run a daily tier recompute (allows demotions to fast_limit).",
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="Override DATABASE_URL.",
    )
    return parser.parse_args(argv)


async def run_cli(
    argv: list[str] | None = None,
    *,
    pool: Any = None,
    client: BinanceRestClient | None = None,
    okx_source: Any = None,
    now: datetime | None = None,
    stdout: TextIO | None = None,
) -> RefreshReport:
    """Execute the CLI; accepts injected pool/client/okx_source for tests."""
    args = parse_args(argv)
    settings = get_settings()
    out = stdout or sys.stdout

    owns_pool = False
    db_pool = pool
    db_note: str | None = None
    if db_pool is None:
        dsn = args.database_url or os.environ.get("DATABASE_URL")
        if args.apply:
            target_dsn = dsn or settings.database_url.get_secret_value()
            db_pool = await asyncpg.create_pool(target_dsn, min_size=1, max_size=2)
            owns_pool = True
        elif dsn:
            try:
                db_pool = await asyncpg.create_pool(
                    dsn,
                    min_size=1,
                    max_size=2,
                    server_settings={"default_transaction_read_only": "on"},
                )
                owns_pool = True
            except (OSError, TimeoutError, asyncpg.PostgresError) as exc:
                db_note = (
                    f"Note: database unreachable ({type(exc).__name__}); "
                    "continuing dry run without stored bn_symbols."
                )
                db_pool = None

    owns_client = client is None
    bn_client = client or BinanceRestClient(settings.binance_rest_url)

    owns_okx = okx_source is None
    okx = okx_source
    if okx is None:
        okx = OkxPublicSource(settings.okx_rest_url)

    try:
        if db_pool is not None and not args.apply:
            try:
                async with db_pool.acquire() as conn:
                    await conn.execute("SELECT 1 FROM bn_symbols LIMIT 0")
            except asyncpg.UndefinedTableError:
                db_note = (
                    "Note: table bn_symbols does not exist; "
                    "continuing dry run without stored bn_symbols."
                )
                if owns_pool:
                    await db_pool.close()
                    owns_pool = False
                db_pool = None
            except (OSError, TimeoutError, asyncpg.PostgresError) as exc:
                db_note = (
                    f"Note: database unreadable ({type(exc).__name__}); "
                    "continuing dry run without stored bn_symbols."
                )
                if owns_pool:
                    await db_pool.close()
                    owns_pool = False
                db_pool = None

        if db_note:
            out.write(db_note + "\n")
        report = await refresh(
            db_pool,
            bn_client,
            okx,
            now=now,
            daily=args.daily,
            dry_run=not args.apply,
            fast_limit=settings.binance_ratio_fast_limit,
            hard_cap=settings.binance_ratio_fast_hard_cap,
        )
        out.write(format_report(report))
        return report
    finally:
        if owns_client:
            await bn_client.close()
        if owns_okx and hasattr(okx, "close"):
            await okx.close()
        if owns_pool and db_pool is not None:
            await db_pool.close()


def main(argv: list[str] | None = None) -> None:
    asyncio.run(run_cli(argv))


if __name__ == "__main__":
    main()
