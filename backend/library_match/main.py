"""CLI entrypoint for the live picks service (`bn-picks`).

Modes:
  - Default: acquire advisory lock, initialize/sync 5m day-file store day-by-day,
    ensure daily library snapshot exists, and run the 5-minute scan loop forever
    (exiting immediately if the advisory-lock connection is lost so Docker
    restarts it cleanly; reconnecting the pool on transient DB disconnects).
  - ``--build-library``: load consistent store snapshot, sweep older day revisions
    once a day with pauses, stream daily immutable library to disk, prune old
    arrays, and exit.
  - ``--check-health``: check heartbeat file age (<= 12 min) for Docker
    HEALTHCHECK without opening any network port.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
import sys
import time
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

import asyncpg
import structlog

from backend.library_match.constants import (
    BAR_SEC,
    BN_PICKS_LOCK,
    DECISION_DELAY_SEC,
    HEARTBEAT_STALE_SECONDS,
    UTC,
)
from backend.library_match.db import (
    acquire_service_lock,
    release_service_lock,
    verify_service_lock,
)
from backend.library_match.library import (
    build_daily_library_version,
    read_current_version_dir,
)
from backend.library_match.refs import version_for_decision_time
from backend.library_match.service import (
    LivePicksService,
    check_heartbeat_file,
    floor_5m_epoch,
)
from backend.library_match.store import MarketStore

log = structlog.get_logger(__name__)

DEFAULT_CACHE_DIR = Path("/app/cache/library_match")


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m backend.library_match.main",
        description="Live 5m library-match picks service (picks only, never orders).",
    )
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=Path(os.getenv("PICKS_CACHE_DIR", str(DEFAULT_CACHE_DIR))),
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=int(os.getenv("PICKS_WORKERS", "4")),
    )
    parser.add_argument(
        "--build-library",
        action="store_true",
        help="Build one daily immutable library version and exit.",
    )
    parser.add_argument("--version-bj", type=str, default=None)
    parser.add_argument("--version-epoch", type=int, default=None)
    parser.add_argument(
        "--no-revision-sweep",
        action="store_true",
        help="Skip daily older-day revision sweep before library build.",
    )
    parser.add_argument(
        "--check-health",
        action="store_true",
        help="Verify heartbeat file freshness (<= 12 minutes) and exit 0/1.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single scan for the latest closed bar and exit.",
    )
    parser.add_argument(
        "--bar-epoch",
        type=int,
        default=None,
        help="Optional explicit 5m bar UTC epoch (used with --once).",
    )
    parser.add_argument(
        "--skip-wait",
        action="store_true",
        help="Skip polling wait_for_bar_ready (used in tests/offline runs).",
    )
    return parser.parse_args(argv)


def _heartbeat_path(cache_dir: Path) -> Path:
    return Path(os.getenv("PICKS_HEARTBEAT_FILE", str(cache_dir / "heartbeat.json")))


def _load_or_create_store(store_dir: Path, *, consistent: bool = False) -> MarketStore:
    if (store_dir / "meta.json").exists() and (store_dir / "symbols.json").exists():
        if consistent:
            return MarketStore.load_consistent(store_dir, mmap=True)
        return MarketStore.load(store_dir, mmap=True)
    return MarketStore.empty(store_dir)


async def _create_pool(database_url: str, *, max_size: int = 4) -> asyncpg.Pool:
    return await asyncpg.create_pool(database_url, min_size=1, max_size=max_size)


async def _ensure_pool(pool: asyncpg.Pool | None, database_url: str) -> asyncpg.Pool:
    """Reconnect the pool if closed or broken (Review 1 #1)."""
    if pool is not None:
        try:
            async with pool.acquire() as conn:
                await conn.fetchval("SELECT 1")
            return pool
        except (asyncpg.PostgresError, OSError):
            log.warning("library_match_pool_reconnecting")
            try:
                await pool.close()
            except Exception:
                pass
    return await _create_pool(database_url, max_size=4)


async def _run_build_library(args: argparse.Namespace) -> int:
    database_url = os.environ["DATABASE_URL"]
    store_dir = args.cache_dir / "market_5m"
    library_root = args.cache_dir / "library"
    now_ep = int(time.time())
    if args.version_bj and args.version_epoch is not None:
        v_bj, v_ep = args.version_bj, int(args.version_epoch)
    else:
        v_bj, v_ep = version_for_decision_time(now_ep)

    # Consistent store read verified via generation before/after (Review 1 #4)
    store = _load_or_create_store(store_dir, consistent=True)
    pool = await _create_pool(database_url, max_size=2)
    try:
        out_dir = await build_daily_library_version(
            pool,
            store,
            library_root=library_root,
            version_bj=v_bj,
            version_epoch=v_ep,
            sweep_older_revisions=not getattr(args, "no_revision_sweep", False),
        )
        log.info(
            "library_match_daily_build_complete",
            library_version=v_bj,
            output_dir=str(out_dir),
        )
    finally:
        await pool.close()
    return 0


def _next_target_bar_and_wake(now_epoch: float) -> tuple[int, float]:
    """Return ``(bar_epoch, wake_epoch)`` for the next 5m scan at close + 295s."""
    latest_ready_bar = floor_5m_epoch(int(now_epoch - DECISION_DELAY_SEC))
    next_bar = latest_ready_bar + BAR_SEC
    return next_bar, float(next_bar + DECISION_DELAY_SEC)


def compute_next_scan_action(
    now_epoch: float, last_scanned_bar: int
) -> tuple[int | None, float]:
    """Decide whether to scan the newest ready bar immediately or sleep.

    When a newer bar became ready while the previous scan was running, returns
    ``(newest_ready_bar, 0.0)`` so the loop scans it directly after instead of
    sleeping past it. Otherwise returns ``(None, sleep_seconds)`` until the next
    bar's ``close + 295s`` wake time.
    """
    ready_bar = floor_5m_epoch(int(now_epoch - DECISION_DELAY_SEC))
    if ready_bar > last_scanned_bar:
        return ready_bar, 0.0
    _, wake_epoch = _next_target_bar_and_wake(now_epoch)
    return None, max(1.0, wake_epoch - now_epoch)


async def _run_service(args: argparse.Namespace) -> int:
    try:
        os.nice(10)
    except OSError:
        pass

    database_url = os.environ["DATABASE_URL"]
    store_dir = args.cache_dir / "market_5m"
    library_root = args.cache_dir / "library"
    hb_path = _heartbeat_path(args.cache_dir)

    lock_conn = await asyncpg.connect(database_url)
    locked = await acquire_service_lock(lock_conn, BN_PICKS_LOCK)
    if not locked:
        log.error("library_match_lock_busy", lock_id=BN_PICKS_LOCK)
        await lock_conn.close()
        return 1

    pool: asyncpg.Pool | None = await _create_pool(database_url, max_size=4)
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    service: LivePicksService | None = None
    exit_code = 0
    try:
        store = _load_or_create_store(store_dir)
        now_ep = int(time.time())
        target_bar = (
            floor_5m_epoch(int(args.bar_epoch))
            if getattr(args, "bar_epoch", None) is not None
            else floor_5m_epoch(now_ep - DECISION_DELAY_SEC)
        )
        await store.sync_initial_day_by_day(pool, end_epoch=target_bar)
        store.reload_mmap()

        service = LivePicksService(
            store=store,
            library_root=library_root,
            heartbeat_path=hb_path,
            n_procs=args.workers,
            database_url=database_url,
        )

        # Ensure an initial library snapshot exists on first start
        if read_current_version_dir(library_root) is None:
            v_bj, v_ep = version_for_decision_time(target_bar + DECISION_DELAY_SEC)
            log.info("library_match_initial_library_build", library_version=v_bj)
            await build_daily_library_version(
                pool,
                store,
                library_root=library_root,
                version_bj=v_bj,
                version_epoch=v_ep,
                sweep_older_revisions=False,
            )
        service.load_latest_snapshot_from_disk()

        if args.once:
            if not await verify_service_lock(lock_conn, BN_PICKS_LOCK):
                log.error("library_match_lock_lost", lock_id=BN_PICKS_LOCK)
                return 1
            await service.run_scan(
                pool,
                target_bar,
                skip_wait=bool(getattr(args, "skip_wait", False)),
            )
            return 0

        last_scanned_bar = -1
        while not stop_event.is_set():
            # Lost lock connection => stop immediately so Docker restarts cleanly
            if not await verify_service_lock(lock_conn, BN_PICKS_LOCK):
                log.error("library_match_lock_lost", lock_id=BN_PICKS_LOCK)
                exit_code = 1
                break

            ready_bar, sleep_s = compute_next_scan_action(time.time(), last_scanned_bar)
            if ready_bar is not None:
                pool = await _ensure_pool(pool, database_url)
                await service.maybe_trigger_or_collect_daily_build(
                    decision_epoch=ready_bar + DECISION_DELAY_SEC,
                    database_url=database_url,
                    use_subprocess=True,
                )
                await service.run_scan(
                    pool,
                    ready_bar,
                    now=datetime.now(tz=UTC),
                    skip_wait=bool(getattr(args, "skip_wait", False)),
                )
                last_scanned_bar = ready_bar
                # Check immediately if a newer bar became ready during the scan
                continue

            try:
                await asyncio.wait_for(stop_event.wait(), timeout=sleep_s)
            except TimeoutError:
                pass
    finally:
        if service is not None:
            service.close()
        if pool is not None:
            await pool.close()
        await release_service_lock(lock_conn, BN_PICKS_LOCK)
        if not lock_conn.is_closed():
            await lock_conn.close()
    return exit_code


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    if args.check_health:
        ok, msg = check_heartbeat_file(
            _heartbeat_path(args.cache_dir),
            max_age_seconds=HEARTBEAT_STALE_SECONDS,
        )
        print(msg)
        return 0 if ok else 1
    if args.build_library:
        return asyncio.run(_run_build_library(args))
    return asyncio.run(_run_service(args))


if __name__ == "__main__":
    sys.exit(main())
