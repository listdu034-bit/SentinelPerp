"""CLI entrypoint for the live picks service (`bn-picks`).

Modes:
  - Default: acquire advisory lock, initialize/sync 5m store day-by-day, ensure
    daily library snapshot exists, and run the 5-minute scan loop forever.
  - ``--build-library``: build one immutable daily BJ 00:05 library version in
    a low-priority subprocess and exit.
  - ``--check-health``: check the heartbeat file age (<= 12 min) for Docker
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
from backend.library_match.library import (
    build_daily_library_version,
    read_current_version_dir,
)
from backend.library_match.refs import version_for_decision_time
from backend.library_match.service import (
    LivePicksService,
    acquire_service_lock,
    check_heartbeat_file,
    floor_5m_epoch,
    release_service_lock,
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
        "--check-health",
        action="store_true",
        help="Verify heartbeat file freshness (<= 12 minutes) and exit 0/1.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single scan for the latest closed bar and exit.",
    )
    return parser.parse_args(argv)


def _heartbeat_path(cache_dir: Path) -> Path:
    return Path(
        os.getenv("PICKS_HEARTBEAT_FILE", str(cache_dir / "heartbeat.json"))
    )


def _load_or_create_store(store_dir: Path) -> MarketStore:
    if (store_dir / "meta.json").exists() and (store_dir / "symbols.json").exists():
        return MarketStore.load(store_dir, mmap=True)
    return MarketStore.empty(store_dir)


async def _run_build_library(args: argparse.Namespace) -> int:
    database_url = os.environ["DATABASE_URL"]
    store_dir = args.cache_dir / "market_5m"
    library_root = args.cache_dir / "library"
    now_ep = int(time.time())
    if args.version_bj and args.version_epoch is not None:
        v_bj, v_ep = args.version_bj, int(args.version_epoch)
    else:
        v_bj, v_ep = version_for_decision_time(now_ep)

    store = _load_or_create_store(store_dir)
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2)
    try:
        out_dir = await build_daily_library_version(
            pool,
            store,
            library_root=library_root,
            version_bj=v_bj,
            version_epoch=v_ep,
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
    # A bar starting at B closes at B+300 and is judged at B+595.
    latest_ready_bar = floor_5m_epoch(int(now_epoch - DECISION_DELAY_SEC))
    next_bar = latest_ready_bar + BAR_SEC
    return next_bar, float(next_bar + DECISION_DELAY_SEC)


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

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=4)
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    service: LivePicksService | None = None
    try:
        store = _load_or_create_store(store_dir)
        now_ep = int(time.time())
        latest_bar = floor_5m_epoch(now_ep - DECISION_DELAY_SEC)
        await store.sync_initial_day_by_day(pool, end_epoch=latest_bar)
        store.reload_mmap()

        service = LivePicksService(
            store=store,
            library_root=library_root,
            heartbeat_path=hb_path,
            n_procs=args.workers,
        )

        # Ensure an initial library snapshot exists on first start
        if read_current_version_dir(library_root) is None:
            v_bj, v_ep = version_for_decision_time(now_ep)
            log.info("library_match_initial_library_build", library_version=v_bj)
            await build_daily_library_version(
                pool,
                store,
                library_root=library_root,
                version_bj=v_bj,
                version_epoch=v_ep,
            )
        service.load_latest_snapshot_from_disk()

        if args.once:
            await service.run_scan(pool, latest_bar)
            return 0

        last_scanned_bar = -1
        while not stop_event.is_set():
            now_f = time.time()
            ready_bar = floor_5m_epoch(int(now_f - DECISION_DELAY_SEC))
            if ready_bar > last_scanned_bar:
                await service.maybe_trigger_or_collect_daily_build(
                    decision_epoch=ready_bar + DECISION_DELAY_SEC,
                    database_url=database_url,
                    use_subprocess=True,
                )
                try:
                    await service.run_scan(
                        pool,
                        ready_bar,
                        now=datetime.now(tz=UTC),
                    )
                except Exception as exc:
                    log.exception(
                        "library_match_scan_failed",
                        bar_epoch=ready_bar,
                        error=f"{type(exc).__name__}: {exc}",
                    )
                last_scanned_bar = ready_bar

            _, wake_epoch = _next_target_bar_and_wake(time.time())
            sleep_s = max(1.0, wake_epoch - time.time())
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=sleep_s)
            except TimeoutError:
                pass
    finally:
        if service is not None:
            service.close()
        await pool.close()
        await release_service_lock(lock_conn, BN_PICKS_LOCK)
        await lock_conn.close()
    return 0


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
