"""Live picks service: 5-minute scan loop, DB persistence, buy-back & healthbeat.

Picks only, never orders: zero exchange keys, zero exchange clients, and zero
imports from ``backend.trading`` or ``backend.exchange``.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import structlog

from backend.library_match.constants import (
    BAR_SEC,
    BN_PICKS_LOCK,
    BUYBACK_MIN_BARS,
    DECISION_DELAY_SEC,
    EXCLUDED_SYMBOLS,
    HEARTBEAT_STALE_SECONDS,
    MIN_BAR_COVERAGE_RATIO,
    PENDING_ENTRY_MAX_MISSED_BARS,
    PENDING_EXIT_MAX_MISSED_BARS,
    RATIOS_MAX_EXTRA_WAIT_SEC,
    UTC,
)
from backend.library_match.dist import preweight_g7
from backend.library_match.engine import (
    ActivePosition,
    BuySignalEvent,
    ForkedScanPool,
    NearMissRecord,
    build_counts_payload,
    build_neighbours_payload,
    build_path_payload,
    compute_near_misses,
    evaluate_open_position,
    map_exit_reason_to_db,
)
from backend.library_match.library import (
    LibrarySnapshot,
    TransformCache,
    build_daily_library_version,
    read_current_version_dir,
    spawn_low_priority_library_build,
)
from backend.library_match.refs import version_for_decision_time
from backend.library_match.store import (
    DEFAULT_STATEMENT_TIMEOUT_SQL,
    MarketStore,
    _to_epoch,
)
from backend.library_match.transform import extract_window_577_checked
from backend.storage.collection_modes import mode_at

log = structlog.get_logger(__name__)

# --- SQL statements ---

FETCH_ACTIVE_SYMBOLS_SQL = """
SELECT symbol FROM public.bn_symbols
WHERE status = 'active'
ORDER BY symbol ASC
"""

FETCH_COLLECTION_MODES_SQL = """
SELECT symbol, mode, valid_from, valid_to
FROM public.collection_modes
WHERE valid_to IS NULL OR valid_to > $1::timestamptz
"""

FETCH_BAR_COVERAGE_SQL = """
SELECT
    count(*) FILTER (WHERE close IS NOT NULL AND close > 0) AS n_present,
    count(*) FILTER (WHERE ratios_complete IS TRUE) AS n_ratios_complete
FROM bn.market_features_5m
WHERE time = $1::timestamptz
  AND symbol = ANY($2::text[])
"""

FETCH_LATEST_SCAN_BAR_SQL = """
SELECT bar_time FROM bn.live_pick_scans
ORDER BY bar_time DESC
LIMIT 1
"""

FETCH_OPEN_PICKS_SQL = """
SELECT id, symbol, decision_bar, entry_bar, entry_price, library_version,
       state, pending_missed_bars, exit_signal_bar, exit_bar, exit_reason
FROM bn.live_picks
WHERE state IN ('pending', 'holding')
   OR (state = 'left' AND exit_signal_bar IS NOT NULL AND exit_bar IS NULL)
ORDER BY id ASC
"""

FETCH_SYMBOL_STATE_SQL = """
SELECT symbol, last_exit_bar, seen_not_buy_since_exit
FROM bn.live_pick_symbol_state
"""

UPSERT_SCAN_SQL = """
INSERT INTO bn.live_pick_scans (
    bar_time, decided_at, library_version, code_commit, coins_scanned,
    skipped, qualified, near_misses, duration_ms, status, error
) VALUES (
    $1, $2, $3, $4, $5,
    $6::jsonb, $7, $8::jsonb, $9, $10, $11
)
ON CONFLICT (bar_time) DO UPDATE SET
    decided_at = EXCLUDED.decided_at,
    library_version = EXCLUDED.library_version,
    code_commit = EXCLUDED.code_commit,
    coins_scanned = EXCLUDED.coins_scanned,
    skipped = EXCLUDED.skipped,
    qualified = EXCLUDED.qualified,
    near_misses = EXCLUDED.near_misses,
    duration_ms = EXCLUDED.duration_ms,
    status = EXCLUDED.status,
    error = EXCLUDED.error
"""

INSERT_MISSED_SCAN_SQL = """
INSERT INTO bn.live_pick_scans (
    bar_time, decided_at, library_version, code_commit, coins_scanned,
    skipped, qualified, near_misses, duration_ms, status, error
) VALUES (
    $1, $2, $3, $4, 0,
    '[]'::jsonb, 0, '[]'::jsonb, 0, 'not_scanned', $5
)
ON CONFLICT (bar_time) DO NOTHING
"""

INSERT_PICK_SQL = """
INSERT INTO bn.live_picks (
    symbol, decision_bar, decided_at, entry_bar, entry_price,
    library_version, code_commit, median_distance, threshold, closeness,
    has_spot, missing, neighbours, path, state, counts, updated_at
) VALUES (
    $1, $2, $3, NULL, NULL,
    $4, $5, $6, $7, $8,
    $9, $10::jsonb, $11::jsonb, $12::jsonb, 'pending', $13::jsonb, $3
)
ON CONFLICT (symbol, decision_bar) DO NOTHING
RETURNING id
"""

UPDATE_PICK_ENTRY_FILL_SQL = """
UPDATE bn.live_picks
SET entry_bar = $2,
    entry_price = $3,
    state = 'holding',
    pending_missed_bars = 0,
    last_price = $3,
    updated_at = $4
WHERE id = $1
"""

UPDATE_PICK_PENDING_MISSED_SQL = """
UPDATE bn.live_picks
SET pending_missed_bars = $2,
    updated_at = $3
WHERE id = $1
"""

UPDATE_PICK_DROPPED_ENTRY_SQL = """
UPDATE bn.live_picks
SET state = 'left',
    pending_missed_bars = $2,
    exit_bar = $3,
    exit_price = NULL,
    exit_reason = 'entry_missing',
    updated_at = $4
WHERE id = $1
"""

UPDATE_PICK_HOLD_CHECK_SQL = """
UPDATE bn.live_picks
SET last_checked_bar = $2,
    last_price = $3,
    counts = $4::jsonb,
    path = coalesce($5::jsonb, path),
    updated_at = $6
WHERE id = $1
"""

UPDATE_PICK_EXIT_SIGNAL_SQL = """
UPDATE bn.live_picks
SET state = 'left',
    last_checked_bar = $2,
    last_price = $3,
    counts = $4::jsonb,
    path = coalesce($5::jsonb, path),
    exit_signal_bar = $2,
    exit_reason = $6,
    updated_at = $7
WHERE id = $1
"""

UPDATE_PICK_EXIT_FILL_SQL = """
UPDATE bn.live_picks
SET exit_bar = $2,
    exit_price = $3,
    last_price = coalesce($3, last_price),
    updated_at = $4
WHERE id = $1
"""

UPSERT_CHECK_SQL = """
INSERT INTO bn.live_pick_checks (
    pick_id, bar_time, counts, action, price, neighbours
) VALUES (
    $1, $2, $3::jsonb, $4, $5, $6::jsonb
)
ON CONFLICT (pick_id, bar_time) DO UPDATE SET
    counts = EXCLUDED.counts,
    action = EXCLUDED.action,
    price = EXCLUDED.price,
    neighbours = EXCLUDED.neighbours
"""

UPSERT_SYMBOL_STATE_SQL = """
INSERT INTO bn.live_pick_symbol_state (
    symbol, last_exit_bar, seen_not_buy_since_exit, updated_at
) VALUES ($1, $2, $3, $4)
ON CONFLICT (symbol) DO UPDATE SET
    last_exit_bar = EXCLUDED.last_exit_bar,
    seen_not_buy_since_exit = EXCLUDED.seen_not_buy_since_exit,
    updated_at = EXCLUDED.updated_at
"""


@dataclass
class SymbolBuybackState:
    last_exit_bar_epoch: int | None = None
    seen_not_buy_since_exit: bool = False

    def can_buy(self, bar_epoch: int) -> bool:
        if self.last_exit_bar_epoch is None:
            return True
        bars_since = (int(bar_epoch) - int(self.last_exit_bar_epoch)) // BAR_SEC
        return self.seen_not_buy_since_exit and bars_since >= BUYBACK_MIN_BARS

    def record_exit(self, exit_bar_epoch: int) -> None:
        self.last_exit_bar_epoch = int(exit_bar_epoch)
        self.seen_not_buy_since_exit = False

    def observe_status(self, status_str: str) -> bool:
        """Update ``seen_not_buy_since_exit`` per Ruling #4.

        ``heavy_gaps``, ``missing_bar``, and ``'late'`` scans NEVER count as
        a non-buy state seen! Returns True if flag changed.
        """
        if self.last_exit_bar_epoch is None or self.seen_not_buy_since_exit:
            return False
        if status_str in ("buy", "missing_bar", "heavy_gaps", "late"):
            return False
        self.seen_not_buy_since_exit = True
        return True


@dataclass
class ScanSummary:
    bar_epoch: int
    status: str
    coins_scanned: int
    qualified: int
    skipped_count: int
    duration_ms: int
    rss_mb: float
    library_version: str | None
    missed_bars_recorded: int = 0
    error: str | None = None
    buy_symbols: list[str] = field(default_factory=list)
    exit_symbols: list[str] = field(default_factory=list)
    dropped_pending: list[str] = field(default_factory=list)


def floor_5m_epoch(epoch: int) -> int:
    return (int(epoch) // BAR_SEC) * BAR_SEC


def current_rss_mb() -> float:
    """Measure process + forked workers PSS (or VmRSS fallback) in MB."""
    try:
        for line in Path("/proc/self/smaps_rollup").read_text("utf-8").splitlines():
            if line.startswith("Pss:"):
                return round(int(line.split()[1]) / 1024.0, 1)
    except OSError:
        pass
    try:
        for line in Path("/proc/self/status").read_text("utf-8").splitlines():
            if line.startswith("VmRSS:"):
                return round(int(line.split()[1]) / 1024.0, 1)
    except OSError:
        pass
    return 0.0


def write_heartbeat(
    path: Path,
    *,
    bar_epoch: int,
    decided_at: datetime,
    status: str,
    library_version: str | None,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "bar_time": datetime.fromtimestamp(bar_epoch, tz=UTC).isoformat(),
        "decided_at": decided_at.astimezone(UTC).isoformat(),
        "decided_at_epoch": int(decided_at.timestamp()),
        "status": status,
        "library_version": library_version,
    }
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    tmp.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


def check_heartbeat_file(
    path: Path,
    *,
    now_epoch: int | None = None,
    max_age_seconds: int = HEARTBEAT_STALE_SECONDS,
) -> tuple[bool, str]:
    """Docker healthcheck: healthy iff heartbeat exists & age <= 12 minutes."""
    if not path.exists():
        return False, "heartbeat_missing"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        ts = int(data["decided_at_epoch"])
    except (OSError, ValueError, KeyError, TypeError):
        return False, "heartbeat_corrupt"
    now = int(time.time()) if now_epoch is None else int(now_epoch)
    age = now - ts
    if age > max_age_seconds:
        return False, f"heartbeat_stale_{age}s"
    return True, f"ok_{age}s"


async def acquire_service_lock(conn: Any, lock_id: int = BN_PICKS_LOCK) -> bool:
    """Try session-level PostgreSQL advisory lock so only one bn-picks runs."""
    return bool(await conn.fetchval("SELECT pg_try_advisory_lock($1)", int(lock_id)))


async def release_service_lock(conn: Any, lock_id: int = BN_PICKS_LOCK) -> None:
    try:
        await conn.fetchval("SELECT pg_advisory_unlock($1)", int(lock_id))
    except Exception:
        pass


def _json_dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, allow_nan=False)


class LivePicksService:
    """Orchestrates live 5m scanning, holding checks, daily rebuilds, and DB writes."""

    def __init__(
        self,
        *,
        store: MarketStore,
        library_root: Path,
        heartbeat_path: Path,
        snapshot: LibrarySnapshot | None = None,
        code_commit: str | None = None,
        n_procs: int = 4,
    ):
        self.store = store
        self.library_root = Path(library_root)
        self.heartbeat_path = Path(heartbeat_path)
        self.snapshot = snapshot
        self.code_commit = code_commit or os.getenv("GIT_COMMIT") or None
        self.tcache = TransformCache(store)
        self.pool = ForkedScanPool(n_procs=n_procs)
        # In-memory cache of rebuilt frozen bases keyed by pick_id (rebuilt on restart)
        self._active_positions: dict[int, ActivePosition] = {}
        self._bg_build_proc: asyncio.subprocess.Process | None = None
        self._bg_build_version: str | None = None

    def close(self) -> None:
        self.pool.close()

    def load_latest_snapshot_from_disk(self) -> bool:
        """Load newest immutable mmap library snapshot from ``library_root``."""
        found = read_current_version_dir(self.library_root)
        if found is None:
            return False
        version_bj, v_dir = found
        if (
            self.snapshot is not None
            and self.snapshot.version_bj == version_bj
            and self.snapshot.snapshot_dir == v_dir
        ):
            return False
        new_snap = LibrarySnapshot.load_mmap(
            v_dir, self.store.sym_to_idx, self.store.t0_epoch
        )
        # Re-fork workers between scans (Ruling #8)
        self.pool.close()
        self.snapshot = new_snap
        log.info(
            "library_match_version_loaded",
            library_version=new_snap.version_bj,
            n_refs=len(new_snap.items),
            thresh_spot=new_snap.thresh_spot,
            thresh_nospot=new_snap.thresh_nospot,
        )
        return True

    async def maybe_trigger_or_collect_daily_build(
        self,
        *,
        decision_epoch: int,
        database_url: str,
        use_subprocess: bool = True,
        db: Any = None,
    ) -> None:
        """Check BJ 00:05 daily library schedule; build in background & swap cleanly."""
        target_bj, target_ep = version_for_decision_time(decision_epoch)

        # 1. Collect finished background build if any
        if (
            self._bg_build_proc is not None
            and self._bg_build_proc.returncode is not None
        ):
            rc = self._bg_build_proc.returncode
            built_v = self._bg_build_version
            self._bg_build_proc = None
            self._bg_build_version = None
            if rc == 0:
                self.load_latest_snapshot_from_disk()
            else:
                log.error(
                    "library_match_daily_build_failed",
                    target_version=built_v,
                    returncode=rc,
                    active_version=(
                        self.snapshot.version_bj if self.snapshot is not None else None
                    ),
                )

        # 2. Already on target version or build already running
        if self.snapshot is not None and self.snapshot.version_bj == target_bj:
            return
        if self._bg_build_proc is not None:
            return

        # 3. Check if already built on disk
        found = read_current_version_dir(self.library_root)
        if found is not None and found[0] == target_bj:
            self.load_latest_snapshot_from_disk()
            return

        # 4. Trigger build (subprocess in production, in-process fallback if requested)
        if use_subprocess:
            self._bg_build_version = target_bj
            self._bg_build_proc = await spawn_low_priority_library_build(
                cache_dir=self.store.cache_dir.parent,
                version_bj=target_bj,
                version_epoch=target_ep,
                database_url=database_url,
            )
            log.info(
                "library_match_daily_build_started",
                target_version=target_bj,
                pid=self._bg_build_proc.pid,
            )
        elif db is not None:
            try:
                await build_daily_library_version(
                    db,
                    self.store,
                    library_root=self.library_root,
                    version_bj=target_bj,
                    version_epoch=target_ep,
                )
                self.load_latest_snapshot_from_disk()
            except Exception as exc:
                log.error(
                    "library_match_daily_build_failed",
                    target_version=target_bj,
                    error=f"{type(exc).__name__}: {exc}",
                    active_version=(
                        self.snapshot.version_bj if self.snapshot is not None else None
                    ),
                )

    async def wait_for_bar_ready(
        self,
        db: Any,
        bar_epoch: int,
        active_symbols: Sequence[str],
        *,
        max_wait_sec: float = RATIOS_MAX_EXTRA_WAIT_SEC,
        poll_interval_sec: float = 3.0,
    ) -> tuple[float, int, int]:
        """Wait from close+295s up to +max_wait_sec for 5m ratios pass coverage."""
        if not active_symbols:
            return 0.0, 0, 0
        bar_dt = datetime.fromtimestamp(bar_epoch, tz=UTC)
        deadline = time.monotonic() + max(0.0, float(max_wait_sec))
        n_active = len(active_symbols)
        cov = 0.0
        n_present = 0
        n_ratios = 0
        while True:
            async with db.transaction(readonly=True):
                await db.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                row = await db.fetchrow(
                    FETCH_BAR_COVERAGE_SQL, bar_dt, list(active_symbols)
                )
            n_present = int(row["n_present"] or 0) if row is not None else 0
            n_ratios = int(row["n_ratios_complete"] or 0) if row is not None else 0
            cov = n_present / float(n_active)
            if cov >= MIN_BAR_COVERAGE_RATIO and n_ratios >= int(
                MIN_BAR_COVERAGE_RATIO * n_active
            ):
                return cov, n_present, n_ratios
            rem = deadline - time.monotonic()
            if rem <= 0:
                return cov, n_present, n_ratios
            await asyncio.sleep(min(poll_interval_sec, rem))

    def _rebuild_frozen_position(
        self,
        pick_row: Mapping[str, Any],
    ) -> ActivePosition | None:
        """Rebuild frozen 577-bar base ending at ``entry_bar`` (Ruling #3)."""
        pid = int(pick_row["id"])
        cached = self._active_positions.get(pid)
        sym = str(pick_row["symbol"])
        entry_ep = _to_epoch(pick_row["entry_bar"])
        dec_ep = _to_epoch(pick_row["decision_bar"])
        entry_px = float(pick_row["entry_price"])
        if entry_ep is None or dec_ep is None:
            return None
        cidx = self.store.sym_to_idx.get(sym)
        if cidx is None:
            return None
        entry_bidx = self.store.time_to_idx(entry_ep)
        dec_bidx = self.store.time_to_idx(dec_ep)
        if (
            cached is not None
            and cached.coin_idx == cidx
            and cached.entry_fill_bar == entry_bidx
        ):
            return cached

        win, _ = extract_window_577_checked(
            self.store,
            cidx,
            entry_bidx,
            decision_time=entry_ep + DECISION_DELAY_SEC,
        )
        if win is None:
            return None
        pos = ActivePosition(
            pick_id=pid,
            coin_idx=cidx,
            symbol=sym,
            decision_bar=dec_bidx,
            entry_fill_bar=entry_bidx,
            entry_price=entry_px,
            entry_version=str(pick_row.get("library_version") or ""),
            base_48h=win,
            base_w7=preweight_g7(win.features),
        )
        self._active_positions[pid] = pos
        return pos

    async def run_scan(
        self,
        db: Any,
        bar_epoch: int,
        *,
        now: datetime | None = None,
        skip_wait: bool = False,
        refresh_store: bool = True,
        active_symbols_override: Sequence[str] | None = None,
        collection_modes_override: Sequence[Mapping[str, Any]] | None = None,
    ) -> ScanSummary:
        """Execute ONE exact live 5-minute scan and persist atomically."""
        t0 = time.perf_counter()
        bar_epoch = floor_5m_epoch(bar_epoch)
        bar_dt = datetime.fromtimestamp(bar_epoch, tz=UTC)
        decision_time = bar_epoch + DECISION_DELAY_SEC
        decided_at = (now or datetime.now(tz=UTC)).astimezone(UTC)
        lib_ver = self.snapshot.version_bj if self.snapshot is not None else None

        # 1. Determine active symbols & collection modes from DB
        if active_symbols_override is not None:
            active_symbols = sorted(str(s) for s in active_symbols_override)
        else:
            async with db.transaction(readonly=True):
                await db.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                rows = await db.fetch(FETCH_ACTIVE_SYMBOLS_SQL)
            active_symbols = [str(r["symbol"]) for r in rows]

        if collection_modes_override is not None:
            cm_rows = list(collection_modes_override)
        else:
            async with db.transaction(readonly=True):
                await db.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                cm_rows = list(await db.fetch(FETCH_COLLECTION_MODES_SQL, bar_dt))

        # Exclude BTC/ETH and collection_modes from coverage denominator & scan
        skipped: list[dict[str, str]] = []
        eligible_symbols: list[str] = []
        for sym in active_symbols:
            if sym in EXCLUDED_SYMBOLS:
                skipped.append({"symbol": sym, "reason": "excluded_major"})
                continue
            cm = mode_at(cm_rows, sym, bar_dt)
            if cm in ("candles_only", "reference"):
                skipped.append({"symbol": sym, "reason": f"collection_mode_{cm}"})
                continue
            eligible_symbols.append(sym)

        # 2. Detect downtime missed bars
        missed_bars: list[int] = []
        async with db.transaction(readonly=True):
            await db.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            last_bar_dt = await db.fetchval(FETCH_LATEST_SCAN_BAR_SQL)
        last_bar_ep = _to_epoch(last_bar_dt)
        if last_bar_ep is not None and bar_epoch - last_bar_ep > BAR_SEC:
            cur = last_bar_ep + BAR_SEC
            while cur < bar_epoch:
                missed_bars.append(cur)
                cur += BAR_SEC

        # 3. Wait for 5m ratios pass & check >= 90% coverage
        if not skip_wait and eligible_symbols:
            cov, n_present, _ = await self.wait_for_bar_ready(
                db, bar_epoch, eligible_symbols
            )
        else:
            # Refresh store first and compute coverage from store/DB
            cov = 1.0
            n_present = len(eligible_symbols)

        # 4. Refresh store (append newest + re-read last 2h + invalidate revised old)
        if refresh_store:
            upd = await self.store.refresh_before_scan(db, bar_epoch)
            if upd.revised_old_bars:
                dropped = self.tcache.invalidate_bars(upd.revised_old_bars)
                log.info(
                    "library_match_invalidated_revised_cache",
                    revised_bars=len(upd.revised_old_bars),
                    cache_entries_dropped=dropped,
                )
            if upd.new_symbols or upd.dirty_disk:
                self.store.save()
                self.store.reload_mmap()
                # Remap snapshot coin indices if new symbols were added
                if upd.new_symbols and self.snapshot is not None:
                    self.pool.close()
                    if self.snapshot.snapshot_dir is not None:
                        self.snapshot = LibrarySnapshot.load_mmap(
                            self.snapshot.snapshot_dir,
                            self.store.sym_to_idx,
                            self.store.t0_epoch,
                        )

        bar_idx = self.store.time_to_idx(bar_epoch)
        if skip_wait and eligible_symbols:
            n_present = sum(
                1
                for s in eligible_symbols
                if s in self.store.sym_to_idx
                and 0 <= bar_idx < self.store.n_bars
                and self.store.arrays["bar_present"][self.store.sym_to_idx[s], bar_idx]
                == 1
            )
            cov = n_present / float(len(eligible_symbols))

        # 5. Late scan gate (< 90% present): record 'late', no picks, no buy-back flip
        if eligible_symbols and cov < MIN_BAR_COVERAGE_RATIO:
            err_msg = (
                f"5m coverage {n_present}/{len(eligible_symbols)} "
                f"({cov * 100:.1f}%) < 90%"
            )
            dur_ms = int((time.perf_counter() - t0) * 1000)
            async with db.transaction():
                for mb in missed_bars:
                    await db.execute(
                        INSERT_MISSED_SCAN_SQL,
                        datetime.fromtimestamp(mb, tz=UTC),
                        decided_at,
                        lib_ver,
                        self.code_commit,
                        "downtime_missed_bar",
                    )
                await db.execute(
                    UPSERT_SCAN_SQL,
                    bar_dt,
                    decided_at,
                    lib_ver,
                    self.code_commit,
                    0,
                    _json_dumps(skipped),
                    0,
                    "[]",
                    dur_ms,
                    "late",
                    err_msg,
                )
            rss = current_rss_mb()
            write_heartbeat(
                self.heartbeat_path,
                bar_epoch=bar_epoch,
                decided_at=decided_at,
                status="late",
                library_version=lib_ver,
            )
            log.warning(
                "library_match_scan",
                bar_time=bar_dt.isoformat(),
                status="late",
                coins=0,
                qualified=0,
                duration_ms=dur_ms,
                rss_mb=rss,
                library_version=lib_ver,
                error=err_msg,
            )
            return ScanSummary(
                bar_epoch=bar_epoch,
                status="late",
                coins_scanned=0,
                qualified=0,
                skipped_count=len(skipped),
                duration_ms=dur_ms,
                rss_mb=rss,
                library_version=lib_ver,
                missed_bars_recorded=len(missed_bars),
                error=err_msg,
            )

        if self.snapshot is None:
            err_msg = "no_library_snapshot_available"
            dur_ms = int((time.perf_counter() - t0) * 1000)
            async with db.transaction():
                await db.execute(
                    UPSERT_SCAN_SQL,
                    bar_dt,
                    decided_at,
                    None,
                    self.code_commit,
                    0,
                    _json_dumps(skipped),
                    0,
                    "[]",
                    dur_ms,
                    "failed",
                    err_msg,
                )
            rss = current_rss_mb()
            write_heartbeat(
                self.heartbeat_path,
                bar_epoch=bar_epoch,
                decided_at=decided_at,
                status="failed",
                library_version=None,
            )
            return ScanSummary(
                bar_epoch=bar_epoch,
                status="failed",
                coins_scanned=0,
                qualified=0,
                skipped_count=len(skipped),
                duration_ms=dur_ms,
                rss_mb=rss,
                library_version=None,
                missed_bars_recorded=len(missed_bars),
                error=err_msg,
            )

        # 6. Load open picks & persisted buy-back state from DB
        async with db.transaction(readonly=True):
            await db.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            open_rows = list(await db.fetch(FETCH_OPEN_PICKS_SQL))
            sym_state_rows = list(await db.fetch(FETCH_SYMBOL_STATE_SQL))

        buyback_state: dict[str, SymbolBuybackState] = {}
        for r in sym_state_rows:
            buyback_state[str(r["symbol"])] = SymbolBuybackState(
                last_exit_bar_epoch=_to_epoch(r["last_exit_bar"]),
                seen_not_buy_since_exit=bool(r["seen_not_buy_since_exit"]),
            )
        dirty_buyback_syms: set[str] = set()

        # Prepare DB mutations to commit in ONE transaction
        entry_fills: list[tuple[int, float]] = []
        pending_missed_updates: list[tuple[int, int]] = []
        dropped_pending: list[tuple[int, int, str]] = []
        exit_fills: list[tuple[int, float | None, str]] = []
        hold_checks: list[dict[str, Any]] = []
        exit_signals: list[dict[str, Any]] = []

        active_syms_now: set[str] = set()
        holding_to_check: list[dict[str, Any]] = []

        for r in open_rows:
            pid = int(r["id"])
            sym = str(r["symbol"])
            st = str(r["state"])
            cidx = self.store.sym_to_idx.get(sym)
            has_bar = (
                cidx is not None
                and 0 <= bar_idx < self.store.n_bars
                and self.store.arrays["bar_present"][cidx, bar_idx] == 1
            )
            close_px = (
                float(self.store.arrays["close"][cidx, bar_idx]) if has_bar else None
            )

            # A) Pending exit fill (state='left', exit_signal_bar set, exit_bar NULL)
            if st == "left":
                sig_ep = _to_epoch(r["exit_signal_bar"])
                if sig_ep is not None and bar_epoch > sig_ep:
                    bars_waited = (bar_epoch - sig_ep) // BAR_SEC
                    if has_bar and close_px is not None:
                        exit_fills.append((pid, close_px, sym))
                        s_st = buyback_state.setdefault(sym, SymbolBuybackState())
                        s_st.record_exit(bar_epoch)
                        dirty_buyback_syms.add(sym)
                        self._active_positions.pop(pid, None)
                    elif bars_waited >= PENDING_EXIT_MAX_MISSED_BARS:
                        exit_fills.append((pid, None, sym))
                        s_st = buyback_state.setdefault(sym, SymbolBuybackState())
                        s_st.record_exit(bar_epoch)
                        dirty_buyback_syms.add(sym)
                        self._active_positions.pop(pid, None)
                continue

            # B) Pending entry fill (Ruling #3 & #5)
            if st == "pending":
                dec_ep = _to_epoch(r["decision_bar"])
                if dec_ep is not None and bar_epoch > dec_ep:
                    if has_bar and close_px is not None:
                        entry_fills.append((pid, close_px))
                        active_syms_now.add(sym)
                        # Frozen base anchored at ENTRY bar (t+1); checks start after!
                        self._rebuild_frozen_position(
                            {
                                **dict(r),
                                "entry_bar": bar_dt,
                                "entry_price": close_px,
                            }
                        )
                    else:
                        missed_n = int(r["pending_missed_bars"] or 0) + 1
                        if missed_n >= PENDING_ENTRY_MAX_MISSED_BARS:
                            dropped_pending.append((pid, missed_n, sym))
                        else:
                            pending_missed_updates.append((pid, missed_n))
                            active_syms_now.add(sym)
                else:
                    active_syms_now.add(sym)
                continue

            # C) Holding position: check on every bar AFTER entry_bar (Ruling #3)
            if st == "holding":
                entry_ep = _to_epoch(r["entry_bar"])
                active_syms_now.add(sym)
                if entry_ep is not None and bar_epoch > entry_ep:
                    holding_to_check.append(dict(r))

        # 7. Run Section 6 checks for all holding picks
        for r in holding_to_check:
            pid = int(r["id"])
            sym = str(r["symbol"])
            pos = self._rebuild_frozen_position(r)
            if pos is None:
                continue
            cidx = pos.coin_idx
            has_bar = (
                0 <= bar_idx < self.store.n_bars
                and self.store.arrays["bar_present"][cidx, bar_idx] == 1
            )
            cur_px = (
                float(self.store.arrays["close"][cidx, bar_idx]) if has_bar else None
            )
            exit_ev, action, matches = evaluate_open_position(
                self.store,
                self.snapshot,
                self.tcache,
                pos,
                bar_idx,
                decision_time,
            )
            counts_p = build_counts_payload(matches)
            neigh_p = build_neighbours_payload(
                matches, store=self.store, snapshot=self.snapshot
            )
            path_p = build_path_payload(
                self.store,
                self.snapshot,
                cidx,
                bar_idx,
                matches[0] if matches else None,
                entry_bar=pos.entry_fill_bar,
            )
            if exit_ev is not None:
                db_reason = map_exit_reason_to_db(exit_ev.reason)
                exit_signals.append(
                    {
                        "pick_id": pid,
                        "symbol": sym,
                        "price": cur_px,
                        "counts": counts_p,
                        "neighbours": neigh_p,
                        "path": path_p,
                        "action": f"sell_{db_reason}",
                        "exit_reason": db_reason,
                    }
                )
                active_syms_now.discard(sym)
                # Record exit signal in buy-back state immediately (filled at t+1)
                s_st = buyback_state.setdefault(sym, SymbolBuybackState())
                s_st.record_exit(bar_epoch + BAR_SEC)
                dirty_buyback_syms.add(sym)
            else:
                hold_checks.append(
                    {
                        "pick_id": pid,
                        "symbol": sym,
                        "price": cur_px,
                        "counts": counts_p,
                        "neighbours": neigh_p,
                        "path": path_p,
                        "action": action,
                    }
                )

        # 8. Scan all non-active eligible coins for Section 5 buys
        scan_coin_ids: list[int] = []
        for sym in eligible_symbols:
            if sym in active_syms_now:
                continue
            cidx = self.store.sym_to_idx.get(sym)
            if cidx is None:
                skipped.append({"symbol": sym, "reason": "no_history"})
                continue
            scan_coin_ids.append(cidx)

        raw_buys, statuses, near_cands, _ = self.pool.scan_bar(
            self.store,
            self.snapshot,
            self.tcache,
            scan_coin_ids,
            bar_idx,
            decision_time,
        )

        # Record skipped reasons & update buy-back state (Ruling #4)
        for cidx, st in statuses.items():
            sym = self.store.symbols[cidx]
            if st in ("missing_bar", "no_history", "heavy_gaps", "unclear_no_thresh"):
                skipped.append({"symbol": sym, "reason": st})
            s_st = buyback_state.get(sym)
            if s_st is not None and s_st.observe_status(st):
                dirty_buyback_syms.add(sym)

        # Filter buys by buy-back cooldown & seen_not_buy_since_exit
        qualified_buys: list[BuySignalEvent] = []
        for ev in raw_buys:
            s_st = buyback_state.get(ev.symbol)
            if s_st is not None and not s_st.can_buy(bar_epoch):
                skipped.append({"symbol": ev.symbol, "reason": "buyback_cooldown"})
                continue
            qualified_buys.append(ev)

        # Near misses (up to 5) when no buys or for UI display
        near_misses: list[NearMissRecord] = []
        if not qualified_buys and near_cands:
            near_misses = compute_near_misses(
                self.store,
                self.snapshot,
                near_cands,
                bar_idx,
                decision_time,
                limit=5,
            )

        near_misses_json = [
            {
                "symbol": nm.symbol,
                "n_rise": nm.n_rise,
                "closeness": nm.closeness,
                "missing": nm.missing,
                "counts": nm.counts,
                "neighbours": nm.neighbours,
            }
            for nm in near_misses
        ]

        dur_ms = int((time.perf_counter() - t0) * 1000)

        # 9. Commit scan, picks, checks, near misses, and buy-back in ONE transaction
        async with db.transaction():
            for mb in missed_bars:
                await db.execute(
                    INSERT_MISSED_SCAN_SQL,
                    datetime.fromtimestamp(mb, tz=UTC),
                    decided_at,
                    lib_ver,
                    self.code_commit,
                    "downtime_missed_bar",
                )
            for pid, px in entry_fills:
                await db.execute(
                    UPDATE_PICK_ENTRY_FILL_SQL, pid, bar_dt, px, decided_at
                )
            for pid, missed_n in pending_missed_updates:
                await db.execute(
                    UPDATE_PICK_PENDING_MISSED_SQL, pid, missed_n, decided_at
                )
            for pid, missed_n, _ in dropped_pending:
                await db.execute(
                    UPDATE_PICK_DROPPED_ENTRY_SQL, pid, missed_n, bar_dt, decided_at
                )
            for pid, px, _ in exit_fills:
                await db.execute(
                    UPDATE_PICK_EXIT_FILL_SQL, pid, bar_dt, px, decided_at
                )
            for hc in hold_checks:
                await db.execute(
                    UPDATE_PICK_HOLD_CHECK_SQL,
                    hc["pick_id"],
                    bar_dt,
                    hc["price"],
                    _json_dumps(hc["counts"]),
                    _json_dumps(hc["path"]) if hc["path"] is not None else None,
                    decided_at,
                )
                await db.execute(
                    UPSERT_CHECK_SQL,
                    hc["pick_id"],
                    bar_dt,
                    _json_dumps(hc["counts"]),
                    hc["action"],
                    hc["price"],
                    _json_dumps(hc["neighbours"]),
                )
            for ex in exit_signals:
                await db.execute(
                    UPDATE_PICK_EXIT_SIGNAL_SQL,
                    ex["pick_id"],
                    bar_dt,
                    ex["price"],
                    _json_dumps(ex["counts"]),
                    _json_dumps(ex["path"]) if ex["path"] is not None else None,
                    ex["exit_reason"],
                    decided_at,
                )
                await db.execute(
                    UPSERT_CHECK_SQL,
                    ex["pick_id"],
                    bar_dt,
                    _json_dumps(ex["counts"]),
                    ex["action"],
                    ex["price"],
                    _json_dumps(ex["neighbours"]),
                )
            for ev in qualified_buys:
                neigh_p = build_neighbours_payload(
                    ev.matches, store=self.store, snapshot=self.snapshot
                )
                counts_p = build_counts_payload(ev.matches)
                path_p = build_path_payload(
                    self.store,
                    self.snapshot,
                    ev.coin_idx,
                    bar_idx,
                    ev.matches[0] if ev.matches else None,
                )
                await db.execute(
                    INSERT_PICK_SQL,
                    ev.symbol,
                    bar_dt,
                    decided_at,
                    lib_ver,
                    self.code_commit,
                    ev.median_dist,
                    ev.thresh,
                    round(ev.rank_score, 4),
                    ev.has_spot,
                    _json_dumps(ev.missing_groups),
                    _json_dumps(neigh_p),
                    _json_dumps(path_p) if path_p is not None else None,
                    _json_dumps(counts_p),
                )
            for sym in sorted(dirty_buyback_syms):
                s_st = buyback_state[sym]
                exit_dt = (
                    datetime.fromtimestamp(s_st.last_exit_bar_epoch, tz=UTC)
                    if s_st.last_exit_bar_epoch is not None
                    else None
                )
                await db.execute(
                    UPSERT_SYMBOL_STATE_SQL,
                    sym,
                    exit_dt,
                    s_st.seen_not_buy_since_exit,
                    decided_at,
                )
            await db.execute(
                UPSERT_SCAN_SQL,
                bar_dt,
                decided_at,
                lib_ver,
                self.code_commit,
                len(scan_coin_ids),
                _json_dumps(skipped),
                len(qualified_buys),
                _json_dumps(near_misses_json),
                dur_ms,
                "ok",
                None,
            )

        rss = current_rss_mb()
        write_heartbeat(
            self.heartbeat_path,
            bar_epoch=bar_epoch,
            decided_at=decided_at,
            status="ok",
            library_version=lib_ver,
        )
        log.info(
            "library_match_scan",
            bar_time=bar_dt.isoformat(),
            status="ok",
            coins=len(scan_coin_ids),
            qualified=len(qualified_buys),
            duration_ms=dur_ms,
            rss_mb=rss,
            library_version=lib_ver,
        )
        return ScanSummary(
            bar_epoch=bar_epoch,
            status="ok",
            coins_scanned=len(scan_coin_ids),
            qualified=len(qualified_buys),
            skipped_count=len(skipped),
            duration_ms=dur_ms,
            rss_mb=rss,
            library_version=lib_ver,
            missed_bars_recorded=len(missed_bars),
            buy_symbols=[e.symbol for e in qualified_buys],
            exit_symbols=[e["symbol"] for e in exit_signals],
            dropped_pending=[sym for _, _, sym in dropped_pending],
        )
