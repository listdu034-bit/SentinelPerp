"""Live picks service: 5-minute scan loop, DB persistence, buy-back & heartbeat.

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

import asyncpg
import structlog

from backend.library_match.constants import (
    BAR_SEC,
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
from backend.library_match.db import (
    acquire_service_lock as acquire_service_lock,
)
from backend.library_match.db import (
    db_transaction,
)
from backend.library_match.db import (
    release_service_lock as release_service_lock,
)
from backend.library_match.db import (
    verify_service_lock as verify_service_lock,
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
    mark_version_in_use,
    prune_old_library_versions,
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

DAILY_BUILD_MAX_ATTEMPTS = 3
DAILY_BUILD_RETRY_DELAY_SEC = 30 * 60  # 30 minutes between retries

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

FETCH_BAR_PRICE_COVERAGE_SQL = """
SELECT count(*) FILTER (WHERE close IS NOT NULL AND close > 0) AS n_present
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
    counts = coalesce($4::jsonb, counts),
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

        ``heavy_gaps``, ``missing_bar``, ``incomplete:*``, and ``'late'`` scans
        NEVER count as a non-buy state seen! Returns True if flag changed.
        """
        if self.last_exit_bar_epoch is None or self.seen_not_buy_since_exit:
            return False
        if status_str in (
            "buy",
            "missing_bar",
            "heavy_gaps",
            "late",
        ) or status_str.startswith("incomplete:"):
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
    """Measure process PSS (or VmRSS fallback) in MB."""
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


def _json_dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, allow_nan=False)


def _find_first_bar_in_window(
    store: MarketStore,
    coin_idx: int,
    after_bar: int,
    max_bar: int,
    max_wait_bars: int,
) -> tuple[int | None, float | None]:
    """Return ``(fill_bar_idx, close_px)`` for first existing bar in ``(after, +3]``."""
    hi = min(int(max_bar), int(after_bar) + int(max_wait_bars))
    for k in range(int(after_bar) + 1, hi + 1):
        if store.get_bar_present(coin_idx, k) == 1:
            px = store.get_close(coin_idx, k)
            if px == px and px > 0:
                return k, px
    return None, None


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
        database_url: str | None = None,
    ):
        self.store = store
        self.library_root = Path(library_root)
        self.heartbeat_path = Path(heartbeat_path)
        self.snapshot = snapshot
        env_commit = (os.getenv("GIT_COMMIT") or "").strip() or None
        self.code_commit = code_commit if code_commit is not None else env_commit
        self.database_url = database_url
        self.tcache = TransformCache(store)
        self.pool = ForkedScanPool(n_procs=n_procs)
        self._active_positions: dict[int, ActivePosition] = {}
        self._bg_build_proc: asyncio.subprocess.Process | None = None
        self._bg_build_version: str | None = None
        # Review 1 #10: at most 3 attempts per daily version, 30 min apart
        self._build_attempts: dict[str, int] = {}
        self._build_next_retry_at: dict[str, float] = {}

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
        self.pool.close()
        self.snapshot = new_snap
        mark_version_in_use(self.library_root, v_dir)
        prune_old_library_versions(
            self.library_root, keep_newest=2, in_use_dirs=(v_dir.name,)
        )
        log.info(
            "library_match_version_loaded",
            library_version=new_snap.version_bj,
            n_refs=len(new_snap.items),
            thresh_spot=new_snap.thresh_spot,
            thresh_nospot=new_snap.thresh_nospot,
        )
        return True

    def _record_build_failure(self, target_bj: str, now_ep: float, detail: str) -> None:
        attempts = self._build_attempts.get(target_bj, 0) + 1
        self._build_attempts[target_bj] = attempts
        if attempts < DAILY_BUILD_MAX_ATTEMPTS:
            self._build_next_retry_at[target_bj] = now_ep + DAILY_BUILD_RETRY_DELAY_SEC
            next_msg = f"retry_in_{DAILY_BUILD_RETRY_DELAY_SEC}s"
        else:
            self._build_next_retry_at[target_bj] = float("inf")
            next_msg = "waiting_next_day"
        log.error(
            "library_match_daily_build_failed",
            target_version=target_bj,
            attempt=attempts,
            max_attempts=DAILY_BUILD_MAX_ATTEMPTS,
            next_action=next_msg,
            error=detail,
            active_version=(
                self.snapshot.version_bj if self.snapshot is not None else None
            ),
        )

    async def maybe_trigger_or_collect_daily_build(
        self,
        *,
        decision_epoch: int,
        database_url: str,
        use_subprocess: bool = True,
        db: Any = None,
        now_epoch: float | None = None,
    ) -> bool:
        """Daily BJ 00:05 library build with 3-try / 30-minute backoff (Review 1 #10).

        Returns True if a new build was triggered or collected successfully.
        """
        now_ep = time.time() if now_epoch is None else float(now_epoch)
        target_bj, target_ep = version_for_decision_time(decision_epoch)

        # 1. Collect finished background build if any
        if (
            self._bg_build_proc is not None
            and self._bg_build_proc.returncode is not None
        ):
            rc = self._bg_build_proc.returncode
            built_v = self._bg_build_version or target_bj
            self._bg_build_proc = None
            self._bg_build_version = None
            if rc == 0:
                self._build_attempts.pop(built_v, None)
                self._build_next_retry_at.pop(built_v, None)
                self.load_latest_snapshot_from_disk()
                return True
            self._record_build_failure(built_v, now_ep, f"returncode={rc}")

        # 2. Already on target version or build currently running
        if self.snapshot is not None and self.snapshot.version_bj == target_bj:
            return False
        if self._bg_build_proc is not None:
            return False

        # 3. Already built on disk?
        found = read_current_version_dir(self.library_root)
        if found is not None and found[0] == target_bj:
            self.load_latest_snapshot_from_disk()
            return True

        # 4. Enforce max 3 tries, 30 minutes apart, then wait for next day
        attempts = self._build_attempts.get(target_bj, 0)
        if attempts >= DAILY_BUILD_MAX_ATTEMPTS:
            return False
        next_retry = self._build_next_retry_at.get(target_bj, 0.0)
        if now_ep < next_retry:
            return False

        # 5. Trigger build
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
                attempt=attempts + 1,
                pid=self._bg_build_proc.pid,
            )
            return True
        if db is not None:
            try:
                await build_daily_library_version(
                    db,
                    self.store,
                    library_root=self.library_root,
                    version_bj=target_bj,
                    version_epoch=target_ep,
                )
                self._build_attempts.pop(target_bj, None)
                self._build_next_retry_at.pop(target_bj, None)
                self.load_latest_snapshot_from_disk()
                return True
            except Exception as exc:
                self._record_build_failure(
                    target_bj, now_ep, f"{type(exc).__name__}: {exc}"
                )
        return False

    async def wait_for_bar_ready(
        self,
        db: Any,
        bar_epoch: int,
        eligible_symbols: Sequence[str],
        *,
        max_wait_sec: float = RATIOS_MAX_EXTRA_WAIT_SEC,
        poll_interval_sec: float = 3.0,
    ) -> tuple[float, int]:
        """Wait ONLY for price coverage >= 90% (Review 1 #7; never wait on ratios)."""
        if not eligible_symbols:
            return 0.0, 0
        bar_dt = datetime.fromtimestamp(bar_epoch, tz=UTC)
        deadline = time.monotonic() + max(0.0, float(max_wait_sec))
        n_active = len(eligible_symbols)
        cov = 0.0
        n_present = 0
        while True:
            async with db_transaction(db, readonly=True) as conn:
                await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                row = await conn.fetchrow(
                    FETCH_BAR_PRICE_COVERAGE_SQL, bar_dt, list(eligible_symbols)
                )
            n_present = int(row["n_present"] or 0) if row is not None else 0
            cov = n_present / float(n_active)
            if cov >= MIN_BAR_COVERAGE_RATIO:
                return cov, n_present
            rem = deadline - time.monotonic()
            if rem <= 0:
                return cov, n_present
            await asyncio.sleep(min(poll_interval_sec, rem))

    def _rebuild_frozen_position(
        self,
        pick_row: Mapping[str, Any],
        *,
        enforce_completeness: bool = True,
    ) -> ActivePosition | None:
        """Rebuild frozen 577-bar base ending at ``entry_bar`` (Ruling #3).

        Pending entry fills enforce the current completeness gate (dropping with
        ``entry_missing`` on failure). Already-holding picks rebuild with
        ``enforce_completeness=False`` so restarts, revised bars, or stricter
        rule versions never freeze checks on open positions.
        """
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
            enforce_completeness=enforce_completeness,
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

    async def _record_failed_scan(
        self,
        db: Any,
        *,
        bar_dt: datetime,
        decided_at: datetime,
        lib_ver: str | None,
        dur_ms: int,
        err_msg: str,
    ) -> None:
        """Persist status='failed' row even if main scan failed (Review 1 #9)."""
        short_err = err_msg[:240]
        try:
            async with db_transaction(db) as conn:
                await conn.execute(
                    UPSERT_SCAN_SQL,
                    bar_dt,
                    decided_at,
                    lib_ver,
                    self.code_commit,
                    0,
                    "[]",
                    0,
                    "[]",
                    dur_ms,
                    "failed",
                    short_err,
                )
            return
        except Exception:
            pass
        if self.database_url:
            try:
                conn = await asyncpg.connect(self.database_url)
                try:
                    await conn.execute(
                        UPSERT_SCAN_SQL,
                        bar_dt,
                        decided_at,
                        lib_ver,
                        self.code_commit,
                        0,
                        "[]",
                        0,
                        "[]",
                        dur_ms,
                        "failed",
                        short_err,
                    )
                finally:
                    await conn.close()
            except Exception:
                log.exception("library_match_record_failed_scan_error")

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
        """Execute ONE exact live 5-minute scan; record 'failed' on any error."""
        t0 = time.perf_counter()
        bar_epoch = floor_5m_epoch(bar_epoch)
        bar_dt = datetime.fromtimestamp(bar_epoch, tz=UTC)
        decided_at = (now or datetime.now(tz=UTC)).astimezone(UTC)
        lib_ver = self.snapshot.version_bj if self.snapshot is not None else None
        try:
            return await self._run_scan_inner(
                db,
                bar_epoch=bar_epoch,
                bar_dt=bar_dt,
                decided_at=decided_at,
                t0=t0,
                skip_wait=skip_wait,
                refresh_store=refresh_store,
                active_symbols_override=active_symbols_override,
                collection_modes_override=collection_modes_override,
            )
        except Exception as exc:
            dur_ms = int((time.perf_counter() - t0) * 1000)
            err_msg = f"{type(exc).__name__}: {str(exc)[:200]}"
            log.exception(
                "library_match_scan_failed",
                bar_time=bar_dt.isoformat(),
                error=err_msg,
            )
            await self._record_failed_scan(
                db,
                bar_dt=bar_dt,
                decided_at=decided_at,
                lib_ver=lib_ver,
                dur_ms=dur_ms,
                err_msg=err_msg,
            )
            return ScanSummary(
                bar_epoch=bar_epoch,
                status="failed",
                coins_scanned=0,
                qualified=0,
                skipped_count=0,
                duration_ms=dur_ms,
                rss_mb=current_rss_mb(),
                library_version=lib_ver,
                error=err_msg,
            )

    async def _run_scan_inner(
        self,
        db: Any,
        *,
        bar_epoch: int,
        bar_dt: datetime,
        decided_at: datetime,
        t0: float,
        skip_wait: bool,
        refresh_store: bool,
        active_symbols_override: Sequence[str] | None,
        collection_modes_override: Sequence[Mapping[str, Any]] | None,
    ) -> ScanSummary:
        decision_time = bar_epoch + DECISION_DELAY_SEC
        lib_ver = self.snapshot.version_bj if self.snapshot is not None else None

        # 1. Determine active symbols & collection modes from DB
        if active_symbols_override is not None:
            active_symbols = sorted(str(s) for s in active_symbols_override)
        else:
            async with db_transaction(db, readonly=True) as conn:
                await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                rows = await conn.fetch(FETCH_ACTIVE_SYMBOLS_SQL)
            active_symbols = [str(r["symbol"]) for r in rows]

        if collection_modes_override is not None:
            cm_rows = list(collection_modes_override)
        else:
            async with db_transaction(db, readonly=True) as conn:
                await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
                cm_rows = list(await conn.fetch(FETCH_COLLECTION_MODES_SQL, bar_dt))

        # Review 1 #13: exclude BTC/ETH & candles_only/reference (e.g. HYPE, ZEC,
        # BTC, ETH) BEFORE coverage denominator so they are skipped, not missing.
        skipped: list[dict[str, str]] = []
        eligible_symbols: list[str] = []
        for sym in active_symbols:
            cm = mode_at(cm_rows, sym, bar_dt)
            if cm in ("candles_only", "reference"):
                reason = (
                    f"excluded_major,collection_mode_{cm}"
                    if sym in EXCLUDED_SYMBOLS
                    else f"collection_mode_{cm}"
                )
                skipped.append({"symbol": sym, "reason": reason})
                continue
            if sym in EXCLUDED_SYMBOLS:
                skipped.append({"symbol": sym, "reason": "excluded_major"})
                continue
            eligible_symbols.append(sym)

        # 2. Detect downtime missed bars
        missed_bars: list[int] = []
        async with db_transaction(db, readonly=True) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            last_bar_dt = await conn.fetchval(FETCH_LATEST_SCAN_BAR_SQL)
        last_bar_ep = _to_epoch(last_bar_dt)
        if last_bar_ep is not None and bar_epoch - last_bar_ep > BAR_SEC:
            cur = last_bar_ep + BAR_SEC
            while cur < bar_epoch:
                missed_bars.append(cur)
                cur += BAR_SEC

        # 3. Wait ONLY for price coverage >= 90% (Review 1 #7)
        if not skip_wait and eligible_symbols:
            cov, n_present = await self.wait_for_bar_ready(
                db, bar_epoch, eligible_symbols
            )
        else:
            cov = 1.0
            n_present = len(eligible_symbols)

        # 4. Pick up any builder-updated day files + refresh ONLY the last 2 hours
        if refresh_store:
            changed_disk_days = self.store.sync_from_disk_if_changed()
            if changed_disk_days:
                self.tcache._post.clear()
                self.tcache.clear_windows()
            upd = await self.store.refresh_before_scan(db, bar_epoch)
            if (upd.new_symbols or changed_disk_days) and self.snapshot is not None:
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
                and self.store.get_bar_present(self.store.sym_to_idx[s], bar_idx) == 1
            )
            cov = n_present / float(len(eligible_symbols))

        # 5. Late scan gate (< 90% price coverage): status 'late', no picks, no flip
        if eligible_symbols and cov < MIN_BAR_COVERAGE_RATIO:
            err_msg = (
                f"5m price coverage {n_present}/{len(eligible_symbols)} "
                f"({cov * 100:.1f}%) < 90%"
            )
            dur_ms = int((time.perf_counter() - t0) * 1000)
            async with db_transaction(db) as conn:
                for mb in missed_bars:
                    await conn.execute(
                        INSERT_MISSED_SCAN_SQL,
                        datetime.fromtimestamp(mb, tz=UTC),
                        decided_at,
                        lib_ver,
                        self.code_commit,
                        "downtime_missed_bar",
                    )
                await conn.execute(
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
            raise RuntimeError("no_library_snapshot_available")

        # 6. Load open picks & persisted buy-back state from DB
        async with db_transaction(db, readonly=True) as conn:
            await conn.execute(DEFAULT_STATEMENT_TIMEOUT_SQL)
            open_rows = list(await conn.fetch(FETCH_OPEN_PICKS_SQL))
            sym_state_rows = list(await conn.fetch(FETCH_SYMBOL_STATE_SQL))

        buyback_state: dict[str, SymbolBuybackState] = {}
        for r in sym_state_rows:
            buyback_state[str(r["symbol"])] = SymbolBuybackState(
                last_exit_bar_epoch=_to_epoch(r["last_exit_bar"]),
                seen_not_buy_since_exit=bool(r["seen_not_buy_since_exit"]),
            )
        dirty_buyback_syms: set[str] = set()

        entry_fills: list[tuple[int, datetime, float]] = []
        pending_missed_updates: list[tuple[int, int]] = []
        dropped_pending: list[tuple[int, int, datetime, str]] = []
        exit_fills: list[tuple[int, datetime, float | None, str]] = []
        hold_checks: list[dict[str, Any]] = []
        exit_signals: list[dict[str, Any]] = []

        active_syms_now: set[str] = set()
        holding_to_check: list[dict[str, Any]] = []

        for r in open_rows:
            pid = int(r["id"])
            sym = str(r["symbol"])
            st = str(r["state"])
            cidx = self.store.sym_to_idx.get(sym)

            # A) Pending exit fill (Review 1 #8: first existing bar in (sig, sig+3])
            if st == "left":
                sig_ep = _to_epoch(r["exit_signal_bar"])
                if sig_ep is not None and bar_epoch > sig_ep:
                    sig_bar = self.store.time_to_idx(sig_ep)
                    fill_b, fill_px = (
                        _find_first_bar_in_window(
                            self.store,
                            cidx,
                            sig_bar,
                            bar_idx,
                            PENDING_EXIT_MAX_MISSED_BARS,
                        )
                        if cidx is not None
                        else (None, None)
                    )
                    if fill_b is not None and fill_px is not None:
                        fill_ep = self.store.idx_to_time(fill_b)
                        exit_fills.append(
                            (pid, datetime.fromtimestamp(fill_ep, tz=UTC), fill_px, sym)
                        )
                        s_st = buyback_state.setdefault(sym, SymbolBuybackState())
                        s_st.record_exit(fill_ep)
                        dirty_buyback_syms.add(sym)
                        self._active_positions.pop(pid, None)
                    elif bar_idx >= sig_bar + PENDING_EXIT_MAX_MISSED_BARS:
                        drop_ep = sig_ep + PENDING_EXIT_MAX_MISSED_BARS * BAR_SEC
                        exit_fills.append(
                            (pid, datetime.fromtimestamp(drop_ep, tz=UTC), None, sym)
                        )
                        s_st = buyback_state.setdefault(sym, SymbolBuybackState())
                        s_st.record_exit(drop_ep)
                        dirty_buyback_syms.add(sym)
                        self._active_positions.pop(pid, None)
                continue

            # B) Pending entry fill (Review 1 #8: first existing bar in (dec, dec+3],
            #    read from store even across downtime; if filled earlier than bar_idx,
            #    judge held pick on newest bar_idx ONLY!)
            if st == "pending":
                dec_ep = _to_epoch(r["decision_bar"])
                if dec_ep is not None and bar_epoch > dec_ep:
                    dec_bar = self.store.time_to_idx(dec_ep)
                    fill_b, fill_px = (
                        _find_first_bar_in_window(
                            self.store,
                            cidx,
                            dec_bar,
                            bar_idx,
                            PENDING_ENTRY_MAX_MISSED_BARS,
                        )
                        if cidx is not None
                        else (None, None)
                    )
                    if fill_b is not None and fill_px is not None:
                        fill_ep = self.store.idx_to_time(fill_b)
                        fill_dt = datetime.fromtimestamp(fill_ep, tz=UTC)
                        filled_row = {
                            **dict(r),
                            "entry_bar": fill_dt,
                            "entry_price": fill_px,
                        }
                        frozen_pos = self._rebuild_frozen_position(
                            filled_row, enforce_completeness=True
                        )
                        if frozen_pos is None:
                            missed_n = min(
                                PENDING_ENTRY_MAX_MISSED_BARS,
                                max(1, fill_b - dec_bar),
                            )
                            dropped_pending.append((pid, missed_n, fill_dt, sym))
                        else:
                            entry_fills.append((pid, fill_dt, fill_px))
                            active_syms_now.add(sym)
                            # If downtime passed after fill_b, judge on newest bar_idx
                            if bar_idx > fill_b:
                                holding_to_check.append(filled_row)
                    elif bar_idx >= dec_bar + PENDING_ENTRY_MAX_MISSED_BARS:
                        drop_ep = dec_ep + PENDING_ENTRY_MAX_MISSED_BARS * BAR_SEC
                        dropped_pending.append(
                            (
                                pid,
                                PENDING_ENTRY_MAX_MISSED_BARS,
                                datetime.fromtimestamp(drop_ep, tz=UTC),
                                sym,
                            )
                        )
                    else:
                        missed_n = min(
                            PENDING_ENTRY_MAX_MISSED_BARS, max(1, bar_idx - dec_bar)
                        )
                        pending_missed_updates.append((pid, missed_n))
                        active_syms_now.add(sym)
                else:
                    active_syms_now.add(sym)
                continue

            # C) Holding position: judge on newest bar_idx ONLY (after entry_bar)
            if st == "holding":
                entry_ep = _to_epoch(r["entry_bar"])
                active_syms_now.add(sym)
                if entry_ep is not None and bar_epoch > entry_ep:
                    holding_to_check.append(dict(r))

        # 7. Run Section 6 checks for all holding picks
        for r in holding_to_check:
            pid = int(r["id"])
            sym = str(r["symbol"])
            pos = self._rebuild_frozen_position(r, enforce_completeness=False)
            if pos is None:
                cidx_opt = self.store.sym_to_idx.get(sym)
                cur_px_opt = (
                    self.store.get_close(cidx_opt, bar_idx)
                    if (
                        cidx_opt is not None
                        and self.store.get_bar_present(cidx_opt, bar_idx) == 1
                    )
                    else None
                )
                action_err = "incomplete_post:base_rebuild_failed"
                log.error(
                    "library_match_holding_base_rebuild_failed",
                    pick_id=pid,
                    symbol=sym,
                    bar_idx=bar_idx,
                    entry_bar=str(r.get("entry_bar")),
                    action=action_err,
                )
                hold_checks.append(
                    {
                        "pick_id": pid,
                        "symbol": sym,
                        "price": cur_px_opt,
                        "counts": {},
                        "counts_for_pick": None,
                        "neighbours": [],
                        "path": None,
                        "action": action_err,
                    }
                )
                continue
            cidx = pos.coin_idx
            has_bar = self.store.get_bar_present(cidx, bar_idx) == 1
            cur_px = self.store.get_close(cidx, bar_idx) if has_bar else None
            exit_ev, action, matches = evaluate_open_position(
                self.store,
                self.snapshot,
                self.tcache,
                pos,
                bar_idx,
                decision_time,
            )
            is_incomplete_post = action.startswith("incomplete_post:")
            counts_p = {} if is_incomplete_post else build_counts_payload(matches)
            neigh_p = (
                []
                if is_incomplete_post
                else build_neighbours_payload(
                    matches, store=self.store, snapshot=self.snapshot
                )
            )
            path_p = (
                None
                if is_incomplete_post
                else build_path_payload(
                    self.store,
                    self.snapshot,
                    cidx,
                    bar_idx,
                    matches[0] if matches else None,
                    entry_bar=pos.entry_fill_bar,
                )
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
                        "counts_for_pick": None if is_incomplete_post else counts_p,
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

        for cidx, st in statuses.items():
            sym = self.store.symbols[cidx]
            if st in (
                "missing_bar",
                "no_history",
                "heavy_gaps",
                "unclear_no_thresh",
            ) or st.startswith("incomplete:"):
                skipped.append({"symbol": sym, "reason": st})
            s_st = buyback_state.get(sym)
            if s_st is not None and s_st.observe_status(st):
                dirty_buyback_syms.add(sym)

        qualified_buys: list[BuySignalEvent] = []
        for ev in raw_buys:
            s_st = buyback_state.get(ev.symbol)
            if s_st is not None and not s_st.can_buy(bar_epoch):
                skipped.append({"symbol": ev.symbol, "reason": "buyback_cooldown"})
                continue
            qualified_buys.append(ev)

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
        async with db_transaction(db) as conn:
            for mb in missed_bars:
                await conn.execute(
                    INSERT_MISSED_SCAN_SQL,
                    datetime.fromtimestamp(mb, tz=UTC),
                    decided_at,
                    lib_ver,
                    self.code_commit,
                    "downtime_missed_bar",
                )
            for pid, fill_dt, px in entry_fills:
                await conn.execute(
                    UPDATE_PICK_ENTRY_FILL_SQL, pid, fill_dt, px, decided_at
                )
            for pid, missed_n in pending_missed_updates:
                await conn.execute(
                    UPDATE_PICK_PENDING_MISSED_SQL, pid, missed_n, decided_at
                )
            for pid, missed_n, drop_dt, _ in dropped_pending:
                await conn.execute(
                    UPDATE_PICK_DROPPED_ENTRY_SQL, pid, missed_n, drop_dt, decided_at
                )
            for pid, fill_dt, px, _ in exit_fills:
                await conn.execute(
                    UPDATE_PICK_EXIT_FILL_SQL, pid, fill_dt, px, decided_at
                )
            for hc in hold_checks:
                pick_counts_json = (
                    _json_dumps(hc["counts_for_pick"])
                    if hc["counts_for_pick"] is not None
                    else None
                )
                await conn.execute(
                    UPDATE_PICK_HOLD_CHECK_SQL,
                    hc["pick_id"],
                    bar_dt,
                    hc["price"],
                    pick_counts_json,
                    _json_dumps(hc["path"]) if hc["path"] is not None else None,
                    decided_at,
                )
                await conn.execute(
                    UPSERT_CHECK_SQL,
                    hc["pick_id"],
                    bar_dt,
                    _json_dumps(hc["counts"]),
                    hc["action"],
                    hc["price"],
                    _json_dumps(hc["neighbours"]),
                )
            for ex in exit_signals:
                await conn.execute(
                    UPDATE_PICK_EXIT_SIGNAL_SQL,
                    ex["pick_id"],
                    bar_dt,
                    ex["price"],
                    _json_dumps(ex["counts"]),
                    _json_dumps(ex["path"]) if ex["path"] is not None else None,
                    ex["exit_reason"],
                    decided_at,
                )
                await conn.execute(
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
                await conn.execute(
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
                await conn.execute(
                    UPSERT_SYMBOL_STATE_SQL,
                    sym,
                    exit_dt,
                    s_st.seen_not_buy_since_exit,
                    decided_at,
                )
            await conn.execute(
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
            dropped_pending=[sym for _, _, _, sym in dropped_pending],
        )
