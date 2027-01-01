"""Service-level tests for LivePicksService: buy-back, pending entry, restarts, DB.

Covers:
  - Real buy-back loop through LivePicksService.run_scan (not a local copy):
    heavy_gaps, missing_bar, and 'late' scans NEVER flip seen_not_buy_since_exit.
  - Pending entry missing bar: stays pending up to 3 bars, fills on next available bar,
    or drops with exit_reason='entry_missing'.
  - Restart in the middle of a hold: reloads open pick & rebuilds frozen base ending
    at entry_bar (t+1), checks start bar after (t+2), idempotent on re-scan.
  - Late bar (<90% coverage) and downtime missed bars ('not_scanned').
  - Daily library version switch while holding & failed build keeps previous version.
  - BTC/ETH and collection_modes ('candles_only', 'reference') skipped with reasons.
  - Heartbeat file healthcheck (<=12m healthy, >12m unhealthy).
  - Double-start PostgreSQL advisory lock + full DB transaction integration test.
"""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import asyncpg
import numpy as np
import pytest

from backend.library_match.constants import (
    BAR_SEC,
    BN_PICKS_LOCK,
    CLS_CONTINUE_RISE,
    CLS_FAILED_PUMP,
    CLS_FALLING,
    CLS_NEAR_TOP,
    CLS_NORMAL,
    DECISION_DELAY_SEC,
    UTC,
)
from backend.library_match.library import LibrarySnapshot, read_current_version_dir
from backend.library_match.service import (
    LivePicksService,
    acquire_service_lock,
    check_heartbeat_file,
    release_service_lock,
)
from backend.library_match.store import MarketStore
from tests.test_library_match_engine import (
    _build_snapshot_from_windows,
    _make_synthetic_store,
)

ROOT = Path(__file__).resolve().parents[1]
MIGRATE_SQL = (ROOT / "scripts/migrate_live_picks.sql").read_text(encoding="utf-8")


class _InMemoryPicksDB:
    """Minimal asyncpg-compatible in-memory DB executing LivePicksService SQL."""

    def __init__(
        self,
        *,
        active_symbols: list[str],
        collection_modes: list[dict[str, Any]] | None = None,
    ) -> None:
        self.active_symbols = list(active_symbols)
        self.collection_modes = list(collection_modes or [])
        self.scans: dict[datetime, dict[str, Any]] = {}
        self.picks: dict[int, dict[str, Any]] = {}
        self.checks: dict[tuple[int, datetime], dict[str, Any]] = {}
        self.symbol_state: dict[str, dict[str, Any]] = {}
        self._next_pick_id = 1

    @asynccontextmanager
    async def transaction(self, readonly: bool = False):
        yield self

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if "FROM bn.live_pick_scans" in sql:
            return max(self.scans.keys()) if self.scans else None
        return None

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        return None

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        if "FROM public.bn_symbols" in sql:
            return [{"symbol": s} for s in self.active_symbols]
        if "FROM public.collection_modes" in sql:
            return list(self.collection_modes)
        if "FROM bn.live_picks" in sql:
            return [
                dict(p)
                for p in self.picks.values()
                if p["state"] in ("pending", "holding")
                or (
                    p["state"] == "left"
                    and p["exit_signal_bar"] is not None
                    and p["exit_bar"] is None
                )
            ]
        if "FROM bn.live_pick_symbol_state" in sql:
            return [dict(v) for v in self.symbol_state.values()]
        return []

    async def execute(self, sql: str, *args: Any) -> None:
        if "SET LOCAL" in sql:
            return
        if "INSERT INTO bn.live_pick_scans" in sql and "'not_scanned'" in sql:
            bar_t, dec_at, lv, cc, err = args
            if bar_t not in self.scans:
                self.scans[bar_t] = {
                    "bar_time": bar_t,
                    "decided_at": dec_at,
                    "library_version": lv,
                    "code_commit": cc,
                    "coins_scanned": 0,
                    "skipped": [],
                    "qualified": 0,
                    "near_misses": [],
                    "duration_ms": 0,
                    "status": "not_scanned",
                    "error": err,
                }
            return
        if "INSERT INTO bn.live_pick_scans" in sql:
            (
                bar_t,
                dec_at,
                lv,
                cc,
                coins,
                skipped,
                qual,
                near,
                dur,
                st,
                err,
            ) = args
            self.scans[bar_t] = {
                "bar_time": bar_t,
                "decided_at": dec_at,
                "library_version": lv,
                "code_commit": cc,
                "coins_scanned": coins,
                "skipped": json.loads(skipped),
                "qualified": qual,
                "near_misses": json.loads(near),
                "duration_ms": dur,
                "status": st,
                "error": err,
            }
            return
        if "INSERT INTO bn.live_picks" in sql:
            (
                sym,
                dec_bar,
                dec_at,
                lv,
                cc,
                med_d,
                th,
                cl,
                hs,
                miss,
                neigh,
                path,
                cnt,
            ) = args
            for p in self.picks.values():
                if p["symbol"] == sym and p["decision_bar"] == dec_bar:
                    return
            pid = self._next_pick_id
            self._next_pick_id += 1
            self.picks[pid] = {
                "id": pid,
                "symbol": sym,
                "decision_bar": dec_bar,
                "decided_at": dec_at,
                "entry_bar": None,
                "entry_price": None,
                "library_version": lv,
                "code_commit": cc,
                "median_distance": med_d,
                "threshold": th,
                "closeness": cl,
                "has_spot": hs,
                "missing": json.loads(miss),
                "neighbours": json.loads(neigh),
                "path": json.loads(path) if path is not None else None,
                "state": "pending",
                "counts": json.loads(cnt),
                "last_checked_bar": None,
                "last_price": None,
                "pending_missed_bars": 0,
                "exit_signal_bar": None,
                "exit_bar": None,
                "exit_price": None,
                "exit_reason": None,
            }
            return
        if "SET entry_bar = $2" in sql:
            pid, bar_dt, px, upd = args
            p = self.picks[pid]
            p["entry_bar"] = bar_dt
            p["entry_price"] = px
            p["state"] = "holding"
            p["pending_missed_bars"] = 0
            p["last_price"] = px
            return
        if "SET pending_missed_bars = $2," in sql and "entry_missing" not in sql:
            pid, missed_n, _ = args
            self.picks[pid]["pending_missed_bars"] = missed_n
            return
        if "exit_reason = 'entry_missing'" in sql:
            pid, missed_n, bar_dt, _ = args
            p = self.picks[pid]
            p["state"] = "left"
            p["pending_missed_bars"] = missed_n
            p["exit_bar"] = bar_dt
            p["exit_price"] = None
            p["exit_reason"] = "entry_missing"
            return
        if "SET exit_bar = $2," in sql:
            pid, bar_dt, px, _ = args
            p = self.picks[pid]
            p["exit_bar"] = bar_dt
            p["exit_price"] = px
            if px is not None:
                p["last_price"] = px
            return
        if "SET state = 'left'," in sql and "exit_signal_bar = $2" in sql:
            pid, bar_dt, px, cnt, path, reason, _ = args
            p = self.picks[pid]
            p["state"] = "left"
            p["last_checked_bar"] = bar_dt
            p["last_price"] = px
            p["counts"] = json.loads(cnt)
            if path is not None:
                p["path"] = json.loads(path)
            p["exit_signal_bar"] = bar_dt
            p["exit_reason"] = reason
            return
        if "SET last_checked_bar = $2," in sql:
            pid, bar_dt, px, cnt, path, _ = args
            p = self.picks[pid]
            p["last_checked_bar"] = bar_dt
            p["last_price"] = px
            p["counts"] = json.loads(cnt)
            if path is not None:
                p["path"] = json.loads(path)
            return
        if "INSERT INTO bn.live_pick_checks" in sql:
            pid, bar_dt, cnt, act, px, neigh = args
            self.checks[(pid, bar_dt)] = {
                "pick_id": pid,
                "bar_time": bar_dt,
                "counts": json.loads(cnt),
                "action": act,
                "price": px,
                "neighbours": json.loads(neigh),
            }
            return
        if "INSERT INTO bn.live_pick_symbol_state" in sql:
            sym, exit_dt, seen, upd = args
            self.symbol_state[sym] = {
                "symbol": sym,
                "last_exit_bar": exit_dt,
                "seen_not_buy_since_exit": seen,
                "updated_at": upd,
            }
            return


def _plant_buy_fixture(
    tmp_path: Path,
    *,
    n_coins: int = 16,
    n_bars: int = 750,
    ref_bar: int = 600,
) -> tuple[MarketStore, LibrarySnapshot]:
    """Create store + snapshot where coin 0 buys reliably around ref_bar..n_bars."""
    store = _make_synthetic_store(tmp_path, n_coins=n_coins, n_bars=n_bars, seed=7)
    a = store.arrays
    # Make coin 0 flat-smooth and copy its curve onto coins 1..7 so coin 0 buys
    for c in range(1, 8):
        scale = np.float32(1.0 + 0.002 * c)
        for field in (
            "open",
            "high",
            "low",
            "close",
            "oi",
            "volume_usd",
            "trade_count",
            "avg_trade_size_usd",
            "delta_usd",
            "spot_volume_usd",
            "spot_trades",
            "spot_delta_usd",
        ):
            a[field][c] = a[field][0] * scale
        for field in (
            "funding_rate",
            "funding_interval_hours",
            "basis_avg",
            "basis_last",
            "basis_min",
            "basis_max",
            "account_ls_ratio",
            "top_account_ls_ratio",
            "top_position_ls_ratio",
            "spot_share",
            "spot_premium",
        ):
            a[field][c] = a[field][0]
        a["spot_valid"][c] = 1

    entries: list[tuple[int, int, int, int | None, int | None, int | None]] = []
    ep_ref = store.idx_to_time(ref_bar)
    for c in range(1, 8):
        entries.append(
            (
                CLS_CONTINUE_RISE,
                c,
                ref_bar,
                ep_ref + 40 * BAR_SEC,
                ep_ref + 50 * BAR_SEC,
                ep_ref + 60 * BAR_SEC,
            )
        )
    for c in range(8, 16):
        cls_v = [CLS_NEAR_TOP, CLS_FALLING, CLS_FAILED_PUMP, CLS_NORMAL][c % 4]
        pe = (ep_ref + 60 * BAR_SEC) if cls_v == CLS_FAILED_PUMP else None
        entries.append((cls_v, c, ref_bar, None, None, pe))

    snap = _build_snapshot_from_windows(
        store,
        entries,
        thresh_spot=0.6,
        thresh_nospot=0.6,
        version_bj="2026-12-31",
        version_epoch=store.idx_to_time(n_bars - 1) + DECISION_DELAY_SEC,
    )
    return store, snap


async def test_real_buyback_loop_ignores_heavy_gaps_missing_and_late(
    tmp_path: Path,
) -> None:
    """REAUDIT §3 #2 + Ruling #4: real service buy-back loop & persistence."""
    store, snap = _plant_buy_fixture(tmp_path, n_bars=750, ref_bar=600)
    sym0 = store.symbols[0]
    db = _InMemoryPicksDB(active_symbols=[sym0, *store.symbols[8:16]])
    svc = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
        n_procs=1,
    )

    # Seed symbol 0 as having exited at bar 600 with seen_not_buy_since_exit=False
    exit_bar = 600
    db.symbol_state[sym0] = {
        "symbol": sym0,
        "last_exit_bar": datetime.fromtimestamp(store.idx_to_time(exit_bar), tz=UTC),
        "seen_not_buy_since_exit": False,
        "updated_at": datetime.now(tz=UTC),
    }

    # 1) Missing bar on sym0 at bar 610 -> MUST NOT flip seen_not_buy_since_exit
    store.arrays["bar_present"][0, 610] = 0
    await svc.run_scan(db, store.idx_to_time(610), skip_wait=True, refresh_store=False)
    assert db.symbol_state[sym0]["seen_not_buy_since_exit"] is False
    store.arrays["bar_present"][0, 610] = 1

    # 2) Heavy gaps (>57 missing bars) on sym0 at bar 620 -> MUST NOT flip flag
    saved_bp = store.arrays["bar_present"][0, 400:465].copy()
    store.arrays["bar_present"][0, 400:465] = 0
    await svc.run_scan(db, store.idx_to_time(620), skip_wait=True, refresh_store=False)
    assert db.symbol_state[sym0]["seen_not_buy_since_exit"] is False
    store.arrays["bar_present"][0, 400:465] = saved_bp

    # 3) Late scan (<90% active coins present) at bar 630 -> MUST NOT flip flag
    store.arrays["bar_present"][:, 630] = 0
    res_late = await svc.run_scan(
        db, store.idx_to_time(630), skip_wait=True, refresh_store=False
    )
    assert res_late.status == "late"
    assert db.symbol_state[sym0]["seen_not_buy_since_exit"] is False
    store.arrays["bar_present"][:, 630] = 1

    # 4) Even after 8h (>=96 bars, bar 700), sym0 STILL cannot re-buy because
    # seen_not_buy_since_exit is still False!
    # Copy bar 600's buyable window shape onto bar 700
    for field in store.arrays:
        if field not in ("bar_present", "spot_valid"):
            store.arrays[field][0, 700 - 576 : 701] = store.arrays[field][
                0, 600 - 576 : 601
            ]
    res_blocked = await svc.run_scan(
        db, store.idx_to_time(700), skip_wait=True, refresh_store=False
    )
    assert sym0 not in res_blocked.buy_symbols
    assert db.symbol_state[sym0]["seen_not_buy_since_exit"] is False

    # 5) Now give sym0 a genuine non-buy bar (bar 705, spike price far from refs) ->
    # flips seen_not_buy_since_exit = True!
    saved_c = store.arrays["close"][0, 705 - 50 : 706].copy()
    store.arrays["close"][0, 705 - 50 : 706] *= np.float32(5.0)
    await svc.run_scan(db, store.idx_to_time(705), skip_wait=True, refresh_store=False)
    assert db.symbol_state[sym0]["seen_not_buy_since_exit"] is True
    store.arrays["close"][0, 705 - 50 : 706] = saved_c

    # 6) Now at bar 706 (> 8h since exit AND seen_not_buy_since_exit=True), sym0 buys!
    for field in store.arrays:
        if field not in ("bar_present", "spot_valid"):
            store.arrays[field][0, 706 - 576 : 707] = store.arrays[field][
                0, 600 - 576 : 601
            ]
    res_ok = await svc.run_scan(
        db, store.idx_to_time(706), skip_wait=True, refresh_store=False
    )
    assert sym0 in res_ok.buy_symbols


async def test_pending_entry_missing_bar_wait_and_drop_after_3(tmp_path: Path) -> None:
    """Ruling #5: pending entry waits up to 3 missing bars, then drops."""
    store, snap = _plant_buy_fixture(tmp_path, n_coins=22, n_bars=640, ref_bar=600)
    sym0 = store.symbols[0]
    sym1 = store.symbols[1]
    db = _InMemoryPicksDB(active_symbols=[sym0, sym1, *store.symbols[8:16]])
    svc = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
        n_procs=1,
    )

    # Seed two pending picks decided at bar 600:
    # - sym0 misses 1 bar (601), fills on bar 602!
    # - sym1 misses 3 consecutive bars (601, 602, 603) -> dropped with entry_missing!
    dec_dt = datetime.fromtimestamp(store.idx_to_time(600), tz=UTC)
    db.picks[1] = {
        "id": 1,
        "symbol": sym0,
        "decision_bar": dec_dt,
        "entry_bar": None,
        "entry_price": None,
        "library_version": snap.version_bj,
        "state": "pending",
        "pending_missed_bars": 0,
        "exit_signal_bar": None,
        "exit_bar": None,
        "exit_reason": None,
    }
    db.picks[2] = {
        "id": 2,
        "symbol": sym1,
        "decision_bar": dec_dt,
        "entry_bar": None,
        "entry_price": None,
        "library_version": snap.version_bj,
        "state": "pending",
        "pending_missed_bars": 0,
        "exit_signal_bar": None,
        "exit_bar": None,
        "exit_reason": None,
    }
    db._next_pick_id = 10

    store.arrays["bar_present"][0, 601] = 0
    store.arrays["bar_present"][1, 601:604] = 0
    # Keep coverage >= 90% (20/22 = 90.9%) with 2 missing pending coins
    db.active_symbols = list(store.symbols[0:22])

    await svc.run_scan(db, store.idx_to_time(601), skip_wait=True, refresh_store=False)
    assert db.picks[1]["state"] == "pending" and db.picks[1]["pending_missed_bars"] == 1
    assert db.picks[2]["state"] == "pending" and db.picks[2]["pending_missed_bars"] == 1

    await svc.run_scan(db, store.idx_to_time(602), skip_wait=True, refresh_store=False)
    assert db.picks[1]["state"] == "holding"
    assert db.picks[1]["entry_bar"] == datetime.fromtimestamp(
        store.idx_to_time(602), tz=UTC
    )
    assert db.picks[1]["entry_price"] == pytest.approx(
        float(store.arrays["close"][0, 602])
    )
    assert db.picks[2]["state"] == "pending" and db.picks[2]["pending_missed_bars"] == 2

    res3 = await svc.run_scan(
        db, store.idx_to_time(603), skip_wait=True, refresh_store=False
    )
    assert db.picks[2]["state"] == "left"
    assert db.picks[2]["exit_reason"] == "entry_missing"
    assert db.picks[2]["exit_price"] is None
    assert sym1 in res3.dropped_pending


async def test_restart_mid_hold_downtime_and_daily_version_switch(
    tmp_path: Path,
) -> None:
    """Restart rebuilds frozen base from entry_bar; downtime records not_scanned;
    daily version switch mid-hold & failed build keep service healthy."""
    store, snap_v1 = _plant_buy_fixture(tmp_path, n_bars=650, ref_bar=600)
    lib_root = tmp_path / "lib"
    snap_v1.save_immutable(lib_root)
    sym0 = store.symbols[0]
    db = _InMemoryPicksDB(
        active_symbols=["BTC-USDT-SWAP", "ETH-USDT-SWAP", sym0, *store.symbols[8:16]],
        collection_modes=[
            {
                "symbol": store.symbols[8],
                "mode": "candles_only",
                "valid_from": datetime.fromtimestamp(store.idx_to_time(0), tz=UTC),
                "valid_to": None,
            }
        ],
    )

    svc1 = LivePicksService(
        store=store,
        library_root=lib_root,
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap_v1,
        n_procs=1,
    )
    # 1) Bar 600: sym0 buys (BTC/ETH & candles_only skipped)
    r600 = await svc1.run_scan(
        db, store.idx_to_time(600), skip_wait=True, refresh_store=False
    )
    assert sym0 in r600.buy_symbols
    scan_600 = db.scans[datetime.fromtimestamp(store.idx_to_time(600), tz=UTC)]
    skipped_map = {x["symbol"]: x["reason"] for x in scan_600["skipped"]}
    assert skipped_map["BTC-USDT-SWAP"] == "excluded_major"
    assert skipped_map["ETH-USDT-SWAP"] == "excluded_major"
    assert skipped_map[store.symbols[8]] == "collection_mode_candles_only"

    # 2) Bar 601: sym0 fills entry at 601 (t+1), NO check yet (checks start bar after!)
    await svc1.run_scan(db, store.idx_to_time(601), skip_wait=True, refresh_store=False)
    pick_id = next(iter(db.picks.keys()))
    assert db.picks[pick_id]["state"] == "holding"
    assert len(db.checks) == 0

    # 3) Simulate process restart (brand-new LivePicksService with empty cache) +
    #    3 missed bars of downtime (602, 603, 604) -> jump straight to 605!
    svc1.close()
    svc2 = LivePicksService(
        store=store,
        library_root=lib_root,
        heartbeat_path=tmp_path / "hb.json",
        n_procs=1,
    )
    assert svc2.load_latest_snapshot_from_disk() is True
    r605 = await svc2.run_scan(
        db, store.idx_to_time(605), skip_wait=True, refresh_store=False
    )
    assert r605.missed_bars_recorded == 3
    for mb in (602, 603, 604):
        assert (
            db.scans[datetime.fromtimestamp(store.idx_to_time(mb), tz=UTC)]["status"]
            == "not_scanned"
        )
    # Frozen base was rebuilt from store at entry_bar=601 and checked at 605!
    assert pick_id in svc2._active_positions
    assert svc2._active_positions[pick_id].entry_fill_bar == 601
    dt_605 = datetime.fromtimestamp(store.idx_to_time(605), tz=UTC)
    assert (pick_id, dt_605) in db.checks

    # 4) Daily version switch to 2027-01-01 while holding!
    snap_v2 = LibrarySnapshot(
        **{**snap_v1.__dict__, "version_bj": "2027-01-01", "snapshot_dir": None}
    )
    snap_v2.save_immutable(lib_root)
    assert svc2.load_latest_snapshot_from_disk() is True
    assert svc2.snapshot is not None and svc2.snapshot.version_bj == "2027-01-01"
    await svc2.run_scan(db, store.idx_to_time(606), skip_wait=True, refresh_store=False)
    dt_606 = datetime.fromtimestamp(store.idx_to_time(606), tz=UTC)
    assert (pick_id, dt_606) in db.checks

    # 5) Failed daily build keeps previous version (2027-01-01) untouched
    class _FailingDB:
        @asynccontextmanager
        async def transaction(self, readonly: bool = False):
            raise RuntimeError("simulated db failure during build")
            yield  # pragma: no cover

    await svc2.maybe_trigger_or_collect_daily_build(
        decision_epoch=int(datetime(2027, 1, 2, 0, 10, tzinfo=UTC).timestamp()),
        database_url="unused",
        use_subprocess=False,
        db=_FailingDB(),
    )
    assert svc2.snapshot.version_bj == "2027-01-01"
    assert read_current_version_dir(lib_root)[0] == "2027-01-01"

    # 6) Heartbeat freshness check
    now_ep = int(datetime.now(tz=UTC).timestamp())
    ok, _ = check_heartbeat_file(tmp_path / "hb.json", now_epoch=now_ep)
    assert ok is True
    ok_stale, reason_stale = check_heartbeat_file(
        tmp_path / "hb.json", now_epoch=now_ep + 13 * 60
    )
    assert ok_stale is False and "stale" in reason_stale
    svc2.close()


@pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"),
    reason="Requires disposable TimescaleDB",
)
async def test_double_start_advisory_lock_and_db_transaction(tmp_path: Path) -> None:
    """Real PostgreSQL test: advisory lock blocks double start & atomic scan."""
    dsn = os.environ["TEST_DATABASE_URL"]
    c1 = await asyncpg.connect(dsn)
    c2 = await asyncpg.connect(dsn)
    try:
        await c1.execute(MIGRATE_SQL)
        # Advisory lock: first acquires, second blocked, release allows second
        assert await acquire_service_lock(c1, BN_PICKS_LOCK) is True
        assert await acquire_service_lock(c2, BN_PICKS_LOCK) is False
        await release_service_lock(c1, BN_PICKS_LOCK)
        assert await acquire_service_lock(c2, BN_PICKS_LOCK) is True
        await release_service_lock(c2, BN_PICKS_LOCK)

        # Full single-transaction scan write into real bn.live_pick_* tables
        store, snap = _plant_buy_fixture(tmp_path, n_bars=620, ref_bar=600)
        sym0 = store.symbols[0]
        await c1.execute("DELETE FROM bn.live_pick_checks")
        await c1.execute("DELETE FROM bn.live_picks")
        await c1.execute("DELETE FROM bn.live_pick_scans")
        await c1.execute("DELETE FROM bn.live_pick_symbol_state")

        svc = LivePicksService(
            store=store,
            library_root=tmp_path / "lib",
            heartbeat_path=tmp_path / "hb.json",
            snapshot=snap,
            n_procs=1,
        )
        summary = await svc.run_scan(
            c1,
            store.idx_to_time(600),
            skip_wait=True,
            refresh_store=False,
            active_symbols_override=[sym0, *store.symbols[8:16]],
            collection_modes_override=[],
        )
        assert summary.status == "ok"
        assert sym0 in summary.buy_symbols
        scan_row = await c1.fetchrow(
            "SELECT status, qualified FROM bn.live_pick_scans WHERE bar_time = $1",
            datetime.fromtimestamp(store.idx_to_time(600), tz=UTC),
        )
        assert scan_row is not None and scan_row["status"] == "ok"
        assert int(scan_row["qualified"]) >= 1

        # Idempotent re-run of the exact same bar does not duplicate picks
        await svc.run_scan(
            c1,
            store.idx_to_time(600),
            skip_wait=True,
            refresh_store=False,
            active_symbols_override=[sym0, *store.symbols[8:16]],
            collection_modes_override=[],
        )
        cnt = await c1.fetchval(
            "SELECT count(*) FROM bn.live_picks WHERE symbol = $1", sym0
        )
        assert int(cnt) == 1
        svc.close()
    finally:
        await c1.execute("DELETE FROM bn.live_pick_checks")
        await c1.execute("DELETE FROM bn.live_picks")
        await c1.execute("DELETE FROM bn.live_pick_scans")
        await c1.execute("DELETE FROM bn.live_pick_symbol_state")
        await c1.close()
        await c2.close()
