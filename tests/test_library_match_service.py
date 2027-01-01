"""Service-level tests for LivePicksService & real-pool CLI integration.

Covers Review 1 items + original requirements:
  - Item 1: Real asyncpg.Pool integration test through `_run_service --once`
    and `_run_build_library` against CI TimescaleDB, plus lock-loss detection.
  - Item 7: Wait ONLY for price coverage >= 90% (never wait on ratios).
  - Item 8: Downtime pending entry/exit fills from first existing bar in (t, t+3]
    in store (never at late bar t+12), and held pick judged on newest bar only.
  - Item 9: Scan that raises persists status='failed' row with short error.
  - Item 10: Failing daily build retries at most 3 times, 30 minutes apart, then
    waits for next BJ day, keeping previous version on failure.
  - Item 13: HYPE, ZEC, BTC, ETH in candles_only mode listed as skipped with
    reason and excluded from 90% price coverage denominator.
  - Real buy-back loop (heavy_gaps, missing_bar, 'late' never flip flag),
    restart mid-hold, daily version switch while holding, advisory lock.
"""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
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
    LIBRARY_RULE_VERSION,
    UTC,
)
from backend.library_match.db import (
    acquire_service_lock,
    release_service_lock,
    verify_service_lock,
)
from backend.library_match.library import LibrarySnapshot, read_current_version_dir
from backend.library_match.main import (
    _parse_args,
    _run_build_library,
    _run_service,
    compute_next_scan_action,
)
from backend.library_match.service import (
    DAILY_BUILD_RETRY_DELAY_SEC,
    LivePicksService,
    check_heartbeat_file,
)
from backend.library_match.store import MarketStore
from tests.test_library_match_engine import (
    _build_snapshot_from_windows,
    _copy_coin_curve,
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
        price_present_override: int | None = None,
    ) -> None:
        self.active_symbols = list(active_symbols)
        self.collection_modes = list(collection_modes or [])
        self.price_present_override = price_present_override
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
        if "n_present" in sql and self.price_present_override is not None:
            return {"n_present": self.price_present_override}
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
            pid, bar_dt, px, _ = args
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
            if cnt is not None:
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
    store = _make_synthetic_store(tmp_path, n_coins=n_coins, n_bars=n_bars, seed=7)
    for c in range(1, 8):
        _copy_coin_curve(store, 0, c, n_bars, 1.0 + 0.002 * c)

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


def _copy_window_in_place(
    store: MarketStore, c: int, src_end: int, dst_end: int
) -> None:
    from backend.library_match.store import FLOAT_FIELDS, LAG_FIELDS

    for field in (*FLOAT_FIELDS, *LAG_FIELDS):
        vals = store.get_coin_series(field, c, src_end - 576, src_end + 1)
        store.set_coin_slice(field, c, dst_end - 576, vals)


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

    db.symbol_state[sym0] = {
        "symbol": sym0,
        "last_exit_bar": datetime.fromtimestamp(store.idx_to_time(600), tz=UTC),
        "seen_not_buy_since_exit": False,
        "updated_at": datetime.now(tz=UTC),
    }

    # 1) Missing bar on sym0 -> MUST NOT flip seen_not_buy_since_exit
    store.set_coin_slice("bar_present", 0, 610, 0, 611)
    await svc.run_scan(db, store.idx_to_time(610), skip_wait=True, refresh_store=False)
    assert db.symbol_state[sym0]["seen_not_buy_since_exit"] is False
    store.set_coin_slice("bar_present", 0, 610, 1, 611)

    # 2) Heavy gaps (>57 missing bars) on sym0 -> MUST NOT flip flag
    store.set_coin_slice("bar_present", 0, 400, 0, 465)
    await svc.run_scan(db, store.idx_to_time(620), skip_wait=True, refresh_store=False)
    assert db.symbol_state[sym0]["seen_not_buy_since_exit"] is False
    store.set_coin_slice("bar_present", 0, 400, 1, 465)

    # 3) Late scan (<90% price coverage) -> MUST NOT flip flag
    for c in range(store.n_coins):
        store.set_coin_slice("bar_present", c, 630, 0, 631)
    res_late = await svc.run_scan(
        db, store.idx_to_time(630), skip_wait=True, refresh_store=False
    )
    assert res_late.status == "late"
    assert db.symbol_state[sym0]["seen_not_buy_since_exit"] is False
    for c in range(store.n_coins):
        store.set_coin_slice("bar_present", c, 630, 1, 631)

    # 4) Even after 8h (>=96 bars, bar 700), sym0 STILL blocked!
    _copy_window_in_place(store, 0, 600, 700)
    res_blocked = await svc.run_scan(
        db, store.idx_to_time(700), skip_wait=True, refresh_store=False
    )
    assert sym0 not in res_blocked.buy_symbols
    assert db.symbol_state[sym0]["seen_not_buy_since_exit"] is False

    # 5) Genuine non-buy bar at 705 flips seen_not_buy_since_exit = True
    saved_c = store.get_coin_series("close", 0, 705 - 50, 706)
    store.set_coin_slice("close", 0, 705 - 50, saved_c * np.float32(5.0))
    await svc.run_scan(db, store.idx_to_time(705), skip_wait=True, refresh_store=False)
    assert db.symbol_state[sym0]["seen_not_buy_since_exit"] is True
    store.set_coin_slice("close", 0, 705 - 50, saved_c)

    # 6) Now at bar 706 (> 8h + seen_not_buy_since_exit=True), sym0 buys!
    _copy_window_in_place(store, 0, 600, 706)
    res_ok = await svc.run_scan(
        db, store.idx_to_time(706), skip_wait=True, refresh_store=False
    )
    assert sym0 in res_ok.buy_symbols


async def test_pending_entry_and_exit_fills_across_downtime(tmp_path: Path) -> None:
    """Review 1 #8: downtime pending entry/exit fills at first bar in (t, t+3]."""
    store, snap = _plant_buy_fixture(tmp_path, n_coins=22, n_bars=650, ref_bar=600)
    sym0, sym1, sym2 = store.symbols[0], store.symbols[1], store.symbols[2]
    db = _InMemoryPicksDB(active_symbols=list(store.symbols[0:22]))
    svc = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
        n_procs=1,
    )

    dec_dt = datetime.fromtimestamp(store.idx_to_time(600), tz=UTC)
    # Pick 1 (sym0): bar 601 missing, bar 602 exists -> after downtime to bar 612,
    # MUST fill at bar 602 (NOT 612!) and judge held position on bar 612 ONLY!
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
    # Pick 2 (sym1): bars 601, 602, 603 ALL missing -> after downtime to bar 612,
    # MUST drop with entry_missing (NOT fill at 612!).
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
    # Pick 3 (sym2): pending exit signal at 600, bar 601 exists -> after downtime
    # to bar 612, MUST fill exit at bar 601 (NOT 612!).
    db.picks[3] = {
        "id": 3,
        "symbol": sym2,
        "decision_bar": datetime.fromtimestamp(store.idx_to_time(595), tz=UTC),
        "entry_bar": datetime.fromtimestamp(store.idx_to_time(596), tz=UTC),
        "entry_price": store.get_close(2, 596),
        "library_version": snap.version_bj,
        "state": "left",
        "pending_missed_bars": 0,
        "exit_signal_bar": dec_dt,
        "exit_bar": None,
        "exit_reason": "sell_top_fall",
    }
    db._next_pick_id = 10

    store.set_coin_slice("bar_present", 0, 601, 0, 602)
    store.set_coin_slice("bar_present", 1, 601, 0, 604)

    # Jump straight over 11 missed bars to bar 612!
    res = await svc.run_scan(
        db, store.idx_to_time(612), skip_wait=True, refresh_store=False
    )
    assert res.status == "ok"

    # Pick 1 filled at bar 602 and judged ONLY on bar 612 (1 check row total)
    assert db.picks[1]["entry_bar"] == datetime.fromtimestamp(
        store.idx_to_time(602), tz=UTC
    )
    assert db.picks[1]["entry_price"] == pytest.approx(store.get_close(0, 602))
    pick1_checks = [k for k in db.checks if k[0] == 1]
    assert pick1_checks == [(1, datetime.fromtimestamp(store.idx_to_time(612), tz=UTC))]

    # Pick 2 dropped as entry_missing at bar 603 (never filled at 612!)
    assert db.picks[2]["state"] == "left"
    assert db.picks[2]["exit_reason"] == "entry_missing"
    assert db.picks[2]["exit_price"] is None
    assert db.picks[2]["exit_bar"] == datetime.fromtimestamp(
        store.idx_to_time(603), tz=UTC
    )

    # Pick 3 exit filled at bar 601 (never at 612!)
    assert db.picks[3]["exit_bar"] == datetime.fromtimestamp(
        store.idx_to_time(601), tz=UTC
    )
    assert db.picks[3]["exit_price"] == pytest.approx(store.get_close(2, 601))


async def test_scan_error_records_failed_row_and_candles_only_skips(
    tmp_path: Path,
) -> None:
    """Review 1 #7, #9, #13: failed scan row, price-only wait, HYPE/ZEC/BTC/ETH skip."""
    store, snap = _plant_buy_fixture(tmp_path, n_coins=16, n_bars=640, ref_bar=600)
    bar_ep = store.idx_to_time(600)
    bar_dt = datetime.fromtimestamp(bar_ep, tz=UTC)
    cm_start = datetime.fromtimestamp(store.idx_to_time(0), tz=UTC)

    # Review 1 #13: HYPE, ZEC, BTC, ETH in candles_only mode have NO bars in store,
    # yet MUST be listed in skipped (NOT counted as missing in 90% coverage!).
    candles_only_syms = [
        "HYPE-USDT-SWAP",
        "ZEC-USDT-SWAP",
        "BTC-USDT-SWAP",
        "ETH-USDT-SWAP",
    ]
    eligible = [store.symbols[0], *store.symbols[8:16]]
    db = _InMemoryPicksDB(
        active_symbols=[*candles_only_syms, *eligible],
        collection_modes=[
            {
                "symbol": s,
                "mode": "candles_only",
                "valid_from": cm_start,
                "valid_to": None,
            }
            for s in candles_only_syms
        ],
        price_present_override=len(eligible),
    )
    svc = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
        code_commit="deadbeef",
        n_procs=1,
    )

    # Price-only wait_for_bar_ready returns immediately at price >= 90% (no ratios)
    cov, n_pres = await svc.wait_for_bar_ready(
        db, bar_ep, eligible, max_wait_sec=0.05, poll_interval_sec=0.01
    )
    assert cov == pytest.approx(1.0) and n_pres == len(eligible)

    res = await svc.run_scan(db, bar_ep, skip_wait=True, refresh_store=False)
    assert res.status == "ok"
    assert db.scans[bar_dt]["code_commit"] == "deadbeef"
    skipped_map = {x["symbol"]: x["reason"] for x in db.scans[bar_dt]["skipped"]}
    for s in ("HYPE-USDT-SWAP", "ZEC-USDT-SWAP"):
        assert skipped_map[s] == "collection_mode_candles_only"
    for s in ("BTC-USDT-SWAP", "ETH-USDT-SWAP"):
        assert "candles_only" in skipped_map[s] and "excluded_major" in skipped_map[s]

    # Review 1 #9: scan that raises MUST persist a status='failed' row with error
    svc_fail = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb2.json",
        snapshot=None,  # triggers RuntimeError("no_library_snapshot_available")
        n_procs=1,
    )
    bar_ep2 = store.idx_to_time(601)
    bar_dt2 = datetime.fromtimestamp(bar_ep2, tz=UTC)
    res_fail = await svc_fail.run_scan(db, bar_ep2, skip_wait=True, refresh_store=False)
    assert res_fail.status == "failed"
    assert db.scans[bar_dt2]["status"] == "failed"
    assert "no_library_snapshot_available" in db.scans[bar_dt2]["error"]


async def test_daily_build_backoff_max_3_tries_30m_apart_and_restart_hold(
    tmp_path: Path,
) -> None:
    """Review 1 #10 + restart mid-hold + daily version switch while holding."""
    store, snap_v1 = _plant_buy_fixture(tmp_path, n_bars=650, ref_bar=600)
    lib_root = tmp_path / "lib"
    snap_v1.save_immutable(lib_root)
    sym0 = store.symbols[0]
    db = _InMemoryPicksDB(active_symbols=[sym0, *store.symbols[8:16]])

    svc1 = LivePicksService(
        store=store,
        library_root=lib_root,
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap_v1,
        n_procs=1,
    )
    await svc1.run_scan(db, store.idx_to_time(600), skip_wait=True, refresh_store=False)
    await svc1.run_scan(db, store.idx_to_time(601), skip_wait=True, refresh_store=False)
    pick_id = next(iter(db.picks.keys()))
    assert db.picks[pick_id]["state"] == "holding"
    svc1.close()

    # Restart with fresh service & switch daily version while holding
    svc2 = LivePicksService(
        store=store,
        library_root=lib_root,
        heartbeat_path=tmp_path / "hb.json",
        n_procs=1,
    )
    assert svc2.load_latest_snapshot_from_disk() is True
    await svc2.run_scan(db, store.idx_to_time(605), skip_wait=True, refresh_store=False)
    assert svc2._active_positions[pick_id].entry_fill_bar == 601

    snap_v2 = LibrarySnapshot(
        **{**snap_v1.__dict__, "version_bj": "2027-01-01", "snapshot_dir": None}
    )
    snap_v2.save_immutable(lib_root)
    assert svc2.load_latest_snapshot_from_disk() is True
    await svc2.run_scan(db, store.idx_to_time(606), skip_wait=True, refresh_store=False)
    dt_606 = datetime.fromtimestamp(store.idx_to_time(606), tz=UTC)
    assert (pick_id, dt_606) in db.checks

    # Review 1 #10: failing daily build retries at most 3 times, 30m apart
    build_calls = 0

    class _FailingDB:
        @asynccontextmanager
        async def transaction(self, readonly: bool = False):
            nonlocal build_calls
            build_calls += 1
            raise RuntimeError("simulated db failure")
            yield  # pragma: no cover

    dec_day2 = int(datetime(2027, 1, 2, 0, 10, tzinfo=UTC).timestamp())
    t_now = float(dec_day2)
    # Attempt 1 fails -> keeps 2027-01-01
    await svc2.maybe_trigger_or_collect_daily_build(
        decision_epoch=dec_day2,
        database_url="unused",
        use_subprocess=False,
        db=_FailingDB(),
        now_epoch=t_now,
    )
    assert build_calls == 1 and svc2.snapshot.version_bj == "2027-01-01"

    # 5 minutes later: MUST NOT retry yet!
    await svc2.maybe_trigger_or_collect_daily_build(
        decision_epoch=dec_day2,
        database_url="unused",
        use_subprocess=False,
        db=_FailingDB(),
        now_epoch=t_now + 300,
    )
    assert build_calls == 1

    # 30 minutes later: Attempt 2 fails
    await svc2.maybe_trigger_or_collect_daily_build(
        decision_epoch=dec_day2,
        database_url="unused",
        use_subprocess=False,
        db=_FailingDB(),
        now_epoch=t_now + DAILY_BUILD_RETRY_DELAY_SEC,
    )
    assert build_calls == 2

    # 60 minutes later: Attempt 3 fails
    await svc2.maybe_trigger_or_collect_daily_build(
        decision_epoch=dec_day2,
        database_url="unused",
        use_subprocess=False,
        db=_FailingDB(),
        now_epoch=t_now + 2 * DAILY_BUILD_RETRY_DELAY_SEC,
    )
    assert build_calls == 3

    # 90 minutes later (same day): MUST NOT retry (max 3 attempts reached!)
    await svc2.maybe_trigger_or_collect_daily_build(
        decision_epoch=dec_day2,
        database_url="unused",
        use_subprocess=False,
        db=_FailingDB(),
        now_epoch=t_now + 3 * DAILY_BUILD_RETRY_DELAY_SEC,
    )
    assert build_calls == 3
    assert svc2.snapshot.version_bj == "2027-01-01"
    assert read_current_version_dir(lib_root)[0] == "2027-01-01"

    # Next BJ day (2027-01-03) IS allowed to try again!
    dec_day3 = int(datetime(2027, 1, 3, 0, 10, tzinfo=UTC).timestamp())
    await svc2.maybe_trigger_or_collect_daily_build(
        decision_epoch=dec_day3,
        database_url="unused",
        use_subprocess=False,
        db=_FailingDB(),
        now_epoch=float(dec_day3),
    )
    assert build_calls == 4

    now_ep = int(datetime.now(tz=UTC).timestamp())
    assert check_heartbeat_file(tmp_path / "hb.json", now_epoch=now_ep)[0] is True
    assert (
        check_heartbeat_file(tmp_path / "hb.json", now_epoch=now_ep + 13 * 60)[0]
        is False
    )
    svc2.close()


@pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"),
    reason="Requires disposable TimescaleDB",
)
async def test_real_pool_main_once_build_library_and_lock_loss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Review 1 #1: real asyncpg.Pool test via _run_service & --build-library."""
    dsn = os.environ["TEST_DATABASE_URL"]
    monkeypatch.setenv("DATABASE_URL", dsn)
    monkeypatch.setenv("GIT_COMMIT", "ci-test-sha")

    c1 = await asyncpg.connect(dsn)
    c2 = await asyncpg.connect(dsn)
    test_syms = ["LMPOOL1-USDT-SWAP", "LMPOOL2-USDT-SWAP", "HYPE-USDT-SWAP"]
    now_t = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)
    bar_ep = int(now_t.timestamp())
    try:
        await c1.execute(MIGRATE_SQL)

        # 1) Advisory lock + verify_service_lock + double-start rejection + lock loss
        assert await acquire_service_lock(c1, BN_PICKS_LOCK) is True
        assert await verify_service_lock(c1, BN_PICKS_LOCK) is True
        assert await acquire_service_lock(c2, BN_PICKS_LOCK) is False
        assert await verify_service_lock(c2, BN_PICKS_LOCK) is False
        await release_service_lock(c1, BN_PICKS_LOCK)
        assert await verify_service_lock(c1, BN_PICKS_LOCK) is False

        # 2) Seed minimal bn_symbols, collection_modes, and bn.market_features_5m
        await c1.execute("DELETE FROM bn.live_pick_checks")
        await c1.execute("DELETE FROM bn.live_picks")
        await c1.execute("DELETE FROM bn.live_pick_scans")
        await c1.execute("DELETE FROM bn.live_pick_symbol_state")
        await c1.execute(
            "DELETE FROM bn.market_features_5m WHERE symbol = ANY($1::text[])",
            test_syms,
        )
        await c1.execute(
            "DELETE FROM public.collection_modes WHERE symbol = ANY($1::text[])",
            test_syms,
        )
        await c1.execute(
            "DELETE FROM public.bn_symbols WHERE symbol = ANY($1::text[])",
            test_syms,
        )

        for sym in test_syms:
            bn_sym = sym.replace("-USDT-SWAP", "USDT")
            await c1.execute(
                """
                INSERT INTO public.bn_symbols (
                    symbol, binance_symbol, display_name, status, exchange_status,
                    first_seen_at, last_seen_at, ratio_tier, tier_since, updated_at
                ) VALUES ($1, $2, $2, 'active', 'TRADING', $3, $3, 'fast', $3, $3)
                """,
                sym,
                bn_sym,
                now_t - timedelta(days=5),
            )
        await c1.execute(
            """
            INSERT INTO public.collection_modes (symbol, mode, valid_from)
            VALUES ('HYPE-USDT-SWAP', 'candles_only', $1)
            """,
            now_t - timedelta(days=5),
        )
        # Seed 10 bars up to bar_ep for eligible symbols (HYPE intentionally absent!)
        for sym in ("LMPOOL1-USDT-SWAP", "LMPOOL2-USDT-SWAP"):
            for k in range(10):
                bt = now_t - timedelta(minutes=5 * k)
                await c1.execute(
                    """
                    INSERT INTO bn.market_features_5m (
                        symbol, time, open, high, low, close,
                        volume_usd, delta_usd, trade_count, avg_trade_size_usd,
                        trade_status, oi, oi_status, funding_rate,
                        funding_interval_hours, funding_status,
                        basis_mark_index_bps_avg, basis_mark_index_bps_last,
                        basis_status, spot_status, minutes_final, ratios_complete
                    ) VALUES (
                        $1, $2, 10.0, 10.2, 9.9, 10.1,
                        50000.0, 1000.0, 100, 500.0,
                        'VALID', 1000.0, 'VALID', 0.0001,
                        8, 'VALID',
                        1.0, 1.0, 'VALID', 'NO_SPOT_PAIR', 5, FALSE
                    )
                    """,
                    sym,
                    bt,
                )

        # 3) Run real `_run_service --once` using a real asyncpg.Pool!
        cache_dir = tmp_path / "cache"
        args_once = _parse_args(
            [
                "--cache-dir",
                str(cache_dir),
                "--workers",
                "1",
                "--once",
                "--bar-epoch",
                str(bar_ep),
                "--skip-wait",
            ]
        )
        rc1 = await _run_service(args_once)
        assert rc1 == 0

        scan_row = await c1.fetchrow(
            "SELECT status, code_commit, skipped "
            "FROM bn.live_pick_scans WHERE bar_time = $1",
            now_t,
        )
        assert scan_row is not None
        assert scan_row["status"] == "ok"
        assert scan_row["code_commit"] == "ci-test-sha"
        skipped = json.loads(scan_row["skipped"])
        assert any(
            x["symbol"] == "HYPE-USDT-SWAP"
            and x["reason"] == "collection_mode_candles_only"
            for x in skipped
        )

        # 4) Run real `--build-library` subprocess entry with a real asyncpg.Pool!
        args_build = _parse_args(
            [
                "--cache-dir",
                str(cache_dir),
                "--build-library",
                "--version-bj",
                "2027-01-02",
                "--version-epoch",
                str(bar_ep + DECISION_DELAY_SEC),
                "--no-revision-sweep",
            ]
        )
        rc2 = await _run_build_library(args_build)
        assert rc2 == 0
        cur = read_current_version_dir(cache_dir / "library")
        assert cur is not None and cur[0] == "2027-01-02"
    finally:
        await c1.execute("DELETE FROM bn.live_pick_checks")
        await c1.execute("DELETE FROM bn.live_picks")
        await c1.execute("DELETE FROM bn.live_pick_scans")
        await c1.execute("DELETE FROM bn.live_pick_symbol_state")
        await c1.execute(
            "DELETE FROM bn.market_features_5m WHERE symbol = ANY($1::text[])",
            test_syms,
        )
        await c1.execute(
            "DELETE FROM public.collection_modes WHERE symbol = ANY($1::text[])",
            test_syms,
        )
        await c1.execute(
            "DELETE FROM public.bn_symbols WHERE symbol = ANY($1::text[])",
            test_syms,
        )
        await c1.close()
        await c2.close()


async def test_incomplete_live_coin_skipped_and_does_not_flip_buyback_state(
    tmp_path: Path,
) -> None:
    """Incomplete live coin goes into skipped and never flips buy-back flag."""
    store, snap = _plant_buy_fixture(tmp_path, n_bars=630, ref_bar=600)
    sym0 = store.symbols[0]
    bar_idx = 610
    bar_ep = store.idx_to_time(bar_idx)
    bar_dt = datetime.fromtimestamp(bar_ep, tz=UTC)

    # Clear OI on 60 bars inside [bar_idx-576..bar_idx] => incomplete:oi
    store.set_coin_slice("oi", 0, bar_idx - 100, np.nan, bar_idx - 40)

    db = _InMemoryPicksDB(active_symbols=[sym0, *store.symbols[8:16]])
    db.symbol_state[sym0] = {
        "symbol": sym0,
        "last_exit_bar": datetime.fromtimestamp(store.idx_to_time(500), tz=UTC),
        "seen_not_buy_since_exit": False,
    }
    svc = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
        n_procs=1,
    )
    res = await svc.run_scan(db, bar_ep, skip_wait=True, refresh_store=False)
    assert res.status == "ok"
    skipped_map = {x["symbol"]: x["reason"] for x in db.scans[bar_dt]["skipped"]}
    assert skipped_map[sym0] == "incomplete:oi"
    assert db.symbol_state[sym0]["seen_not_buy_since_exit"] is False


async def test_frozen_base_incomplete_at_entry_bar_drops_with_entry_missing(
    tmp_path: Path,
) -> None:
    """If frozen base fails completeness at entry_bar, do not enter: entry_missing."""
    store, snap = _plant_buy_fixture(tmp_path, n_bars=630, ref_bar=600)
    sym0 = store.symbols[0]
    db = _InMemoryPicksDB(active_symbols=[sym0, *store.symbols[8:16]])
    svc = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
        n_procs=1,
    )

    # Bar 600: sym0 qualifies -> pending pick
    r600 = await svc.run_scan(
        db, store.idx_to_time(600), skip_wait=True, refresh_store=False
    )
    assert sym0 in r600.buy_symbols
    pid = next(iter(db.picks.keys()))
    assert db.picks[pid]["state"] == "pending"

    # At entry bar 601: close price IS present, but OI becomes incomplete (< 90%)!
    store.set_coin_slice("oi", 0, 500, np.nan, 560)
    assert store.get_bar_present(0, 601) == 1

    r601 = await svc.run_scan(
        db, store.idx_to_time(601), skip_wait=True, refresh_store=False
    )
    assert sym0 in r601.dropped_pending
    assert db.picks[pid]["state"] == "left"
    assert db.picks[pid]["exit_reason"] == "entry_missing"
    assert db.picks[pid]["entry_bar"] is None
    assert db.picks[pid]["entry_price"] is None


def test_old_library_rule_version_rejected_and_rebuilt_at_start(
    tmp_path: Path,
) -> None:
    """Old library with mismatched rule_version is rejected and triggers rebuild."""
    store, snap = _plant_buy_fixture(tmp_path, n_bars=610, ref_bar=600)
    lib_root = tmp_path / "lib"
    v_dir = snap.save_immutable(lib_root)

    # Saved manifest carries current LIBRARY_RULE_VERSION
    man_path = v_dir / "manifest.json"
    man = json.loads(man_path.read_text(encoding="utf-8"))
    assert man["rule_version"] == LIBRARY_RULE_VERSION
    assert read_current_version_dir(lib_root) == (snap.version_bj, v_dir)

    # Simulate an old library built under rule v1 (or missing rule_version)
    man["rule_version"] = LIBRARY_RULE_VERSION - 1
    man_path.write_text(json.dumps(man), encoding="utf-8")
    assert read_current_version_dir(lib_root) is None
    with pytest.raises(ValueError, match="rule_version"):
        LibrarySnapshot.load_mmap(v_dir, store.sym_to_idx, store.t0_epoch)

    # Missing rule_version key altogether (legacy manifest) is also rejected
    del man["rule_version"]
    man_path.write_text(json.dumps(man), encoding="utf-8")
    assert read_current_version_dir(lib_root) is None

    # Rebuilding on the same version_bj produces a new valid dir & updates current.json
    rebuilt_dir = snap.save_immutable(lib_root)
    assert rebuilt_dir != v_dir
    assert read_current_version_dir(lib_root) == (snap.version_bj, rebuilt_dir)
    loaded = LibrarySnapshot.load_mmap(rebuilt_dir, store.sym_to_idx, store.t0_epoch)
    assert loaded.version_bj == snap.version_bj


def test_bar_becoming_ready_during_scan_is_scanned_immediately_next() -> None:
    """A bar becoming ready during a scan is scanned directly after, never skipped."""
    # Example from production: bar 16:50 scanned; 16:55 becomes ready during scan!
    bar_1650 = int(datetime(2027, 1, 1, 16, 50, tzinfo=UTC).timestamp())
    bar_1655 = bar_1650 + BAR_SEC
    bar_1700 = bar_1655 + BAR_SEC

    # Scan of 16:50 finished at 17:05:10 (15s after 16:55 became ready at 17:04:55)
    now_after_slow_scan = float(bar_1655 + DECISION_DELAY_SEC + 15)
    next_bar, sleep_s = compute_next_scan_action(now_after_slow_scan, bar_1650)
    assert next_bar == bar_1655 and sleep_s == 0.0

    # Once 16:55 finishes at 17:05:20, next bar (17:00) is not ready yet -> sleep
    now_after_1655 = float(bar_1655 + DECISION_DELAY_SEC + 25)
    next_bar2, sleep_s2 = compute_next_scan_action(now_after_1655, bar_1655)
    assert next_bar2 is None
    expected_sleep = float(bar_1700 + DECISION_DELAY_SEC) - now_after_1655
    assert sleep_s2 == pytest.approx(expected_sleep)

    # If a scan ran past TWO bars (both 16:55 and 17:00 ready), scan ONLY newest (17:00)
    now_two_bars_later = float(bar_1700 + DECISION_DELAY_SEC + 5)
    next_bar3, sleep_s3 = compute_next_scan_action(now_two_bars_later, bar_1650)
    assert next_bar3 == bar_1700 and sleep_s3 == 0.0


async def test_catchup_scan_uses_bar_decision_time_not_now(tmp_path: Path) -> None:
    """Ruling #6: a catch-up scan uses its own bar's decision_time, never wall `now`."""
    store, snap = _plant_buy_fixture(tmp_path, n_bars=630, ref_bar=600)
    sym0 = store.symbols[0]
    bar_idx = 600
    bar_ep = store.idx_to_time(bar_idx)
    # Ratio on bar 600 arrived 15s AFTER bar 600's decision_time (bar_ep + 595),
    # yet 45s BEFORE wall-clock `now` during a catch-up scan!
    store.set_coin_slice(
        "account_ls_lag", 0, bar_idx, DECISION_DELAY_SEC + 15, bar_idx + 1
    )

    db = _InMemoryPicksDB(active_symbols=[sym0, *store.symbols[8:16]])
    svc = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
        n_procs=1,
    )
    catchup_now = datetime.fromtimestamp(bar_ep + DECISION_DELAY_SEC + 60, tz=UTC)
    res = await svc.run_scan(
        db, bar_ep, now=catchup_now, skip_wait=True, refresh_store=False
    )
    assert res.status == "ok"
    assert sym0 in res.buy_symbols
    pid = next(iter(db.picks.keys()))
    # Ratio must have been masked at bar_ep + 595 (NOT visible at catchup_now)!
    assert "account_ls:1bars" in db.picks[pid]["missing"]


async def test_holding_pick_rebuilds_after_restart_and_preserves_counts_on_incomplete(
    tmp_path: Path,
) -> None:
    """Holding pick rebuilds without completeness gate; incomplete_post keeps counts."""
    store, snap = _plant_buy_fixture(tmp_path, n_bars=640, ref_bar=600)
    lib_root = tmp_path / "lib"
    snap.save_immutable(lib_root)
    sym0 = store.symbols[0]
    db = _InMemoryPicksDB(active_symbols=[sym0, *store.symbols[8:16]])

    svc1 = LivePicksService(
        store=store,
        library_root=lib_root,
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
        n_procs=1,
    )
    await svc1.run_scan(db, store.idx_to_time(600), skip_wait=True, refresh_store=False)
    await svc1.run_scan(db, store.idx_to_time(601), skip_wait=True, refresh_store=False)
    pid = next(iter(db.picks.keys()))
    assert db.picks[pid]["state"] == "holding"
    saved_counts = dict(db.picks[pid]["counts"])
    assert saved_counts["k"] == 9
    svc1.close()

    # Corrupt OI inside entry_bar=601's 48h window so completeness gate WOULD fail,
    # then restart with a brand-new LivePicksService (empty _active_positions)!
    store.set_coin_slice("oi", 0, 500, np.nan, 560)
    svc2 = LivePicksService(
        store=store,
        library_root=lib_root,
        heartbeat_path=tmp_path / "hb.json",
        n_procs=1,
    )
    assert svc2.load_latest_snapshot_from_disk() is True

    # Scan at bar 605: frozen base MUST rebuild (enforce_completeness=False) & check!
    bar_605_ep = store.idx_to_time(605)
    dt_605 = datetime.fromtimestamp(bar_605_ep, tz=UTC)
    await svc2.run_scan(db, bar_605_ep, skip_wait=True, refresh_store=False)
    assert pid in svc2._active_positions
    assert (pid, dt_605) in db.checks

    # Now trigger incomplete_post:oi on q_post at bar 611 (H=10, 2 missing OI bars):
    # pick stays holding, check records incomplete_post:oi, counts NOT overwritten!
    counts_before_611 = dict(db.picks[pid]["counts"])
    assert counts_before_611["k"] > 0
    store.set_coin_slice("oi", 0, 602, np.nan, 604)
    bar_611_ep = store.idx_to_time(611)
    dt_611 = datetime.fromtimestamp(bar_611_ep, tz=UTC)
    await svc2.run_scan(db, bar_611_ep, skip_wait=True, refresh_store=False)
    assert db.picks[pid]["state"] == "holding"
    assert db.checks[(pid, dt_611)]["action"] == "incomplete_post:oi"
    assert db.picks[pid]["counts"] == counts_before_611

    # Finally simulate an unrebuildable holding pick (e.g. open_0 wiped on restart):
    # must NOT silently skip: records incomplete_post:base_rebuild_failed & keeps counts
    svc3 = LivePicksService(
        store=store,
        library_root=lib_root,
        heartbeat_path=tmp_path / "hb.json",
        n_procs=1,
    )
    assert svc3.load_latest_snapshot_from_disk() is True
    store.set_coin_slice("open", 0, 0, np.nan, 602)
    bar_612_ep = store.idx_to_time(612)
    dt_612 = datetime.fromtimestamp(bar_612_ep, tz=UTC)
    await svc3.run_scan(db, bar_612_ep, skip_wait=True, refresh_store=False)
    assert db.picks[pid]["state"] == "holding"
    assert db.checks[(pid, dt_612)]["action"] == "incomplete_post:base_rebuild_failed"
    assert db.picks[pid]["counts"] == counts_before_611
