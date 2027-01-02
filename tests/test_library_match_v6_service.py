"""Unit tests for v6 live picks service, persistence, restart, rule_changed & R5-R10."""

from __future__ import annotations

import ast
import json
import math
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

from backend.library_match.constants import (
    BAR_SEC,
    DECISION_DELAY_SEC,
    LIBRARY_RULE_VERSION,
    UTC,
    V4_CLS_GOOD,
    V4_PT_GOOD_RISING,
)
from backend.library_match.main import _parse_args, compute_next_scan_action
from backend.library_match.service import (
    LivePicksService,
    SymbolBuybackState,
    check_heartbeat_file,
    compute_funding_rate_sum_pct,
    compute_trade_returns,
    write_heartbeat,
)
from tests.test_library_match_v6_engine import (
    _build_synthetic_store,
    _make_snapshot_from_store,
    _scale_field,
    _set_field_val,
)

ROOT = Path(__file__).resolve().parents[1]


class _InMemoryPicksDB:
    """In-memory fake asyncpg pool implementing the v6 service SQL queries."""

    def __init__(self) -> None:
        self.scans: dict[datetime, dict[str, Any]] = {}
        self.picks: dict[int, dict[str, Any]] = {}
        self.checks: list[dict[str, Any]] = []
        self.watches: dict[str, dict[str, Any]] = {}
        self.symbol_state: dict[str, dict[str, Any]] = {}
        self._next_id = 1

    @asynccontextmanager
    async def acquire(self):
        yield self

    @asynccontextmanager
    async def transaction(self, readonly: bool = False):
        _ = readonly
        yield self

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if "FROM bn.live_pick_scans" in sql:
            return max(self.scans.keys()) if self.scans else None
        return None

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        if "FROM bn.live_picks" in sql and "post_exit_price_1h IS NULL" in sql:
            return [
                dict(p)
                for p in self.picks.values()
                if p["state"] == "left"
                and p.get("exit_bar") is not None
                and p.get("exit_reason") != "entry_missing"
                and (
                    p.get("post_exit_price_1h") is None
                    or p.get("post_exit_price_4h") is None
                    or p.get("post_exit_price_24h") is None
                )
            ]
        if "FROM bn.live_picks" in sql:
            return [
                dict(p)
                for p in sorted(self.picks.values(), key=lambda x: x["id"])
                if p["state"] in ("pending", "holding")
                or (
                    p["state"] == "left"
                    and p.get("exit_signal_bar") is not None
                    and p.get("exit_bar") is None
                )
            ]
        if "FROM bn.live_pick_watches" in sql:
            return [dict(w) for _, w in sorted(self.watches.items())]
        if "FROM bn.live_pick_symbol_state" in sql:
            return list(self.symbol_state.values())
        return []

    async def execute(self, sql: str, *args: Any) -> str:
        s = sql.strip()
        if s.startswith("SET LOCAL"):
            return "SET"
        if "INSERT INTO bn.live_picks" in s:
            sym, dec_bar, dec_at = args[0], args[1], args[2]
            for p in self.picks.values():
                if p["symbol"] == sym and p["decision_bar"] == dec_bar:
                    return "INSERT 0 0"
            pid = self._next_id
            self._next_id += 1
            self.picks[pid] = {
                "id": pid,
                "symbol": sym,
                "decision_bar": dec_bar,
                "decided_at": dec_at,
                "entry_bar": None,
                "entry_price": None,
                "library_version": args[3],
                "code_commit": args[4],
                "rule_version": args[5],
                "scan_rank": args[6],
                "entry_dist": args[7],
                "entry_t50": args[8],
                "closeness": args[9],
                "entry_worst_kind": args[10],
                "entry_kind_dists": json.loads(args[11]),
                "entry_kind_comparisons": json.loads(args[12]),
                "entry_story_facts": json.loads(args[14]),
                "entry_report_group": args[20],
                "kind_comparisons": json.loads(args[12]),
                "top3_matches": json.loads(args[13]),
                "story_facts": json.loads(args[14]),
                "matched_cycle_id": args[15],
                "matched_symbol": args[16],
                "matched_point_at": args[17],
                "matched_stage": args[18],
                "matched_point_idx": args[19],
                "matched_report_group": args[20],
                "matched_ref_meta": json.loads(args[21]) if args[21] else None,
                "has_spot": args[22],
                "missing": json.loads(args[23]),
                "path": json.loads(args[24]) if args[24] else None,
                "state": "pending",
                "pending_missed_bars": 0,
                "frozen_base_json": None,
                "switch_count": 0,
                "switch_history": [],
                "latest_b_value": None,
                "latest_b_raw": None,
                "latest_w_eff": None,
                "latest_w_raw": None,
                "latest_lag_value": None,
                "latest_lag_tau": None,
                "latest_lag_behind_count": 0,
                "latest_lag_behind_kinds": [],
                "latest_lag_e_k": {},
                "latest_eval_bar": None,
                "exit_signal_bar": None,
                "exit_bar": None,
                "exit_price": None,
                "exit_reason": None,
                "exit_delay_bars": 0,
                "funding_rate_sum": 0.0,
                "post_exit_price_1h": None,
                "post_exit_price_4h": None,
                "post_exit_price_24h": None,
                "watch_route": args[25],
                "watch_tag": args[26],
                "mark_bar": args[27],
                "mark_price": args[28],
                "mark_low": args[29],
                "entry_low": args[30],
                "mark_story": args[31],
                "buy_story": args[32],
                "dip_seen": args[33],
                "cycle_over_reached": False,
                "cycle_ended": False,
                "latest_v7_state": None,
                "latest_v7_story": None,
                "latest_v7_missing": [],
            }
            return "INSERT 0 1"
        if "DELETE FROM bn.live_pick_watches" in s:
            self.watches.pop(str(args[0]), None)
            return "DELETE 1"
        if "INSERT INTO bn.live_pick_watches" in s:
            self.watches[str(args[0])] = {
                "symbol": str(args[0]),
                "rule_version": int(args[1]),
                "mark_bar": args[2],
                "mark_price": float(args[3]),
                "watch_low": float(args[4]),
                "mark_oi": float(args[5]),
                "mark_spot_delta": args[6],
                "mark_story": str(args[7]),
                "dip_seen": bool(args[8]),
                "dip_bar": args[9],
                "last_checked_bar": args[10],
                "last_state": args[11],
                "last_story": args[12],
                "last_block_reason": args[13],
                "last_missing": json.loads(args[14]),
            }
            return "INSERT 0 1"
        if "exit_reason = 'entry_missing'" in s:
            p = self.picks[int(args[0])]
            p["state"] = "left"
            p["pending_missed_bars"] = args[1]
            p["exit_bar"] = args[2]
            p["exit_price"] = None
            p["exit_reason"] = "entry_missing"
            return "UPDATE 1"
        if "SET entry_bar = $2" in s:
            p = self.picks[int(args[0])]
            p["entry_bar"] = args[1]
            p["entry_price"] = args[2]
            p["frozen_base_json"] = json.loads(args[3])
            p["state"] = "holding"
            return "UPDATE 1"
        if "exit_reason = 'rule_changed'" in s:
            p = self.picks[int(args[0])]
            p["state"] = "left"
            p["exit_signal_bar"] = args[1]
            p["exit_bar"] = args[1]
            p["exit_price"] = args[2]
            p["exit_reason"] = "rule_changed"
            p["hold_minutes"] = args[3]
            p["gross_return_pct"] = args[4]
            p["funding_rate_sum"] = args[5]
            p["net_return_pct"] = args[6]
            return "UPDATE 1"
        if "SET exit_bar = $2" in s:
            p = self.picks[int(args[0])]
            p["exit_bar"] = args[1]
            p["exit_price"] = args[2]
            p["hold_minutes"] = args[3]
            p["gross_return_pct"] = args[4]
            if args[5] is not None:
                p["funding_rate_sum"] = args[5]
            p["net_return_pct"] = args[6]
            if len(args) > 8:
                p["exit_delay_bars"] = int(args[8])
            return "UPDATE 1"
        if "SET post_exit_price_1h" in s:
            p = self.picks[int(args[0])]
            if args[1] is not None:
                p["post_exit_price_1h"] = args[1]
            if args[2] is not None:
                p["post_exit_price_4h"] = args[2]
            if args[3] is not None:
                p["post_exit_price_24h"] = args[3]
            return "UPDATE 1"
        if "exit_signal_bar = $2" in s and "exit_reason = $26" in s:
            p = self.picks[int(args[0])]
            p["state"] = "left"
            p["last_checked_bar"] = args[1]
            p["last_price"] = args[2]
            if args[3] is not None:
                p["matched_cycle_id"] = args[3]
            if args[4] is not None:
                p["matched_symbol"] = args[4]
            if args[5] is not None:
                p["matched_point_at"] = args[5]
            if args[6] is not None:
                p["matched_stage"] = args[6]
            if args[7] is not None:
                p["matched_point_idx"] = args[7]
            p["matched_report_group"] = args[8]
            p["switch_count"] = args[10]
            p["switch_history"] = json.loads(args[11])
            p["latest_b_value"] = args[12]
            p["latest_b_raw"] = args[13]
            p["latest_w_eff"] = args[14]
            p["latest_w_raw"] = args[15]
            p["latest_eval_bar"] = args[21]
            kc_upd = json.loads(args[22]) if args[22] else []
            if kc_upd:
                p["kind_comparisons"] = kc_upd
            sf_upd = json.loads(args[23]) if args[23] else {}
            if sf_upd:
                p["story_facts"] = sf_upd
            p["exit_signal_bar"] = args[1]
            p["exit_reason"] = args[25]
            p["latest_lag_value"] = args[26]
            p["latest_lag_tau"] = args[27]
            p["latest_lag_behind_count"] = args[28]
            p["latest_lag_behind_kinds"] = json.loads(args[29])
            p["latest_lag_e_k"] = json.loads(args[30])
            if len(args) > 36:
                p["cycle_over_reached"] = bool(args[32])
                p["cycle_ended"] = bool(args[33])
                p["latest_v7_state"] = args[34]
                p["latest_v7_story"] = args[35]
                p["latest_v7_missing"] = json.loads(args[36])
            return "UPDATE 1"
        if "SET last_checked_bar = $2" in s:
            p = self.picks[int(args[0])]
            p["last_checked_bar"] = args[1]
            p["last_price"] = args[2]
            if args[3] is not None:
                p["matched_cycle_id"] = args[3]
            if args[4] is not None:
                p["matched_symbol"] = args[4]
            if args[5] is not None:
                p["matched_point_at"] = args[5]
            if args[6] is not None:
                p["matched_stage"] = args[6]
            if args[7] is not None:
                p["matched_point_idx"] = args[7]
            p["matched_report_group"] = args[8]
            if args[9] is not None:
                p["matched_ref_meta"] = json.loads(args[9])
            p["switch_count"] = args[10]
            p["switch_history"] = json.loads(args[11])
            p["latest_b_value"] = args[12]
            p["latest_b_raw"] = args[13]
            p["latest_w_eff"] = args[14]
            p["latest_w_raw"] = args[15]
            p["latest_eval_bar"] = args[21]
            kc_upd = json.loads(args[22]) if args[22] else []
            if kc_upd:
                p["kind_comparisons"] = kc_upd
            sf_upd = json.loads(args[23]) if args[23] else {}
            if sf_upd:
                p["story_facts"] = sf_upd
            if args[25] is not None:
                p["funding_rate_sum"] = args[25]
            p["latest_lag_value"] = args[26]
            p["latest_lag_tau"] = args[27]
            p["latest_lag_behind_count"] = args[28]
            p["latest_lag_behind_kinds"] = json.loads(args[29])
            p["latest_lag_e_k"] = json.loads(args[30])
            if len(args) > 36:
                p["cycle_over_reached"] = bool(args[32])
                p["cycle_ended"] = bool(args[33])
                p["latest_v7_state"] = args[34]
                p["latest_v7_story"] = args[35]
                p["latest_v7_missing"] = json.loads(args[36])
            return "UPDATE 1"
        if "INSERT INTO bn.live_pick_checks" in s:
            self.checks.append(
                {
                    "pick_id": args[0],
                    "bar_time": args[1],
                    "action": args[2],
                    "price": args[3],
                    "hold_minutes": args[4],
                    "b_value": args[14],
                    "c_line": args[16],
                    "lag_value": args[21],
                    "lag_tau": args[22],
                    "lag_e_k": json.loads(args[23]),
                    "lag_behind_kinds": json.loads(args[24]),
                    "v7_state": args[26] if len(args) > 26 else None,
                    "v7_story": args[27] if len(args) > 27 else None,
                    "v7_active": args[28] if len(args) > 28 else None,
                    "v7_missing": json.loads(args[29]) if len(args) > 29 else [],
                }
            )
            return "INSERT 0 1"
        if "INSERT INTO bn.live_pick_symbol_state" in s:
            self.symbol_state[str(args[0])] = {
                "symbol": str(args[0]),
                "last_exit_bar": args[1],
                "seen_not_buy_since_exit": bool(args[2]),
            }
            return "INSERT 0 1"
        if "INSERT INTO bn.live_pick_scans" in s:
            self.scans[args[0]] = {
                "bar_time": args[0],
                "library_version": args[2],
                "status": args[12] if len(args) > 12 else "not_scanned",
                "qualified": args[9] if len(args) > 9 else 0,
            }
            return "INSERT 0 1"
        return "OK"


async def test_v6_service_closes_old_rule_open_picks_as_rule_changed(tmp_path: Path):
    """Old open picks (rule_version=3) are closed cleanly as rule_changed.

    Review 3 #5 diagnostic: the initial failure in this test was a fake-DB bug
    (`_InMemoryPicksDB._next_id` stayed 1 when pick 1 was seeded manually, so
    the new v6 pick inserted on the same scan overwrote `self.picks[1]`). The
    real SQL (`UPDATE_PICK_RULE_CHANGED_SQL` + BIGSERIAL) was already correct.
    """
    syms = ["OLD-USDT-SWAP", "R1-USDT-SWAP", "R2-USDT-SWAP", "R3-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=680)
    snap = _make_snapshot_from_store(
        store,
        [
            (1, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 630, "D"),
            (2, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 102, 630, "C"),
            (3, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 103, 630, "S1"),
        ],
    )
    db = _InMemoryPicksDB()
    db._next_id = 2
    # Seed an old v3 open holding pick (rule_version=3, as stamped by migration)
    db.picks[1] = {
        "id": 1,
        "symbol": "OLD-USDT-SWAP",
        "decision_bar": datetime.fromtimestamp(store.idx_to_time(570), tz=UTC),
        "entry_bar": datetime.fromtimestamp(store.idx_to_time(571), tz=UTC),
        "entry_price": 10.0,
        "has_spot": True,
        "library_version": "2026-12-30",
        "rule_version": 3,
        "state": "holding",
        "pending_missed_bars": 0,
        "exit_signal_bar": None,
        "exit_bar": None,
        "exit_reason": None,
        "funding_rate_sum": 0.0,
    }
    svc = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
    )
    res = await svc.run_scan(
        db,
        store.idx_to_time(580),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=syms,
        collection_modes_override=[],
    )
    assert res.status == "ok"
    assert res.rule_changed_closed == 1
    assert db.picks[1]["rule_version"] == 3
    assert db.picks[1]["state"] == "left"
    assert db.picks[1]["exit_reason"] == "rule_changed"
    assert db.picks[1]["exit_price"] is not None
    assert any(c["action"] == "exit_rule_changed" for c in db.checks)
    # Any newly opened pick on the same scan gets id >= 2 and rule_version = 6
    if 2 in db.picks:
        assert db.picks[2]["rule_version"] == LIBRARY_RULE_VERSION


async def test_v6_service_restart_persists_open_pick_and_post_exit_prices(
    tmp_path: Path,
):
    """Full V7 lifecycle across restarts: WATCH -> buy -> hold -> exit -> 1h."""
    import numpy as np

    syms = ["LIVE-USDT-SWAP", "R1-USDT-SWAP", "R2-USDT-SWAP", "R3-USDT-SWAP"]
    store = _build_synthetic_store(tmp_path, syms, n_bars=680)
    t = np.arange(680, dtype=np.float64)
    for c in range(4):
        store.set_coin_slice(
            "account_ls_ratio", c, 0, (1.5 - 0.0005 * t).astype(np.float32)
        )
        store.set_coin_slice(
            "top_account_ls_ratio", c, 0, (1.4 - 0.0002 * t).astype(np.float32)
        )
        px = store.get_coin_series("close", c, 0, 680).copy()
        for b in range(540, 630):
            px[b] = np.float32(10.0 * math.exp(0.002 * (b - 500)))
        for fn in ("open", "high", "low", "close"):
            store.set_coin_slice(fn, c, 0, px)
        store.set_coin_slice(
            "spot_premium", c, 0, np.full(680, 0.002, dtype=np.float32)
        )

    # Coin 0 dumps in price, delta, & OI on bar 583 -> back_below liquidation exit!
    for fn in ("open", "high", "low", "close"):
        _scale_field(store, fn, 0, 583, 587, 0.70)
    _set_field_val(store, "delta_usd", 0, 583, 587, -2_000_000.0)
    _scale_field(store, "oi", 0, 583, 587, 0.80)
    _set_field_val(store, "basis_last", 0, 583, 587, -5.0)

    snap = _make_snapshot_from_store(
        store,
        [
            (1, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 630, "D"),
            (2, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 102, 630, "C"),
            (3, 580, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 103, 630, "S1"),
        ],
        c_line=1.5,
        c_whole=10.0,
        t50_spot=5.0,
        t75_h_val=0.05,
        m_k_val=0.20,
        lag_tau=0.10,
        activity_t=2.0,
        oi_pull75=0.05,
    )
    db = _InMemoryPicksDB()
    svc1 = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
    )
    # Bar 579: mark WATCH (never buys on mark bar!)
    s_mark = await svc1.run_scan(
        db,
        store.idx_to_time(579),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert s_mark.qualified == 0
    assert "LIVE-USDT-SWAP" in db.watches

    # Bar 580: BUY recorded with scan_rank=1, matched_ref_meta & V7 fields
    s0 = await svc1.run_scan(
        db,
        store.idx_to_time(580),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert s0.qualified == 1
    p = db.picks[1]
    assert p["scan_rank"] == 1
    assert p["rule_version"] == LIBRARY_RULE_VERSION
    assert p["watch_route"] == "straight"
    assert p["matched_report_group"] in ("D", "C", "S1")
    assert p["entry_report_group"] == p["matched_report_group"]
    assert p["matched_ref_meta"] is not None
    # Snapshot buy-time write-once state (Review 5 #3)
    buy_entry_rg = p["entry_report_group"]
    buy_entry_sf = json.loads(json.dumps(p["entry_story_facts"]))
    buy_entry_kc = json.loads(json.dumps(p["entry_kind_comparisons"]))
    assert buy_entry_sf and buy_entry_kc

    # Bar 581: entry fills & freezes frozen_base_json to DB!
    await svc1.run_scan(
        db,
        store.idx_to_time(581),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert p["state"] == "holding"
    assert p["frozen_base_json"] is not None
    assert p["entry_price"] is not None

    # SIMULATE FULL PROCESS RESTART: brand new LivePicksService instance!
    svc2 = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
    )
    # Bar 582 (H=2): still rising -> holds cleanly
    await svc2.run_scan(
        db,
        store.idx_to_time(582),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert p["state"] == "holding"
    assert p["latest_eval_bar"] is not None

    # SIMULATE SECOND RESTART between bar 582 and bar 583!
    svc3 = LivePicksService(
        store=store,
        library_root=tmp_path / "lib",
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap,
    )
    await svc3.run_scan(
        db,
        store.idx_to_time(583),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert p["state"] == "left"
    assert p["exit_reason"] == "back_below"
    assert p["exit_bar"] is None  # fills on next bar 584!
    # Review 5 #3: write-once buy-time columns MUST survive hold & exit updates!
    assert p["entry_report_group"] == buy_entry_rg
    assert p["entry_story_facts"] == buy_entry_sf
    assert p["entry_kind_comparisons"] == buy_entry_kc
    assert "since_entry" in p["story_facts"]
    assert "since_entry" not in p["entry_story_facts"]

    # Bar 584: exit fills -> gross_return_pct, funding_rate_sum, net_return_pct!
    await svc3.run_scan(
        db,
        store.idx_to_time(584),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert p["exit_bar"] == datetime.fromtimestamp(store.idx_to_time(584), tz=UTC)
    assert p["exit_price"] is not None
    assert p["exit_delay_bars"] == 0
    assert p["gross_return_pct"] is not None and p["net_return_pct"] is not None
    assert p["net_return_pct"] < p["gross_return_pct"]  # includes 0.30% fee

    # Bar 596 (exit_bar + 12 = +1h): backfills post_exit_price_1h!
    await svc3.run_scan(
        db,
        store.idx_to_time(596),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert p["post_exit_price_1h"] is not None
    assert p["post_exit_price_4h"] is None


def test_v6_funding_settlement_and_buyback_and_migration_sql(tmp_path: Path):
    """Exact funding settlement in (entry, exit], 0.30% fee, buy-back & SQL files."""
    store = _build_synthetic_store(tmp_path, ["A-USDT-SWAP"], n_bars=400)
    # 00:00 UTC is bar 0; bar 95 closes at 08:00 UTC -> 8h settlement!
    _set_field_val(store, "funding_rate", 0, 0, 400, 0.0002)  # +0.02% per 8h
    _set_field_val(store, "funding_interval_hours", 0, 0, 400, 8.0)
    f_sum = compute_funding_rate_sum_pct(store, 0, 10, 100)
    assert math.isclose(f_sum, 0.02, abs_tol=1e-4)
    gross, net = compute_trade_returns(100.0, 105.0, f_sum)
    assert gross == 5.0
    assert math.isclose(net or 0.0, 5.0 - 0.30 - 0.02, abs_tol=1e-4)

    # Buy-back: requires genuine non-buy AND >= 96 bars (8h)
    bb = SymbolBuybackState()
    bb.record_exit(1000 * BAR_SEC)
    assert not bb.observe_status("missing_bar")
    assert not bb.observe_status("incomplete:spot")
    assert bb.observe_status("rise_gate_failed")
    assert not bb.can_buy(1095 * BAR_SEC)
    assert bb.can_buy(1096 * BAR_SEC)

    # Verify migration and rollback SQL guarantees (Review 3 & Review 6)
    mig = (ROOT / "scripts/migrate_live_picks_v6.sql").read_text(encoding="utf-8")
    rb = (ROOT / "scripts/rollback_live_picks_v6.sql").read_text(encoding="utf-8")
    rb_base = (ROOT / "scripts/rollback_live_picks.sql").read_text(encoding="utf-8")
    # Review 3 #1: old rows stamped DEFAULT 3, then SET DEFAULT 6, info_schema guard
    assert "ADD COLUMN rule_version INTEGER NOT NULL DEFAULT 3" in mig
    assert "ALTER COLUMN rule_version SET DEFAULT 6" in mig
    assert "information_schema.columns" in mig
    # Review 3 #2: NO bn.live_pick_settings (reads exchange_order_settings)
    assert "live_pick_settings" not in mig
    assert "live_pick_settings" not in rb
    for tok in (
        "bn.cycle_report_groups",
        "frozen_base_json",
        "scan_rank",
        "entry_report_group",
        "entry_kind_comparisons",
        "entry_story_facts",
        "latest_lag_value",
        "latest_lag_tau",
        "latest_lag_behind_count",
        "latest_lag_behind_kinds",
        "latest_lag_e_k",
        "lag_value",
        "lag_tau",
        "lag_e_k",
        "lag_behind_kinds",
        "post_exit_price_24h",
        "rule_changed",
    ):
        assert tok in mig
    # Review 6 CI fix: backup ONLY when rule_version = 6 rows exist; preserve prior
    assert "WHERE rule_version = 6" in rb
    assert "live_picks_v6_backup" in rb
    assert "live_pick_checks_v6_backup" in rb
    assert "RENAME TO" in rb
    assert rb.index("live_picks_v6_backup") < rb.index("DROP COLUMN")
    for tok in (
        "entry_report_group",
        "entry_kind_comparisons",
        "entry_story_facts",
        "latest_lag_value",
        "lag_behind_kinds",
    ):
        assert tok in rb
    # Review 6 CI fix: base rollback drops empty backup tables, refuses non-empty
    assert "live\\_picks\\_v6\\_backup%" in rb_base
    assert "RAISE EXCEPTION" in rb_base
    # Review 3 #3: rollback keeps exit_reason CHECK wide so v6 rows survive rollback
    assert "DROP CONSTRAINT IF EXISTS bn_live_picks_exit_reason_check" not in rb
    assert "DROP TABLE IF EXISTS bn.cycle_report_groups" in rb

    # V7 migration & rollback SQL checks
    mig7 = (ROOT / "scripts/migrate_live_picks_v7.sql").read_text(encoding="utf-8")
    rb7 = (ROOT / "scripts/rollback_live_picks_v7.sql").read_text(encoding="utf-8")
    for tok in (
        "bn.live_pick_watches",
        "SET DEFAULT 7",
        "entry_low",
        "watch_route",
        "watch_tag",
        "cycle_over_reached",
        "cycle_ended",
        "exit_delay_bars",
        "back_below",
        "two_weak",
        "cycle_over",
        "v7_state",
    ):
        assert tok in mig7
    assert "WHERE rule_version = 7" in rb7
    assert "live_pick_watches_v7_backup" in rb7
    assert "DROP TABLE IF EXISTS bn.live_pick_watches" in rb_base


def test_v6_library_match_boundary_and_cli_helpers(tmp_path: Path):
    """Hard boundary (R8): zero trading/exchange imports in backend/library_match."""
    lm_dir = ROOT / "backend/library_match"
    forbidden = ("backend.trading", "backend.exchange", "ccxt", "httpx")
    for py_file in sorted(lm_dir.glob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not any(alias.name.startswith(f) for f in forbidden), (
                        f"{py_file.name} imports {alias.name}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not any(node.module.startswith(f) for f in forbidden), (
                    f"{py_file.name} imports {node.module}"
                )

    # CLI args, next scan wake calculation & heartbeat check
    args = _parse_args(["--build-library", "--workers", "2", "--no-revision-sweep"])
    assert args.build_library is True and args.workers == 2
    assert args.no_revision_sweep is True

    bar_due, wait_s = compute_next_scan_action(10_000.0, last_scanned_bar=9_000)
    assert bar_due is not None and wait_s == 0.0
    hb = tmp_path / "hb.json"
    write_heartbeat(
        hb,
        bar_epoch=9_600,
        decided_at=datetime.fromtimestamp(10_000, tz=UTC),
        status="ok",
        library_version="2027-01-01",
    )
    ok, msg = check_heartbeat_file(hb, now_epoch=10_100, max_age_seconds=720)
    assert ok and msg.startswith("ok_")
    stale, msg2 = check_heartbeat_file(hb, now_epoch=12_000, max_age_seconds=720)
    assert not stale and "stale" in msg2


async def test_v6_review7_6_8_10_service_freeze_dec_bar_no_prescan_and_swap_safety(
    tmp_path: Path,
):
    """Review 7 #6, #8, #10: dec_bar freeze, no pre-exit scan, in_use & swap lock."""
    from dataclasses import replace

    import numpy as np

    from backend.library_match.v4_refs import V4PointItem
    from backend.library_match.v6_library import (
        build_v6_snapshot_streaming_to_disk,
        prune_old_v6_library_versions,
    )

    syms = [
        "LIVE-USDT-SWAP",
        "R1-USDT-SWAP",
        "R2-USDT-SWAP",
        "R3-USDT-SWAP",
        *[f"X{k}-USDT-SWAP" for k in range(10)],
    ]
    store = _build_synthetic_store(tmp_path / "st", syms, n_bars=680)
    t = np.arange(680, dtype=np.float64)
    for c in range(len(syms)):
        store.set_coin_slice(
            "account_ls_ratio", c, 0, (1.5 - 0.0005 * t).astype(np.float32)
        )
        store.set_coin_slice(
            "top_account_ls_ratio", c, 0, (1.4 - 0.0002 * t).astype(np.float32)
        )
        px = store.get_coin_series("close", c, 0, 680).copy()
        for b in range(540, 630):
            px[b] = np.float32(10.0 * math.exp(0.002 * (b - 500)))
        for fn in ("open", "high", "low", "close"):
            store.set_coin_slice(fn, c, 0, px)
        store.set_coin_slice(
            "spot_premium", c, 0, np.full(680, 0.002, dtype=np.float32)
        )

    dec_bar = 580
    entry_bar = 581
    # Make bar dec_bar-288 have distinct open=10.0 and bar entry_bar-288 open=12.5
    # so freezing at decision_bar vs entry_bar yields different frozen_base["open_0"]!
    first_dec = dec_bar - 288
    _set_field_val(store, "open", 0, first_dec, first_dec + 1, 10.0)
    _set_field_val(store, "open", 0, first_dec + 1, first_dec + 2, 12.5)
    # Distinct close at entry_bar so we verify pick price stays entry_bar's!
    _set_field_val(store, "close", 0, entry_bar, entry_bar + 1, 17.77)

    # Drop coin 0 in price + delta + oi on bar 583 -> back_below exit on bar 583!
    for fn in ("open", "high", "low", "close"):
        _scale_field(store, fn, 0, 583, 586, 0.70)
    _set_field_val(store, "delta_usd", 0, 583, 586, -2_000_000.0)
    _scale_field(store, "oi", 0, 583, 586, 0.75)
    _set_field_val(store, "basis_last", 0, 583, 586, -5.0)

    # Build a real on-disk snapshot dir so we can verify #10 mark_v6_version_in_use!
    lib_root = tmp_path / "lib"

    class _Cat:
        def points_as_of(self, ver_ep: int, st: Any):
            return [], [
                V4PointItem(
                    point_id=i,
                    ledger_id=100 + i,
                    cls=V4_CLS_GOOD,
                    point_kind=V4_PT_GOOD_RISING,
                    symbol=syms[i],
                    coin_idx=i,
                    point_bar=dec_bar,
                    point_epoch=st.idx_to_time(dec_bar),
                    post_end_bar=640,
                    post_end_epoch=st.idx_to_time(640),
                    known_at=st.idx_to_time(650),
                    cycle_id=100 + i,
                    top_zone_start=st.idx_to_time(630),
                    peak_epoch=st.idx_to_time(636),
                )
                for i in (1, 2, 3)
            ]

    rep1 = build_v6_snapshot_streaming_to_disk(
        "2027-01-01", store.idx_to_time(670), _Cat(), store, lib_root, n_threads=1
    )
    snap_disk = _make_snapshot_from_store(
        store,
        [
            (1, dec_bar, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 101, 630, "D"),
            (2, dec_bar, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 102, 630, "C"),
            (3, dec_bar, 640, V4_CLS_GOOD, V4_PT_GOOD_RISING, 103, 630, "S1"),
        ],
        t50_spot=1.5,
        t50_nospot=1.5,
        lag_tau=0.10,
    )
    snap_v1 = replace(snap_disk, version_bj="2027-01-01", snapshot_dir=rep1.output_dir)
    db = _InMemoryPicksDB()
    svc = LivePicksService(
        store=store,
        library_root=lib_root,
        heartbeat_path=tmp_path / "hb.json",
        snapshot=snap_v1,
    )
    # #10a: __init__ MUST write in_use.json protecting rep1.output_dir from pruning!
    in_use_path = lib_root / "in_use.json"
    assert in_use_path.exists()
    assert json.loads(in_use_path.read_text("utf-8"))["dir"] == rep1.output_dir.name
    # Build two newer versions and prune -> rep1's pt_raw.npy MUST still survive!
    build_v6_snapshot_streaming_to_disk(
        "2027-01-02", store.idx_to_time(670), _Cat(), store, lib_root, n_threads=1
    )
    build_v6_snapshot_streaming_to_disk(
        "2027-01-03", store.idx_to_time(670), _Cat(), store, lib_root, n_threads=1
    )
    prune_old_v6_library_versions(lib_root, keep_newest=2)
    assert (rep1.output_dir / "pt_raw.npy").exists()

    # Spy on which coin indices scan_bar sees on each bar (for #8)
    scanned_by_bar: dict[int, list[int]] = {}
    orig_scan = svc.matcher.scan_bar

    def _spy_scan(st, sn, cids, bidx, dt, **kw):
        scanned_by_bar[bidx] = list(cids)
        return orig_scan(st, sn, cids, bidx, dt, **kw)

    svc.matcher.scan_bar = _spy_scan  # type: ignore[method-assign]

    # Bar 579: mark WATCH
    await svc.run_scan(
        db,
        store.idx_to_time(dec_bar - 1),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert "LIVE-USDT-SWAP" in db.watches

    # Bar 580: confirm & buy LIVE -> pending
    s0 = await svc.run_scan(
        db,
        store.idx_to_time(dec_bar),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert s0.buy_symbols == ["LIVE-USDT-SWAP"]

    # Bar 581: pending fills -> entry_price is bar 581's close (17.77),
    # while frozen_base_json["open_0"] is bar 580-288's open (10.0, NOT 12.5)! (#6)
    await svc.run_scan(
        db,
        store.idx_to_time(entry_bar),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    pick = db.picks[1]
    assert pick["state"] == "holding"
    assert math.isclose(pick["entry_price"], 17.77, rel_tol=1e-4)
    assert math.isclose(pick["frozen_base_json"]["base_params"][0], 10.0, rel_tol=1e-4)

    # Bar 582 (H=2): holds
    await svc.run_scan(
        db,
        store.idx_to_time(582),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert db.picks[1]["state"] == "holding"

    # Bar 583 (H=3): back_below exit_signal!
    # #8: LIVE MUST NOT be scanned on bar 583, and record_exit MUST NOT fire yet!
    s3 = await svc.run_scan(
        db,
        store.idx_to_time(583),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert s3.exit_symbols == ["LIVE-USDT-SWAP"]
    assert 0 not in scanned_by_bar.get(583, [])
    assert "LIVE-USDT-SWAP" not in db.symbol_state

    # Bar 584: make bar 584 missing for LIVE (while 10 other coins keep >=90% cov)
    # so exit_bar stays NULL (pending exit fill).
    # #8: LIVE MUST STILL NOT be scanned while state=='left' & exit_bar is None!
    _set_field_val(store, "bar_present", 0, 584, 585, 0)
    await svc.run_scan(
        db,
        store.idx_to_time(584),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=[
            "LIVE-USDT-SWAP",
            *[f"X{k}-USDT-SWAP" for k in range(10)],
        ],
        collection_modes_override=[],
    )
    assert 0 not in scanned_by_bar.get(584, [])
    assert db.picks[1]["exit_bar"] is None
    assert "LIVE-USDT-SWAP" not in db.symbol_state

    # Bar 585: exit fills! record_exit runs with seen_not_buy_since_exit == False,
    # and LIVE is NOT scanned on the exit-fill bar itself (give bar 585 a 2nd coin)!
    await svc.run_scan(
        db,
        store.idx_to_time(585),
        skip_wait=True,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP", "X0-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert db.picks[1]["exit_bar"] is not None
    assert 0 not in scanned_by_bar.get(585, [])
    assert "LIVE-USDT-SWAP" not in db.watches
    assert db.symbol_state["LIVE-USDT-SWAP"]["seen_not_buy_since_exit"] is False

    # #10b: Concurrent snapshot swap during wait_for_bar_ready -> scan MUST write
    # the NEW library_version ("2027-01-02"), never the stale pre-wait "2027-01-01"!
    snap_v2 = replace(snap_v1, version_bj="2027-01-02")

    async def _wait_and_swap(*args: Any, **kwargs: Any):
        async with svc._snapshot_lock:
            svc.snapshot = snap_v2
        return 1.0, 1

    svc.wait_for_bar_ready = _wait_and_swap  # type: ignore[method-assign]
    s6 = await svc.run_scan(
        db,
        store.idx_to_time(586),
        skip_wait=False,
        refresh_store=False,
        active_symbols_override=["LIVE-USDT-SWAP"],
        collection_modes_override=[],
    )
    assert s6.library_version == "2027-01-02"
    scan_row = db.scans[datetime.fromtimestamp(store.idx_to_time(586), tz=UTC)]
    assert scan_row["library_version"] == "2027-01-02"
    _ = DECISION_DELAY_SEC
