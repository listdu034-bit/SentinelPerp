"""Unit tests for day-file MarketStore, OI shift, revisions, streaming & pruning."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from backend.library_match.constants import (
    BAR_SEC,
    BARS_PER_DAY,
    CLS_CONTINUE_RISE,
    DECISION_DELAY_SEC,
    OI_SHIFT_END,
    OI_SHIFT_START,
    UTC,
)
from backend.library_match.dist import preweight_g7
from backend.library_match.library import (
    BIG_ARRAY_FILES,
    LibrarySnapshot,
    TransformCache,
    mark_version_in_use,
    prune_old_library_versions,
    read_current_version_dir,
)
from backend.library_match.refs import ReferenceItem
from backend.library_match.store import MarketStore
from backend.library_match.transform import (
    MAX_MISSING_BARS,
    WINDOW_BARS,
    extract_window_577_checked,
)


def _row(
    symbol: str,
    epoch: int,
    *,
    close: float = 10.0,
    oi: float = 1000.0,
    oi_status: str = "VALID",
    vol: float = 50_000.0,
    trade_status: str = "VALID",
    spot_status: str = "VALID",
    spot_vol: float = 20_000.0,
    acc_ls: float = 1.2,
    acc_known_at: int | None = None,
    updated_at: int | None = None,
) -> dict[str, Any]:
    dt = datetime.fromtimestamp(epoch, tz=UTC)
    ka = epoch + 300 if acc_known_at is None else acc_known_at
    upd = epoch + 305 if updated_at is None else updated_at
    return {
        "symbol": symbol,
        "time": dt,
        "open": close * 0.999,
        "high": close * 1.005,
        "low": close * 0.995,
        "close": close,
        "volume_usd": vol,
        "delta_usd": vol * 0.1,
        "trade_count": 100.0,
        "avg_trade_size_usd": vol / 100.0,
        "trade_status": trade_status,
        "oi": oi,
        "oi_status": oi_status,
        "funding_rate": 0.0001,
        "funding_interval_hours": 8.0,
        "funding_status": "VALID",
        "basis_mark_index_bps_avg": 2.0,
        "basis_mark_index_bps_last": 2.1,
        "basis_mark_index_bps_min": 1.0,
        "basis_mark_index_bps_max": 3.0,
        "basis_status": "VALID",
        "account_ls_ratio": acc_ls,
        "account_ls_known_at": datetime.fromtimestamp(ka, tz=UTC),
        "top_position_ls_ratio": 1.3,
        "top_position_ls_known_at": datetime.fromtimestamp(ka, tz=UTC),
        "top_account_ls_ratio": 1.25,
        "top_account_ls_known_at": datetime.fromtimestamp(ka, tz=UTC),
        "spot_status": spot_status,
        "spot_volume_usd": spot_vol,
        "spot_delta_usd": spot_vol * 0.05,
        "spot_trades": 50.0,
        "spot_share": 0.3,
        "spot_premium": 0.001,
        "updated_at": datetime.fromtimestamp(upd, tz=UTC),
    }


def test_day_file_store_writes_only_changed_days_and_handles_listings(
    tmp_path: Path,
) -> None:
    """Review 1 #3 & #4: day files write ONLY changed days, 0 bytes if unchanged."""
    t0 = 1797811200  # 2026-12-21 00:00 UTC
    store = MarketStore.empty(tmp_path / "m5", t0_epoch=t0)

    # Day 0: AAA and BBB
    rows_d0 = [
        _row("AAA-USDT-SWAP", t0 + i * BAR_SEC, close=10.0 + i) for i in range(10)
    ] + [_row("BBB-USDT-SWAP", t0 + i * BAR_SEC, close=20.0 + i) for i in range(10)]
    u1 = store.apply_rows(rows_d0)
    assert u1.new_symbols == ["AAA-USDT-SWAP", "BBB-USDT-SWAP"]
    days_w1, bytes_w1 = store.save_dirty(reload_mmap=True)
    assert days_w1 == ["2026-12-21"] and bytes_w1 > 0
    d0_path = tmp_path / "m5" / "days" / "2026-12-21" / "f32.npy"
    d0_mtime_before = d0_path.stat().st_mtime_ns

    # Re-applying identical rows writes 0 days & 0 bytes!
    u_same = store.apply_rows(rows_d0)
    assert u_same.cells_changed == 0 and u_same.dirty_disk is False
    days_w0, bytes_w0 = store.save_dirty(reload_mmap=True)
    assert days_w0 == [] and bytes_w0 == 0

    # Day 1: new listing CCC + BBB (AAA delisted); day 0 file is NOT rewritten!
    loaded = MarketStore.load_consistent(tmp_path / "m5", mmap=True)
    d1_ep = t0 + BARS_PER_DAY * BAR_SEC
    rows_d1 = [
        _row("BBB-USDT-SWAP", d1_ep + i * BAR_SEC, close=30.0 + i) for i in range(5)
    ] + [_row("CCC-USDT-SWAP", d1_ep + i * BAR_SEC, close=5.0 + i) for i in range(5)]
    u2 = loaded.apply_rows(rows_d1)
    assert u2.new_symbols == ["CCC-USDT-SWAP"]
    days_w2, _ = loaded.save_dirty(reload_mmap=True)
    assert days_w2 == ["2026-12-22"]
    assert (
        (tmp_path / "m5" / "days" / "2026-12-21" / "f32.npy").stat().st_mtime_ns
        == d0_mtime_before
    )
    assert loaded.sym_to_idx["AAA-USDT-SWAP"] == 0
    assert loaded.sym_to_idx["CCC-USDT-SWAP"] == 2
    assert loaded.get_bar_present(0, 9) == 1
    assert loaded.get_bar_present(0, BARS_PER_DAY) == 0
    assert loaded.get_bar_present(2, 9) == 0
    assert loaded.get_bar_present(2, BARS_PER_DAY) == 1


def test_store_oi_shift_strictly_bounded_and_boundary_nan(tmp_path: Path) -> None:
    """OI shift applies ONLY on [OI_SHIFT_START, OI_SHIFT_END) and boundary is NaN."""
    t0 = OI_SHIFT_END - BARS_PER_DAY * BAR_SEC  # 2026-12-20 00:00 UTC
    store = MarketStore.empty(tmp_path / "m5", t0_epoch=t0)
    # 3 bars before OI_SHIFT_END (285, 286, 287) + 3 bars after (288, 289, 290)
    base_b = BARS_PER_DAY - 3
    rows = [
        _row("AAA-USDT-SWAP", t0 + (base_b + i) * BAR_SEC, oi=100.0 * (i + 1))
        for i in range(6)
    ]
    store.apply_rows(rows)
    assert store.get_float("oi", 0, base_b + 0) == pytest.approx(200.0)
    assert store.get_float("oi", 0, base_b + 1) == pytest.approx(300.0)
    assert np.isnan(store.get_float("oi", 0, base_b + 2))  # 2026-12-20 23:55 NaN
    assert store.get_float("oi", 0, base_b + 3) == pytest.approx(400.0)
    assert store.get_float("oi", 0, base_b + 4) == pytest.approx(500.0)
    assert store.get_float("oi", 0, base_b + 5) == pytest.approx(600.0)

    # Refreshing post-boundary rows later must NOT re-shift historical OI
    store.apply_rows([_row("AAA-USDT-SWAP", t0 + (base_b + 4) * BAR_SEC, oi=555.0)])
    assert store.get_float("oi", 0, base_b + 0) == pytest.approx(200.0)
    assert np.isnan(store.get_float("oi", 0, base_b + 2))
    assert store.get_float("oi", 0, base_b + 4) == pytest.approx(555.0)
    assert OI_SHIFT_START == 1794787200 and OI_SHIFT_END == 1797811200


def test_ratio_known_at_spot_zero_median_zero_and_heavy_gaps(tmp_path: Path) -> None:
    """Verify audited transform edge cases: known_at, spot ZERO, med==0, gaps."""
    t0 = 1797811200
    n_bars = WINDOW_BARS + 5
    store = MarketStore.empty(tmp_path / "m5", t0_epoch=t0)
    rows = []
    end_b = WINDOW_BARS - 1
    end_ep = t0 + end_b * BAR_SEC
    for i in range(n_bars):
        ep = t0 + i * BAR_SEC
        ka = ep + 9999 if i == end_b else ep + 300
        rows.append(
            _row(
                "SPOTZ-USDT-SWAP",
                ep,
                spot_status="ZERO" if i == end_b else "VALID",
                spot_vol=0.0 if i == end_b else 1000.0,
                acc_known_at=ka,
            )
        )
        rows.append(
            _row(
                "MEDZ-USDT-SWAP",
                ep,
                vol=0.0 if i < 400 else 100.0,
                trade_status="ZERO" if i < 400 else "VALID",
            )
        )
        if not (20 <= i < 20 + MAX_MISSING_BARS + 1):
            rows.append(_row("GAPPY-USDT-SWAP", ep))
    store.apply_rows(rows)

    w0, r0 = extract_window_577_checked(
        store,
        store.sym_to_idx["SPOTZ-USDT-SWAP"],
        end_b,
        decision_time=end_ep + DECISION_DELAY_SEC,
    )
    assert w0 is not None and r0 == "ok"
    assert w0.has_spot is True
    assert ((int(w0.valid_mask[-1]) >> 17) & 1) == 0
    assert ((int(w0.valid_mask[-2]) >> 17) & 1) == 1

    w1, r1 = extract_window_577_checked(
        store, store.sym_to_idx["MEDZ-USDT-SWAP"], end_b
    )
    assert w1 is not None and r1 == "ok"
    assert np.all(np.isnan(w1.features[:, 5]))
    assert np.all(np.isnan(w1.features[:, 9]))

    w2, r2 = extract_window_577_checked(
        store, store.sym_to_idx["GAPPY-USDT-SWAP"], end_b
    )
    assert w2 is None and r2 == "heavy_gaps"


async def test_scan_refresh_only_queries_2h_and_daily_sweep_revises_old(
    tmp_path: Path,
) -> None:
    """Review 1 #2: 5m scan queries ONLY last 2h; daily sweep catches old revisions."""
    t0 = 1797811200
    n_bars = WINDOW_BARS + 40
    store = MarketStore.empty(tmp_path / "m5", t0_epoch=t0)
    init_rows = [
        _row("AAA-USDT-SWAP", t0 + i * BAR_SEC, close=10.0 + 0.01 * i)
        for i in range(n_bars)
    ]
    store.apply_rows(init_rows)
    store.save_dirty(reload_mmap=True)
    tcache = TransformCache(store)
    ref_bar = WINDOW_BARS - 1
    assert tcache.get_window(0, ref_bar) is not None

    scan_bar_ep = t0 + (n_bars - 1) * BAR_SEC
    old_revised_ep = t0 + 10 * BAR_SEC
    queries: list[tuple[str, tuple[Any, ...]]] = []

    class _FakeDB:
        @asynccontextmanager
        async def transaction(self, readonly: bool = False):
            yield self

        async def execute(self, sql: str, *args: Any) -> None:
            return None

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            queries.append((sql, args))
            t_lo, t_hi = args[0], args[1]
            out = []
            lo_ep = int(t_lo.timestamp())
            hi_ep = int(t_hi.timestamp())
            if lo_ep <= scan_bar_ep < hi_ep:
                out.append(_row("AAA-USDT-SWAP", scan_bar_ep, close=25.0))
            if lo_ep <= old_revised_ep < hi_ep:
                out.append(_row("AAA-USDT-SWAP", old_revised_ep, close=99.5))
            return out

    # 1) Live 5m refresh must ONLY issue ONE 2h range query (never updated_at scan!)
    upd = await store.refresh_before_scan(_FakeDB(), scan_bar_ep, lookback_hours=2)
    assert len(queries) == 1
    assert "updated_at >" not in queries[0][0]
    assert store.get_close(0, n_bars - 1) == pytest.approx(25.0)
    assert len(upd.days_written) == 1

    # 2) Daily low-priority revision sweep checks past days one day per query
    queries.clear()
    sweep = await store.sync_revisions_day_by_day(
        _FakeDB(), before_epoch=scan_bar_ep, pause_seconds=0.0
    )
    assert len(queries) >= 2
    assert store.get_close(0, 10) == pytest.approx(99.5)
    assert ("AAA-USDT-SWAP", old_revised_ep) in sweep.revised_old_bars
    assert tcache.invalidate_bars(sweep.revised_old_bars) >= 0


def test_streaming_build_and_library_retention_pruning(tmp_path: Path) -> None:
    """Review 1 #5 & #6: streaming mmap build + keep newest 2 & in-use versions."""
    t0 = 1797811200
    n_bars = WINDOW_BARS + 10
    store = MarketStore.empty(tmp_path / "m5", t0_epoch=t0)
    rows = [
        _row("BBB-USDT-SWAP", t0 + i * BAR_SEC, close=10.0 + 0.01 * i)
        for i in range(n_bars)
    ]
    store.apply_rows(rows)
    store.save_dirty(reload_mmap=True)
    bidx = WINDOW_BARS - 1
    ep = store.idx_to_time(bidx)

    lib_root = tmp_path / "library"
    # Create an unrelated directory that MUST NEVER be touched by pruning
    foreign_dir = lib_root / "foreign_dir"
    foreign_dir.mkdir(parents=True)
    (foreign_dir / "ref_raw.npy").write_bytes(b"keep-me")

    class _Cat:
        def __init__(self, item: ReferenceItem):
            self._item = item

        def as_of(self, version_epoch: int) -> list[ReferenceItem]:
            return [self._item]

    item = ReferenceItem(
        ref_id=0,
        cls=CLS_CONTINUE_RISE,
        symbol="BBB-USDT-SWAP",
        coin_idx=0,
        bar_idx=bidx,
        epoch=ep,
        known_at=ep,
        tag="主升_mid",
    )

    # Build 4 daily versions sequentially via streaming mmap builder
    dirs = []
    for day_i in range(4):
        v_bj = f"2027-01-0{day_i + 1}"
        v_ep = ep + DECISION_DELAY_SEC + day_i * 86400
        d = LibrarySnapshot.build_streaming_to_disk(
            v_bj, v_ep, _Cat(item), store, lib_root
        )
        dirs.append(d)
        if day_i == 0:
            # Mark version 1 as actively mapped in use by scanner!
            mark_version_in_use(lib_root, d)

    # After 4 versions: newest 2 (dirs[2], dirs[3]) + in-use (dirs[0]) keep big .npy;
    # dirs[1] has big .npy deleted while manifest.json & items.json stay intact!
    for keep_d in (dirs[0], dirs[2], dirs[3]):
        assert (keep_d / "ref_raw.npy").exists()
        assert (keep_d / "manifest.json").exists()
        assert (keep_d / "items.json").exists()
    for fname in BIG_ARRAY_FILES:
        assert not (dirs[1] / fname).exists()
    assert (dirs[1] / "manifest.json").exists()
    assert (dirs[1] / "items.json").exists()
    # Unrelated directory without our manifest is completely untouched
    assert (foreign_dir / "ref_raw.npy").exists()

    # Once scanner switches in-use to dirs[3], dirs[0] gets pruned on next prune call
    mark_version_in_use(lib_root, dirs[3])
    pruned = prune_old_library_versions(lib_root, keep_newest=2)
    assert dirs[0].name in pruned
    assert not (dirs[0] / "ref_raw.npy").exists()
    assert (dirs[0] / "manifest.json").exists() and (dirs[0] / "items.json").exists()

    # Verify latest version loads via read-only mmap & remaps new coin_idx
    found = read_current_version_dir(lib_root)
    assert found == ("2027-01-04", dirs[3])
    loaded = LibrarySnapshot.load_mmap(
        dirs[3], {"NEW0-USDT-SWAP": 0, "BBB-USDT-SWAP": 5}, t0
    )
    assert not loaded.ref_raw.flags.writeable
    assert not loaded.ref_w7.flags.writeable
    assert int(loaded.ref_coins[0]) == 5
    # Verify preweight_g7 consistency
    win, _ = extract_window_577_checked(store, 0, bidx)
    assert win is not None
    assert np.allclose(loaded.ref_w7[0], preweight_g7(win.features), atol=1e-6)
