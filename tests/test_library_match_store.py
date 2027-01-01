"""Unit tests for day-file MarketStore, OI shift, revisions, streaming & pruning."""

from __future__ import annotations

import multiprocessing as mp
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from backend.library_match.constants import (
    BAR_SEC,
    BARS_PER_DAY,
    CLS_CONTINUE_RISE,
    DECISION_DELAY_SEC,
    MISSING_LAG,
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
from backend.library_match.store import (
    FLOAT_INDEX,
    N_FLAG_FIELDS,
    N_FLOAT_FIELDS,
    N_LAG_FIELDS,
    MarketStore,
    StoreUpdateResult,
    _same_f32,
    _to_epoch,
    _to_float,
)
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
        tmp_path / "m5" / "days" / "2026-12-21" / "f32.npy"
    ).stat().st_mtime_ns == d0_mtime_before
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

    # MEDZ-USDT-SWAP: med_vol == 0 masks channel 5 (perp turnover) even though
    # channel 8 (delta/vol = 0.0) is finite -> rejected under core-channel rule!
    w1, r1 = extract_window_577_checked(
        store, store.sym_to_idx["MEDZ-USDT-SWAP"], end_b
    )
    assert w1 is None and r1 == "incomplete:trades"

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


# --- Reference per-row oracle (kept strictly inside tests) ---


def _recompute_oi_shift_reference(
    store: MarketStore, touched_days: set[int], touched_coins: set[int]
) -> None:
    """Original per-row OI shift oracle on [OI_SHIFT_START, OI_SHIFT_END)."""
    i_start = (OI_SHIFT_START - store.t0_epoch) // BAR_SEC
    i_end = (OI_SHIFT_END - store.t0_epoch) // BAR_SEC
    if i_end <= i_start or not touched_days or not touched_coins:
        return
    oi_col = FLOAT_INDEX["oi"]
    affected_days: set[int] = set()
    for d in touched_days:
        if store._day_overlaps_oi_shift(d):
            affected_days.add(d)
        if d > 0 and store._day_overlaps_oi_shift(d - 1):
            affected_days.add(d - 1)

    for d in sorted(affected_days):
        d_lo_bar = d * BARS_PER_DAY
        d_hi_bar = d_lo_bar + BARS_PER_DAY
        if d_hi_bar <= i_start or d_lo_bar >= i_end:
            continue
        blk = store._get_or_create_day(d, writable=True)
        assert blk.oi_raw is not None
        nxt_blk = store._load_day_if_exists(d + 1)
        for c in touched_coins:
            if c >= blk.f32.shape[0]:
                continue
            for off in range(BARS_PER_DAY):
                b = d_lo_bar + off
                if b < i_start or b >= i_end:
                    continue
                if b == i_end - 1:
                    new_val = np.float32(np.nan)
                elif off + 1 < BARS_PER_DAY:
                    new_val = blk.oi_raw[c, off + 1]
                elif (
                    nxt_blk is not None
                    and nxt_blk.oi_raw is not None
                    and c < nxt_blk.oi_raw.shape[0]
                ):
                    new_val = nxt_blk.oi_raw[c, 0]
                else:
                    new_val = np.float32(np.nan)
                if not _same_f32(float(blk.f32[c, off, oi_col]), float(new_val)):
                    blk.f32[c, off, oi_col] = new_val
                    blk.dirty = True


def _apply_rows_reference(
    store: MarketStore,
    rows: Sequence[Mapping[str, Any]],
    *,
    track_revised_before_epoch: int | None = None,
) -> StoreUpdateResult:
    """Original audited per-row apply_rows oracle (kept only in tests)."""
    result = StoreUpdateResult()
    if not rows:
        return result

    parsed: list[tuple[str, int, Mapping[str, Any]]] = []
    max_bar_idx = store.n_bars - 1
    seen_syms: set[str] = set()
    for row in rows:
        ep = _to_epoch(row["time"])
        if ep is None:
            continue
        bidx = store.time_to_idx(ep)
        if bidx < 0:
            continue
        sym = str(row["symbol"])
        seen_syms.add(sym)
        if bidx > max_bar_idx:
            max_bar_idx = bidx
        upd = _to_epoch(row.get("updated_at")) if hasattr(row, "get") else None
        if upd is not None and (
            result.max_updated_at_epoch is None or upd > result.max_updated_at_epoch
        ):
            result.max_updated_at_epoch = upd
        parsed.append((sym, bidx, row))

    if not parsed:
        return result

    new_syms = sorted(s for s in seen_syms if s not in store.sym_to_idx)
    for s in new_syms:
        store.sym_to_idx[s] = len(store.symbols)
        store.symbols.append(s)
    result.new_symbols = new_syms
    if max_bar_idx + 1 > int(store.meta.get("n_bars") or 0):
        store.meta["n_bars"] = max_bar_idx + 1
    store.meta["n_coins"] = store.n_coins

    i_start = (OI_SHIFT_START - store.t0_epoch) // BAR_SEC
    i_end = (OI_SHIFT_END - store.t0_epoch) // BAR_SEC
    shift_days_touched: set[int] = set()
    shift_coins_touched: set[int] = set()

    by_day: dict[int, list[tuple[str, int, Mapping[str, Any]]]] = {}
    for item in parsed:
        by_day.setdefault(item[1] // BARS_PER_DAY, []).append(item)

    new_f = np.empty(N_FLOAT_FIELDS, dtype=np.float32)
    new_l = np.empty(N_LAG_FIELDS, dtype=np.int32)
    new_g = np.empty(N_FLAG_FIELDS, dtype=np.uint8)

    for d_idx, day_rows in by_day.items():
        blk = store._load_day_if_exists(d_idx)
        for sym, bidx, row in day_rows:
            c = store.sym_to_idx[sym]
            off = bidx % BARS_PER_DAY
            bar_t = store.idx_to_time(bidx)

            for col_i, col in enumerate(("open", "high", "low", "close")):
                v = _to_float(row[col])
                new_f[col_i] = np.float32(v) if (np.isfinite(v) and v > 0) else np.nan
            new_g[0] = np.uint8(1 if np.isfinite(new_f[3]) else 0)

            oi_ok = str(row["oi_status"] or "") == "VALID"
            oi_v = _to_float(row["oi"])
            oi_clean = (
                np.float32(oi_v)
                if (oi_ok and np.isfinite(oi_v) and oi_v > 0)
                else np.nan
            )
            in_oi_shift = i_start <= bidx < i_end
            new_f[4] = np.float32(np.nan) if in_oi_shift else oi_clean

            tstat = str(row["trade_status"] or "")
            t_valid = tstat in ("VALID", "ZERO")
            t_zero = tstat == "ZERO"

            vol_v = _to_float(row["volume_usd"])
            new_f[5] = (
                np.float32(0.0)
                if t_zero
                else (
                    np.float32(vol_v)
                    if (t_valid and np.isfinite(vol_v) and vol_v >= 0)
                    else np.nan
                )
            )
            tc_v = _to_float(row["trade_count"])
            new_f[6] = (
                np.float32(0.0)
                if t_zero
                else (
                    np.float32(tc_v)
                    if (t_valid and np.isfinite(tc_v) and tc_v >= 0)
                    else np.nan
                )
            )
            ats_v = _to_float(row["avg_trade_size_usd"])
            new_f[7] = (
                np.float32(ats_v)
                if (tstat == "VALID" and np.isfinite(ats_v) and ats_v >= 0)
                else np.nan
            )
            del_v = _to_float(row["delta_usd"])
            new_f[8] = (
                np.float32(0.0)
                if t_zero
                else (np.float32(del_v) if (t_valid and np.isfinite(del_v)) else np.nan)
            )

            f_ok = str(row["funding_status"] or "") == "VALID"
            fr_v = _to_float(row["funding_rate"])
            new_f[9] = np.float32(fr_v) if (f_ok and np.isfinite(fr_v)) else np.nan
            fi_v = _to_float(row["funding_interval_hours"])
            new_f[10] = (
                np.float32(fi_v)
                if (f_ok and np.isfinite(fi_v) and fi_v > 0)
                else np.nan
            )

            b_ok = str(row["basis_status"] or "") == "VALID"
            for bi, src in enumerate(
                (
                    "basis_mark_index_bps_avg",
                    "basis_mark_index_bps_last",
                    "basis_mark_index_bps_min",
                    "basis_mark_index_bps_max",
                ),
                start=11,
            ):
                bv = _to_float(row[src])
                new_f[bi] = np.float32(bv) if (b_ok and np.isfinite(bv)) else np.nan

            for li, (val_col, ka_col) in enumerate(
                (
                    ("account_ls_ratio", "account_ls_known_at"),
                    ("top_position_ls_ratio", "top_position_ls_known_at"),
                    ("top_account_ls_ratio", "top_account_ls_known_at"),
                )
            ):
                rv = _to_float(row[val_col])
                ka = _to_epoch(row[ka_col])
                if np.isfinite(rv) and rv > 0 and ka is not None:
                    new_f[15 + li] = np.float32(rv)
                    new_l[li] = np.int32(
                        max(-1_000_000, min(1_999_999_999, int(ka - bar_t)))
                    )
                else:
                    new_f[15 + li] = np.nan
                    new_l[li] = MISSING_LAG

            sstat = str(row["spot_status"] or "")
            s_valid = sstat in ("VALID", "ZERO")
            s_zero = sstat == "ZERO"
            new_g[1] = np.uint8(1 if s_valid else (0 if sstat == "NO_SPOT_PAIR" else 2))
            svol = _to_float(row["spot_volume_usd"])
            new_f[18] = (
                np.float32(0.0)
                if s_zero
                else (
                    np.float32(svol)
                    if (s_valid and np.isfinite(svol) and svol >= 0)
                    else np.nan
                )
            )
            stc = _to_float(row["spot_trades"])
            new_f[19] = (
                np.float32(0.0)
                if s_zero
                else (
                    np.float32(stc)
                    if (s_valid and np.isfinite(stc) and stc >= 0)
                    else np.nan
                )
            )
            sdel = _to_float(row["spot_delta_usd"])
            new_f[20] = (
                np.float32(0.0)
                if s_zero
                else (np.float32(sdel) if (s_valid and np.isfinite(sdel)) else np.nan)
            )
            for si, col in enumerate(("spot_share", "spot_premium"), start=21):
                sv = _to_float(row[col])
                new_f[si] = np.float32(sv) if (s_valid and np.isfinite(sv)) else np.nan

            row_changed = False
            if blk is None or c >= blk.f32.shape[0]:
                row_changed = True
            else:
                old_f = blk.f32[c, off]
                old_l = blk.lag[c, off]
                old_g = blk.flg[c, off]
                for fi in range(N_FLOAT_FIELDS):
                    if in_oi_shift and fi == 4:
                        continue
                    if not _same_f32(float(old_f[fi]), float(new_f[fi])):
                        row_changed = True
                        break
                if not row_changed and (
                    not np.array_equal(old_l, new_l) or not np.array_equal(old_g, new_g)
                ):
                    row_changed = True
                if in_oi_shift and not row_changed:
                    old_raw = (
                        float(blk.oi_raw[c, off])
                        if blk.oi_raw is not None
                        else float("nan")
                    )
                    if not _same_f32(old_raw, float(oi_clean)):
                        row_changed = True

            if not row_changed:
                continue

            if blk is None:
                blk = store._get_or_create_day(d_idx, writable=True)
            else:
                blk.ensure_writable(store.n_coins)
                if store._day_overlaps_oi_shift(d_idx) and blk.oi_raw is None:
                    blk.oi_raw = np.array(blk.f32[:, :, 4], dtype=np.float32, copy=True)

            if in_oi_shift:
                assert blk.oi_raw is not None
                blk.oi_raw[c, off] = oi_clean
                shift_days_touched.add(d_idx)
                shift_coins_touched.add(c)
                old_oi_shifted = blk.f32[c, off, 4]
                blk.f32[c, off] = new_f
                blk.f32[c, off, 4] = old_oi_shifted
            else:
                blk.f32[c, off] = new_f
            blk.lag[c, off] = new_l
            blk.flg[c, off] = new_g
            blk.dirty = True
            result.cells_changed += 1
            if (
                track_revised_before_epoch is not None
                and bar_t < track_revised_before_epoch
            ):
                result.revised_old_bars.append((sym, bar_t))

    if shift_days_touched and shift_coins_touched:
        _recompute_oi_shift_reference(store, shift_days_touched, shift_coins_touched)

    result.rows_applied = len(parsed)
    result.dirty_disk = any(b.dirty for b in store._days.values()) or bool(new_syms)
    if result.max_updated_at_epoch is not None:
        prev_u = store.meta.get("last_updated_at_epoch")
        if prev_u is None or result.max_updated_at_epoch > int(prev_u):
            store.meta["last_updated_at_epoch"] = int(result.max_updated_at_epoch)
    return result


def _assert_f32_bit_identical(a: np.ndarray, b: np.ndarray) -> None:
    assert a.shape == b.shape and a.dtype == b.dtype == np.float32
    a_nan = np.isnan(a)
    b_nan = np.isnan(b)
    assert np.array_equal(a_nan, b_nan)
    fin = ~a_nan
    assert np.array_equal(a[fin].view(np.uint32), b[fin].view(np.uint32))


def _assert_stores_bit_identical(s_vec: MarketStore, s_ref: MarketStore) -> None:
    assert s_vec.symbols == s_ref.symbols
    assert s_vec.n_bars == s_ref.n_bars
    assert s_vec.n_coins == s_ref.n_coins
    assert sorted(s_vec._days.keys()) == sorted(s_ref._days.keys())
    for d in sorted(s_ref._days.keys()):
        bv = s_vec._days[d]
        br = s_ref._days[d]
        assert bv.dirty == br.dirty
        _assert_f32_bit_identical(bv.f32, br.f32)
        assert np.array_equal(bv.lag, br.lag)
        assert np.array_equal(bv.flg, br.flg)
        assert (bv.oi_raw is None) == (br.oi_raw is None)
        if bv.oi_raw is not None and br.oi_raw is not None:
            _assert_f32_bit_identical(bv.oi_raw, br.oi_raw)


def _make_random_row(
    rng: np.random.Generator,
    sym: str,
    epoch: int | None,
    *,
    time_mode: str = "int",
) -> dict[str, Any]:
    def _rval(allow_neg: bool = False, allow_zero: bool = True) -> Any:
        kind = int(rng.integers(0, 12))
        if kind == 0:
            return None
        if kind == 1:
            return float("nan")
        if kind == 2:
            return float("inf")
        if kind == 3:
            return 0.0 if allow_zero else -1.5
        if kind == 4:
            return -float(rng.uniform(0.1, 100.0)) if allow_neg else -0.01
        if kind == 5:
            return Decimal(f"{float(rng.uniform(0.5, 50.0)):.4f}")
        if kind == 6:
            return "bad"
        v = float(rng.uniform(0.01, 5000.0))
        return -v if (allow_neg and rng.random() < 0.4) else v

    def _rtime(ep: int | None) -> Any:
        if ep is None:
            return None
        if time_mode == "dt":
            return datetime.fromtimestamp(ep, tz=UTC)
        if time_mode == "iso":
            return datetime.fromtimestamp(ep, tz=UTC).isoformat()
        return int(ep)

    statuses_all = ["VALID", "ZERO", "MISSING", "NO_SPOT_PAIR", None, "", "OTHER"]
    statuses_v = ["VALID", "MISSING", None, ""]
    base_ep = 1797811200 if epoch is None else epoch

    def _rka() -> Any:
        k = int(rng.integers(0, 5))
        if k == 0:
            return None
        off = int(rng.choice([-2_000_000, -100, 0, 300, 3600, 2_500_000_000]))
        return _rtime(base_ep + off)

    return {
        "symbol": sym,
        "time": _rtime(epoch),
        "open": _rval(),
        "high": _rval(),
        "low": _rval(),
        "close": _rval(),
        "volume_usd": _rval(allow_neg=False),
        "delta_usd": _rval(allow_neg=True),
        "trade_count": _rval(allow_neg=False),
        "avg_trade_size_usd": _rval(allow_neg=False),
        "trade_status": statuses_all[int(rng.integers(0, 5))],
        "oi": _rval(),
        "oi_status": statuses_v[int(rng.integers(0, len(statuses_v)))],
        "funding_rate": _rval(allow_neg=True),
        "funding_interval_hours": _rval(),
        "funding_status": statuses_v[int(rng.integers(0, len(statuses_v)))],
        "basis_mark_index_bps_avg": _rval(allow_neg=True),
        "basis_mark_index_bps_last": _rval(allow_neg=True),
        "basis_mark_index_bps_min": _rval(allow_neg=True),
        "basis_mark_index_bps_max": _rval(allow_neg=True),
        "basis_status": statuses_v[int(rng.integers(0, len(statuses_v)))],
        "account_ls_ratio": _rval(),
        "account_ls_known_at": _rka(),
        "top_position_ls_ratio": _rval(),
        "top_position_ls_known_at": _rka(),
        "top_account_ls_ratio": _rval(),
        "top_account_ls_known_at": _rka(),
        "spot_status": statuses_all[int(rng.integers(0, len(statuses_all)))],
        "spot_volume_usd": _rval(allow_neg=False),
        "spot_delta_usd": _rval(allow_neg=True),
        "spot_trades": _rval(allow_neg=False),
        "spot_share": _rval(allow_neg=True),
        "spot_premium": _rval(allow_neg=True),
        "updated_at": _rtime(base_ep + int(rng.integers(1, 500)))
        if rng.random() > 0.1
        else None,
    }


def test_vectorized_apply_rows_matches_per_row_oracle_bit_for_bit(
    tmp_path: Path,
) -> None:
    """Bit-for-bit parity between vectorized apply_rows and per-row oracle."""
    rng = np.random.default_rng(20261221)
    # Start 2 days before OI_SHIFT_END so days 0,1 are in shift & day 2 is post-shift
    t0 = OI_SHIFT_END - 2 * BARS_PER_DAY * BAR_SEC  # 2026-12-19 00:00 UTC
    s_vec = MarketStore.empty(tmp_path / "vec", t0_epoch=t0)
    s_ref = MarketStore.empty(tmp_path / "ref", t0_epoch=t0)

    # Batch 1: 3 days spanning OI shift, day boundary (287->288), boundary bar
    # 2026-12-20 23:55 (bar 575), post-shift day 2, plus None & pre-t0 timestamps.
    syms_b1 = ["AAA-USDT-SWAP", "BBB-USDT-SWAP", "CCC-USDT-SWAP"]
    bars_b1 = (
        list(range(0, 12))
        + list(range(BARS_PER_DAY - 4, BARS_PER_DAY + 4))
        + list(range(2 * BARS_PER_DAY - 5, 2 * BARS_PER_DAY + 6))
    )
    batch1: list[dict[str, Any]] = [
        _make_random_row(rng, "IGNORED-USDT-SWAP", None),
        _make_random_row(rng, "IGNORED-USDT-SWAP", t0 - BAR_SEC),
    ]
    for b in bars_b1:
        for sym in syms_b1:
            batch1.append(_make_random_row(rng, sym, t0 + b * BAR_SEC, time_mode="int"))
    rng.shuffle(batch1)  # type: ignore[arg-type]

    r_vec1 = s_vec.apply_rows(batch1)
    r_ref1 = _apply_rows_reference(s_ref, batch1)
    assert r_vec1.rows_applied == r_ref1.rows_applied
    assert r_vec1.cells_changed == r_ref1.cells_changed
    assert r_vec1.new_symbols == r_ref1.new_symbols
    assert r_vec1.revised_old_bars == r_ref1.revised_old_bars
    assert r_vec1.max_updated_at_epoch == r_ref1.max_updated_at_epoch
    assert r_vec1.dirty_disk == r_ref1.dirty_disk
    _assert_stores_bit_identical(s_vec, s_ref)

    # Boundary bar 2026-12-20 23:55 UTC (bar index 2*288 - 1) MUST be NaN OI!
    boundary_bar = (OI_SHIFT_END - t0) // BAR_SEC - 1
    for ci in range(s_vec.n_coins):
        assert np.isnan(s_vec.get_float("oi", ci, boundary_bar))

    # Persist both so reload_mmap=True exercises read-only mmap diff path
    s_vec.save_dirty(reload_mmap=True)
    s_ref.save_dirty(reload_mmap=True)

    # Batch 2: re-apply identical batch -> 0 cells_changed, dirty_disk False
    r_vec2 = s_vec.apply_rows(batch1)
    r_ref2 = _apply_rows_reference(s_ref, batch1)
    assert r_vec2.cells_changed == 0 and r_ref2.cells_changed == 0
    assert r_vec2.dirty_disk is False and r_ref2.dirty_disk is False
    _assert_stores_bit_identical(s_vec, s_ref)

    # Batch 3: revisions on old bars + new coins + duplicate (sym, bar) + datetime/iso
    rev_cutoff = t0 + 2 * BARS_PER_DAY * BAR_SEC
    batch3: list[dict[str, Any]] = []
    # Mix revisions of existing bars, untouched copies, duplicates, and 2 new coins
    for i in range(60):
        sym = (
            syms_b1[i % len(syms_b1)]
            if i < 40
            else ("NEW1-USDT-SWAP" if i < 50 else "NEW2-USDT-SWAP")
        )
        b = bars_b1[int(rng.integers(0, len(bars_b1)))]
        mode = ("int", "dt", "iso")[i % 3]
        batch3.append(_make_random_row(rng, sym, t0 + b * BAR_SEC, time_mode=mode))
    # Explicit duplicate (symbol, bar) pair with different values in same batch
    dup_ep = t0 + (BARS_PER_DAY - 1) * BAR_SEC
    batch3.append(_make_random_row(rng, "AAA-USDT-SWAP", dup_ep, time_mode="dt"))
    batch3.append(_make_random_row(rng, "AAA-USDT-SWAP", dup_ep, time_mode="dt"))

    r_vec3 = s_vec.apply_rows(batch3, track_revised_before_epoch=rev_cutoff)
    r_ref3 = _apply_rows_reference(s_ref, batch3, track_revised_before_epoch=rev_cutoff)
    assert r_vec3.rows_applied == r_ref3.rows_applied
    assert r_vec3.cells_changed == r_ref3.cells_changed
    assert (
        r_vec3.new_symbols
        == r_ref3.new_symbols
        == [
            "NEW1-USDT-SWAP",
            "NEW2-USDT-SWAP",
        ]
    )
    assert r_vec3.revised_old_bars == r_ref3.revised_old_bars
    assert r_vec3.max_updated_at_epoch == r_ref3.max_updated_at_epoch
    assert r_vec3.dirty_disk == r_ref3.dirty_disk
    _assert_stores_bit_identical(s_vec, s_ref)


async def test_incremental_daily_revision_sweep_watermark_and_failure_safety(
    tmp_path: Path,
) -> None:
    """Item 2: 1st sweep reads all; failed sweep keeps watermark; 2nd is incremental."""
    t0 = 1797811200  # 2026-12-21 00:00 UTC
    store = MarketStore.empty(tmp_path / "m5", t0_epoch=t0)
    # Populate 3 days (day 0, day 1, day 2)
    init_rows = [
        _row("AAA-USDT-SWAP", t0 + d * BARS_PER_DAY * BAR_SEC, close=10.0 + d)
        for d in range(3)
    ]
    store.apply_rows(init_rows)
    store.save_dirty(reload_mmap=True)
    assert store.meta.get("last_revision_sweep_at") is None

    before_ep = t0 + 2 * BARS_PER_DAY * BAR_SEC  # sweep day 0 and day 1
    d0_ep = t0
    d1_ep = t0 + BARS_PER_DAY * BAR_SEC
    queries: list[tuple[str, tuple[Any, ...]]] = []
    fail_on_call: int | None = None
    revisions: dict[int, tuple[float, int]] = {
        d0_ep: (15.0, t0 + 5000),  # revised before sweep 1
    }

    class _FakeDB:
        @asynccontextmanager
        async def transaction(self, readonly: bool = False):
            yield self

        async def execute(self, sql: str, *args: Any) -> None:
            return None

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            queries.append((sql, args))
            if fail_on_call is not None and len(queries) == fail_on_call:
                raise RuntimeError("simulated DB timeout mid-sweep")
            lo_ep = int(args[0].timestamp())
            hi_ep = int(args[1].timestamp())
            upd_since = int(args[2].timestamp()) if len(args) >= 3 else None
            out = []
            for ep, (cl, upd) in revisions.items():
                if lo_ep <= ep < hi_ep and (upd_since is None or upd > upd_since):
                    out.append(_row("AAA-USDT-SWAP", ep, close=cl, updated_at=upd))
            return out

    # 1) First sweep: no watermark -> reads ALL days (no updated_at > filter)
    t_sweep1 = t0 + 10_000
    res1 = await store.sync_revisions_day_by_day(
        _FakeDB(), before_epoch=before_ep, pause_seconds=0.0, now_epoch=t_sweep1
    )
    assert len(queries) == 2
    assert all("updated_at >" not in sql for sql, _ in queries)
    assert store.get_close(0, 0) == pytest.approx(15.0)
    assert ("AAA-USDT-SWAP", d0_ep) in res1.revised_old_bars
    assert store.meta["last_revision_sweep_at"] == t_sweep1

    # 2) Failed mid-sweep: must NOT advance last_revision_sweep_at
    queries.clear()
    revisions[d1_ep] = (22.5, t_sweep1 + 500)
    fail_on_call = 2
    with pytest.raises(RuntimeError, match="simulated DB timeout"):
        await store.sync_revisions_day_by_day(
            _FakeDB(),
            before_epoch=before_ep,
            pause_seconds=0.0,
            now_epoch=t_sweep1 + 3600,
        )
    assert store.meta["last_revision_sweep_at"] == t_sweep1
    reloaded = MarketStore.load_consistent(tmp_path / "m5", mmap=True)
    assert reloaded.meta["last_revision_sweep_at"] == t_sweep1

    # 3) Clean incremental sweep: MUST filter updated_at > t_sweep1 (one day/query)
    queries.clear()
    fail_on_call = None
    t_sweep2 = t_sweep1 + 7200
    res2 = await store.sync_revisions_day_by_day(
        _FakeDB(), before_epoch=before_ep, pause_seconds=0.0, now_epoch=t_sweep2
    )
    assert len(queries) == 2
    assert all("updated_at > $3::timestamptz" in sql for sql, _ in queries)
    assert all(int(args[2].timestamp()) == t_sweep1 for _, args in queries)
    assert store.get_close(0, BARS_PER_DAY) == pytest.approx(22.5)
    assert res2.revised_old_bars == [("AAA-USDT-SWAP", d1_ep)]
    assert store.meta["last_revision_sweep_at"] == t_sweep2


def _mp_writer_worker(
    cache_dir_str: str,
    t0: int,
    role: str,
    iters: int,
    err_q: Any,
) -> None:
    """Subprocess worker for real concurrent scanner + builder write test."""
    try:
        cache_dir = Path(cache_dir_str)
        store = MarketStore.load_consistent(cache_dir, mmap=True)
        for i in range(iters):
            if role == "scanner":
                # Scanner appends newer bars on day 1 + adds SCAN_i symbol
                ep = t0 + (BARS_PER_DAY + 10 + i) * BAR_SEC
                rows = [
                    _row("AAA-USDT-SWAP", ep, close=100.0 + i),
                    _row(f"SCAN_{i}-USDT-SWAP", ep, close=50.0 + i),
                ]
                store.apply_rows(rows)
                store.meta["last_synced_epoch"] = ep
                store.save_dirty(reload_mmap=True)
            else:
                # Builder revises old day 0 + adds BLD_i symbol + sets sweep watermark
                ep_old = t0 + (5 + i) * BAR_SEC
                ep_same = t0 + (BARS_PER_DAY + 10 + i) * BAR_SEC
                rows = [
                    _row("AAA-USDT-SWAP", ep_old, close=200.0 + i),
                    _row(f"BLD_{i}-USDT-SWAP", ep_same, close=75.0 + i),
                ]
                store.apply_rows(rows)
                store.meta["last_revision_sweep_at"] = t0 + 90_000 + i
                store.save_dirty(reload_mmap=True, force_meta=True)
    except Exception as exc:  # pragma: no cover - surfaced via queue
        err_q.put(f"{role}: {exc!r}")


def test_concurrent_scanner_and_builder_writes_never_clobber(
    tmp_path: Path,
) -> None:
    """Item 3: concurrent scanner & builder writers never clobber meta/symbols/days."""
    t0 = 1797811200  # 2026-12-21 00:00 UTC
    cache_dir = tmp_path / "m5"
    seed = MarketStore.empty(cache_dir, t0_epoch=t0)
    seed.apply_rows(
        [_row("AAA-USDT-SWAP", t0 + i * BAR_SEC, close=10.0) for i in range(20)]
        + [
            _row("AAA-USDT-SWAP", t0 + (BARS_PER_DAY + i) * BAR_SEC, close=11.0)
            for i in range(5)
        ]
    )
    seed.meta["last_synced_epoch"] = t0 + (BARS_PER_DAY + 4) * BAR_SEC
    seed.save_dirty(reload_mmap=True, force_meta=True)

    # Part A: Deterministic interleaved race between two in-process store handles
    scanner = MarketStore.load_consistent(cache_dir, mmap=True)
    builder = MarketStore.load_consistent(cache_dir, mmap=True)

    # Scanner writes newer bar + new symbol SCAN_A on day 1 first
    scan_ep = t0 + (BARS_PER_DAY + 5) * BAR_SEC
    scanner.apply_rows(
        [
            _row("AAA-USDT-SWAP", scan_ep, close=33.0),
            _row("SCAN_A-USDT-SWAP", scan_ep, close=44.0),
        ]
    )
    scanner.meta["last_synced_epoch"] = scan_ep
    scanner.save_dirty(reload_mmap=True)

    # Builder (holding STALE pre-scan meta/symbols!) writes old day 0 revision +
    # new symbol BLD_A on day 1 + last_revision_sweep_at
    builder.apply_rows(
        [
            _row("AAA-USDT-SWAP", t0 + 2 * BAR_SEC, close=99.0),
            _row("BLD_A-USDT-SWAP", scan_ep, close=55.0),
        ]
    )
    builder.meta["last_revision_sweep_at"] = t0 + 86_400
    builder.save_dirty(reload_mmap=True, force_meta=True)

    # Verify disk preserved BOTH scanner's and builder's writes and metadata!
    merged = MarketStore.load_consistent(cache_dir, mmap=True)
    assert set(merged.symbols) == {
        "AAA-USDT-SWAP",
        "SCAN_A-USDT-SWAP",
        "BLD_A-USDT-SWAP",
    }
    assert merged.n_bars == BARS_PER_DAY + 6
    assert merged.meta["last_synced_epoch"] == scan_ep
    assert merged.meta["last_revision_sweep_at"] == t0 + 86_400
    assert merged.get_close(merged.sym_to_idx["AAA-USDT-SWAP"], 2) == pytest.approx(
        99.0
    )
    assert merged.get_close(
        merged.sym_to_idx["AAA-USDT-SWAP"], BARS_PER_DAY + 5
    ) == pytest.approx(33.0)
    assert merged.get_close(
        merged.sym_to_idx["SCAN_A-USDT-SWAP"], BARS_PER_DAY + 5
    ) == pytest.approx(44.0)
    assert merged.get_close(
        merged.sym_to_idx["BLD_A-USDT-SWAP"], BARS_PER_DAY + 5
    ) == pytest.approx(55.0)

    # Scanner picks up builder's old-day revision & BLD_A via sync_from_disk_if_changed
    changed = scanner.sync_from_disk_if_changed()
    assert "2026-12-21" in changed
    assert "BLD_A-USDT-SWAP" in scanner.sym_to_idx
    assert scanner.get_close(scanner.sym_to_idx["AAA-USDT-SWAP"], 2) == pytest.approx(
        99.0
    )

    # Part B: Real OS-level concurrent multiprocessing writers (scanner + builder)
    iters = 8
    ctx = mp.get_context("spawn")
    err_q = ctx.Queue()
    p_scan = ctx.Process(
        target=_mp_writer_worker, args=(str(cache_dir), t0, "scanner", iters, err_q)
    )
    p_bld = ctx.Process(
        target=_mp_writer_worker, args=(str(cache_dir), t0, "builder", iters, err_q)
    )
    p_scan.start()
    p_bld.start()
    p_scan.join(timeout=30)
    p_bld.join(timeout=30)
    assert p_scan.exitcode == 0 and p_bld.exitcode == 0
    assert err_q.empty(), err_q.get()

    final = MarketStore.load_consistent(cache_dir, mmap=True)
    assert final.n_bars == BARS_PER_DAY + 10 + iters
    expected_last_sync = t0 + (BARS_PER_DAY + 10 + iters - 1) * BAR_SEC
    assert final.meta["last_synced_epoch"] == expected_last_sync
    assert final.meta["last_revision_sweep_at"] == t0 + 90_000 + iters - 1
    for i in range(iters):
        assert f"SCAN_{i}-USDT-SWAP" in final.sym_to_idx
        assert f"BLD_{i}-USDT-SWAP" in final.sym_to_idx
        assert final.get_close(
            final.sym_to_idx["AAA-USDT-SWAP"], 5 + i
        ) == pytest.approx(200.0 + i)
        assert final.get_close(
            final.sym_to_idx["AAA-USDT-SWAP"], BARS_PER_DAY + 10 + i
        ) == pytest.approx(100.0 + i)
        assert final.get_close(
            final.sym_to_idx[f"SCAN_{i}-USDT-SWAP"], BARS_PER_DAY + 10 + i
        ) == pytest.approx(50.0 + i)
        assert final.get_close(
            final.sym_to_idx[f"BLD_{i}-USDT-SWAP"], BARS_PER_DAY + 10 + i
        ) == pytest.approx(75.0 + i)


def test_extract_window_per_kind_90pct_completeness_and_spot_rules(
    tmp_path: Path,
) -> None:
    """Every required data kind must be >= 90% valid (520/577); spot rules exact."""
    t0 = 1797811200  # 2026-12-21 00:00 UTC
    n_bars = WINDOW_BARS + 2
    end_b = WINDOW_BARS - 1
    end_ep = t0 + end_b * BAR_SEC
    dt_ep = end_ep + DECISION_DELAY_SEC

    def _base_rows(sym: str, **overrides: Any) -> list[dict[str, Any]]:
        out = []
        for i in range(n_bars):
            kw = {k: (v(i) if callable(v) else v) for k, v in overrides.items()}
            out.append(_row(sym, t0 + i * BAR_SEC, **kw))
        return out

    store = MarketStore.empty(tmp_path / "m5", t0_epoch=t0)
    rows: list[dict[str, Any]] = []
    # 1) Boundary pass: 57 missing OI bars in early 481 (520/577 & 96/96) -> ok
    rows += _base_rows(
        "OI_OK-USDT-SWAP",
        oi_status=lambda i: "MISSING" if i < MAX_MISSING_BARS else "VALID",
    )
    # 2) Boundary fail: 58 missing OI bars (519/577 = 89.95% < 90%) -> incomplete:oi
    rows += _base_rows(
        "OI_BAD-USDT-SWAP",
        oi_status=lambda i: "MISSING" if i < MAX_MISSING_BARS + 1 else "VALID",
    )
    # 2b) Late-8h-only dropout: 54/96 missing in last 8h while 523/577 >= 90%!
    rows += _base_rows(
        "OI_LATE_DROP-USDT-SWAP",
        oi_status=lambda i: "MISSING" if i >= WINDOW_BARS - 54 else "VALID",
    )
    # 2c) Late-8h boundary pass (9/96 missing) vs fail (10/96 missing) for OI & bar
    rows += _base_rows(
        "OI_LATE_OK-USDT-SWAP",
        oi_status=lambda i: "MISSING" if i >= WINDOW_BARS - 9 else "VALID",
    )
    rows += _base_rows(
        "OI_LATE_10-USDT-SWAP",
        oi_status=lambda i: "MISSING" if i >= WINDOW_BARS - 10 else "VALID",
    )
    for i in range(n_bars):
        # 10 missing bar_present inside last 96 (excluding end_b so not missing_bar)
        if not (WINDOW_BARS - 11 <= i < WINDOW_BARS - 1):
            rows.append(_row("BP_LATE_10-USDT-SWAP", t0 + i * BAR_SEC))
        if not (WINDOW_BARS - 10 <= i < WINDOW_BARS - 1):
            rows.append(_row("BP_LATE_9-USDT-SWAP", t0 + i * BAR_SEC))
    # 3) Missing trades (58 bars) -> incomplete:trades
    rows += _base_rows(
        "TRD_BAD-USDT-SWAP",
        trade_status=lambda i: "MISSING" if i < MAX_MISSING_BARS + 1 else "VALID",
    )
    # 4) Missing each ratio individually, funding_rate-only (interval present), basis
    for i in range(n_bars):
        r = _row("ACC_BAD-USDT-SWAP", t0 + i * BAR_SEC)
        if i >= WINDOW_BARS - 10:
            r["account_ls_known_at"] = datetime.fromtimestamp(dt_ep + 3600, tz=UTC)
        rows.append(r)
        r_ta = _row("TACC_BAD-USDT-SWAP", t0 + i * BAR_SEC)
        if i < MAX_MISSING_BARS + 1:
            r_ta["top_account_ls_ratio"] = None
        rows.append(r_ta)
        r_tp = _row("TPOS_BAD-USDT-SWAP", t0 + i * BAR_SEC)
        if i < MAX_MISSING_BARS + 1:
            r_tp["top_position_ls_ratio"] = None
        rows.append(r_tp)
        # Funding interval valid (channel 12 valid), but funding_rate NULL -> rejected!
        r_fn = _row("FUND_BAD-USDT-SWAP", t0 + i * BAR_SEC)
        if i < MAX_MISSING_BARS + 1:
            r_fn["funding_rate"] = None
        rows.append(r_fn)
        r_bs = _row("BASIS_BAD-USDT-SWAP", t0 + i * BAR_SEC)
        if i < MAX_MISSING_BARS + 1:
            r_bs["basis_status"] = "MISSING"
        rows.append(r_bs)
    # 5) Spot pair absent (NO_SPOT_PAIR) -> ok, has_spot=False
    rows += _base_rows("NOSPOT-USDT-SWAP", spot_status="NO_SPOT_PAIR")
    # 6) Spot pair present but 0% spot data: incomplete:spot live, no-spot for refs!
    for i in range(n_bars):
        r = _row("PAIR_ZERO_DATA-USDT-SWAP", t0 + i * BAR_SEC, spot_status="MISSING")
        for sc in (
            "spot_volume_usd",
            "spot_delta_usd",
            "spot_trades",
            "spot_share",
            "spot_premium",
        ):
            r[sc] = None
        rows.append(r)
    # 7) Spot pair with 519/577 valid spot bars (< 90%) -> incomplete:spot
    rows += _base_rows(
        "SPOT_BAD-USDT-SWAP",
        spot_status=lambda i: "MISSING" if i < MAX_MISSING_BARS + 1 else "VALID",
    )
    # 8) Spot pair with 520/577 valid spot bars in early 481 (>= 90% both) -> ok
    rows += _base_rows(
        "SPOT_OK-USDT-SWAP",
        spot_status=lambda i: "MISSING" if i < MAX_MISSING_BARS else "VALID",
    )
    # 9) Candles-only (only OHLCV prices + spot; all 7 non-spot kinds empty)
    for i in range(n_bars):
        r = _row("CANDLES-USDT-SWAP", t0 + i * BAR_SEC)
        r["oi_status"] = "MISSING"
        r["trade_status"] = "MISSING"
        r["funding_status"] = "MISSING"
        r["basis_status"] = "MISSING"
        r["account_ls_ratio"] = None
        r["top_account_ls_ratio"] = None
        r["top_position_ls_ratio"] = None
        rows.append(r)

    store.apply_rows(rows)

    w_oi_ok, r_oi_ok = extract_window_577_checked(
        store, store.sym_to_idx["OI_OK-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_oi_ok is not None and r_oi_ok == "ok"

    w_oi_bad, r_oi_bad = extract_window_577_checked(
        store, store.sym_to_idx["OI_BAD-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_oi_bad is None and r_oi_bad == "incomplete:oi"

    # Late-8h-only dropout (54/96 and 10/96 missing) blocked; 9/96 passes
    w_ld, r_ld = extract_window_577_checked(
        store, store.sym_to_idx["OI_LATE_DROP-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_ld is None and r_ld == "incomplete:oi"
    w_l10, r_l10 = extract_window_577_checked(
        store, store.sym_to_idx["OI_LATE_10-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_l10 is None and r_l10 == "incomplete:oi"
    w_l9, r_l9 = extract_window_577_checked(
        store, store.sym_to_idx["OI_LATE_OK-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_l9 is not None and r_l9 == "ok"

    # Late-8h bar_present: 10/96 missing => heavy_gaps; 9/96 => ok
    w_bp10, r_bp10 = extract_window_577_checked(
        store, store.sym_to_idx["BP_LATE_10-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_bp10 is None and r_bp10 == "heavy_gaps"
    w_bp9, r_bp9 = extract_window_577_checked(
        store, store.sym_to_idx["BP_LATE_9-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_bp9 is not None and r_bp9 == "ok"

    w_trd, r_trd = extract_window_577_checked(
        store, store.sym_to_idx["TRD_BAD-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_trd is None and r_trd == "incomplete:trades"

    w_acc, r_acc = extract_window_577_checked(
        store, store.sym_to_idx["ACC_BAD-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_acc is None and r_acc == "incomplete:account_ls"

    for sym_bad, exp_reason in (
        ("TACC_BAD-USDT-SWAP", "incomplete:top_account_ls"),
        ("TPOS_BAD-USDT-SWAP", "incomplete:top_position_ls"),
        ("FUND_BAD-USDT-SWAP", "incomplete:funding"),
        ("BASIS_BAD-USDT-SWAP", "incomplete:basis"),
    ):
        wb, rb = extract_window_577_checked(
            store, store.sym_to_idx[sym_bad], end_b, decision_time=dt_ep
        )
        assert wb is None and rb == exp_reason

    w_ns, r_ns = extract_window_577_checked(
        store, store.sym_to_idx["NOSPOT-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_ns is not None and r_ns == "ok" and w_ns.has_spot is False

    # 0% spot outage on a spot-listed coin: incomplete:spot live, no-spot for refs!
    w_pz_live, r_pz_live = extract_window_577_checked(
        store, store.sym_to_idx["PAIR_ZERO_DATA-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_pz_live is None and r_pz_live == "incomplete:spot"

    w_pz_ref, r_pz_ref = extract_window_577_checked(
        store,
        store.sym_to_idx["PAIR_ZERO_DATA-USDT-SWAP"],
        end_b,
        decision_time=dt_ep,
        allow_zero_spot_fallback=True,
    )
    assert w_pz_ref is not None and r_pz_ref == "ok" and w_pz_ref.has_spot is False

    w_sb, r_sb = extract_window_577_checked(
        store, store.sym_to_idx["SPOT_BAD-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_sb is None and r_sb == "incomplete:spot"

    w_so, r_so = extract_window_577_checked(
        store, store.sym_to_idx["SPOT_OK-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_so is not None and r_so == "ok" and w_so.has_spot is True

    w_co, r_co = extract_window_577_checked(
        store, store.sym_to_idx["CANDLES-USDT-SWAP"], end_b, decision_time=dt_ep
    )
    assert w_co is None
    expected_co = (
        "incomplete:oi,trades,funding,basis,"
        "account_ls,top_account_ls,top_position_ls"
    )
    assert r_co == expected_co
