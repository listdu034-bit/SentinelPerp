"""Unit tests for appendable 5m MarketStore, OI shift, revisions, and mmap snapshots."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from backend.library_match.constants import (
    BAR_SEC,
    CLS_CONTINUE_RISE,
    DECISION_DELAY_SEC,
    OI_SHIFT_END,
    OI_SHIFT_START,
    UTC,
)
from backend.library_match.dist import preweight_g7
from backend.library_match.library import (
    LibrarySnapshot,
    TransformCache,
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


def test_store_append_new_listing_and_delisting_mmap_roundtrip(tmp_path: Path) -> None:
    """Store grows dynamically for new bars & new listings while preserving history."""
    t0 = 1797811200
    store = MarketStore.empty(tmp_path / "m5", t0_epoch=t0)

    # Batch 1: AAA and BBB for bars 0..9
    rows1 = [
        _row("AAA-USDT-SWAP", t0 + i * BAR_SEC, close=10.0 + i) for i in range(10)
    ] + [_row("BBB-USDT-SWAP", t0 + i * BAR_SEC, close=20.0 + i) for i in range(10)]
    u1 = store.apply_rows(rows1)
    assert u1.new_symbols == ["AAA-USDT-SWAP", "BBB-USDT-SWAP"]
    assert store.n_coins == 2 and store.n_bars == 10
    store.save()

    # Reload read-only via mmap, then append bars 10..14 with CCC & delisted AAA
    loaded = MarketStore.load(tmp_path / "m5", mmap=True)
    assert not loaded.arrays["close"].flags.writeable
    rows2 = [
        _row("BBB-USDT-SWAP", t0 + i * BAR_SEC, close=30.0 + i) for i in range(10, 15)
    ] + [_row("CCC-USDT-SWAP", t0 + i * BAR_SEC, close=5.0 + i) for i in range(10, 15)]
    u2 = loaded.apply_rows(rows2)
    assert u2.new_symbols == ["CCC-USDT-SWAP"]
    assert loaded.n_coins == 3 and loaded.n_bars == 15
    assert loaded.sym_to_idx["AAA-USDT-SWAP"] == 0
    assert loaded.sym_to_idx["CCC-USDT-SWAP"] == 2
    # Delisted AAA keeps historical bars 0..9 and has bar_present == 0 on 10..14
    assert int(loaded.arrays["bar_present"][0, 9]) == 1
    assert int(loaded.arrays["bar_present"][0, 10]) == 0
    # New listing CCC has bar_present == 0 on 0..9 and 1 on 10..14
    assert int(loaded.arrays["bar_present"][2, 9]) == 0
    assert int(loaded.arrays["bar_present"][2, 10]) == 1


def test_store_oi_shift_strictly_bounded_and_boundary_nan(tmp_path: Path) -> None:
    """OI shift applies ONLY on [OI_SHIFT_START, OI_SHIFT_END) and boundary is NaN."""
    # Window spanning 3 bars before OI_SHIFT_END through 3 bars after OI_SHIFT_END
    t0 = OI_SHIFT_END - 3 * BAR_SEC
    store = MarketStore.empty(tmp_path / "m5", t0_epoch=t0)
    rows = [
        _row("AAA-USDT-SWAP", t0 + i * BAR_SEC, oi=100.0 * (i + 1)) for i in range(6)
    ]
    store.apply_rows(rows)
    oi = store.arrays["oi"][0]
    # Indices 0..2 are inside [OI_SHIFT_START, OI_SHIFT_END); idx 2 is 12-20 23:55
    assert oi[0] == pytest.approx(200.0)  # borrowed raw[1]
    assert oi[1] == pytest.approx(300.0)  # borrowed raw[2]
    assert np.isnan(oi[2])  # boundary 2026-12-20 23:55 MUST be NaN (no look-ahead)
    # Indices 3,4,5 are >= OI_SHIFT_END (2026-12-21 00:00+): untouched!
    assert oi[3] == pytest.approx(400.0)
    assert oi[4] == pytest.approx(500.0)
    assert oi[5] == pytest.approx(600.0)

    # Refreshing post-boundary rows later must NOT re-shift historical OI
    store.apply_rows([_row("AAA-USDT-SWAP", t0 + 4 * BAR_SEC, oi=555.0)])
    assert store.arrays["oi"][0, 0] == pytest.approx(200.0)
    assert np.isnan(store.arrays["oi"][0, 2])
    assert store.arrays["oi"][0, 4] == pytest.approx(555.0)
    assert OI_SHIFT_START == 1794787200 and OI_SHIFT_END == 1797811200


def test_ratio_known_at_spot_zero_median_zero_and_heavy_gaps(tmp_path: Path) -> None:
    """Verify audited transform edge cases: known_at, spot ZERO, med==0, gaps."""
    t0 = 1797811200
    n_bars = WINDOW_BARS + 5
    store = MarketStore.empty(tmp_path / "m5", t0_epoch=t0)
    # Coin 0: spot ZERO on last bar, late ratio known_at on last bar
    # Coin 1: volume_usd median == 0 -> channels 5 and 9 must be NaN
    # Coin 2: 58 missing bars (> 10%) -> rejected as 'heavy_gaps'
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
    assert w0.has_spot is True  # ZERO on last bar does NOT flip has_spot to False!
    # Ratio on last bar had known_at > decision_time -> masked out (bit 17 == 0)
    assert ((int(w0.valid_mask[-1]) >> 17) & 1) == 0
    assert ((int(w0.valid_mask[-2]) >> 17) & 1) == 1

    w1, r1 = extract_window_577_checked(
        store, store.sym_to_idx["MEDZ-USDT-SWAP"], end_b
    )
    assert w1 is not None and r1 == "ok"
    # median(vol) == 0 -> channels 5 (vol) and 9 (cum_delta) are NaN in window
    assert np.all(np.isnan(w1.features[:, 5]))
    assert np.all(np.isnan(w1.features[:, 9]))

    w2, r2 = extract_window_577_checked(
        store, store.sym_to_idx["GAPPY-USDT-SWAP"], end_b
    )
    assert w2 is None and r2 == "heavy_gaps"


async def test_refresh_last_2h_and_invalidate_revised_older_bar(tmp_path: Path) -> None:
    """Refresh re-reads last 2h & invalidates TransformCache on older revisions."""
    t0 = 1797811200
    n_bars = WINDOW_BARS + 40
    store = MarketStore.empty(tmp_path / "m5", t0_epoch=t0)
    init_rows = [
        _row(
            "AAA-USDT-SWAP",
            t0 + i * BAR_SEC,
            close=10.0 + 0.01 * i,
            updated_at=t0 + 100,
        )
        for i in range(n_bars)
    ]
    store.apply_rows(init_rows)
    tcache = TransformCache(store)

    ref_bar = WINDOW_BARS - 1
    w_before = tcache.get_window(0, ref_bar)
    assert w_before is not None
    assert (0, ref_bar) in tcache._win

    # Fake DB serving both recent 2h rows and one revised older row at bar ref_bar - 10
    old_revised_ep = t0 + (ref_bar - 10) * BAR_SEC
    scan_bar_ep = t0 + (n_bars - 1) * BAR_SEC
    revised_upd = scan_bar_ep + 500

    class _FakeDB:
        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def transaction(self, readonly: bool = False):
            yield self

        async def execute(self, sql: str, *args: Any) -> None:
            return None

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "updated_at >" in sql:
                return [
                    _row(
                        "AAA-USDT-SWAP",
                        old_revised_ep,
                        close=99.5,
                        updated_at=revised_upd,
                    )
                ]
            # Last 2h refresh revises the latest bar close from 16.16 -> 25.0
            return [
                _row(
                    "AAA-USDT-SWAP",
                    scan_bar_ep,
                    close=25.0,
                    updated_at=revised_upd,
                )
            ]

    upd = await store.refresh_before_scan(_FakeDB(), scan_bar_ep, lookback_hours=2)
    assert store.arrays["close"][0, n_bars - 1] == pytest.approx(25.0)
    assert store.arrays["close"][0, ref_bar - 10] == pytest.approx(99.5)
    assert ("AAA-USDT-SWAP", old_revised_ep) in upd.revised_old_bars

    dropped = tcache.invalidate_bars(upd.revised_old_bars)
    assert dropped >= 1
    assert (0, ref_bar) not in tcache._win


def test_immutable_snapshot_mmap_and_new_symbol_remap(tmp_path: Path) -> None:
    """Immutable snapshot loads via mmap and remaps coin_idx after new listings."""
    t0 = 1797811200
    n_bars = WINDOW_BARS + 10
    store = MarketStore.empty(tmp_path / "m5", t0_epoch=t0)
    rows = [
        _row("BBB-USDT-SWAP", t0 + i * BAR_SEC, close=10.0 + 0.01 * i)
        for i in range(n_bars)
    ]
    store.apply_rows(rows)
    bidx = WINDOW_BARS - 1
    ep = store.idx_to_time(bidx)
    win, _ = extract_window_577_checked(store, 0, bidx)
    assert win is not None

    snap = LibrarySnapshot(
        version_bj="2027-01-01",
        version_epoch=ep + DECISION_DELAY_SEC,
        items=[
            ReferenceItem(
                ref_id=0,
                cls=CLS_CONTINUE_RISE,
                symbol="BBB-USDT-SWAP",
                coin_idx=0,
                bar_idx=bidx,
                epoch=ep,
                known_at=ep,
                tag="主升_mid",
            )
        ],
        ref_raw=win.features[None, :, :],
        ref_w7=preweight_g7(win.features)[None, :, :],
        ref_mask=win.valid_mask[None, :],
        ref_has_spot=np.array([1], dtype=np.uint8),
        ref_coins=np.array([0], dtype=np.int32),
        ref_cls=np.array([CLS_CONTINUE_RISE], dtype=np.int32),
        rise_indices=np.array([0], dtype=np.int32),
        non_rise_indices=np.empty(0, dtype=np.int32),
        ref_bases=[win.base],
        thresh_spot=1.5,
        thresh_nospot=1.2,
        n_rise_spot_coins=12,
        n_rise_nospot_coins=10,
    )
    lib_root = tmp_path / "library"
    out_dir = snap.save_immutable(lib_root)
    assert (out_dir / "manifest.json").exists()
    found = read_current_version_dir(lib_root)
    assert found == ("2027-01-01", out_dir)

    # Load mmap against a store where BBB is now at coin_idx=5
    loaded = LibrarySnapshot.load_mmap(
        out_dir, {"NEW0-USDT-SWAP": 0, "BBB-USDT-SWAP": 5}, t0
    )
    assert not loaded.ref_raw.flags.writeable
    assert not loaded.ref_w7.flags.writeable
    assert int(loaded.ref_coins[0]) == 5
    assert loaded.items[0].coin_idx == 5
    assert loaded.thresh_spot == pytest.approx(1.5)
