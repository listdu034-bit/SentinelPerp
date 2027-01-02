"""Small typed interface decoupling live service, rebuild, API & UI from matcher math.

The live service (`service.py`), daily rebuild frame (`v6_library.py`), persistence,
and API depend ONLY on these dataclasses and `MatcherProtocol`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from backend.library_match.store import MarketStore


@dataclass(frozen=True)
class KindComparison:
    """One data kind shown side-by-side (coin vs matched cycle) for UI & dry-run."""

    kind: str
    coin_val: float | None = None
    cycle_val: float | None = None
    entry_dist: float | None = None
    post_dist: float | None = None
    b_ratio: float | None = None
    unit: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class MatchedCycleRef:
    """One reference cycle point in top-3 matches or current matched cycle."""

    rank: int
    symbol: str
    cycle_id: int | None
    point_at: str | None
    stage: str  # rising | top | falling | failed | never_moved
    distance: float | None
    report_group: str | None = None
    later_change_pct: float | None = None
    later_hours: float | None = None
    point_idx: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class SwitchEvent:
    """One logged cycle switch during an open pick's hold (at most 1 in v6)."""

    bar_time: str
    hold_minutes: int
    from_cycle_id: int | None
    from_symbol: str | None
    to_cycle_id: int | None
    to_symbol: str | None
    to_point_at: str | None
    to_report_group: str | None
    d_whole: float | None
    t50_h: float | None
    b_raw: float | None
    c_line: float | None
    breach_kind: str | None
    to_ref_meta: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class BuyPickResult:
    """One qualifying buy pick produced by `scan_bar` (recorded with its scan rank)."""

    symbol: str
    coin_idx: int
    has_spot: bool
    scan_rank: int
    matched_cycle_id: int | None
    matched_symbol: str | None
    matched_point_at: str | None
    matched_stage: str
    matched_point_idx: int | None
    matched_report_group: str | None
    entry_dist: float
    entry_t50: float
    closeness: float
    entry_worst_kind: str | None
    entry_kind_dists: dict[str, float | None]
    kind_comparisons: list[KindComparison]
    top3_matches: list[MatchedCycleRef]
    story_facts: dict[str, Any]
    matched_ref_meta: dict[str, Any] | None = None
    missing: list[str] = field(default_factory=list)
    path: dict[str, Any] | None = None


@dataclass(frozen=True)
class NearMissResult:
    """One near-miss coin from a scan with zero qualifying buys."""

    symbol: str
    closeness: float | None
    missing: str | None
    worst_kind: str | None = None
    matched_cycle: MatchedCycleRef | None = None
    top3_matches: list[MatchedCycleRef] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "closeness": self.closeness,
            "missing": self.missing,
            "worst_kind": self.worst_kind,
            "matched_cycle": (
                self.matched_cycle.to_dict() if self.matched_cycle else None
            ),
            "top3_matches": [m.to_dict() for m in self.top3_matches],
        }


@dataclass(frozen=True)
class ScanBarResult:
    """Full output of scanning eligible coins on one 5m bar."""

    picks: list[BuyPickResult]
    statuses: dict[int, str]
    near_misses: list[NearMissResult]
    rise_gate_passed: int
    rise_gate_symbols: list[str] = field(default_factory=list)
    missing_kinds: list[str] = field(default_factory=list)


@dataclass
class OpenPickState:
    """Persisted state of a holding pick (loaded from DB on restart)."""

    pick_id: int
    symbol: str
    coin_idx: int
    decision_bar_epoch: int
    entry_bar_epoch: int
    entry_price: float
    has_spot: bool
    library_version: str
    rule_version: int
    frozen_base: dict[str, Any]
    current_cycle_id: int | None
    current_symbol: str | None
    current_point_at: str | None
    current_point_idx: int | None
    current_stage: str = "rising"
    current_report_group: str | None = None
    matched_ref_meta: dict[str, Any] | None = None
    switch_count: int = 0
    switch_history: list[dict[str, Any]] = field(default_factory=list)
    left_cycle_ids: list[int] = field(default_factory=list)
    prev_b_raw: float | None = None
    prev_w_raw: float | None = None
    prev_lag_value: float | None = None
    prev_lag_behind_count: int = 0
    prev_eval_bar_epoch: int | None = None
    entry_low: float | None = None  # Amendment 2 #5: L_entry (12 bars before dec_bar)
    cycle_over_reached: bool = False  # Amendment 1 #6: sticky per matched cycle
    cycle_ended: bool = False  # Amendment 2 #6: matched cycle ended w/o switch


@dataclass(frozen=True)
class OpenPickCheckResult:
    """Output of evaluating one holding pick on one 5m bar."""

    action: str
    exit_reason: str | None
    current_cycle_id: int | None
    current_symbol: str | None
    current_point_at: str | None
    current_point_idx: int | None
    current_report_group: str | None
    matched_phase: str
    d_whole: float | None
    t75_h: float | None
    t50_h: float | None
    w_eff: float | None
    w_raw: float | None
    c_whole: float | None
    worst_whole_kind: str | None
    b_value: float | None  # B_eff (2-bar min on same cycle)
    b_raw: float | None
    c_line: float | None
    b_breach_kind: str | None
    post_kind_dists: dict[str, Any]
    kind_comparisons: list[KindComparison]
    post_breach_kinds: list[str]
    story_facts: dict[str, Any]
    lag_value: float | None = None
    lag_tau: float | None = None
    lag_e_k: dict[str, float | None] = field(default_factory=dict)
    lag_behind_kinds: list[str] = field(default_factory=list)
    v7_state: str | None = None
    v7_story: str | None = None
    v7_active: bool | None = None
    v7_missing: list[str] = field(default_factory=list)
    cycle_over_reached: bool = False
    cycle_ended: bool = False
    eval_bar_epoch: int | None = None
    matched_ref_meta: dict[str, Any] | None = None
    switched_to: SwitchEvent | None = None
    path: dict[str, Any] | None = None


@runtime_checkable
class LibrarySnapshotHandle(Protocol):
    """Read-only handle to a loaded daily snapshot."""

    version_bj: str
    version_epoch: int
    rule_version: int
    snapshot_dir: Path | None
    n_points: int
    t50_spot: float | None
    t50_nospot: float | None
    c_spot: float | None
    c_nospot: float | None
    c_whole_spot: float | None
    c_whole_nospot: float | None
    tau_spot: float | None
    tau_nospot: float | None
    activity_t: float | None
    oi_pull75: float | None

    def activity_threshold_for(self, symbol: str) -> float | None: ...

    def oi_pull75_for(self, symbol: str) -> float | None: ...


@runtime_checkable
class MatcherProtocol(Protocol):
    """Small interface separating matching/leaving formulas from service & rebuild."""

    rule_version: int

    def load_snapshot(
        self,
        snapshot_dir: Path,
        sym_to_idx: Mapping[str, int],
        t0_epoch: int,
    ) -> LibrarySnapshotHandle: ...

    def freeze_entry_base(
        self,
        store: MarketStore,
        coin_idx: int,
        entry_bar_idx: int,
        decision_time: int,
        *,
        enforce_completeness: bool = True,
    ) -> dict[str, Any] | None: ...

    def scan_bar(
        self,
        store: MarketStore,
        snapshot: LibrarySnapshotHandle,
        coin_indices: Sequence[int],
        bar_idx: int,
        decision_time: int,
        *,
        n_procs: int = 4,
    ) -> ScanBarResult: ...

    def check_open_pick(
        self,
        store: MarketStore,
        snapshot: LibrarySnapshotHandle,
        pos: OpenPickState,
        bar_idx: int,
        decision_time: int,
    ) -> OpenPickCheckResult: ...

    def close(self) -> None: ...
