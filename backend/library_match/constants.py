"""Shared constants for the live library-match picks service."""

from __future__ import annotations

from datetime import timedelta, timezone

import numpy as np

# Next unused advisory lock in the 4203xx Binance namespace
# (after BN_5M_BACKFILL_LOCK = 420304 in backend/binance/features_5m.py).
BN_PICKS_LOCK = 420305

UTC = timezone.utc
BJ_TZ = timezone(timedelta(hours=8))

BAR_SEC = 300
BARS_PER_DAY = 288
DECISION_DELAY_SEC = 300 + 295  # bar close (300s) + 295s wait
RATIOS_MAX_EXTRA_WAIT_SEC = 60  # wait at most +60s after close + 295s
MIN_BAR_COVERAGE_RATIO = 0.90  # < 90% of active coins => status 'late'

# Historical OI timestamp shift applied strictly in derived 5m store only:
# [2026-11-16 00:00:00 UTC, 2026-12-21 00:00:00 UTC).
OI_SHIFT_START = 1794787200
OI_SHIFT_END = 1797811200
MISSING_LAG = np.int32(2_000_000_000)

# Reference classes (exact IDs matching audited engine)
CLS_CONTINUE_RISE = 0
CLS_NEAR_TOP = 1
CLS_FALLING = 2
CLS_FAILED_PUMP = 3
CLS_NORMAL = 4

CLASS_NAMES: dict[int, str] = {
    CLS_CONTINUE_RISE: "continue_rise",
    CLS_NEAR_TOP: "near_top",
    CLS_FALLING: "falling",
    CLS_FAILED_PUMP: "failed_pump",
    CLS_NORMAL: "normal",
}

# Mapping to UI PipClass literals in backend/api/desk_picks.py
PIP_CLASS_MAP: dict[int, str] = {
    CLS_CONTINUE_RISE: "rise",
    CLS_NEAR_TOP: "top",
    CLS_FALLING: "fall",
    CLS_FAILED_PUMP: "failed",
    CLS_NORMAL: "normal",
}

# Post-exit buy-back cooldown: 8 hours = 96 x 5m bars
BUYBACK_MIN_BARS = 96
# Pending entry max missed bars before dropping with exit_reason='entry_missing'
PENDING_ENTRY_MAX_MISSED_BARS = 3
# Pending exit max missed bars before closing without exit_price
PENDING_EXIT_MAX_MISSED_BARS = 3

# Symbols never picked (reference majors)
EXCLUDED_SYMBOLS: frozenset[str] = frozenset({"BTC-USDT-SWAP", "ETH-USDT-SWAP"})

# Heartbeat staleness threshold (seconds) matching Docker healthcheck & UI
HEARTBEAT_STALE_SECONDS = 12 * 60

# Library build rule version stored in manifest.json; mismatch forces rebuild at start.
# v2: per-kind >= 90% validity gate inside extract_window_577_checked.
# v3: Matching v4 (289-bar window, whole-ledger references, age-dependent T75/T50).
# v4: Matching v4-fix (causal 24h rise test + symmetric RMS relative distance d_rel).
# v5: Matching v4-gap (3-of-3 good_rising + T50(0), rising ends climax-2h & top every
#     30m from climax-2h..peak, 4h mean > 24h median turnover, no pre-24h ign in nm).
LIBRARY_RULE_VERSION = 5

# --- Matching v4 constants (24h pre-window + whole-ledger references) ---
V4_CLS_GOOD = 0
V4_CLS_FAILED = 1
V4_CLS_NEVER_MOVED = 2

V4_CLASS_NAMES: dict[int, str] = {
    V4_CLS_GOOD: "good",
    V4_CLS_FAILED: "failed",
    V4_CLS_NEVER_MOVED: "never_moved",
}

V4_PHASE_RISING = 0  # before top_zone_start (还在涨)
V4_PHASE_TOP = 1  # top_zone_start .. peak_epoch (到顶)
V4_PHASE_FALLING = 2  # after peak_epoch (下跌)
V4_PHASE_BAD = 3  # bad ledger (failed / never_moved)

V4_PHASE_NAMES: dict[int, str] = {
    V4_PHASE_RISING: "rising",
    V4_PHASE_TOP: "top",
    V4_PHASE_FALLING: "falling",
    V4_PHASE_BAD: "bad",
}

# Comparison-point kinds (Sec 2 & Sec 4)
V4_PT_GOOD_RISING = 0  # good cycle, before top_zone_start (supports buying)
V4_PT_GOOD_TOP = 1  # good cycle, top_zone_start / pre_top_30m / peak (opposes buying)
V4_PT_GOOD_FALLING = 2  # good cycle, after peak (opposes buying)
V4_PT_FAILED = 3  # failed pump (opposes buying)
V4_PT_NEVER_MOVED = 4  # never moved (opposes buying)

V4_POINT_KIND_NAMES: dict[int, str] = {
    V4_PT_GOOD_RISING: "good_rising",
    V4_PT_GOOD_TOP: "good_top",
    V4_PT_GOOD_FALLING: "good_falling",
    V4_PT_FAILED: "failed",
    V4_PT_NEVER_MOVED: "never_moved",
}

# Section 4 & 5 unified bar weights: bars 0..239 weight 1, bars 240..288+H weight 4
V4_LOW_WEIGHT_BARS = 240  # first 20 hours (weight 1)
V4_HIGH_WEIGHT_PRE_BARS = 49  # last 4 hours + latest bar (weight 4)
V4_BASE_DENOM = V4_LOW_WEIGHT_BARS + 4 * V4_HIGH_WEIGHT_PRE_BARS  # 436
V4_REL_NORM_FLOOR = 0.25  # RMS movement normalization floor (V4FIX Sec 3)
V4_HISTORY_BARS = 577  # 48h + 1 bar needed for causal 24h-before-u ignition test
V4_TOP_PRE_BARS = 24  # 2h before climax start counts as good_top, not good_rising
V4_TOP_STEP_BARS = 6  # 30m grid for good_top points from climax-2h to peak
V4_TURNOVER_RECENT_BARS = 48  # last 4h (48 x 5m) for rise-test turnover check

# Age grid in hours (and 5m bars) for T75 / T50 thresholds (Sec 5)
V4_AGE_HOURS: tuple[int, ...] = (0, 1, 2, 4, 8, 16, 24, 48, 72, 96, 120)
V4_AGE_BARS: tuple[int, ...] = tuple(h * 12 for h in V4_AGE_HOURS)
V4_MIN_COINS_H0 = 10
V4_MIN_COINS_AGE = 20
