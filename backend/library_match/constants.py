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
# v6: Structure-first matcher (10 kinds incl. whale/crowd split, Scale A buy/whole,
#     frozen 24h M_k, S_k post-buy B_eff/c & W_eff/c_whole from every 5m bar,
#     1 switch max, story facts & report group stored as facts).
# v7: Watch-first two-state entry (DEMAND/WEAKNESS, Active>=T from daily library),
#     straight/recovered confirmation + V6 library gate, leaving only on
#     back_below / two_weak / cycle_over (Lag & cycle position stored for record).
LIBRARY_RULE_VERSION = 7

# --- Matching v7 constants (starting settings, frozen for first 60 closed picks) ---
V7_LOOKBACK_BARS = 12  # 1h = 12 x 5m bars
V7_WATCH_MAX_BARS = 288  # 24h max watch duration
V7_ACTIVITY_PRIOR_BARS = 288  # prior 288 bars (24h) median for V and N
V7_RATIO_WINDOW_BARS = 4  # Amendment 2 #8: u in [t-3..t], prev in [u-15..u-12]
V7_CROWD_SHORT_LOOKBACK_BARS = 288  # 24h comparison for crowd_short tag
V7_EXIT_FILL_MAX_WAIT_BARS = 288  # wait for next observed close (flag delay > 1 bar)

# --- V8 "failed rebound, short" frozen constants (RECORD ONLY, no orders) ---
V8_RULE_VERSION = 8
V8_MIN_PUMP_RATIO = 1.90  # H / Lw >= 1.90
V8_OFF_HIGH_MULT = 0.95  # close(b) < 0.95 * H
V8_OI_DROP_1H_THRESH = -0.0053  # OI(t)/OI(t-12) - 1 < -0.0053
V8_TAKE_PROFIT_MULT = 0.995  # close(t) < 0.995 * fill
V8_FEE_ROUND_TRIP_PCT = 0.20  # 0.20% round-trip fee
V8_SHORT_WIN = 12  # 1h
V8_TP_HIGH_WIN = 36  # 3h
V8_NO_NEW_HIGH_WIN = 144  # 12h
V8_LOOKBACK_24H = 288  # 24h
V8_HIGH_WIN = 576  # 48h
V8_LOW_WIN = 864  # 72h (first possible decision bar index = 863)
V8_FIRST_DECISION_BAR = V8_LOW_WIN - 1  # 863

# --- Matching v6 constants ---
V6_KIND_NAMES: tuple[str, ...] = (
    "price",
    "oi",
    "turnover",
    "funding",
    "basis",
    "account_ls",
    "top_account_ls",
    "top_position_ls",
    "split",
    "spot",
)
V6_N_KINDS_ALL = 10
V6_N_KINDS_NO_SPOT = 9
V6_SPOT_KIND_IDX = 9

# R12 leaving-by-lag kinds: V6 kinds with turnover split into activity (ch 5-7)
# and taker_flow (ch 8-9); spot group includes spot (ch 22-27).
V6_LAG_KIND_NAMES: tuple[str, ...] = (
    "price",
    "oi",
    "activity",
    "taker_flow",
    "funding",
    "basis",
    "account_ls",
    "top_account_ls",
    "top_position_ls",
    "split",
    "spot",
)
V6_LAG_N_KINDS_ALL = 11
V6_LAG_N_KINDS_NO_SPOT = 10
V6_LAG_SIG_FLOOR = 0.05
V6_LAG_CLIP = 3.0
V6_LAG_BEHIND_DK_MIN = 0.15
V6_LAG_MIN_BEHIND_KINDS = 2
V6_LAG_MIN_COINS = 20
V6_LAG_TAU_FLOOR = 1e-6
V6_LAG_RULE_TAG = "R12"
V6_MAX_SWITCHES = 1
V6_MAX_AGE_BARS = 48 * 12  # 576 x 5m bars = 48 hours for c / c_whole running max
# R10 #1: 14-point age grid (5m .. 120h)
V6_AGE_BARS: tuple[int, ...] = (
    1,
    2,
    3,
    6,
    12,
    24,
    48,
    96,
    144,
    288,
    576,
    864,
    1152,
    1440,
)
V6_MK_FLOOR = 0.05  # R10 #2: B_raw = max_k (d_post_k / max(m_k, 0.05))
V6_ROUND_TRIP_FEE_PCT = 0.30  # 0.30% per round trip (R5)
V6_NEUTRAL_FUNDING_MAX_SCALED = 0.1001  # 0 .. 0.01% raw == 0 .. 0.10 scaled (R9 #1)
V6_POST_EXIT_OFFSETS_BARS: tuple[tuple[str, int], ...] = (
    ("1h", 12),
    ("4h", 48),
    ("24h", 288),
)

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
