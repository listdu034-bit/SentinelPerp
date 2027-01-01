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
LIBRARY_RULE_VERSION = 2
