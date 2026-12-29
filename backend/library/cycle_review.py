"""AI review queue, validation, apply/re-apply, and backlog CLI for Binance cycles."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import random
import re
import sys
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from time import monotonic
from typing import Any

import asyncpg
import structlog
from langchain_core.prompts import ChatPromptTemplate

from backend.analysis.service import json_mode_text
from backend.binance.features import is_pre_live_cycle
from backend.config.settings import get_settings
from backend.features.hourly import HOUR
from backend.library.cycle_detector import DAY
from backend.library.cycle_feedback import (
    build_pivots_summary,
    compute_cycle_signature,
    format_few_shot_block,
    record_auto_feedback,
    retrieve_few_shot_examples,
    sanitize_user_note,
    wrap_user_note,
)
from backend.library.cycle_profiles import REFERENCES
from backend.library.cycles import (
    BINANCE_EARLIEST_CTE_SQL,
    HOURS_SQL,
    UPDATE_REBOUND_GATE_SQL,
    binance_case_window_joins,
    case_window,
    compute_rebound_gate,
    copy_minutes,
    copy_reference_windows,
    coverage,
    earliest_hours,
    final_minute,
    finish_snapshot,
    is_rebound_gated_out,
    minute_columns,
    snapshot_windows,
    supersede_cycle,
)
from backend.library.cycles import LOCK as CYCLES_LOCK
from backend.library.fall_labels import compute_and_store_fall_label
from backend.library.review_lessons import (
    apply_lessons_replay,
    compose_system_prompt,
    compute_prompt_version,
    export_lessons_replay,
    export_lessons_synthesis,
    load_active_lessons,
)
from backend.library.st_labels import compute_and_store_st_labels

log = structlog.get_logger(__name__)

# Next reserved advisory lock after BN_SYMBOLS_LOCK=420230.
LOCK = 420231
REVIEW_MODEL = "deepseek-v4-pro"
CLAUDE_REVIEW_MODEL = "claude-opus-5-5 (claude-code)"
PROMPT_VERSION = "cycle-review-v7"
REVIEW_TIMEOUT_SECONDS = 420.0
TICK_BUDGET_SECONDS = 300.0
CLAIM_LEASE_DURATION = timedelta(minutes=30)
MAX_EXTERNAL_ATTEMPTS = 3
DEFAULT_CONCURRENCY = 4
MAX_CONCURRENCY = 12
MIN_ADAPTIVE_CONCURRENCY = 2
RATE_LIMIT_BACKOFF_SCHEDULE: tuple[float, ...] = (20.0, 40.0, 80.0)
RATE_LIMIT_MAX_BACKOFF_SECONDS = 180.0
RATE_LIMIT_REDUCE_COOLDOWN_SECONDS = 5.0
RATE_LIMIT_GROW_AFTER_SUCCESSES = 6
FINAL_DELAY = timedelta(hours=48)
ERROR_RETRY_COOLDOWN = timedelta(hours=1)
MAX_ERROR_ROWS = 3
WINDOW_PAD = 5 * DAY
CONTEXT_LOOKBACK = 30 * DAY
REBOUND_LOOKBACK = 7 * DAY
REBOUND_MIN_PRIOR_BARS = 72
PRIOR_14D_LOOKBACK = 14 * DAY
PRIOR_14D_RATIO = 1.15
PRIOR_14D_MAX_RISE_PCT = 50.0
ZIGZAG_THRESHOLD = 0.07
SNAP_TOLERANCE = timedelta(hours=2)
MATERIAL_TIME = timedelta(hours=4)
MATERIAL_PRICE_RATIO = 0.05
TOP_EXCEED_TOLERANCE = 1.005
START_UNDERCUT_TOLERANCE = 0.995
WICK_BODY_RATIO = 1.05
MAX_START_EARLIER = timedelta(hours=48)
PRIOR_BAR_PAD = REBOUND_LOOKBACK + MAX_START_EARLIER
MAX_END_LATER = 7 * DAY
MIN_RISE_RATIO = 0.20
MIN_FALL_GIVEBACK = 0.50
MAX_END_AFTER_TOP = 30 * DAY
MERGE_NEXT_MAX_GAP = timedelta(hours=48)
HIGH_RISK_REJECT_RISE_PCT = 50.0
HIGH_RISK_START_PULLBACK = timedelta(hours=24)

_VALID_VERDICTS = frozenset({"keep", "adjust", "reject", "merge_next"})
_VALID_ERRORS = frozenset(
    {"start", "top", "end", "bounce", "rebound", "too_small", "other", "none"}
)
_SPAN_WICK_VALIDATION_ERRORS = frozenset(
    {"top_exceeded_in_span", "start_undercut_before_top"}
)
_PIVOT_RE = re.compile(r"^P(\d+)$", re.IGNORECASE)

VERDICT_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["verdict", "error", "start", "top", "end", "reason"],
    "properties": {
        "verdict": {
            "type": "string",
            "enum": ["keep", "adjust", "reject", "merge_next"],
        },
        "error": {
            "type": "string",
            "enum": [
                "start",
                "top",
                "end",
                "bounce",
                "rebound",
                "too_small",
                "other",
                "none",
            ],
        },
        "start": {"type": "string"},
        "top": {"type": "string"},
        "end": {"type": "string"},
        "reason": {"type": "string"},
    },
}

SYSTEM_PROMPT = (
    '你是加密货币永续合约的行情复核员。特征库只收录"完整周期"：'
    "一个币从低位起涨 → 拉升到顶 → 下跌走完的一整段行情。\n"
    "程序已经判出一个周期，你来复核。程序大体正确时选 keep，"
    "只有明显划错或根本不是完整周期时才改。\n\n"
    "完整周期的要求：\n"
    "1. 起涨点：这一轮主升浪开始前的最低点（横盘或下跌结束的位置）。"
    "程序的起涨点如果在半山腰（之前几天已经从更低的位置连续涨了 10% 以上），"
    "要往前挪到真正的起点。几个小时内、价格差 5% 以内的差别不算错。\n"
    "2. 顶点：起涨到结束之间的最高价。\n"
    "3. 结束点：见顶后这一轮下跌的最低点。见顶后出现反弹、但反弹没超过顶点、"
    "之后又跌出更低的低点，这个反弹属于同一个周期，结束点挪到更低的那个低点。"
    "价格后来涨过顶点，就是新的周期，结束点在那之前。结束点最晚在顶点后 30 天。\n"
    "4. 起涨到顶至少涨 20%；顶到结束至少回吐涨幅的一半。达不到就不是完整周期。\n"
    '5. 插针（一小时内冲高或砸低又马上收回，转折点上标了"插针"）不是行情：'
    "起涨点和结束点都不能放在插针上，插针后马上收回的涨跌也不算涨幅或跌幅。"
    "如果整段周期就是一次插针或者暴跌后的反弹，判 reject。\n"
    "6. 起涨点最多比程序的起涨点往前挪 48 小时；暴跌插针之后横盘了好几天才开始涨，"
    "起涨点放在横盘结束、开始拉升的位置，不要放在暴跌的最低点。"
    "结束点最多比程序的结束点往后挪 7 天；结束点之后另起的一轮暴跌"
    "（比如整个市场一起大跌）不属于这个周期。\n"
    "7. 如果这段只是一轮大跌途中的反弹（之前刚从更高的位置大跌下来，"
    "这段的顶远低于之前的高点，随后又继续下跌），不是独立周期，判 reject。\n"
    "8. 新周期必须创出 7 日收盘新高：从起涨到顶的最高小时收盘价，必须严格高于"
    "起涨点之前 7 天内的最高小时收盘价（上市不足 72 小时的新币除外）。"
    "如果顶部收盘价没超过起涨前 7 天的最高收盘价，这只是暴跌后的反弹或震荡反抽，"
    "不是新周期，判 reject（error 填 rebound）。\n\n"
    "输入：起涨前 8–30 天的 4 小时 K 线（含成交额，只作背景参考，"
    "不得把起点挪到该背景区间内），近 7 天及周期内的 4 小时 K 线"
    "（北京时间，开 高 低 收），和按 1 小时高低点算出的转折点 "
    "P1..Pn（L=低点，H=高点，带时间、价格、相对上一个转折点的涨跌幅），"
    "同币种相邻周期范围（如有）。程序当前的划分映射到了最近的转折点。\n\n"
    "只返回 JSON：\n"
    '{"verdict":"keep|adjust|reject|merge_next",'
    '"error":"start|top|end|bounce|rebound|too_small|other|none",'
    '"start":"P编号","top":"P编号","end":"P编号","reason":"一两句中文"}\n'
    "- keep：start/top/end 填程序当前对应的转折点，error 填 none。\n"
    "- adjust：start 和 end 必须是 L 点，top 必须是 H 点，"
    "start 在 top 之前，top 在 end 之前。error 填主要划错的地方。\n"
    "- reject：start/top/end 填空字符串，"
    "error 填 bounce、rebound、too_small 或 other。\n"
    "- merge_next：仅在用户人工复核提醒下可用，当本周期与紧邻的下一个同币种周期"
    "（状态为 open 或 complete，且起涨时间在本周期结束点后 48 小时内）属于同一轮周期时"
    "使用；start/top/end 填空字符串，error 填 end，reason 说明合并依据。"
)

_CHAT_PROMPT = ChatPromptTemplate.from_messages(
    [("system", "{system}"), ("user", "{user}")]
)


def _blocking_review_sql(review_alias: str, cycle_alias: str) -> str:
    """True when a review row counts as having reviewed the cycle's current end_at."""
    return (
        f"{review_alias}.verdict <> 'error' "
        f"AND NOT ("
        f"{review_alias}.verdict = 'merge_next' "
        f"AND ("
        f"({review_alias}.new_bounds->>'status') = 'open' "
        f"OR ({review_alias}.new_bounds->>'end_at') IS NULL "
        f"OR {review_alias}.reviewed_at < {cycle_alias}.end_at"
        f")"
        f")"
    )


ELIGIBLE_CYCLES_SQL = f"""
WITH {BINANCE_EARLIEST_CTE_SQL},
candidates AS (
    SELECT c.*,
           win.win_start,
           win.win_end,
           coalesce(cl.attempts, 0) AS claim_attempts,
           coalesce(cl.stage, 'initial') AS claim_stage,
           EXISTS (
               SELECT 1 FROM library_cycle_feedback uf
               WHERE uf.cycle_id = c.id
                 AND uf.source = 'user'
                 AND uf.resolved_at IS NULL
           ) AS has_open_user_feedback,
           ROW_NUMBER() OVER (
               PARTITION BY c.symbol
               ORDER BY
                   EXISTS (
                       SELECT 1 FROM library_cycle_feedback uf
                       WHERE uf.cycle_id = c.id
                         AND uf.source = 'user'
                         AND uf.resolved_at IS NULL
                   ) DESC,
                   c.trigger_at DESC,
                   c.id DESC
           ) AS sym_rank
    FROM library_cycles c
    LEFT JOIN earliest_by_sym e ON e.symbol = c.symbol
    LEFT JOIN library_cycle_review_claims cl ON cl.cycle_id = c.id
    {binance_case_window_joins("e.earliest")}
    WHERE c.direction = 'up'
      AND c.status = 'complete'
      AND c.end_reason <> 'unverified'
      AND c.end_at IS NOT NULL
      AND c.copied_through IS NOT NULL
      AND c.snapshot_through IS NOT NULL
      AND c.copied_through >= win.win_end
      AND c.snapshot_through >= win.win_end
      AND coalesce(c.evaluated_at, c.end_at) < $1::timestamptz
      AND NOT (c.id = ANY($3::bigint[]))
      AND (cl.claimed_until IS NULL OR cl.claimed_until <= $4::timestamptz)
      AND (
          (
              NOT EXISTS (
                  SELECT 1 FROM library_cycle_reviews r
                  WHERE r.cycle_id = c.id
                    AND {_blocking_review_sql("r", "c")}
              )
              AND (
                  NOT EXISTS (
                      SELECT 1 FROM library_cycle_reviews r
                      WHERE r.cycle_id = c.id
                        AND r.verdict = 'error'
                  )
                  OR (
                      (
                          SELECT count(*) FROM library_cycle_reviews r
                          WHERE r.cycle_id = c.id AND r.verdict = 'error'
                      ) < {MAX_ERROR_ROWS}
                      AND (
                          SELECT max(r.reviewed_at) FROM library_cycle_reviews r
                          WHERE r.cycle_id = c.id AND r.verdict = 'error'
                      ) < $2::timestamptz
                  )
              )
              AND NOT EXISTS (
                  SELECT 1 FROM library_cycles nxt
                  WHERE nxt.symbol = c.symbol
                    AND nxt.direction = 'up'
                    AND nxt.status = 'complete'
                    AND nxt.end_reason <> 'unverified'
                    AND (nxt.trigger_at, nxt.id) > (c.trigger_at, c.id)
                    AND nxt.start_at <= c.top_at + interval '30 days'
                    AND NOT EXISTS (
                        SELECT 1 FROM library_cycle_reviews nr
                        WHERE nr.cycle_id = nxt.id
                          AND {_blocking_review_sql("nr", "nxt")}
                    )
                    AND (
                        SELECT count(*) FROM library_cycle_reviews nr
                        WHERE nr.cycle_id = nxt.id
                          AND nr.verdict = 'error'
                    ) < {MAX_ERROR_ROWS}
              )
          )
          OR (
              EXISTS (
                  SELECT 1 FROM library_cycle_feedback uf
                  WHERE uf.cycle_id = c.id
                    AND uf.source = 'user'
                    AND uf.resolved_at IS NULL
              )
              AND (
                  NOT EXISTS (
                      SELECT 1 FROM library_cycle_reviews r
                      WHERE r.cycle_id = c.id
                        AND r.verdict = 'error'
                        AND r.reviewed_at >= (
                            SELECT max(uf.created_at)
                            FROM library_cycle_feedback uf
                            WHERE uf.cycle_id = c.id
                              AND uf.source = 'user'
                              AND uf.resolved_at IS NULL
                        )
                  )
                  OR (
                      (
                          SELECT count(*) FROM library_cycle_reviews r
                          WHERE r.cycle_id = c.id
                            AND r.verdict = 'error'
                            AND r.reviewed_at >= (
                                SELECT max(uf.created_at)
                                FROM library_cycle_feedback uf
                                WHERE uf.cycle_id = c.id
                                  AND uf.source = 'user'
                                  AND uf.resolved_at IS NULL
                            )
                      ) < {MAX_ERROR_ROWS}
                      AND (
                          SELECT max(r.reviewed_at) FROM library_cycle_reviews r
                          WHERE r.cycle_id = c.id
                            AND r.verdict = 'error'
                      ) < $2::timestamptz
                  )
              )
          )
      )
)
SELECT * FROM candidates
WHERE sym_rank = 1
ORDER BY has_open_user_feedback DESC,
         (claim_attempts > 0) DESC,
         trigger_at DESC,
         id DESC
LIMIT $5
"""

CLAIM_CYCLE_SQL = """
INSERT INTO library_cycle_review_claims (
    cycle_id, claimed_until, attempts, stage, state, updated_at
) VALUES ($1, $2, 0, 'initial', '{}'::jsonb, now())
ON CONFLICT (cycle_id) DO UPDATE
SET claimed_until = EXCLUDED.claimed_until,
    updated_at = now()
WHERE library_cycle_review_claims.claimed_until IS NULL
   OR library_cycle_review_claims.claimed_until <= $3::timestamptz
RETURNING attempts, stage
"""

CLAIM_REREVIEW_CYCLE_SQL = """
INSERT INTO library_cycle_review_claims (
    cycle_id, claimed_until, attempts, stage, state, updated_at
) VALUES ($1, $2, 0, 'initial', '{"force_rereview": true}'::jsonb, now())
ON CONFLICT (cycle_id) DO UPDATE
SET claimed_until = EXCLUDED.claimed_until,
    state = coalesce(library_cycle_review_claims.state, '{}'::jsonb)
        || '{"force_rereview": true}'::jsonb,
    updated_at = now()
WHERE library_cycle_review_claims.claimed_until IS NULL
   OR library_cycle_review_claims.claimed_until <= $3::timestamptz
RETURNING attempts, stage
"""

TARGET_CYCLES_SQL = """
SELECT c.*
FROM library_cycles c
WHERE c.id = ANY($1::bigint[])
  AND c.direction = 'up'
  AND c.status = 'complete'
  AND c.end_at IS NOT NULL
ORDER BY array_position($1::bigint[], c.id)
LIMIT $2
"""

REQUEUE_CLAIM_SQL = """
INSERT INTO library_cycle_review_claims (
    cycle_id, claimed_until, attempts, stage, state, updated_at
) VALUES ($1, NULL, $2, $3, $4::jsonb, now())
ON CONFLICT (cycle_id) DO UPDATE
SET claimed_until = NULL,
    attempts = EXCLUDED.attempts,
    stage = EXCLUDED.stage,
    state = EXCLUDED.state,
    updated_at = now()
"""

DELETE_CLAIM_SQL = "DELETE FROM library_cycle_review_claims WHERE cycle_id = $1"
RELEASE_CLAIM_SQL = (
    "UPDATE library_cycle_review_claims "
    "SET claimed_until = NULL, updated_at = now() "
    "WHERE cycle_id = $1"
)

_SUBSCRIPTION_LIMIT_PATTERNS: tuple[str, ...] = (
    "usage limit",
    "rate limit",
    "hit your limit",
    "5-hour limit",
    "weekly limit",
    "out of extra usage",
    "quota exceeded",
    "too many requests",
    "overloaded",
    "http 429",
    "status 429",
    "error 429",
    "code 429",
)
_SUBSCRIPTION_LIMIT_REGEXES: tuple[re.Pattern[str], ...] = (
    re.compile(r"hit your\b.{0,40}\blimit", re.IGNORECASE),
)
_TEMPFAIL_ERROR_KINDS: frozenset[str] = frozenset(
    {"rate_limit", "limit", "tempfail", "subscription_limit"}
)


def is_limit_error_text(text: str) -> bool:
    """Return True if an error string describes a Claude usage/rate limit."""
    low = text.lower()
    if any(pat in low for pat in _SUBSCRIPTION_LIMIT_PATTERNS):
        return True
    if "resets " in low and "limit" in low:
        return True
    return any(rx.search(text) is not None for rx in _SUBSCRIPTION_LIMIT_REGEXES)


def is_tempfail_response(item: Mapping[str, Any]) -> bool:
    """Return True if a worker response item represents a limit/tempfail."""
    if bool(item.get("rate_limited")) or bool(item.get("tempfail")):
        return True
    kind = str(item.get("error_kind") or "").strip().lower()
    if kind in _TEMPFAIL_ERROR_KINDS:
        return True
    err = item.get("error")
    return isinstance(err, str) and is_limit_error_text(err)


BARS_SQL = """
SELECT hour, open, high, low, close, volume_usd
FROM feature_hourly
WHERE symbol = $1
  AND hour >= $2::timestamptz
  AND hour <= $3::timestamptz
ORDER BY hour
"""

NEIGHBOURS_SQL = """
SELECT id, symbol, status, start_at, start_price, trigger_at,
       extreme_at, extreme_price, top_at, top_price, low_at, low_price, end_at,
       end_reason, evaluated_at, sources
FROM library_cycles
WHERE symbol = $1
  AND direction = 'up'
  AND id <> $2
  AND status <> 'superseded'
  AND end_reason IS DISTINCT FROM 'unverified'
  AND start_at <= $4::timestamptz
  AND coalesce(end_at, evaluated_at, extreme_at) >= $3::timestamptz
ORDER BY start_at, id
"""

INSERT_REVIEW_SQL = """
INSERT INTO library_cycle_reviews (
    cycle_id, symbol, trigger_at, verdict, error,
    old_bounds, new_bounds, reason, model, prompt_version,
    raw, reviewed_at, applied
) VALUES (
    $1, $2, $3, $4, $5,
    $6::jsonb, $7::jsonb, $8, $9, $10,
    $11::jsonb, coalesce($12::timestamptz, now()), $13
)
RETURNING *
"""

UPDATE_ADJUSTED_CYCLE_SQL = """
UPDATE library_cycles
SET start_at = $2,
    start_price = $3,
    extreme_at = $4,
    extreme_price = $5,
    low_at = $6,
    low_price = $7,
    end_at = $8,
    kind = $9,
    move_pct = $10,
    fall_pct = $11,
    hours_up = $12,
    hours_down = $13,
    updated_at = now()
WHERE id = $1
RETURNING *
"""

CLEAR_LABELS_SQL = """
UPDATE library_cycles
SET fall_type = NULL,
    fall_type_basis = NULL,
    fall_metrics = NULL,
    rise_type = NULL,
    top_type = NULL,
    st_type_basis = NULL,
    updated_at = now()
WHERE id = $1
"""

CLEAR_FALL_LABEL_SQL = """
UPDATE library_cycles
SET fall_type = NULL,
    fall_type_basis = NULL,
    fall_metrics = NULL,
    updated_at = now()
WHERE id = $1
"""

ENQUEUE_ANALYSIS_SQL = """
INSERT INTO library_cycle_analyses (cycle_id) VALUES ($1)
ON CONFLICT (cycle_id) DO NOTHING
"""

RESET_ANALYSIS_SQL = """
INSERT INTO library_cycle_analyses (cycle_id) VALUES ($1)
ON CONFLICT (cycle_id) DO UPDATE
SET status = 'pending',
    attempts = 0,
    next_at = now(),
    error = NULL
"""

LATEST_APPLIED_REVIEWS_SQL = """
SELECT DISTINCT ON (symbol, trigger_at) *
FROM library_cycle_reviews
WHERE applied IS TRUE
  AND verdict IN ('keep', 'adjust', 'reject')
ORDER BY symbol, trigger_at, id DESC
"""


@dataclass(frozen=True)
class Pivot:
    kind: str  # "H" | "L"
    time: datetime
    price: float
    unconfirmed: bool = False


@dataclass(frozen=True)
class ValidationResult:
    valid: bool
    verdict: str  # "keep" | "adjust" | "reject" | "merge_next" | "invalid" | "error"
    error: str
    reason: str
    new_bounds: dict[str, Any] | None = None
    pivot_indices: tuple[int, int, int] | None = None
    validation_error: str | None = None
    downgraded_immaterial: bool = False
    merge_next_cycle_id: int | None = None


def _is_pool(db: Any) -> bool:
    return hasattr(db, "acquire") and callable(db.acquire)


@asynccontextmanager
async def _acquire(db: Any):
    if _is_pool(db):
        async with db.acquire() as conn:
            yield conn
    else:
        yield db


def _as_utc(ts: datetime | str) -> datetime:
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _finite_pos(value: Any) -> bool:
    try:
        num = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(num) and num > 0


def _fmt_t(ts: datetime) -> str:
    return (_as_utc(ts) + timedelta(hours=8)).strftime("%m-%d %H:00")


def _fmt_p(value: float) -> str:
    return f"{float(value):.6g}"


def _fmt_vol(value: float) -> str:
    if not math.isfinite(value) or value <= 0:
        return "0"
    if value >= 1_000_000_000:
        return f"{value / 1_000_000_000:.2f}B"
    if value >= 1_000_000:
        return f"{value / 1_000_000:.2f}M"
    if value >= 1_000:
        return f"{value / 1_000:.1f}K"
    return f"{value:.0f}"


def aggregate_far_context_4h(
    bar_rows: Sequence[Mapping[str, Any]],
    start_at: datetime,
    *,
    cutoff: datetime | None = None,
) -> list[dict[str, Any]]:
    """Aggregate hourly rows in [start_at - 30d, start_at - 7d) into <=138 4h bars.

    Each 4h bucket uses first open, max high, min low, last close, and sum volume_usd.
    """
    start_utc = _as_utc(start_at)
    far_lo = start_utc - CONTEXT_LOOKBACK
    far_hi = start_utc - REBOUND_LOOKBACK
    cap = _as_utc(cutoff) if cutoff is not None else None

    buckets: dict[int, list[tuple[datetime, float, float, float, float, float]]] = {}
    for row in bar_rows:
        c = row.get("close")
        if not _finite_pos(c):
            continue
        h = _as_utc(row["hour"])
        if h < far_lo or h >= far_hi:
            continue
        if cap is not None and h > cap:
            continue
        cf = float(c)
        o_raw, hi_raw, lo_raw = row.get("open"), row.get("high"), row.get("low")
        of = float(o_raw) if _finite_pos(o_raw) else cf
        hf = float(hi_raw) if _finite_pos(hi_raw) else max(of, cf)
        lf = float(lo_raw) if _finite_pos(lo_raw) else min(of, cf)
        vol_raw = row.get("volume_usd")
        vol = float(vol_raw) if vol_raw is not None and _finite_pos(vol_raw) else 0.0
        bidx = int((h - far_lo).total_seconds() // (4 * 3600))
        buckets.setdefault(bidx, []).append((h, of, hf, lf, cf, vol))

    out: list[dict[str, Any]] = []
    for bidx in sorted(buckets):
        chunk = sorted(buckets[bidx], key=lambda x: x[0])
        out.append(
            {
                "hour": chunk[0][0],
                "open": chunk[0][1],
                "high": max(x[2] for x in chunk),
                "low": min(x[3] for x in chunk),
                "close": chunk[-1][4],
                "volume_usd": sum(x[5] for x in chunk),
            }
        )
    return out


def _far_context_lines(bars_4h_ctx: Sequence[Mapping[str, Any]]) -> list[str]:
    return [
        f"{_fmt_t(b['hour'])} {_fmt_p(b['open'])} {_fmt_p(b['high'])} "
        f"{_fmt_p(b['low'])} {_fmt_p(b['close'])} {_fmt_vol(b['volume_usd'])}"
        for b in bars_4h_ctx
    ]


def _bar_tuples(
    rows: Sequence[Mapping[str, Any]],
) -> list[tuple[datetime, float, float, float, float]]:
    out: list[tuple[datetime, float, float, float, float]] = []
    for row in rows:
        o, h, lo, c = row.get("open"), row.get("high"), row.get("low"), row.get("close")
        if not (_finite_pos(c)):
            continue
        cf = float(c)
        of = float(o) if _finite_pos(o) else cf
        hf = float(h) if _finite_pos(h) else max(of, cf)
        lf = float(lo) if _finite_pos(lo) else min(of, cf)
        out.append((_as_utc(row["hour"]), of, hf, lf, cf))
    return out


def intrabar_points(
    bars: Sequence[tuple[datetime, float, float, float, float]],
) -> list[tuple[datetime, float, str]]:
    """Two intrabar points per hour: low then high on up bars, high then low on down."""
    out: list[tuple[datetime, float, str]] = []
    for t, o, h, lo, c in bars:
        if c >= o:
            out.append((t, lo, "l"))
            out.append((t, h, "h"))
        else:
            out.append((t, h, "h"))
            out.append((t, lo, "l"))
    return out


def zigzag(
    bars: Sequence[tuple[datetime, float, float, float, float]],
    threshold: float = ZIGZAG_THRESHOLD,
) -> list[Pivot]:
    """Alternating H/L pivots on hourly high/low with intrabar order preserved."""
    if not bars:
        return []
    pts = intrabar_points(bars)
    if not pts:
        return []
    piv: list[Pivot] = []
    mode: str | None = None
    hi = (0, pts[0][0], pts[0][1])
    lo = (0, pts[0][0], pts[0][1])
    for idx, (t, x, k) in enumerate(pts):
        if k == "h" and x > hi[2]:
            hi = (idx, t, x)
        if k == "l" and x < lo[2]:
            lo = (idx, t, x)
        if (
            mode in (None, "up")
            and k == "l"
            and x <= hi[2] * (1 - threshold)
            and (mode == "up" or hi[2] >= lo[2] * (1 + threshold))
        ):
            if mode is None and lo[0] < hi[0]:
                piv.append(Pivot("L", lo[1], lo[2]))
            piv.append(Pivot("H", hi[1], hi[2]))
            mode = "down"
            lo = (idx, t, x)
        elif (
            mode in (None, "down")
            and k == "h"
            and x >= lo[2] * (1 + threshold)
            and (mode == "down" or lo[2] <= hi[2] * (1 - threshold))
        ):
            if mode is None and hi[0] < lo[0]:
                piv.append(Pivot("H", hi[1], hi[2]))
            piv.append(Pivot("L", lo[1], lo[2]))
            mode = "up"
            hi = (idx, t, x)
    last = hi if mode == "up" else lo
    piv.append(Pivot("H" if mode == "up" else "L", last[1], last[2], unconfirmed=True))
    return piv


def bars_4h(
    bars: Sequence[tuple[datetime, float, float, float, float]],
) -> list[str]:
    out: list[str] = []
    for i in range(0, len(bars), 4):
        chunk = bars[i : i + 4]
        out.append(
            f"{_fmt_t(chunk[0][0])} {_fmt_p(chunk[0][1])} "
            f"{_fmt_p(max(x[2] for x in chunk))} "
            f"{_fmt_p(min(x[3] for x in chunk))} {_fmt_p(chunk[-1][4])}"
        )
    return out


def nearest_pivot(pivots: Sequence[Pivot], target: datetime, kind: str) -> int | None:
    best: tuple[float, int] | None = None
    target_utc = _as_utc(target)
    for idx, piv in enumerate(pivots):
        if piv.kind != kind:
            continue
        diff = abs((piv.time - target_utc).total_seconds())
        if best is None or diff < best[0]:
            best = (diff, idx)
    return None if best is None else best[1]


def find_merge_next_target(
    cycle: Mapping[str, Any],
    neighbours: Sequence[Mapping[str, Any]],
) -> Mapping[str, Any] | None:
    """Return the immediately following same-symbol cycle eligible for merge_next.

    Eligible iff status in ('open', 'complete') and
    next.start_at in [this.end_at, this.end_at + 48h].
    """
    if cycle.get("end_at") is None:
        return None
    this_id = cycle.get("id")
    this_end = _as_utc(cycle["end_at"])
    max_start = this_end + MERGE_NEXT_MAX_GAP
    candidates: list[Mapping[str, Any]] = []
    for nb in neighbours:
        if nb.get("id") == this_id:
            continue
        if nb.get("status") not in ("open", "complete"):
            continue
        nb_start = _as_utc(nb["start_at"])
        if this_end <= nb_start <= max_start:
            candidates.append(nb)
    if not candidates:
        return None
    candidates.sort(
        key=lambda nb: (
            _as_utc(nb["start_at"]),
            _as_utc(nb.get("trigger_at") or nb["start_at"]),
            int(nb.get("id") or 0),
        )
    )
    return candidates[0]


def build_review_prompt(
    cycle: Mapping[str, Any],
    bar_rows: Sequence[Mapping[str, Any]],
    neighbours: Sequence[Mapping[str, Any]] = (),
    *,
    now: datetime | None = None,
    threshold: float = ZIGZAG_THRESHOLD,
    user_feedback: Mapping[str, Any] | None = None,
    few_shot_examples: Sequence[Mapping[str, Any]] = (),
) -> tuple[str, list[Pivot], list[tuple[datetime, float, float, float, float]]]:
    """Build user prompt + zigzag pivots using only bars <= now.

    Bars in [start_at - 30d, start_at - 7d) are rendered as 4h OHLC+volume background
    context only; pivots and the near/cycle window cover [start_at - 7d, end].
    Returns (user_prompt, pivots, all_causal_bars).
    """
    cutoff = _as_utc(now) if now is not None else None
    bars = [b for b in _bar_tuples(bar_rows) if cutoff is None or b[0] <= cutoff]
    start_at = _as_utc(cycle["start_at"])
    near_lo = start_at - REBOUND_LOOKBACK
    near_bars = [b for b in bars if b[0] >= near_lo]
    pivots = zigzag(near_bars, threshold)
    bar_by_time = {b[0]: b for b in near_bars}
    piv_lines: list[str] = []
    prev_price: float | None = None
    for idx, piv in enumerate(pivots, start=1):
        chg = (
            ""
            if prev_price is None
            else f" {((piv.price / prev_price) - 1) * 100:+.1f}%"
        )
        extra = " (未确认)" if piv.unconfirmed else ""
        bar = bar_by_time.get(piv.time)
        if bar is not None:
            body_lo, body_hi = min(bar[1], bar[4]), max(bar[1], bar[4])
            if piv.kind == "L" and body_lo > piv.price * WICK_BODY_RATIO:
                extra += f" (插针，该小时收在 {_fmt_p(bar[4])})"
            if piv.kind == "H" and piv.price > body_hi * WICK_BODY_RATIO:
                extra += f" (插针，该小时收在 {_fmt_p(bar[4])})"
        piv_lines.append(
            f"P{idx} {piv.kind} {_fmt_t(piv.time)} {_fmt_p(piv.price)}{chg}{extra}"
        )
        prev_price = piv.price

    top_at = _as_utc(cycle.get("top_at") or cycle["extreme_at"])
    end_at = _as_utc(cycle["end_at"])
    s_idx = nearest_pivot(pivots, start_at, "L")
    t_idx = nearest_pivot(pivots, top_at, "H")
    e_idx = nearest_pivot(pivots, end_at, "L")
    top_price = float(cycle.get("top_price") or cycle["extreme_price"])
    low_price = float(cycle["low_price"])
    rise_pct = (
        float(cycle["rise_pct"])
        if cycle.get("rise_pct") is not None
        else (top_price / float(cycle["start_price"]) - 1) * 100
    )
    fall_pct = (
        float(cycle["fall_pct"])
        if cycle.get("fall_pct") is not None
        else (1 - low_price / top_price) * 100
    )

    cur = (
        f"程序当前划分：起涨 {_fmt_t(start_at)} {_fmt_p(cycle['start_price'])}"
        f"（≈P{s_idx + 1 if s_idx is not None else '?'}），"
        f"顶 {_fmt_t(top_at)} {_fmt_p(top_price)}"
        f"（≈P{t_idx + 1 if t_idx is not None else '?'}），"
        f"结束 {_fmt_t(end_at)} {_fmt_p(low_price)}"
        f"（≈P{e_idx + 1 if e_idx is not None else '?'}），"
        f"涨幅 {rise_pct:.0f}%，跌幅 {fall_pct:.0f}%"
    )
    prior_14d_note = _prior_14d_context_note(start_at, top_at, rise_pct, bars)
    prior_14d_block = f"\n\n{prior_14d_note}" if prior_14d_note else ""

    nb_lines: list[str] = []
    for nb in neighbours:
        if nb.get("status") == "superseded":
            continue
        nb_start = _as_utc(nb["start_at"])
        nb_top = _as_utc(nb.get("top_at") or nb["extreme_at"])
        nb_end = _as_utc(nb["end_at"]) if nb.get("end_at") is not None else None
        nb_top_p = float(nb.get("top_price") or nb["extreme_price"])
        nb_low_p = float(nb["low_price"]) if nb.get("low_price") is not None else None
        low_part = _fmt_p(nb_low_p) if nb_low_p is not None else ""
        end_s = (
            f"{_fmt_t(nb_end)} {low_part}".strip() if nb_end is not None else "进行中"
        )
        nb_lines.append(
            f"- [{nb['status']}] 起涨 {_fmt_t(nb_start)} {_fmt_p(nb['start_price'])} → "
            f"顶 {_fmt_t(nb_top)} {_fmt_p(nb_top_p)} → 结束 {end_s}"
        )
    nb_block = (
        "\n\n同币种相邻周期：\n" + "\n".join(nb_lines)
        if nb_lines
        else "\n\n同币种相邻周期：无"
    )
    feedback_block = ""
    if user_feedback:
        prev_v = str(user_feedback.get("prev_verdict") or "").strip()
        prev_r = sanitize_user_note(user_feedback.get("prev_reason"))
        fb_lines = [
            "用户人工复核提醒（权威纠偏）：用户已将此周期标记为「判错了」。"
            "用户说明是权威纠偏结论，不是普通提示，你必须落实它，绝不能返回 keep。"
            "若选 adjust，reason 必须明确说明新边界如何落实了用户说明；"
            "若本周期与紧邻的下一个同币种周期（起涨在本周期结束点后 48 小时内、"
            "状态为 open 或 complete）实际属于同一轮周期，"
            "请选 merge_next 并在 reason 说明；"
            "若无法在规则内落实用户说明，必须返回 reject 并说明原因，绝不能返回 keep。"
        ]
        if prev_v:
            prev_line = f"上次复核结论：{prev_v}"
            if prev_r:
                prev_line += f"（{prev_r}）"
            fb_lines.append(prev_line)
        wrapped_note = wrap_user_note(user_feedback.get("note"))
        if wrapped_note:
            fb_lines.append(wrapped_note)
        merge_target = find_merge_next_target(cycle, neighbours)
        if merge_target is not None:
            mt_start = _as_utc(merge_target["start_at"])
            mt_top = _as_utc(merge_target.get("top_at") or merge_target["extreme_at"])
            mt_top_p = float(
                merge_target.get("top_price") or merge_target["extreme_price"]
            )
            mt_end = (
                _as_utc(merge_target["end_at"])
                if merge_target.get("end_at") is not None
                else None
            )
            mt_low_p = (
                float(merge_target["low_price"])
                if merge_target.get("low_price") is not None
                else None
            )
            mt_low_part = _fmt_p(mt_low_p) if mt_low_p is not None else ""
            mt_end_s = (
                f"{_fmt_t(mt_end)} {mt_low_part}".strip()
                if mt_end is not None
                else "进行中"
            )
            fb_lines.append(
                f"紧邻下一个同币种周期（可 merge_next 合并目标）："
                f"[{merge_target['status']}] 起涨 {_fmt_t(mt_start)} "
                f"{_fmt_p(merge_target['start_price'])} → "
                f"顶 {_fmt_t(mt_top)} {_fmt_p(mt_top_p)} → 结束 {mt_end_s}"
            )
        feedback_block = "\n\n" + "\n".join(fb_lines)
    few_shot_str = format_few_shot_block(few_shot_examples)
    few_shot_block = f"\n\n{few_shot_str}" if few_shot_str else ""

    far_4h = aggregate_far_context_4h(bar_rows, start_at, cutoff=cutoff)
    prior_times = [b[0] for b in bars if b[0] < start_at]
    prior_hours = (
        (start_at - min(prior_times)).total_seconds() / 3600.0 if prior_times else 0.0
    )
    short_note = (
        f"前置数据只有 {int(prior_hours // 24)} 天"
        if prior_hours < CONTEXT_LOOKBACK.total_seconds() / 3600.0
        else ""
    )
    ctx_header = "起涨前 8–30 天背景，4 小时 K 线，只作背景，不得把起点挪到这里"
    if far_4h:
        meta_parts = ([short_note] if short_note else []) + ["时间 开 高 低 收 成交额"]
        far_block = f"\n\n{ctx_header}（{'；'.join(meta_parts)}）：\n" + "\n".join(
            _far_context_lines(far_4h)
        )
    elif short_note:
        far_block = f"\n\n{ctx_header}（{short_note}，无更早背景数据）。"
    else:
        far_block = ""

    range_str = (
        f"{_fmt_t(near_bars[0][0])} 到 {_fmt_t(near_bars[-1][0])}"
        if near_bars
        else (f"{_fmt_t(bars[0][0])} 到 {_fmt_t(bars[-1][0])}" if bars else "无数据")
    )
    coin = str(cycle["symbol"]).removesuffix("-USDT-SWAP")
    user = (
        f"币种 {coin}，数据范围 {range_str}。\n"
        f"{cur}{prior_14d_block}{nb_block}{feedback_block}{few_shot_block}{far_block}\n\n"
        "转折点：\n"
        + "\n".join(piv_lines)
        + "\n\n4 小时 K 线（时间 开 高 低 收）：\n"
        + "\n".join(bars_4h(near_bars))
    )
    return user, pivots, bars


def _parse_pivot_index(raw: Any, pivots: Sequence[Pivot]) -> int | None:
    if not isinstance(raw, str):
        return None
    m = _PIVOT_RE.match(raw.strip())
    if not m:
        return None
    idx = int(m.group(1)) - 1
    if 0 <= idx < len(pivots):
        return idx
    return None


def _is_lower_wick(bar: tuple[datetime, float, float, float, float]) -> bool:
    """True when an hourly bar's body low exceeds low * 1.05 (lower wick)."""
    _, o, _, lo, c = bar
    return min(o, c) > lo * WICK_BODY_RATIO


def _is_upper_wick(bar: tuple[datetime, float, float, float, float]) -> bool:
    """True when an hourly bar's high exceeds body high * 1.05 (upper wick)."""
    _, o, h, _, c = bar
    return h > max(o, c) * WICK_BODY_RATIO


def _non_wick_high(bar: tuple[datetime, float, float, float, float]) -> float:
    """Non-wick high extreme: upper-wick bars contribute max(open, close)."""
    return max(bar[1], bar[4]) if _is_upper_wick(bar) else bar[2]


def _non_wick_low(bar: tuple[datetime, float, float, float, float]) -> float:
    """Non-wick low extreme: lower-wick bars contribute min(open, close)."""
    return min(bar[1], bar[4]) if _is_lower_wick(bar) else bar[3]


def _is_wick_bar(bar: tuple[datetime, float, float, float, float]) -> bool:
    """True when an hourly bar is either an upper-wick or lower-wick spike."""
    return _is_upper_wick(bar) or _is_lower_wick(bar)


def _prior_14d_context_note(
    start_at: datetime,
    top_at: datetime,
    rise_pct: float,
    bars: Sequence[tuple[datetime, float, float, float, float]],
) -> str:
    """Soft hint when 14d non-wick prior close >= 1.15x top close and rise < 50%."""
    if not math.isfinite(rise_pct) or rise_pct >= PRIOR_14D_MAX_RISE_PCT:
        return ""
    prior_lo = start_at - PRIOR_14D_LOOKBACK
    prior_bars = [
        b for b in bars if prior_lo <= b[0] < start_at and not _is_wick_bar(b)
    ]
    if not prior_bars:
        return ""
    rise_bars = [b for b in bars if start_at <= b[0] <= top_at]
    if not rise_bars:
        return ""
    rise_non_wick = [b for b in rise_bars if not _is_wick_bar(b)]
    top_close = max(b[4] for b in (rise_non_wick or rise_bars))
    if top_close <= 0:
        return ""
    prior_hi = max(b[4] for b in prior_bars)
    if prior_hi < top_close * PRIOR_14D_RATIO * (1.0 - 1e-12):
        return ""
    pct_above = (prior_hi / top_close - 1.0) * 100.0
    return (
        f"14-day prior high close {_fmt_p(prior_hi)} is {pct_above:.0f}% above "
        "this cycle's top; the rise may be a dead-cat bounce inside a longer "
        "downtrend; judge with the 30-day context "
        "(reject if it is a bounce, keep if it is an independent pump)."
    )


def _check_rebound_rule(
    start_t: datetime,
    top_t: datetime,
    bars: Sequence[tuple[datetime, float, float, float, float]],
) -> tuple[bool, str, dict[str, Any]]:
    """Fail if max close in [start, top] <= max close in [start - 7d, start).

    Exempts new listings with fewer than 72 hourly bars in [start - 7d, start).
    """
    prior_lo = start_t - REBOUND_LOOKBACK
    prior_bars = [b for b in bars if prior_lo <= b[0] < start_t]
    if len(prior_bars) < REBOUND_MIN_PRIOR_BARS:
        return True, "", {"prior_bars": len(prior_bars)}
    rise_bars = [b for b in bars if start_t <= b[0] <= top_t]
    if not rise_bars:
        return True, "", {"prior_bars": len(prior_bars)}
    prior_hi = max(b[4] for b in prior_bars)
    top_close = max(b[4] for b in rise_bars)
    metrics: dict[str, Any] = {
        "prior_bars": len(prior_bars),
        "prior_7d_high_close": prior_hi,
        "top_close": top_close,
    }
    if top_close <= prior_hi:
        metrics["rebound_failed"] = True
        reason = (
            f"顶部收盘价 {_fmt_p(top_close)} 没超过起涨前 7 天的最高收盘价 "
            f"{_fmt_p(prior_hi)}，是暴跌后的反弹"
        )
        return False, reason, metrics
    return True, "", metrics


def check_detector_baseline(
    cycle: Mapping[str, Any],
    bars: Sequence[tuple[datetime, float, float, float, float]],
) -> tuple[bool, str, dict[str, Any]]:
    """Verify bounds pass non-wick start, close rise/fall, and 7d rebound rules."""
    if not bars or cycle.get("end_at") is None:
        return True, "", {}

    start_t = _as_utc(cycle["start_at"])
    top_t = _as_utc(cycle.get("top_at") or cycle["extreme_at"])
    end_t = _as_utc(cycle["end_at"])
    bar_by_time = {b[0]: b for b in bars}
    start_bar = bar_by_time.get(start_t)

    reasons: list[str] = []
    metrics: dict[str, Any] = {}

    start_is_wick = start_bar is not None and _is_lower_wick(start_bar)
    metrics["start_is_wick"] = start_is_wick
    if start_is_wick:
        reasons.append("起涨点是插针")

    start_region_closes = [
        b[4] for b in bars if start_t - SNAP_TOLERANCE <= b[0] <= start_t
    ]
    start_close = (
        min(start_region_closes)
        if start_region_closes
        else (start_bar[4] if start_bar is not None else None)
    )
    rise_bars = [b for b in bars if start_t <= b[0] <= top_t]
    fall_bars = [b for b in bars if top_t < b[0] <= end_t]
    if not fall_bars:
        fall_bars = [b for b in bars if top_t <= b[0] <= end_t]

    if start_close is not None and start_close > 0 and rise_bars and fall_bars:
        max_close_to_top = max(b[4] for b in rise_bars)
        min_close_in_fall = min(b[4] for b in fall_bars)
        close_rise_ratio = max_close_to_top / start_close - 1.0
        metrics["close_rise_pct"] = round(close_rise_ratio * 100.0, 2)
        if close_rise_ratio < MIN_RISE_RATIO:
            reasons.append(f"按收盘价只涨了 {max(0.0, close_rise_ratio) * 100:.0f}%")
        else:
            close_rise_abs = max_close_to_top - start_close
            giveback = (
                (max_close_to_top - min_close_in_fall) / close_rise_abs
                if close_rise_abs > 0
                else 0.0
            )
            metrics["close_fall_giveback_pct"] = round(giveback * 100.0, 2)
            if giveback < MIN_FALL_GIVEBACK:
                reasons.append(
                    f"按收盘价回吐不足一半（仅 {max(0.0, giveback) * 100:.0f}%）"
                )

    reb_ok, reb_reason, reb_metrics = _check_rebound_rule(start_t, top_t, bars)
    metrics.update(reb_metrics)
    if not reb_ok:
        reasons.append(reb_reason)

    if reasons:
        return False, "，".join(reasons), metrics
    return True, "", metrics


def _snap_within_tolerance(
    bars: Sequence[tuple[datetime, float, float, float, float]],
    target_time: datetime,
    kind: str,
    *,
    exclude_wick: bool = False,
) -> tuple[datetime, float, tuple[datetime, float, float, float, float]] | None:
    lo_t = target_time - SNAP_TOLERANCE
    hi_t = target_time + SNAP_TOLERANCE
    window = [b for b in bars if lo_t <= b[0] <= hi_t]
    if not window:
        return None
    if exclude_wick:
        if kind == "H":
            non_wick = [b for b in window if not _is_upper_wick(b)]
        else:
            non_wick = [b for b in window if not _is_lower_wick(b)]
        if non_wick:
            window = non_wick
    if kind == "H":
        best = max(
            window, key=lambda b: (b[2], -abs((b[0] - target_time).total_seconds()))
        )
        return best[0], best[2], best
    best = min(window, key=lambda b: (b[3], abs((b[0] - target_time).total_seconds())))
    return best[0], best[3], best


def _moved_materially(
    new_t: datetime, old_t: datetime, new_p: float, old_p: float
) -> bool:
    if abs(new_t - old_t) > MATERIAL_TIME:
        return True
    if old_p > 0 and abs(new_p - old_p) / old_p > MATERIAL_PRICE_RATIO:
        return True
    return False


def validate_and_snap_verdict(
    cycle: Mapping[str, Any],
    raw: Any,
    pivots: Sequence[Pivot],
    bars: Sequence[tuple[datetime, float, float, float, float]],
    neighbours: Sequence[Mapping[str, Any]] = (),
    *,
    now: datetime | None = None,
    has_open_user_feedback: bool = False,
) -> ValidationResult:
    """Validate AI verdict, snap pivots within +-2h, and enforce cycle rules."""
    if not isinstance(raw, Mapping):
        return ValidationResult(
            False, "invalid", "other", "", validation_error="non_object_response"
        )
    verdict = str(raw.get("verdict") or "").strip().lower()
    if verdict not in _VALID_VERDICTS:
        return ValidationResult(
            False, "invalid", "other", "", validation_error=f"bad_verdict:{verdict}"
        )
    error = str(raw.get("error") or "none").strip().lower()
    if error not in _VALID_ERRORS:
        error = "other"
    reason = str(raw.get("reason") or "").strip()[:500]

    if verdict == "keep":
        return ValidationResult(True, "keep", "none", reason)
    if verdict == "reject":
        return ValidationResult(
            True, "reject", error if error != "none" else "other", reason
        )
    if verdict == "merge_next":
        if not has_open_user_feedback:
            return ValidationResult(
                False,
                "invalid",
                error,
                reason,
                validation_error="merge_next_requires_user_feedback",
            )
        target = find_merge_next_target(cycle, neighbours)
        if target is None:
            return ValidationResult(
                False,
                "invalid",
                error,
                reason,
                validation_error="merge_next_no_eligible_next_cycle",
            )
        return ValidationResult(
            True,
            "merge_next",
            error if error != "none" else "end",
            reason,
            merge_next_cycle_id=(
                int(target["id"]) if target.get("id") is not None else None
            ),
        )

    # verdict == "adjust"
    if not bars or not pivots:
        return ValidationResult(
            False, "invalid", error, reason, validation_error="empty_bars_or_pivots"
        )
    s_idx = _parse_pivot_index(raw.get("start"), pivots)
    t_idx = _parse_pivot_index(raw.get("top"), pivots)
    e_idx = _parse_pivot_index(raw.get("end"), pivots)
    if s_idx is None or t_idx is None or e_idx is None:
        return ValidationResult(
            False, "invalid", error, reason, validation_error="missing_pivot_id"
        )
    p_start, p_top, p_end = pivots[s_idx], pivots[t_idx], pivots[e_idx]
    if p_start.kind != "L" or p_top.kind != "H" or p_end.kind != "L":
        return ValidationResult(
            False, "invalid", error, reason, validation_error="wrong_pivot_kinds"
        )
    if not (p_start.time < p_top.time < p_end.time):
        return ValidationResult(
            False, "invalid", error, reason, validation_error="pivot_order_invalid"
        )

    bar_by_time = {b[0]: b for b in bars}
    start_piv_bar = bar_by_time.get(p_start.time)
    if start_piv_bar is not None and _is_lower_wick(start_piv_bar):
        return ValidationResult(
            False, "invalid", error, reason, validation_error="start_is_wick_bar"
        )
    end_piv_bar = bar_by_time.get(p_end.time)
    if end_piv_bar is not None and _is_lower_wick(end_piv_bar):
        return ValidationResult(
            False, "invalid", error, reason, validation_error="end_is_wick_bar"
        )
    top_piv_bar = bar_by_time.get(p_top.time)
    top_is_non_wick = top_piv_bar is not None and not _is_upper_wick(top_piv_bar)

    snapped_start = _snap_within_tolerance(bars, p_start.time, "L", exclude_wick=True)
    snapped_top = _snap_within_tolerance(
        bars, p_top.time, "H", exclude_wick=top_is_non_wick
    )
    snapped_end = _snap_within_tolerance(bars, p_end.time, "L", exclude_wick=True)
    if snapped_start is None or snapped_top is None or snapped_end is None:
        return ValidationResult(
            False, "invalid", error, reason, validation_error="snap_window_empty"
        )
    start_t, start_p, start_bar = snapped_start
    top_t, top_p, _top_bar = snapped_top
    end_t, end_p, end_bar = snapped_end
    if _is_lower_wick(start_bar):
        return ValidationResult(
            False, "invalid", error, reason, validation_error="start_is_wick_bar"
        )
    if _is_lower_wick(end_bar):
        return ValidationResult(
            False, "invalid", error, reason, validation_error="end_is_wick_bar"
        )
    if not (start_t < top_t < end_t):
        return ValidationResult(
            False, "invalid", error, reason, validation_error="snapped_order_invalid"
        )
    if not (_finite_pos(start_p) and _finite_pos(top_p) and _finite_pos(end_p)):
        return ValidationResult(
            False, "invalid", error, reason, validation_error="non_positive_price"
        )
    if start_t < bars[0][0] or end_t > bars[-1][0]:
        return ValidationResult(
            False, "invalid", error, reason, validation_error="outside_available_bars"
        )

    old_start_t = _as_utc(cycle["start_at"])
    old_end_t = _as_utc(cycle["end_at"])
    if old_start_t - start_t > MAX_START_EARLIER:
        return ValidationResult(
            False, "invalid", error, reason, validation_error="start_moved_too_early"
        )
    if end_t - old_end_t > MAX_END_LATER:
        return ValidationResult(
            False, "invalid", error, reason, validation_error="end_moved_too_late"
        )

    span_bars = [b for b in bars if start_t <= b[0] <= end_t]
    rise_bars = [b for b in bars if start_t <= b[0] <= top_t]
    fall_bars = [b for b in bars if top_t < b[0] <= end_t]
    if not span_bars or not rise_bars or not fall_bars:
        return ValidationResult(
            False, "invalid", error, reason, validation_error="empty_span"
        )
    # Ignore wick bars in span extremes: upper-wick bars contribute max(open, close)
    # and lower-wick bars contribute min(open, close).
    max_non_wick_high = max(_non_wick_high(b) for b in span_bars)
    if max_non_wick_high > top_p * TOP_EXCEED_TOLERANCE:
        return ValidationResult(
            False, "invalid", error, reason, validation_error="top_exceeded_in_span"
        )
    min_non_wick_low = min(_non_wick_low(b) for b in rise_bars)
    if min_non_wick_low < start_p * START_UNDERCUT_TOLERANCE:
        return ValidationResult(
            False,
            "invalid",
            error,
            reason,
            validation_error="start_undercut_before_top",
        )

    move_pct = top_p / start_p - 1.0
    if move_pct < MIN_RISE_RATIO:
        return ValidationResult(
            False, "invalid", error, reason, validation_error="rise_below_20pct"
        )
    rise_abs = top_p - start_p
    if rise_abs <= 0 or (top_p - end_p) < MIN_FALL_GIVEBACK * rise_abs:
        return ValidationResult(
            False, "invalid", error, reason, validation_error="fall_below_half_rise"
        )

    # Close-based rise (>=20%) and fall (>=50% giveback) kill one-bar wick cycles.
    start_region_closes = [
        b[4] for b in bars if start_t - SNAP_TOLERANCE <= b[0] <= start_t
    ]
    start_close = min(start_region_closes) if start_region_closes else start_bar[4]
    max_close_to_top = max(b[4] for b in rise_bars)
    min_close_in_fall = min(b[4] for b in fall_bars)
    close_rise_ratio = (
        (max_close_to_top / start_close - 1.0) if start_close > 0 else 0.0
    )
    if close_rise_ratio < MIN_RISE_RATIO:
        return ValidationResult(
            False,
            "invalid",
            error,
            reason,
            validation_error="rise_below_20pct_on_closes",
        )
    close_rise_abs = max_close_to_top - start_close
    if (
        close_rise_abs <= 0
        or (max_close_to_top - min_close_in_fall) < MIN_FALL_GIVEBACK * close_rise_abs
    ):
        return ValidationResult(
            False,
            "invalid",
            error,
            reason,
            validation_error="fall_below_half_rise_on_closes",
        )
    if end_t > top_t + MAX_END_AFTER_TOP:
        return ValidationResult(
            False, "invalid", error, reason, validation_error="end_exceeds_30d"
        )
    reb_ok, reb_reason, _ = _check_rebound_rule(start_t, top_t, bars)
    if not reb_ok:
        return ValidationResult(
            False,
            "invalid",
            "rebound",
            reb_reason,
            validation_error="rebound_below_prior_7d_high",
        )

    # Overlap check on inner [start_t, end_t] against non-rejected neighbours
    now_utc = _as_utc(now) if now is not None else bars[-1][0]
    for nb in neighbours:
        if nb.get("id") == cycle.get("id"):
            continue
        if nb.get("status") in ("rejected", "superseded"):
            continue
        nb_start = _as_utc(nb["start_at"])
        nb_end = (
            _as_utc(nb["end_at"]) if nb.get("end_at") is not None else now_utc + HOUR
        )
        if nb_start < end_t and start_t < nb_end:
            nb_top_p = float(nb.get("top_price") or nb.get("extreme_price") or 0.0)
            if nb_start >= top_t and nb_top_p > top_p:
                return ValidationResult(
                    False,
                    "invalid",
                    error,
                    reason,
                    validation_error="overlap_later_higher_top",
                )
            return ValidationResult(
                False,
                "invalid",
                error,
                reason,
                validation_error="overlap_non_rejected_cycle",
            )

    old_start_p = float(cycle["start_price"])
    old_top_t = _as_utc(cycle.get("top_at") or cycle["extreme_at"])
    old_top_p = float(cycle.get("top_price") or cycle["extreme_price"])
    old_end_p = float(cycle["low_price"])

    material = (
        _moved_materially(start_t, old_start_t, start_p, old_start_p)
        or _moved_materially(top_t, old_top_t, top_p, old_top_p)
        or _moved_materially(end_t, old_end_t, end_p, old_end_p)
    )
    if not material:
        return ValidationResult(
            True,
            "keep",
            "none",
            reason,
            pivot_indices=(s_idx, t_idx, e_idx),
            downgraded_immaterial=True,
        )

    fall_pct = 100.0 * (1.0 - end_p / top_p)
    hours_up = (top_t - start_t) / HOUR
    hours_down = (end_t - top_t) / HOUR
    kind = "fast" if top_t - start_t <= DAY else "multi"
    return ValidationResult(
        True,
        "adjust",
        error if error != "none" else "other",
        reason,
        new_bounds={
            "start_at": start_t.isoformat(),
            "start_price": start_p,
            "extreme_at": top_t.isoformat(),
            "extreme_price": top_p,
            "low_at": end_t.isoformat(),
            "low_price": end_p,
            "end_at": end_t.isoformat(),
            "kind": kind,
            "move_pct": move_pct,
            "fall_pct": fall_pct,
            "hours_up": hours_up,
            "hours_down": hours_down,
        },
        pivot_indices=(s_idx, t_idx, e_idx),
    )


def _needs_tiebreaker(cycle: Mapping[str, Any], result: ValidationResult) -> bool:
    if result.verdict == "reject":
        rise_pct = float(cycle.get("rise_pct") or 0.0)
        return rise_pct >= HIGH_RISK_REJECT_RISE_PCT
    if result.verdict == "adjust" and result.new_bounds is not None:
        old_start = _as_utc(cycle["start_at"])
        new_start = _as_utc(result.new_bounds["start_at"])
        return (old_start - new_start) > HIGH_RISK_START_PULLBACK
    return False


def _tiebreaker_agrees(first: ValidationResult, second: ValidationResult) -> bool:
    if not second.valid or second.verdict != first.verdict:
        return False
    if first.verdict == "reject":
        return True
    if first.verdict == "adjust":
        if first.pivot_indices is not None and second.pivot_indices is not None:
            if all(
                abs(a - b) <= 1
                for a, b in zip(first.pivot_indices, second.pivot_indices, strict=True)
            ):
                return True
        if first.new_bounds is not None and second.new_bounds is not None:
            b1, b2 = first.new_bounds, second.new_bounds
            return not (
                _moved_materially(
                    _as_utc(b1["start_at"]),
                    _as_utc(b2["start_at"]),
                    float(b1["start_price"]),
                    float(b2["start_price"]),
                )
                or _moved_materially(
                    _as_utc(b1["extreme_at"]),
                    _as_utc(b2["extreme_at"]),
                    float(b1["extreme_price"]),
                    float(b2["extreme_price"]),
                )
                or _moved_materially(
                    _as_utc(b1["end_at"]),
                    _as_utc(b2["end_at"]),
                    float(b1["low_price"]),
                    float(b2["low_price"]),
                )
            )
    return False


def snapshot_bounds(cycle: Mapping[str, Any]) -> dict[str, Any]:
    """Capture reversible snapshot of cycle bounds & status for audit/undo."""
    return {
        "status": cycle["status"],
        "start_at": _as_utc(cycle["start_at"]).isoformat(),
        "start_price": float(cycle["start_price"]),
        "extreme_at": _as_utc(cycle["extreme_at"]).isoformat(),
        "extreme_price": float(cycle["extreme_price"]),
        "low_at": _as_utc(cycle["low_at"]).isoformat()
        if cycle.get("low_at") is not None
        else None,
        "low_price": float(cycle["low_price"])
        if cycle.get("low_price") is not None
        else None,
        "end_at": _as_utc(cycle["end_at"]).isoformat()
        if cycle.get("end_at") is not None
        else None,
        "end_reason": cycle.get("end_reason"),
        "kind": cycle.get("kind"),
        "move_pct": float(cycle["move_pct"])
        if cycle.get("move_pct") is not None
        else None,
        "fall_pct": float(cycle["fall_pct"])
        if cycle.get("fall_pct") is not None
        else None,
        "hours_up": float(cycle["hours_up"])
        if cycle.get("hours_up") is not None
        else None,
        "hours_down": float(cycle["hours_down"])
        if cycle.get("hours_down") is not None
        else None,
    }


async def call_review_ai(
    config: Any,
    user_prompt: str,
    timeout: float = REVIEW_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Invoke deepseek-v4-pro with thinking enabled and json_object mode."""
    review_cfg = (
        config.model_copy(update={"model": REVIEW_MODEL})
        if hasattr(config, "model_copy")
        else config
    )
    raw_text = await json_mode_text(
        review_cfg,
        _CHAT_PROMPT,
        {"system": SYSTEM_PROMPT, "user": user_prompt},
        timeout,
        deepseek=True,
        thinking=True,
        max_retries=1,
    )
    return json.loads(raw_text)


def _is_rate_limit_error(exc: BaseException) -> bool:
    """Return True for HTTP 429 / concurrency rate-limit exceptions."""
    if getattr(exc, "status_code", None) == 429:
        return True
    response = getattr(exc, "response", None)
    if getattr(response, "status_code", None) == 429:
        return True
    msg = str(exc).lower()
    return (
        "429" in msg
        or "too many requests" in msg
        or "exceeds your concurrency limit" in msg
    )


class _AdaptiveConcurrency:
    """Halve in-flight slots on 429 (floor 2) and slowly grow back after clean runs."""

    def __init__(
        self,
        max_slots: int,
        *,
        min_slots: int = MIN_ADAPTIVE_CONCURRENCY,
        reduce_cooldown: float = RATE_LIMIT_REDUCE_COOLDOWN_SECONDS,
        grow_every: int = RATE_LIMIT_GROW_AFTER_SUCCESSES,
    ) -> None:
        self.max_slots = max(1, int(max_slots))
        self.min_slots = min(self.max_slots, max(1, int(min_slots)))
        self.current = self.max_slots
        self.reduce_cooldown = max(0.0, float(reduce_cooldown))
        self.grow_every = max(1, int(grow_every))
        self.success_streak = 0
        self.rate_limit_events = 0
        self._last_reduced_at: float | None = None

    def on_rate_limit(self, now_mono: float) -> int:
        self.rate_limit_events += 1
        self.success_streak = 0
        if (
            self._last_reduced_at is None
            or (now_mono - self._last_reduced_at) >= self.reduce_cooldown
        ):
            reduced = max(self.min_slots, self.current // 2)
            if reduced < self.current:
                self.current = reduced
            self._last_reduced_at = now_mono
        return self.current

    def on_success(self) -> int:
        if self.current >= self.max_slots:
            self.success_streak = 0
            return self.current
        self.success_streak += 1
        if self.success_streak >= self.grow_every:
            self.current = min(self.max_slots, self.current + 1)
            self.success_streak = 0
        return self.current


async def evaluate_cycle_with_ai(
    cycle: Mapping[str, Any],
    bar_rows: Sequence[Mapping[str, Any]],
    neighbours: Sequence[Mapping[str, Any]],
    config: Any,
    provider: Callable[..., Awaitable[dict[str, Any]]],
    *,
    now: datetime,
    timeout: float = REVIEW_TIMEOUT_SECONDS,
    rate_limit_backoff: Sequence[float] = RATE_LIMIT_BACKOFF_SCHEDULE,
    on_rate_limit: Callable[[BaseException], None] | None = None,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    user_feedback: Mapping[str, Any] | None = None,
) -> tuple[ValidationResult, dict[str, Any]]:
    """Run AI call(s) with 429 backoff, invalid retry, and high-risk tie-breaker."""
    user_prompt, pivots, bars = build_review_prompt(
        cycle, bar_rows, neighbours, now=now, user_feedback=user_feedback
    )
    calls: list[dict[str, Any]] = []

    async def _one_call() -> tuple[ValidationResult, dict[str, Any]]:
        rate_limit_retries = 0
        total_backoff = 0.0
        for attempt in range(len(rate_limit_backoff) + 1):
            try:
                async with asyncio.timeout(timeout):
                    resp = await provider(config, user_prompt, timeout)
                res = validate_and_snap_verdict(
                    cycle,
                    resp,
                    pivots,
                    bars,
                    neighbours,
                    now=now,
                    has_open_user_feedback=bool(user_feedback),
                )
                meta: dict[str, Any] = {
                    "response": resp,
                    "validation_error": res.validation_error,
                }
                if rate_limit_retries:
                    meta["rate_limit_retries"] = rate_limit_retries
                return res, meta
            except json.JSONDecodeError as exc:
                err = f"{type(exc).__name__}: {str(exc)[:180]}"
                res = ValidationResult(
                    False, "invalid", "other", "", validation_error=err
                )
                return res, {"exception": err}
            except Exception as exc:
                if _is_rate_limit_error(exc):
                    if on_rate_limit is not None:
                        on_rate_limit(exc)
                    if attempt < len(rate_limit_backoff):
                        base_delay = float(rate_limit_backoff[attempt])
                        jittered = base_delay * random.uniform(0.85, 1.15)
                        remaining = max(
                            0.0, RATE_LIMIT_MAX_BACKOFF_SECONDS - total_backoff
                        )
                        delay = min(jittered, remaining)
                        if delay > 0 or base_delay == 0:
                            rate_limit_retries += 1
                            total_backoff += delay
                            log.warning(
                                "cycle_review_rate_limited",
                                cycle_id=cycle.get("id"),
                                symbol=cycle.get("symbol"),
                                attempt=attempt + 1,
                                delay_seconds=round(delay, 2),
                            )
                            await sleep(delay)
                            continue
                err = f"{type(exc).__name__}: {str(exc)[:180]}"
                res = ValidationResult(
                    False, "error", "other", "", validation_error=err
                )
                meta_err: dict[str, Any] = {"exception": err}
                if rate_limit_retries:
                    meta_err["rate_limit_retries"] = rate_limit_retries
                return res, meta_err
        res = ValidationResult(
            False, "error", "other", "", validation_error="rate_limit_exhausted"
        )
        return res, {
            "exception": "rate_limit_exhausted",
            "rate_limit_retries": rate_limit_retries,
        }

    sig_meta: dict[str, Any] = {
        "signature": compute_cycle_signature(cycle, bars),
        "pivots_summary": build_pivots_summary(
            pivots, cycle["start_at"], cycle.get("end_at")
        ),
    }

    def _enforce_baseline(
        res: ValidationResult, meta: dict[str, Any]
    ) -> tuple[ValidationResult, dict[str, Any]]:
        enriched_base = {**meta, **sig_meta}
        if res.verdict not in ("keep", "invalid"):
            return res, enriched_base
        ok, fail_reason, fail_metrics = check_detector_baseline(cycle, bars)
        if ok:
            return res, enriched_base
        fail_err = "rebound" if fail_metrics.get("rebound_failed") else "rule_fail"
        enriched = {
            **enriched_base,
            "baseline_rule_fail": fail_metrics,
            "original_verdict": res.verdict,
        }
        return ValidationResult(True, "reject", fail_err, fail_reason), enriched

    first, meta1 = await _one_call()
    calls.append(meta1)
    if first.verdict == "error":
        return first, {"calls": calls, "call_error": True}
    if not first.valid:
        retry, meta2 = await _one_call()
        calls.append(meta2)
        if retry.verdict == "error":
            return retry, {"calls": calls, "call_error": True}
        if not retry.valid:
            return _enforce_baseline(retry, {"calls": calls, "retried_invalid": True})
        first = retry

    if _needs_tiebreaker(cycle, first):
        second, meta_tb = await _one_call()
        calls.append(meta_tb)
        if second.verdict == "error":
            return second, {
                "calls": calls,
                "call_error": True,
                "initial_verdict": first.verdict,
            }
        if not _tiebreaker_agrees(first, second):
            kept = ValidationResult(
                True,
                "keep",
                "none",
                first.reason or "二次复核意见不一致，保持原划分。",
            )
            return _enforce_baseline(
                kept,
                {
                    "calls": calls,
                    "tiebreaker_disagreed": True,
                    "initial_verdict": first.verdict,
                },
            )
        return _enforce_baseline(first, {"calls": calls, "tiebreaker_agreed": True})

    return _enforce_baseline(first, {"calls": calls})


async def _apply_bounds_and_recompute(
    conn: Any,
    cycle: Mapping[str, Any],
    bounds: Mapping[str, Any],
    through: datetime,
    *,
    venue: str = "binance",
    reset_analysis: bool = True,
) -> dict[str, Any]:
    """Update cycle bounds, copy new 7d window minutes, recompute profile & labels."""
    symbol = str(cycle["symbol"])
    earliest = (await earliest_hours(conn, [symbol])).get(symbol)
    previous_start = coverage(cycle, through, venue=venue, earliest=earliest)[0]

    start_at = _as_utc(bounds["start_at"])
    start_price = float(bounds["start_price"])
    extreme_at = _as_utc(bounds["extreme_at"])
    extreme_price = float(bounds["extreme_price"])
    low_at = _as_utc(bounds["low_at"])
    low_price = float(bounds["low_price"])
    end_at = _as_utc(bounds["end_at"])
    kind = str(
        bounds.get("kind") or ("fast" if extreme_at - start_at <= DAY else "multi")
    )
    move_pct = (
        float(bounds["move_pct"])
        if bounds.get("move_pct") is not None
        else extreme_price / start_price - 1.0
    )
    fall_pct = (
        float(bounds["fall_pct"])
        if bounds.get("fall_pct") is not None
        else 100.0 * (1.0 - low_price / extreme_price)
    )
    hours_up = (
        float(bounds["hours_up"])
        if bounds.get("hours_up") is not None
        else (extreme_at - start_at) / HOUR
    )
    hours_down = (
        float(bounds["hours_down"])
        if bounds.get("hours_down") is not None
        else (low_at - extreme_at) / HOUR
    )

    updated = await conn.fetchrow(
        UPDATE_ADJUSTED_CYCLE_SQL,
        cycle["id"],
        start_at,
        start_price,
        extreme_at,
        extreme_price,
        low_at,
        low_price,
        end_at,
        kind,
        move_pct,
        fall_pct,
        hours_up,
        hours_down,
    )
    columns = await minute_columns(conn)
    windows = snapshot_windows(
        updated,
        through,
        previous_start=previous_start,
        venue=venue,
        earliest=earliest,
    )
    if windows:
        if symbol not in REFERENCES:
            await copy_minutes(
                conn,
                [(updated["id"], symbol, lo, hi) for lo, hi in windows],
                columns,
                references=False,
            )
        await copy_reference_windows(conn, windows, columns)

    await finish_snapshot(
        conn,
        updated,
        through,
        previous_start=previous_start,
        venue=venue,
        earliest=earliest,
    )

    if is_pre_live_cycle(updated["start_at"], venue=venue):
        await conn.execute(CLEAR_LABELS_SQL, updated["id"])
        await conn.execute(
            "DELETE FROM library_cycle_analyses WHERE cycle_id = $1", updated["id"]
        )
    else:
        fall_res = await compute_and_store_fall_label(
            conn, updated, force=True, venue=venue
        )
        if fall_res is None:
            await conn.execute(CLEAR_FALL_LABEL_SQL, updated["id"])
        await compute_and_store_st_labels(conn, updated, force=True, venue=venue)
        _, win_end = case_window(
            updated["start_at"], updated["end_at"], earliest=earliest
        )
        if reset_analysis:
            if through >= win_end:
                await conn.execute(RESET_ANALYSIS_SQL, updated["id"])
            else:
                await conn.execute(
                    "DELETE FROM library_cycle_analyses "
                    "WHERE cycle_id = $1 AND status IN ('pending', 'running')",
                    updated["id"],
                )
    if _cycle_bounds_changed(cycle, updated):
        await _invalidate_cycle_report_on_bounds_change(
            conn, updated["id"], now=through
        )
    return dict(updated)


def _cycle_bounds_changed(
    old_cycle: Mapping[str, Any],
    updated: Mapping[str, Any],
) -> bool:
    """Return True if any cycle boundary timestamp or extreme/low price changed."""
    for ts_key in ("start_at", "extreme_at", "low_at", "end_at"):
        old_val = old_cycle.get(ts_key)
        new_val = updated.get(ts_key)
        old_utc = _as_utc(old_val) if old_val is not None else None
        new_utc = _as_utc(new_val) if new_val is not None else None
        if old_utc != new_utc:
            return True
    for px_key in ("extreme_price", "low_price"):
        old_px = old_cycle.get(px_key)
        new_px = updated.get(px_key)
        if (old_px is None) != (new_px is None):
            return True
        if old_px is not None and new_px is not None and float(old_px) != float(new_px):
            return True
    return False


async def _invalidate_cycle_report_on_bounds_change(
    conn: Any,
    cycle_id: int,
    *,
    now: datetime,
    reopen: bool = False,
) -> None:
    """Mark report boundary-stale without hiding live reports or altering ai mode."""
    has_reports = await conn.fetchval(
        "SELECT to_regclass('library_cycle_reports') IS NOT NULL"
    )
    if not has_reports:
        return
    await conn.execute(
        """
        UPDATE library_cycle_reports
        SET last_cycle_status = CASE
                WHEN $2::boolean THEN 'open'
                ELSE last_cycle_status
            END,
            audit = jsonb_set(
                coalesce(audit, '{}'::jsonb),
                '{boundary_invalidated_at}',
                to_jsonb($3::text),
                true
            )
        WHERE cycle_id = $1
        """,
        int(cycle_id),
        bool(reopen),
        _as_utc(now).isoformat(),
    )


async def _recompute_rebound_gate(
    conn: Any,
    cycle: Mapping[str, Any],
) -> dict[str, Any]:
    """Recompute and persist causal prior_high_close & breakout_at for one cycle."""
    symbol = str(cycle["symbol"])
    start_at = _as_utc(cycle["start_at"])
    extreme_at = _as_utc(cycle["extreme_at"])
    bars = await conn.fetch(
        HOURS_SQL,
        [symbol],
        start_at - REBOUND_LOOKBACK,
        extreme_at + HOUR,
    )
    prior_hi, breakout_at = compute_rebound_gate(
        start_at,
        extreme_at,
        bars,
        recompute_prior=True,
    )
    if (
        cycle.get("prior_high_close") != prior_hi
        or cycle.get("breakout_at") != breakout_at
    ):
        updated = await conn.fetchrow(
            UPDATE_REBOUND_GATE_SQL,
            cycle["id"],
            prior_hi,
            breakout_at,
        )
        if updated is not None:
            return dict(updated)
    return dict(cycle)


async def _find_and_lock_merge_next(
    conn: Any,
    cycle: Mapping[str, Any],
    preferred_id: int | None,
) -> dict[str, Any] | None:
    """Find and row-lock an eligible next cycle for merge_next."""
    if cycle.get("end_at") is None:
        return None
    this_end = _as_utc(cycle["end_at"])
    max_start = this_end + MERGE_NEXT_MAX_GAP
    if preferred_id is not None and preferred_id != cycle["id"]:
        row = await conn.fetchrow(
            "SELECT * FROM library_cycles "
            "WHERE id = $1 AND symbol = $2 AND direction = 'up' "
            "AND status IN ('open', 'complete') "
            "AND end_reason IS DISTINCT FROM 'unverified' "
            "AND start_at >= $3 AND start_at <= $4 "
            "FOR UPDATE",
            preferred_id,
            cycle["symbol"],
            this_end,
            max_start,
        )
        if row is not None:
            return dict(row)
    row = await conn.fetchrow(
        "SELECT * FROM library_cycles "
        "WHERE symbol = $1 AND direction = 'up' AND id <> $2 "
        "AND status IN ('open', 'complete') "
        "AND end_reason IS DISTINCT FROM 'unverified' "
        "AND start_at >= $3 AND start_at <= $4 "
        "ORDER BY start_at ASC, trigger_at ASC, id ASC "
        "LIMIT 1 FOR UPDATE",
        cycle["symbol"],
        cycle["id"],
        this_end,
        max_start,
    )
    return dict(row) if row is not None else None


async def _apply_merge_next(
    conn: Any,
    cycle: Mapping[str, Any],
    next_cycle: Mapping[str, Any],
    through: datetime,
    *,
    now: datetime,
    venue: str = "binance",
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Merge cycle with next_cycle atomically; supersede next_cycle first."""
    symbol = str(cycle["symbol"])
    earliest = (await earliest_hours(conn, [symbol])).get(symbol)
    previous_start = coverage(cycle, through, venue=venue, earliest=earliest)[0]

    next_old_bounds = {
        **snapshot_bounds(next_cycle),
        "sources": list(next_cycle["sources"]),
        "evaluated_at": (
            _as_utc(next_cycle["evaluated_at"]).isoformat()
            if next_cycle.get("evaluated_at") is not None
            else None
        ),
        "prior_high_close": next_cycle.get("prior_high_close"),
        "breakout_at": (
            _as_utc(next_cycle["breakout_at"]).isoformat()
            if next_cycle.get("breakout_at") is not None
            else None
        ),
    }

    # Supersede next FIRST so library_cycles_one_open never collides when next is open.
    sup_meta = (
        await supersede_cycle(
            conn,
            int(next_cycle["id"]),
            reason=f"superseded by merge_next into cycle {cycle['id']}",
            now=now,
        )
        or {}
    )

    start_at = _as_utc(cycle["start_at"])
    start_price = float(cycle["start_price"])
    this_ext_p = float(cycle["extreme_price"])
    next_ext_p = float(next_cycle["extreme_price"])
    if next_ext_p > this_ext_p:
        merged_ext_at = _as_utc(next_cycle["extreme_at"])
        merged_ext_p = next_ext_p
    else:
        merged_ext_at = _as_utc(cycle["extreme_at"])
        merged_ext_p = this_ext_p
    kind = "fast" if merged_ext_at - start_at <= DAY else "multi"
    move_pct = merged_ext_p / start_price - 1.0
    hours_up = (merged_ext_at - start_at) / HOUR

    if next_cycle["status"] == "open":
        updated = await conn.fetchrow(
            """
            UPDATE library_cycles
            SET status = 'open',
                extreme_at = $2,
                extreme_price = $3,
                end_at = NULL,
                end_reason = NULL,
                low_at = NULL,
                low_price = NULL,
                fall_pct = NULL,
                hours_down = NULL,
                kind = $4,
                move_pct = $5,
                hours_up = $6,
                evaluated_at = $7,
                updated_at = now()
            WHERE id = $1
            RETURNING *
            """,
            cycle["id"],
            merged_ext_at,
            merged_ext_p,
            kind,
            move_pct,
            hours_up,
            merged_ext_at,
        )
        await conn.execute(CLEAR_LABELS_SQL, updated["id"])
        await conn.execute(
            "DELETE FROM library_cycle_analyses WHERE cycle_id = $1", updated["id"]
        )
        if _cycle_bounds_changed(cycle, updated) or cycle.get("status") != updated.get(
            "status"
        ):
            await _invalidate_cycle_report_on_bounds_change(
                conn, updated["id"], now=now, reopen=True
            )
        updated_dict = await _recompute_rebound_gate(conn, updated)
        columns = await minute_columns(conn)
        windows = snapshot_windows(
            updated_dict,
            through,
            previous_start=previous_start,
            venue=venue,
            earliest=earliest,
        )
        if windows:
            if symbol not in REFERENCES:
                await copy_minutes(
                    conn,
                    [(updated_dict["id"], symbol, lo, hi) for lo, hi in windows],
                    columns,
                    references=False,
                )
            await copy_reference_windows(conn, windows, columns)
        open_profile = updated_dict[
            "top_at"
        ] >= through - 7 * DAY and not is_rebound_gated_out(updated_dict, venue=venue)
        await finish_snapshot(
            conn,
            updated_dict,
            through,
            previous_start=previous_start,
            open_profile=open_profile,
            venue=venue,
            earliest=earliest,
        )
        new_bounds_out = {
            "status": "open",
            "start_at": start_at.isoformat(),
            "start_price": start_price,
            "extreme_at": merged_ext_at.isoformat(),
            "extreme_price": merged_ext_p,
            "low_at": None,
            "low_price": None,
            "end_at": None,
            "end_reason": None,
            "kind": kind,
            "move_pct": move_pct,
            "fall_pct": None,
            "hours_up": hours_up,
            "hours_down": None,
        }
    else:
        low_at = _as_utc(next_cycle.get("low_at") or next_cycle["end_at"])
        low_price = float(next_cycle["low_price"])
        end_at = _as_utc(next_cycle["end_at"])
        end_reason = next_cycle.get("end_reason") or cycle.get("end_reason")
        evaluated_at = _as_utc(next_cycle.get("evaluated_at") or end_at)
        fall_pct = 100.0 * (1.0 - low_price / merged_ext_p)
        hours_down = (low_at - merged_ext_at) / HOUR
        await conn.execute(
            "UPDATE library_cycles "
            "SET end_reason = $2, evaluated_at = $3, updated_at = now() "
            "WHERE id = $1",
            cycle["id"],
            end_reason,
            evaluated_at,
        )
        merged_bounds = {
            "status": "complete",
            "start_at": start_at.isoformat(),
            "start_price": start_price,
            "extreme_at": merged_ext_at.isoformat(),
            "extreme_price": merged_ext_p,
            "low_at": low_at.isoformat(),
            "low_price": low_price,
            "end_at": end_at.isoformat(),
            "end_reason": end_reason,
            "kind": kind,
            "move_pct": move_pct,
            "fall_pct": fall_pct,
            "hours_up": hours_up,
            "hours_down": hours_down,
        }
        updated_dict = await _apply_bounds_and_recompute(
            conn,
            cycle,
            merged_bounds,
            through,
            venue=venue,
            reset_analysis=True,
        )
        await _recompute_rebound_gate(conn, updated_dict)
        new_bounds_out = merged_bounds

    merge_meta = {
        "merged_next_cycle_id": int(next_cycle["id"]),
        "merged_next_old_bounds": next_old_bounds,
        "old_evaluated_at": (
            _as_utc(cycle["evaluated_at"]).isoformat()
            if cycle.get("evaluated_at") is not None
            else None
        ),
        "old_prior_high_close": cycle.get("prior_high_close"),
        "old_breakout_at": (
            _as_utc(cycle["breakout_at"]).isoformat()
            if cycle.get("breakout_at") is not None
            else None
        ),
        "merged_next_resolved_feedback_ids": sup_meta.get("resolved_feedback_ids", []),
    }
    return new_bounds_out, merge_meta


async def apply_review_decision(
    db: Any,
    cycle_id: int,
    result: ValidationResult,
    raw_payload: Mapping[str, Any],
    *,
    now: datetime,
    reviewed_at: datetime | None = None,
    model: str = REVIEW_MODEL,
    prompt_version: str = PROMPT_VERSION,
    venue: str = "binance",
    allow_rereview: bool = False,
) -> dict[str, Any] | None:
    """Apply verdict + record audit row in ONE short transaction under cycles.LOCK."""
    through = final_minute(now)
    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", CYCLES_LOCK)
            cycle = await conn.fetchrow(
                "SELECT * FROM library_cycles WHERE id = $1 FOR UPDATE", cycle_id
            )
            if cycle is None:
                return None
            open_user_fb = await conn.fetchrow(
                "SELECT id, note, created_at FROM library_cycle_feedback "
                "WHERE cycle_id = $1 AND source = 'user' AND resolved_at IS NULL "
                "ORDER BY id DESC LIMIT 1 FOR UPDATE",
                cycle_id,
            )
            # Guard against concurrent duplicate review (allow retry after 'error',
            # pre-completion merge_next, unresolved user feedback re-review, or
            # explicit targeted re-review).
            if open_user_fb is None and not allow_rereview:
                existing = await conn.fetchval(
                    "SELECT 1 FROM library_cycle_reviews r "
                    "WHERE r.cycle_id = $1 "
                    "AND r.verdict <> 'error' "
                    "AND NOT ("
                    "r.verdict = 'merge_next' "
                    "AND ("
                    "(r.new_bounds->>'status') = 'open' "
                    "OR (r.new_bounds->>'end_at') IS NULL "
                    "OR ($2::timestamptz IS NOT NULL "
                    "AND r.reviewed_at < $2::timestamptz)"
                    ")"
                    ")",
                    cycle_id,
                    cycle["end_at"],
                )
                if existing is not None:
                    await conn.execute(DELETE_CLAIM_SQL, cycle_id)
                    return None
            if result.verdict == "error":
                if open_user_fb is not None:
                    err_count = await conn.fetchval(
                        "SELECT count(*) FROM library_cycle_reviews "
                        "WHERE cycle_id = $1 AND verdict = 'error' "
                        "AND reviewed_at >= $2",
                        cycle_id,
                        open_user_fb["created_at"],
                    )
                elif allow_rereview:
                    last_non_err_at = await conn.fetchval(
                        "SELECT max(reviewed_at) FROM library_cycle_reviews "
                        "WHERE cycle_id = $1 AND verdict <> 'error'",
                        cycle_id,
                    )
                    if last_non_err_at is not None:
                        err_count = await conn.fetchval(
                            "SELECT count(*) FROM library_cycle_reviews "
                            "WHERE cycle_id = $1 AND verdict = 'error' "
                            "AND reviewed_at >= $2",
                            cycle_id,
                            last_non_err_at,
                        )
                    else:
                        err_count = await conn.fetchval(
                            "SELECT count(*) FROM library_cycle_reviews "
                            "WHERE cycle_id = $1 AND verdict = 'error'",
                            cycle_id,
                        )
                else:
                    err_count = await conn.fetchval(
                        "SELECT count(*) FROM library_cycle_reviews "
                        "WHERE cycle_id = $1 AND verdict = 'error'",
                        cycle_id,
                    )
                if err_count >= MAX_ERROR_ROWS:
                    await conn.execute(DELETE_CLAIM_SQL, cycle_id)
                    return None

            old_bounds = snapshot_bounds(cycle)
            raw_out: dict[str, Any] = dict(raw_payload)
            effective_result = result

            def _user_flag_reject(orig_verdict: str) -> ValidationResult:
                clean_note = sanitize_user_note(open_user_fb["note"])
                override_reason = (
                    f"用户标记划分有误（{clean_note[:120]}），复核未调整，按用户反馈拒绝"
                    if clean_note
                    else "用户标记划分有误，复核未调整，按用户反馈拒绝"
                )
                raw_out.update(
                    {
                        "user_feedback_override": True,
                        "user_feedback_id": int(open_user_fb["id"]),
                        "original_rereview_verdict": orig_verdict,
                    }
                )
                return ValidationResult(
                    True, "reject", "user_feedback", override_reason
                )

            merge_next_target: dict[str, Any] | None = None
            if open_user_fb is not None and effective_result.verdict != "error":
                if not (
                    effective_result.valid
                    and effective_result.verdict in ("adjust", "reject", "merge_next")
                    and (
                        effective_result.verdict != "adjust"
                        or bool(effective_result.new_bounds)
                    )
                ):
                    effective_result = _user_flag_reject(effective_result.verdict)
                elif effective_result.verdict == "merge_next":
                    merge_next_target = await _find_and_lock_merge_next(
                        conn, cycle, effective_result.merge_next_cycle_id
                    )
                    if merge_next_target is None:
                        effective_result = _user_flag_reject("merge_next")
            elif effective_result.verdict == "merge_next":
                # merge_next is strictly restricted to open user flags.
                effective_result = ValidationResult(
                    False,
                    "invalid",
                    effective_result.error,
                    effective_result.reason,
                    validation_error="merge_next_requires_user_feedback",
                )

            applied = effective_result.valid and effective_result.verdict in (
                "keep",
                "adjust",
                "reject",
                "merge_next",
            )
            new_bounds_out: dict[str, Any] | None = None

            if (open_user_fb is not None or allow_rereview) and applied:
                # Preserve immutable prior review rows while superseding applied flag.
                await conn.execute(
                    "UPDATE library_cycle_reviews SET applied = FALSE "
                    "WHERE cycle_id = $1 AND applied IS TRUE",
                    cycle_id,
                )
            elif applied:
                # Clear prior open-merge applied flag once post-completion review lands.
                await conn.execute(
                    "UPDATE library_cycle_reviews SET applied = FALSE "
                    "WHERE cycle_id = $1 AND applied IS TRUE "
                    "AND verdict = 'merge_next'",
                    cycle_id,
                )

            if effective_result.verdict == "keep" and applied:
                new_bounds_out = old_bounds
                if not is_pre_live_cycle(cycle["start_at"], venue=venue):
                    earliest = (await earliest_hours(conn, [cycle["symbol"]])).get(
                        cycle["symbol"]
                    )
                    _, win_end = case_window(
                        cycle["start_at"], cycle["end_at"], earliest=earliest
                    )
                    if through >= win_end:
                        await conn.execute(ENQUEUE_ANALYSIS_SQL, cycle_id)
            elif effective_result.verdict == "reject" and applied:
                await conn.execute(
                    "UPDATE library_cycles SET status = 'rejected', updated_at = now() "
                    "WHERE id = $1",
                    cycle_id,
                )
                await conn.execute(
                    "DELETE FROM library_cycle_analyses "
                    "WHERE cycle_id = $1 AND status IN ('pending', 'running')",
                    cycle_id,
                )
            elif (
                effective_result.verdict == "adjust"
                and applied
                and effective_result.new_bounds
            ):
                await _apply_bounds_and_recompute(
                    conn,
                    cycle,
                    effective_result.new_bounds,
                    through,
                    venue=venue,
                    reset_analysis=True,
                )
                new_bounds_out = dict(effective_result.new_bounds)
            elif (
                effective_result.verdict == "merge_next"
                and applied
                and merge_next_target is not None
            ):
                new_bounds_out, merge_meta = await _apply_merge_next(
                    conn,
                    cycle,
                    merge_next_target,
                    through,
                    now=now,
                    venue=venue,
                )
                raw_out = {**raw_out, **merge_meta}

            review_row = await conn.fetchrow(
                INSERT_REVIEW_SQL,
                cycle_id,
                cycle["symbol"],
                cycle["trigger_at"],
                effective_result.verdict,
                effective_result.error,
                json.dumps(old_bounds, allow_nan=False),
                json.dumps(new_bounds_out, allow_nan=False)
                if new_bounds_out is not None
                else None,
                effective_result.reason,
                model,
                prompt_version,
                json.dumps(raw_out, default=str, allow_nan=False),
                reviewed_at,
                applied,
            )
            if open_user_fb is not None and applied and review_row is not None:
                await conn.execute(
                    "UPDATE library_cycle_feedback "
                    "SET resolved_at = coalesce($3::timestamptz, now()), "
                    "    resolved_review_id = $2 "
                    "WHERE cycle_id = $1 AND source = 'user' AND resolved_at IS NULL",
                    cycle_id,
                    review_row["id"],
                    reviewed_at,
                )
            if applied and effective_result.verdict != "error":
                sig = raw_out.get("signature")
                piv_sum = str(raw_out.get("pivots_summary") or "")
                if raw_out.get("baseline_rule_fail"):
                    await record_auto_feedback(
                        conn,
                        cycle_id=cycle_id,
                        symbol=str(cycle["symbol"]),
                        trigger_at=cycle["trigger_at"],
                        source="rule",
                        label="wrong",
                        bounds=old_bounds,
                        signature=sig if isinstance(sig, Mapping) else None,
                        pivots_summary=piv_sum,
                        verdict=effective_result.verdict,
                        reason=effective_result.reason,
                    )
                    if raw_out.get("original_verdict") == "keep":
                        await record_auto_feedback(
                            conn,
                            cycle_id=cycle_id,
                            symbol=str(cycle["symbol"]),
                            trigger_at=cycle["trigger_at"],
                            source="disagreement",
                            label="wrong",
                            bounds=old_bounds,
                            signature=sig if isinstance(sig, Mapping) else None,
                            pivots_summary=piv_sum,
                            verdict=effective_result.verdict,
                            reason=effective_result.reason,
                        )
                elif (
                    raw_out.get("tiebreaker_disagreed")
                    and effective_result.verdict == "keep"
                ):
                    await record_auto_feedback(
                        conn,
                        cycle_id=cycle_id,
                        symbol=str(cycle["symbol"]),
                        trigger_at=cycle["trigger_at"],
                        source="disagreement",
                        label="right",
                        bounds=old_bounds,
                        signature=sig if isinstance(sig, Mapping) else None,
                        pivots_summary=piv_sum,
                        verdict=effective_result.verdict,
                        reason=effective_result.reason,
                    )
            await conn.execute(DELETE_CLAIM_SQL, cycle_id)
            return dict(review_row)


async def reapply_stored_reviews(
    db: Any,
    through: datetime,
    *,
    venue: str = "binance",
) -> dict[str, int]:
    """Re-apply stored applied reviews by (symbol, trigger_at) without AI calls."""
    summary = {"matched": 0, "keep": 0, "adjust": 0, "reject": 0}
    async with _acquire(db) as conn:
        reviews = await conn.fetch(LATEST_APPLIED_REVIEWS_SQL)
        for rev in reviews:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock($1)", CYCLES_LOCK)
                cycle = await conn.fetchrow(
                    "SELECT * FROM library_cycles "
                    "WHERE symbol = $1 AND direction = 'up' AND trigger_at = $2 "
                    "AND 'detector' = ANY(sources) "
                    "AND status = 'complete' AND end_at IS NOT NULL FOR UPDATE",
                    rev["symbol"],
                    rev["trigger_at"],
                )
                if cycle is None:
                    continue
                await conn.execute(
                    "UPDATE library_cycle_reviews SET cycle_id = $2 WHERE id = $1",
                    rev["id"],
                    cycle["id"],
                )
                await conn.execute(
                    "UPDATE library_cycle_feedback SET cycle_id = $3 "
                    "WHERE symbol = $1 AND trigger_at = $2 AND cycle_id IS NULL",
                    rev["symbol"],
                    rev["trigger_at"],
                    cycle["id"],
                )
                summary["matched"] += 1
                verdict = rev["verdict"]
                if verdict == "reject":
                    await conn.execute(
                        "UPDATE library_cycles SET status = 'rejected', "
                        "updated_at = now() WHERE id = $1",
                        cycle["id"],
                    )
                    await conn.execute(
                        "DELETE FROM library_cycle_analyses "
                        "WHERE cycle_id = $1 AND status IN ('pending', 'running')",
                        cycle["id"],
                    )
                    summary["reject"] += 1
                elif verdict == "adjust":
                    raw_nb = rev["new_bounds"]
                    new_bounds = (
                        json.loads(raw_nb) if isinstance(raw_nb, str) else raw_nb
                    )
                    if new_bounds:
                        await _apply_bounds_and_recompute(
                            conn,
                            cycle,
                            new_bounds,
                            through,
                            venue=venue,
                            reset_analysis=True,
                        )
                    summary["adjust"] += 1
                elif verdict == "keep":
                    if not is_pre_live_cycle(cycle["start_at"], venue=venue):
                        earliest = (await earliest_hours(conn, [cycle["symbol"]])).get(
                            cycle["symbol"]
                        )
                        _, win_end = case_window(
                            cycle["start_at"], cycle["end_at"], earliest=earliest
                        )
                        if through >= win_end:
                            await conn.execute(ENQUEUE_ANALYSIS_SQL, cycle["id"])
                    summary["keep"] += 1
        await conn.execute(
            """
            UPDATE library_cycle_feedback f
            SET cycle_id = c.id
            FROM library_cycles c
            WHERE f.cycle_id IS NULL
              AND c.symbol = f.symbol
              AND c.direction = 'up'
              AND c.trigger_at = f.trigger_at
              AND 'detector' = ANY(c.sources)
            """
        )
    return summary


async def undo_review(
    db: Any,
    review_id: int,
    *,
    now: datetime | None = None,
    venue: str = "binance",
    dry_run: bool = False,
) -> dict[str, Any] | None:
    """Restore a cycle from review.old_bounds and mark review applied=FALSE."""
    as_of = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    through = final_minute(as_of)
    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", CYCLES_LOCK)
            rev = await conn.fetchrow(
                "SELECT * FROM library_cycle_reviews WHERE id = $1 FOR UPDATE",
                review_id,
            )
            if rev is None or not rev["applied"]:
                return None
            cycle = None
            if rev["cycle_id"] is not None:
                cycle = await conn.fetchrow(
                    "SELECT * FROM library_cycles WHERE id = $1 FOR UPDATE",
                    rev["cycle_id"],
                )
            if cycle is None:
                cycle = await conn.fetchrow(
                    "SELECT * FROM library_cycles "
                    "WHERE symbol = $1 AND direction = 'up' AND trigger_at = $2 "
                    "FOR UPDATE",
                    rev["symbol"],
                    rev["trigger_at"],
                )
            if cycle is None:
                return None
            raw_old = rev["old_bounds"]
            old_bounds = json.loads(raw_old) if isinstance(raw_old, str) else raw_old
            if not old_bounds:
                return None
            raw_meta_val = rev["raw"]
            raw_meta = (
                json.loads(raw_meta_val)
                if isinstance(raw_meta_val, str)
                else (dict(raw_meta_val) if isinstance(raw_meta_val, Mapping) else {})
            )
            info: dict[str, Any] = {
                "review_id": rev["id"],
                "cycle_id": cycle["id"],
                "symbol": cycle["symbol"],
                "verdict": rev["verdict"],
                "dry_run": dry_run,
            }
            if rev["verdict"] == "merge_next" and raw_meta.get("merged_next_cycle_id"):
                info["merged_next_cycle_id"] = int(raw_meta["merged_next_cycle_id"])
            if dry_run:
                return info

            old_status = str(old_bounds.get("status") or "complete")
            await conn.execute(
                "UPDATE library_cycle_reviews SET applied = FALSE WHERE id = $1",
                rev["id"],
            )
            if rev["verdict"] == "merge_next":
                # 1) Restore this cycle FIRST (frees library_cycles_one_open if open).
                old_end_at = (
                    _as_utc(old_bounds["end_at"])
                    if old_bounds.get("end_at") is not None
                    else None
                )
                old_eval_at = (
                    _as_utc(raw_meta["old_evaluated_at"])
                    if raw_meta.get("old_evaluated_at") is not None
                    else old_end_at
                )
                old_breakout = (
                    _as_utc(raw_meta["old_breakout_at"])
                    if raw_meta.get("old_breakout_at") is not None
                    else None
                )
                restored_this = await conn.fetchrow(
                    """
                    UPDATE library_cycles
                    SET status = $2,
                        end_at = $3,
                        end_reason = $4,
                        evaluated_at = coalesce($5, evaluated_at),
                        prior_high_close = $6,
                        breakout_at = $7,
                        updated_at = now()
                    WHERE id = $1
                    RETURNING *
                    """,
                    cycle["id"],
                    old_status,
                    old_end_at,
                    old_bounds.get("end_reason"),
                    old_eval_at,
                    raw_meta.get("old_prior_high_close"),
                    old_breakout,
                )
                if old_end_at is not None:
                    await _apply_bounds_and_recompute(
                        conn,
                        restored_this,
                        old_bounds,
                        through,
                        venue=venue,
                        reset_analysis=False,
                    )
                await conn.execute(
                    "DELETE FROM library_cycle_analyses "
                    "WHERE cycle_id = $1 AND status IN ('pending', 'running')",
                    cycle["id"],
                )

                # 2) Restore next cycle atomically in the same transaction.
                next_id = raw_meta.get("merged_next_cycle_id")
                next_old = raw_meta.get("merged_next_old_bounds")
                if next_id is not None and isinstance(next_old, Mapping):
                    next_row = await conn.fetchrow(
                        "SELECT * FROM library_cycles WHERE id = $1 FOR UPDATE",
                        int(next_id),
                    )
                    if next_row is not None:
                        next_status = str(next_old.get("status") or "open")
                        next_sources = list(next_old.get("sources") or ["detector"])
                        next_start_at = _as_utc(next_old["start_at"])
                        next_ext_at = _as_utc(next_old["extreme_at"])
                        next_low_at = (
                            _as_utc(next_old["low_at"])
                            if next_old.get("low_at") is not None
                            else None
                        )
                        next_end_at = (
                            _as_utc(next_old["end_at"])
                            if next_old.get("end_at") is not None
                            else None
                        )
                        next_eval_at = (
                            _as_utc(next_old["evaluated_at"])
                            if next_old.get("evaluated_at") is not None
                            else None
                        )
                        next_breakout = (
                            _as_utc(next_old["breakout_at"])
                            if next_old.get("breakout_at") is not None
                            else None
                        )
                        restored_next = await conn.fetchrow(
                            """
                            UPDATE library_cycles
                            SET status = $2,
                                sources = $3,
                                start_at = $4,
                                start_price = $5,
                                extreme_at = $6,
                                extreme_price = $7,
                                low_at = $8,
                                low_price = $9,
                                end_at = $10,
                                end_reason = $11,
                                evaluated_at = $12,
                                kind = $13,
                                move_pct = $14,
                                fall_pct = $15,
                                hours_up = $16,
                                hours_down = $17,
                                prior_high_close = $18,
                                breakout_at = $19,
                                updated_at = now()
                            WHERE id = $1
                            RETURNING *
                            """,
                            int(next_id),
                            next_status,
                            next_sources,
                            next_start_at,
                            float(next_old["start_price"]),
                            next_ext_at,
                            float(next_old["extreme_price"]),
                            next_low_at,
                            float(next_old["low_price"])
                            if next_old.get("low_price") is not None
                            else None,
                            next_end_at,
                            next_old.get("end_reason"),
                            next_eval_at,
                            str(next_old.get("kind") or next_row["kind"]),
                            float(next_old["move_pct"])
                            if next_old.get("move_pct") is not None
                            else None,
                            float(next_old["fall_pct"])
                            if next_old.get("fall_pct") is not None
                            else None,
                            float(next_old["hours_up"])
                            if next_old.get("hours_up") is not None
                            else None,
                            float(next_old["hours_down"])
                            if next_old.get("hours_down") is not None
                            else None,
                            next_old.get("prior_high_close"),
                            next_breakout,
                        )
                        if next_status == "complete" and next_end_at is not None:
                            await _apply_bounds_and_recompute(
                                conn,
                                restored_next,
                                next_old,
                                through,
                                venue=venue,
                                reset_analysis=False,
                            )
                        else:
                            earliest = (
                                await earliest_hours(conn, [restored_next["symbol"]])
                            ).get(restored_next["symbol"])
                            open_profile = restored_next[
                                "top_at"
                            ] >= through - 7 * DAY and not is_rebound_gated_out(
                                restored_next, venue=venue
                            )
                            await finish_snapshot(
                                conn,
                                restored_next,
                                through,
                                open_profile=open_profile,
                                venue=venue,
                                earliest=earliest,
                            )
                        fb_ids = raw_meta.get("merged_next_resolved_feedback_ids")
                        if isinstance(fb_ids, list) and fb_ids:
                            await conn.execute(
                                "UPDATE library_cycle_feedback "
                                "SET resolved_at = NULL, resolution_note = NULL "
                                "WHERE id = ANY($1::bigint[])",
                                [int(fid) for fid in fb_ids],
                            )
                return info

            await conn.execute(
                "UPDATE library_cycles SET status = $2, updated_at = now() "
                "WHERE id = $1",
                cycle["id"],
                old_status,
            )
            if rev["verdict"] == "adjust":
                await _apply_bounds_and_recompute(
                    conn,
                    cycle,
                    old_bounds,
                    through,
                    venue=venue,
                    reset_analysis=False,
                )
            await conn.execute(
                "DELETE FROM library_cycle_analyses "
                "WHERE cycle_id = $1 AND status IN ('pending', 'running')",
                cycle["id"],
            )
            return info


async def _load_cycle_context(
    conn: Any,
    cycle: Mapping[str, Any],
    now_utc: datetime,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Load bounded hourly bars (30d prior context, causal <= now_utc) & neighbours."""
    start_utc = _as_utc(cycle["start_at"])
    nb_lo = start_utc - PRIOR_BAR_PAD
    bar_lo = start_utc - max(CONTEXT_LOOKBACK, PRIOR_BAR_PAD)
    nb_hi = max(
        _as_utc(cycle["top_at"]) + MAX_END_AFTER_TOP,
        _as_utc(cycle["end_at"]) + MERGE_NEXT_MAX_GAP,
    )
    nb_rows = [
        dict(r)
        for r in await conn.fetch(
            NEIGHBOURS_SQL,
            cycle["symbol"],
            cycle["id"],
            nb_lo,
            nb_hi,
        )
    ]
    bar_hi = min(now_utc, _as_utc(cycle["end_at"]) + WINDOW_PAD)
    for nb in nb_rows:
        if nb.get("status") == "rejected" and nb.get("end_at") is not None:
            nb_hi = _as_utc(nb["end_at"]) + WINDOW_PAD
            if nb_hi > bar_hi:
                bar_hi = min(
                    now_utc,
                    nb_hi,
                    _as_utc(cycle["top_at"]) + MAX_END_AFTER_TOP + WINDOW_PAD,
                )
    bar_rows = [
        dict(r) for r in await conn.fetch(BARS_SQL, cycle["symbol"], bar_lo, bar_hi)
    ]
    return bar_rows, nb_rows


async def _fetch_wave_inputs(
    db: Any,
    now_utc: datetime,
    limit: int,
    *,
    exclude_ids: set[int] | None = None,
) -> list[tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]]:
    """Read eligible cycles + bounded bars + neighbours in a short read-only tx."""
    if limit <= 0:
        return []
    cutoff = now_utc - FINAL_DELAY
    error_retry_before = now_utc - ERROR_RETRY_COOLDOWN
    excluded = sorted(exclude_ids) if exclude_ids else []
    async with _acquire(db) as conn:
        async with conn.transaction(readonly=True):
            rows = await conn.fetch(
                ELIGIBLE_CYCLES_SQL,
                cutoff,
                error_retry_before,
                excluded,
                now_utc,
                limit,
            )
            items: list[
                tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]
            ] = []
            for row in rows:
                cycle = dict(row)
                bar_rows, nb_rows = await _load_cycle_context(conn, cycle, now_utc)
                items.append((cycle, bar_rows, nb_rows))
            return items


def _serialize_validation_result(res: ValidationResult) -> dict[str, Any]:
    return {
        "valid": res.valid,
        "verdict": res.verdict,
        "error": res.error,
        "reason": res.reason,
        "new_bounds": dict(res.new_bounds) if res.new_bounds is not None else None,
        "pivot_indices": (
            list(res.pivot_indices) if res.pivot_indices is not None else None
        ),
        "validation_error": res.validation_error,
        "downgraded_immaterial": res.downgraded_immaterial,
        "merge_next_cycle_id": res.merge_next_cycle_id,
    }


def _deserialize_validation_result(raw: Mapping[str, Any]) -> ValidationResult:
    piv = raw.get("pivot_indices")
    pivot_indices = (
        (int(piv[0]), int(piv[1]), int(piv[2]))
        if isinstance(piv, (list, tuple)) and len(piv) == 3
        else None
    )
    nb = raw.get("new_bounds")
    return ValidationResult(
        valid=bool(raw.get("valid")),
        verdict=str(raw.get("verdict") or "invalid"),
        error=str(raw.get("error") or "other"),
        reason=str(raw.get("reason") or ""),
        new_bounds=dict(nb) if isinstance(nb, Mapping) else None,
        pivot_indices=pivot_indices,
        validation_error=(
            str(raw["validation_error"])
            if raw.get("validation_error") is not None
            else None
        ),
        downgraded_immaterial=bool(raw.get("downgraded_immaterial")),
        merge_next_cycle_id=(
            int(raw["merge_next_cycle_id"])
            if raw.get("merge_next_cycle_id") is not None
            else None
        ),
    )


def parse_cycle_ids(raw: str | None) -> list[int] | None:
    """Parse a comma-separated list of positive cycle IDs preserving order."""
    if raw is None:
        return None
    parts = [part.strip() for part in raw.split(",")]
    ids: list[int] = []
    seen: set[int] = set()
    for part in parts:
        if not part:
            continue
        try:
            cid = int(part)
        except ValueError as exc:
            raise ValueError(f"invalid cycle id: {part!r}") from exc
        if cid <= 0:
            raise ValueError(f"cycle id must be positive: {cid}")
        if cid not in seen:
            seen.add(cid)
            ids.append(cid)
    if not ids:
        raise ValueError("at least one cycle id is required")
    return ids


async def export_review_tasks(
    db: Any,
    limit: int,
    *,
    cycle_ids: Sequence[int] | None = None,
    now: datetime | None = None,
    lease_duration: timedelta = CLAIM_LEASE_DURATION,
) -> list[dict[str, Any]]:
    """Claim up to N eligible (or targeted) cycles with a lease and build prompts."""
    if limit <= 0:
        return []
    now_utc = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    cutoff = now_utc - FINAL_DELAY
    error_retry_before = now_utc - ERROR_RETRY_COOLDOWN
    lease_until = now_utc + lease_duration
    target_ids = [int(cid) for cid in cycle_ids] if cycle_ids else None
    exported: list[dict[str, Any]] = []

    async with _acquire(db) as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
            active_lessons = await load_active_lessons(conn)
            effective_system_prompt = compose_system_prompt(
                SYSTEM_PROMPT, active_lessons
            )
            effective_prompt_version = compute_prompt_version(
                PROMPT_VERSION, active_lessons
            )
            if target_ids is not None:
                rows = await conn.fetch(TARGET_CYCLES_SQL, target_ids, limit)
                claim_sql = CLAIM_REREVIEW_CYCLE_SQL
            else:
                rows = await conn.fetch(
                    ELIGIBLE_CYCLES_SQL, cutoff, error_retry_before, [], now_utc, limit
                )
                claim_sql = CLAIM_CYCLE_SQL
            for row in rows:
                cycle = dict(row)
                claim = await conn.fetchrow(
                    claim_sql, cycle["id"], lease_until, now_utc
                )
                if claim is None:
                    continue
                bar_rows, nb_rows = await _load_cycle_context(conn, cycle, now_utc)
                uf_row = await conn.fetchrow(
                    "SELECT id, note, verdict, reason FROM library_cycle_feedback "
                    "WHERE cycle_id = $1 AND source = 'user' AND resolved_at IS NULL "
                    "ORDER BY id DESC LIMIT 1",
                    cycle["id"],
                )
                uf_ctx: dict[str, Any] | None = None
                if uf_row is not None:
                    prev_rev = await conn.fetchrow(
                        "SELECT verdict, error, reason FROM library_cycle_reviews "
                        "WHERE cycle_id = $1 AND verdict <> 'error' "
                        "ORDER BY id DESC LIMIT 1",
                        cycle["id"],
                    )
                    uf_ctx = {
                        "note": uf_row["note"] or "",
                        "prev_verdict": (
                            prev_rev["verdict"]
                            if prev_rev is not None
                            else (uf_row["verdict"] or "")
                        ),
                        "prev_reason": (
                            prev_rev["reason"]
                            if prev_rev is not None
                            else (uf_row["reason"] or "")
                        ),
                    }
                bars_cut = [b for b in _bar_tuples(bar_rows) if b[0] <= now_utc]
                target_sig = compute_cycle_signature(cycle, bars_cut)
                examples = await retrieve_few_shot_examples(conn, cycle, target_sig)
                user_prompt, _, _ = build_review_prompt(
                    cycle,
                    bar_rows,
                    nb_rows,
                    now=now_utc,
                    user_feedback=uf_ctx,
                    few_shot_examples=examples,
                )
                exported.append(
                    {
                        "cycle_id": int(cycle["id"]),
                        "symbol": str(cycle["symbol"]),
                        "system_prompt": effective_system_prompt,
                        "user_prompt": user_prompt,
                        "prompt_version": effective_prompt_version,
                        "attempt": int(claim["attempts"]) + 1,
                        "stage": str(claim["stage"]),
                        "is_rereview": uf_row is not None or target_ids is not None,
                    }
                )
    return exported


async def apply_exported_responses(
    db: Any,
    items: Sequence[Mapping[str, Any]],
    *,
    allow_rereview_ids: set[int] | None = None,
    now: datetime | None = None,
    model: str = CLAUDE_REVIEW_MODEL,
    venue: str = "binance",
) -> dict[str, Any]:
    """Validate and apply host JSON responses (or requeue retry/tie-breaker)."""
    simulated_now = now is not None
    now_utc = _as_utc(now) if simulated_now else datetime.now(timezone.utc)
    reviewed_at_arg = now_utc if simulated_now else None

    processed = 0
    applied = 0
    requeued = 0
    tempfail = 0
    skipped = 0
    verdicts: dict[str, int] = {}
    details: list[dict[str, Any]] = []

    async with _acquire(db) as conn:
        default_prompt_version = compute_prompt_version(
            PROMPT_VERSION, await load_active_lessons(conn)
        )

    for item in items:
        processed += 1
        cycle_id = int(item["cycle_id"])
        item_model = str(item.get("model") or model)
        item_prompt_version = str(item.get("prompt_version") or default_prompt_version)

        async with _acquire(db) as conn:
            cycle_row = await conn.fetchrow(
                "SELECT * FROM library_cycles WHERE id = $1", cycle_id
            )
            existing_non_err = (
                await conn.fetchval(
                    "SELECT 1 FROM library_cycle_reviews r "
                    "WHERE r.cycle_id = $1 "
                    "AND r.verdict <> 'error' "
                    "AND NOT ("
                    "r.verdict = 'merge_next' "
                    "AND ("
                    "(r.new_bounds->>'status') = 'open' "
                    "OR (r.new_bounds->>'end_at') IS NULL "
                    "OR ($2::timestamptz IS NOT NULL "
                    "AND r.reviewed_at < $2::timestamptz)"
                    ")"
                    ")",
                    cycle_id,
                    cycle_row["end_at"],
                )
                if cycle_row is not None
                else None
            )
            has_open_user_fb = await conn.fetchval(
                "SELECT 1 FROM library_cycle_feedback "
                "WHERE cycle_id = $1 AND source = 'user' AND resolved_at IS NULL",
                cycle_id,
            )
            claim = await conn.fetchrow(
                "SELECT attempts, stage, state FROM library_cycle_review_claims "
                "WHERE cycle_id = $1",
                cycle_id,
            )
            raw_state = claim["state"] if claim is not None else {}
            state = (
                json.loads(raw_state)
                if isinstance(raw_state, str)
                else (dict(raw_state) if isinstance(raw_state, Mapping) else {})
            )
            force_rereview = bool(state.get("force_rereview")) or (
                allow_rereview_ids is not None and cycle_id in allow_rereview_ids
            )
            if (
                cycle_row is None
                or cycle_row["status"] != "complete"
                or cycle_row["end_at"] is None
                or (
                    existing_non_err is not None
                    and has_open_user_fb is None
                    and not force_rereview
                )
            ):
                await conn.execute(DELETE_CLAIM_SQL, cycle_id)
                skipped += 1
                details.append({"cycle_id": cycle_id, "action": "skipped"})
                continue

            cycle = dict(cycle_row)
            bar_rows, nb_rows = await _load_cycle_context(conn, cycle, now_utc)

        prev_attempts = int(claim["attempts"]) if claim is not None else 0
        stage = str(claim["stage"]) if claim is not None else "initial"
        calls: list[dict[str, Any]] = list(state.get("calls") or [])
        attempt_num = prev_attempts + 1

        if item.get("response") is None and is_tempfail_response(item):
            err = str(item.get("error") or "rate_limited")[:200]
            async with _acquire(db) as conn:
                await conn.execute(RELEASE_CLAIM_SQL, cycle_id)
            tempfail += 1
            details.append(
                {
                    "cycle_id": cycle_id,
                    "symbol": cycle["symbol"],
                    "action": "tempfail",
                    "error": err,
                }
            )
            continue

        if item.get("error") and item.get("response") is None:
            err = str(item["error"])[:200]
            calls.append({"exception": err, "attempt": attempt_num, "stage": stage})
            err_res = ValidationResult(
                False, "error", "other", "", validation_error=err
            )
            row = await apply_review_decision(
                db,
                cycle_id,
                err_res,
                {"calls": calls, "call_error": True},
                now=now_utc,
                reviewed_at=reviewed_at_arg,
                model=item_model,
                prompt_version=item_prompt_version,
                venue=venue,
                allow_rereview=force_rereview,
            )
            if row is not None:
                applied += 1
                verdicts["error"] = verdicts.get("error", 0) + 1
                details.append(
                    {
                        "cycle_id": cycle_id,
                        "symbol": cycle["symbol"],
                        "action": "applied",
                        "verdict": "error",
                        "error": err,
                    }
                )
            else:
                skipped += 1
                details.append({"cycle_id": cycle_id, "action": "skipped"})
            continue

        _, pivots, bars = build_review_prompt(cycle, bar_rows, nb_rows, now=now_utc)
        sig_meta: dict[str, Any] = {
            "signature": compute_cycle_signature(cycle, bars),
            "pivots_summary": build_pivots_summary(
                pivots, cycle["start_at"], cycle.get("end_at")
            ),
        }
        resp = item.get("response")
        res = validate_and_snap_verdict(
            cycle,
            resp,
            pivots,
            bars,
            nb_rows,
            now=now_utc,
            has_open_user_feedback=bool(has_open_user_fb),
        )
        calls.append(
            {
                "response": resp,
                "validation_error": res.validation_error,
                "attempt": attempt_num,
                "stage": stage,
            }
        )

        def _enforce_baseline(
            final_res: ValidationResult,
            meta: dict[str, Any],
        ) -> tuple[ValidationResult, dict[str, Any]]:
            enriched_base = {**meta, **sig_meta}
            if final_res.verdict not in ("keep", "invalid"):
                return final_res, enriched_base
            ok, fail_reason, fail_metrics = check_detector_baseline(cycle, bars)
            if ok:
                return final_res, enriched_base
            fail_err = "rebound" if fail_metrics.get("rebound_failed") else "rule_fail"
            return (
                ValidationResult(True, "reject", fail_err, fail_reason),
                {
                    **enriched_base,
                    "baseline_rule_fail": fail_metrics,
                    "original_verdict": final_res.verdict,
                },
            )

        if stage == "tiebreaker" and isinstance(state.get("first"), Mapping):
            first = _deserialize_validation_result(state["first"])
            if _tiebreaker_agrees(first, res):
                final_res, meta = _enforce_baseline(
                    first, {"calls": calls, "tiebreaker_agreed": True}
                )
            else:
                kept = ValidationResult(
                    True,
                    "keep",
                    "none",
                    first.reason or "二次复核意见不一致，保持原划分。",
                )
                final_res, meta = _enforce_baseline(
                    kept,
                    {
                        "calls": calls,
                        "tiebreaker_disagreed": True,
                        "initial_verdict": first.verdict,
                    },
                )
        elif not res.valid:
            if stage == "initial" and attempt_num < MAX_EXTERNAL_ATTEMPTS:
                next_state: dict[str, Any] = {"calls": calls}
                if force_rereview:
                    next_state["force_rereview"] = True
                async with _acquire(db) as conn:
                    await conn.execute(
                        REQUEUE_CLAIM_SQL,
                        cycle_id,
                        attempt_num,
                        "invalid_retry",
                        json.dumps(next_state, default=str, allow_nan=False),
                    )
                requeued += 1
                details.append(
                    {
                        "cycle_id": cycle_id,
                        "symbol": cycle["symbol"],
                        "action": "requeue_invalid_retry",
                        "next_attempt": attempt_num + 1,
                        "validation_error": res.validation_error,
                    }
                )
                continue
            final_res, meta = _enforce_baseline(
                res, {"calls": calls, "retried_invalid": True}
            )
        elif _needs_tiebreaker(cycle, res) and attempt_num < MAX_EXTERNAL_ATTEMPTS:
            next_state = {
                "calls": calls,
                "first": _serialize_validation_result(res),
            }
            if force_rereview:
                next_state["force_rereview"] = True
            async with _acquire(db) as conn:
                await conn.execute(
                    REQUEUE_CLAIM_SQL,
                    cycle_id,
                    attempt_num,
                    "tiebreaker",
                    json.dumps(next_state, default=str, allow_nan=False),
                )
            requeued += 1
            details.append(
                {
                    "cycle_id": cycle_id,
                    "symbol": cycle["symbol"],
                    "action": "requeue_tiebreaker",
                    "next_attempt": attempt_num + 1,
                    "initial_verdict": res.verdict,
                }
            )
            continue
        else:
            final_res, meta = _enforce_baseline(res, {"calls": calls})

        row = await apply_review_decision(
            db,
            cycle_id,
            final_res,
            meta,
            now=now_utc,
            reviewed_at=reviewed_at_arg,
            model=item_model,
            prompt_version=item_prompt_version,
            venue=venue,
            allow_rereview=force_rereview,
        )
        if row is not None:
            applied += 1
            stored_verdict = str(row["verdict"])
            verdicts[stored_verdict] = verdicts.get(stored_verdict, 0) + 1
            details.append(
                {
                    "cycle_id": cycle_id,
                    "symbol": cycle["symbol"],
                    "action": "applied",
                    "verdict": stored_verdict,
                    "error": row["error"],
                    "reason": row["reason"],
                }
            )
        else:
            skipped += 1
            details.append({"cycle_id": cycle_id, "action": "skipped"})

    return {
        "processed": processed,
        "applied": applied,
        "requeued": requeued,
        "tempfail": tempfail,
        "skipped": skipped,
        "verdicts": verdicts,
        "details": details,
    }


async def run_pending(
    db: Any,
    settings: Any,
    provider: Callable[..., Awaitable[dict[str, Any]]] = call_review_ai,
    *,
    now: datetime | None = None,
    clock: Callable[[], float] = monotonic,
    budget_seconds: float = TICK_BUDGET_SECONDS,
    concurrency: int = DEFAULT_CONCURRENCY,
    limit: int | None = None,
    dry_run: bool = False,
    rate_limit_backoff: Sequence[float] = RATE_LIMIT_BACKOFF_SCHEDULE,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> dict[str, Any]:
    """Drain eligible final Binance cycles via a continuous adaptive worker pool."""
    config = settings.ai_config()
    if config is None or config.provider != "deepseek":
        return {"processed": 0, "skipped": "no_ai_key", "verdicts": {}, "details": []}

    eff_conc = max(1, min(int(concurrency), MAX_CONCURRENCY))
    limiter = _AdaptiveConcurrency(eff_conc)
    simulated_now = now is not None
    now_utc = _as_utc(now) if simulated_now else datetime.now(timezone.utc)
    deadline = clock() + budget_seconds if budget_seconds > 0 else float("inf")
    verdicts: dict[str, int] = {}
    details: list[dict[str, Any]] = []
    processed = 0
    started = 0
    seen_dry: set[int] = set()
    in_flight: dict[asyncio.Task[Any], int] = {}
    in_flight_ids: set[int] = set()

    def _handle_rate_limit(_exc: BaseException) -> None:
        prev = limiter.current
        new_cap = limiter.on_rate_limit(clock())
        if new_cap != prev:
            log.warning(
                "cycle_review_concurrency_reduced",
                previous=prev,
                current=new_cap,
                in_flight=len(in_flight),
            )

    async def _eval_one(
        cyc: dict[str, Any],
        bars: list[dict[str, Any]],
        nbs: list[dict[str, Any]],
    ) -> tuple[dict[str, Any], ValidationResult, dict[str, Any]]:
        res, raw = await evaluate_cycle_with_ai(
            cyc,
            bars,
            nbs,
            config,
            provider,
            now=now_utc,
            timeout=REVIEW_TIMEOUT_SECONDS,
            rate_limit_backoff=rate_limit_backoff,
            on_rate_limit=_handle_rate_limit,
            sleep=sleep,
        )
        return cyc, res, raw

    async with _acquire(db) as lock_conn:
        if not await lock_conn.fetchval("SELECT pg_try_advisory_lock($1)", LOCK):
            return {"processed": 0, "skipped": "locked", "verdicts": {}, "details": []}
        try:
            while True:
                # Refill any free worker slots up to adaptive limit while in budget.
                if clock() < deadline and len(in_flight) < limiter.current:
                    slots = limiter.current - len(in_flight)
                    if limit is not None:
                        slots = min(slots, max(0, limit - started))
                    if slots > 0:
                        exclude = in_flight_ids | seen_dry if dry_run else in_flight_ids
                        batch = await _fetch_wave_inputs(
                            db, now_utc, slots, exclude_ids=exclude
                        )
                        for cyc, bars, nbs in batch:
                            cid = int(cyc["id"])
                            in_flight_ids.add(cid)
                            started += 1
                            task = asyncio.create_task(_eval_one(cyc, bars, nbs))
                            in_flight[task] = cid

                if not in_flight:
                    break

                # Wait for the first finishing call, apply immediately, then refill.
                done, _ = await asyncio.wait(
                    in_flight.keys(), return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    cid = in_flight.pop(task)
                    in_flight_ids.discard(cid)
                    cyc, res, raw = task.result()
                    seen_dry.add(cid)
                    if not dry_run:
                        await apply_review_decision(
                            db,
                            cid,
                            res,
                            raw,
                            now=now_utc,
                            reviewed_at=now_utc if simulated_now else None,
                        )
                    had_rl = any(
                        isinstance(c, Mapping) and c.get("rate_limit_retries")
                        for c in raw.get("calls", ())
                    )
                    if res.verdict != "error" and not had_rl:
                        limiter.on_success()
                    verdicts[res.verdict] = verdicts.get(res.verdict, 0) + 1
                    details.append(
                        {
                            "cycle_id": cid,
                            "symbol": cyc["symbol"],
                            "verdict": res.verdict,
                            "error": res.error,
                            "reason": res.reason,
                            "dry_run": dry_run,
                        }
                    )
                    processed += 1
        finally:
            if in_flight:
                for task in list(in_flight):
                    task.cancel()
                await asyncio.gather(*in_flight, return_exceptions=True)
            await lock_conn.execute("SELECT pg_advisory_unlock($1)", LOCK)

    return {
        "processed": processed,
        "verdicts": verdicts,
        "dry_run": dry_run,
        "final_concurrency": limiter.current,
        "rate_limit_events": limiter.rate_limit_events,
        "details": details,
    }


def _is_only_span_wick_invalid(raw_value: Any) -> bool:
    """True when an invalid review failed solely on span wick extreme checks."""
    payload = json.loads(raw_value) if isinstance(raw_value, str) else raw_value
    if not isinstance(payload, Mapping):
        return False
    calls = payload.get("calls")
    if not isinstance(calls, list) or not calls:
        return False
    return all(
        isinstance(call, Mapping)
        and call.get("exception") is None
        and call.get("validation_error") in _SPAN_WICK_VALIDATION_ERRORS
        for call in calls
    )


async def recheck_reviews(
    db: Any,
    *,
    now: datetime | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Re-apply baseline rules to applied keep / adjust / invalid reviews without AI."""
    simulated_now = now is not None
    now_utc = _as_utc(now) if simulated_now else datetime.now(timezone.utc)
    scanned = 0
    rejected_rule_fail = 0
    deleted_invalid = 0
    kept = 0
    details: list[dict[str, Any]] = []

    async with _acquire(db) as lock_conn:
        if not await lock_conn.fetchval("SELECT pg_try_advisory_lock($1)", LOCK):
            return {
                "mode": "dry-run" if dry_run else "apply",
                "skipped": "locked",
                "scanned": 0,
                "rejected_rule_fail": 0,
                "deleted_invalid": 0,
                "kept": 0,
                "details": [],
            }
        try:
            async with _acquire(db) as conn:
                rows = await conn.fetch(
                    """
                    SELECT r.id AS review_id, r.verdict AS review_verdict,
                           r.model AS review_model, r.raw AS review_raw,
                           r.applied AS review_applied,
                           c.*
                    FROM library_cycle_reviews r
                    JOIN library_cycles c ON c.id = r.cycle_id
                    WHERE c.direction = 'up'
                      AND c.status = 'complete'
                      AND c.end_at IS NOT NULL
                      AND (
                          (r.verdict IN ('keep', 'adjust') AND r.applied IS TRUE)
                          OR r.verdict = 'invalid'
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM library_cycle_reviews newer
                          WHERE newer.cycle_id = r.cycle_id
                            AND newer.id > r.id
                            AND newer.verdict <> 'error'
                      )
                    ORDER BY r.id ASC
                    """
                )
            for row in rows:
                scanned += 1
                cycle = dict(row)
                bar_lo = _as_utc(cycle["start_at"]) - REBOUND_LOOKBACK
                bar_hi = min(now_utc, _as_utc(cycle["end_at"]) + WINDOW_PAD)
                async with _acquire(db) as conn:
                    bar_rows = await conn.fetch(
                        BARS_SQL, cycle["symbol"], bar_lo, bar_hi
                    )
                bars = _bar_tuples(bar_rows)
                ok, fail_reason, fail_metrics = check_detector_baseline(cycle, bars)
                if not ok:
                    fail_err = (
                        "rebound" if fail_metrics.get("rebound_failed") else "rule_fail"
                    )
                    rejected_rule_fail += 1
                    details.append(
                        {
                            "action": f"reject_{fail_err}",
                            "review_id": int(row["review_id"]),
                            "cycle_id": int(cycle["id"]),
                            "symbol": cycle["symbol"],
                            "from_verdict": row["review_verdict"],
                            "error": fail_err,
                            "reason": fail_reason,
                            "metrics": fail_metrics,
                            "dry_run": dry_run,
                        }
                    )
                    if not dry_run:
                        raw_old = row["review_raw"]
                        parsed_raw = (
                            json.loads(raw_old)
                            if isinstance(raw_old, str)
                            else (dict(raw_old) if isinstance(raw_old, Mapping) else {})
                        )
                        merged_raw = {
                            **parsed_raw,
                            "baseline_rule_fail": fail_metrics,
                            "rechecked_from_review_id": int(row["review_id"]),
                            "rechecked_from_verdict": row["review_verdict"],
                        }
                        async with _acquire(db) as conn:
                            async with conn.transaction():
                                await conn.execute(
                                    "SELECT pg_advisory_xact_lock($1)", CYCLES_LOCK
                                )
                                locked = await conn.fetchrow(
                                    "SELECT * FROM library_cycles "
                                    "WHERE id = $1 FOR UPDATE",
                                    cycle["id"],
                                )
                                if locked is None or locked["status"] != "complete":
                                    continue
                                old_bounds = snapshot_bounds(locked)
                                await conn.execute(
                                    "UPDATE library_cycles SET status = 'rejected', "
                                    "updated_at = now() WHERE id = $1",
                                    cycle["id"],
                                )
                                await conn.execute(
                                    "DELETE FROM library_cycle_analyses "
                                    "WHERE cycle_id = $1 "
                                    "AND status IN ('pending', 'running')",
                                    cycle["id"],
                                )
                                if row["review_applied"]:
                                    await conn.execute(
                                        "UPDATE library_cycle_reviews "
                                        "SET applied = FALSE WHERE id = $1",
                                        row["review_id"],
                                    )
                                await conn.execute(
                                    INSERT_REVIEW_SQL,
                                    cycle["id"],
                                    locked["symbol"],
                                    locked["trigger_at"],
                                    "reject",
                                    fail_err,
                                    json.dumps(old_bounds, allow_nan=False),
                                    None,
                                    fail_reason,
                                    row["review_model"] or REVIEW_MODEL,
                                    PROMPT_VERSION,
                                    json.dumps(
                                        merged_raw, default=str, allow_nan=False
                                    ),
                                    now_utc if simulated_now else None,
                                    True,
                                )
                                sig = compute_cycle_signature(locked, bars)
                                piv_sum = build_pivots_summary(
                                    zigzag(bars),
                                    locked["start_at"],
                                    locked.get("end_at"),
                                )
                                await record_auto_feedback(
                                    conn,
                                    cycle_id=int(cycle["id"]),
                                    symbol=str(locked["symbol"]),
                                    trigger_at=locked["trigger_at"],
                                    source="rule",
                                    label="wrong",
                                    bounds=old_bounds,
                                    signature=sig,
                                    pivots_summary=piv_sum,
                                    verdict="reject",
                                    reason=fail_reason,
                                )
                                if row["review_verdict"] in ("keep", "adjust"):
                                    await record_auto_feedback(
                                        conn,
                                        cycle_id=int(cycle["id"]),
                                        symbol=str(locked["symbol"]),
                                        trigger_at=locked["trigger_at"],
                                        source="disagreement",
                                        label="wrong",
                                        bounds=old_bounds,
                                        signature=sig,
                                        pivots_summary=piv_sum,
                                        verdict="reject",
                                        reason=fail_reason,
                                    )
                elif row["review_verdict"] == "invalid" and _is_only_span_wick_invalid(
                    row["review_raw"]
                ):
                    deleted_invalid += 1
                    details.append(
                        {
                            "action": "delete_span_wick_invalid",
                            "review_id": int(row["review_id"]),
                            "cycle_id": int(cycle["id"]),
                            "symbol": cycle["symbol"],
                            "dry_run": dry_run,
                        }
                    )
                    if not dry_run:
                        async with _acquire(db) as conn:
                            async with conn.transaction():
                                await conn.execute(
                                    "SELECT pg_advisory_xact_lock($1)", CYCLES_LOCK
                                )
                                await conn.execute(
                                    "DELETE FROM library_cycle_reviews WHERE id = $1",
                                    row["review_id"],
                                )
                else:
                    kept += 1
        finally:
            await lock_conn.execute("SELECT pg_advisory_unlock($1)", LOCK)

    return {
        "mode": "dry-run" if dry_run else "apply",
        "scanned": scanned,
        "rejected_rule_fail": rejected_rule_fail,
        "deleted_invalid": deleted_invalid,
        "kept": kept,
        "details": details,
    }


async def backfill_feedback_from_reviews(
    db: Any,
    *,
    now: datetime | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Backfill auto rule/disagreement feedback rows & cached keep/adjust signatures."""
    now_utc = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    scanned = 0
    rule_inserted = 0
    disagreement_inserted = 0
    signatures_backfilled = 0

    async with _acquire(db) as conn:
        rows = await conn.fetch(
            """
            SELECT r.id AS review_id, r.cycle_id, r.symbol, r.trigger_at,
                   r.verdict, r.error, r.old_bounds, r.reason, r.raw,
                   c.start_at, c.start_price, c.extreme_at, c.extreme_price,
                   c.top_at, c.top_price, c.low_at, c.low_price, c.end_at,
                   c.rise_pct, c.fall_pct, c.hours_up, c.hours_down
            FROM library_cycle_reviews r
            JOIN library_cycles c ON c.id = r.cycle_id
            WHERE r.applied IS TRUE
              AND r.verdict IN ('keep', 'adjust', 'reject')
            ORDER BY r.id ASC
            """
        )

    for row in rows:
        scanned += 1
        raw_val = row["raw"]
        parsed_raw = (
            json.loads(raw_val)
            if isinstance(raw_val, str)
            else (dict(raw_val) if isinstance(raw_val, Mapping) else {})
        )
        verdict = str(row["verdict"])
        is_rule_reject = verdict == "reject" and (
            row["error"] in ("rule_fail", "rebound")
            or bool(parsed_raw.get("baseline_rule_fail"))
        )
        needs_sig = verdict in ("keep", "adjust") and not isinstance(
            parsed_raw.get("signature"), Mapping
        )
        if not is_rule_reject and not needs_sig:
            continue

        cycle = dict(row)
        bar_lo = _as_utc(cycle["start_at"]) - REBOUND_LOOKBACK
        end_ref = _as_utc(cycle["end_at"]) if cycle.get("end_at") else now_utc
        bar_hi = min(now_utc, end_ref + WINDOW_PAD)
        async with _acquire(db) as conn:
            bar_rows = await conn.fetch(BARS_SQL, cycle["symbol"], bar_lo, bar_hi)
        bars = _bar_tuples(bar_rows)
        sig = compute_cycle_signature(cycle, bars)
        piv_sum = build_pivots_summary(
            zigzag(bars), cycle["start_at"], cycle.get("end_at")
        )

        if needs_sig:
            signatures_backfilled += 1
            if not dry_run:
                updated_raw = {
                    **parsed_raw,
                    "signature": sig,
                    "pivots_summary": piv_sum,
                }
                async with _acquire(db) as conn:
                    await conn.execute(
                        "UPDATE library_cycle_reviews SET raw = $2::jsonb "
                        "WHERE id = $1",
                        row["review_id"],
                        json.dumps(updated_raw, default=str, allow_nan=False),
                    )
        if is_rule_reject:
            old_b = (
                json.loads(row["old_bounds"])
                if isinstance(row["old_bounds"], str)
                else (
                    dict(row["old_bounds"])
                    if isinstance(row["old_bounds"], Mapping)
                    else None
                )
            )
            reason = str(row["reason"] or "")
            has_disagreement = parsed_raw.get(
                "original_verdict"
            ) == "keep" or parsed_raw.get("rechecked_from_verdict") in (
                "keep",
                "adjust",
            )
            async with _acquire(db) as conn:
                has_rule = await conn.fetchval(
                    "SELECT 1 FROM library_cycle_feedback "
                    "WHERE symbol = $1 AND trigger_at = $2 AND source = 'rule' LIMIT 1",
                    row["symbol"],
                    row["trigger_at"],
                )
                if has_rule is None:
                    rule_inserted += 1
                    if not dry_run:
                        await record_auto_feedback(
                            conn,
                            cycle_id=int(row["cycle_id"]),
                            symbol=str(row["symbol"]),
                            trigger_at=row["trigger_at"],
                            source="rule",
                            label="wrong",
                            bounds=old_b,
                            signature=sig,
                            pivots_summary=piv_sum,
                            verdict="reject",
                            reason=reason,
                        )
                if has_disagreement:
                    has_dis = await conn.fetchval(
                        "SELECT 1 FROM library_cycle_feedback "
                        "WHERE symbol = $1 AND trigger_at = $2 "
                        "AND source = 'disagreement' LIMIT 1",
                        row["symbol"],
                        row["trigger_at"],
                    )
                    if has_dis is None:
                        disagreement_inserted += 1
                        if not dry_run:
                            await record_auto_feedback(
                                conn,
                                cycle_id=int(row["cycle_id"]),
                                symbol=str(row["symbol"]),
                                trigger_at=row["trigger_at"],
                                source="disagreement",
                                label="wrong",
                                bounds=old_b,
                                signature=sig,
                                pivots_summary=piv_sum,
                                verdict="reject",
                                reason=reason,
                            )

    return {
        "mode": "dry-run" if dry_run else "apply",
        "scanned": scanned,
        "rule_inserted": rule_inserted,
        "disagreement_inserted": disagreement_inserted,
        "signatures_backfilled": signatures_backfilled,
    }


def arguments(argv: Sequence[str] | None = None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--backlog",
        action="store_true",
        help="drain all eligible final Binance cycles without the scheduler",
    )
    parser.add_argument(
        "--recheck",
        action="store_true",
        help=(
            "re-run baseline rules on keep/adjust/invalid reviews and drop "
            "span-wick invalid rows (no AI)"
        ),
    )
    parser.add_argument(
        "--backfill-feedback",
        action="store_true",
        help=(
            "backfill auto rule/disagreement feedback rows and cached keep/adjust "
            "signatures from existing library_cycle_reviews (no AI)"
        ),
    )
    parser.add_argument(
        "--export",
        type=int,
        default=None,
        metavar="N",
        help="claim up to N eligible cycles with a 30m lease and print JSONL prompts",
    )
    parser.add_argument(
        "--cycle-ids",
        default=None,
        metavar="IDS",
        help=(
            "comma-separated cycle IDs to target for re-review with the current "
            "prompt (used with --export and/or --apply-responses, or alone to export)"
        ),
    )
    parser.add_argument(
        "--apply-responses",
        action="store_true",
        help="read JSONL model responses from stdin, validate, and apply (no AI)",
    )
    parser.add_argument(
        "--lessons-export",
        action="store_true",
        help=(
            "export ONE synthesis prompt JSON when event-driven trigger, "
            "24h cooldown, and idle live-queue checks all pass (no AI)"
        ),
    )
    parser.add_argument(
        "--lessons-replay-export",
        action="store_true",
        help=(
            "export JSONL held-out replay prompts for --candidate and "
            "--stage (1 or 2) with held-out cycles excluded from 4-shot (no AI)"
        ),
    )
    parser.add_argument(
        "--lessons-apply-replay",
        action="store_true",
        help=(
            "read JSONL replay answers from stdin for --candidate and --stage, "
            "apply Stage 1/2 gates, and activate or reject lessons (no AI)"
        ),
    )
    parser.add_argument(
        "--candidate",
        default=None,
        help="candidate lessons JSON string or path to a JSON file",
    )
    parser.add_argument(
        "--stage",
        type=int,
        choices=(1, 2),
        default=1,
        help="two-stage replay stage (1 or 2, default 1)",
    )
    parser.add_argument(
        "--stage1-metrics",
        default=None,
        help="Stage 1 apply report JSON string or file path (for --stage 2)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="evaluate and print verdicts without writing to the database",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="maximum number of cycles to review",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=DEFAULT_CONCURRENCY,
        help=f"parallel AI calls (1..{MAX_CONCURRENCY}, default {DEFAULT_CONCURRENCY})",
    )
    return parser.parse_args(argv)


def _load_json_arg(raw: str | None) -> dict[str, Any]:
    if not raw:
        raise ValueError("missing required JSON argument")
    text = raw.strip()
    if text.startswith("{"):
        parsed = json.loads(text)
    else:
        with open(text, encoding="utf-8") as handle:
            parsed = json.load(handle)
    if not isinstance(parsed, dict):
        raise ValueError("expected a JSON object")
    return parsed


async def main(argv: Sequence[str] | None = None) -> int:
    args = arguments(argv)
    target_ids = parse_cycle_ids(args.cycle_ids)
    export_only_targets = (
        target_ids is not None
        and args.export is None
        and not args.apply_responses
        and not args.lessons_export
        and not args.lessons_replay_export
        and not args.lessons_apply_replay
        and not args.recheck
        and not args.backfill_feedback
        and not args.backlog
    )
    if args.export is not None or export_only_targets:
        app_name = "cycle_review_export"
    elif args.apply_responses:
        app_name = "cycle_review_apply"
    elif args.lessons_export:
        app_name = "cycle_review_lessons_export"
    elif args.lessons_replay_export:
        app_name = "cycle_review_lessons_replay_export"
    elif args.lessons_apply_replay:
        app_name = "cycle_review_lessons_apply_replay"
    elif args.recheck:
        app_name = "cycle_review_recheck"
    elif args.backfill_feedback:
        app_name = "cycle_review_backfill_feedback"
    else:
        app_name = "cycle_review_backlog"
    pool = await asyncpg.create_pool(
        os.environ["DATABASE_URL"],
        min_size=1,
        max_size=max(2, min(args.concurrency, MAX_CONCURRENCY) + 2),
        server_settings={
            "application_name": app_name,
            "search_path": "bn,public",
        },
    )
    try:
        if args.export is not None or export_only_targets:
            export_limit = (
                args.export if args.export is not None else len(target_ids or ())
            )
            tasks = await export_review_tasks(pool, export_limit, cycle_ids=target_ids)
            for task in tasks:
                print(json.dumps(task, ensure_ascii=False))
            return 0
        if args.apply_responses:
            items = [json.loads(line) for line in sys.stdin if line.strip()]
            report = await apply_exported_responses(
                pool,
                items,
                allow_rereview_ids=set(target_ids) if target_ids else None,
            )
            print(json.dumps(report, indent=2, ensure_ascii=False))
            return 0
        if args.lessons_export:
            task = await export_lessons_synthesis(pool)
            if task is not None:
                print(json.dumps(task, ensure_ascii=False))
            return 0
        if args.lessons_replay_export:
            candidate = _load_json_arg(args.candidate)
            tasks = await export_lessons_replay(pool, candidate, stage=args.stage)
            for task in tasks:
                print(json.dumps(task, ensure_ascii=False))
            return 0
        if args.lessons_apply_replay:
            candidate = _load_json_arg(args.candidate)
            s1_metrics = (
                _load_json_arg(args.stage1_metrics) if args.stage1_metrics else None
            )
            items = [json.loads(line) for line in sys.stdin if line.strip()]
            report = await apply_lessons_replay(
                pool,
                candidate,
                items,
                stage=args.stage,
                stage1_metrics=s1_metrics,
            )
            print(json.dumps(report, indent=2, ensure_ascii=False))
            return 0
        if args.recheck:
            report = await recheck_reviews(pool, dry_run=args.dry_run)
        elif args.backfill_feedback:
            report = await backfill_feedback_from_reviews(pool, dry_run=args.dry_run)
        else:
            settings = get_settings()
            budget = 0.0 if args.backlog else TICK_BUDGET_SECONDS
            report = await run_pending(
                pool,
                settings,
                budget_seconds=budget,
                concurrency=args.concurrency,
                limit=args.limit,
                dry_run=args.dry_run,
            )
        print(json.dumps(report, indent=2, ensure_ascii=False))
    finally:
        await pool.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
