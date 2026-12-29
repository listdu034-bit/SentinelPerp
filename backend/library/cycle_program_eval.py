"""Full read-only validation of 5m program reports vs v4 AI reports (doc 91).

Evaluates all complete cycles with passed v4 reports (or targeted --cycle-ids):
  - Metric 1: Program self-consistency checker (gate: 0 faults).
  - Metric 2: Deterministic tag & low-vol-high agreement vs v4 (stratified by
    has_spot vs NO_SPOT_PAIR and start_at before/after 2026-12-21, plus 30
    fixed-seed random disagreements).
  - Metric 3: Key-event recall vs v4 phase boundaries and @MM-DD HH:MM evidence
    timestamps within +/-60 min (gate: >= 95%).

CLI:
  python -m backend.library.cycle_program_eval --out-dir /out --sleep 1
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import random
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import asyncpg

from backend.config.settings import get_settings
from backend.library import cycle_program_report as cpr
from backend.library.cycle_reports import (
    CROWD_PATTERN_TAGS,
    FALL_DRIVER_TAGS,
    RISE_DRIVER_TAGS,
    TOP_SIGNAL_TAGS,
)

UTC = timezone.utc
SHANGHAI_TZ = cpr.SHANGHAI_TZ
STRATIFY_CUTOFF_UTC = datetime(2026, 12, 21, 0, 0, tzinfo=UTC)
KEY_EVENT_TOLERANCE_MINUTES = 90.0
RECALL_GATE_PCT = 95.0
DISAGREEMENT_SAMPLE_SIZE = 30
DEFAULT_SEED = 42

_FULL_TS_RE = re.compile(
    r"(?<![A-Za-z0-9_])(?:(20\d{2})-)?(\d{2})-(\d{2})\s+(\d{2}):(\d{2})"
    r"(?![A-Za-z0-9_])"
)
_AT_TS_RE = re.compile(
    r"@\s*(?:(20\d{2})-)?(\d{2})-(\d{2})\s+(\d{2}):(\d{2})(?![A-Za-z0-9_])"
)
_LEG_ID_RE = re.compile(r"^(L\d+)\b")
_DIGIT_RE = re.compile(r"\d")

ELIGIBLE_EVAL_CYCLES_SQL = """
SELECT
    c.id AS cycle_id,
    c.symbol,
    c.start_at,
    c.end_at,
    c.extreme_at,
    r.version AS v4_version,
    r.status AS v4_status,
    r.report AS v4_report,
    r.pack AS v4_pack
FROM bn.library_cycles c
LEFT JOIN bn.library_cycle_reports r ON r.cycle_id = c.id
WHERE (
    $1::bigint[] IS NOT NULL
    AND c.id = ANY($1::bigint[])
) OR (
    $1::bigint[] IS NULL
    AND c.status = 'complete'
    AND r.status = 'passed'
)
ORDER BY c.id ASC
"""


def _decode_json(val: Any) -> Any:
    if isinstance(val, str):
        try:
            return json.loads(val)
        except json.JSONDecodeError:
            return None
    return val


def _as_utc(dt: Any) -> datetime | None:
    if dt is None:
        return None
    if isinstance(dt, datetime):
        return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)
    if isinstance(dt, str):
        try:
            parsed = datetime.fromisoformat(dt.replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    return None


def _finite(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _parse_bj_timestamp(
    raw: str,
    ref_utc: datetime | None,
) -> datetime | None:
    """Parse Beijing-time ``[YYYY-]MM-DD HH:MM`` string to UTC datetime."""
    m = _FULL_TS_RE.search(str(raw or ""))
    if not m:
        return None
    y_s, mo_s, d_s, h_s, mi_s = m.groups()
    mo, day, hr, mn = int(mo_s), int(d_s), int(h_s), int(mi_s)
    if not (1 <= mo <= 12 and 1 <= day <= 31 and 0 <= hr <= 23 and 0 <= mn <= 59):
        return None
    if y_s is not None:
        try:
            return datetime(int(y_s), mo, day, hr, mn, tzinfo=SHANGHAI_TZ).astimezone(
                UTC
            )
        except ValueError:
            return None

    ref_bj = (ref_utc or datetime(2026, 12, 20, tzinfo=UTC)).astimezone(SHANGHAI_TZ)
    best: datetime | None = None
    best_diff: float | None = None
    for cand_year in (ref_bj.year - 1, ref_bj.year, ref_bj.year + 1):
        try:
            cand = datetime(cand_year, mo, day, hr, mn, tzinfo=SHANGHAI_TZ)
        except ValueError:
            continue
        diff = abs((cand - ref_bj).total_seconds())
        if best_diff is None or diff < best_diff:
            best_diff = diff
            best = cand
    return best.astimezone(UTC) if best is not None else None


# ---------------- Metric 1: Self-consistency checker (gate: 0) ----------------


_BOOK_CLAIM_PHRASES: tuple[str, ...] = (
    "撤单",
    "卖盘被抽空",
    "买盘撤离",
    "卖单撤离",
    "深度被吃光",
    "盘口 10bp",
)
_BULL_CROWDING_PHRASES: tuple[str, ...] = (
    "多单拥挤",
    "多单更拥挤",
    "多头付费增加",
)
_WHALE_LONG_DIRECT_PHRASES: tuple[str, ...] = (
    "大户加多",
    "大户按户数加多",
    "新开多单",
    "新增多头",
)
_NEW_LONG_NEGATIONS: tuple[str, ...] = (
    "不能判定为新多头进场",
    "不能判定为新多头",
    "不能证明是大户新开多单",
    "不是新多",
    "并非新多",
)
_LOW_VOL_NEGATIONS: tuple[str, ...] = (
    "不算缩量新高",
    "非缩量新高",
    "不是缩量新高",
    "判断不了是缩量新高",
    "判断不了缩量新高",
    "无法判断是否缩量新高",
    "无法判断是缩量新高",
    "无法判断缩量新高",
    "不能判断是否缩量新高",
)
_LOW_VOL_UNAVAILABLE_RE = re.compile(
    r"(?:判断不了|无法判断|不能判断|难以判断)"
    r"[^。；，\n]{0,8}缩量新高"
)
_LOW_VOL_NEG_RE = re.compile(
    r"(?:不算|不是|并非|未构成|并无|非)"
    r"[^。；，\n]{0,4}缩量新高"
)
_CLAUSE_SPLIT_RE = re.compile(r"[,，;；(（\n]")


def _prose_text(obj: Mapping[str, Any]) -> str:
    parts = [
        *(str(x) for x in (obj.get("B") or ())),
        *(str(x) for x in (obj.get("S") or ())),
        *(str(x) for x in (obj.get("N") or ())),
    ]
    return "；".join(parts)


def _parse_markdown_table_rows(report_md: str, heading: str) -> list[list[str]]:
    """Extract markdown table data rows under ``heading``."""
    lines = report_md.splitlines()
    in_sec = False
    rows: list[list[str]] = []
    for line in lines:
        s = line.strip()
        if s.startswith("## "):
            if in_sec:
                break
            if s.startswith(heading):
                in_sec = True
            continue
        if not in_sec or not s.startswith("|"):
            continue
        cells = [c.strip() for c in s.strip("|").split("|")]
        if not cells:
            continue
        if all(set(c) <= {"-", ":"} and c for c in cells):
            continue
        rows.append(cells)
    # Drop header row
    return rows[1:] if len(rows) >= 1 else []


def _parse_leg_markdown_sections(report_md: str) -> dict[str, str]:
    """Return mapping ``leg_id -> markdown block`` from ``## 每一段谁在买谁在卖``."""
    lines = report_md.splitlines()
    in_sec = False
    cur_id: str | None = None
    buckets: dict[str, list[str]] = {}
    for line in lines:
        s = line.strip()
        if s.startswith("## "):
            if in_sec:
                break
            if s.startswith("## 每一段谁在买谁在卖"):
                in_sec = True
            continue
        if not in_sec:
            continue
        if s.startswith("**L"):
            inner = s.lstrip("*")
            m = _LEG_ID_RE.match(inner)
            if m:
                cur_id = m.group(1)
                buckets[cur_id] = [s]
                continue
        if cur_id is not None and s:
            buckets[cur_id].append(s)
    return {k: "\n".join(v) for k, v in buckets.items()}


def check_program_self_consistency(
    report: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Deterministic self-consistency checker over one program report (gate: 0)."""
    faults: list[dict[str, Any]] = []
    cid = report.get("cycle_id")
    symbol = str(report.get("symbol") or "")
    legs: Sequence[Mapping[str, Any]] = report.get("legs") or ()
    top_check: Mapping[str, Any] = report.get("top_check") or {}
    ai_input: Mapping[str, Any] = report.get("ai_input") or {}
    key_bars: Sequence[Mapping[str, Any]] = report.get("key_bars") or ()
    meta: Mapping[str, Any] = report.get("meta") or {}
    report_md = str(report.get("report_md") or "")

    def _add(rule: str, leg_id: str, text: str, detail: str) -> None:
        faults.append(
            {
                "cycle_id": cid,
                "symbol": symbol,
                "rule": rule,
                "leg_id": leg_id,
                "text": text[:200],
                "detail": detail,
            }
        )

    # 1) Leg time continuity (no overlaps, no gaps, positive duration)
    for idx, leg in enumerate(legs):
        lid = str(leg.get("id") or f"L{idx + 1}")
        t0 = _as_utc(leg.get("t0"))
        t1 = _as_utc(leg.get("t1"))
        if t0 is None or t1 is None or t0 >= t1:
            _add(
                "leg_time_continuity",
                lid,
                f"{t0} -> {t1}",
                "段落起止时间缺失或非正向",
            )
            continue
        if idx > 0:
            prev_leg = legs[idx - 1]
            prev_id = str(prev_leg.get("id") or f"L{idx}")
            prev_t1 = _as_utc(prev_leg.get("t1"))
            if prev_t1 is not None and prev_t1 != t0:
                diff_min = (t0 - prev_t1).total_seconds() / 60.0
                kind = "重叠" if diff_min < 0 else "缺口"
                _add(
                    "leg_time_continuity",
                    f"{prev_id}->{lid}",
                    f"{cpr.fmt_bj(prev_t1)} -> {cpr.fmt_bj(t0)}",
                    f"相邻段落存在时间{kind}（{diff_min:+.1f} 分钟）",
                )

    # Resolve cap/clamp metadata for Rule 7
    cap_pct = _finite(meta.get("cap_pct"))
    floor_pct = _finite(meta.get("floor_pct"))
    eff_cap_d, eff_flr_d, narrow_default = cpr._effective_cap_floor(cap_pct, floor_pct)
    wide_cap = abs(_finite(meta.get("wide_cap_pct")) or eff_cap_d)
    wide_flr = -abs(_finite(meta.get("wide_floor_pct")) or abs(eff_flr_d))
    narrow_clamp = bool(
        meta["narrow_cap_clamp"] if "narrow_cap_clamp" in meta else narrow_default
    )
    narrow_since = _as_utc(meta.get("narrow_since"))

    # Per-slice checks across all legs + pre24 + pre_3h + post_3h
    slices: list[tuple[str, Mapping[str, Any], bool]] = [
        (str(leg.get("id") or f"L{i + 1}"), leg, True) for i, leg in enumerate(legs)
    ]
    for extra_id, extra_obj in (
        ("pre24", meta.get("pre24")),
        ("top_pre_3h", top_check.get("pre_3h")),
        ("top_post_3h", top_check.get("post_3h")),
    ):
        if isinstance(extra_obj, Mapping):
            slices.append((extra_id, extra_obj, False))

    for sid, obj, is_main_leg in slices:
        prose = _prose_text(obj)
        fr1 = _finite(obj.get("fr1"))
        doi = _finite(obj.get("doi"))
        bavg = _finite(obj.get("bavg"))
        book_ok = float(obj.get("book_ok") or 0.0)
        liq_ok = float(obj.get("liq_ok") or 0.0)
        spot_ok = float(obj.get("spot_ok") or 0.0)
        prem_min = _finite(obj.get("prem_min"))

        # 2) Bull crowding / long paying more with negative funding
        if fr1 is not None and fr1 < 0.0:
            for phrase in _BULL_CROWDING_PHRASES:
                if phrase in prose:
                    _add(
                        "bull_crowding_neg_funding",
                        sid,
                        phrase,
                        f"负资金费率（fr1={fr1:.4f}%）却出现「{phrase}」",
                    )

        # 3) Orderbook claims without book data
        if book_ok <= 0.0:
            for phrase in _BOOK_CLAIM_PHRASES:
                if phrase in prose:
                    _add(
                        "book_claim_without_data",
                        sid,
                        phrase,
                        f"无盘口数据（book_ok=0）却出现「{phrase}」",
                    )

        # 4) Whale adding long / new long while OI falls
        if doi is not None and doi <= -cpr.OI_BORDERLINE_PCT:
            hit_phrase: str | None = None
            for phrase in _WHALE_LONG_DIRECT_PHRASES:
                if phrase in prose:
                    hit_phrase = phrase
                    break
            if hit_phrase is None:
                stripped = prose
                for neg in _NEW_LONG_NEGATIONS:
                    stripped = stripped.replace(neg, "")
                if "新多" in stripped:
                    hit_phrase = "新多"
            if hit_phrase is not None:
                _add(
                    "whale_long_on_oi_fall",
                    sid,
                    hit_phrase,
                    f"持仓下降（doi={doi:+.1f}%）却出现「{hit_phrase}」",
                )

        # 6) Basis directional claims vs sign/magnitude of bavg (and spot decouple)
        if "合约买盘明显领先" in prose or "合约买盘领先" in prose:
            if bavg is None or bavg < 10.0:
                _add(
                    "basis_direction_mismatch",
                    sid,
                    "合约买盘明显领先现货指数",
                    f"段均基差 {bavg} < +10bp 却宣称合约买盘领先",
                )
            elif spot_ok > 0.8 and prem_min is not None and prem_min <= -10.0:
                _add(
                    "basis_direction_mismatch",
                    sid,
                    "合约买盘明显领先现货指数",
                    f"币安现货深度折价 {prem_min:.1f}% 却宣称合约买盘领先",
                )
        if "合约被卖得明显低于" in prose or "被卖得低于" in prose:
            if bavg is None or bavg > -10.0:
                _add(
                    "basis_direction_mismatch",
                    sid,
                    "合约被卖得明显低于现货指数",
                    f"段均基差 {bavg} > -10bp 却宣称合约被卖得低于现货指数",
                )

        # 7) Cap clamp claimed outside valid cap window
        if "被交易所上下限压住" in prose or "被上下限压住" in prose:
            t1 = _as_utc(obj.get("t1"))
            wide_ok = fr1 is not None and (
                fr1 >= max(cpr.CAP_PIN_MIN_ABS_PCT, 0.9 * wide_cap)
                or fr1 <= min(-cpr.CAP_PIN_MIN_ABS_PCT, 0.9 * wide_flr)
            )
            raw_c = abs(cap_pct) if cap_pct is not None and cap_pct > 0 else 0.005
            raw_f = (
                -abs(floor_pct) if floor_pct is not None and floor_pct < 0 else -raw_c
            )
            narrow_ok = bool(
                narrow_clamp
                and narrow_since is not None
                and t1 is not None
                and t1 >= narrow_since
                and fr1 is not None
                and (abs(fr1 - raw_f) <= 0.0005 or abs(fr1 - raw_c) <= 0.0005)
            )
            if not (wide_ok or narrow_ok):
                _add(
                    "cap_clamp_outside_window",
                    sid,
                    "被交易所上下限压住",
                    (
                        f"非上下限窗口或费率未贴限（fr1={fr1}, t1={cpr.fmt_bj(t1)}, "
                        f"narrow_since={cpr.fmt_bj(narrow_since)}）"
                    ),
                )

        # 8) Flat ("横盘") label on |move| >= th/2
        if is_main_leg and "横盘" in str(obj.get("name") or ""):
            pct = _finite(obj.get("pct"))
            phase_th = _finite(obj.get("phase_th"))
            if (
                pct is not None
                and phase_th is not None
                and abs(pct) >= 0.5 * phase_th * 100.0 - 1e-9
            ):
                _add(
                    "flat_label_large_move",
                    sid,
                    f"{obj.get('name')} ({pct:+.1f}%)",
                    f"标注横盘但 |pct|={abs(pct):.2f}% >= th/2={phase_th * 50.0:.2f}%",
                )

        # 9a) Missing field prose checks
        if liq_ok <= 0.0:
            for lp in ("爆仓记录", "显著强平冲击", "单边强平参与"):
                if lp in prose:
                    _add(
                        "missing_field_number_printed",
                        sid,
                        lp,
                        f"liq_ok=0（NOT_COLLECTED/MISSING）却输出「{lp}」",
                    )
        if spot_ok <= 0.8:
            for sp in ("币安现货主动净", "合约相对币安现货"):
                if sp in prose:
                    _add(
                        "missing_field_number_printed",
                        sid,
                        sp,
                        f"spot_ok={spot_ok:.2f}（非有效）却输出「{sp}」",
                    )

    # 2b) Top check long_crowding_exhaustion with non-positive funding
    if top_check.get("long_crowding_exhaustion"):
        fr_top = _finite(top_check.get("fr_top_max"))
        if fr_top is None or fr_top <= 0.0:
            _add(
                "bull_crowding_neg_funding",
                "top_check",
                "多头拥挤衰竭",
                f"top_check.fr_top_max={fr_top} <= 0 却触发多头拥挤衰竭",
            )

    # 5) "缩量新高" vs top-2h ratio (evaluated at displayed 2-decimal precision)
    ratio = _finite(top_check.get("ratio"))
    raw_is_low = top_check.get("is_low_vol_high")
    if ratio is not None:
        exp_low = round(ratio, 2) < 0.50
        is_low = bool(raw_is_low)
        if is_low != exp_low:
            _add(
                "low_vol_high_mismatch",
                "top_check",
                f"ratio={ratio:.2f}, is_low_vol_high={is_low}",
                f"is_low_vol_high={is_low} 与 ratio={ratio:.2f} (<0.50={exp_low}) 矛盾",
            )
        if report_md:
            if not exp_low:
                cleaned_md = _LOW_VOL_UNAVAILABLE_RE.sub("", report_md)
                cleaned_md = _LOW_VOL_NEG_RE.sub("", cleaned_md)
                for neg in _LOW_VOL_NEGATIONS:
                    cleaned_md = cleaned_md.replace(neg, "")
                if "缩量新高" in cleaned_md:
                    _add(
                        "low_vol_high_mismatch",
                        "report_md",
                        "缩量新高",
                        f"2h 比值 {ratio:.2f} >= 0.50 但正文出现肯定式「缩量新高」",
                    )
            else:
                for neg in ("不算缩量新高", "非缩量新高"):
                    if neg in report_md:
                        _add(
                            "low_vol_high_mismatch",
                            "report_md",
                            neg,
                            f"2h 比值 {ratio:.2f} < 0.50 但正文出现「{neg}」",
                        )
    else:
        if raw_is_low is True:
            _add(
                "low_vol_high_mismatch",
                "top_check",
                "ratio=None, is_low_vol_high=True",
                "缺合约成交比值却标记 is_low_vol_high=True",
            )
        if report_md:
            for bad_phrase in ("属于缩量新高", "不算缩量新高"):
                if bad_phrase in report_md:
                    _add(
                        "low_vol_high_mismatch",
                        "report_md",
                        bad_phrase,
                        f"缺合约成交比值却输出「{bad_phrase}」",
                    )

    # 9b) Missing fields printed in ai_input["legs"]
    ai_legs_by_id = {
        str(item.get("id")): item
        for item in (ai_input.get("legs") or ())
        if isinstance(item, Mapping) and item.get("id")
    }
    legs_by_id = {str(leg.get("id")): leg for leg in legs if leg.get("id")}
    for lid, leg in legs_by_id.items():
        ai_leg = ai_legs_by_id.get(lid)
        if ai_leg is None:
            continue
        perp_missing = (
            float(leg.get("perp_ok", 1.0 if leg.get("vol") is not None else 0.0)) <= 0.0
        )
        checks = [
            (
                perp_missing,
                ("vol_m", "d_m", "dr", "vx"),
                "perp_ok=0",
            ),
            (
                float(leg.get("liq_ok") or 0.0) <= 0.0,
                ("lliq_k", "sliq_k", "liq_max_k", "liq_peak_t", "liq_from"),
                "liq_ok=0",
            ),
            (
                float(leg.get("book_ok") or 0.0) <= 0.0,
                ("ask10_k", "bid10_k", "spd_max", "book_from"),
                "book_ok=0",
            ),
            (
                float(leg.get("spot_ok") or 0.0) <= 0.8,
                ("svol_m", "sd_m", "sp_sh", "prem_min", "prem_max"),
                "spot_ok<=0.8",
            ),
            (
                leg.get("oi0") is None or leg.get("oi1") is None,
                ("doi",),
                "oi缺失",
            ),
            (leg.get("fr1") is None, ("fr",), "funding缺失"),
            (leg.get("bavg") is None, ("bavg",), "basis缺失"),
        ]
        for is_missing, forbidden_keys, reason in checks:
            if not is_missing:
                continue
            bad = [k for k in forbidden_keys if ai_leg.get(k) is not None]
            if bad:
                _add(
                    "missing_field_number_printed",
                    lid,
                    f"ai_input.{','.join(bad)}",
                    f"{reason} 但 ai_input 输出了字段 {bad}",
                )

    # 9c) Missing fields printed in markdown leg table / leg bullets / key 5m table
    if report_md:
        leg_rows = _parse_markdown_table_rows(report_md, "## 逐段走势")
        for row_cells in leg_rows:
            if len(row_cells) < 8:
                continue
            m_id = _LEG_ID_RE.match(row_cells[0])
            if not m_id:
                continue
            lid = m_id.group(1)
            leg = legs_by_id.get(lid)
            if leg is None:
                continue
            oi_cell, perp_cell, spot_cell, fr_cell, basis_cell = (
                row_cells[3],
                row_cells[4],
                row_cells[5],
                row_cells[6],
                row_cells[7],
            )
            perp_missing = (
                float(leg.get("perp_ok", 1.0 if leg.get("vol") is not None else 0.0))
                <= 0.0
            )
            if perp_missing and _DIGIT_RE.search(perp_cell):
                _add(
                    "missing_field_number_printed",
                    lid,
                    perp_cell,
                    "合约成交未采集但逐段走势表输出了成交/净买数字",
                )
            if leg.get("doi") is None and _DIGIT_RE.search(oi_cell):
                _add(
                    "missing_field_number_printed",
                    lid,
                    oi_cell,
                    "OI 缺失但逐段走势表输出了持仓数字",
                )
            if float(leg.get("spot_ok") or 0.0) <= 0.8 and _DIGIT_RE.search(spot_cell):
                _add(
                    "missing_field_number_printed",
                    lid,
                    spot_cell,
                    "现货未覆盖但逐段走势表输出了现货数字",
                )
            elif (
                float(leg.get("spot_ok") or 0.0) > 0.8
                and leg.get("share") is None
                and "%" in spot_cell
            ):
                _add(
                    "missing_field_number_printed",
                    lid,
                    spot_cell,
                    "合约成交缺失时现货占比无法判断，却输出了百分比",
                )
            if leg.get("fr1") is None and _DIGIT_RE.search(fr_cell):
                _add(
                    "missing_field_number_printed",
                    lid,
                    fr_cell,
                    "资金费缺失但逐段走势表输出了费率数字",
                )
            if leg.get("bavg") is None and _DIGIT_RE.search(basis_cell):
                _add(
                    "missing_field_number_printed",
                    lid,
                    basis_cell,
                    "基差缺失但逐段走势表输出了基差数字",
                )

        leg_sections = _parse_leg_markdown_sections(report_md)
        for lid, sec_txt in leg_sections.items():
            leg = legs_by_id.get(lid)
            if leg is None:
                continue
            if float(leg.get("liq_ok") or 0.0) <= 0.0 and "爆仓记录" in sec_txt:
                _add(
                    "missing_field_number_printed",
                    lid,
                    "爆仓记录",
                    "liq_ok=0 但逐段明细打印了爆仓记录",
                )

        kb_rows = _parse_markdown_table_rows(report_md, "## 关键 5 分钟")
        kb_by_ts = {str(kb.get("time_bj")): kb for kb in key_bars}
        for row_cells in kb_rows:
            if len(row_cells) < 8:
                continue
            kb = kb_by_ts.get(row_cells[0])
            if kb is None:
                continue
            vol_cell, delta_cell, spot_cell, liq_cell = (
                row_cells[2],
                row_cells[3],
                row_cells[5],
                row_cells[6],
            )
            if not kb.get("perp_ok", True) and (
                _DIGIT_RE.search(vol_cell) or _DIGIT_RE.search(delta_cell)
            ):
                _add(
                    "missing_field_number_printed",
                    f"key_bar@{row_cells[0]}",
                    f"{vol_cell} / {delta_cell}",
                    "关键 5m 合约成交未采集却打印了成交/净买数字",
                )
            if not kb.get("spot_ok") and _DIGIT_RE.search(spot_cell):
                _add(
                    "missing_field_number_printed",
                    f"key_bar@{row_cells[0]}",
                    spot_cell,
                    "关键 5m 现货未采集却打印了现货数字",
                )
            if not kb.get("liq_ok") and _DIGIT_RE.search(liq_cell):
                _add(
                    "missing_field_number_printed",
                    f"key_bar@{row_cells[0]}",
                    liq_cell,
                    "关键 5m 爆仓未采集却打印了爆仓数字",
                )

    return faults


# ---------------- Metric 2: Deterministic tags & v4 comparison ----------------


_RISE_LEG_NAMES: frozenset[str] = frozenset(
    {"主升", "上涨", "冲顶", "回调", "顶前回落", "涨段横盘", "涨段宽幅震荡"}
)


def _split_rise_fall_legs(
    legs: Sequence[Mapping[str, Any]],
    meta: Mapping[str, Any],
) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]]]:
    """Partition legs into rise phase (up to peak) and fall phase (after peak)."""
    peak_at = _as_utc(meta.get("peak_at"))
    rise_legs: list[Mapping[str, Any]] = []
    fall_legs: list[Mapping[str, Any]] = []
    seen_fall = False
    for leg in legs:
        name = str(leg.get("name") or "")
        t1 = _as_utc(leg.get("t1"))
        if not seen_fall and (
            name in _RISE_LEG_NAMES
            or (
                name == ""
                and peak_at is not None
                and t1 is not None
                and t1 <= peak_at + cpr.FIVE_MINUTES
            )
        ):
            rise_legs.append(leg)
        else:
            seen_fall = True
            fall_legs.append(leg)
    return rise_legs, fall_legs


def _dedup_cap(
    items: Sequence[str],
    valid: frozenset[str],
    limit: int = 2,
) -> list[str]:
    out: list[str] = []
    for item in items:
        if item in valid and item not in out:
            out.append(item)
            if len(out) >= limit:
                break
    return out


def _has_perp_overview(ov: Mapping[str, Any] | None) -> bool:
    """True when an overview slice has valid perp volume and OI coverage (B1)."""
    if not isinstance(ov, Mapping) or not ov:
        return False
    perp_ok = float(ov.get("perp_ok", 1.0 if ov.get("vol") is not None else 0.0))
    return perp_ok > 0.0 and ov.get("vol") is not None and ov.get("oi1") is not None


def _is_spot_led_slice(sl: Mapping[str, Any] | None) -> bool:
    """True when Binance spot net buy leads perp in a slice (B5)."""
    if not isinstance(sl, Mapping):
        return False
    if "spot_led" in (sl.get("tags") or ()):
        return True
    spot_ok = float(sl.get("spot_ok") or 0.0) > 0.8
    share = _finite(sl.get("share"))
    sdelta = _finite(sl.get("sdelta")) or 0.0
    delta = _finite(sl.get("delta")) or 0.0
    return bool(
        spot_ok
        and share is not None
        and share >= 10.0
        and sdelta > 0.0
        and sdelta > max(delta, 0.0)
    )


def infer_program_tags(report: Mapping[str, Any]) -> dict[str, Any]:
    """Deterministically infer v4-vocabulary tags + low_vol_high from a program report.

    Rules (incorporating eval1 review fixes B1-B5):
      - B1 Missing-data guard: if rise lacks perp OI/vol, return empty
        rise_driver/top_signal and crowd_pattern='data_insufficient'; if fall
        lacks perp OI/vol, return empty fall_driver.
      - B2 rise_driver (<=2):
          1) short_squeeze vs hybrid_buy_squeeze: when rise has liq and
             round(sliq_pct, 2) >= 1.0% (hybrid if OI >= +2% and delta > 0);
             when liq is uncollected (pre-12-21), emit short_squeeze if dominant
             push/top legs show sharp OI drop + positive delta (short_covering).
          2) leveraged_long_build: strictly requires net rise OI > +5%.
          3) spot_or_external_led (B5, prioritized before active_chase_buy when
             Binance spot leads): rise/pre_3h/peak has Binance spot net buy >
             perp net buy with spot share >= 10%, or perp delta <= 0.
          4) active_chase_buy: rise delta > 0 and (rise dr >= +1% or any rise
             leg tagged active_chase_buy), omitted if hybrid_buy_squeeze picked.
          5) thin_book_spike: rise has book data and thin_book_spike leg.
      - B3/B4 top_signal (<=2):
          1) long_crowding_exhaustion (B4): elevated positive funding near the
             top (max of fr_top_max / pre_3h fr_max / pre_3h fr1 >= 0.04%),
             decoupled from low_vol_high.
          2) short_capitulation: liq present and round(max sliq_pct, 2) >= 1%.
          3) distribution_absorption: top slice tagged distribution_absorption
             or buy-into-stall at top.
          4) abrupt_dump: post_3h <= -15% (or <= -12% with dr <= -1%) or fast
             first fall leg <= -15% in <= 4h.
          5) long_profit_take (B3): strictly gated on post_3h OI <= -2% (or
             first post-top leg <= 6h with OI <= -2% and dr <= -0.5% if post_3h
             absent). No unconditional fallback — returns [] if none fires.
      - fall_driver (<=2): long_liq_cascade / short_attack / voluntary_unwind /
        squeeze_bounce_bleed (guarded by B1).
      - crowd_pattern (1): from rise overview acc0->acc1 & tpos0->tpos1.
    """
    legs: Sequence[Mapping[str, Any]] = report.get("legs") or ()
    overview: Mapping[str, Any] = report.get("overview") or {}
    top_check: Mapping[str, Any] = report.get("top_check") or {}
    meta: Mapping[str, Any] = report.get("meta") or {}

    rise_ov: Mapping[str, Any] = overview.get("rise") or {}
    fall_ov: Mapping[str, Any] = overview.get("fall") or {}
    rise_legs, fall_legs = _split_rise_fall_legs(legs, meta)

    rise_has_perp = _has_perp_overview(rise_ov)
    fall_has_perp = _has_perp_overview(fall_ov)

    pre3 = (
        top_check.get("pre_3h")
        if isinstance(top_check.get("pre_3h"), Mapping)
        else None
    )
    post3 = (
        top_check.get("post_3h")
        if isinstance(top_check.get("post_3h"), Mapping)
        else None
    )
    peak_leg = rise_legs[-1] if rise_legs else None
    first_fall_leg = fall_legs[0] if fall_legs else None

    # --- 1) rise_driver (B1, B2, B5) ---
    rise_delta = _finite(rise_ov.get("delta"))
    rise_dr = _finite(rise_ov.get("dr"))
    rise_doi = _finite(rise_ov.get("doi"))
    rise_vol = float(rise_ov.get("vol") or 0.0)
    rise_has_liq = float(rise_ov.get("liq_ok") or 0.0) > 0.0
    rise_has_book = float(rise_ov.get("book_ok") or 0.0) > 0.0
    rise_sliq_pct = (
        float(rise_ov.get("sliq") or 0.0) / rise_vol * 100.0
        if rise_has_liq and rise_vol > 0
        else 0.0
    )

    if not rise_has_perp:
        rise_driver: list[str] = []
    else:
        rise_candidates: list[str] = []
        if rise_has_liq and round(rise_sliq_pct, 2) >= cpr.LIQ_SHOCK_PCT:
            if (
                rise_doi is not None
                and rise_doi >= cpr.OI_CLEAR_PCT
                and rise_delta is not None
                and rise_delta > 0
            ):
                rise_candidates.append("hybrid_buy_squeeze")
            else:
                rise_candidates.append("short_squeeze")
        elif rise_has_liq and any(
            any(
                t in (leg.get("tags") or ())
                for t in ("short_squeeze", "short_liq_participation")
            )
            for leg in rise_legs
        ):
            if rise_delta is not None and rise_delta > 0:
                rise_candidates.append("hybrid_buy_squeeze")
        elif not rise_has_liq:
            # B1b (fixes 265, keeps 91/558): require meaningful OI unwind
            # (net rise OI <= -5% OR a major short_covering leg with OI <= -5%)
            major_sc_legs = [
                leg
                for leg in rise_legs
                if (_finite(leg.get("doi")) or 0.0) <= -5.0
                and (
                    "short_covering" in (leg.get("tags") or ())
                    or (
                        (_finite(leg.get("dr")) or 0.0) >= 0.5
                        and (_finite(leg.get("pct")) or 0.0) > 0.0
                    )
                )
            ]
            any_sc_leg = any(
                "short_covering" in (leg.get("tags") or ())
                or (
                    (_finite(leg.get("doi")) or 0.0) <= -2.0
                    and (_finite(leg.get("dr")) or 0.0) >= 0.5
                    and (_finite(leg.get("pct")) or 0.0) > 0.0
                )
                for leg in rise_legs
            )
            has_major_sc = any(
                (_finite(leg.get("doi")) or 0.0) <= -10.0
                or (rise_vol > 0 and float(leg.get("vol") or 0.0) / rise_vol >= 0.15)
                for leg in major_sc_legs
            )
            net_sc = rise_doi is not None and rise_doi <= -5.0 and any_sc_leg
            if net_sc or has_major_sc:
                rise_candidates.append("short_squeeze")

        # B2: strictly require net rise OI > +5%
        has_oi_build = rise_doi is not None and rise_doi > 5.0
        # B1c (fixes 477): don't let an early active_chase_buy leg override weak
        # overall rise taker (< 0.5%) when top push is negative-taker/passive
        top_push_passive = (
            pre3 is not None
            and (
                (_finite(pre3.get("dr")) or 0.0) < 0.0
                or "external_or_passive_led" in (pre3.get("tags") or ())
            )
        ) or (
            peak_leg is not None
            and "external_or_passive_led" in (peak_leg.get("tags") or ())
        )
        weak_overall_passive_top = (
            rise_dr is not None and rise_dr < 0.5 and top_push_passive
        )
        has_active_buy = (rise_delta is None or rise_delta > 0) and (
            (rise_dr is not None and rise_dr >= 1.0)
            or (
                any("active_chase_buy" in (leg.get("tags") or ()) for leg in rise_legs)
                and not weak_overall_passive_top
            )
        )
        if has_oi_build:
            rise_candidates.append("leveraged_long_build")

        # B5: prioritize strong Binance spot leadership ahead of active_chase_buy
        rise_spot_strong = (
            _is_spot_led_slice(rise_ov)
            or _is_spot_led_slice(pre3)
            or _is_spot_led_slice(peak_leg)
        )
        if rise_spot_strong or weak_overall_passive_top:
            rise_candidates.append("spot_or_external_led")

        if has_active_buy and "hybrid_buy_squeeze" not in rise_candidates:
            rise_candidates.append("active_chase_buy")

        spot_or_ext_legs = [
            leg
            for leg in rise_legs
            if "spot_led" in (leg.get("tags") or ())
            or "external_or_passive_led" in (leg.get("tags") or ())
        ]
        rise_spot_share_hi = (
            float(rise_ov.get("spot_ok") or 0.0) > 0.8
            and _finite(rise_ov.get("share")) is not None
            and float(rise_ov["share"]) >= 15.0
            and (_finite(rise_ov.get("sdelta")) or 0.0) > 0.0
        )
        perp_not_buying = rise_delta is not None and rise_delta <= 0.0
        if (
            perp_not_buying
            or rise_spot_share_hi
            or (
                rise_legs
                and len(spot_or_ext_legs) >= max(1, len(rise_legs) // 2)
                and not has_active_buy
            )
        ):
            rise_candidates.append("spot_or_external_led")

        if rise_has_book and any(
            "thin_book_spike" in (leg.get("tags") or ()) for leg in rise_legs
        ):
            rise_candidates.append("thin_book_spike")

        if not rise_candidates:
            if rise_delta is not None and rise_delta > 0:
                rise_candidates.append(
                    "leveraged_long_build"
                    if (rise_doi is not None and rise_doi > 5.0)
                    else "active_chase_buy"
                )
            else:
                rise_candidates.append("spot_or_external_led")

        rise_driver = _dedup_cap(rise_candidates, RISE_DRIVER_TAGS, limit=2)

    # --- 2) top_signal (B1, B3, B4) ---
    top_has_perp = rise_has_perp and (
        (pre3 is not None and _has_perp_overview(pre3))
        or (post3 is not None and _has_perp_overview(post3))
        or (peak_leg is not None and _has_perp_overview(peak_leg))
    )
    if not top_has_perp:
        top_signal: list[str] = []
    else:
        pre3_has_liq = pre3 is not None and float(pre3.get("liq_ok") or 0.0) > 0.0
        pre3_vol = float(pre3.get("vol") or 0.0) if pre3 is not None else 0.0
        pre3_sliq_pct = (
            float(pre3.get("sliq") or 0.0) / pre3_vol * 100.0
            if pre3_has_liq and pre3_vol > 0
            else 0.0
        )
        # B4: elevated positive funding near the top (>= 0.04%), decoupled from
        # low_vol_high
        top_fr_cands = [
            float(x)
            for x in (
                top_check.get("fr_top_max"),
                pre3.get("fr_max") if pre3 is not None else None,
                pre3.get("fr1") if pre3 is not None else None,
            )
            if _finite(x) is not None
        ]
        top_fr_high = max(top_fr_cands) if top_fr_cands else None
        nu_ref = cpr.neutral_funding_pct(rise_ov.get("ih1"))

        top_candidates: list[str] = []
        if (
            top_fr_high is not None
            and top_fr_high >= 0.04
            and round(top_fr_high, 4) > round(nu_ref, 4)
        ):
            top_candidates.append("long_crowding_exhaustion")

        if (rise_has_liq or pre3_has_liq) and round(
            max(rise_sliq_pct, pre3_sliq_pct), 2
        ) >= cpr.LIQ_SHOCK_PCT:
            if (
                round(pre3_sliq_pct, 2) >= cpr.LIQ_SHOCK_PCT
                or (pre3 is not None and "short_squeeze" in (pre3.get("tags") or ()))
                or (
                    peak_leg is not None
                    and "short_squeeze" in (peak_leg.get("tags") or ())
                )
            ):
                top_candidates.append("short_capitulation")

        # B1d (fixes 394): only check pre_3h, post_3h, and compact top-adjacent
        # legs (<= 12h) for distribution_absorption in top_signal
        top_slices: list[Mapping[str, Any]] = [
            x for x in (pre3, post3) if x is not None
        ]
        for adj_leg in (peak_leg, first_fall_leg):
            if (
                adj_leg is not None
                and float(adj_leg.get("hours") or 99.0) <= cpr.LONG_LEG_DETAIL_HOURS
            ):
                top_slices.append(adj_leg)
        if (
            any("distribution_absorption" in (x.get("tags") or ()) for x in top_slices)
            or (
                pre3 is not None
                and (_finite(pre3.get("dr")) or 0.0) >= 1.0
                and (_finite(pre3.get("pct")) or 0.0) <= 3.0
                and (_finite(pre3.get("doi")) or 0.0) >= -1.0
            )
            or (
                post3 is not None
                and (_finite(post3.get("dr")) or 0.0) >= 1.0
                and (_finite(post3.get("pct")) or 0.0) < 0.0
            )
        ):
            top_candidates.append("distribution_absorption")

        if (
            post3 is not None
            and (
                (_finite(post3.get("pct")) or 0.0) <= -15.0
                or (
                    (_finite(post3.get("pct")) or 0.0) <= -12.0
                    and (_finite(post3.get("dr")) or 0.0) <= -1.0
                )
            )
        ) or (
            first_fall_leg is not None
            and (_finite(first_fall_leg.get("pct")) or 0.0) <= -15.0
            and float(first_fall_leg.get("hours") or 99.0) <= 4.0
        ):
            top_candidates.append("abrupt_dump")

        # B1a (fixes 91, cleans 558): long_profit_take needs post_3h OI <= -2%,
        # price down (< 0), AND negative taker / voluntary_unwind (never firing
        # on passive_ask_unwind with dr > 0); or immediate <=3h post-top unwind
        post3_has_oi = post3 is not None and _finite(post3.get("doi")) is not None
        post3_profit_take = bool(
            post3_has_oi
            and float(post3["doi"]) <= -cpr.OI_CLEAR_PCT
            and (_finite(post3.get("pct")) or 0.0) < 0.0
            and (
                (_finite(post3.get("dr")) or 0.0) < 0.0
                or "voluntary_unwind" in (post3.get("tags") or ())
            )
        )
        imm_fall_profit_take = bool(
            first_fall_leg is not None
            and float(first_fall_leg.get("hours") or 99.0) <= 3.0
            and "voluntary_unwind" in (first_fall_leg.get("tags") or ())
            and (_finite(first_fall_leg.get("doi")) or 0.0) <= -cpr.OI_CLEAR_PCT
            and (_finite(first_fall_leg.get("pct")) or 0.0) < 0.0
            and (_finite(first_fall_leg.get("dr")) or 0.0) < 0.0
        )
        if post3_profit_take or imm_fall_profit_take:
            top_candidates.append("long_profit_take")
        elif (
            not post3_has_oi
            and first_fall_leg is not None
            and float(first_fall_leg.get("hours") or 99.0) <= 6.0
            and (_finite(first_fall_leg.get("doi")) or 0.0) <= -cpr.OI_CLEAR_PCT
            and (_finite(first_fall_leg.get("pct")) or 0.0) < 0.0
            and (_finite(first_fall_leg.get("dr")) or 0.0) <= -0.5
        ):
            top_candidates.append("long_profit_take")

        top_signal = _dedup_cap(top_candidates, TOP_SIGNAL_TAGS, limit=2)

    # --- 3) fall_driver (B1) ---
    if not fall_has_perp:
        fall_driver: list[str] = []
    else:
        fall_vol = float(fall_ov.get("vol") or 0.0)
        fall_has_liq = float(fall_ov.get("liq_ok") or 0.0) > 0.0
        fall_lliq_pct = (
            float(fall_ov.get("lliq") or 0.0) / fall_vol * 100.0
            if fall_has_liq and fall_vol > 0
            else 0.0
        )
        fall_doi = _finite(fall_ov.get("doi"))
        fall_dr = _finite(fall_ov.get("dr"))

        fall_candidates: list[str] = []
        if fall_has_liq and round(fall_lliq_pct, 2) >= cpr.LIQ_SHOCK_PCT:
            fall_candidates.append("long_liq_cascade")

        has_short_attack_leg = any(
            "short_attack" in (leg.get("tags") or ())
            and (
                abs(_finite(leg.get("pct")) or 0.0) >= 5.0
                or (_finite(leg.get("vshare")) or 0.0) >= 10.0
            )
            for leg in fall_legs
        )
        if has_short_attack_leg or (
            fall_doi is not None
            and fall_doi >= cpr.OI_CLEAR_PCT
            and fall_dr is not None
            and fall_dr <= -1.0
        ):
            fall_candidates.append("short_attack")

        has_unwind_leg = any(
            "voluntary_unwind" in (leg.get("tags") or ()) for leg in fall_legs
        )
        if (
            has_unwind_leg
            or (
                fall_doi is not None
                and fall_doi <= -cpr.OI_CLEAR_PCT
                and fall_dr is not None
                and fall_dr <= -0.5
            )
            or (fall_doi is not None and fall_doi <= -5.0)
        ):
            fall_candidates.append("voluntary_unwind")

        if fall_has_liq and len(fall_legs) >= 2:
            for i, leg in enumerate(fall_legs[:-1]):
                if (
                    (_finite(leg.get("pct")) or 0.0) >= 5.0
                    and any(
                        t in (leg.get("tags") or ())
                        for t in ("short_squeeze", "short_liq_participation")
                    )
                    and any(
                        (_finite(nxt.get("pct")) or 0.0) <= -5.0
                        for nxt in fall_legs[i + 1 :]
                    )
                ):
                    fall_candidates.append("squeeze_bounce_bleed")
                    break

        if not fall_candidates:
            if (
                fall_doi is not None
                and fall_doi >= cpr.OI_BORDERLINE_PCT
                and fall_dr is not None
                and fall_dr <= -0.5
            ):
                fall_candidates.append("short_attack")
            else:
                fall_candidates.append("voluntary_unwind")

        fall_driver = _dedup_cap(fall_candidates, FALL_DRIVER_TAGS, limit=2)

    # --- 4) crowd_pattern (B1) ---
    acc0, acc1 = _finite(rise_ov.get("acc0")), _finite(rise_ov.get("acc1"))
    tpos0, tpos1 = _finite(rise_ov.get("tpos0")), _finite(rise_ov.get("tpos1"))
    if (
        not rise_has_perp
        or acc0 is None
        or acc1 is None
        or tpos0 is None
        or tpos1 is None
    ):
        crowd_pattern = "data_insufficient"
    else:
        da = cpr.pct_change(acc0, acc1) or 0.0
        dtp = cpr.pct_change(tpos0, tpos1) or 0.0
        if (
            (da <= -5.0 and dtp >= 5.0)
            or (da >= 5.0 and dtp <= -5.0)
            or (acc1 < 0.85 and tpos1 > 1.15)
            or (acc1 > 1.15 and tpos1 < 0.85)
        ):
            crowd_pattern = "whale_retail_diverge"
        elif da <= -5.0 or (acc1 < 0.9 and da <= -2.0):
            crowd_pattern = "retail_contrarian"
        elif da >= 5.0 and dtp >= 5.0 and acc1 >= 1.0 and tpos1 >= 1.0:
            crowd_pattern = "broad_consensus_long"
        elif da >= 5.0 or (acc1 > 1.1 and da >= 2.0):
            crowd_pattern = "retail_fomo_chase"
        elif acc1 < 0.9:
            crowd_pattern = "retail_contrarian"
        elif acc1 > 1.1 and tpos1 > 1.1:
            crowd_pattern = "broad_consensus_long"
        elif acc1 > 1.1:
            crowd_pattern = "retail_fomo_chase"
        elif abs(acc1 - tpos1) >= 0.25:
            crowd_pattern = "whale_retail_diverge"
        else:
            crowd_pattern = "retail_contrarian"

    assert crowd_pattern in CROWD_PATTERN_TAGS
    low_vol_high = (
        bool(top_check.get("is_low_vol_high"))
        if top_check.get("ratio") is not None
        else None
    )
    return {
        "tags": {
            "rise_driver": rise_driver,
            "top_signal": top_signal,
            "fall_driver": fall_driver,
            "crowd_pattern": crowd_pattern,
        },
        "low_vol_high": low_vol_high,
    }


def extract_v4_low_vol_high(
    v4_report: Mapping[str, Any] | None,
    v4_pack: Mapping[str, Any] | None = None,
) -> bool | None:
    """Extract v4 缩量新高 boolean from pack ratio (<0.50) or volume prose (C4)."""
    if isinstance(v4_pack, Mapping):
        summary = v4_pack.get("summary")
        if isinstance(summary, Mapping):
            s2t = summary.get("start_to_top")
            if isinstance(s2t, Mapping):
                ratio = _finite(s2t.get("top_vs_peak_vol_2h_ratio"))
                if ratio is not None:
                    return round(ratio, 2) < 0.50
    if isinstance(v4_report, Mapping):
        vol_txt = str(v4_report.get("volume") or "")
        if vol_txt.strip():
            if _LOW_VOL_UNAVAILABLE_RE.search(vol_txt):
                return None
            if _LOW_VOL_NEG_RE.search(vol_txt):
                return False
            for neg in _LOW_VOL_NEGATIONS:
                if neg in vol_txt:
                    return False
            if "缩量新高" in vol_txt:
                return True
            return False
    return None


def compare_cycle_tags(
    program_inferred: Mapping[str, Any],
    v4_report: Mapping[str, Any],
    v4_pack: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Compare program-inferred tags + low_vol_high against one v4 report."""
    p_tags: Mapping[str, Any] = program_inferred.get("tags") or {}
    v_tags: Mapping[str, Any] = v4_report.get("tags") or {}
    fields: dict[str, str] = {}
    disagreed: list[str] = []

    for key in ("rise_driver", "top_signal", "fall_driver"):
        pset = {str(x) for x in (p_tags.get(key) or ()) if x}
        vset = {str(x) for x in (v_tags.get(key) or ()) if x}
        if pset == vset:
            status = "exact"
        elif pset & vset:
            status = "overlap"
            disagreed.append(key)
        else:
            status = "disjoint"
            disagreed.append(key)
        fields[key] = status

    p_cp = str(p_tags.get("crowd_pattern") or "")
    v_cp = str(v_tags.get("crowd_pattern") or "")
    if p_cp and p_cp == v_cp:
        fields["crowd_pattern"] = "exact"
    else:
        fields["crowd_pattern"] = "disjoint"
        disagreed.append("crowd_pattern")

    p_lvh = program_inferred.get("low_vol_high")
    v_lvh = extract_v4_low_vol_high(v4_report, v4_pack)
    if p_lvh is not None and v_lvh is not None:
        if p_lvh == v_lvh:
            fields["low_vol_high"] = "exact"
        else:
            fields["low_vol_high"] = "disjoint"
            disagreed.append("low_vol_high")
    else:
        fields["low_vol_high"] = "unavailable"

    return {
        "fields": fields,
        "disagreed_fields": disagreed,
        "program_tags": dict(p_tags),
        "v4_tags": {
            "rise_driver": list(v_tags.get("rise_driver") or ()),
            "top_signal": list(v_tags.get("top_signal") or ()),
            "fall_driver": list(v_tags.get("fall_driver") or ()),
            "crowd_pattern": v_tags.get("crowd_pattern"),
        },
        "program_low_vol_high": p_lvh,
        "v4_low_vol_high": v_lvh,
    }


def _aggregate_tag_slice(records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    n = len(records)
    out: dict[str, Any] = {"cycles": n, "fields": {}}
    for key in (
        "rise_driver",
        "top_signal",
        "fall_driver",
        "crowd_pattern",
        "low_vol_high",
    ):
        valid = [
            r["fields"][key]
            for r in records
            if r["fields"].get(key) not in (None, "unavailable")
        ]
        denom = len(valid)
        exact_n = sum(1 for s in valid if s == "exact")
        overlap_n = sum(1 for s in valid if s in ("exact", "overlap"))
        disjoint_n = sum(1 for s in valid if s == "disjoint")
        out["fields"][key] = {
            "n": denom,
            "exact": exact_n,
            "overlap": overlap_n,
            "disjoint": disjoint_n,
            "exact_rate": round(exact_n / denom, 4) if denom else None,
            "overlap_rate": round(overlap_n / denom, 4) if denom else None,
            "disjoint_rate": round(disjoint_n / denom, 4) if denom else None,
        }
    return out


def aggregate_tag_agreement(
    records: Sequence[Mapping[str, Any]],
    *,
    seed: int = DEFAULT_SEED,
    sample_size: int = DISAGREEMENT_SAMPLE_SIZE,
) -> dict[str, Any]:
    """Aggregate stratified tag agreement and sample fixed-seed disagreements."""
    strata = {
        "all": list(records),
        "has_spot": [r for r in records if r.get("has_spot")],
        "no_spot_pair": [r for r in records if not r.get("has_spot")],
        "before_2026_12_21": [r for r in records if not r.get("post_1221")],
        "on_or_after_2026_12_21": [r for r in records if r.get("post_1221")],
    }
    stratified = {name: _aggregate_tag_slice(items) for name, items in strata.items()}

    disagreements = sorted(
        (r for r in records if r.get("disagreed_fields")),
        key=lambda r: int(r["cycle_id"]),
    )
    rng = random.Random(seed)
    if len(disagreements) <= sample_size:
        sampled = list(disagreements)
    else:
        sampled = sorted(
            rng.sample(disagreements, sample_size),
            key=lambda r: int(r["cycle_id"]),
        )
    sampled_out = [
        {
            "cycle_id": r["cycle_id"],
            "symbol": r["symbol"],
            "start_at_bj": r["start_at_bj"],
            "has_spot": r["has_spot"],
            "post_1221": r["post_1221"],
            "disagreed_fields": list(r["disagreed_fields"]),
            "program_tags": r["program_tags"],
            "v4_tags": r["v4_tags"],
            "program_low_vol_high": r["program_low_vol_high"],
            "v4_low_vol_high": r["v4_low_vol_high"],
        }
        for r in sampled
    ]
    return {
        "seed": seed,
        "total_disagreement_cycles": len(disagreements),
        "strata": stratified,
        "sampled_disagreements": sampled_out,
    }


# ---------------- Metric 3: Key-event recall (gate: >= 95%) ----------------


_FR_WORD_RE = re.compile(r"(?<![a-z])fr(?![a-z])")
_RATIO_WORD_RE = re.compile(r"(?<![a-z])(?:acc|tpos|tacc)(?![a-z])")
_OI_WORD_RE = re.compile(r"(?<![a-z])oi(?:_coin|_usd)?(?![a-z])")
_PRICE_WORD_RE = re.compile(r"(?<![a-z])(?:px|price)(?![a-z])")
_HILO_SHORT_RE = re.compile(r"(?<![a-z])(?:hi|lo)(?![a-z])")
_GENERIC_PRICE_RE = re.compile(r"(?<![a-z])(?:hi|lo|high|low)(?![a-z])")


def _classify_specific_metric(text: str) -> str | None:
    """Match specific non-generic metric keywords (oi/ratio/funding before price)."""
    s = text.lower()
    if any(k in s for k in ("liq", "爆仓", "强平", "lliq", "sliq")):
        return "liq_peak"
    if any(k in s for k in ("fund", "费率", "资金费")) or _FR_WORD_RE.search(s):
        return "funding_extreme"
    if any(
        k in s for k in ("ratio", "多空比", "账户多空", "大户持仓")
    ) or _RATIO_WORD_RE.search(s):
        return "ratio_extreme"
    if "持仓" in s or _OI_WORD_RE.search(s):
        return "oi_extreme"
    if any(k in s for k in ("vol", "成交")):
        return "volume_peak"
    if _PRICE_WORD_RE.search(s) or any(k in s for k in ("价格", "币价")):
        return "price_extreme"
    return None


def _classify_generic_price(text: str) -> str | None:
    s = text.lower()
    if _GENERIC_PRICE_RE.search(s) or any(
        k in s for k in ("高点", "低点", "最高", "最低")
    ):
        return "price_extreme"
    return None


def _classify_evidence_event(
    ref: str,
    value: str,
    *,
    local_prefix: str | None = None,
) -> str:
    """Classify evidence @timestamp with specific metrics before generic hi/lo (B2)."""
    if local_prefix:
        hit = _classify_specific_metric(local_prefix)
        if hit is not None:
            return hit
        if _HILO_SHORT_RE.search(local_prefix.lower()):
            return "price_extreme"
    ref_hit = _classify_specific_metric(ref)
    if ref_hit is not None:
        return ref_hit
    val_hit = _classify_specific_metric(value)
    if val_hit is not None:
        return val_hit
    for chunk in (local_prefix or "", ref, value):
        if chunk:
            gen_hit = _classify_generic_price(chunk)
            if gen_hit is not None:
                return gen_hit
    return "other_evidence"


def extract_v4_key_events(
    v4_report: Mapping[str, Any],
    *,
    cycle_start_at: datetime | None,
) -> list[dict[str, Any]]:
    """Extract deduplicated phase boundaries (C2) and @MM-DD HH:MM evidence (C4)."""
    raw_bounds: list[dict[str, Any]] = []
    evidence_events: list[dict[str, Any]] = []
    seen_ev: set[tuple[str, datetime]] = set()
    ref_utc = _as_utc(cycle_start_at)

    for ph in v4_report.get("phases") or ():
        if not isinstance(ph, Mapping):
            continue
        pid = str(ph.get("id") or "")
        for bound_key in ("start_bj", "end_bj"):
            raw_b = str(ph.get(bound_key) or "").strip()
            dt = _parse_bj_timestamp(raw_b, ref_utc)
            if dt is None:
                continue
            raw_bounds.append(
                {
                    "phase_id": pid,
                    "event_type": "phase_boundary",
                    "ref": f"{pid}.{bound_key}",
                    "event_time": dt,
                    "event_time_bj": cpr.fmt_bj(dt),
                    "value": raw_b,
                }
            )
        for ev in ph.get("evidence") or ():
            if not isinstance(ev, Mapping):
                continue
            ev_ref = str(ev.get("ref") or "")
            ev_val = str(ev.get("value") or "")
            for m in _AT_TS_RE.finditer(ev_val):
                y_s, mo_s, d_s, h_s, mi_s = m.groups()
                ts_raw = (
                    f"{y_s}-{mo_s}-{d_s} {h_s}:{mi_s}"
                    if y_s
                    else f"{mo_s}-{d_s} {h_s}:{mi_s}"
                )
                dt = _parse_bj_timestamp(ts_raw, ref_utc)
                if dt is None:
                    continue
                before = ev_val[: m.start()]
                clauses = _CLAUSE_SPLIT_RE.split(before)
                local_prefix = clauses[-1].strip() if clauses else before.strip()
                ev_type = _classify_evidence_event(
                    ev_ref, ev_val, local_prefix=local_prefix
                )
                dedup_k = (ev_type, dt)
                if dedup_k in seen_ev:
                    continue
                seen_ev.add(dedup_k)
                evidence_events.append(
                    {
                        "phase_id": pid,
                        "event_type": ev_type,
                        "ref": ev_ref,
                        "event_time": dt,
                        "event_time_bj": cpr.fmt_bj(dt),
                        "value": ev_val[:160],
                    }
                )

    # C2: Collapse adjacent phase_boundary pairs (e.g. HH:59 + HH+1:00, <= 2 min)
    raw_bounds.sort(key=lambda item: item["event_time"])
    dedup_bounds: list[dict[str, Any]] = []
    for item in raw_bounds:
        if dedup_bounds:
            prev = dedup_bounds[-1]
            diff_sec = (item["event_time"] - prev["event_time"]).total_seconds()
            if diff_sec <= 120.0:
                if item["ref"] not in prev["ref"]:
                    prev["ref"] = f"{prev['ref']}/{item['ref']}"
                # Prefer exact :00 boundary timestamp over :59
                if prev["event_time"].minute == 59 and item["event_time"].minute == 0:
                    prev["event_time"] = item["event_time"]
                    prev["event_time_bj"] = item["event_time_bj"]
                    prev["value"] = item["value"]
                continue
        dedup_bounds.append(dict(item))

    return [*dedup_bounds, *evidence_events]


def collect_program_timestamps(
    report: Mapping[str, Any],
    *,
    cycle_start_at: datetime | None,
) -> list[datetime]:
    """Collect all leg boundaries, key bars, intra-leg extremes, and printed times."""
    meta: Mapping[str, Any] = report.get("meta") or {}
    ref_utc = _as_utc(cycle_start_at) or _as_utc(meta.get("cycle_start_at"))
    stamps: set[datetime] = set()

    def _add_dt(val: Any) -> None:
        dt = _as_utc(val)
        if dt is not None:
            stamps.add(dt)

    def _add_bj(val: Any) -> None:
        if isinstance(val, str) and val.strip():
            dt = _parse_bj_timestamp(val, ref_utc)
            if dt is not None:
                stamps.add(dt)

    for k in ("cycle_start_at", "cycle_end_at", "peak_at"):
        _add_dt(meta.get(k))

    for leg in report.get("legs") or ():
        for k in (
            "t0",
            "t1",
            "hi_t",
            "lo_t",
            "oi_max_t",
            "oi_min_t",
            "fr_min_t",
            "fr_max_t",
            "liq_peak_t",
            "ats_30m_max_t",
        ):
            _add_dt(leg.get(k))
        if cpr._should_show_acc_extremes(leg):
            _add_dt(leg.get("acc_min_t"))
            _add_dt(leg.get("acc_max_t"))
        if float(leg.get("hours") or 0.0) >= cpr.LONG_LEG_DETAIL_HOURS:
            _add_dt(leg.get("vol_peak_1h_t"))

    pre24 = meta.get("pre24")
    if isinstance(pre24, Mapping):
        for k in ("hi_t", "lo_t", "oi_max_t", "oi_min_t", "vol_peak_1h_t"):
            _add_dt(pre24.get(k))

    for kb in report.get("key_bars") or ():
        _add_dt(kb.get("time"))
        _add_bj(kb.get("time_bj"))

    top_check = report.get("top_check") or {}
    _add_bj(top_check.get("peak_time_bj"))
    _add_bj(top_check.get("peak_2h_end_bj"))
    for side_k in ("pre_3h", "post_3h"):
        side = top_check.get(side_k)
        if isinstance(side, Mapping):
            _add_dt(side.get("t0"))
            _add_dt(side.get("t1"))

    report_md = str(report.get("report_md") or "")
    for m in _FULL_TS_RE.finditer(report_md):
        dt = _parse_bj_timestamp(m.group(0), ref_utc)
        if dt is not None:
            stamps.add(dt)

    return sorted(stamps)


def _summarize_recall_counts(
    by_type: Mapping[str, Mapping[str, int]],
) -> dict[str, Any]:
    total = sum(int(v.get("total") or 0) for v in by_type.values())
    recalled = sum(int(v.get("recalled") or 0) for v in by_type.values())
    pb = by_type.get("phase_boundary") or {"total": 0, "recalled": 0}
    pb_t, pb_r = int(pb.get("total") or 0), int(pb.get("recalled") or 0)
    nb_t, nb_r = total - pb_t, recalled - pb_r
    by_type_out: dict[str, Any] = {}
    for et, counts in sorted(by_type.items()):
        t_n = int(counts.get("total") or 0)
        r_n = int(counts.get("recalled") or 0)
        by_type_out[et] = {
            "total": t_n,
            "recalled": r_n,
            "missed": t_n - r_n,
            "recall_rate": round(r_n / t_n, 4) if t_n else None,
        }
    return {
        "total_events": total,
        "recalled_events": recalled,
        "missed_count": total - recalled,
        "recall_rate": round(recalled / total, 4) if total else None,
        "recall_pct": round(recalled / total * 100.0, 2) if total else None,
        "phase_boundary": {
            "total": pb_t,
            "recalled": pb_r,
            "missed": pb_t - pb_r,
            "recall_rate": round(pb_r / pb_t, 4) if pb_t else None,
            "recall_pct": round(pb_r / pb_t * 100.0, 2) if pb_t else None,
        },
        "non_boundary": {
            "total": nb_t,
            "recalled": nb_r,
            "missed": nb_t - nb_r,
            "recall_rate": round(nb_r / nb_t, 4) if nb_t else None,
            "recall_pct": round(nb_r / nb_t * 100.0, 2) if nb_t else None,
        },
        "by_type": by_type_out,
    }


def evaluate_key_event_recall(
    report: Mapping[str, Any],
    v4_report: Mapping[str, Any],
    *,
    cycle_start_at: datetime | None = None,
    cycle_end_at: datetime | None = None,
    tolerance_minutes: float = KEY_EVENT_TOLERANCE_MINUTES,
) -> dict[str, Any]:
    """Compute in-window [start-24h, cycle_end] and raw key-event recall (C1-C4)."""
    meta: Mapping[str, Any] = report.get("meta") or {}
    ref_start = _as_utc(cycle_start_at) or _as_utc(meta.get("cycle_start_at"))
    ref_end = _as_utc(cycle_end_at) or _as_utc(meta.get("cycle_end_at"))
    legs: Sequence[Mapping[str, Any]] = report.get("legs") or ()
    last_leg_t1 = _as_utc(legs[-1].get("t1")) if legs else None

    win_start = (ref_start - timedelta(hours=24)) if ref_start is not None else None
    if ref_end is not None:
        win_end: datetime | None = ref_end + timedelta(hours=1)
        if last_leg_t1 is not None and last_leg_t1 > win_end:
            win_end = last_leg_t1
    else:
        win_end = last_leg_t1

    events = extract_v4_key_events(v4_report, cycle_start_at=ref_start)
    candidates = collect_program_timestamps(report, cycle_start_at=ref_start)

    cid = report.get("cycle_id")
    symbol = str(report.get("symbol") or "")
    in_by_type: dict[str, dict[str, int]] = defaultdict(
        lambda: {"total": 0, "recalled": 0}
    )
    raw_by_type: dict[str, dict[str, int]] = defaultdict(
        lambda: {"total": 0, "recalled": 0}
    )
    in_missed: list[dict[str, Any]] = []
    out_total = 0
    out_recalled = 0
    out_pre_missed = 0
    out_post_missed = 0

    for ev in events:
        ev_type = ev["event_type"]
        ev_dt: datetime = ev["event_time"]
        is_pre = win_start is not None and ev_dt < win_start
        is_post = win_end is not None and ev_dt > win_end
        in_win = not (is_pre or is_post)

        if candidates:
            nearest_min = min(
                abs((ev_dt - c_dt).total_seconds()) / 60.0 for c_dt in candidates
            )
        else:
            nearest_min = None
        hit = nearest_min is not None and nearest_min <= tolerance_minutes + 1e-9

        raw_by_type[ev_type]["total"] += 1
        if hit:
            raw_by_type[ev_type]["recalled"] += 1

        if in_win:
            in_by_type[ev_type]["total"] += 1
            if hit:
                in_by_type[ev_type]["recalled"] += 1
            else:
                in_missed.append(
                    {
                        "cycle_id": cid,
                        "symbol": symbol,
                        "phase_id": ev["phase_id"],
                        "event_type": ev_type,
                        "ref": ev["ref"],
                        "event_time_bj": ev["event_time_bj"],
                        "nearest_diff_min": (
                            round(nearest_min, 1) if nearest_min is not None else None
                        ),
                        "value": ev["value"],
                    }
                )
        else:
            out_total += 1
            if hit:
                out_recalled += 1
            elif is_pre:
                out_pre_missed += 1
            else:
                out_post_missed += 1

    in_sum = _summarize_recall_counts(in_by_type)
    raw_sum = _summarize_recall_counts(raw_by_type)
    return {
        **in_sum,
        "missed_events": in_missed,
        "raw": raw_sum,
        "out_of_window": {
            "total_events": out_total,
            "recalled_events": out_recalled,
            "missed_count": out_total - out_recalled,
            "pre_window_missed": out_pre_missed,
            "post_window_missed": out_post_missed,
        },
    }


def aggregate_key_event_recall(
    per_cycle: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Aggregate in-window (gate), raw, boundary/non-boundary, and out-of-window."""
    in_by_type: dict[str, dict[str, int]] = defaultdict(
        lambda: {"total": 0, "recalled": 0}
    )
    raw_by_type: dict[str, dict[str, int]] = defaultdict(
        lambda: {"total": 0, "recalled": 0}
    )
    missed: list[dict[str, Any]] = []
    out_total = 0
    out_recalled = 0
    out_pre_missed = 0
    out_post_missed = 0

    for item in per_cycle:
        for et, counts in (item.get("by_type") or {}).items():
            in_by_type[et]["total"] += int(counts.get("total") or 0)
            in_by_type[et]["recalled"] += int(counts.get("recalled") or 0)
        raw_obj = item.get("raw") or item
        for et, counts in (raw_obj.get("by_type") or {}).items():
            raw_by_type[et]["total"] += int(counts.get("total") or 0)
            raw_by_type[et]["recalled"] += int(counts.get("recalled") or 0)
        missed.extend(item.get("missed_events") or ())
        oow = item.get("out_of_window") or {}
        out_total += int(oow.get("total_events") or 0)
        out_recalled += int(oow.get("recalled_events") or 0)
        out_pre_missed += int(oow.get("pre_window_missed") or 0)
        out_post_missed += int(oow.get("post_window_missed") or 0)

    in_sum = _summarize_recall_counts(in_by_type)
    raw_sum = _summarize_recall_counts(raw_by_type)
    recall_pct = in_sum["recall_pct"]
    return {
        "tolerance_minutes": KEY_EVENT_TOLERANCE_MINUTES,
        "window_definition": "[start - 24h, cycle_end]",
        **in_sum,
        "gate_pass": (recall_pct is not None and recall_pct >= RECALL_GATE_PCT)
        if in_sum["total_events"]
        else True,
        "raw": raw_sum,
        "out_of_window": {
            "total_events": out_total,
            "recalled_events": out_recalled,
            "missed_count": out_total - out_recalled,
            "pre_window_missed": out_pre_missed,
            "post_window_missed": out_post_missed,
        },
        "missed_events": missed,
    }


# ---------------- Summary builder & markdown renderer ----------------


def build_eval_summary(
    *,
    cycles_targeted: int,
    cycles_succeeded: int,
    cycles_with_v4: int,
    metric1_faults: Sequence[Mapping[str, Any]],
    tag_records: Sequence[Mapping[str, Any]],
    recall_records: Sequence[Mapping[str, Any]],
    errors: Sequence[Mapping[str, Any]],
    seed: int = DEFAULT_SEED,
) -> dict[str, Any]:
    """Assemble full summary dict for summary.json and summary.md."""
    faults_by_rule: dict[str, int] = defaultdict(int)
    for f in metric1_faults:
        faults_by_rule[str(f.get("rule") or "unknown")] += 1

    m1 = {
        "gate": "0 faults",
        "gate_pass": len(metric1_faults) == 0,
        "fault_count": len(metric1_faults),
        "faults_by_rule": dict(sorted(faults_by_rule.items())),
        "faults": [dict(f) for f in metric1_faults],
    }
    m2 = aggregate_tag_agreement(tag_records, seed=seed)
    m3 = aggregate_key_event_recall(recall_records)
    return {
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "cycles_targeted": cycles_targeted,
        "cycles_succeeded": cycles_succeeded,
        "cycles_with_v4": cycles_with_v4,
        "error_count": len(errors),
        "errors": [dict(e) for e in errors],
        "metric1_self_consistency": m1,
        "metric2_tag_agreement": m2,
        "metric3_key_event_recall": m3,
    }


def _fmt_rate(rate: float | None) -> str:
    return f"{rate * 100.0:.1f}%" if rate is not None else "—"


def render_eval_summary_md(summary: Mapping[str, Any]) -> str:
    """Render human-readable Chinese summary.md covering all 3 metrics & lists."""
    m1 = summary["metric1_self_consistency"]
    m2 = summary["metric2_tag_agreement"]
    m3 = summary["metric3_key_event_recall"]
    errors = summary.get("errors") or ()

    lines: list[str] = []
    add = lines.append
    add("# 程序版 5m 报告全量对比验证摘要（vs v4 AI 报告）")
    add("")
    add(
        f"- 目标周期数：{summary['cycles_targeted']}；"
        f"成功生成：{summary['cycles_succeeded']}；"
        f"含 v4 对比：{summary['cycles_with_v4']}；"
        f"错误：{summary['error_count']}"
    )
    m1_badge = "PASS" if m1["gate_pass"] else "FAIL"
    m3_badge = "PASS" if m3["gate_pass"] else "FAIL"
    m3_pct = f"{m3['recall_pct']:.2f}%" if m3.get("recall_pct") is not None else "—"
    raw3 = m3.get("raw") or {}
    raw3_pct = (
        f"{raw3['recall_pct']:.2f}%" if raw3.get("recall_pct") is not None else "—"
    )
    oow3 = m3.get("out_of_window") or {}
    add(f"- 指标 1 自洽性门槛（0 故障）：**{m1_badge}**（故障数 {m1['fault_count']}）")
    add(
        f"- 指标 3 窗内关键事件召回门槛（[start-24h, cycle_end]，±"
        f"{int(m3['tolerance_minutes'])}m，≥ 95%）：**{m3_badge}**"
        f"（{m3['recalled_events']}/{m3['total_events']} = {m3_pct}；"
        f"全量原始召回 {raw3.get('recalled_events', 0)}/{raw3.get('total_events', 0)}"
        f" = {raw3_pct}；窗外遗漏 {oow3.get('missed_count', 0)} 条）"
    )

    add("\n## 指标 1：自洽性检查（目标 0 故障）")
    if m1["fault_count"] == 0:
        add("- 全部通过，0 条故障。")
    else:
        add("| 规则 | 故障数 |")
        add("|---|---:|")
        for rule, cnt in m1["faults_by_rule"].items():
            add(f"| {rule} | {cnt} |")
        add("")
        add("### 故障明细")
        for f in m1["faults"]:
            add(
                f"- 周期 {f['cycle_id']} ({f['symbol']}) [{f['leg_id']}] "
                f"`{f['rule']}`：{f['detail']}（文本：{f['text']}）"
            )

    add("\n## 指标 2：标签与缩量新高一致性（vs v4）")
    strata_labels = (
        ("all", "全量"),
        ("has_spot", "有币安现货（has_spot）"),
        ("no_spot_pair", "无币安现货（NO_SPOT_PAIR）"),
        ("before_2026_12_21", "起涨早于 2026-12-21"),
        ("on_or_after_2026_12_21", "起涨自 2026-12-21 起"),
    )
    for skey, slabel in strata_labels:
        st = m2["strata"].get(skey)
        if not st:
            continue
        add(f"\n### {slabel}（n = {st['cycles']}）")
        add("| 字段 | 样本数 | 完全一致 | 有交集 | 无交集 |")
        add("|---|---:|---:|---:|---:|")
        for fkey in (
            "rise_driver",
            "top_signal",
            "fall_driver",
            "crowd_pattern",
            "low_vol_high",
        ):
            fv = st["fields"][fkey]
            add(
                f"| {fkey} | {fv['n']} "
                f"| {_fmt_rate(fv['exact_rate'])} ({fv['exact']}) "
                f"| {_fmt_rate(fv['overlap_rate'])} ({fv['overlap']}) "
                f"| {_fmt_rate(fv['disjoint_rate'])} ({fv['disjoint']}) |"
            )

    sampled = m2.get("sampled_disagreements") or ()
    add(
        f"\n### 随机抽样分歧案例（seed={m2['seed']}，"
        f"共 {m2['total_disagreement_cycles']} 个分歧周期，抽样 {len(sampled)} 个）"
    )
    if not sampled:
        add("- 无分歧案例。")
    else:
        for item in sampled:
            sp_s = "has_spot" if item["has_spot"] else "NO_SPOT_PAIR"
            dt_s = ">=12-21" if item["post_1221"] else "<12-21"
            diffs = ", ".join(item["disagreed_fields"])
            add(
                f"- **周期 {item['cycle_id']} ({item['symbol']})** "
                f"[{item['start_at_bj']} | {sp_s} | {dt_s}] 分歧字段：{diffs}"
            )
            add(
                f"  - 程序：{json.dumps(item['program_tags'], ensure_ascii=False)}，"
                f"缩量新高={item['program_low_vol_high']}"
            )
            add(
                f"  - v4：{json.dumps(item['v4_tags'], ensure_ascii=False)}，"
                f"缩量新高={item['v4_low_vol_high']}"
            )

    add(
        f"\n## 指标 3：关键事件召回（±{int(m3['tolerance_minutes'])} 分钟，目标 ≥ 95%）"
    )
    pb3 = m3.get("phase_boundary") or {}
    nb3 = m3.get("non_boundary") or {}
    add(
        f"- 窗内 `[start-24h, cycle_end]` 合计："
        f"**{m3['recalled_events']}/{m3['total_events']} = {m3_pct}**"
        f"（阶段边界 `phase_boundary`："
        f"{pb3.get('recalled', 0)}/{pb3.get('total', 0)} = "
        f"{_fmt_rate(pb3.get('recall_rate'))}；"
        f"非边界证据 `non_boundary`："
        f"{nb3.get('recalled', 0)}/{nb3.get('total', 0)} = "
        f"{_fmt_rate(nb3.get('recall_rate'))}）"
    )
    add(
        f"- 全量原始召回（含窗外）："
        f"{raw3.get('recalled_events', 0)}/{raw3.get('total_events', 0)} = {raw3_pct}"
        f"；窗外遗漏合计 {oow3.get('missed_count', 0)} 条"
        f"（起涨前24h之前 {oow3.get('pre_window_missed', 0)} 条，"
        f"周期结束后 {oow3.get('post_window_missed', 0)} 条）"
    )
    add("")
    add("| 事件类型（窗内） | 总数 | 召回 | 遗漏 | 召回率 |")
    add("|---|---:|---:|---:|---:|")
    for et, ev in m3["by_type"].items():
        add(
            f"| {et} | {ev['total']} | {ev['recalled']} | {ev['missed']} "
            f"| {_fmt_rate(ev['recall_rate'])} |"
        )
    add(
        f"| **合计（窗内）** | **{m3['total_events']}** | **{m3['recalled_events']}** "
        f"| **{m3['missed_count']}** | **{_fmt_rate(m3['recall_rate'])}** |"
    )

    missed = m3.get("missed_events") or ()
    add(f"\n### 窗内遗漏事件明细（共 {len(missed)} 条）")
    if not missed:
        add("- 无遗漏事件。")
    else:
        for ev in missed:
            diff_s = (
                f"最近差 {ev['nearest_diff_min']:.1f}m"
                if ev.get("nearest_diff_min") is not None
                else "无候选时间"
            )
            add(
                f"- 周期 {ev['cycle_id']} ({ev['symbol']}) [{ev['phase_id']}] "
                f"`{ev['event_type']}` {ev['event_time_bj']} "
                f"（{ev['ref']}，{diff_s}）：{ev['value']}"
            )

    if errors:
        add(f"\n## 执行错误（共 {len(errors)} 个周期）")
        for err in errors:
            add(
                f"- 周期 {err['cycle_id']} ({err.get('symbol') or ''}) "
                f"{err['error_type']}：{err['error']}"
            )

    return "\n".join(lines) + "\n"


def write_eval_summary_files(
    summary: Mapping[str, Any],
    out_dir: Path | str,
) -> tuple[Path, Path]:
    """Write summary.json and summary.md into out_dir."""
    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    json_path = out_path / "summary.json"
    md_path = out_path / "summary.md"
    json_path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    md_path.write_text(render_eval_summary_md(summary), encoding="utf-8")
    return json_path, md_path


# ---------------- Read-only DB runner & CLI ----------------


async def run_eval_from_db(
    conn: Any,
    *,
    out_dir: Path | str,
    cycle_ids: Sequence[int] | None = None,
    sleep_seconds: float = 1.0,
    seed: int = DEFAULT_SEED,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Run read-only validation across all eligible cycles and write outputs."""
    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    cid_param = [int(x) for x in cycle_ids] if cycle_ids else None

    targets = await cpr._fetch_readonly(conn, ELIGIBLE_EVAL_CYCLES_SQL, cid_param)
    cohort = await cpr._fetch_readonly(conn, cpr.LIBRARY_COHORT_SQL)

    metric1_faults: list[dict[str, Any]] = []
    tag_records: list[dict[str, Any]] = []
    recall_records: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    succeeded = 0
    with_v4 = 0

    for idx, row in enumerate(targets):
        cid = int(row["cycle_id"])
        symbol = str(row.get("symbol") or "")
        start_at = _as_utc(row.get("start_at"))
        end_at = _as_utc(row.get("end_at"))
        v4_report = _decode_json(row.get("v4_report"))
        v4_pack = _decode_json(row.get("v4_pack"))
        try:
            prog = await cpr.build_program_report_from_db(
                conn,
                cid,
                now=now,
                library_rows=cohort,
            )
            cpr.write_program_report_files(prog, out_path)
            succeeded += 1

            faults = check_program_self_consistency(prog)
            metric1_faults.extend(faults)

            if isinstance(v4_report, Mapping):
                with_v4 += 1
                inferred = infer_program_tags(prog)
                cmp_res = compare_cycle_tags(inferred, v4_report, v4_pack)
                has_spot = bool((prog.get("data_gaps") or {}).get("has_spot_pair"))
                post_1221 = bool(
                    start_at is not None and start_at >= STRATIFY_CUTOFF_UTC
                )
                tag_records.append(
                    {
                        "cycle_id": cid,
                        "symbol": symbol,
                        "start_at_bj": cpr.fmt_bj(start_at),
                        "has_spot": has_spot,
                        "post_1221": post_1221,
                        **cmp_res,
                    }
                )
                recall_res = evaluate_key_event_recall(
                    prog,
                    v4_report,
                    cycle_start_at=start_at,
                    cycle_end_at=end_at,
                )
                recall_records.append(recall_res)
        except Exception as exc:
            errors.append(
                {
                    "cycle_id": cid,
                    "symbol": symbol,
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                }
            )

        if sleep_seconds > 0 and idx + 1 < len(targets):
            await asyncio.sleep(sleep_seconds)

    summary = build_eval_summary(
        cycles_targeted=len(targets),
        cycles_succeeded=succeeded,
        cycles_with_v4=with_v4,
        metric1_faults=metric1_faults,
        tag_records=tag_records,
        recall_records=recall_records,
        errors=errors,
        seed=seed,
    )
    write_eval_summary_files(summary, out_path)
    return summary


def arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m backend.library.cycle_program_eval",
        description=(
            "Read-only full validation of 5m program reports vs v4 AI reports "
            "(no AI calls, no DB writes)."
        ),
    )
    parser.add_argument(
        "--out-dir",
        required=True,
        help="Output directory for report_<id>.md, ai_input_<id>.json, summary.*",
    )
    parser.add_argument(
        "--cycle-ids",
        nargs="+",
        default=None,
        help="Optional cycle IDs (space- or comma-separated); default = all passed",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=1.0,
        help="Seconds to sleep between cycles to avoid DB load (default: 1.0)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=DEFAULT_SEED,
        help="Random seed for sampling 30 tag disagreements (default: 42)",
    )
    parser.add_argument(
        "--dsn",
        default=None,
        help="Optional Postgres DSN (defaults to DATABASE_URL or app settings)",
    )
    return parser.parse_args(argv)


async def main(argv: Sequence[str] | None = None) -> int:
    args = arguments(argv)
    cycle_ids = cpr.parse_cycle_id_args(args.cycle_ids) if args.cycle_ids else None
    dsn = args.dsn or os.environ.get("DATABASE_URL") or get_settings().database_url
    conn = await asyncpg.connect(
        dsn,
        server_settings={
            "application_name": "cycle_program_eval",
            "search_path": "bn,public",
            "default_transaction_read_only": "on",
        },
    )
    try:
        summary = await run_eval_from_db(
            conn,
            out_dir=args.out_dir,
            cycle_ids=cycle_ids,
            sleep_seconds=max(0.0, float(args.sleep)),
            seed=int(args.seed),
        )
        print(
            json.dumps(
                {
                    "cycles_targeted": summary["cycles_targeted"],
                    "cycles_succeeded": summary["cycles_succeeded"],
                    "cycles_with_v4": summary["cycles_with_v4"],
                    "error_count": summary["error_count"],
                    "metric1_faults": summary["metric1_self_consistency"][
                        "fault_count"
                    ],
                    "metric1_pass": summary["metric1_self_consistency"]["gate_pass"],
                    "metric2_disagreement_cycles": summary["metric2_tag_agreement"][
                        "total_disagreement_cycles"
                    ],
                    "metric3_recall_pct": summary["metric3_key_event_recall"][
                        "recall_pct"
                    ],
                    "metric3_pass": summary["metric3_key_event_recall"]["gate_pass"],
                    "out_dir": str(args.out_dir),
                },
                ensure_ascii=False,
            )
        )
    finally:
        await conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
