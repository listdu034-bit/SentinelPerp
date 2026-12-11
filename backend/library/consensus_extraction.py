"""Point-in-time case evidence for consensus extraction."""

from collections import defaultdict

import numpy as np
import pandas as pd

from backend.features.hourly import floor_hour
from backend.library.consensus import (
    CONSENSUS_FEATURES,
    MIN_CONTRAST,
    OUTCOME_WINDOW,
    _cell,
    _finite,
    _median,
    _starts_from_mask,
    agreement_rows,
    launch_hour,
    rollover_hour,
    snapshot_ranks,
)
from backend.opportunities.features import at_least, at_most

HOUR = pd.Timedelta(hours=1)
STAGES = {
    "long": ("bottom_minus_24", "bottom_minus_1", "launch", "launch_plus_6"),
    "short": ("top", "rollover", "rollover_plus_6"),
}
ANCHOR = {"long": "launch", "short": "rollover"}


def case_stages(frame, cases):
    """Locate the causal anchors and their context, without materializing ranks."""
    histories = frame[["close", "low", "high"]].groupby(level="symbol")
    found = []
    for case in cases:
        symbol = str(case["symbol"])
        bottom, top, end = (
            floor_hour(case[key]) for key in ("bottom_at", "top_at", "end_bottom_at")
        )
        hours = {
            "bottom_minus_24": bottom - 24 * HOUR,
            "bottom_minus_1": bottom - HOUR,
            "top": top,
        }
        if symbol in histories.indices:
            history = histories.get_group(symbol).droplevel("symbol")
            launch = launch_hour(history, bottom, top)
            rollover = rollover_hour(history, top, end)
            for stage, anchor, cap in (
                ("launch", launch, top),
                ("rollover", rollover, end),
            ):
                if anchor is not None:
                    hours[stage] = anchor
                    if anchor + 6 * HOUR <= cap:
                        hours[f"{stage}_plus_6"] = anchor + 6 * HOUR
        found.append((case, hours))
    return found


def prepare_evidence(frame, cases):
    located = case_stages(frame, cases)
    snapshots = {side: [] for side in STAGES}
    for case, hours in located:
        symbol = str(case["symbol"])
        for side, stage in ANCHOR.items():
            hour = hours.get(stage)
            if hour is None or not _eligible(frame, hour, symbol):
                continue
            until = case["top_at"] if side == "long" else case["end_bottom_at"]
            snapshots[side].append(
                {
                    "id": str(case["id"]),
                    "symbol": symbol,
                    "hour": hour,
                    "marker": case["bottom_at"] if side == "long" else case["top_at"],
                    "created_at": case.get("created_at"),
                    "until": floor_hour(until),
                    "end_bottom_at": case["end_bottom_at"],
                }
            )
    launches = sorted(row["hour"] for row in snapshots["long"])
    if not launches:
        return snapshots, {side: [] for side in STAGES}, {}, {}, None

    count = len(launches)
    lower, upper = launches[(count - 1) // 2], launches[count // 2]
    cutoff = (lower + (upper - lower) / 2).floor("h")
    latest = cutoff - OUTCOME_WINDOW
    training = {}
    for side, rows in snapshots.items():
        training[side] = [
            {**row, "latest": latest}
            for row in rows
            if row["end_bottom_at"] <= cutoff and row["hour"] <= latest
        ]
    stage_rows = {
        side: {stage: [] for stage in stages} for side, stages in STAGES.items()
    }
    requests = defaultdict(list)
    for case, hours in located:
        if case["end_bottom_at"] > cutoff:
            continue
        symbol = str(case["symbol"])
        for side, stages in STAGES.items():
            for stage in stages:
                hour = hours.get(stage)
                if (
                    hour is not None
                    and hour <= latest
                    and _eligible(frame, hour, symbol)
                ):
                    requests[hour].append((symbol, stage_rows[side][stage]))
    for side, rows in training.items():
        for row in rows:
            requests[row["hour"]].append((row["symbol"], row))

    for hour, items in requests.items():
        market = frame.xs(hour, level="hour", drop_level=False)
        ranks = snapshot_ranks(market)
        for symbol, target in items:
            key = (hour, symbol)
            row = {
                "values": {
                    name: _finite(market.at[key, name]) for name in CONSENSUS_FEATURES
                },
                "ranks": {
                    name: _finite(ranks.at[key, name]) for name in CONSENSUS_FEATURES
                },
            }
            if isinstance(target, list):
                target.append(row)
            else:
                target.update(row)

    stages = {
        side: {stage: agreement_rows(rows) for stage, rows in groups.items()}
        for side, groups in stage_rows.items()
    }
    # Only the portion of a known case before the evidence horizon can affect
    # exclusions. This also excludes ongoing cases that cross the split.
    contrast = false_start_contrast(frame, cases, training, latest)
    return snapshots, training, stages, contrast, cutoff


def _eligible(frame, hour, symbol):
    key = (hour, symbol)
    return key in frame.index and bool(frame.at[key, "eligible"])


def public_agreement(stages):
    return {
        side: {
            stage: sorted(
                (
                    {
                        "name": row["name"],
                        "direction": direction,
                        "share": row[direction],
                        "n": row["n"],
                    }
                    for row in rows
                    for direction in ("high", "low")
                    if row[direction] >= 0.4
                ),
                key=lambda item: item["share"],
                reverse=True,
            )
            for stage, rows in groups.items()
        }
        for side, groups in stages.items()
    }


def false_start_contrast(frame, cases, training, latest):
    """Compare causal false starts with case anchors on the extraction segment."""
    if frame.empty:
        return {}
    hours = frame.index.get_level_values("hour")
    eligible = frame["eligible"].to_numpy(dtype=bool) & (hours <= latest)
    r6 = snapshot_ranks(frame, ("r6",))["r6"]
    states = {
        "long": at_least(frame["dist_low72"], 0.10) & at_least(r6, 0.90),
        "short": at_most(frame["dd_high24"], -0.15),
    }
    ranges = defaultdict(list)
    for case in cases:
        ranges[str(case["symbol"])].append(
            (
                floor_hour(case["bottom_at"]),
                floor_hour(case["top_at"]),
                floor_hour(case["end_bottom_at"]),
            )
        )
    positions_by_symbol = frame.groupby(level="symbol").indices
    out = {}
    for side, state in states.items():
        excluded = np.zeros(len(frame), dtype=bool)
        for symbol, positions in positions_by_symbol.items():
            for bottom, top, end in ranges.get(symbol, ()):
                start = bottom if side == "long" else top
                timestamps = hours[positions]
                excluded[positions] |= (timestamps >= start) & (timestamps <= end)
        starts = _starts_from_mask(frame, eligible & ~excluded & state.to_numpy())
        outcome = "up20" if side == "long" else "down20"
        labels = frame[outcome].reindex(starts)
        false_positions = frame.index.get_indexer(
            labels[labels.notna() & labels.eq(False)].index
        )
        true = training[side]
        lines = [
            f"真实与未延续对照，真实 {len(true)} 个，未延续 {len(false_positions)} 个。"
        ]
        if min(len(true), len(false_positions)) >= MIN_CONTRAST:
            lines.append(
                "特征 | 真实原值中位 | 真实排名中位 | 未延续原值中位 | 未延续排名中位"
            )
            for name in CONSENSUS_FEATURES:
                ranks = snapshot_ranks(frame, (name,))[name].iloc[false_positions]
                raw = frame[name].iloc[false_positions]
                values = (
                    _median(row["values"].get(name) for row in true),
                    _median(row["ranks"].get(name) for row in true),
                    raw.replace([np.inf, -np.inf], np.nan).median(),
                    ranks.median(),
                )
                lines.append(name + " " + " ".join(map(_cell, values)))
        out[side] = lines
    return out
