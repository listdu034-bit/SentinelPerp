"""Offline regressions for the v6 extraction and evaluation path."""

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pandas as pd
import pytest

from backend.library.consensus import (
    CONSENSUS_FEATURES,
    NO_CONSENSUS,
    ConsensusReject,
    _holdout_verdict,
    build_prompt,
    collect_conditions,
    launch_hour,
    parse_conditions,
    ranges_for,
    score_all,
    support_case_ids,
)
from backend.library.consensus_extraction import prepare_evidence, public_agreement
from backend.library.consensus_scan import hits_at

T = datetime(2026, 11, 5, tzinfo=timezone.utc)
H = timedelta(hours=1)
CLAUSES = [
    {"feature": "oi6_rank", "op": ">=", "value": 0.9},
    {"feature": "r6_rank", "op": ">=", "value": 0.9},
]
GOOD = {
    "name": "价仓同升",
    "side": "long",
    "clauses": CLAUSES,
    "rationale": "涨幅和持仓增幅都靠前",
}


def frame_and_cases():
    frame = pd.DataFrame(
        0.0,
        columns=CONSENSUS_FEATURES,
        index=pd.MultiIndex.from_product(
            [pd.date_range(T, periods=320, freq="h"), ["A", "B", "C"]],
            names=["hour", "symbol"],
        ),
    )
    frame["eligible"] = True
    frame["up20"] = False
    frame["down20"] = False
    frame["close"] = 100.0
    frame["high"] = 100.0
    frame["low"] = 100.0
    cases = []
    for offset in (30, 150, 230):
        frame.loc[(T + offset * H, "A"), "close"] = 130
        frame.loc[(T + (offset + 1) * H, "A"), ["close", "oi6", "r6"]] = [110, 2, 2]
        frame.loc[(T + (offset + 2) * H, "A"), ["high", "close"]] = [150, 144]
        frame.loc[(T + (offset + 3) * H, "A"), "close"] = 127.5
        cases.append(
            {
                "id": str(offset),
                "symbol": "A",
                "bottom_at": T + offset * H,
                "top_at": T + (offset + 2) * H,
                "end_bottom_at": T + (offset + 4) * H,
            }
        )
    return frame, cases


def test_anchors_rank_support_score_and_scan_agree():
    frame, cases = frame_and_cases()
    assert launch_hour(frame.xs("A", level="symbol"), T + 30 * H, T + 30 * H) is None
    snapshots, training, stages, _, cutoff = prepare_evidence(frame, cases)
    early = training["long"][0]
    assert early["hour"] == T + 31 * H
    assert training["short"][0]["hour"] == T + 33 * H
    assert stages["long"]["launch_plus_6"][0]["n"] == 0
    assert stages["short"]["rollover_plus_6"][0]["n"] == 0
    assert early["ranks"]["oi6"] == 1
    assert support_case_ids(frame, snapshots["long"], CLAUSES) == ["230", "150", "30"]
    assert support_case_ids(frame, [{**early, "until": T + 30 * H}], CLAUSES) == []
    hour_frame = frame.xs(early["hour"], level="hour", drop_level=False)
    hits = hits_at(hour_frame, [{**GOOD, "id": "ranked"}])
    assert [(hit["symbol"], hit["actual"]) for hit in hits] == [
        ("A", {"oi6_rank": 1, "r6_rank": 1})
    ]
    score = score_all(frame, [GOOD], cutoff=cutoff)[0]
    assert score["stats"]["n"] == 3
    assert score["stats"]["train"]["n"] == 1
    assert score["stats"]["holdout"]["n"] == 1
    assert score["stats"]["train"]["same_hour"] == pytest.approx(-2 * 0.05 / 3)
    assert score["verdict"] == "样本不足"

    frame.loc[(early["hour"], "A"), "oi6"] = float("nan")
    assert support_case_ids(frame, [early], CLAUSES) == []


def test_post_cutoff_data_does_not_enter_prompt_or_ranges():
    frame, cases = frame_and_cases()
    # The last case still launches after the split, even when its price changes.
    before = prepare_evidence(frame, cases)
    _, training, stages, contrast, cutoff = before
    frame.loc[(slice(cutoff + H, None), slice(None)), list(CONSENSUS_FEATURES)] = 999
    frame.loc[(slice(cutoff + H, None), slice(None)), ["up20", "down20"]] = True
    frame.loc[(T + 231 * H, "A"), "close"] = 125
    _, changed_training, changed_stages, changed_contrast, changed_cutoff = (
        prepare_evidence(frame, cases)
    )
    assert changed_cutoff == cutoff
    sides = {"long", "short"}
    original = build_prompt(training, sides, stages, contrast)
    assert (
        build_prompt(changed_training, sides, changed_stages, changed_contrast)
        == original
    )
    assert "999" not in original and len(original) < 60000
    assert ranges_for(changed_training["long"]) == ranges_for(training["long"])
    assert {"name": "oi6", "direction": "high", "share": 1.0, "n": 1} in (
        public_agreement(stages)["long"]["launch"]
    )


def test_rank_validation_and_indicator_families():
    assert parse_conditions({"conditions": [GOOD]}, {}, {"long"}) == [GOOD]
    with pytest.raises(ConsensusReject, match="阈值超出"):
        parse_conditions(
            {
                "conditions": [
                    {**GOOD, "clauses": [CLAUSES[0], {**CLAUSES[1], "value": 0.96}]}
                ]
            },
            {},
            {"long"},
        )
    with pytest.raises(ConsensusReject, match="至少要两类"):
        parse_conditions(
            {
                "conditions": [
                    {
                        **GOOD,
                        "clauses": [
                            CLAUSES[0],
                            {"feature": "oi6", "op": ">=", "value": 0.2},
                        ],
                    }
                ]
            },
            {"long": {"oi6": (0, 1)}},
            {"long"},
        )


@pytest.mark.asyncio
async def test_support_feedback_and_final_attempt_salvage():
    bad = {
        **GOOD,
        "name": "覆盖太少",
        "clauses": [
            CLAUSES[0],
            {**CLAUSES[1], "value": 0.95},
        ],
    }
    generate = AsyncMock(
        return_value={"conditions": [GOOD, bad, {**GOOD, "side": "bad"}]}
    )
    out = await collect_conditions(
        generate,
        None,
        "brief",
        {},
        {"long"},
        1,
        support=lambda item: (6 if item == GOOD else 5, 10),
    )
    assert out == [GOOD]
    assert generate.await_count == 3
    assert (
        "第 2 个条件「覆盖太少」只有 5/10 个案例符合，至少要 60%"
        in (generate.await_args.args[1])
    )
    with pytest.raises(ConsensusReject, match=NO_CONSENSUS):
        await collect_conditions(
            AsyncMock(return_value={"conditions": [bad]}),
            None,
            "brief",
            {},
            {"long"},
            1,
            support=lambda _: (5, 10),
        )


@pytest.mark.parametrize(
    ("train_ev", "changes", "verdict"),
    [
        (0.01, {"n": 29}, "样本不足"),
        (0.01, {"excess": 0.004}, "不如随机"),
        (0.01, {"ev": 0}, "比随机好但仍亏"),
        (0, {}, "前后不一致"),
        (0.01, {"same_hour": 0.019}, "优势不显著"),
        (0.01, {"same_hour_se": None}, "优势不显著"),
        (0.01, {}, "可交易"),
    ],
)
def test_holdout_verdict(train_ev, changes, verdict):
    holdout = {
        "n": 30,
        "excess": 0.005,
        "ev": 0.02,
        "same_hour": 0.02,
        "same_hour_se": 0.01,
    }
    assert _holdout_verdict({"ev": train_ev}, {**holdout, **changes}) == verdict


def test_prompt_example_validates_and_large_case_tables_fit():
    row = {
        "values": dict.fromkeys(CONSENSUS_FEATURES, 0.2),
        "ranks": dict.fromkeys(CONSENSUS_FEATURES, 0.9876),
    }
    training = {"long": [row] * 1000, "short": [row] * 1000}
    prompt = build_prompt(training, {"long", "short"})
    assert len(prompt) <= 60000
    assert "启动案例排名，每行一个案例（共 1000 个）" in prompt
    assert "见顶回落案例排名，每行一个案例（共 1000 个）" in prompt
    assert "原值阈值范围" in prompt
    example = next(
        line for line in prompt.splitlines() if line.startswith('{"conditions"')
    )
    assert parse_conditions(example, {}, {"long"})[0]["name"] == "持仓放量启动"


def proposal(name, level):
    return {
        **GOOD,
        "name": name,
        "clauses": [{**CLAUSES[0], "value": level}, CLAUSES[1]],
    }


@pytest.mark.asyncio
async def test_collect_accumulates_in_order_dedupes_and_caps_each_side():
    first = proposal("第一个", 0.7)
    second = proposal("第二个", 0.75)
    third = proposal("第三个", 0.8)
    fourth = proposal("第四个", 0.85)
    bad = proposal("不符合", 0.95)
    generate = AsyncMock(
        side_effect=[
            {"conditions": [first, bad]},
            {"conditions": [proposal("更名", 0.7), second, bad]},
            {"conditions": [third, fourth]},
        ]
    )
    result = await collect_conditions(
        generate,
        None,
        "brief",
        {},
        {"long"},
        1,
        support=lambda item: (5 if item == bad else 6, 10),
    )
    assert result == [first, second, third]
    assert generate.await_count == 3
    assert (
        "已接受 「第一个」（long）、「第二个」（long）" in generate.await_args.args[1]
    )
    assert "只替换未通过的条件" in generate.await_args.args[1]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure", [TimeoutError(), RuntimeError("provider"), "not JSON"]
)
async def test_collect_keeps_accepted_after_later_failure(failure):
    generate = AsyncMock(
        side_effect=[
            {"conditions": [GOOD, {**GOOD, "side": "bad"}]},
            failure,
            failure,
        ]
    )
    result = await collect_conditions(
        generate, None, "brief", {}, {"long"}, 1, support=lambda _: (6, 10)
    )
    assert result == [GOOD]
    assert generate.await_count == (3 if isinstance(failure, str) else 2)
