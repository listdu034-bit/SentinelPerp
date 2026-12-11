"""Consensus filter fixtures with deterministic train and holdout outcomes."""

from unittest.mock import AsyncMock

import numpy as np
import pandas as pd
import pytest

from backend.analysis.snapshot import canonical
from backend.library.consensus import (
    BACKTEST_START,
    CONSENSUS_FEATURES,
    ConsensusReject,
    parse_conditions,
    score_all,
)
from backend.library.consensus_filter import (
    NO_FILTER,
    holdout_diagnostics,
    refine_candidates,
)
from backend.library.consensus_scan import hits_at

T = pd.Timestamp(BACKTEST_START)
HOUR = pd.Timedelta(hours=1)
DAY = pd.Timedelta(days=1)
CUTOFF = T + 18 * DAY
BARE = {
    "name": "持仓同升",
    "side": "long",
    "clauses": [
        {"feature": "oi6", "op": ">=", "value": 1},
        {"feature": "r6", "op": ">=", "value": 1},
    ],
    "rationale": "持仓与价格同步增加",
}
BEST = {"feature": "fund24_rank", "op": ">=", "value": 0.55}


def market():
    symbols = [f"S{i:02}" for i in range(20)]
    index = pd.MultiIndex.from_product(
        [pd.date_range(T, periods=38 * 24, freq="h"), symbols], names=["hour", "symbol"]
    )
    frame = pd.DataFrame(0.0, index=index, columns=CONSENSUS_FEATURES)
    frame["eligible"] = True
    frame["up20"] = False
    frame["down20"] = False
    for column in ("close", "high", "low"):
        frame[column] = 100.0
    frame["fund24"] = np.tile(np.arange(20) / 1000, 38 * 24)
    for day in range(38):
        entry = T + day * DAY
        frame.loc[(entry, slice(None)), ["oi6", "r6"]] = 1
        frame.loc[(entry + HOUR, symbols[10:]), "high"] = 111
        frame.loc[(entry + HOUR, symbols[:10]), "low"] = 94
    cases = [
        {
            "id": symbol,
            "symbol": symbol,
            "hour": T,
            "until": T,
            "latest": CUTOFF - 49 * HOUR,
        }
        for symbol in symbols
    ]
    return frame, {"long": cases, "short": []}


@pytest.mark.asyncio
async def test_filter_selection_and_feedback_ignore_all_holdout_data():
    frame, cases = market()
    altered = frame.copy()
    post = altered.index.get_level_values("hour") >= CUTOFF
    altered.loc[post, list(CONSENSUS_FEATURES) + ["close", "high", "low"]] = -999
    altered.loc[post, ["eligible", "up20", "down20"]] = False
    duplicate = {
        **BARE,
        "name": "冗余",
        "clauses": [
            {**BARE["clauses"][0], "value": 0.9},
            BARE["clauses"][1],
        ],
    }

    async def run(data):
        weak = {**BEST, "value": 0.45}
        generator = AsyncMock(
            side_effect=[
                {"proposals": [{"clauses": [weak]}]},
                {"proposals": [{"clauses": [BEST]}]},
                TimeoutError(),
            ]
        )
        result = await refine_candidates(
            data,
            [BARE, duplicate],
            cases,
            CUTOFF,
            generator,
            None,
            1,
        )
        prompts = [call.args[1] for call in generator.await_args_list]
        assert len(prompts) == 3
        assert len(result) == 1
        return canonical(result), prompts, result

    serialized, prompts, result = await run(frame)
    altered_serialized, altered_prompts, _ = await run(altered)
    assert serialized.encode() == altered_serialized.encode()
    assert [value.encode() for value in prompts] == [
        value.encode() for value in altered_prompts
    ]
    assert result[0]["clauses"] == BARE["clauses"] + [BEST]
    assert result[0]["filter"]["tried"] == 2
    assert result[0]["filter"]["kept"] == 0.5
    assert "两半方向一致且偏离 0.5 至少 0.05：fund24" in prompts[0]
    assert "覆盖 10 / 20 个案例" in prompts[2]

    score = score_all(frame, result, cutoff=CUTOFF, diagnostics=holdout_diagnostics)[0]
    assert score["verdict"] == "可交易"
    checks = score["stats"]["checks"]
    assert checks["comparison"]["n"] > 0
    assert checks["comparison"]["ev"] > 0
    assert checks["stress_ev"] == pytest.approx(score["stats"]["holdout"]["ev"] - 0.003)
    assert len([week for week in checks["weeks"] if week["n"] >= 10]) >= 2
    hits = hits_at(
        frame.xs(T, level="hour", drop_level=False), [{**result[0], "id": "c"}]
    )
    assert [hit["symbol"] for hit in hits] == [f"S{i:02}" for i in range(10, 20)]

    one_week = score_all(
        frame.loc[frame.index.get_level_values("hour") < CUTOFF + 6 * DAY],
        result,
        cutoff=CUTOFF,
        diagnostics=holdout_diagnostics,
    )[0]
    assert one_week["verdict"] == "前后不一致"
    assert one_week["enabled"] is False


@pytest.mark.asyncio
async def test_ineligible_or_failed_filter_keeps_the_bare_candidate():
    frame, cases = market()
    failed = AsyncMock(side_effect=RuntimeError("provider unavailable"))
    result = await refine_candidates(frame, [BARE], cases, CUTOFF, failed, None, 1)
    assert result[0]["clauses"] == BARE["clauses"]
    assert result[0]["filter"] == {"clauses": [], "tried": 0, "message": NO_FILTER}
    assert failed.await_count == 1

    skip = AsyncMock()
    result = await refine_candidates(frame, [BARE], cases, T + 3 * DAY, skip, None, 1)
    assert result[0]["filter"]["message"] == NO_FILTER
    skip.assert_not_awaited()


def test_distinct_conditions_cannot_share_a_name():
    variant = {
        **BARE,
        "clauses": [{**BARE["clauses"][0], "value": 0.8}, BARE["clauses"][1]],
    }
    bounds = {"long": {"oi6": (0, 1), "r6": (0, 1)}}
    with pytest.raises(ConsensusReject, match="条件名称重复"):
        parse_conditions({"conditions": [BARE, variant]}, bounds, {"long"})
