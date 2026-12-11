"""Consensus filter fixtures with deterministic train and holdout outcomes."""

import asyncio
from types import SimpleNamespace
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
    CandidateTraining,
    candidate_positions,
    fit_baseline,
    holdout_diagnostics,
    market_outcomes,
    refine_candidates,
    training_frame,
)
from backend.library.consensus_scan import hits_at
from backend.library.consensus_service import (
    ACTIVE_SQL,
    CONDITIONS_SQL,
    CURRENT_SQL,
    UPDATE_STATS_SQL,
    ConsensusService,
)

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
            [BARE],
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
    assert "每笔 +9.70%" in prompts[2]


def test_weekly_rule_blocks_otherwise_tradable_holdout():
    frame, _ = market()
    frame = frame.loc[frame.index.get_level_values("hour") < CUTOFF + 6 * DAY]
    filtered = {**BARE, "clauses": BARE["clauses"] + [BEST]}
    unchecked = score_all(frame, [filtered], cutoff=CUTOFF)[0]
    checked = score_all(
        frame, [filtered], cutoff=CUTOFF, diagnostics=holdout_diagnostics
    )[0]
    assert unchecked["verdict"] == "可交易"
    assert checked["verdict"] == "前后不一致"
    assert checked["enabled"] is False
    assert checked["stats"]["checks"]["stress_ev"] == pytest.approx(
        checked["stats"]["holdout"]["ev"] - 0.003
    )


@pytest.mark.asyncio
async def test_overlap_over_eighty_percent_drops_the_later_candidate():
    frame, cases = market()
    duplicate = {
        **BARE,
        "name": "高度重叠",
        "clauses": [
            *BARE["clauses"],
            {"feature": "fund24_rank", "op": "<=", "value": 0.9},
        ],
    }
    generator = AsyncMock(return_value={"proposals": []})
    result = await refine_candidates(
        frame, [BARE, duplicate], cases, CUTOFF, generator, None, 1
    )
    assert [item["name"] for item in result] == [BARE["name"]]
    assert generator.await_count == 1


def test_ridge_penalty_on_a_separable_toy_market():
    ranks = np.array([[0, np.nan], [0, 0.5], [1, np.nan], [1, 0.5]])
    labels = np.array([False, False, True, True])
    fitted = fit_baseline(ranks, labels)
    weight, missing = fitted["coefficients"]
    # At the balanced optimum the intercept is zero and the gradient vanishes.
    assert 30 * weight == pytest.approx(2 / (1 + np.exp(weight / 2)))
    assert missing == fitted["median"] == 0
    values = (np.nan_to_num(ranks, nan=0.5) - 0.5) @ fitted["coefficients"]
    np.testing.assert_array_equal(values > fitted["median"], labels)


@pytest.mark.asyncio
async def test_filter_uses_later_combined_starts_in_training_and_scan(monkeypatch):
    frame, cases = market()
    hours = frame.index.get_level_values("hour")
    bare_hours = hours.hour == 0
    later_hours = hours.hour == 2
    frame.loc[bare_hours, "fund24"] = 0
    frame.loc[later_hours, ["oi6", "r6"]] = 1
    winners = frame.index.get_level_values("symbol") >= "S10"
    frame.loc[(hours.hour == 3) & winners, "high"] = 111
    for row in cases["long"]:
        row["until"] = T + 2 * HOUR

    train = training_frame(frame, CUTOFF)
    outcomes = market_outcomes(train, "long", CUTOFF)
    evidence = CandidateTraining(
        train,
        BARE,
        cases["long"],
        candidate_positions(train, BARE["clauses"], outcomes[3]),
        outcomes,
    )
    assert not (evidence.ranks[:, CONSENSUS_FEATURES.index("fund24")] >= 0.55).any()
    semaphore = asyncio.Semaphore(1)
    responses = iter([{"proposals": [{"clauses": [BEST]}]}, {"proposals": []}])

    async def generate(*_args):
        assert semaphore.locked()
        return next(responses)

    generator = AsyncMock(side_effect=generate)
    original_evaluate = CandidateTraining.evaluate

    def evaluate(self, clauses):
        assert not semaphore.locked()
        return original_evaluate(self, clauses)

    monkeypatch.setattr(CandidateTraining, "evaluate", evaluate)
    refined = await refine_candidates(
        frame, [BARE], cases, CUTOFF, generator, None, 1, semaphore=semaphore
    )
    selected = refined[0]
    assert selected["filter"]["clauses"] == [BEST]
    assert selected["filter"]["kept"] == 0.5
    stats = evidence.evaluate([BEST])
    score = score_all(frame, refined, cutoff=CUTOFF)[0]["stats"]["train"]
    for metric in ("n", "ev", "same_hour"):
        assert stats[metric] == pytest.approx(score[metric])
    assert stats["ev"] == pytest.approx(0.097)
    assert "每笔 +9.70%" in generator.await_args.args[1]

    condition = {**selected, "id": "c"}
    at_bare = frame.xs(T, level="hour", drop_level=False)
    at_later = frame.xs(T + 2 * HOUR, level="hour", drop_level=False)
    assert hits_at(at_bare, [condition]) == []
    assert [hit["symbol"] for hit in hits_at(at_later, [condition])] == [
        f"S{i:02}" for i in range(10, 20)
    ]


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


@pytest.mark.asyncio
async def test_v6_refresh_scores_at_original_cutoff_and_preserves_switch_and_verdict():
    class Connection:
        condition = {
            "id": "condition",
            "clauses": BARE["clauses"],
            "stats": {"n": 30},
            "verdict": "可交易",
            "unstable": False,
            "enabled": True,
        }

        async def fetchrow(self, query):
            if query == ACTIVE_SQL:
                return None
            assert query == CURRENT_SQL
            return {
                "id": "older-run",
                "prompt_version": "consensus-v6",
                "input": {"cutoff": CUTOFF.isoformat()},
            }

        async def fetch(self, query, run_id):
            assert (query, run_id) == (CONDITIONS_SQL, "older-run")
            return [self.condition]

        def transaction(self):
            from contextlib import nullcontext

            return nullcontext()

        async def execute(
            self, query, condition_id, stats, verdict, unstable, now, enabled, legacy
        ):
            assert (query, condition_id) == (UPDATE_STATS_SQL, "condition")
            assert legacy is True
            assert verdict == "前后不一致" and unstable and not enabled
            self.condition["stats"] = stats

    conn = Connection()
    service = ConsensusService(conn, SimpleNamespace(), asyncio.Semaphore(1))
    service._score = AsyncMock(
        return_value=[
            {
                "stats": {"n": 12},
                "verdict": "前后不一致",
                "unstable": True,
                "enabled": False,
            }
        ]
    )
    assert await service.refresh_backtest() == 1
    assert service._score.await_args.kwargs == {
        "legacy": False,
        "cutoff": CUTOFF.isoformat(),
    }
    assert conn.condition["verdict"] == "可交易"
    assert conn.condition["enabled"] is True
