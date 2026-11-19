"""Prompt v2 formats and archives the exact human-facing input without AI calls."""

import asyncio
import json
from pathlib import Path
from unittest.mock import AsyncMock

from test_analysis_explanations import (
    MemoryPool,
    archived,
    drain,
    output,
    settings,
)

from backend.analysis import explain
from backend.analysis.explain_view import model_view
from backend.analysis.snapshot import AnalysisSnapshot, canonical


def blur():
    path = Path(__file__).resolve().parents[1]
    return json.loads((path / "frontend/e2e/fixtures/analysis-blur.json").read_text())


def test_blur_view_formats_condition_values_thresholds_and_summary():
    raw = blur()
    view = model_view(raw)
    assert view["fingerprint"] == raw["fingerprint"]
    rules = view["rules"]
    assert rules[0]["conditions"][0]["value_display"] == "+6.94%"
    assert rules[0]["conditions"][1]["value_display"] == "−6.54%"
    assert rules[0]["conditions"][0]["threshold_display"] == "+3.00%"
    assert rules[0]["quadrant_1h"]["label"] == "neutral"
    assert rules[0]["quadrant_1h"]["conditions"][0]["value_display"] == "−0.69%"
    assert rules[2]["conditions"][1]["value_display"] == "−5.43%"
    assert rules[2]["conditions"][-1]["value_display"] == "$2.52M"
    assert rules[2]["summary_inputs"]["delta_usd_24h"] == "−$137.1K"
    assert "空头平仓" in rules[0]["meaning"]
    assert "主动卖出" in rules[2]["meaning"]
    assert "6.94399482033019" not in canonical(view)
    assert "first_price" in view["series"] and "oi_change" in view["series"]


def test_zero_and_none_observed_are_not_gaps():
    raw = blur()
    raw["quality"]["non_valid_minutes"].extend(
        [
            {"time": raw["time"], "source": "trade", "status": "ZERO"},
            {"time": raw["time"], "source": "liq", "status": "NONE_OBSERVED"},
        ]
    )
    view = model_view(raw)
    assert set(view["quality"]["sources"]) == {"oi"}
    assert [m["status"] for m in view["quality"]["non_valid_minutes"]] == ["STALE"]
    assert view["rules"][1]["conditions"][-1]["status"] == "INSUFFICIENT_HISTORY"
    assert view["rules"][1]["conditions"][-1]["value_display"] == "—"
    prompt = explain.PROMPT.format_messages(snapshot=canonical(view))[0].content
    assert "ZERO 与 NONE_OBSERVED 是有效观测" in prompt
    assert "简体中文" in prompt


async def test_current_prompt_has_a_separate_cache_key_and_stores_exact_view(
    monkeypatch,
):
    raw = blur()
    snapshot = AnalysisSnapshot.model_validate(raw)
    monkeypatch.setattr(explain, "build_snapshot", AsyncMock(return_value=snapshot))
    old = archived(
        symbol=raw["symbol"],
        time=snapshot.time,
        fingerprint=raw["fingerprint"],
        status="completed",
        result=output().model_dump(),
        prompt_version="v2",
    )
    pool = MemoryPool([old])
    provider = AsyncMock(return_value=output())
    owner = explain.ExplanationService(pool, settings(), asyncio.Semaphore(1), provider)
    result = await owner.request(raw["symbol"], snapshot.time)
    await drain(owner)
    assert explain.PROMPT_VERSION == "v3" and result.id != old["id"]
    stored = pool.rows[result.id]
    expected = model_view(snapshot.model_dump(mode="json"))
    assert stored["input"] == expected
    assert stored["fingerprint"] == old["fingerprint"]
    provider.assert_awaited_once_with(settings().ai_config(), expected, 10)
    assert pool.rows[old["id"]]["prompt_version"] == "v2"
    await owner.close()


def test_screenshot_input_fixture_matches_model_view():
    root = Path(__file__).resolve().parents[1]
    archived_fixture = json.loads(
        (root / "frontend/e2e/fixtures/analysis-explanation.json").read_text()
    )
    assert archived_fixture["input"] == model_view(blur())
