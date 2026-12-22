"""Unit tests for disabling 30d base_trigger on Binance cycles (decision 60)."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from backend.features.hourly import HOUR
from backend.library import cycles as cycles_mod
from backend.library.cycle_detector import ROUND_TRIP_TAIL, detect
from backend.library.cycles import MINUTE, run

START = datetime(2026, 11, 5, tzinfo=timezone.utc)


def _bar(
    hour: int, close: float, *, high: float | None = None, low: float | None = None
):
    return {
        "hour": START + hour * HOUR,
        "close": close,
        "high": close if high is None else high,
        "low": close if low is None else low,
    }


def test_detect_use_base_trigger_false_blocks_fight_recross_and_keeps_daily_pump():
    """FIGHT-like 1.29x->1.30x 30d-base recross during a fall is blocked when
    use_base_trigger=False while real 24h-low pumps still fire and keep base30.
    """
    # 620h baseline at 0.0220 (> BASE_MIN_CLOSES=600) so base30 is active.
    baseline = [_bar(i, 0.0220) for i in range(620)]
    # Earlier pump + >24h gradual decline (hours 620..645) so the 24h anchor window
    # no longer contains the 0.0220 baseline (just like FIGHT on 12-21 UTC).
    prior_decline = [_bar(620 + i, round(0.0365 - i * 0.0003, 5)) for i in range(25)]
    # Hours 645..649: base30 ~ 0.02243 (1.3x ~ 0.02916), 24h low = 0.0285.
    # 1.29x -> 1.29x -> 1.32x recrosses 1.3x base30 while close/24h-low ~ 1.03 (< 1.20).
    recross = [
        _bar(645, 0.0293, high=0.0327, low=0.0285),
        _bar(646, 0.0289, low=0.0285),  # < 1.3x base30 -> prior_base = False
        _bar(647, 0.0289, low=0.0285),  # < 1.3x base30
        _bar(648, 0.0295, low=0.0288),  # >= 1.3x base30 recross; 1.035x 24h low
        _bar(649, 0.0280, low=0.0278),
    ]
    fight_rows = baseline + prior_decline + recross
    window_start = START + 645 * HOUR

    # Default (OKX: use_base_trigger=True) still triggers on the base recross
    with_base = list(detect("FIGHT-USDT-SWAP", fight_rows, start=window_start))
    assert len(with_base) == 1
    assert with_base[0].trigger_at == START + 648 * HOUR
    assert with_base[0].base30 is not None

    # Binance (use_base_trigger=False) blocks the FIGHT recross fake cycle
    without_base = list(
        detect(
            "FIGHT-USDT-SWAP",
            fight_rows,
            start=window_start,
            use_base_trigger=False,
        )
    )
    assert without_base == []

    # A genuine 24h-low pump (+26% off 0.0278) still triggers and records base30
    real_pump = [_bar(650, 0.0282), _bar(651, 0.0350), _bar(652, 0.0380)]
    detected = list(
        detect(
            "FIGHT-USDT-SWAP",
            fight_rows + real_pump,
            start=window_start,
            use_base_trigger=False,
        )
    )
    assert len(detected) == 1
    assert detected[0].trigger_at == START + 651 * HOUR
    assert detected[0].start_at == START + 649 * HOUR
    assert detected[0].start_price == pytest.approx(0.0278)
    assert detected[0].base30 is not None
    assert detected[0].base30 == pytest.approx(0.0225, rel=0.05)


async def test_cycles_run_passes_use_base_trigger_by_venue(monkeypatch):
    seen: list[tuple[str, bool, object, bool]] = []

    def spy_detect(
        symbol,
        rows,
        *,
        start=None,
        existing=(),
        complete_from=None,
        use_base_trigger=True,
        rt_tail=None,
        split_on_new_high=False,
    ):
        seen.append((symbol, use_base_trigger, rt_tail, split_on_new_high))
        return iter(())

    monkeypatch.setattr(cycles_mod, "detect", spy_detect)
    monkeypatch.setattr(cycles_mod, "minute_columns", AsyncMock(return_value=[]))
    monkeypatch.setattr(cycles_mod, "append_snapshots", AsyncMock(return_value=0))
    monkeypatch.setattr(cycles_mod, "record_matches", AsyncMock())

    hour_row = {
        "symbol": "FIGHT-USDT-SWAP",
        "hour": START + 10 * HOUR,
        "close": 1.0,
        "high": 1.0,
        "low": 1.0,
    }

    async def fake_fetch(sql, *args):
        if "SELECT DISTINCT symbol FROM feature_hourly" in sql:
            return [{"symbol": "FIGHT-USDT-SWAP"}]
        if "FROM library_cycles" in sql:
            return []
        if "FROM feature_hourly" in sql:
            return [hour_row]
        return []

    fake_db = SimpleNamespace(fetch=fake_fetch)
    now = START + 20 * HOUR + 16 * MINUTE

    await run(fake_db, now, venue="binance")
    await run(fake_db, now, venue="okx")
    assert seen == [
        ("FIGHT-USDT-SWAP", False, ROUND_TRIP_TAIL, True),
        ("FIGHT-USDT-SWAP", True, None, False),
    ]
