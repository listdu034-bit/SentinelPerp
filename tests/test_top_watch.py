"""Table tests for the paper squeeze and reversal rule."""

from datetime import datetime, timezone

import pytest

from backend.opportunities.top_watch import DAY, MINUTE, Episode, evaluate

AT = datetime(2026, 12, 9, 12, tzinfo=timezone.utc)
HISTORY = {"hourly_volume": 60, "low24": 100}


def minutes(**latest):
    rows = [
        {
            "time": AT - i * MINUTE,
            "symbol": "TEST-USDT-SWAP",
            "price_high": 125,
            "price_close": 120,
            "price_low": 110,
            "volume_usd": 30,
            "short_liq_usd": 2,
            "long_liq_usd": 1,
            "buy_volume_usd": 1,
            "sell_volume_usd": 2,
            "obi_10bps": -0.2,
        }
        for i in reversed(range(60))
    ]
    rows[-1].update(latest)
    return rows


@pytest.mark.parametrize(
    "change,history,expected_sl60",
    [
        ({}, HISTORY, 120),
        ({"price_close": 119.99}, HISTORY, None),
        ({"volume_usd": 29.99}, HISTORY, None),
        ({"short_liq_usd": 1, "long_liq_usd": 60}, HISTORY, None),
        ({"price_close": None}, HISTORY, None),
        ({"short_liq_usd": None}, HISTORY, 118),
        ({}, {"hourly_volume": None, "low24": 100}, None),
        ({"price_high": None}, HISTORY, None),
    ],
)
def test_climax_thresholds(change, history, expected_sl60):
    episode, signal = evaluate(minutes(**change), history, None, None)
    expected = None if expected_sl60 is None else Episode(AT, AT, expected_sl60, 125)
    assert episode == expected
    assert signal is None


@pytest.mark.parametrize("previous,refresh", [(120, False), (121, False), (119, True)])
def test_climax_only_refreshes_for_new_liquidation_max(previous, refresh):
    prior = Episode(AT - DAY, AT - MINUTE, previous, 130)
    episode, _ = evaluate(minutes(), HISTORY, prior, None)
    assert episode.episode_start == prior.episode_start
    assert episode.high_since_start == 130
    assert (episode.climax_at == AT) is refresh


def test_episode_expires_24_hours_after_its_last_climax():
    previous = Episode(AT - 2 * DAY, AT - DAY, 500, 170)
    episode, _ = evaluate(minutes(), HISTORY, previous, None)
    assert episode == Episode(AT, AT, 120, 125)


@pytest.mark.parametrize(
    "age,last_signal_age,change,expected",
    [
        (1, None, {}, True),
        (60, None, {}, True),
        (61, None, {}, False),
        (0, None, {}, False),
        (1, 1439, {}, False),
        (1, 1440, {}, True),
        (1, None, {"buy_volume_usd": 2}, False),
        (1, None, {"obi_10bps": 0}, False),
        (1, None, {"long_liq_usd": 2}, False),
        (1, None, {"price_close": 121.25}, True),
        (1, None, {"price_close": 121.251}, False),
        (1, None, {"obi_10bps": None}, False),
    ],
)
def test_signal(age, last_signal_age, change, expected):
    rows = minutes()
    for row in rows[-5:]:
        row.update(long_liq_usd=3, price_close=121)
        row.update(change)
    prior = Episode(AT - 90 * MINUTE, AT - age * MINUTE, 120, 125)
    last_signal = None if last_signal_age is None else AT - last_signal_age * MINUTE
    _, signal = evaluate(rows, HISTORY, prior, last_signal)
    assert (signal is not None) is expected


def test_in_episode_high_updates_even_when_climax_does_not():
    prior = Episode(AT - 90 * MINUTE, AT - MINUTE, 120, 125)
    episode, _ = evaluate(minutes(price_high=130), HISTORY, prior, None)
    assert episode == Episode(prior.episode_start, prior.climax_at, 120, 130)


@pytest.mark.parametrize("missing,expected", [(5, True), (6, False)])
def test_sparse_hour_window(missing, expected):
    rows = minutes()
    for row in rows:
        row.update(volume_usd=35, long_liq_usd=None, short_liq_usd=None)
    rows[-2].update(short_liq_usd=400, volume_usd=None)
    episode, _ = evaluate(rows[missing:], HISTORY, None, None)
    assert (episode is not None) is expected


@pytest.mark.parametrize(
    "missing,obi_missing,expected", [(1, 1, True), (1, 2, False), (2, 0, False)]
)
def test_sparse_flow_window(missing, obi_missing, expected):
    rows = minutes()
    for row in rows:
        row.update(short_liq_usd=None, long_liq_usd=None)
    for row in rows[-5:]:
        row.update(buy_volume_usd=None, sell_volume_usd=2)
    rows[-2]["buy_volume_usd"] = 1
    rows[-1]["sell_volume_usd"] = None
    rows[-1]["long_liq_usd"] = 100
    del rows[-5 : -5 + missing]
    for row in rows[-(5 - missing) :][:obi_missing]:
        row["obi_10bps"] = None
    prior = Episode(AT - 60 * MINUTE, AT - MINUTE, 400, 125)
    _, signal = evaluate(rows, HISTORY, prior, None)
    assert (signal is not None) is expected
    if signal is not None:
        assert signal[10] == pytest.approx(-0.2)
