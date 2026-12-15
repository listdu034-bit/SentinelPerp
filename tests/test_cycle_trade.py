"""Clock-free synthetic unit tests for backend.research.cycle_trade and CLI."""

from datetime import datetime, timezone
from itertools import product
from math import log

import pytest

from backend.features.hourly import HOUR
from backend.research.cycle_trade import (
    DAY,
    E2_FILL_DELAY,
    ENTRY_KINDS,
    EXIT_KINDS,
    FILTER_KINDS,
    GAP_END,
    GAP_START,
    MINUTE,
    Anchor,
    AnchorObservation,
    EntrySignal,
    Outcome,
    TradeRecord,
    apply_f1_library_filter,
    build_part_c_grid,
    candidate_pool,
    classify_cycle_type,
    cluster_bootstrap_quantiles,
    coin_oi,
    compute_features_at,
    compute_funding_variants,
    compute_outcome,
    draw_random_peers,
    evaluate_cycle_anchors,
    evaluate_holdout_verdict,
    evaluate_part_b,
    find_cycle_entries,
    find_e1_top_watch,
    find_e3_chip_switch,
    find_primary_anchor,
    find_secondary_anchor,
    merge_minute_rows,
    render_report,
    settlement_times,
    simulate_short_exit,
    sum_short_funding,
    summarize_part_a,
    summarize_part_c,
    touches_gap,
)
from backend.research.cycle_trade_cli import (
    QueryLimitExceeded,
    ThrottledReader,
    aligned_chunks,
    parse_args,
)

BASE = datetime(2026, 11, 16, 0, 0, tzinfo=timezone.utc)


def _hourly_bar(
    hour: datetime,
    close: float,
    *,
    high: float | None = None,
    low: float | None = None,
    volume_usd: float = 600.0,
    oi_usd: float = 1000.0,
    funding_avg: float = 0.0,
    funding_last: float | None = None,
    basis_avg: float = 0.0,
    long_liq_usd: float = 0.0,
    short_liq_usd: float = 0.0,
    account_ls_last: float = 1.0,
    minutes: int = 60,
) -> dict:
    return {
        "hour": hour,
        "open": close,
        "close": close,
        "high": close if high is None else high,
        "low": close if low is None else low,
        "volume_usd": volume_usd,
        "oi_usd": oi_usd,
        "funding_avg": funding_avg,
        "funding_last": funding_avg if funding_last is None else funding_last,
        "basis_avg": basis_avg,
        "long_liq_usd": long_liq_usd,
        "short_liq_usd": short_liq_usd,
        "account_ls_last": account_ls_last,
        "minutes": minutes,
        "funding_minutes": minutes,
        "basis_minutes": minutes,
    }


def _minute_bar(
    stamp: datetime,
    close: float,
    *,
    symbol: str = "AAA-USDT-SWAP",
    high: float | None = None,
    low: float | None = None,
    volume_usd: float = 10.0,
    oi_usd: float = 1000.0,
    account_ls_ratio: float = 1.0,
    long_liq_usd: float = 0.0,
    short_liq_usd: float = 0.0,
    funding_rate: float = 0.0,
    basis_mark_index_bps: float = 0.0,
    buy_volume_usd: float = 5.0,
    sell_volume_usd: float = 5.0,
    obi_10bps: float = 0.0,
) -> dict:
    return {
        "symbol": symbol,
        "time": stamp,
        "price_close": close,
        "price_high": close if high is None else high,
        "price_low": close if low is None else low,
        "volume_usd": volume_usd,
        "oi_usd": oi_usd,
        "account_ls_ratio": account_ls_ratio,
        "long_liq_usd": long_liq_usd,
        "short_liq_usd": short_liq_usd,
        "funding_rate": funding_rate,
        "basis_mark_index_bps": basis_mark_index_bps,
        "buy_volume_usd": buy_volume_usd,
        "sell_volume_usd": sell_volume_usd,
        "obi_10bps": obi_10bps,
    }


def test_primary_anchor_three_closed_hours_and_second_wave():
    start_at = BASE
    trigger_at = BASE + HOUR
    bars = [
        _hourly_bar(BASE, 104.0, high=105.0),
        _hourly_bar(BASE + HOUR, 145.0, high=150.0),
        _hourly_bar(BASE + 2 * HOUR, 144.0, high=148.0),
        _hourly_bar(BASE + 3 * HOUR, 143.0, high=149.0),
        # Equal high does not reset high_hour; bar 04:00 closes at 05:00.
        _hourly_bar(BASE + 4 * HOUR, 142.0, high=150.0),
        # Later second wave must not replace the first primary anchor.
        _hourly_bar(BASE + 6 * HOUR, 175.0, high=180.0),
    ]
    anchor = find_primary_anchor(bars, start_at, trigger_at)
    assert anchor == Anchor(
        kind="primary",
        time=BASE + 5 * HOUR,
        price=142.0,
        running_high=150.0,
        high_hour=BASE + HOUR,
    )


def test_primary_anchor_staircase_second_high_resets_clock():
    start_at = BASE
    trigger_at = BASE + HOUR
    bars = [
        _hourly_bar(BASE + HOUR, 118.0, high=120.0),
        _hourly_bar(BASE + 2 * HOUR, 117.0, high=119.0),
        _hourly_bar(BASE + 3 * HOUR, 116.0, high=118.0),
        # Staircase new high before 3 full closed hours elapse resets the clock.
        _hourly_bar(BASE + 4 * HOUR, 132.0, high=135.0),
        _hourly_bar(BASE + 5 * HOUR, 128.0, high=130.0),
        _hourly_bar(BASE + 6 * HOUR, 127.0, high=131.0),
        _hourly_bar(BASE + 7 * HOUR, 125.0, high=129.0),
    ]
    anchor = find_primary_anchor(bars, start_at, trigger_at)
    assert anchor == Anchor(
        kind="primary",
        time=BASE + 8 * HOUR,
        price=125.0,
        running_high=135.0,
        high_hour=BASE + 4 * HOUR,
    )


def test_primary_anchor_never_reached():
    bars = [
        _hourly_bar(BASE + HOUR, 120.0, high=125.0),
        _hourly_bar(BASE + 2 * HOUR, 122.0, high=124.0),
        _hourly_bar(BASE + 3 * HOUR, 121.0, high=123.0),
    ]
    assert find_primary_anchor(bars, BASE, BASE + HOUR) is None


def test_secondary_anchor_starts_at_trigger_plus_1h():
    start_at = BASE
    trigger_at = BASE + HOUR
    search_start = trigger_at + HOUR  # BASE + 2h
    bars = [
        _minute_bar(BASE + 30 * MINUTE, 100.0, high=100.0),
        _minute_bar(trigger_at + 10 * MINUTE, 145.0, high=150.0),
        # Pullback inside the trigger bar (< trigger_at + 1h): must NOT trigger!
        _minute_bar(trigger_at + 30 * MINUTE, 130.0, high=135.0),
        # At trigger_at + 1h: close 139 > 0.92 * 150 (=138) -> not yet.
        _minute_bar(search_start, 139.0, high=142.0),
        # Exact -8% from 150.0 at trigger_at + 1h + 1m -> triggers!
        _minute_bar(search_start + MINUTE, 138.0, high=140.0),
        _minute_bar(search_start + 2 * MINUTE, 120.0, high=130.0),
    ]
    anchor = find_secondary_anchor(bars, start_at, trigger_at)
    assert anchor == Anchor(
        kind="secondary",
        time=search_start + MINUTE,
        price=138.0,
        running_high=150.0,
        high_hour=BASE + HOUR,
    )


def test_features_at_t_coin_oi_and_no_future_rows_used():
    start_at = BASE + 10 * HOUR
    at = BASE + 12 * HOUR
    high_hour = BASE + 11 * HOUR
    pre_hourly = [
        _hourly_bar(BASE + 8 * HOUR, 100.0, volume_usd=600.0, minutes=60),
        _hourly_bar(BASE + 9 * HOUR, 100.0, volume_usd=600.0, minutes=60),
    ]
    # Coin OI: 1000/100 = 10.0 -> 1500/150 = 10.0 -> 1562.5/125 = 12.5 (+25%).
    window_minutes = [
        _minute_bar(
            start_at,
            100.0,
            volume_usd=30.0,
            oi_usd=1000.0,
            account_ls_ratio=2.0,
            short_liq_usd=100.0,
            long_liq_usd=10.0,
            funding_rate=0.0002,
            basis_mark_index_bps=10.0,
        ),
        _minute_bar(
            BASE + 11 * HOUR,
            150.0,
            volume_usd=30.0,
            oi_usd=1500.0,
            account_ls_ratio=1.5,
            short_liq_usd=50.0,
            long_liq_usd=20.0,
            funding_rate=0.0004,
            basis_mark_index_bps=20.0,
        ),
        _minute_bar(
            BASE + 11 * HOUR + 59 * MINUTE,
            125.0,
            volume_usd=30.0,
            oi_usd=1562.5,
            account_ls_ratio=1.0,
            short_liq_usd=50.0,
            long_liq_usd=20.0,
            funding_rate=0.0006,
            basis_mark_index_bps=30.0,
        ),
    ]
    clean = compute_features_at(
        start_at=start_at,
        start_price=100.0,
        at=at,
        running_high=150.0,
        high_hour=high_hour,
        pre_hourly_bars=pre_hourly,
        window_bars=window_minutes,
        bar_kind="minute",
        inclusive=False,
    )
    assert clean["rise_pct"] == pytest.approx(50.0)
    assert clean["hours_up"] == pytest.approx(1.0)
    assert clean["volume_x_pre"] == pytest.approx(3.0)
    assert clean["oi_change_pct"] == pytest.approx(25.0)
    assert clean["retail_change"] == pytest.approx(-0.5)
    assert clean["liquidation_log_ratio"] == pytest.approx(log(201.0) - log(51.0))
    assert clean["funding_bps"] == pytest.approx(4.0)
    assert clean["basis_bps"] == pytest.approx(20.0)
    assert classify_cycle_type(clean) == "squeeze"

    # Hourly coin OI removes pure price inflation: price 2x, oi_usd 2x -> 0% change.
    hourly_win = [
        _hourly_bar(start_at, 100.0, oi_usd=1000.0),
        _hourly_bar(BASE + 11 * HOUR, 200.0, oi_usd=2000.0),
    ]
    assert coin_oi(hourly_win[0], bar_kind="hourly") == pytest.approx(10.0)
    assert coin_oi(hourly_win[1], bar_kind="hourly") == pytest.approx(10.0)
    hourly_feats = compute_features_at(
        start_at=start_at,
        start_price=100.0,
        at=at,
        running_high=200.0,
        high_hour=high_hour,
        pre_hourly_bars=pre_hourly,
        window_bars=hourly_win,
        bar_kind="hourly",
    )
    assert hourly_feats["oi_change_pct"] == pytest.approx(0.0)

    # Mutate with extreme future bars at/after `at` and at/after `start_at` in pre.
    polluted_pre = [
        *pre_hourly,
        _hourly_bar(start_at, 999.0, volume_usd=9e9, minutes=60),
    ]
    polluted_win = [
        *window_minutes,
        _minute_bar(
            at,
            999.0,
            volume_usd=9e9,
            oi_usd=9e9,
            account_ls_ratio=99.0,
            short_liq_usd=0.0,
            long_liq_usd=9e9,
            funding_rate=-1.0,
            basis_mark_index_bps=-999.0,
        ),
        _minute_bar(at + HOUR, 1.0, volume_usd=9e9, oi_usd=1.0),
    ]
    with_future = compute_features_at(
        start_at=start_at,
        start_price=100.0,
        at=at,
        running_high=150.0,
        high_hour=high_hour,
        pre_hourly_bars=polluted_pre,
        window_bars=polluted_win,
        bar_kind="minute",
        inclusive=False,
    )
    assert with_future == clean

    new_money_feats = {
        "retail_start": 1.0,
        "retail_end": 1.2,
        "short_liq_usd": 100.0,
        "long_liq_usd": 10.0,
        "oi_change_pct": 20.0,
    }
    assert classify_cycle_type(new_money_feats) == "new_money"

    other_feats = {**new_money_feats, "oi_change_pct": 19.9}
    assert classify_cycle_type(other_feats) == "other"


def test_outcome_math_and_new_high_10_boundary():
    anchor_time = BASE + 8 * HOUR
    bars = [
        _hourly_bar(
            anchor_time + i * HOUR,
            95.0,
            high=105.0,
            low=90.0,
            funding_last=0.0001,
        )
        for i in range(72)
    ]
    # Exact 1.10 * running_high (1.10 * 110.0 = 121.0) triggers new_high_10.
    bars[10]["high"] = 121.0
    bars[20]["low"] = 75.0
    bars[-1]["close"] = 85.0

    outcome, status = compute_outcome(
        anchor_time=anchor_time,
        anchor_price=100.0,
        running_high=110.0,
        horizon_hours=72,
        bars=bars,
        bar_kind="hourly",
        data_end=anchor_time + 72 * HOUR,
    )
    assert status == "ok"
    assert outcome is not None
    assert outcome.max_further_rise == pytest.approx(0.21)
    assert outcome.new_high_10 is True
    assert outcome.max_fall == pytest.approx(-0.25)
    assert outcome.end_return == pytest.approx(-0.15)
    # 72h: 9 settlements at 8h, 18 settlements at 4h; +1bp >= -5bp so 2h_neg == 8h.
    assert outcome.short_funding == pytest.approx(0.0009)
    assert outcome.short_funding_4h == pytest.approx(0.0018)
    assert outcome.short_funding_2h_neg == pytest.approx(0.0009)
    assert outcome.missing_settlements == 0

    bars[10]["high"] = 120.9
    outcome2, status2 = compute_outcome(
        anchor_time=anchor_time,
        anchor_price=100.0,
        running_high=110.0,
        horizon_hours=72,
        bars=bars,
        bar_kind="hourly",
        data_end=anchor_time + 72 * HOUR,
    )
    assert status2 == "ok" and outcome2 is not None and outcome2.new_high_10 is False


def test_funding_sum_settlements_and_sensitivity():
    start = BASE + 8 * HOUR
    end = start + DAY
    assert settlement_times(start, end, interval_hours=8) == [
        BASE + 16 * HOUR,
        BASE + 24 * HOUR,
        BASE + 32 * HOUR,
    ]
    assert len(settlement_times(start, end, interval_hours=4)) == 6
    assert len(settlement_times(start, end, interval_hours=2)) == 12

    minutes = [
        # At start (08:00): strictly excluded from (start, end].
        _minute_bar(start, 100.0, funding_rate=0.0099),
        _minute_bar(BASE + 16 * HOUR, 100.0, funding_rate=0.0010),
        _minute_bar(BASE + 24 * HOUR, 100.0, funding_rate=-0.0025),
        _minute_bar(BASE + 32 * HOUR, 100.0, funding_rate=0.0005),
    ]
    total, missing = sum_short_funding(start, end, minute_bars=minutes)
    assert missing == 0
    assert total == pytest.approx(-0.0010)
    assert settlement_times(start - MINUTE, start) == [start]

    # Mildly negative funding (-2 bps >= -5 bps): 2h_neg stays on 8h base.
    mild_bars = [
        _minute_bar(start + h * HOUR, 100.0, funding_rate=-0.0002) for h in range(1, 25)
    ]
    f8, m8, f4, f2n, mean_bps = compute_funding_variants(
        start, end, minute_bars=mild_bars
    )
    assert m8 == 0
    assert mean_bps == pytest.approx(-2.0)
    assert f8 == pytest.approx(-0.0006)
    assert f4 == pytest.approx(-0.0012)
    assert f2n == pytest.approx(-0.0006)

    # Deeply negative funding (-10 bps < -5 bps): 2h_neg uses 2h settlements (12x).
    deep_bars = [
        _minute_bar(start + h * HOUR, 100.0, funding_rate=-0.0010) for h in range(1, 25)
    ]
    f8_d, _, f4_d, f2n_d, mean_bps_d = compute_funding_variants(
        start, end, minute_bars=deep_bars
    )
    assert mean_bps_d == pytest.approx(-10.0)
    assert f8_d == pytest.approx(-0.0030)
    assert f4_d == pytest.approx(-0.0060)
    assert f2n_d == pytest.approx(-0.0120)


def test_fill_rules_e2_plus_16m_and_e3_next_minute():
    start_at = BASE
    trigger_at = BASE + HOUR
    search_start = trigger_at + HOUR  # BASE + 2h
    hourly = [
        _hourly_bar(BASE - HOUR, 100.0),
        _hourly_bar(BASE, 100.0, high=100.0),
        _hourly_bar(BASE + HOUR, 130.0, high=140.0),
        _hourly_bar(BASE + 2 * HOUR, 128.0, high=135.0),
        _hourly_bar(BASE + 3 * HOUR, 127.0, high=134.0),
        _hourly_bar(BASE + 4 * HOUR, 126.0, high=133.0),
    ]
    # Primary anchor T = BASE + 5h -> E2 fills at T + 16m!
    # E3 chip switch triggers at search_start + 10m -> fills at +11m!
    sig_e3 = search_start + 10 * MINUTE
    e2_anchor_t = BASE + 5 * HOUR
    e2_fill_t = e2_anchor_t + E2_FILL_DELAY
    minutes = [
        _minute_bar(sig_e3 - 60 * MINUTE, 100.0, account_ls_ratio=1.0),
        _minute_bar(start_at, 100.0, high=100.0, oi_usd=1000.0, account_ls_ratio=1.0),
        # Peak coin OI: 1300 / 130 = 10.0
        _minute_bar(trigger_at, 130.0, high=140.0, oi_usd=1300.0, account_ls_ratio=1.0),
        # Drop coin OI to 1187.5 / 125 = 9.5 (<= 0.95 * 10.0) at sig_e3
        _minute_bar(sig_e3, 125.0, high=126.0, oi_usd=1187.5, account_ls_ratio=1.2),
        # Fill minute for E3 is sig_e3 + 1m; price differs from sig_e3 close.
        _minute_bar(
            sig_e3 + MINUTE, 120.0, high=121.0, oi_usd=1140.0, account_ls_ratio=1.2
        ),
        _minute_bar(e2_anchor_t, 126.0, high=127.0),
        # Fill minute for E2 is T + 16m; price differs from T close.
        _minute_bar(e2_fill_t, 122.0, high=123.0),
    ]
    cycle = {
        "id": 1,
        "symbol": "AAA-USDT-SWAP",
        "start_at": start_at,
        "start_price": 100.0,
        "trigger_at": trigger_at,
    }
    entries, _ = find_cycle_entries(cycle, hourly, minutes)
    assert entries["E2_pause"].signal_time == e2_anchor_t
    assert entries["E2_pause"].fill_minute == e2_fill_t
    assert entries["E3_chip_switch"].signal_time == sig_e3
    assert entries["E3_chip_switch"].fill_minute == sig_e3 + MINUTE

    # Confirm E3 enters at sig_e3 + 1m (120.0) and E2 enters at T + 16m (122.0).
    path = [
        *minutes,
        _minute_bar(sig_e3 + MINUTE + 48 * HOUR, 108.0),
        _minute_bar(e2_fill_t + 48 * HOUR, 109.8),
    ]
    sim_e3, st_e3 = simulate_short_exit(
        fill_minute=entries["E3_chip_switch"].fill_minute,
        exit_kind="X2_time48h",
        minute_bars=path,
    )
    assert st_e3 == "ok" and sim_e3 is not None
    assert sim_e3["entry_price"] == pytest.approx(120.0)
    assert sim_e3["net_return"] == pytest.approx(0.10 - 0.003)

    sim_e2, st_e2 = simulate_short_exit(
        fill_minute=entries["E2_pause"].fill_minute,
        exit_kind="X2_time48h",
        minute_bars=path,
    )
    assert st_e2 == "ok" and sim_e2 is not None
    assert sim_e2["entry_price"] == pytest.approx(122.0)
    assert sim_e2["net_return"] == pytest.approx(0.10 - 0.003)


def test_bracket_first_touch_sl_tp_both_in_one_bar_and_time_exit():
    fill = BASE + 9 * HOUR
    end = fill + 48 * HOUR

    # Case A: SL hit (+5%)
    bars_sl = [
        _minute_bar(fill, 100.0),
        _minute_bar(fill + MINUTE, 104.0, high=105.0, low=98.0),
        _minute_bar(end, 85.0),
    ]
    sim_sl, st_sl = simulate_short_exit(
        fill_minute=fill, exit_kind="X1_bracket", minute_bars=bars_sl
    )
    assert st_sl == "ok" and sim_sl is not None
    assert sim_sl["exit_reason"] == "sl"
    assert sim_sl["exit_price"] == pytest.approx(105.0)
    assert sim_sl["net_return"] == pytest.approx(-0.053)

    # Case B: TP hit (-10%)
    bars_tp = [
        _minute_bar(fill, 100.0),
        _minute_bar(fill + MINUTE, 92.0, high=102.0, low=90.0),
        _minute_bar(end, 110.0),
    ]
    sim_tp, st_tp = simulate_short_exit(
        fill_minute=fill, exit_kind="X1_bracket", minute_bars=bars_tp
    )
    assert st_tp == "ok" and sim_tp is not None
    assert sim_tp["exit_reason"] == "tp"
    assert sim_tp["exit_price"] == pytest.approx(90.0)
    assert sim_tp["net_return"] == pytest.approx(0.097)

    # Case C: Both SL and TP hit in the same bar -> stop wins.
    bars_both = [
        _minute_bar(fill, 100.0),
        _minute_bar(fill + MINUTE, 95.0, high=106.0, low=88.0),
        _minute_bar(end, 85.0),
    ]
    sim_both, st_both = simulate_short_exit(
        fill_minute=fill, exit_kind="X1_bracket", minute_bars=bars_both
    )
    assert st_both == "ok" and sim_both is not None
    assert sim_both["exit_reason"] == "sl"
    assert sim_both["exit_price"] == pytest.approx(105.0)

    # Case D: Neither hit -> 48h time exit, with funding sensitivity outputs.
    bars_time = [
        _minute_bar(fill, 100.0, funding_rate=-0.0010),
        _minute_bar(BASE + 12 * HOUR, 99.0, funding_rate=-0.0010),
        _minute_bar(BASE + 14 * HOUR, 99.0, funding_rate=-0.0010),
        _minute_bar(BASE + 16 * HOUR, 98.0, funding_rate=-0.0010),
        _minute_bar(end, 94.0, high=96.0, low=93.0, funding_rate=-0.0010),
    ]
    sim_t, st_t = simulate_short_exit(
        fill_minute=fill, exit_kind="X1_bracket", minute_bars=bars_time
    )
    assert st_t == "ok" and sim_t is not None
    assert sim_t["exit_reason"] == "time"
    assert sim_t["exit_price"] == pytest.approx(94.0)
    # 8h hits 16:00 (-0.001); 4h hits 12:00 & 16:00 (-0.002); 2h hits 12,14,16 (-0.003).
    assert sim_t["funding"] == pytest.approx(-0.0010)
    assert sim_t["funding_4h"] == pytest.approx(-0.0020)
    assert sim_t["funding_2h_neg"] == pytest.approx(-0.0030)
    assert sim_t["net_return"] == pytest.approx(0.06 - 0.003 - 0.0010)
    assert sim_t["net_return_4h"] == pytest.approx(0.06 - 0.003 - 0.0020)
    assert sim_t["net_return_2h_neg"] == pytest.approx(0.06 - 0.003 - 0.0030)

    # Case E: X2 ignores intermediate spike above SL and exits at 48h close.
    bars_x2 = [
        _minute_bar(fill, 100.0),
        _minute_bar(fill + MINUTE, 115.0, high=120.0, low=100.0),
        _minute_bar(end, 80.0),
    ]
    sim_x2, st_x2 = simulate_short_exit(
        fill_minute=fill, exit_kind="X2_time48h", minute_bars=bars_x2
    )
    assert st_x2 == "ok" and sim_x2 is not None
    assert sim_x2["exit_reason"] == "time"
    assert sim_x2["net_return"] == pytest.approx(0.20 - 0.003)


def test_e1_top_watch_and_e3_coin_oi_start_at_trigger_plus_1h():
    # Build 130 prior hourly bars for top_watch baseline (needs >= 120).
    trigger_at = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
    search_start = trigger_at + HOUR  # 13:00
    start_at = trigger_at - HOUR
    hourly = [
        _hourly_bar(
            search_start - i * HOUR,
            100.0,
            high=102.0,
            low=100.0,
            volume_usd=60.0,
        )
        for i in range(1, 131)
    ]
    climax_at = search_start + 10 * MINUTE
    minutes = [
        _minute_bar(
            climax_at - i * MINUTE,
            125.0,
            high=125.0,
            low=115.0,
            volume_usd=30.0,
            short_liq_usd=2.0,
            long_liq_usd=1.0,
            buy_volume_usd=2.0,
            sell_volume_usd=1.0,
            obi_10bps=0.2,
        )
        for i in reversed(range(60))
    ]
    for offset in range(1, 6):
        minutes.append(
            _minute_bar(
                climax_at + offset * MINUTE,
                121.0,
                high=121.5,
                low=120.5,
                volume_usd=10.0,
                short_liq_usd=0.0,
                long_liq_usd=5.0,
                buy_volume_usd=1.0,
                sell_volume_usd=3.0,
                obi_10bps=-0.25,
            )
        )
    e1 = find_e1_top_watch(minutes, hourly, start_at, trigger_at)
    assert e1 is not None
    assert search_start <= e1 <= climax_at + 5 * MINUTE

    # E3 uses coin OI (oi_usd / price_close) and starts at trigger_at + 1h.
    e3_bars = [
        _minute_bar(trigger_at - 30 * MINUTE, 100.0, account_ls_ratio=1.0),
        _minute_bar(search_start - 50 * MINUTE, 100.0, account_ls_ratio=1.0),
        _minute_bar(search_start - 49 * MINUTE, 100.0, account_ls_ratio=1.0),
        _minute_bar(start_at, 100.0, high=100.0, oi_usd=1000.0, account_ls_ratio=1.0),
        # Peak coin OI: 1500 / 150 = 10.0 coins.
        _minute_bar(trigger_at, 150.0, high=150.0, oi_usd=1500.0, account_ls_ratio=1.0),
        # Before trigger_at + 1h: even though coin OI drops to 8.0, must NOT fire!
        _minute_bar(
            trigger_at + 30 * MINUTE,
            120.0,
            high=125.0,
            oi_usd=960.0,
            account_ls_ratio=1.5,
        ),
        # After trigger_at + 1h: USD OI drops -20% (1200 vs 1500), but coin OI
        # stays 1200 / 120 = 10.0 -> must NOT fire under coin-unit OI!
        _minute_bar(
            search_start + 10 * MINUTE,
            120.0,
            high=125.0,
            oi_usd=1200.0,
            account_ls_ratio=1.3,
        ),
        # Next minute: coin OI drops to 1140 / 120 = 9.5 <= 0.95 * 10.0 -> FIRES!
        _minute_bar(
            search_start + 11 * MINUTE,
            120.0,
            high=122.0,
            oi_usd=1140.0,
            account_ls_ratio=1.3,
        ),
    ]
    expected_e3 = search_start + 11 * MINUTE
    assert find_e3_chip_switch(e3_bars, start_at, trigger_at) == expected_e3


def _make_primary_obs(
    cycle_id: int,
    symbol: str,
    start_at: datetime,
    anchor_time: datetime,
    *,
    rise_pct: float = 60.0,
    hours_up: float = 10.0,
    volume_x_pre: float = 5.0,
    oi_change_pct: float = 25.0,
    retail_change: float = -0.1,
    liq_ratio: float = 2.0,
    funding_bps: float = 3.0,
    basis_bps: float = 15.0,
    max_fall: float = -0.20,
    new_high_10: bool = False,
) -> AnchorObservation:
    feats = {
        "rise_pct": rise_pct,
        "hours_up": hours_up,
        "volume_x_pre": volume_x_pre,
        "oi_change_pct": oi_change_pct,
        "retail_change": retail_change,
        "liquidation_log_ratio": liq_ratio,
        "funding_bps": funding_bps,
        "basis_bps": basis_bps,
        "retail_start": 1.0,
        "retail_end": 1.0 + retail_change,
        "short_liq_usd": 100.0,
        "long_liq_usd": 10.0,
    }
    out = Outcome(
        horizon_hours=168,
        max_further_rise=0.20 if new_high_10 else 0.02,
        new_high_10=new_high_10,
        max_fall=max_fall,
        end_return=-0.10,
        short_funding=0.001,
    )
    return AnchorObservation(
        cycle_id=cycle_id,
        symbol=symbol,
        start_at=start_at,
        trigger_at=start_at + HOUR,
        anchor_kind="primary",
        anchor=Anchor("primary", anchor_time, 100.0, 110.0, start_at + HOUR),
        anchor_status="ok",
        features=feats,
        cycle_type=classify_cycle_type(feats),
        outcome_72h=out,
        status_72h="ok",
        outcome_7d=out,
        status_7d="ok",
    )


def test_pool_cutoff_and_same_symbol_overlap_exclusion():
    target_start = datetime(2026, 12, 5, 0, 0, tzinfo=timezone.utc)
    target_at = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)

    c_ok = _make_primary_obs(
        1,
        "BBB-USDT-SWAP",
        datetime(2026, 11, 28, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc),
    )
    c_future = _make_primary_obs(
        2,
        "CCC-USDT-SWAP",
        datetime(2026, 11, 28, 1, 0, tzinfo=timezone.utc),
        datetime(2026, 11, 28, 13, 0, tzinfo=timezone.utc),
    )
    c_overlap = _make_primary_obs(
        3,
        "AAA-USDT-SWAP",
        datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc),
    )
    c_same_clean = _make_primary_obs(
        4,
        "AAA-USDT-SWAP",
        datetime(2026, 11, 20, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 11, 21, 0, 0, tzinfo=timezone.utc),
    )
    pool = candidate_pool(
        target_cycle_id=99,
        target_symbol="AAA-USDT-SWAP",
        target_start_at=target_start,
        at=target_at,
        primary_observations=[c_ok, c_future, c_overlap, c_same_clean],
    )
    assert [obs.cycle_id for obs in pool] == [1, 4]


def test_part_b_matcher_small_pool_skip_and_models():
    obs: list[AnchorObservation] = []
    for i in range(21):
        t = datetime(2026, 11, 15, 0, 0, tzinfo=timezone.utc) + i * 2 * HOUR
        obs.append(
            _make_primary_obs(
                i + 1,
                f"SYM{i}-USDT-SWAP",
                t - 4 * HOUR,
                t,
                rise_pct=40.0 + (i % 3) * 35.0,
                hours_up=4.0 + i,
                volume_x_pre=2.0 + i * 0.5,
                oi_change_pct=10.0 + i * 2.0,
                retail_change=-0.2 + i * 0.02,
                liq_ratio=0.5 + i * 0.2,
                funding_bps=1.0 + i * 0.3,
                basis_bps=5.0 + i,
                max_fall=-0.10 - (i % 5) * 0.05,
                new_high_10=(i % 3 == 0),
            )
        )
    for j in range(4):
        t = datetime(2026, 12, 2, 0, 0, tzinfo=timezone.utc) + j * DAY
        obs.append(
            _make_primary_obs(
                100 + j,
                f"HOLD{j}-USDT-SWAP",
                t - 4 * HOUR,
                t,
                rise_pct=65.0 + j * 10.0,
                hours_up=8.0 + j,
                volume_x_pre=5.0 + j,
                oi_change_pct=25.0 + j,
                retail_change=-0.05,
                liq_ratio=2.0 + j * 0.1,
                funding_bps=3.0,
                basis_bps=12.0,
                max_fall=-0.22,
                new_high_10=(j == 0),
            )
        )
    res = evaluate_part_b(obs, n_resamples=200)
    assert res["skipped_small_pool"] == 21
    assert len(res["predictions"]) == 4
    holdout_metrics = [row for row in res["metrics"] if row.split == "holdout"]
    assert len(holdout_metrics) == 10
    for row in holdout_metrics:
        assert row.n == 4
        assert row.mae is not None and row.brier is not None
        assert row.mae_diff_ci_low is not None and row.mae_diff_ci_high is not None


def test_f1_library_filter_and_small_pool_fallback():
    entry_time = datetime(2026, 12, 5, 0, 0, tzinfo=timezone.utc)
    entry = EntrySignal(
        cycle_id=500,
        symbol="TARGET-USDT-SWAP",
        start_at=entry_time - 4 * HOUR,
        trigger_at=entry_time - 3 * HOUR,
        entry_kind="E2_pause",
        signal_time=entry_time,
        fill_minute=entry_time + E2_FILL_DELAY,
        features_at_entry={
            "rise_pct": 80.0,
            "hours_up": 10.0,
            "volume_x_pre": 5.0,
            "oi_change_pct": 30.0,
            "retail_change": -0.1,
            "liquidation_log_ratio": 2.0,
        },
    )

    small_pool = [
        _make_primary_obs(
            i + 1,
            f"S{i}-USDT-SWAP",
            datetime(2026, 11, 16, 0, 0, tzinfo=timezone.utc),
            datetime(2026, 11, 16, 4, 0, tzinfo=timezone.utc),
            new_high_10=True,
        )
        for i in range(10)
    ]
    assert apply_f1_library_filter(entry, small_pool) == (True, 10, True)

    big_pool = [
        _make_primary_obs(
            i + 1,
            f"P{i}-USDT-SWAP",
            datetime(2026, 11, 16, 0, 0, tzinfo=timezone.utc),
            datetime(2026, 11, 16, 4, 0, tzinfo=timezone.utc),
            rise_pct=80.0 if i < 3 else 20.0 + i,
            hours_up=10.0 if i < 3 else 1.0 + i,
            volume_x_pre=5.0 if i < 3 else 1.0 + i,
            oi_change_pct=30.0 if i < 3 else -10.0 - i,
            retail_change=-0.1 if i < 3 else 0.5 + i * 0.05,
            liq_ratio=2.0 if i < 3 else -2.0 - i * 0.1,
            new_high_10=(i in (0, 1)),
        )
        for i in range(22)
    ]
    assert apply_f1_library_filter(entry, big_pool) == (False, 22, False)

    big_pool_ok = [
        _make_primary_obs(
            obs.cycle_id,
            obs.symbol,
            obs.start_at,
            obs.anchor.time,
            rise_pct=obs.features["rise_pct"],
            hours_up=obs.features["hours_up"],
            volume_x_pre=obs.features["volume_x_pre"],
            oi_change_pct=obs.features["oi_change_pct"],
            retail_change=obs.features["retail_change"],
            liq_ratio=obs.features["liquidation_log_ratio"],
            new_high_10=(obs.cycle_id == 1),
        )
        for obs in big_pool
    ]
    assert apply_f1_library_filter(entry, big_pool_ok) == (True, 22, False)


def test_twelve_variant_grid_shape_and_btc_eth_excluded():
    explore_fill = datetime(2026, 11, 20, 10, 16, tzinfo=timezone.utc)
    holdout_fill = datetime(2026, 12, 4, 10, 16, tzinfo=timezone.utc)
    symbols = [
        "AAA-USDT-SWAP",
        "BBB-USDT-SWAP",
        "CCC-USDT-SWAP",
        "BTC-USDT-SWAP",
        "ETH-USDT-SWAP",
    ]

    minutes_by_sym = {}
    for sym in symbols:
        # AAA wins (+10%), BBB/CCC flat (0%), BTC/ETH crash (-50%) to prove exclusion.
        if sym == "AAA-USDT-SWAP":
            end_px = 90.0
        elif sym in ("BTC-USDT-SWAP", "ETH-USDT-SWAP"):
            end_px = 50.0
        else:
            end_px = 100.0
        minutes_by_sym[sym] = [
            _minute_bar(explore_fill, 100.0, symbol=sym),
            _minute_bar(explore_fill + 48 * HOUR, end_px, symbol=sym),
            _minute_bar(holdout_fill, 100.0, symbol=sym),
            _minute_bar(holdout_fill + 48 * HOUR, end_px, symbol=sym),
        ]

    entries = [
        {
            "E2_pause": EntrySignal(
                1,
                "AAA-USDT-SWAP",
                explore_fill - 4 * HOUR,
                explore_fill - 3 * HOUR,
                "E2_pause",
                explore_fill - E2_FILL_DELAY,
                explore_fill,
                {},
            )
        },
        {
            "E2_pause": EntrySignal(
                2,
                "AAA-USDT-SWAP",
                holdout_fill - 4 * HOUR,
                holdout_fill - 3 * HOUR,
                "E2_pause",
                holdout_fill - E2_FILL_DELAY,
                holdout_fill,
                {},
            )
        },
    ]
    grid = build_part_c_grid(
        entries,
        minutes_by_sym,
        {sym: [] for sym in symbols},
        primary_observations=[],
        n_resamples=200,
    )
    summaries = grid["summaries"]
    assert len(summaries) == 24
    expected_keys = set(product(ENTRY_KINDS, EXIT_KINDS, FILTER_KINDS))
    for split in ("explore", "holdout"):
        split_keys = {
            (row.entry_kind, row.exit_kind, row.filter_kind)
            for row in summaries
            if row.split == split
        }
        assert split_keys == expected_keys

    # Random peers exclude BTC-USDT-SWAP and ETH-USDT-SWAP and are deterministic.
    peers_a = draw_random_peers("AAA-USDT-SWAP", holdout_fill, symbols)
    peers_b = draw_random_peers("AAA-USDT-SWAP", holdout_fill, symbols)
    assert peers_a == peers_b
    assert set(peers_a) == {"BBB-USDT-SWAP", "CCC-USDT-SWAP"}
    # Because BTC/ETH were excluded, random baseline is flat (-0.3% cost only).
    for trade in grid["trades"]:
        assert trade.random_baseline_return == pytest.approx(-0.003)


def test_cluster_bootstrap_pools_trades_across_days():
    d1 = datetime(2026, 12, 1, tzinfo=timezone.utc).date()
    d2 = datetime(2026, 12, 2, tzinfo=timezone.utc).date()
    # Day 1 has 1 trade (+0.10); Day 2 has 9 trades (0.0).
    # Possible pooled means for 2 drawn days: {0.10, 0.01, 0.00} (median is 0.01!).
    day_vals = [(d1, 0.10), *((d2, 0.0) for _ in range(9))]
    qs = cluster_bootstrap_quantiles(day_vals, [2.5, 50.0, 97.5], n_resamples=2000)
    assert qs is not None
    assert qs[0] == pytest.approx(0.0)
    assert qs[1] == pytest.approx(0.01)
    assert qs[2] == pytest.approx(0.10)


def _make_trade(
    cycle_id: int,
    fill: datetime,
    *,
    filter_kind: str = "F0_none",
    split: str = "holdout",
    net_return: float = 0.05,
    random_ret: float = 0.0,
) -> TradeRecord:
    return TradeRecord(
        cycle_id=cycle_id,
        symbol=f"S{cycle_id}-USDT-SWAP",
        entry_kind="E2_pause",
        exit_kind="X1_bracket",
        filter_kind=filter_kind,
        split=split,
        signal_time=fill - E2_FILL_DELAY,
        fill_minute=fill,
        entry_price=100.0,
        exit_time=fill + HOUR,
        exit_price=100.0 * (1.0 - net_return),
        exit_reason="tp" if net_return > 0 else "sl",
        gross_return=net_return + 0.003,
        cost=0.003,
        funding=0.0,
        net_return=net_return,
        pool_size=25,
        small_pool=False,
        random_baseline_return=random_ret,
        funding_4h=0.0,
        net_return_4h=net_return,
        funding_2h_neg=0.0,
        net_return_2h_neg=net_return,
    )


def test_holdout_three_tier_verdict_and_f1_f0_pairing():
    # Direct unit checks of all three tiers.
    base_kwargs = {
        "n": 20,
        "n_days": 5,
        "mean_ret": 0.04,
        "raw_ci95_low": 0.01,
        "raw_ci80_low": 0.02,
        "excess_random_mean": 0.03,
        "excess_ci95_low": 0.005,
        "excess_ci80_low": 0.015,
        "is_filtered": False,
    }
    assert evaluate_holdout_verdict(**base_kwargs) == "PASS"
    # Only 19 trades (< 20) -> cannot PASS, drops to INCONCLUSIVE if 80% CI > 0.
    assert evaluate_holdout_verdict(**{**base_kwargs, "n": 19}) == "INCONCLUSIVE"
    # Only 4 UTC days (< 5) -> cannot PASS, drops to INCONCLUSIVE.
    assert evaluate_holdout_verdict(**{**base_kwargs, "n_days": 4}) == "INCONCLUSIVE"
    # 95% CI crosses 0 but 80% CI > 0 and beats random -> INCONCLUSIVE.
    inc_kwargs = {
        **base_kwargs,
        "n": 25,
        "n_days": 8,
        "raw_ci95_low": -0.005,
        "excess_ci95_low": -0.002,
    }
    assert evaluate_holdout_verdict(**inc_kwargs) == "INCONCLUSIVE"
    # Negative excess vs random -> FAIL even if raw mean > 0.
    fail_kwargs = {
        **base_kwargs,
        "excess_random_mean": -0.01,
        "excess_ci95_low": -0.03,
        "excess_ci80_low": -0.02,
    }
    assert evaluate_holdout_verdict(**fail_kwargs) == "FAIL"

    # End-to-end summarize_part_c: 25 trades across 5 UTC days (5/day).
    # F0 has 4 winners (+0.08) and 1 loser (-0.05) per day => F0 mean +0.054.
    # F1 filters out the 1 loser per day => 20 trades across 5 days, mean +0.08.
    # F0 PASSes on its own AND F1 PASSes because paired F1 - F0 > 0 on every day!
    trades: list[TradeRecord] = []
    cid = 1
    for day_idx in range(5):
        day_base = datetime(2026, 12, 1 + day_idx, 6, 0, tzinfo=timezone.utc)
        for slot in range(5):
            fill = day_base + slot * HOUR
            ret = -0.05 if slot == 0 else 0.08
            trades.append(_make_trade(cid, fill, filter_kind="F0_none", net_return=ret))
            if slot != 0:
                trades.append(
                    _make_trade(cid, fill, filter_kind="F1_library", net_return=ret)
                )
            cid += 1

    summaries = summarize_part_c(trades, n_resamples=500)
    by_key = {(s.entry_kind, s.exit_kind, s.filter_kind, s.split): s for s in summaries}
    f0_row = by_key[("E2_pause", "X1_bracket", "F0_none", "holdout")]
    f1_row = by_key[("E2_pause", "X1_bracket", "F1_library", "holdout")]
    assert f0_row.n == 25 and f0_row.n_days == 5
    assert f0_row.verdict == "PASS" and f0_row.passed is True
    assert f0_row.bonferroni_pass is True
    assert f1_row.n == 20 and f1_row.n_days == 5
    assert f1_row.f1_f0_mean == pytest.approx(0.08 - 0.054)
    assert f1_row.f1_f0_ci_low is not None and f1_row.f1_f0_ci_low > 0
    assert f1_row.verdict == "PASS" and f1_row.passed is True

    # If F1 drops NO trades (identical to F0), F0 PASSes while F1 cannot PASS.
    same_trades = [t for t in trades if t.filter_kind == "F0_none"]
    same_trades.extend(
        _make_trade(
            t.cycle_id,
            t.fill_minute,
            filter_kind="F1_library",
            net_return=t.net_return,
        )
        for t in same_trades
    )
    same_sum = summarize_part_c(same_trades, n_resamples=300)
    same_map = {
        (s.entry_kind, s.exit_kind, s.filter_kind, s.split): s for s in same_sum
    }
    assert same_map[("E2_pause", "X1_bracket", "F0_none", "holdout")].verdict == "PASS"
    f1_same = same_map[("E2_pause", "X1_bracket", "F1_library", "holdout")]
    assert f1_same.f1_f0_ci_low == pytest.approx(0.0)
    assert f1_same.verdict == "INCONCLUSIVE" and f1_same.passed is False


def test_gap_skipping_anchors_outcomes_and_trades():
    assert touches_gap(GAP_START - HOUR, GAP_START - MINUTE) is False
    assert touches_gap(GAP_START - HOUR, GAP_START) is True
    assert touches_gap(GAP_END, GAP_END + HOUR) is True
    assert touches_gap(GAP_END + MINUTE, GAP_END + HOUR) is False

    start_gap = datetime(2026, 11, 12, 8, 0, tzinfo=timezone.utc)
    trigger_gap = datetime(2026, 11, 12, 9, 0, tzinfo=timezone.utc)
    after_gap = datetime(2026, 11, 14, 4, 0, tzinfo=timezone.utc)
    gap_hourly = [
        _hourly_bar(start_gap, 100.0, high=100.0),
        _hourly_bar(trigger_gap, 130.0, high=140.0),
        _hourly_bar(after_gap, 120.0, high=125.0),
    ]
    gap_cycle = {
        "id": 1,
        "symbol": "GAP-USDT-SWAP",
        "start_at": start_gap,
        "start_price": 100.0,
        "trigger_at": trigger_gap,
    }
    p_gap, _ = evaluate_cycle_anchors(gap_cycle, gap_hourly, [])
    assert p_gap.anchor_status == "gap_skipped"
    assert p_gap.status_72h == "gap_skipped"
    assert p_gap.status_7d == "gap_skipped"

    start_nov8 = datetime(2026, 11, 7, 20, 0, tzinfo=timezone.utc)
    trigger_nov8 = datetime(2026, 11, 7, 21, 0, tzinfo=timezone.utc)
    nov8_hourly = [
        _hourly_bar(start_nov8 - HOUR, 100.0),
        _hourly_bar(start_nov8, 100.0, high=100.0),
        _hourly_bar(trigger_nov8, 130.0, high=140.0),
        _hourly_bar(trigger_nov8 + HOUR, 129.0, high=135.0),
        _hourly_bar(trigger_nov8 + 2 * HOUR, 128.0, high=134.0),
        _hourly_bar(trigger_nov8 + 3 * HOUR, 127.0, high=133.0),
    ]
    anchor_t = trigger_nov8 + 4 * HOUR
    for h in range(72):
        nov8_hourly.append(
            _hourly_bar(anchor_t + h * HOUR, 110.0, high=120.0, low=105.0)
        )
    nov8_cycle = {
        "id": 2,
        "symbol": "NOV8-USDT-SWAP",
        "start_at": start_nov8,
        "start_price": 100.0,
        "trigger_at": trigger_nov8,
    }
    p_nov8, _ = evaluate_cycle_anchors(
        nov8_cycle,
        nov8_hourly,
        [],
        data_end=datetime(2026, 12, 15, 0, 0, tzinfo=timezone.utc),
    )
    assert p_nov8.anchor_status == "ok"
    assert p_nov8.status_72h == "ok"
    assert p_nov8.status_7d == "gap_skipped"

    part_a = summarize_part_a([p_gap, p_nov8])
    assert part_a["counts"]["primary"]["anchor_gap_skipped"] == 1
    assert part_a["counts"]["primary"]["gap_skipped_7d"] == 2

    fill_before_gap = datetime(2026, 11, 11, 0, 0, tzinfo=timezone.utc)
    sim, status = simulate_short_exit(
        fill_minute=fill_before_gap,
        exit_kind="X1_bracket",
        minute_bars=[
            _minute_bar(fill_before_gap, 100.0),
            _minute_bar(fill_before_gap + 48 * HOUR, 90.0),
        ],
    )
    assert sim is None and status == "gap_skipped"


def test_merge_minute_rows_dedups_and_prefers_primary():
    t1 = BASE
    t2 = BASE + MINUTE
    t3 = BASE + 2 * MINUTE
    primary = [_minute_bar(t2, 111.0), _minute_bar(t1, 101.0)]
    fallback = [_minute_bar(t2, 999.0), _minute_bar(t3, 120.0)]
    merged = merge_minute_rows(primary, fallback)
    assert [row["time"] for row in merged] == [t1, t2, t3]
    # Overlap at t2 keeps primary (library_cycle_minutes) row.
    assert merged[1]["price_close"] == pytest.approx(111.0)


async def test_throttled_reader_cycle_first_chunk_cache_and_max_queries():
    calls: list[tuple[str, tuple]] = []
    t0 = datetime(2026, 11, 16, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + MINUTE
    t2 = t0 + 2 * MINUTE

    class FakeDB:
        async def fetch(self, sql: str, *args):
            calls.append((sql, args))
            if "FROM library_cycle_minutes" in sql:
                return [_minute_bar(t1, 101.0)]
            if "FROM market_features_1m" in sql:
                return [
                    _minute_bar(t0, 100.0),
                    _minute_bar(t1, 999.0),
                    _minute_bar(t2, 102.0),
                ]
            return []

    reader = ThrottledReader(
        FakeDB(),
        data_end=t0 + 10 * DAY,
        max_queries=3,
        query_sleep=0.0,
    )
    # 1) Cycle read hits library_cycle_minutes (q1), then 1 aligned 7d chunk of
    #    market_features_1m for t0 (q2), then t2 is a CACHE HIT on the same chunk!
    rows = await reader.fetch_cycle_and_market_minutes(7, "AAA-USDT-SWAP", t0, t2)
    assert [r["time"] for r in rows] == [t0, t1, t2]
    assert rows[1]["price_close"] == pytest.approx(101.0)
    assert reader.query_count == 2
    assert reader.cache_hits == 1

    # 2) Peer read on the same (symbol, 7d chunk) reuses the cached full chunk!
    peer_rows = await reader.fetch_market_minutes(
        "AAA-USDT-SWAP", t0, t2, peer_only=True
    )
    assert len(peer_rows) == 3
    assert reader.query_count == 2
    assert reader.cache_hits == 2

    # 3) Third query (different symbol) succeeds, fourth hits --max-queries guard.
    await reader.fetch_market_minutes("BBB-USDT-SWAP", t0, t2, peer_only=True)
    assert reader.query_count == 3
    with pytest.raises(QueryLimitExceeded):
        await reader.fetch_market_minutes("CCC-USDT-SWAP", t0, t2, peer_only=True)

    # Check aligned_chunks and CLI flag defaults.
    chunks = aligned_chunks(t0, t0 + 10 * DAY)
    assert len(chunks) == 2
    parsed = parse_args(["--out", "/tmp/out"])
    assert parsed.max_queries == 3000
    assert parsed.query_sleep == pytest.approx(0.2)


def test_render_report_includes_required_caveats_and_tiers():
    part_a = summarize_part_a([])
    part_b = evaluate_part_b([], n_resamples=100)
    summaries = summarize_part_c([], n_resamples=100)
    md = render_report(
        part_a=part_a,
        part_b=part_b,
        part_c_summaries=summaries,
        part_c_skips={"E1_top_watch_X1_bracket_gap_skipped": 2},
        total_cycles=256,
        symbol_count=90,
        data_end=datetime(2026, 12, 16, 0, 0, tzinfo=timezone.utc),
    )
    assert "FAIL" in md
    assert "trigger_at + 1h16m" in md
    assert "not stored" in md
    assert "Mean 4h" in md and "Mean <-5bps 2h" in md
    assert "Bonf12" in md
    assert "BTC-USDT-SWAP" in md and "ETH-USDT-SWAP" in md
    assert "2026-11-12" in md and "2026-11-14" in md
    assert "16-day" in md
    assert "2026-12-04/05" in md
    assert "256" in md
