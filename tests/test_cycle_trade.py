"""Clock-free synthetic unit tests for backend.research.cycle_trade and CLI."""

from collections.abc import Mapping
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
    MINUTE_FILL_DELAY,
    SIGNAL_START_DELAY,
    Anchor,
    AnchorObservation,
    EntrySignal,
    Outcome,
    TradeRecord,
    apply_f1_library_filter,
    audit_e1_against_live,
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
    latest_available_hour,
    merge_minute_rows,
    render_report,
    settlement_times,
    simulate_short_exit,
    sum_short_funding,
    summarize_late_liquidations,
    summarize_part_a,
    summarize_part_c,
    touches_gap,
)
from backend.research.cycle_trade_cli import (
    CYCLES_SQL,
    MinuteRow,
    PeerMinuteRow,
    QueryLimitExceeded,
    ThrottledReader,
    aligned_chunks,
    parse_args,
    run_research,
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


def _dense_path(
    fill: datetime,
    entry_px: float,
    end_px: float,
    *,
    symbol: str = "AAA-USDT-SWAP",
    hours: int = 48,
    mid_px: float | None = None,
    funding_rate: float = 0.0,
) -> list[dict]:
    """Generate a contiguous 1m path covering [fill, fill + hours]."""
    body_px = entry_px if mid_px is None else mid_px
    total_mins = hours * 60
    bars = [_minute_bar(fill, entry_px, symbol=symbol, funding_rate=funding_rate)]
    for m in range(1, total_mins):
        bars.append(
            _minute_bar(
                fill + m * MINUTE,
                body_px,
                symbol=symbol,
                funding_rate=funding_rate,
            )
        )
    bars.append(
        _minute_bar(
            fill + total_mins * MINUTE,
            end_px,
            symbol=symbol,
            funding_rate=funding_rate,
        )
    )
    return bars


def test_cycles_sql_includes_stale_and_omits_posthoc_columns():
    assert "coalesce(end_reason, '') <> 'unverified'" in CYCLES_SQL
    assert "status IN" not in CYCLES_SQL
    for forbidden in ("top_at", "top_price", "low_at", "low_price", "fall_pct"):
        assert forbidden not in CYCLES_SQL


def test_hourly_publish_delay_13m_rule():
    at_12 = datetime(2026, 11, 20, 13, 12, tzinfo=timezone.utc)
    at_13 = datetime(2026, 11, 20, 13, 13, tzinfo=timezone.utc)
    assert latest_available_hour(at_12) == datetime(
        2026, 11, 20, 11, 0, tzinfo=timezone.utc
    )
    assert latest_available_hour(at_13) == datetime(
        2026, 11, 20, 12, 0, tzinfo=timezone.utc
    )


def test_primary_anchor_three_closed_hours_and_second_wave():
    start_at = BASE
    trigger_at = BASE + HOUR
    bars = [
        _hourly_bar(BASE, 104.0, high=105.0),
        _hourly_bar(BASE + HOUR, 145.0, high=150.0),
        _hourly_bar(BASE + 2 * HOUR, 144.0, high=148.0),
        _hourly_bar(BASE + 3 * HOUR, 143.0, high=149.0),
        _hourly_bar(BASE + 4 * HOUR, 142.0, high=150.0),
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


def test_secondary_anchor_starts_at_trigger_plus_1h16m():
    start_at = BASE
    trigger_at = BASE + HOUR
    search_start = trigger_at + SIGNAL_START_DELAY  # BASE + 2h16m
    bars = [
        _minute_bar(BASE + 30 * MINUTE, 100.0, high=100.0),
        _minute_bar(trigger_at + 10 * MINUTE, 145.0, high=150.0),
        # At trigger_at + 1h15m (1 min too early): must NOT trigger!
        _minute_bar(search_start - MINUTE, 130.0, high=135.0),
        # At trigger_at + 1h16m: close 139 > 138 -> not yet.
        _minute_bar(search_start, 139.0, high=142.0),
        # Exact -8% from 150.0 at trigger_at + 1h17m -> triggers!
        _minute_bar(search_start + MINUTE, 138.0, high=140.0),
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
    assert classify_cycle_type({**new_money_feats, "oi_change_pct": 19.9}) == "other"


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
    assert status == "ok" and outcome is not None
    assert outcome.max_further_rise == pytest.approx(0.21)
    assert outcome.new_high_10 is True
    assert outcome.max_fall == pytest.approx(-0.25)
    assert outcome.end_return == pytest.approx(-0.15)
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
        _minute_bar(start, 100.0, funding_rate=0.0099),
        _minute_bar(BASE + 16 * HOUR, 100.0, funding_rate=0.0010),
        _minute_bar(BASE + 24 * HOUR, 100.0, funding_rate=-0.0025),
        _minute_bar(BASE + 32 * HOUR, 100.0, funding_rate=0.0005),
    ]
    total, missing = sum_short_funding(start, end, minute_bars=minutes)
    assert missing == 0
    assert total == pytest.approx(-0.0010)
    assert settlement_times(start - MINUTE, start) == [start]

    mild_bars = [
        _minute_bar(start + h * HOUR, 100.0, funding_rate=-0.0002) for h in range(1, 25)
    ]
    f8, m8, f4, f2n, mean_bps = compute_funding_variants(
        start, end, minute_bars=mild_bars
    )
    assert m8 == 0 and mean_bps == pytest.approx(-2.0)
    assert f8 == pytest.approx(-0.0006)
    assert f4 == pytest.approx(-0.0012)
    assert f2n == pytest.approx(-0.0006)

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


def test_fill_rules_e2_plus_18m_and_minute_plus_5m():
    start_at = BASE
    trigger_at = BASE + HOUR
    search_start = trigger_at + SIGNAL_START_DELAY  # BASE + 2h16m
    hourly = [
        _hourly_bar(BASE - HOUR, 100.0),
        _hourly_bar(BASE, 100.0, high=100.0),
        _hourly_bar(BASE + HOUR, 130.0, high=140.0),
        _hourly_bar(BASE + 2 * HOUR, 128.0, high=135.0),
        _hourly_bar(BASE + 3 * HOUR, 127.0, high=134.0),
        _hourly_bar(BASE + 4 * HOUR, 126.0, high=133.0),
    ]
    sig_e3 = search_start + 10 * MINUTE
    e3_fill_t = sig_e3 + MINUTE_FILL_DELAY  # m + 5m
    e2_anchor_t = BASE + 5 * HOUR
    e2_fill_t = e2_anchor_t + E2_FILL_DELAY  # T + 18m
    minutes = [
        _minute_bar(sig_e3 - 60 * MINUTE, 100.0, account_ls_ratio=1.0),
        _minute_bar(start_at, 100.0, high=100.0, oi_usd=1000.0, account_ls_ratio=1.0),
        _minute_bar(trigger_at, 130.0, high=140.0, oi_usd=1300.0, account_ls_ratio=1.0),
        _minute_bar(sig_e3, 125.0, high=126.0, oi_usd=1187.5, account_ls_ratio=1.2),
        _minute_bar(sig_e3 + MINUTE, 124.0, high=125.0),
        _minute_bar(e3_fill_t, 120.0, high=121.0),
        _minute_bar(e2_anchor_t + 16 * MINUTE, 126.0, high=127.0),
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
    assert entries["E3_chip_switch"].fill_minute == e3_fill_t

    sim_e3, st_e3 = simulate_short_exit(
        fill_minute=e3_fill_t,
        exit_kind="X2_time48h",
        minute_bars=_dense_path(e3_fill_t, 120.0, 108.0),
    )
    assert st_e3 == "ok" and sim_e3 is not None
    assert sim_e3["entry_price"] == pytest.approx(120.0)
    assert sim_e3["net_return"] == pytest.approx(0.10 - 0.003)

    sim_e2, st_e2 = simulate_short_exit(
        fill_minute=e2_fill_t,
        exit_kind="X2_time48h",
        minute_bars=_dense_path(e2_fill_t, 122.0, 109.8),
    )
    assert st_e2 == "ok" and sim_e2 is not None
    assert sim_e2["entry_price"] == pytest.approx(122.0)
    assert sim_e2["net_return"] == pytest.approx(0.10 - 0.003)


def test_bracket_first_touch_sl_tp_both_in_one_bar_and_time_exit():
    fill = BASE + 9 * HOUR
    end = fill + 48 * HOUR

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

    # Dense 48h time exit with deeply negative funding (-10 bps).
    bars_time = _dense_path(fill, 100.0, 94.0, mid_px=99.0, funding_rate=-0.0010)
    sim_t, st_t = simulate_short_exit(
        fill_minute=fill, exit_kind="X1_bracket", minute_bars=bars_time
    )
    assert st_t == "ok" and sim_t is not None
    assert sim_t["exit_reason"] == "time"
    assert sim_t["exit_price"] == pytest.approx(94.0)
    # 48h: 6 settlements at 8h (-0.006), 12 at 4h (-0.012), 24 at 2h (-0.024).
    assert sim_t["funding"] == pytest.approx(-0.0060)
    assert sim_t["funding_4h"] == pytest.approx(-0.0120)
    assert sim_t["funding_2h_neg"] == pytest.approx(-0.0240)
    assert sim_t["net_return"] == pytest.approx(0.06 - 0.003 - 0.0060)
    assert sim_t["net_return_4h"] == pytest.approx(0.06 - 0.003 - 0.0120)
    assert sim_t["net_return_2h_neg"] == pytest.approx(0.06 - 0.003 - 0.0240)

    # X2 ignores intermediate spike above SL and exits at 48h close.
    bars_x2 = _dense_path(fill, 100.0, 80.0, mid_px=100.0)
    bars_x2[1]["price_high"] = 120.0
    sim_x2, st_x2 = simulate_short_exit(
        fill_minute=fill, exit_kind="X2_time48h", minute_bars=bars_x2
    )
    assert st_x2 == "ok" and sim_x2 is not None
    assert sim_x2["exit_reason"] == "time"
    assert sim_x2["net_return"] == pytest.approx(0.20 - 0.003)


def test_exit_path_coverage_95_pct_threshold():
    fill = BASE + 9 * HOUR
    full = _dense_path(fill, 100.0, 95.0)  # 1 fill + 2880 path bars.
    # Drop 145 interior path bars -> 2735 / 2880 = 94.965% < 95% -> censored!
    too_sparse = [full[0], *full[146:]]
    sim_low, st_low = simulate_short_exit(
        fill_minute=fill, exit_kind="X2_time48h", minute_bars=too_sparse
    )
    assert sim_low is None and st_low == "censored_low_coverage"

    # Drop 144 interior path bars -> 2736 / 2880 = 95.0% exact -> ok!
    exact_95 = [full[0], *full[145:]]
    sim_ok, st_ok = simulate_short_exit(
        fill_minute=fill, exit_kind="X2_time48h", minute_bars=exact_95
    )
    assert st_ok == "ok" and sim_ok is not None and sim_ok["exit_reason"] == "time"


def test_e1_top_watch_publish_delay_and_e3_coin_oi_1h16m():
    # Exactly 120 hourly bars ending with bar 12:00 (published at 13:13).
    trigger_at = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
    search_start = trigger_at + SIGNAL_START_DELAY  # 13:16
    start_at = trigger_at - HOUR
    hourly = [
        _hourly_bar(
            datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc) - i * HOUR,
            100.0,
            high=102.0,
            low=100.0,
            volume_usd=60.0,
        )
        for i in range(120)
    ]
    # Climax at 13:12 CANNOT see bar 12:00 (only 119 published hours -> no episode!).
    early_climax = datetime(2026, 11, 20, 13, 12, tzinfo=timezone.utc)
    early_minutes = [
        _minute_bar(
            early_climax - i * MINUTE,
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
    # At 13:13 bar 12:00 becomes available (120th bar) -> climax registers at 13:13!
    climax_at = datetime(2026, 11, 20, 13, 13, tzinfo=timezone.utc)
    minutes = [
        *early_minutes,
        _minute_bar(
            climax_at,
            125.0,
            high=125.0,
            low=115.0,
            volume_usd=30.0,
            short_liq_usd=2.0,
            long_liq_usd=1.0,
            buy_volume_usd=2.0,
            sell_volume_usd=1.0,
            obi_10bps=0.2,
        ),
    ]
    for offset in range(1, 7):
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
    assert e1 >= search_start

    # E3 starts at trigger_at + 1h16m and uses coin OI (oi_usd / price_close).
    e3_bars = [
        _minute_bar(search_start - 61 * MINUTE, 100.0, account_ls_ratio=1.0),
        _minute_bar(search_start - 50 * MINUTE, 100.0, account_ls_ratio=1.0),
        _minute_bar(search_start - 49 * MINUTE, 100.0, account_ls_ratio=1.0),
        _minute_bar(start_at, 100.0, high=100.0, oi_usd=1000.0, account_ls_ratio=1.0),
        _minute_bar(trigger_at, 150.0, high=150.0, oi_usd=1500.0, account_ls_ratio=1.0),
        # At trigger_at + 1h15m (1 min before search_start): must NOT fire!
        _minute_bar(
            search_start - MINUTE,
            120.0,
            high=125.0,
            oi_usd=960.0,
            account_ls_ratio=1.5,
        ),
        # USD OI drops -20% (1200 vs 1500), but coin OI = 1200/120 = 10.0 -> no fire!
        _minute_bar(
            search_start + 10 * MINUTE,
            120.0,
            high=125.0,
            oi_usd=1200.0,
            account_ls_ratio=1.3,
        ),
        # Coin OI drops to 1140/120 = 9.5 <= 0.95 * 10.0 -> FIRES!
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


def test_pool_cutoff_requires_7d_plus_16m_and_overlap_exclusion():
    target_start = datetime(2026, 12, 5, 0, 0, tzinfo=timezone.utc)
    target_at = datetime(2026, 12, 5, 12, 16, tzinfo=timezone.utc)

    # Exact cutoff: anchor (11-28 12:00) + 7d + 16m == 12-05 12:16 -> included.
    c_ok = _make_primary_obs(
        1,
        "BBB-USDT-SWAP",
        datetime(2026, 11, 28, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc),
    )
    # 1 min too recent: anchor (11-28 12:01) + 7d + 16m == 12-05 12:17 > target_at.
    c_too_recent = _make_primary_obs(
        2,
        "CCC-USDT-SWAP",
        datetime(2026, 11, 28, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 11, 28, 12, 1, tzinfo=timezone.utc),
    )
    # Same symbol overlapping: cand_end (12-05 12:00) >= target_start (12-05 00:00).
    c_overlap = _make_primary_obs(
        3,
        "AAA-USDT-SWAP",
        datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc),
    )
    # Same symbol non-overlapping.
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
        primary_observations=[c_ok, c_too_recent, c_overlap, c_same_clean],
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
    res = evaluate_part_b(obs, n_resamples=100)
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


def test_twelve_variant_grid_fixed_peers_forced_close_and_btc_eth_excluded():
    explore_fill = datetime(2026, 11, 20, 10, 18, tzinfo=timezone.utc)
    holdout_fill = datetime(2026, 12, 4, 10, 18, tzinfo=timezone.utc)
    symbols = [
        "AAA-USDT-SWAP",
        "BBB-USDT-SWAP",
        "CCC-USDT-SWAP",
        "BTC-USDT-SWAP",
        "ETH-USDT-SWAP",
    ]

    # AAA has full dense 48h path; BBB has full flat path; CCC stops after 2h
    # at 92.0 (tests forced_last_close without redraw!); BTC/ETH excluded.
    minutes_by_sym = {
        "AAA-USDT-SWAP": (
            _dense_path(explore_fill, 100.0, 90.0, symbol="AAA-USDT-SWAP")
            + _dense_path(holdout_fill, 100.0, 90.0, symbol="AAA-USDT-SWAP")
        ),
        "BBB-USDT-SWAP": (
            _dense_path(explore_fill, 100.0, 100.0, symbol="BBB-USDT-SWAP")
            + _dense_path(holdout_fill, 100.0, 100.0, symbol="BBB-USDT-SWAP")
        ),
        "CCC-USDT-SWAP": [
            _minute_bar(explore_fill, 100.0, symbol="CCC-USDT-SWAP"),
            _minute_bar(explore_fill + 2 * HOUR, 92.0, symbol="CCC-USDT-SWAP"),
            _minute_bar(holdout_fill, 100.0, symbol="CCC-USDT-SWAP"),
            _minute_bar(holdout_fill + 2 * HOUR, 92.0, symbol="CCC-USDT-SWAP"),
        ],
        "BTC-USDT-SWAP": (
            _dense_path(explore_fill, 100.0, 50.0, symbol="BTC-USDT-SWAP")
            + _dense_path(holdout_fill, 100.0, 50.0, symbol="BTC-USDT-SWAP")
        ),
        "ETH-USDT-SWAP": (
            _dense_path(explore_fill, 100.0, 50.0, symbol="ETH-USDT-SWAP")
            + _dense_path(holdout_fill, 100.0, 50.0, symbol="ETH-USDT-SWAP")
        ),
    }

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
        n_resamples=100,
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

    # CCC was forced closed at 92.0 (+8% - 0.3% = +7.7%) on both X1 and X2 across
    # explore and holdout (4 forced-close evaluations total); BBB got -0.3%.
    assert grid["peer_forced_last_close"] == 4
    expected_peer_avg = (-0.003 + (0.08 - 0.003)) / 2.0
    for trade in grid["trades"]:
        assert trade.random_baseline_return == pytest.approx(expected_peer_avg)

    peers_a = draw_random_peers("AAA-USDT-SWAP", holdout_fill, symbols)
    peers_b = draw_random_peers("AAA-USDT-SWAP", holdout_fill, symbols)
    assert peers_a == peers_b
    assert set(peers_a) == {"BBB-USDT-SWAP", "CCC-USDT-SWAP"}


def test_cluster_bootstrap_pools_trades_across_days():
    d1 = datetime(2026, 12, 1, tzinfo=timezone.utc).date()
    d2 = datetime(2026, 12, 2, tzinfo=timezone.utc).date()
    day_vals = [(d1, 0.10), *((d2, 0.0) for _ in range(9))]
    qs = cluster_bootstrap_quantiles(day_vals, [2.5, 50.0, 97.5], n_resamples=200)
    assert qs is not None
    assert qs[0] == pytest.approx(0.0)
    assert qs[1] == pytest.approx(0.01)
    assert qs[2] == pytest.approx(0.10)


def _make_trade(
    cycle_id: int,
    fill: datetime,
    *,
    entry_kind: str = "E2_pause",
    exit_kind: str = "X1_bracket",
    filter_kind: str = "F0_none",
    split: str = "holdout",
    net_return: float = 0.05,
    random_ret: float = 0.0,
    signal_time: datetime | None = None,
) -> TradeRecord:
    sig_t = fill - E2_FILL_DELAY if signal_time is None else signal_time
    return TradeRecord(
        cycle_id=cycle_id,
        symbol=f"S{cycle_id}-USDT-SWAP",
        entry_kind=entry_kind,
        exit_kind=exit_kind,
        filter_kind=filter_kind,
        split=split,
        signal_time=sig_t,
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
    assert evaluate_holdout_verdict(**{**base_kwargs, "n": 19}) == "INCONCLUSIVE"
    assert evaluate_holdout_verdict(**{**base_kwargs, "n_days": 4}) == "INCONCLUSIVE"
    inc_kwargs = {
        **base_kwargs,
        "n": 25,
        "n_days": 8,
        "raw_ci95_low": -0.005,
        "excess_ci95_low": -0.002,
    }
    assert evaluate_holdout_verdict(**inc_kwargs) == "INCONCLUSIVE"
    fail_kwargs = {
        **base_kwargs,
        "excess_random_mean": -0.01,
        "excess_ci95_low": -0.03,
        "excess_ci80_low": -0.02,
    }
    assert evaluate_holdout_verdict(**fail_kwargs) == "FAIL"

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

    summaries = summarize_part_c(trades, n_resamples=150)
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

    # Identical F1 and F0 (separate list, never mutate while iterating!).
    f0_only = [t for t in trades if t.filter_kind == "F0_none"]
    same_trades = [
        *f0_only,
        *(
            _make_trade(
                t.cycle_id,
                t.fill_minute,
                filter_kind="F1_library",
                net_return=t.net_return,
            )
            for t in f0_only
        ),
    ]
    same_sum = summarize_part_c(same_trades, n_resamples=150)
    same_map = {
        (s.entry_kind, s.exit_kind, s.filter_kind, s.split): s for s in same_sum
    }
    assert same_map[("E2_pause", "X1_bracket", "F0_none", "holdout")].verdict == "PASS"
    f1_same = same_map[("E2_pause", "X1_bracket", "F1_library", "holdout")]
    assert f1_same.f1_f0_ci_low == pytest.approx(0.0)
    assert f1_same.verdict == "INCONCLUSIVE" and f1_same.passed is False


def test_e1_live_audit_and_late_liquidations():
    t0 = datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc)
    cycles = [
        {"id": 1, "symbol": "AAA-USDT-SWAP", "trigger_at": t0 - 2 * HOUR},
        {"id": 2, "symbol": "BBB-USDT-SWAP", "trigger_at": t0 - HOUR},
        {"id": 3, "symbol": "CCC-USDT-SWAP", "trigger_at": t0 - 2 * HOUR},
    ]
    live = [
        # Cycle 1: first live signal at t0 (in-scope), second live at t0 + 30m ignored.
        {"symbol": "AAA-USDT-SWAP", "signal_at": t0},
        {"symbol": "AAA-USDT-SWAP", "signal_at": t0 + 30 * MINUTE},
        # Cycle 2: early live signal at trigger + 1h00m (before 1h16m) -> out of scope;
        # first in-scope live signal is at t0 + 1h.
        {"symbol": "BBB-USDT-SWAP", "signal_at": t0},
        {"symbol": "BBB-USDT-SWAP", "signal_at": t0 + HOUR},
        # Out-of-cycle all-market live signals (must NOT inflate cycle-scoped recall!).
        {"symbol": "EXTRA1-USDT-SWAP", "signal_at": t0 + 20 * MINUTE},
        {"symbol": "EXTRA2-USDT-SWAP", "signal_at": t0 + 2 * HOUR},
    ]
    # Replayed: AAA +5m (MATCH), BBB +6m (GHOST), CCC no live (GHOST).
    replayed = [
        EntrySignal(
            1,
            "AAA-USDT-SWAP",
            t0 - 2 * HOUR,
            t0 - 2 * HOUR,
            "E1_top_watch",
            t0 + 5 * MINUTE,
            t0 + 10 * MINUTE,
            {},
        ),
        EntrySignal(
            2,
            "BBB-USDT-SWAP",
            t0 - HOUR,
            t0 - HOUR,
            "E1_top_watch",
            t0 + HOUR + 6 * MINUTE,
            t0 + HOUR + 11 * MINUTE,
            {},
        ),
        EntrySignal(
            3,
            "CCC-USDT-SWAP",
            t0 - 2 * HOUR,
            t0 - 2 * HOUR,
            "E1_top_watch",
            t0 + 30 * MINUTE,
            t0 + 35 * MINUTE,
            {},
        ),
    ]
    e1_trades = [
        _make_trade(
            1,
            t0 + 10 * MINUTE,
            entry_kind="E1_top_watch",
            exit_kind="X1_bracket",
            net_return=-0.05,
            signal_time=t0 + 5 * MINUTE,
        ),
        _make_trade(
            2,
            t0 + HOUR + 11 * MINUTE,
            entry_kind="E1_top_watch",
            exit_kind="X1_bracket",
            net_return=0.09,
            signal_time=t0 + HOUR + 6 * MINUTE,
        ),
        _make_trade(
            3,
            t0 + 35 * MINUTE,
            entry_kind="E1_top_watch",
            exit_kind="X1_bracket",
            net_return=0.07,
            signal_time=t0 + 30 * MINUTE,
        ),
    ]
    audit = audit_e1_against_live(replayed, live, e1_trades, cycles=cycles)
    # All-market raw live count = 6, but cycle-scoped first-signal count = 2 (AAA, BBB).
    assert audit.n_live_all_market == 6
    assert audit.n_live == 2 and audit.n_replay == 3 and audit.n_matched == 1
    assert audit.precision == pytest.approx(1 / 3)
    assert audit.recall == pytest.approx(1 / 2)
    assert audit.ghost_share == pytest.approx(2 / 3)
    assert audit.unreliable is True
    split_x1 = audit.return_split["X1_bracket"]
    assert split_x1["matched"]["n"] == 1
    assert split_x1["matched"]["mean"] == pytest.approx(-0.05)
    assert split_x1["ghost"]["n"] == 2
    assert split_x1["ghost"]["mean"] == pytest.approx(0.08)

    # Perfect cycle-scoped overlap stays reliable even with many out-of-cycle live rows.
    exact_replayed = [
        replayed[0],
        EntrySignal(
            2,
            "BBB-USDT-SWAP",
            t0 - HOUR,
            t0 - HOUR,
            "E1_top_watch",
            t0 + HOUR + 2 * MINUTE,
            t0 + HOUR + 7 * MINUTE,
            {},
        ),
    ]
    exact_audit = audit_e1_against_live(exact_replayed, live, [], cycles=cycles)
    assert exact_audit.n_live_all_market == 6
    assert exact_audit.n_live == 2 and exact_audit.n_matched == 2
    assert exact_audit.precision == pytest.approx(1.0)
    assert exact_audit.recall == pytest.approx(1.0)
    assert exact_audit.unreliable is False

    # Late liquidations summary: events + per-symbol USD share (no cross-symbol sum).
    liq = summarize_late_liquidations(
        [
            {
                "symbol": "AAA-USDT-SWAP",
                "total_events": 10,
                "late_events": 2,
                "total_notional": 1000.0,
                "late_notional": 100.0,
            },
            {
                "symbol": "BBB-USDT-SWAP",
                "total_events": 10,
                "late_events": 3,
                "total_notional": 1_000_000.0,
                "late_notional": 300_000.0,
            },
        ],
        window_start=t0 - 7 * DAY,
        window_end=t0,
    )
    assert not hasattr(liq, "late_notional_share")
    assert liq.late_event_share == pytest.approx(0.25)
    assert liq.median_symbol_usd_late_share == pytest.approx(0.20)
    assert liq.mean_symbol_usd_late_share == pytest.approx(0.20)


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
    rows = await reader.fetch_cycle_and_market_minutes(7, "AAA-USDT-SWAP", t0, t2)
    assert [r["time"] for r in rows] == [t0, t1, t2]
    assert rows[1]["price_close"] == pytest.approx(101.0)
    assert isinstance(rows[0], MinuteRow)
    assert isinstance(rows[0], Mapping)
    assert not hasattr(rows[0], "__dict__")
    assert reader.query_count == 2
    assert reader.cache_hits == 1

    peer_rows = await reader.fetch_market_minutes(
        "AAA-USDT-SWAP", t0, t2, peer_only=True
    )
    assert len(peer_rows) == 3
    assert reader.query_count == 2
    assert reader.cache_hits == 2

    bbb_rows = await reader.fetch_market_minutes(
        "BBB-USDT-SWAP", t0, t2, peer_only=True
    )
    assert isinstance(bbb_rows[0], PeerMinuteRow)
    assert not hasattr(bbb_rows[0], "__dict__")
    assert reader.query_count == 3
    with pytest.raises(QueryLimitExceeded):
        await reader.fetch_market_minutes("CCC-USDT-SWAP", t0, t2, peer_only=True)

    assert len(aligned_chunks(t0, t0 + 9 * DAY)) == 2
    parsed = parse_args(["--out", "/tmp/out"])
    assert parsed.max_queries == 3000
    assert parsed.query_sleep == pytest.approx(0.2)
    assert parsed.max_cache_chunks == 40


async def test_lru_cache_cap_eviction_and_cache_size_invariance(tmp_path, capsys):
    t0 = datetime(2026, 11, 16, 0, 0, tzinfo=timezone.utc)

    # Part 1: Direct LRU cap, eviction order, and refetch accounting.
    class ChunkDB:
        async def fetch(self, sql: str, *args):
            sym = args[0]
            return [_minute_bar(t0, 100.0, symbol=sym)]

    lru = ThrottledReader(
        ChunkDB(),
        data_end=t0 + 10 * DAY,
        max_queries=50,
        query_sleep=0.0,
        max_cache_chunks=2,
    )
    await lru.fetch_market_minutes("AAA-USDT-SWAP", t0, t0, peer_only=True)
    await lru.fetch_market_minutes("BBB-USDT-SWAP", t0, t0, peer_only=True)
    assert lru.cache_size == 2 and lru.cache_evictions == 0
    # Touch AAA so BBB becomes the least recently used entry.
    await lru.fetch_market_minutes("AAA-USDT-SWAP", t0, t0, peer_only=True)
    assert lru.cache_hits == 1 and lru.query_count == 2
    # Loading CCC evicts BBB (not AAA), preserving the hard cap of 2.
    await lru.fetch_market_minutes("CCC-USDT-SWAP", t0, t0, peer_only=True)
    assert lru.cache_size == 2 and lru.cache_evictions == 1
    assert lru.cache_refetches == 0
    # AAA is still cached; BBB was evicted and must be re-fetched and counted.
    await lru.fetch_market_minutes("AAA-USDT-SWAP", t0, t0, peer_only=True)
    assert lru.cache_hits == 2 and lru.query_count == 3
    await lru.fetch_market_minutes("BBB-USDT-SWAP", t0, t0, peer_only=True)
    assert lru.cache_size == 2
    assert lru.cache_evictions == 2
    assert lru.cache_refetches == 1
    assert lru.query_count == 4

    # Part 2: End-to-end run_research produces byte-identical outputs regardless
    # of --max-cache-chunks, sorts pass2 by fill_minute, and logs cache + maxrss.
    fill_bbb = t0 + 6 * HOUR + 18 * MINUTE
    fill_aaa = t0 + 8 * HOUR + 18 * MINUTE
    data_end_hour = t0 + 10 * DAY

    def _exit_minutes(sym: str, fill_at: datetime) -> list[dict]:
        return [
            _minute_bar(fill_at, 100.0, symbol=sym, high=100.0, low=100.0),
            *(
                _minute_bar(
                    fill_at + k * MINUTE, 95.0, symbol=sym, high=96.0, low=94.0
                )
                for k in range(1, 5)
            ),
            _minute_bar(fill_at + 5 * MINUTE, 84.0, symbol=sym, high=86.0, low=80.0),
        ]

    hourly_by_sym = {
        "AAA-USDT-SWAP": [
            _hourly_bar(t0, 100.0, high=100.0),
            _hourly_bar(t0 + HOUR, 120.0, high=120.0),
            _hourly_bar(t0 + 2 * HOUR, 140.0, high=140.0),
            _hourly_bar(t0 + 3 * HOUR, 160.0, high=160.0),
            _hourly_bar(t0 + 4 * HOUR, 195.0, high=200.0),
            _hourly_bar(t0 + 5 * HOUR, 180.0, high=180.0),
            _hourly_bar(t0 + 6 * HOUR, 180.0, high=180.0),
            _hourly_bar(t0 + 7 * HOUR, 180.0, high=180.0),
        ],
        "BBB-USDT-SWAP": [
            _hourly_bar(t0 + HOUR, 100.0, high=100.0),
            _hourly_bar(t0 + 2 * HOUR, 195.0, high=200.0),
            _hourly_bar(t0 + 3 * HOUR, 180.0, high=180.0),
            _hourly_bar(t0 + 4 * HOUR, 180.0, high=180.0),
            _hourly_bar(t0 + 5 * HOUR, 180.0, high=180.0),
        ],
    }
    def _pair_minutes(sym: str) -> list[dict]:
        return _exit_minutes(sym, fill_bbb) + _exit_minutes(sym, fill_aaa)

    minutes_by_sym = {
        sym: _pair_minutes(sym)
        for sym in (
            "AAA-USDT-SWAP",
            "BBB-USDT-SWAP",
            "PEER1-USDT-SWAP",
            "PEER2-USDT-SWAP",
        )
    }
    cycles_rows = [
        {
            "id": 1,
            "symbol": "AAA-USDT-SWAP",
            "start_at": t0,
            "start_price": 100.0,
            "trigger_at": t0 + HOUR,
            "end_at": t0 + 2 * DAY,
            "evaluated_at": t0 + 2 * DAY,
        },
        {
            "id": 2,
            "symbol": "BBB-USDT-SWAP",
            "start_at": t0 + HOUR,
            "start_price": 100.0,
            "trigger_at": t0 + 2 * HOUR,
            "end_at": t0 + 2 * DAY,
            "evaluated_at": t0 + 2 * DAY,
        },
    ]
    active_syms = [
        {"symbol": "AAA-USDT-SWAP"},
        {"symbol": "BBB-USDT-SWAP"},
        {"symbol": "PEER1-USDT-SWAP"},
        {"symbol": "PEER2-USDT-SWAP"},
    ]

    class FakeResearchDB:
        def __init__(self) -> None:
            self.active_hours: list[datetime] = []

        async def execute(self, sql: str, *args) -> None:
            return None

        async def fetchval(self, sql: str, *args):
            if "max(hour)" in sql:
                return data_end_hour
            return None

        async def fetch(self, sql: str, *args):
            if "FROM library_cycles" in sql:
                return cycles_rows
            if "FROM feature_hourly" in sql and "WHERE hour = $1" in sql:
                self.active_hours.append(args[0])
                return active_syms
            if "FROM feature_hourly" in sql:
                sym, lo, hi = args
                return [r for r in hourly_by_sym.get(sym, []) if lo <= r["hour"] <= hi]
            if "FROM library_cycle_minutes" in sql:
                return []
            if "FROM market_features_1m" in sql:
                sym, lo, hi = args
                return [r for r in minutes_by_sym.get(sym, []) if lo <= r["time"] <= hi]
            if "FROM top_watch_signals" in sql:
                return []
            if "FROM liquidations" in sql:
                return []
            return []

    db_small = FakeResearchDB()
    db_large = FakeResearchDB()
    out_small = tmp_path / "cache_1"
    out_large = tmp_path / "cache_40"

    sum_small = await run_research(
        db_small,
        out_small,
        max_queries=500,
        query_sleep=0.0,
        max_cache_chunks=1,
    )
    err_small = capsys.readouterr().err
    sum_large = await run_research(
        db_large,
        out_large,
        max_queries=500,
        query_sleep=0.0,
        max_cache_chunks=40,
    )
    capsys.readouterr()

    assert sum_small["trades"] == 4
    assert sum_small["trades"] == sum_large["trades"]
    assert sum_small["peer_forced_last_close"] == sum_large["peer_forced_last_close"]
    assert sum_small["cache_evictions"] > 0
    assert sum_small["cache_refetches"] > 0
    assert sum_large["cache_evictions"] == 0
    assert sum_large["cache_refetches"] == 0

    # Pass 2 processes BBB (fill_bbb = t0+6h18m -> avail t0+5h) before AAA (t0+7h).
    assert db_small.active_hours == [t0 + 5 * HOUR, t0 + 7 * HOUR]
    assert db_large.active_hours == [t0 + 5 * HOUR, t0 + 7 * HOUR]

    # Progress lines report cache usage, evictions, refetches, and maxrss.
    assert "pass1" in err_small and "pass2" in err_small
    assert "cache=" in err_small and "evict=" in err_small
    assert "refetch=" in err_small and "maxrss=" in err_small

    # Every generated artifact must be byte-identical regardless of cache cap.
    small_files = sorted(p.name for p in out_small.iterdir())
    large_files = sorted(p.name for p in out_large.iterdir())
    assert small_files == large_files and len(small_files) > 0
    for name in small_files:
        assert (out_small / name).read_bytes() == (out_large / name).read_bytes()


def test_render_report_includes_audit_sections_and_unreliable_e1():
    part_a = summarize_part_a([])
    part_b = evaluate_part_b([], n_resamples=50)
    summaries = summarize_part_c([], n_resamples=50)
    t0 = datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc)
    e1_audit = audit_e1_against_live(
        [],
        [{"symbol": "AAA-USDT-SWAP", "signal_at": t0}],
        [],
    )
    late_liq = summarize_late_liquidations(
        [
            {
                "symbol": "AAA-USDT-SWAP",
                "total_events": 100,
                "late_events": 12,
                "total_notional": 10000.0,
                "late_notional": 1500.0,
            }
        ],
        window_start=t0 - 7 * DAY,
        window_end=t0,
    )
    md = render_report(
        part_a=part_a,
        part_b=part_b,
        part_c_summaries=summaries,
        part_c_skips={"E1_top_watch_X1_bracket_censored_low_coverage": 2},
        total_cycles=256,
        symbol_count=90,
        data_end=datetime(2026, 12, 16, 0, 0, tzinfo=timezone.utc),
        peer_forced_last_close=3,
        e1_audit=e1_audit,
        late_liq=late_liq,
    )
    assert "FAIL" in md
    assert "UNRELIABLE" in md
    assert "trigger_at + 1h16m" in md
    assert "m + 5m" in md and "T + 18m" in md
    assert "peer_forced_last_close=3" in md
    assert "Precision / Recall" in md
    assert "Ghost-signal share" in md
    assert "auxiliary all-market live=" in md
    assert "Exact per-symbol USD late share" in md
    assert "contract-notional" not in md
    assert "not stored" in md
    assert "Bonf12" in md
    assert "2026-11-12" in md and "2026-11-14" in md
    assert "16-day" in md
    assert "2026-12-04/05" in md
