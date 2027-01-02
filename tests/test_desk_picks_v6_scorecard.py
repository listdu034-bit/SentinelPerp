"""Unit tests for v6 desk_picks scorecard, Review 3 (#1-#2) & Review 5 (#3-#5)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from backend.api.desk_picks import compute_v6_scorecard

BASE_T = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)


def _make_pick_row(
    pid: int,
    symbol: str,
    dec_offset_h: float,
    hold_h: float,
    *,
    scan_rank: int = 1,
    rule_version: int = 7,
    watch_route: str | None = "straight",
    watch_tag: str | None = "other",
    entry_price: float = 100.0,
    exit_price: float = 110.0,
    funding: float = 0.02,
    exit_reason: str = "sell_top_fall",
    worst_kind: str = "price",
    entry_report_group: str | None = "D",
    matched_report_group: str | None = None,
    course: str = "C1",
    payer: str = "shorts_pay",
    handover: bool = False,
    last_course: str | None = None,
    last_handover: bool | None = None,
    p1h: float | None = 112.0,
    p4h: float | None = 115.0,
    p24h: float | None = 105.0,
) -> dict:
    dec = BASE_T + timedelta(hours=dec_offset_h)
    ent = dec + timedelta(minutes=5)
    ex = ent + timedelta(hours=hold_h)
    gross = (exit_price / entry_price - 1.0) * 100.0
    net = gross - 0.30 - funding
    entry_sf = {
        "window_1h": {
            "course": course,
            "payer": payer,
            "handover": handover,
            "unwind": False,
            "spot_dump": False,
        }
    }
    latest_sf = {
        "window_1h": {
            "course": last_course if last_course is not None else course,
            "payer": payer,
            "handover": last_handover if last_handover is not None else handover,
            "unwind": False,
            "spot_dump": False,
        }
    }
    return {
        "id": pid,
        "symbol": symbol,
        "decision_bar": dec,
        "entry_bar": ent,
        "entry_price": entry_price,
        "rule_version": rule_version,
        "watch_route": watch_route,
        "watch_tag": watch_tag,
        "scan_rank": scan_rank,
        "state": "left",
        "entry_report_group": entry_report_group,
        "matched_report_group": (
            matched_report_group
            if matched_report_group is not None
            else entry_report_group
        ),
        "entry_worst_kind": worst_kind,
        "entry_story_facts": entry_sf,
        "story_facts": latest_sf,
        "exit_bar": ex,
        "exit_price": exit_price,
        "exit_reason": exit_reason,
        "hold_minutes": int(hold_h * 60),
        "gross_return_pct": round(gross, 4),
        "funding_rate_sum": funding,
        "net_return_pct": round(net, 4),
        "post_exit_price_1h": p1h,
        "post_exit_price_4h": p4h,
        "post_exit_price_24h": p24h,
    }


def test_v6_scorecard_counts_version_6_only_and_never_invents_cap():
    """Only active rule_version=7 counted (old v3 & v6 excluded); unset cap -> None."""
    rows = [
        _make_pick_row(1, "OLD-USDT-SWAP", 0, 2, rule_version=3, exit_price=150.0),
        _make_pick_row(11, "OLD6-USDT-SWAP", 0, 2, rule_version=6, exit_price=150.0),
        _make_pick_row(
            2, "RC-USDT-SWAP", 1, 2, rule_version=7, exit_reason="rule_changed"
        ),
        _make_pick_row(
            3, "EM-USDT-SWAP", 1, 2, rule_version=7, exit_reason="entry_missing"
        ),
        _make_pick_row(
            4,
            "A-USDT-SWAP",
            2,
            4,
            exit_price=110.0,
            entry_report_group="D",
            watch_route="straight",
            watch_tag="discount",
        ),
        _make_pick_row(
            5,
            "B-USDT-SWAP",
            2,
            1,
            scan_rank=2,
            exit_price=97.0,
            exit_reason="back_below",
            entry_report_group="C",
            watch_route="recovered",
            watch_tag="crowd_short",
            course="C4",
            handover=True,
        ),
    ]
    sc = compute_v6_scorecard(
        rows,
        max_concurrent=None,
        first_v6_scan_at=BASE_T,
        as_of=BASE_T + timedelta(days=5),
    )
    assert sc.rule_version == 7
    assert sc.max_concurrent is None
    assert sc.max_concurrent_source == "not_set"
    assert sc.capped_picks is None  # NEVER invents 3!
    assert sc.all_picks.closed_count == 2
    assert sc.all_picks.win_count == 1
    assert sc.all_picks.loss_count == 1
    assert sc.all_picks.win_rate_pct == 50.0
    assert sc.all_picks.win_rate_target_pct == 60.0
    assert sc.all_picks.total_fee_pct == 0.6
    assert sc.all_picks.wrong_buy_count == 1
    assert sc.all_picks.median_minutes_to_wrong_buy == 60.0
    groups = {b.key: b for b in sc.all_picks.by_report_group}
    assert set(groups.keys()) == {"D", "C"}
    routes = {b.key: b for b in sc.all_picks.by_route}
    assert set(routes.keys()) == {"straight", "recovered"}
    assert routes["straight"].win_rate_pct == 100.0
    assert routes["recovered"].win_rate_pct == 0.0
    tags = {b.key: b for b in sc.all_picks.by_tag}
    assert set(tags.keys()) == {"discount", "crowd_short"}
    assert "course" in sc.all_picks.by_story_fact
    assert "handover" in sc.all_picks.by_story_fact
    assert sc.all_picks.post_exit_summary.count_1h == 2


def test_v6_scorecard_groups_by_buy_time_entry_columns_not_last_check():
    """Review 5 #3: scorecard groups strictly by entry_report_group & story_facts."""
    rows = [
        _make_pick_row(
            1,
            "A-USDT-SWAP",
            1,
            4,
            exit_price=112.0,
            entry_report_group="D",
            matched_report_group="S2",  # changed at last check — MUST be ignored!
            course="C1",
            handover=False,
            last_course="C4",  # changed at last check — MUST be ignored!
            last_handover=True,  # changed at last check — MUST be ignored!
        ),
        _make_pick_row(
            2,
            "B-USDT-SWAP",
            2,
            2,
            exit_price=96.0,
            entry_report_group=None,  # new cycle at buy -> must stay 未分组!
            matched_report_group="C",  # switched later — MUST NOT leak!
            course="C2",
            handover=True,
            last_course="C1",
            last_handover=False,
        ),
    ]
    sc = compute_v6_scorecard(
        rows,
        max_concurrent=None,
        first_v6_scan_at=BASE_T,
        as_of=BASE_T + timedelta(days=3),
    )
    groups = {b.key: b.count for b in sc.all_picks.by_report_group}
    assert groups == {"D": 1, "未分组": 1}
    assert "S2" not in groups and "C" not in groups

    courses = {b.key: b.count for b in sc.all_picks.by_story_fact["course"]}
    assert courses == {"C1": 1, "C2": 1}
    assert "C4" not in courses
    ho = {b.key: b.win_rate_pct for b in sc.all_picks.by_story_fact["handover"]}
    assert ho["no"] == 100.0
    assert ho["yes"] == 0.0


def test_v6_scorecard_capped_admission_respects_scan_rank_and_open_slots():
    """R4 & R10 #5: capped scorecard admits in (decision_bar, scan_rank) order."""
    rows = [
        _make_pick_row(1, "A-USDT-SWAP", 0, 10, scan_rank=1, exit_price=110.0),
        _make_pick_row(2, "B-USDT-SWAP", 0, 10, scan_rank=2, exit_price=90.0),
        _make_pick_row(3, "C-USDT-SWAP", 2, 2, scan_rank=1, exit_price=80.0),
        _make_pick_row(4, "D-USDT-SWAP", 12, 2, scan_rank=1, exit_price=120.0),
    ]
    sc = compute_v6_scorecard(
        rows,
        max_concurrent=1,
        first_v6_scan_at=BASE_T,
        as_of=BASE_T + timedelta(days=2),
    )
    assert sc.max_concurrent == 1
    assert sc.max_concurrent_source == "exchange_order_settings"
    assert sc.all_picks.closed_count == 4
    assert sc.capped_picks is not None
    assert sc.capped_picks.closed_count == 2
    assert sc.capped_picks.win_rate_pct == 100.0


def test_v6_scorecard_verdict_below_target_small_losses_never_reached():
    """R7: 50% win rate + small losses is below_target_small_losses, never reached."""
    rows = []
    for i in range(60):
        sym = f"C{i % 30:02d}-USDT-SWAP"
        is_win = (i % 2) == 0
        rows.append(
            _make_pick_row(
                i + 1,
                sym,
                dec_offset_h=i * 8.0,
                hold_h=1.0,
                exit_price=112.0 if is_win else 98.0,
                exit_reason="sell_top_fall" if is_win else "wrong_buy_failed",
            )
        )
    sc = compute_v6_scorecard(
        rows,
        max_concurrent=3,
        first_v6_scan_at=BASE_T,
        as_of=BASE_T + timedelta(days=25),
    )
    st = sc.all_picks
    assert st.closed_count == 60
    assert st.win_rate_pct == 50.0
    assert st.verdict_status == "below_target_small_losses"
    assert "未达 60% 目标" in st.verdict_label
    assert "止损小" in st.verdict_label
    assert st.verdict_sample is not None
    assert st.verdict_sample.closed_count == 60


def test_v6_scorecard_verdict_frozen_on_first_60_in_exit_order_and_waits_for_25_coins():
    """Review 5 #4: fixed on first >=60/14d/25-coin prefix in exit order; immutable."""
    # Part A: First 60 exits reach target_reached (70% win rate across 30 coins, 20d).
    # Then 40 huge losses exit later -> running stats drop, verdict stays frozen!
    rows_a = []
    for i in range(60):
        sym = f"C{i % 30:02d}-USDT-SWAP"
        is_win = (i % 10) < 7  # 42 wins / 18 losses = 70%
        rows_a.append(
            _make_pick_row(
                i + 1,
                sym,
                dec_offset_h=i * 8.0,
                hold_h=1.0,
                exit_price=110.0 if is_win else 98.0,
                exit_reason="sell_top_fall" if is_win else "wrong_buy_failed",
            )
        )
    sc_60 = compute_v6_scorecard(
        rows_a,
        max_concurrent=None,
        first_v6_scan_at=BASE_T,
        as_of=BASE_T + timedelta(days=25),
    )
    assert sc_60.all_picks.verdict_status == "target_reached"
    f30_60 = sc_60.all_picks.first_30_net_pct
    l30_60 = sc_60.all_picks.last_30_net_pct
    assert f30_60 is not None and f30_60 > 0.0
    assert l30_60 is not None and l30_60 > 0.0

    # Add 40 terrible losing picks AFTER pick 60 -> running drops, verdict stays!
    rows_100 = list(rows_a)
    for j in range(40):
        rows_100.append(
            _make_pick_row(
                100 + j,
                f"Z{j:02d}-USDT-SWAP",
                dec_offset_h=500.0 + j * 4.0,
                hold_h=1.0,
                exit_price=80.0,
                exit_reason="wrong_buy_failed",
            )
        )
    sc_100 = compute_v6_scorecard(
        rows_100,
        max_concurrent=None,
        first_v6_scan_at=BASE_T,
        as_of=BASE_T + timedelta(days=40),
    )
    st = sc_100.all_picks
    assert st.closed_count == 100
    assert st.total_net_return_pct < 0.0  # running numbers include later picks!
    assert st.verdict_status == "target_reached"  # frozen verdict never changes!
    assert st.first_30_net_pct == f30_60
    assert st.last_30_net_pct == l30_60
    assert st.verdict_sample is not None
    assert st.verdict_sample.closed_count == 60
    assert st.verdict_sample.win_rate_pct == 70.0

    # Part B: At pick 60 only 20 distinct coins -> still accumulating; coin #25 arrives
    # at pick 68 -> locks at 68, halves = [:34] / [34:] in exit order!
    rows_b = []
    for i in range(60):
        sym = f"B{i % 20:02d}-USDT-SWAP"
        rows_b.append(
            _make_pick_row(
                i + 1, sym, dec_offset_h=i * 6.0, hold_h=1.0, exit_price=108.0
            )
        )
    sc_b60 = compute_v6_scorecard(
        rows_b,
        max_concurrent=None,
        first_v6_scan_at=BASE_T,
        as_of=BASE_T + timedelta(days=20),
    )
    assert sc_b60.all_picks.verdict_status == "accumulating"

    # Add 8 more picks introducing 5 new coins (picks 61..68 -> 25th coin on pick 68)
    for j in range(8):
        sym = f"NEW{j if j < 5 else 0:02d}-USDT-SWAP"
        # Pick 68 (j=7) adds NEW04 -> 25th distinct coin!
        if j < 4:
            sym = f"NEW{j:02d}-USDT-SWAP"
        elif j < 7:
            sym = "B00-USDT-SWAP"
        else:
            sym = "NEW04-USDT-SWAP"
        rows_b.append(
            _make_pick_row(
                61 + j, sym, dec_offset_h=370.0 + j * 4.0, hold_h=1.0, exit_price=108.0
            )
        )
    # Add 20 huge losses after pick 68 (picks 69..88)
    for j in range(20):
        rows_b.append(
            _make_pick_row(
                200 + j,
                f"L{j:02d}-USDT-SWAP",
                dec_offset_h=450.0 + j * 4.0,
                hold_h=1.0,
                exit_price=70.0,
                exit_reason="wrong_buy_failed",
            )
        )
    sc_b88 = compute_v6_scorecard(
        rows_b,
        max_concurrent=None,
        first_v6_scan_at=BASE_T,
        as_of=BASE_T + timedelta(days=30),
    )
    assert sc_b88.all_picks.closed_count == 88
    assert sc_b88.all_picks.verdict_status == "target_reached"
    assert sc_b88.all_picks.verdict_sample is not None
    assert sc_b88.all_picks.verdict_sample.closed_count == 68
    assert sc_b88.all_picks.verdict_sample.distinct_coins == 25
    # Halves of 68 are 34 and 34 (each pick +7.68% net => 34 * 7.68 = 261.12)
    assert sc_b88.all_picks.first_30_net_pct == sc_b88.all_picks.last_30_net_pct


def test_v6_scorecard_early_stop_frozen_on_first_30_in_exit_order():
    """Review 5 #4: early stop is judged on first 30 closed picks in exit order."""
    rows = []
    # Pick 0 was decided FIRST (t=0) but held 500h so it exits LAST (pick #51)!
    rows.append(
        _make_pick_row(
            1, "LONG-USDT-SWAP", dec_offset_h=0.0, hold_h=500.0, exit_price=200.0
        )
    )
    # First 30 exits (all exit within 10 days): 3 wins, 27 losses -> 10% win rate < 25%!
    for i in range(30):
        is_win = i < 3
        rows.append(
            _make_pick_row(
                10 + i,
                f"E{i:02d}-USDT-SWAP",
                dec_offset_h=2.0 + i * 6.0,
                hold_h=1.0,
                exit_price=105.0 if is_win else 95.0,
                exit_reason="sell_top_fall" if is_win else "wrong_buy_failed",
            )
        )
    # Later 40 huge wins (exits 31..70)
    for j in range(40):
        rows.append(
            _make_pick_row(
                100 + j,
                f"W{j:02d}-USDT-SWAP",
                dec_offset_h=220.0 + j * 4.0,
                hold_h=1.0,
                exit_price=125.0,
            )
        )
    sc = compute_v6_scorecard(
        rows,
        max_concurrent=None,
        first_v6_scan_at=BASE_T,
        as_of=BASE_T + timedelta(days=25),
    )
    st = sc.all_picks
    assert st.closed_count == 71
    assert st.win_rate_pct is not None and st.win_rate_pct > 55.0  # running is good
    assert st.verdict_status == "early_fail"  # frozen on first 30 exits!
    assert st.verdict_sample is not None
    assert st.verdict_sample.closed_count == 30
    assert st.verdict_sample.win_rate_pct == 10.0


def test_v6_scorecard_14_day_low_volume_works_with_zero_closed_picks():
    """Review 5 #5: 14 days from first v6 scan with 0 (or <5) closed -> early_fail."""
    # 0 closed picks, 10 days since first v6 scan -> still accumulating
    sc_10d = compute_v6_scorecard(
        [],
        max_concurrent=None,
        first_v6_scan_at=BASE_T,
        as_of=BASE_T + timedelta(days=10),
    )
    assert sc_10d.all_picks.closed_count == 0
    assert sc_10d.all_picks.span_days == 10.0
    assert sc_10d.all_picks.verdict_status == "accumulating"

    # 0 closed picks, 15 days since first v6 scan -> early_fail!
    sc_15d = compute_v6_scorecard(
        [],
        max_concurrent=3,
        first_v6_scan_at=BASE_T,
        as_of=BASE_T + timedelta(days=15),
    )
    assert sc_15d.all_picks.closed_count == 0
    assert sc_15d.all_picks.span_days == 15.0
    assert sc_15d.all_picks.verdict_status == "early_fail"
    assert any("14 天不足 5 笔" in r for r in sc_15d.all_picks.verdict_reasons)
    assert sc_15d.all_picks.verdict_sample is not None
    assert sc_15d.all_picks.verdict_sample.closed_count == 0
    assert sc_15d.capped_picks is not None
    assert sc_15d.capped_picks.verdict_status == "early_fail"

    # 3 closed picks before day 14, then 20 winners on days 15..20 -> stays early_fail!
    rows_late = [
        _make_pick_row(i + 1, f"A{i}-USDT-SWAP", dec_offset_h=i * 48.0, hold_h=1.0)
        for i in range(3)
    ] + [
        _make_pick_row(
            10 + j, f"B{j}-USDT-SWAP", dec_offset_h=360.0 + j * 4.0, hold_h=1.0
        )
        for j in range(20)
    ]
    sc_late = compute_v6_scorecard(
        rows_late,
        max_concurrent=None,
        first_v6_scan_at=BASE_T,
        as_of=BASE_T + timedelta(days=20),
    )
    assert sc_late.all_picks.closed_count == 23
    assert sc_late.all_picks.verdict_status == "early_fail"
    assert sc_late.all_picks.verdict_sample is not None
    assert sc_late.all_picks.verdict_sample.closed_count == 3
