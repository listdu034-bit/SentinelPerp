"""Unit tests for V8 scorecard, checkpoints (25/50/100), and near-miss labels."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from backend.api.desk_picks import (
    _parse_near_misses,
    compute_v8_scorecard,
    format_near_miss_reasons,
)

BASE_T = datetime(2027, 1, 1, 0, 0, tzinfo=timezone.utc)


def _row(
    idx: int,
    *,
    symbol: str | None = None,
    exit_offset_min: int | None = None,
    net: float | None = 5.0,
    excess: float | None = 3.0,
    funding_resolved: bool = True,
    rule_version: int = 8,
    state: str = "closed",
    entry_features: dict | None = None,
) -> dict:
    row = {
        "id": idx,
        "symbol": symbol or f"C{idx:03d}-USDT-SWAP",
        "rule_version": rule_version,
        "state": state,
        "exit_bar": BASE_T
        + timedelta(
            minutes=exit_offset_min if exit_offset_min is not None else idx * 5
        ),
        "funding_resolved": funding_resolved,
        "net_return_pct": net,
        "excess_return_pct": excess,
    }
    if entry_features is not None:
        row["entry_features"] = entry_features
    return row


def test_v8_scorecard_counts_only_rv8_resolved_and_zero_not_win():
    rows = [
        _row(1, net=10.0, excess=8.0),
        _row(2, net=0.0, excess=0.0),  # zero is NOT a win (Clarification 8)
        _row(3, net=-4.0, excess=-2.0),
        _row(4, net=-8.0, excess=-6.0),
        _row(
            5, net=20.0, excess=15.0, funding_resolved=False
        ),  # unresolved -> excluded
        _row(6, net=50.0, excess=40.0, rule_version=7),  # old rule -> ignored
        _row(7, net=50.0, excess=40.0, state="cancelled"),  # cancelled -> ignored
    ]
    sc = compute_v8_scorecard(rows)
    assert sc.trades == 4
    assert sc.unresolved_funding_count == 1
    assert sc.wins == 1
    assert sc.losses == 3
    assert sc.win_rate_pct == 25.0
    assert sc.mean_net_pct == -0.5
    # Without best 3 of [10, 0, -4, -8] -> only [-8]
    assert sc.mean_without_best3_pct == -8.0
    # Loss stats as negative numbers
    assert sc.median_loss_pct == -6.0
    assert sc.worst_pct == -8.0
    assert sc.excess_over_market_pct == 0.0
    assert sc.checkpoint_failed is False
    assert [cp.label for cp in sc.checkpoints] == ["5/25", "5/50", "5/100"]


def test_checkpoint_25_waits_for_unresolved_inside_first_25_even_with_26_closed():
    # 26 closed trades; trade #10 inside the first 25 is still waiting for funding.
    # Trade #26 is a huge win, but MUST NOT replace #10 in the first-25 slice!
    rows = [_row(i, net=5.0 if i < 12 else -1.0, excess=2.0) for i in range(25)]
    rows[10] = _row(10, net=None, excess=2.0, funding_resolved=False)
    rows.append(_row(25, net=500.0, excess=490.0, funding_resolved=True))

    sc_wait = compute_v8_scorecard(rows)
    assert sc_wait.trades == 25  # overall resolved count is 25
    assert sc_wait.unresolved_funding_count == 1
    assert sc_wait.checkpoints[0].status == "pending"
    assert sc_wait.checkpoints[0].label == "等资金费"
    assert sc_wait.checkpoint_failed is False

    # Once trade #10 resolves as a loss, first 25 has 11 wins (44% < 50%) -> fails!
    # The 26th trade (+500%) changes NOTHING about checkpoint 25.
    rows[10] = _row(10, net=-3.0, excess=-1.0, funding_resolved=True)
    sc_done = compute_v8_scorecard(rows)
    assert sc_done.checkpoints[0].status == "failed"
    assert sc_done.checkpoints[0].label == "不合格"
    assert sc_done.checkpoints[0].win_rate_pct == 44.0
    assert sc_done.checkpoint_failed is True
    assert sc_done.verdict_label == "不合格"


def test_checkpoint_25_fails_and_stays_failed_after_later_wins():
    # First 25 trades: 12 wins (48% < 50%) -> fails checkpoint 25!
    first_25 = [_row(i, net=5.0 if i < 12 else -1.0, excess=2.0) for i in range(25)]
    # Next 40 trades: huge wins that push overall win rate above 75%!
    next_40 = [_row(25 + i, net=15.0, excess=12.0) for i in range(40)]
    sc = compute_v8_scorecard(first_25 + next_40)

    cp25 = sc.checkpoints[0]
    assert cp25.target == 25
    assert cp25.status == "failed"
    assert cp25.label == "不合格"
    assert any("50%" in r for r in cp25.reasons)
    # Even though overall win_rate > 75%, failed checkpoint stays failed!
    assert sc.win_rate_pct is not None and sc.win_rate_pct > 75.0
    assert sc.checkpoint_failed is True
    assert sc.verdict_label == "不合格"


def test_checkpoint_25_fails_on_more_than_one_loss_over_30pct():
    # 20 wins + 2 big losses (-31%, -35%) + 3 small losses (-1%): win=80%, mean>0
    rows = [_row(i, net=10.0) for i in range(20)]
    rows.append(_row(20, net=-31.0))
    rows.append(_row(21, net=-35.0))
    rows.extend(_row(22 + i, net=-1.0) for i in range(3))
    sc = compute_v8_scorecard(rows)
    cp25 = sc.checkpoints[0]
    assert cp25.status == "failed"
    assert cp25.label == "不合格"
    assert cp25.big_losses_over_30_count == 2


def test_checkpoint_50_and_100_pass_and_fail_rules():
    # 50 passing trades: 64% win, mean > 0, without_best3 >= -0.5, excess > 0
    good_50 = [
        _row(i, net=6.0 if i < 32 else -3.0, excess=2.0 if i < 32 else -1.0)
        for i in range(50)
    ]
    sc50 = compute_v8_scorecard(good_50)
    assert sc50.checkpoints[0].status == "passed"
    assert sc50.checkpoints[1].status == "passed"
    assert sc50.checkpoint_failed is False

    # 50 trades failing excess <= 0 ->不合格 with plain-Chinese reason
    no_excess_50 = [
        _row(i, net=6.0 if i < 32 else -3.0, excess=-0.1) for i in range(50)
    ]
    sc50_bad = compute_v8_scorecard(no_excess_50)
    assert sc50_bad.checkpoints[1].status == "failed"
    assert sc50_bad.checkpoints[1].label == "不合格"
    assert "没比空大盘强" in sc50_bad.checkpoints[1].reasons

    # 100 trades where without_best3 <= 0 -> fails 100 checkpoint
    rows_100 = [_row(i, net=50.0, excess=10.0) for i in range(3)] + [
        _row(3 + i, net=4.0 if i < 55 else -5.5, excess=1.0) for i in range(97)
    ]
    sc100 = compute_v8_scorecard(rows_100)
    cp100 = sc100.checkpoints[2]
    assert cp100.target == 100
    assert cp100.status == "failed"
    assert cp100.label == "不合格"
    assert "去掉最好 3 笔后平均不赚钱" in cp100.reasons


def test_checkpoint_ordering_ties_broken_by_symbol():
    # All 26 trades share the SAME exit_bar; symbol order puts AAA.. before ZZZ
    # Make first 25 alphabetically ("A00".."A24") all losses, and "Z99" a giant win
    rows = [
        _row(i, symbol=f"A{i:02d}-USDT-SWAP", exit_offset_min=10, net=-5.0)
        for i in range(25)
    ]
    rows.append(_row(99, symbol="Z99-USDT-SWAP", exit_offset_min=10, net=500.0))
    sc = compute_v8_scorecard(list(reversed(rows)))
    assert sc.checkpoints[0].status == "failed"
    assert sc.checkpoints[0].win_rate_pct == 0.0


def test_near_miss_plain_chinese_labels():
    txt = format_near_miss_reasons(["oi_not_below_24h", "no_rebound_buying"])
    assert txt == "差：持仓还没低于昨天、转弱后还没出现反弹买盘"


def test_v8_scorecard_okx_only_line_and_near_miss_okx_status():
    rows = [
        # 5 resolved OKX-tradable trades: [20, 10, 6, 4, -5]
        _row(
            1,
            net=20.0,
            entry_features={"okx_status": "ok", "okx_symbol": "PEPE-USDT-SWAP"},
        ),
        _row(2, net=10.0, entry_features={"okx_status": "ok"}),
        _row(3, net=6.0, entry_features={"okx_status": "ok"}),
        _row(4, net=4.0, entry_features={"okx_status": "ok"}),
        _row(5, net=-5.0, entry_features={"okx_status": "ok"}),
        # Excluded from okx_only, still included in overall!
        _row(6, net=-20.0, entry_features={"okx_status": "not_on_okx"}),
        _row(7, net=-15.0, entry_features={"okx_status": "unknown"}),
        _row(8, net=0.0),  # old row without entry_features -> unknown
        # Unresolved OKX trade -> excluded from both overall and okx_only
        _row(
            9,
            net=100.0,
            funding_resolved=False,
            entry_features={"okx_status": "ok"},
        ),
    ]
    sc = compute_v8_scorecard(rows)
    # Overall keeps all 8 resolved trades unchanged
    assert sc.trades == 8
    assert sc.unresolved_funding_count == 1
    assert sc.wins == 4
    assert sc.win_rate_pct == 50.0
    assert sc.mean_net_pct == 0.0
    assert sc.worst_pct == -20.0

    # okx_only counts strictly the 5 resolved 'ok' trades: [20, 10, 6, 4, -5]
    okx = sc.okx_only
    assert okx.trades == 5
    assert okx.win_rate_pct == 80.0
    assert okx.mean_net_pct == 7.0
    # Without best 3 (20, 10, 6) -> [4, -5] -> mean -0.5
    assert okx.mean_without_best3_pct == -0.5
    assert okx.worst_pct == -5.0

    # When 0 OKX trades exist -> trades=0, all metrics None
    sc_none = compute_v8_scorecard(
        [_row(1, net=5.0, entry_features={"okx_status": "not_on_okx"})]
    )
    assert sc_none.okx_only.trades == 0
    assert sc_none.okx_only.win_rate_pct is None
    assert sc_none.okx_only.mean_net_pct is None
    assert sc_none.okx_only.mean_without_best3_pct is None
    assert sc_none.okx_only.worst_pct is None

    # Near-miss parser preserves okx_status and defaults missing to 'unknown'
    parsed = _parse_near_misses(
        [
            {
                "symbol": "1000PEPE-USDT-SWAP",
                "failed_conditions": ["oi_not_below_24h"],
                "okx_status": "ok",
                "okx_symbol": "PEPE-USDT-SWAP",
                "okx_price_mult": 1000,
            },
            {
                "symbol": "BB-USDT-SWAP",
                "failed_conditions": ["weak_delta_not_neg"],
                "okx_status": "not_on_okx",
            },
            {
                "symbol": "LEGACY-USDT-SWAP",
                "failed_conditions": ["weak_delta_not_neg"],
            },
        ]
    )
    assert [p.okx_status for p in parsed] == ["ok", "not_on_okx", "unknown"]
    assert parsed[0].okx_symbol == "PEPE-USDT-SWAP"
    assert parsed[0].okx_price_mult == 1000
