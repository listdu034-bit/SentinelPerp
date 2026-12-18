"""Tests for Jev v3 (long+short shadow), X2/E1a SL-only demo exits, and rule_top2."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.api.auth import current_user
from backend.api.dependencies import get_db
from backend.api.routes import exchange as exchange_route
from backend.exchange.okx_client import OkxClient, OkxKeys
from backend.features import runtime as rt
from backend.opportunities import chooser, exit_signals, slots
from backend.trading import executor, sizing

UTC = timezone.utc
T0 = datetime(2026, 12, 18, 4, 0, tzinfo=UTC)
SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
KEYS = {
    "api_key": "k-demo-1",
    "secret_key": "s-demo-1",
    "passphrase": "p-demo-1",
}


def _slot(
    idx: int,
    symbol: str,
    direction: str = "long",
    *,
    tier: int = 1,
    strength: float = 1.0,
    source: slots.SlotSource = "feature",
    ref_high: float | None = None,
    stop: float | None = None,
    rise_pct: float | None = 24.0,
) -> slots.ActiveSlot:
    snap: dict = {"source": source, "vol_24h_usd": 5e6, "funding": -0.0005, "ls": 0.9}
    if direction == "long":
        snap["rise_pct"] = rise_pct
        rule_sources = ["s1_slow" if tier == 1 else "s4_build"]
        rule_tags = [slots.S1_RULE_TAG if tier == 1 else slots.S4_RULE_TAG]
    else:
        snap["ref_high"] = ref_high if ref_high is not None else 1.10
        snap["stop"] = stop if stop is not None else 1.08
        rule_sources = ["t4_long_crowd"]
        rule_tags = [slots.T4_SHORT_RULE_TAG]
    return slots.ActiveSlot(
        event_id=idx,
        slot_index=idx,
        symbol=symbol,
        direction=direction,  # type: ignore[arg-type]
        entered_at=T0 - timedelta(minutes=15),
        enter_reason=rule_sources[0],
        rule_tier=tier,
        rule_sources=rule_sources,
        rule_tags=rule_tags,
        strength=strength,
        price_at_enter=1.0 if direction == "long" else 0.90,
        current_price=1.02 if direction == "long" else 0.88,
        snapshot=snap,
        source=source,
    )


def test_jev_v3_request_both_directions_no_tp10_and_strict_gates():
    lg = _slot(1, "AAA-USDT-SWAP", "long", tier=1, source="feature", rise_pct=18.5)
    sh = _slot(
        2, "FIL-USDT-SWAP", "short", tier=1, source="both", ref_high=5.20, stop=5.00
    )
    req, _h, lookup = chooser.build_jev_request(
        [lg, sh], open_positions_count=0, now=T0
    )
    assert req["state"]["schema_version"] == "jev-v3"
    assert req["state"]["directions"] == ["long", "short"]
    state_by_sym = {s["symbol"]: s for s in req["state"]["slots"]}
    assert state_by_sym["AAA-USDT-SWAP"]["direction"] == "long"
    assert state_by_sym["AAA-USDT-SWAP"]["source"] == "feature"
    assert state_by_sym["AAA-USDT-SWAP"]["rise_pct"] == pytest.approx(18.5)
    assert state_by_sym["FIL-USDT-SWAP"]["direction"] == "short"
    assert state_by_sym["FIL-USDT-SWAP"]["source"] == "both"
    assert state_by_sym["FIL-USDT-SWAP"]["ref_high"] == pytest.approx(5.20)
    assert state_by_sym["FIL-USDT-SWAP"]["stop"] == pytest.approx(5.00)
    assert set(req["questions"]["best"]["criteria"]) == {
        "AAA-USDT-SWAP:long",
        "FIL-USDT-SWAP:short",
        "none",
    }
    assert "pnet_1" in req["questions"] and "pnet_2" in req["questions"]
    assert "tp_1" not in req["questions"]
    dumped = json.dumps(req).lower()
    for banned in ("+10% tp", "-5% sl", "tp10", "sl5"):
        assert banned not in dumped

    # Gate 1: SENT case (prob=0.09 < 0.20, even if pnet >= 0.50) blocked
    sent_body = {
        "model": "jev-1.14.0",
        "answers": {
            "best": {
                "choice": "AAA-USDT-SWAP:long",
                "confidence": 0.4,
                "probabilities": {
                    "AAA-USDT-SWAP:long": 0.09,
                    "FIL-USDT-SWAP:short": 0.05,
                    "none": 0.04,
                },
            },
            "pnet_1": {"noul": 0.58},
            "pnet_2": {"noul": 0.62},
        },
    }
    _, sent_picks = chooser.parse_and_select_jev_picks(sent_body, lookup)
    assert sent_picks == []

    # Gate 2: prob <= none blocked (even when prob >= 0.20 and pnet >= 0.50)
    tie_none_body = {
        "model": "jev-1.14.0",
        "answers": {
            "best": {
                "choice": "AAA-USDT-SWAP:long",
                "confidence": 0.5,
                "probabilities": {
                    "AAA-USDT-SWAP:long": 0.35,
                    "FIL-USDT-SWAP:short": 0.25,
                    "none": 0.40,
                },
            },
            "pnet_1": {"noul": 0.70},
            "pnet_2": {"noul": 0.70},
        },
    }
    _, tie_picks = chooser.parse_and_select_jev_picks(tie_none_body, lookup)
    assert tie_picks == []

    # Gate 3: pnet < 0.50 blocked; qualifying short keeps fixed direction from slot
    mixed_body = {
        "model": "jev-1.14.0",
        "answers": {
            "best": {
                "choice": "FIL-USDT-SWAP:short",
                "confidence": 0.78,
                "probabilities": {
                    "FIL-USDT-SWAP:short": 0.55,
                    "AAA-USDT-SWAP:long": 0.30,
                    "none": 0.15,
                },
            },
            "pnet_1": {"noul": 0.49},
            "pnet_2": {"noul": 0.61},
        },
    }
    _, mixed_picks = chooser.parse_and_select_jev_picks(mixed_body, lookup)
    assert len(mixed_picks) == 1
    assert mixed_picks[0].symbol == "FIL-USDT-SWAP"
    assert mixed_picks[0].direction == "short"
    assert mixed_picks[0].source == "both"
    assert mixed_picks[0].ref_high == pytest.approx(5.20)
    assert mixed_picks[0].pnet == pytest.approx(0.61)

    # Gate 4: missing pnet_2 or unknown key raises ValueError (fail closed)
    missing_pnet = {
        "model": "jev-1.14.0",
        "answers": {
            "best": {
                "choice": "FIL-USDT-SWAP:short",
                "confidence": 0.7,
                "probabilities": {"FIL-USDT-SWAP:short": 0.7, "none": 0.3},
            },
            "pnet_1": {"noul": 0.6},
        },
    }
    with pytest.raises(ValueError, match="pnet_2"):
        chooser.parse_and_select_jev_picks(missing_pnet, lookup)

    unknown_key = {
        "model": "jev-1.14.0",
        "answers": {
            "best": {
                "choice": "FIL-USDT-SWAP:long",
                "confidence": 0.7,
                "probabilities": {"FIL-USDT-SWAP:long": 0.7, "none": 0.3},
            },
            "pnet_1": {"noul": 0.6},
            "pnet_2": {"noul": 0.6},
        },
    }
    with pytest.raises(ValueError):
        chooser.parse_and_select_jev_picks(unknown_key, lookup)


def test_rule_top2_priority_both_short_first_and_one_per_symbol():
    s_t4_both = _slot(
        1, "BOTH-USDT-SWAP", "short", tier=1, strength=0.05, source="both"
    )
    s_s1_hi = _slot(2, "S1HI-USDT-SWAP", "long", tier=1, strength=3.0, source="feature")
    s_t4_feat = _slot(
        3, "T4FT-USDT-SWAP", "short", tier=1, strength=0.10, source="feature"
    )
    s_s4_hi = _slot(4, "S4HI-USDT-SWAP", "long", tier=2, strength=9.0, source="case")

    picks = chooser.rule_top2_baseline([s_s4_hi, s_t4_feat, s_s1_hi, s_t4_both])
    assert [(p.symbol, p.direction, p.source) for p in picks] == [
        ("BOTH-USDT-SWAP", "short", "both"),
        ("S1HI-USDT-SWAP", "long", "feature"),
    ]

    # When only Tier 2 exists, picks Tier 2 by strength desc then symbol asc
    s_s4_a = _slot(5, "AAA-USDT-SWAP", "long", tier=2, strength=1.0)
    s_s4_b = _slot(6, "BBB-USDT-SWAP", "long", tier=2, strength=1.0)
    s_s4_c = _slot(7, "CCC-USDT-SWAP", "long", tier=2, strength=2.0)
    t2_picks = chooser.rule_top2_baseline([s_s4_b, s_s4_a, s_s4_c])
    assert [p.symbol for p in t2_picks] == ["CCC-USDT-SWAP", "AAA-USDT-SWAP"]


async def test_record_jev_decision_saves_rule_and_random_picks_on_no_key():
    inserted: list[tuple] = []
    updated_rand: list[tuple] = []

    class FakeDB:
        async def fetchval(self, sql, *args):
            inserted.append(args)
            return 77

        async def execute(self, sql, *args):
            updated_rand.append(args)

    lg = _slot(1, "AAA-USDT-SWAP", "long", tier=1, strength=1.5)
    sh = _slot(2, "BBB-USDT-SWAP", "short", tier=1, strength=0.08, source="both")
    null_res = await chooser.NullChooser().choose(
        [lg, sh], open_positions_count=0, now=T0
    )
    assert null_res.status == "no_key" and null_res.picks == []

    dec_id, rand2, rule2 = await chooser.record_jev_decision(
        FakeDB(),
        decided_at=T0,
        trigger_reason="slot_change",
        slots=[lg, sh],
        result=null_res,
    )
    assert dec_id == 77
    assert [(p.symbol, p.direction) for p in rule2] == [
        ("BBB-USDT-SWAP", "short"),
        ("AAA-USDT-SWAP", "long"),
    ]
    assert len(rand2) == 2
    saved_rule = json.loads(inserted[0][14])
    saved_rand = json.loads(updated_rand[0][1])
    assert len(saved_rule) == 2 and len(saved_rand) == 2
    assert inserted[0][2] == "jev-v3"


async def test_v3_shadow_uses_x2_and_e1a_and_scoreboard_excludes_v2():
    assert chooser.MAX_DECISION_FILL_PER_TICK == 2
    assert "49 hours 15 minutes" in chooser.UNFILLED_DECISIONS_SQL
    assert "funding_rate" in chooser.V3_FINAL_PATHS_SQL
    assert "$2::timestamptz" in chooser.V3_FINAL_PATHS_SQL
    ebt = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    now = ebt + timedelta(hours=50)
    v3_updates: list[tuple] = []

    class FakeDB:
        async def execute(self, sql, *args):
            if "SET v3_outcomes" in sql:
                v3_updates.append(args)

        async def fetch(self, sql, *args):
            if "FROM jev_decisions" in sql and "filled_at IS NULL" in sql:
                return [
                    {
                        "id": 501,
                        "decided_at": ebt - timedelta(minutes=1),
                        "schema_version": "jev-v3",
                        "entry_bar_time": ebt,
                        "slots_json": json.dumps(
                            [
                                {
                                    "symbol": "LONG1-USDT-SWAP",
                                    "direction": "long",
                                    "source": "feature",
                                    "rule_tier": 1,
                                },
                                {
                                    "symbol": "SHORT1-USDT-SWAP",
                                    "direction": "short",
                                    "source": "both",
                                    "rule_tier": 1,
                                    "ref_high": 1.12,
                                },
                            ]
                        ),
                        "picks": json.dumps(
                            [
                                {
                                    "symbol": "LONG1-USDT-SWAP",
                                    "direction": "long",
                                    "source": "feature",
                                }
                            ]
                        ),
                        "rule_top2_picks": json.dumps(
                            [
                                {
                                    "symbol": "SHORT1-USDT-SWAP",
                                    "direction": "short",
                                    "source": "both",
                                    "ref_high": 1.12,
                                },
                                {
                                    "symbol": "LONG1-USDT-SWAP",
                                    "direction": "long",
                                    "source": "feature",
                                },
                            ]
                        ),
                        "random_picks": json.dumps(
                            [
                                {
                                    "symbol": "SHORT1-USDT-SWAP",
                                    "direction": "short",
                                    "source": "both",
                                    "ref_high": 1.12,
                                }
                            ]
                        ),
                    }
                ]
            if "price_close" in sql and "ANY($2::timestamptz[])" in sql:
                return [
                    {"symbol": "LONG1-USDT-SWAP", "time": ebt, "price_close": 1.0},
                    {"symbol": "SHORT1-USDT-SWAP", "time": ebt, "price_close": 1.0},
                ]
            if "FROM market_features_1m" in sql and "funding_rate" in sql:
                rows = []
                # Long hits -10% SL at minute 30; Short hits ref_high=1.12 at minute 20
                for m in range(1, 40):
                    rows.append(
                        {
                            "symbol": "LONG1-USDT-SWAP",
                            "time": ebt + timedelta(minutes=m),
                            "price_high": 1.01,
                            "price_low": 0.89 if m == 30 else 0.99,
                            "price_close": 0.90 if m == 30 else 1.0,
                            "funding_rate": 0.0001,
                        }
                    )
                    rows.append(
                        {
                            "symbol": "SHORT1-USDT-SWAP",
                            "time": ebt + timedelta(minutes=m),
                            "price_high": 1.13 if m == 20 else 1.02,
                            "price_low": 0.98,
                            "price_close": 1.11 if m == 20 else 0.99,
                            "funding_rate": 0.0004,
                        }
                    )
                return rows
            if "FROM feature_hourly" in sql:
                start_h = args[0]
                return [
                    {
                        "symbol": "ALT-USDT-SWAP",
                        "hour": start_h + timedelta(hours=h),
                        "open": 1.0,
                        "high": 1.05,
                        "low": 0.98,
                        "close": 1.04,
                        "funding_avg": 0.0002,
                    }
                    for h in range(48)
                ]
            return []

    filled = await chooser.fill_jev_decision_outcomes(FakeDB(), now, limit=5)
    assert filled == 1
    assert len(v3_updates) == 1
    saved = json.loads(v3_updates[0][1])
    assert saved["jev"][0]["exit_reason"] == "sl"
    assert saved["jev"][0]["entry_bar_time"] == ebt.isoformat()
    assert saved["jev"][0]["exit_at"] == (ebt + timedelta(minutes=31)).isoformat()
    assert saved["jev"][0]["gross"] == pytest.approx(-0.10)
    assert saved["rule_top2"][0]["direction"] == "short"
    assert saved["rule_top2"][0]["entry_bar_time"] == ebt.isoformat()
    assert saved["rule_top2"][0]["exit_at"] == (ebt + timedelta(minutes=21)).isoformat()
    assert saved["rule_top2"][0]["exit_reason"] == "stop"
    assert saved["rule_top2"][0]["gross"] == pytest.approx(-0.12)
    assert saved["rule_top2"][0]["net"] == pytest.approx(-0.123)

    # Scoreboard excludes legacy v2 rows and splits v3 by direction, arm, and t4_both
    board = chooser.summarize_v3_scoreboard_rows(
        [
            {"schema_version": "jev-v2-long", "v3_outcomes": saved},
            {
                "id": 1,
                "decided_at": ebt - timedelta(minutes=1),
                "entry_bar_time": ebt,
                "schema_version": "jev-v3",
                "v3_outcomes": saved,
            },
        ]
    )
    assert board.long.jev.n == 1
    assert board.long.jev.raw_n == 1
    assert board.long.jev.days == 1
    assert board.long.jev.mean_net == pytest.approx(-0.103)
    assert board.long.jev.sample_insufficient is True
    assert board.long.jev.badge == "样本不足"
    assert board.short.jev.n == 0
    assert board.short.jev.raw_n == 0
    assert board.short.jev.days == 0
    assert board.short.rule_top2.n == 1
    assert board.short.rule_top2.raw_n == 1
    assert board.short.rule_top2.days == 1
    assert board.short.rule_top2.mean_net == pytest.approx(-0.123)
    assert board.short.t4_both is not None and board.short.t4_both.n == 1
    assert board.short.t4_both.raw_n == 1
    assert board.short.t4_both.days == 1
    assert board.short.random2.n == 1


def test_sl_only_rounding_and_okx_place_order_body():
    # Long: 1.00 * 0.90 = 0.90; with tick=0.04, 0.90/0.04 = 22.5 -> CEILING = 0.92
    sl_ceil = sizing.x2_long_stop_price(Decimal("1.00"), Decimal("0.04"))
    assert sl_ceil == Decimal("0.92")
    sl_exact = sizing.x2_long_stop_price(Decimal("1.00"), Decimal("0.01"))
    assert sl_exact == Decimal("0.90")
    # Short: min(ref_high, price*1.20) rounded FLOOR to tick, must be > price
    sh_ref = sizing.e1a_short_stop_price(
        Decimal("1.00"), Decimal("0.03"), Decimal("1.10")
    )
    assert sh_ref == Decimal("1.08")
    sh_cap = sizing.e1a_short_stop_price(
        Decimal("1.00"), Decimal("0.01"), Decimal("1.50")
    )
    assert sh_cap == Decimal("1.20")
    # Price >= ref_high -> None
    sh_ge = sizing.e1a_short_stop_price(
        Decimal("1.10"), Decimal("0.01"), Decimal("1.10")
    )
    assert sh_ge is None
    # Rounded down to <= price -> None
    sh_le = sizing.e1a_short_stop_price(
        Decimal("1.00"), Decimal("0.05"), Decimal("1.04")
    )
    assert sh_le is None


async def test_okx_client_sl_only_place_order_and_conditional_algo_history():
    seen_orders: list[dict] = []
    seen_queries: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/trade/order":
            seen_orders.append(json.loads(request.content))
            return httpx.Response(200, json={"code": "0", "data": [{"sCode": "0"}]})
        if request.url.path == "/api/v5/trade/orders-algo-history":
            seen_queries.append(str(request.url.query.decode()))
            return httpx.Response(200, json={"code": "0", "data": []})
        raise AssertionError(f"unexpected {request.url}")

    client = OkxClient(
        "https://okx.invalid",
        OkxKeys(**KEYS),
        "demo",
        transport=httpx.MockTransport(respond),
    )
    await client.place_order(
        "AAA-USDT-SWAP", "buy", "long", Decimal("10"), "spr1", None, Decimal("0.90")
    )
    await client.place_order(
        "FIL-USDT-SWAP", "sell", "short", Decimal("5"), "spr2", None, Decimal("5.00")
    )
    assert len(seen_orders) == 2
    for body in seen_orders:
        (algo,) = body["attachAlgoOrds"]
        assert "tpTriggerPx" not in algo
        assert "tpOrdPx" not in algo
        assert "tpTriggerPxType" not in algo
        assert algo["slOrdPx"] == "-1"
        assert algo["slTriggerPxType"] == "last"
    assert seen_orders[0]["attachAlgoOrds"][0]["slTriggerPx"] == "0.9"
    assert seen_orders[1]["attachAlgoOrds"][0]["slTriggerPx"] == "5"

    # Never allow submitting without SL
    with pytest.raises(ValueError, match="SL"):
        await client.place_order(
            "AAA-USDT-SWAP", "buy", None, Decimal("10"), "spr3", None, None
        )

    await client.algo_history("FIL-USDT-SWAP", ord_type="conditional")
    await client.algo_history("AAA-USDT-SWAP")
    assert "ordType=conditional" in seen_queries[0]
    assert "ordType=oco" in seen_queries[1]


async def test_executor_order_source_routing_short_above_ref_high_and_signal_exits(
    monkeypatch,
):
    trader = executor.DemoTrader(SimpleNamespace())
    trader.catalog_by_env["demo"] = {
        "SHORT1-USDT-SWAP": {
            "instId": "SHORT1-USDT-SWAP",
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
        },
        "LONG1-USDT-SWAP": {
            "instId": "LONG1-USDT-SWAP",
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
        },
    }
    trader.catalog_until_by_env["demo"] = 9e18

    # 1) Short skipped with 'above_ref_high' when ticker price >= ref_high
    updates: list[dict] = []

    async def fake_update(db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)
    place_calls: list[tuple] = []

    class FakeClient:
        async def ticker(self, sym):
            return {"last": "1.12" if sym == "SHORT1-USDT-SWAP" else "1.00"}

        async def balance(self):
            return {"avail_usdt": "1000", "total_eq": "1000"}

        async def positions(self):
            return []

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def set_leverage(self, sym, pos_side=None):
            return {}

        async def place_order(self, *args):
            place_calls.append(args)
            return {"ordId": "o1"}

        async def order(self, sym, cl_ord_id):
            return None

    ok_short = await trader._submit(
        None,
        FakeClient(),
        {"pct": Decimal("0.1")},
        1,
        "SHORT1-USDT-SWAP",
        "short",
        "spr_short",
        T0,
        sl_only=True,
        ref_high=Decimal("1.10"),
    )
    assert ok_short is False
    assert place_calls == []
    assert updates[-1]["skip_reason"] == "above_ref_high"

    # 2) Long SL-only submission attaches tp=None, sl=0.90 (and stores tp_px=None)
    ok_long = await trader._submit(
        None,
        FakeClient(),
        {"pct": Decimal("0.1")},
        2,
        "LONG1-USDT-SWAP",
        "long",
        "spr_long",
        T0,
        sl_only=True,
    )
    assert ok_long is True
    assert place_calls[0][5] is None
    assert place_calls[0][6] == Decimal("0.90")
    assert any(
        u.get("tp_px") is None and u.get("sl_px") == Decimal("0.90") for u in updates
    )

    # 3) order_source='rule_top2' routes from rule_top2_picks even when status='no_key'
    inserted_rows: list[tuple] = []
    submitted_meta: list[tuple] = []

    class FakeRouteDB:
        async def fetchrow(self, sql, *args):
            return {
                "id": 88,
                "decided_at": T0,
                "status": "no_key",
                "picks": "[]",
                "rule_top2_picks": json.dumps(
                    [
                        {
                            "symbol": "SHORT1-USDT-SWAP",
                            "direction": "short",
                            "ref_high": 1.15,
                        }
                    ]
                ),
                "slots_json": "[]",
            }

        async def fetch(self, sql, *args):
            return []

        async def fetchval(self, sql, *args):
            if "coalesce(sum(pnl_usdt)" in sql:
                return Decimal("0")
            if "created_at > $3" in sql:
                return None
            if "INSERT INTO trade_bot_trades" in sql:
                inserted_rows.append(args)
                return 301
            return None

    async def capture_submit(
        db,
        client,
        settings,
        trade_id,
        sym,
        side,
        cl_ord_id,
        now,
        *,
        sl_only=False,
        ref_high=None,
    ):
        submitted_meta.append((sym, side, cl_ord_id, sl_only, ref_high))
        return True

    trader._submit = capture_submit
    await trader.open_jev_candidates(
        FakeRouteDB(),
        FakeClient(),
        {
            "jev_enabled": True,
            "order_source": "rule_top2",
            "jev_max_positions": 2,
            "daily_loss_pct": Decimal("0.03"),
            "stopped_day": None,
            "pct": Decimal("0.1"),
        },
        88,
        [],
        T0,
        account_uid="demo-1",
    )
    assert len(inserted_rows) == 1
    assert inserted_rows[0][7] == "rule_top2"  # source column
    assert submitted_meta[0][0] == "SHORT1-USDT-SWAP"
    assert submitted_meta[0][1] == "short"
    assert submitted_meta[0][2].startswith("spr")
    assert submitted_meta[0][3] is True
    assert submitted_meta[0][4] == Decimal("1.15")

    # 4) Reconcile: long (source='rule_top2') closed by top signal; short NOT closed
    closed_syms: list[str] = []

    class FakeRecClient:
        async def positions_history(self, sym):
            return []

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def close_position(self, sym, pos_side=None):
            closed_syms.append(sym)
            return {}

        async def algo_history(self, sym, *, ord_type="oco"):
            return []

    long_trade = {
        "id": 10,
        "symbol": "LONG1-USDT-SWAP",
        "side": "long",
        "source": "rule_top2",
        "opened_at": T0 - timedelta(hours=2),
        "missing_since": None,
        "close_confirmed_at": None,
        "close_requested_at": None,
        "exit_signal": None,
    }
    short_trade = {
        "id": 11,
        "symbol": "SHORT1-USDT-SWAP",
        "side": "short",
        "source": "rule_top2",
        "opened_at": T0 - timedelta(hours=2),
        "missing_since": None,
        "close_confirmed_at": None,
        "close_requested_at": None,
        "exit_signal": None,
    }
    positions = [
        {
            "inst_id": "LONG1-USDT-SWAP",
            "side": "long",
            "margin_mode": "isolated",
            "size": 5,
        },
        {
            "inst_id": "SHORT1-USDT-SWAP",
            "side": "short",
            "margin_mode": "isolated",
            "size": 5,
        },
    ]
    sig_states = {
        "LONG1-USDT-SWAP": exit_signals.LiveExitState(
            triggers=[exit_signals.ExitTrigger("t1_blowoff", T0 - timedelta(minutes=5))]
        ),
        "SHORT1-USDT-SWAP": exit_signals.LiveExitState(
            triggers=[exit_signals.ExitTrigger("t1_blowoff", T0 - timedelta(minutes=5))]
        ),
    }
    await trader.reconcile(
        None,
        FakeRecClient(),
        [long_trade, short_trade],
        positions,
        T0,
        exit_signals=sig_states,
    )
    assert closed_syms == ["LONG1-USDT-SWAP"]

    # 5) Trigger backfill queries ordType="conditional" when tp_px is None
    #    and falls back to 'sl' when actualSide is empty on conditional history.
    algo_mock = AsyncMock(
        return_value=[
            {
                "instId": "SHORT1-USDT-SWAP",
                "actualSide": "",
                "slTriggerPx": "1.08",
                "uTime": str(int(T0.timestamp() * 1000)),
            }
        ]
    )
    bf_client = SimpleNamespace(
        algo_history=algo_mock,
        order=AsyncMock(return_value={}),
    )
    sl_trade = {
        "id": 12,
        "symbol": "SHORT1-USDT-SWAP",
        "cl_ord_id": "spr12",
        "tp_px": None,
        "sl_px": Decimal("1.08"),
    }
    fields = await trader._trigger_fields(bf_client, sl_trade, T0, "sl", T0)
    algo_mock.assert_awaited_once_with("SHORT1-USDT-SWAP", ord_type="conditional")
    assert fields["exit_reason"] == "sl"
    assert fields["trigger_kind"] == "sl"
    assert fields["trigger_px"] == Decimal("1.08")

    # 6) exit_reason never labels a close 'tp' when tp_px is None
    assert (
        executor.exit_reason(
            {
                "side": "long",
                "entry_px": Decimal("1.00"),
                "tp_px": None,
                "close_requested_at": None,
            },
            "2",
            Decimal("1.15"),
        )
        == "manual"
    )
    assert (
        executor.exit_reason(
            {
                "side": "short",
                "entry_px": Decimal("1.00"),
                "tp_px": None,
                "close_requested_at": None,
            },
            "2",
            Decimal("0.85"),
        )
        == "manual"
    )
    assert (
        executor.exit_reason(
            {
                "side": "short",
                "entry_px": Decimal("1.00"),
                "tp_px": None,
                "close_requested_at": None,
            },
            "2",
            Decimal("1.15"),
        )
        == "sl"
    )


async def test_runtime_obs_syms_only_long_and_counts_both_auto_sources(monkeypatch):
    evaluated_syms: list[list[str]] = []

    class FakeDB:
        async def fetch(self, sql, *args):
            if "FROM trade_bot_trades" in sql:
                assert "IN ('jev', 'rule_top2')" in sql
                return [
                    {"symbol": "OPENL-USDT-SWAP", "side": "long"},
                    {"symbol": "OPENS-USDT-SWAP", "side": "short"},
                ]
            if "FROM jev_decisions" in sql:
                return [
                    {
                        "picks": json.dumps(
                            [
                                {"symbol": "SHADL-USDT-SWAP", "direction": "long"},
                                {"symbol": "SHADS-USDT-SWAP", "direction": "short"},
                            ]
                        ),
                        "random_picks": "[]",
                        "rule_top2_picks": "[]",
                    }
                ]
            return []

        async def fetchrow(self, sql, *args):
            return {"decided_at": datetime.now(UTC)}

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = None
    runtime.redis = None
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {}
    runtime._jev_breaker = chooser.CircuitBreaker()
    runtime.demo_trader = SimpleNamespace(tick_jev=AsyncMock())

    async def fake_job(name, fn, *, with_connection=False):
        await fn(FakeDB())

    async def _noop(val):
        return val

    async def fake_eval(db, syms, now):
        evaluated_syms.append(sorted(syms))
        return {}

    async def fake_run_slots(db, now, state=None):
        return {
            "slots": [],
            "updated_at": now,
            "sample_n": 0,
            "short_sample_n": 0,
            "membership_changed": False,
        }

    runtime._job = fake_job
    monkeypatch.setattr(rt, "run_slots_db_tick", fake_run_slots)
    monkeypatch.setattr(rt, "evaluate_live_exit_signals", fake_eval)
    monkeypatch.setattr(rt, "record_live_exit_observations", lambda db, s: _noop(0))
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))

    await runtime.pick_slots_tick()
    assert evaluated_syms == [["OPENL-USDT-SWAP", "SHADL-USDT-SWAP"]]


def test_exchange_bot_jev_route_persists_order_source_and_demo_only():
    saved_args: list[tuple] = []

    class FakeTx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    class FakeDB:
        def transaction(self):
            return FakeTx()

        async def fetchval(self, sql, *args):
            return 0

        async def fetch(self, sql, *args):
            return []

        async def fetchrow(self, sql, *args):
            if "INSERT INTO trade_bot_settings" in sql:
                saved_args.append(args)
                return {
                    "enabled": args[0],
                    "order_source": args[1],
                    "pct": args[2],
                    "max_positions": args[3],
                    "daily_loss_pct": args[4],
                    "stopped_reason": None,
                }
            return None

    app = FastAPI()
    app.state.settings = SimpleNamespace(
        jev_config=lambda: None, ai_store=lambda: Path("/tmp")
    )
    app.include_router(exchange_route.router, prefix="/api")
    app.dependency_overrides[current_user] = lambda: SimpleNamespace(username="op")
    app.dependency_overrides[get_db] = lambda: FakeDB()

    client = TestClient(app)
    res_live = client.get("/api/exchanges/okx/bot/jev?env=live")
    assert res_live.status_code == 403

    res_put = client.put(
        "/api/exchanges/okx/bot/jev?env=demo",
        json={
            "enabled": False,
            "order_source": "rule_top2",
            "pct": 0.1,
            "max_positions": 2,
            "daily_loss_pct": 0.03,
        },
    )
    assert res_put.status_code == 200
    assert res_put.json()["order_source"] == "rule_top2"
    assert saved_args[0][1] == "rule_top2"


def test_jev_v3_migration_verbatim_in_init_db():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_jev_v3.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_jev_v3.sql").read_text().strip()
    assert migration in init_db
    assert "order_source" in migration
    assert "'rule_top2'" in migration
    assert "idx_trade_bot_trades_jev_cooldown" in migration
    assert "v3_outcomes" in migration
    assert "DROP COLUMN IF EXISTS order_source" in rollback


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Requires M2 test database"
)
async def test_jev_v3_migration_idempotent_and_rollback():
    conn = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    schema = "jev_v3_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        for table in ("trade_bot_settings", "trade_bot_trades", "jev_decisions"):
            await conn.execute(
                f"CREATE TABLE {table} (LIKE public.{table} "
                "INCLUDING DEFAULTS INCLUDING IDENTITY "
                "INCLUDING CONSTRAINTS INCLUDING INDEXES)"
            )
        mig_sql = (SCRIPTS / "migrate_jev_v3.sql").read_text()
        rb_sql = (SCRIPTS / "rollback_jev_v3.sql").read_text()
        await conn.execute(rb_sql)
        await conn.execute(mig_sql)
        await conn.execute(mig_sql)
        await conn.execute(
            """INSERT INTO trade_bot_settings (exchange, env, order_source)
               VALUES ('okx', 'demo', 'rule_top2')"""
        )
        row = await conn.fetchrow(
            "SELECT order_source FROM trade_bot_settings "
            "WHERE exchange='okx' AND env='demo'"
        )
        assert row["order_source"] == "rule_top2"
        await conn.execute(rb_sql)
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


def _v3_item(
    sym: str,
    direction: str,
    entry_t: datetime,
    *,
    exit_t: datetime | None = None,
    net: float | None = 0.05,
    source: str = "feature",
    censored: bool = False,
    exit_reason: str = "time",
    include_times: bool = True,
) -> dict:
    item = {
        "symbol": sym,
        "direction": direction,
        "source": source,
        "net": None if censored else net,
        "alt_net": None if censored else 0.01,
        "excess": None if censored or net is None else net - 0.01,
        "exit_reason": "censored" if censored else exit_reason,
        "censored": censored,
    }
    if include_times:
        item["entry_bar_time"] = entry_t.isoformat()
        item["exit_at"] = exit_t.isoformat() if exit_t is not None else None
    return item


def _v3_row(
    row_id: int,
    entry_t: datetime,
    *,
    jev: list[dict] | None = None,
    rule_top2: list[dict] | None = None,
    random2: list[dict] | None = None,
) -> dict:
    return {
        "id": row_id,
        "decided_at": entry_t - timedelta(minutes=1),
        "entry_bar_time": entry_t,
        "schema_version": "jev-v3",
        "v3_outcomes": {
            "jev": jev or [],
            "rule_top2": rule_top2 or [],
            "random2": random2 or [],
        },
    }


def test_v3_scoreboard_dedup_consecutive_repeats_and_old_row_fallback():
    base = datetime(2026, 12, 10, 8, 0, tzinfo=timezone.utc)
    # Same coin picked in 10 consecutive 15m decisions -> n=1, raw_n=10, days=1
    rows = [
        _v3_row(
            i + 1,
            base + timedelta(minutes=15 * i),
            jev=[
                _v3_item(
                    "BICO-USDT-SWAP",
                    "long",
                    base + timedelta(minutes=15 * i),
                    exit_t=base + timedelta(minutes=15 * i, hours=48),
                    net=0.10 if i == 0 else -0.08,
                )
            ],
        )
        for i in range(10)
    ]
    # Pass out of order to ensure (decided_at, id) sorting works
    board = chooser.summarize_v3_scoreboard_rows(list(reversed(rows)))
    assert board.long.jev.n == 1
    assert board.long.jev.raw_n == 10
    assert board.long.jev.days == 1
    assert board.long.jev.mean_net == pytest.approx(0.10)
    assert "ORDER BY decided_at ASC, id ASC" in chooser.V3_SCOREBOARD_ROWS_SQL

    # Old filled rows missing entry_bar_time/exit_at in v3_outcomes fall back to
    # row.entry_bar_time and +48h.
    old1 = _v3_item("OLD-USDT-SWAP", "long", base, net=0.06, include_times=False)
    old2 = _v3_item(
        "OLD-USDT-SWAP",
        "long",
        base + timedelta(hours=30),
        net=-0.04,
        include_times=False,
    )
    old3 = _v3_item(
        "OLD-USDT-SWAP",
        "long",
        base + timedelta(hours=48),
        net=0.02,
        include_times=False,
    )
    old_rows = [
        _v3_row(1, base, jev=[old1]),
        _v3_row(2, base + timedelta(hours=30), jev=[old2]),
        _v3_row(3, base + timedelta(hours=48), jev=[old3]),
    ]
    old_board = chooser.summarize_v3_scoreboard_rows(old_rows)
    assert old_board.long.jev.n == 2
    assert old_board.long.jev.raw_n == 3
    assert old_board.long.jev.days == 2
    assert old_board.long.jev.mean_net == pytest.approx(0.04)


def test_v3_scoreboard_dedup_cooldown_and_open_trade_gate():
    t0 = datetime(2026, 12, 10, 0, 0, tzinfo=timezone.utc)
    # Trade 1 stops out quickly after 2h, but 24h cooldown blocks +10h repeat.
    # Trade 2 enters at +24h and stays open for 36h (exits at +60h), blocking +50h
    # even though +50h is > 24h after Trade 2's entry. Trade 3 enters at +60h.
    rows = [
        _v3_row(
            1,
            t0,
            jev=[
                _v3_item(
                    "AAA-USDT-SWAP",
                    "long",
                    t0,
                    exit_t=t0 + timedelta(hours=2),
                    net=-0.10,
                    exit_reason="sl",
                )
            ],
        ),
        _v3_row(
            2,
            t0 + timedelta(hours=10),
            jev=[
                _v3_item(
                    "AAA-USDT-SWAP",
                    "long",
                    t0 + timedelta(hours=10),
                    exit_t=t0 + timedelta(hours=12),
                    net=0.50,
                )
            ],
        ),
        _v3_row(
            3,
            t0 + timedelta(hours=24),
            jev=[
                _v3_item(
                    "AAA-USDT-SWAP",
                    "long",
                    t0 + timedelta(hours=24),
                    exit_t=t0 + timedelta(hours=60),
                    net=0.04,
                )
            ],
        ),
        _v3_row(
            4,
            t0 + timedelta(hours=50),
            jev=[
                _v3_item(
                    "AAA-USDT-SWAP",
                    "long",
                    t0 + timedelta(hours=50),
                    exit_t=t0 + timedelta(hours=70),
                    net=0.90,
                )
            ],
        ),
        _v3_row(
            5,
            t0 + timedelta(hours=60),
            jev=[
                _v3_item(
                    "AAA-USDT-SWAP",
                    "long",
                    t0 + timedelta(hours=60),
                    exit_t=t0 + timedelta(hours=65),
                    net=0.06,
                )
            ],
        ),
    ]
    board = chooser.summarize_v3_scoreboard_rows(rows)
    assert board.long.jev.n == 3
    assert board.long.jev.raw_n == 5
    assert board.long.jev.days == 3
    assert board.long.jev.mean_net == pytest.approx((-0.10 + 0.04 + 0.06) / 3)


def test_v3_scoreboard_dedup_arms_directions_and_t4_both_independent():
    t0 = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(minutes=30)
    rows = [
        _v3_row(
            1,
            t0,
            jev=[
                _v3_item(
                    "COIN-USDT-SWAP",
                    "long",
                    t0,
                    exit_t=t0 + timedelta(hours=48),
                    net=0.08,
                )
            ],
            rule_top2=[
                _v3_item(
                    "COIN-USDT-SWAP",
                    "short",
                    t0,
                    exit_t=t0 + timedelta(hours=48),
                    net=0.05,
                    source="feature",
                ),
                _v3_item(
                    "DUAL-USDT-SWAP",
                    "short",
                    t0,
                    exit_t=t0 + timedelta(hours=48),
                    net=0.09,
                    source="both",
                ),
            ],
            random2=[
                _v3_item(
                    "COIN-USDT-SWAP",
                    "long",
                    t0,
                    exit_t=t0 + timedelta(hours=48),
                    net=0.02,
                )
            ],
        ),
        _v3_row(
            2,
            t1,
            # Same coin in opposite direction (short) for jev is independent of long!
            jev=[
                _v3_item(
                    "COIN-USDT-SWAP",
                    "short",
                    t1,
                    exit_t=t1 + timedelta(hours=48),
                    net=0.04,
                )
            ],
            rule_top2=[
                # COIN long in rule_top2 is independent of jev long & rule_top2 short
                _v3_item(
                    "COIN-USDT-SWAP",
                    "long",
                    t1,
                    exit_t=t1 + timedelta(hours=48),
                    net=0.03,
                ),
                # COIN short already open in rule_top2 (entered as feature); upgrading
                # to 'both' while open is dropped and must NOT enter t4_both
                _v3_item(
                    "COIN-USDT-SWAP",
                    "short",
                    t1,
                    exit_t=t1 + timedelta(hours=48),
                    net=0.20,
                    source="both",
                ),
                # Repeat of already-open DUAL short with source=both is dropped too
                _v3_item(
                    "DUAL-USDT-SWAP",
                    "short",
                    t1,
                    exit_t=t1 + timedelta(hours=48),
                    net=-0.10,
                    source="both",
                ),
            ],
            random2=[],
        ),
    ]
    board = chooser.summarize_v3_scoreboard_rows(rows)
    assert board.long.jev.n == 1 and board.long.jev.raw_n == 1
    assert board.short.jev.n == 1 and board.short.jev.raw_n == 1
    assert board.long.rule_top2.n == 1 and board.long.rule_top2.raw_n == 1
    assert board.long.random2.n == 1 and board.long.random2.raw_n == 1
    # rule_top2 short has 2 unique trades (COIN feature + DUAL both) out of 4 raw picks
    assert board.short.rule_top2.n == 2
    assert board.short.rule_top2.raw_n == 4
    # t4_both is derived strictly from deduped rule_top2 -> only DUAL counts!
    assert board.short.t4_both is not None
    assert board.short.t4_both.n == 1
    assert board.short.t4_both.raw_n == 3
    assert board.short.t4_both.mean_net == pytest.approx(0.09)


def test_v3_scoreboard_dedup_censored_first_pick_blocks_repeats_48h():
    t0 = datetime(2026, 12, 10, 6, 0, tzinfo=timezone.utc)
    rows = [
        _v3_row(
            1,
            t0,
            jev=[_v3_item("GAP-USDT-SWAP", "long", t0, censored=True)],
        ),
        _v3_row(
            2,
            t0 + timedelta(hours=1),
            jev=[
                _v3_item(
                    "GAP-USDT-SWAP",
                    "long",
                    t0 + timedelta(hours=1),
                    exit_t=t0 + timedelta(hours=49),
                    net=0.15,
                )
            ],
        ),
        _v3_row(
            3,
            t0 + timedelta(hours=47),
            jev=[
                _v3_item(
                    "GAP-USDT-SWAP",
                    "long",
                    t0 + timedelta(hours=47),
                    exit_t=t0 + timedelta(hours=95),
                    net=0.25,
                )
            ],
        ),
        _v3_row(
            4,
            t0 + timedelta(hours=48),
            jev=[
                _v3_item(
                    "GAP-USDT-SWAP",
                    "long",
                    t0 + timedelta(hours=48),
                    exit_t=t0 + timedelta(hours=96),
                    net=0.07,
                )
            ],
        ),
    ]
    board = chooser.summarize_v3_scoreboard_rows(rows)
    assert board.long.jev.censored == 1
    assert board.long.jev.n == 1
    assert board.long.jev.raw_n == 4
    assert board.long.jev.days == 1
    assert board.long.jev.mean_net == pytest.approx(0.07)


def test_v3_scoreboard_dedup_skipped_does_not_block_or_inflate_raw_n():
    t0 = datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc)
    skip_item = _v3_item(
        "HIGH-USDT-SWAP",
        "short",
        t0,
        exit_t=None,
        net=None,
        source="both",
        exit_reason="skipped_entry_ge_high",
    )
    ok_item = _v3_item(
        "HIGH-USDT-SWAP",
        "short",
        t0 + timedelta(minutes=15),
        exit_t=t0 + timedelta(hours=10),
        net=0.06,
        source="both",
    )
    repeat_item = _v3_item(
        "HIGH-USDT-SWAP",
        "short",
        t0 + timedelta(minutes=30),
        exit_t=t0 + timedelta(hours=12),
        net=-0.04,
        source="both",
    )
    rows = [
        _v3_row(1, t0, rule_top2=[skip_item]),
        _v3_row(2, t0 + timedelta(minutes=15), rule_top2=[ok_item]),
        _v3_row(3, t0 + timedelta(minutes=30), rule_top2=[repeat_item]),
    ]
    board = chooser.summarize_v3_scoreboard_rows(rows)
    assert board.short.rule_top2.skipped == 1
    assert board.short.rule_top2.n == 1
    assert board.short.rule_top2.raw_n == 2
    assert board.short.rule_top2.days == 1
    assert board.short.rule_top2.mean_net == pytest.approx(0.06)
    assert board.short.t4_both is not None
    assert board.short.t4_both.skipped == 1
    assert board.short.t4_both.n == 1
    assert board.short.t4_both.raw_n == 2
    assert board.short.t4_both.n <= board.short.t4_both.raw_n


def test_v3_scoreboard_sample_insufficient_requires_n30_and_10_days():
    base = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    # 30 unique virtual trades across only 9 UTC days -> still insufficient!
    rows_9d = [
        _v3_row(
            i + 1,
            base + timedelta(days=i % 9, minutes=i),
            jev=[
                _v3_item(
                    f"C{i}-USDT-SWAP",
                    "long",
                    base + timedelta(days=i % 9, minutes=i),
                    exit_t=base + timedelta(days=i % 9, hours=4),
                    net=0.03,
                )
            ],
        )
        for i in range(30)
    ]
    board_9d = chooser.summarize_v3_scoreboard_rows(rows_9d)
    assert board_9d.min_n == 30
    assert board_9d.min_days == 10
    assert board_9d.long.jev.n == 30
    assert board_9d.long.jev.days == 9
    assert board_9d.long.jev.sample_insufficient is True
    assert board_9d.long.jev.badge == "样本不足"

    # 29 unique trades across 10 UTC days -> still insufficient!
    rows_29 = [
        _v3_row(
            i + 1,
            base + timedelta(days=i % 10, minutes=i),
            jev=[
                _v3_item(
                    f"D{i}-USDT-SWAP",
                    "long",
                    base + timedelta(days=i % 10, minutes=i),
                    exit_t=base + timedelta(days=i % 10, hours=4),
                    net=0.03,
                )
            ],
        )
        for i in range(29)
    ]
    board_29 = chooser.summarize_v3_scoreboard_rows(rows_29)
    assert board_29.long.jev.n == 29
    assert board_29.long.jev.days == 10
    assert board_29.long.jev.sample_insufficient is True
    assert board_29.long.jev.badge == "样本不足"

    # 30 unique trades across 10 UTC days -> gate clears!
    extra = _v3_row(
        30,
        base + timedelta(days=9, minutes=45),
        jev=[
            _v3_item(
                "D29-USDT-SWAP",
                "long",
                base + timedelta(days=9, minutes=45),
                exit_t=base + timedelta(days=9, hours=4),
                net=0.03,
            )
        ],
    )
    board_ok = chooser.summarize_v3_scoreboard_rows([*rows_29, extra])
    assert board_ok.long.jev.n == 30
    assert board_ok.long.jev.days == 10
    assert board_ok.long.jev.sample_insufficient is False
    assert board_ok.long.jev.badge is None
