"""Tests for OKX live auto-trading executor, locks, runtime wiring, API, and SQL."""

import json
import os
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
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
from backend.config.key_store import KeyStore
from backend.exchange.key_store import ExchangeKeyStore, SavedExchangeKeys
from backend.exchange.okx_adapter import OkxAdapter, create_okx_client
from backend.exchange.okx_client import WRITE_ENDPOINTS, OkxError, OkxUnavailable
from backend.exchange.okx_keys import OkxKeys
from backend.exchange.registry import EXCHANGES
from backend.features import runtime as rt
from backend.opportunities import chooser, slots
from backend.opportunities.top_warning_live import LOCK as TOP_WARNING_LOCK
from backend.trading import executor, manual, sizing

T0 = datetime(2026, 12, 18, 10, 0, tzinfo=UTC)
SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
KEYS = {
    "api_key": "live-key-1234",
    "secret_key": "live-secret-5678",
    "passphrase": "live-pass-9012",
}


def _save_live_key(
    tmp_path: Path, *, uid="999001", perm="read_only,trade", ip="203.0.113.9"
) -> SavedExchangeKeys:
    store = ExchangeKeyStore(KeyStore(tmp_path))
    record = SavedExchangeKeys(
        keys=KEYS,
        perm=perm,
        ip=ip,
        label="live-auto-test",
        uid=uid,
        saved_at=T0,
    )
    store.save("okx", "live", record)
    return record


def _settings_obj(tmp_path: Path, *, jev_cfg=None):
    return SimpleNamespace(
        ai_store=lambda: KeyStore(tmp_path),
        okx_rest_url="https://okx.invalid",
        jev_config=lambda: jev_cfg,
        legacy_library_enabled=False,
    )


def _live_settings_row(**overrides) -> dict:
    base = {
        "exchange": "okx",
        "env": "live",
        "enabled": False,
        "jev_enabled": True,
        "pct": Decimal("0.05"),
        "max_positions": 5,
        "jev_max_positions": 5,
        "daily_loss_pct": Decimal("0.03"),
        "cooldown_hours": 24,
        "order_source": "rule_top2",
        "allow_long": True,
        "allow_short": False,
        "max_notional_usdt": Decimal("100"),
        "auto_leverage": 1,
        "consecutive_errors": 0,
        "armed_at": T0,
        "disarmed_at": None,
        "disarm_reason": None,
        "last_run": None,
    }
    base.update(overrides)
    return base


def test_live_lock_constant_and_okx_adapter_write_allowlist(tmp_path: Path):
    assert executor.LIVE_LOCK == 420229
    assert executor.LIVE_LOCK != TOP_WARNING_LOCK
    assert not hasattr(executor, "ENV_LOCKS")
    assert not hasattr(executor, "DemoTrader")

    settings = _settings_obj(tmp_path)
    ro = create_okx_client(settings, KEYS, "live")
    assert isinstance(ro, OkxAdapter)
    assert ro._write_endpoints == frozenset()

    rw = executor.create_live_executor_client(settings, KEYS)
    assert isinstance(rw, OkxAdapter)
    assert rw._write_endpoints == WRITE_ENDPOINTS
    assert "/api/v5/trade/amend-order" not in rw._write_endpoints
    assert "/api/v5/trade/cancel-order" not in rw._write_endpoints


def test_contract_size_notional_cap_and_min_size():
    # notional 100 at price 10, ctVal 1, lot 1, minSz 1 -> 10
    got = sizing.contract_size_notional(
        Decimal("100"), Decimal("10"), Decimal("1"), Decimal("1"), Decimal("1")
    )
    assert got == Decimal("10")
    # notional 100 at price 150, ctVal 1, lot 1, minSz 1 -> None (too small)
    too_small = sizing.contract_size_notional(
        Decimal("100"), Decimal("150"), Decimal("1"), Decimal("1"), Decimal("1")
    )
    assert too_small is None
    # floors to lot
    floored = sizing.contract_size_notional(
        Decimal("100"), Decimal("3"), Decimal("1"), Decimal("5"), Decimal("5")
    )
    assert floored == Decimal("30")


async def test_live_disarmed_no_okx_calls_and_disarmed_active_reconciles(
    tmp_path: Path, monkeypatch
):
    locks_used: list[int] = []

    class FakeDB:
        def __init__(self, *, active_rows=None, unchecked_rows=None):
            self.active_rows = active_rows or []
            self.unchecked_rows = unchecked_rows or []

        async def fetchval(self, sql, *args, **kwargs):
            if "pg_try_advisory_lock" in sql or "pg_advisory_lock" in sql:
                locks_used.append(int(args[0]))
                return True
            if "pg_advisory_unlock" in sql:
                return True
            return None

        async def fetchrow(self, sql, *args, timeout=None):
            if "FROM trade_bot_settings" in sql:
                return _live_settings_row(jev_enabled=False)
            return None

        async def fetch(self, sql, *args):
            if "trigger_checked_at IS NULL" in sql:
                return self.unchecked_rows
            if "FROM trade_bot_trades" in sql:
                return self.active_rows
            return []

        async def execute(self, sql, *args):
            return None

    class FakePool:
        def __init__(self, db):
            self.db = db

        @asynccontextmanager
        async def acquire(self):
            yield self.db

    def fail_client(*args, **kwargs):
        raise AssertionError("No OKX client/calls allowed when idle disarmed")

    monkeypatch.setattr(executor, "create_live_executor_client", fail_client)
    trader = executor.AutoTrader(_settings_obj(tmp_path))

    # 1) No key, no trades -> 0 OKX calls, uses LIVE_LOCK (420229)
    await trader.tick_jev(FakePool(FakeDB()))
    assert locks_used == [420229]

    # 2) Key saved, disarmed, no active trades, no unchecked -> STILL 0 OKX calls!
    _save_live_key(tmp_path)
    await trader.tick_jev(FakePool(FakeDB()))
    assert locks_used == [420229, 420229]

    # 3) Disarmed WITH an active live trade -> reconcile runs, no new opens
    reconcile_calls: list[int] = []
    open_calls: list[str] = []

    class FakeLiveClient:
        async def positions(self):
            return []

    monkeypatch.setattr(
        executor, "create_live_executor_client", lambda s, k: FakeLiveClient()
    )

    async def fake_reconcile(db, client, active, positions, now, **kw):
        reconcile_calls.append(len(active))

    async def fake_open(*args, **kwargs):
        open_calls.append("called")

    trader.reconcile = fake_reconcile
    trader.open_jev_candidates = fake_open
    active_trade = {
        "id": 7,
        "symbol": "SOL-USDT-SWAP",
        "side": "short",
        "status": "open",
        "account_uid": "999001",
        "opened_at": T0 - timedelta(hours=1),
    }
    await trader.tick_jev(FakePool(FakeDB(active_rows=[active_trade])))
    assert reconcile_calls == [1]
    assert open_calls == []


async def test_live_armed_side_filter_equal_split_min_size_and_always_set_leverage(
    tmp_path: Path, monkeypatch
):
    saved = _save_live_key(tmp_path)
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = {
        "AAA-USDT-SWAP": {
            "instId": "AAA-USDT-SWAP",
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
        },
        "BIG-USDT-SWAP": {
            "instId": "BIG-USDT-SWAP",
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
        },
    }
    trader.catalog_until = 9e18

    updates: list[dict] = []
    inserted: list[tuple] = []
    lev_calls: list[tuple] = []
    orders: list[tuple] = []

    async def fake_update(db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)

    class FakeClient:
        async def balance(self):
            # 1000 / 5 = 200 USDT margin per slot (no 100 USDT cap)
            return {"total_eq": 1000.0, "avail_usdt": 1000.0, "upl": 0.0}

        async def account_config(self):
            return {
                "uid": "999001",
                "perm": "read_only,trade",
                "ip": "203.0.113.9",
                "pos_mode": "long_short_mode",
            }

        async def ticker(self, sym):
            return {"last": "250" if sym == "BIG-USDT-SWAP" else "10"}

        async def positions(self):
            return []

        async def set_leverage(self, sym, pos_side=None, lever=1):
            lev_calls.append((sym, pos_side, lever))
            return {}

        async def place_order(self, *args):
            orders.append(args)
            return {"ordId": "live1"}

        async def order(self, sym, cl_ord_id):
            return None

    class FakeDB:
        async def fetchrow(self, sql, *args, timeout=None):
            if "FROM jev_decisions" in sql:
                return {
                    "id": 50,
                    "decided_at": T0,
                    "status": "ok",
                    "picks": "[]",
                    "rule_top2_picks": json.dumps(
                        [
                            {
                                "symbol": "SH-USDT-SWAP",
                                "direction": "short",
                                "ref_high": 1.2,
                            },
                            {"symbol": "AAA-USDT-SWAP", "direction": "long"},
                            {"symbol": "BIG-USDT-SWAP", "direction": "long"},
                        ]
                    ),
                    "slots_json": "[]",
                }
            return None

        async def fetch(self, sql, *args):
            return []

        async def fetchval(self, sql, *args):
            if "coalesce(sum(pnl_usdt)" in sql:
                return Decimal("0")
            if "INSERT INTO trade_bot_trades" in sql:
                inserted.append(args)
                return len(inserted) + 100
            return None

        async def execute(self, sql, *args):
            return None

    settings = _live_settings_row(
        allow_long=True, allow_short=False, max_notional_usdt=Decimal("100")
    )
    await trader.open_jev_candidates(
        FakeDB(),
        FakeClient(),
        settings,
        50,
        [],
        T0,
        account_uid="999001",
        saved=saved,
    )
    reasons = {row[1]: row[5] for row in inserted}
    assert reasons["SH-USDT-SWAP"] == "side_disabled"
    assert reasons["AAA-USDT-SWAP"] is None
    assert reasons["BIG-USDT-SWAP"] is None
    # AAA: equal split 1000 / 5 = 200 / price 10 = 20 contracts (no 100 USDT cap)
    assert len(orders) == 1
    assert orders[0][0] == "AAA-USDT-SWAP"
    assert orders[0][3] == Decimal("20")
    assert orders[0][5] is None
    assert orders[0][6] == Decimal("9.00")
    # set_leverage is always called on live (no in-memory leverage cache)
    assert lev_calls == [("AAA-USDT-SWAP", "long", 1)]
    # BIG at price 250 with 200u margin -> 0 contracts -> skipped min_size
    assert any(u.get("skip_reason") == "min_size" for u in updates)


@pytest.mark.parametrize(
    "bad_cfg",
    [
        {"uid": "888888", "perm": "read_only,trade", "ip": "203.0.113.9"},
        {"uid": "999001", "perm": "read_only,trade,withdraw", "ip": "203.0.113.9"},
        {"uid": "999001", "perm": "read_only", "ip": "203.0.113.9"},
        {"uid": "999001", "perm": "read_only,trade", "ip": ""},
    ],
)
async def test_live_key_check_failure_disarms_and_opens_nothing(
    tmp_path: Path, bad_cfg
):
    saved = _save_live_key(tmp_path)
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    disarmed: list[str] = []
    orders: list[tuple] = []

    class FakeClient:
        async def balance(self):
            return {"total_eq": 1000.0, "avail_usdt": 1000.0, "upl": 0.0}

        async def account_config(self):
            return {**bad_cfg, "pos_mode": "long_short_mode"}

        async def place_order(self, *args):
            orders.append(args)

    class FakeDB:
        async def fetchrow(self, sql, *args, timeout=None):
            if "FROM jev_decisions" in sql:
                return {
                    "id": 51,
                    "decided_at": T0,
                    "status": "ok",
                    "picks": "[]",
                    "rule_top2_picks": json.dumps(
                        [{"symbol": "AAA-USDT-SWAP", "direction": "long"}]
                    ),
                    "slots_json": "[]",
                }
            return None

        async def fetch(self, sql, *args):
            return []

        async def fetchval(self, sql, *args):
            return Decimal("0")

        async def execute(self, sql, *args):
            if "disarm_reason = $1" in sql:
                disarmed.append(args[0])

    await trader.open_jev_candidates(
        FakeDB(),
        FakeClient(),
        _live_settings_row(allow_long=True),
        51,
        [],
        T0,
        account_uid="999001",
        saved=saved,
    )
    assert disarmed == ["key_invalid"]
    assert orders == []


async def test_live_daily_stop_counts_auto_unrealized_and_fails_closed(tmp_path: Path):
    saved = _save_live_key(tmp_path)
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    disarmed: list[str] = []
    active_auto = [
        {"id": 1, "symbol": "AUTO-USDT-SWAP", "side": "long", "status": "open"}
    ]
    # Manual position has +500 profit, AUTO has -20 loss; realized is -15 -> -35 <= -30
    positions = [
        {
            "inst_id": "AUTO-USDT-SWAP",
            "side": "long",
            "margin_mode": "isolated",
            "size": 10.0,
            "upl": -20.0,
        },
        {
            "inst_id": "MANUAL-USDT-SWAP",
            "side": "long",
            "margin_mode": "isolated",
            "size": 10.0,
            "upl": 500.0,
        },
    ]

    class FakeClient:
        def __init__(self, total_eq=1000.0):
            self.total_eq = total_eq

        async def balance(self):
            return {"total_eq": self.total_eq, "avail_usdt": 500.0, "upl": 480.0}

        async def account_config(self):
            raise AssertionError("Should disarm before key check / orders")

    class FakeDB:
        async def fetchrow(self, sql, *args, timeout=None):
            return None

        async def fetch(self, sql, *args):
            return active_auto

        async def fetchval(self, sql, *args):
            return Decimal("-15")

        async def execute(self, sql, *args):
            if "disarm_reason = $1" in sql:
                disarmed.append(args[0])

    await trader.open_jev_candidates(
        FakeDB(),
        FakeClient(total_eq=1000.0),
        _live_settings_row(),
        None,
        positions,
        T0,
        account_uid="999001",
        saved=saved,
    )
    assert disarmed == ["daily_stop"]

    # Fail closed if total_eq <= 0
    with pytest.raises(OkxUnavailable):
        await trader.open_jev_candidates(
            FakeDB(),
            FakeClient(total_eq=0.0),
            _live_settings_row(),
            None,
            positions,
            T0,
            account_uid="999001",
            saved=saved,
        )

    # Fail closed if matched live auto position has upl is None
    bad_positions = [{**positions[0], "upl": None}]
    with pytest.raises(OkxUnavailable):
        await trader.open_jev_candidates(
            FakeDB(),
            FakeClient(total_eq=1000.0),
            _live_settings_row(),
            None,
            bad_positions,
            T0,
            account_uid="999001",
            saved=saved,
        )


async def test_live_consecutive_errors_disarm_breaks_loop_and_success_resets(
    tmp_path: Path, monkeypatch
):
    saved = _save_live_key(tmp_path)
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = {
        sym: {
            "instId": sym,
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
        }
        for sym in ("P1-USDT-SWAP", "P2-USDT-SWAP")
    }
    trader.catalog_until = 9e18

    monkeypatch.setattr(executor, "_update", AsyncMock())
    state = {"errors": 2, "disarmed": []}
    submitted_syms: list[str] = []

    class FakeDB:
        async def fetchrow(self, sql, *args, timeout=None):
            if "FROM jev_decisions" in sql:
                return {
                    "id": 60,
                    "decided_at": T0,
                    "status": "ok",
                    "picks": "[]",
                    "rule_top2_picks": json.dumps(
                        [
                            {"symbol": "P1-USDT-SWAP", "direction": "long"},
                            {"symbol": "P2-USDT-SWAP", "direction": "long"},
                        ]
                    ),
                    "slots_json": "[]",
                }
            return None

        async def fetch(self, sql, *args):
            return []

        async def fetchval(self, sql, *args):
            if "consecutive_errors + 1" in sql:
                state["errors"] += 1
                return state["errors"]
            if "coalesce(sum(pnl_usdt)" in sql:
                return Decimal("0")
            if "INSERT INTO trade_bot_trades" in sql:
                return 200 + len(submitted_syms)
            return None

        async def execute(self, sql, *args):
            if "disarm_reason = $1" in sql:
                state["disarmed"].append(args[0])
            if "consecutive_errors = 0" in sql:
                state["errors"] = 0

    class FailingClient:
        async def balance(self):
            return {"total_eq": 1000.0, "avail_usdt": 1000.0, "upl": 0.0}

        async def account_config(self):
            return {
                "uid": "999001",
                "perm": "read_only,trade",
                "ip": "203.0.113.9",
                "pos_mode": "long_short_mode",
            }

        async def ticker(self, sym):
            return {"last": "10"}

        async def positions(self):
            return []

        async def set_leverage(self, sym, pos_side=None, lever=1):
            return {}

        async def place_order(self, sym, *args):
            submitted_syms.append(sym)
            raise OkxError("51000", "Parameter error")

    # P1 hits 3rd consecutive error -> disarms & breaks BEFORE submitting P2!
    await trader.open_jev_candidates(
        FakeDB(),
        FailingClient(),
        _live_settings_row(allow_long=True),
        60,
        [],
        T0,
        account_uid="999001",
        saved=saved,
    )
    assert submitted_syms == ["P1-USDT-SWAP"]
    assert state["errors"] == 3
    assert state["disarmed"] == ["exchange_errors"]

    # Successful live place_order resets consecutive_errors to 0
    class GoodClient(FailingClient):
        async def place_order(self, sym, *args):
            return {"ordId": "ok1"}

        async def order(self, sym, cl_ord_id):
            return None

    state["errors"] = 2
    ok = await trader._submit(
        FakeDB(),
        GoodClient(),
        _live_settings_row(allow_long=True),
        201,
        "P1-USDT-SWAP",
        "long",
        "spr_live_ok",
        T0,
    )
    assert ok is True
    assert state["errors"] == 0

    # Reconcile close_position OkxError also increments consecutive_errors & disarms
    state["errors"] = 2
    state["disarmed"].clear()

    class CloseFailClient:
        async def positions_history(self, sym):
            return []

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def close_position(self, sym, side):
            raise OkxError("51000", "close failed")

    active_expired = [
        {
            "id": 9,
            "symbol": "P1-USDT-SWAP",
            "side": "long",
            "opened_at": T0 - timedelta(hours=50),
            "missing_since": None,
            "close_confirmed_at": None,
            "close_requested_at": None,
            "source": "rule_top2",
        }
    ]
    pos = [
        {
            "inst_id": "P1-USDT-SWAP",
            "side": "long",
            "margin_mode": "isolated",
            "size": 1.0,
        }
    ]
    with pytest.raises(OkxError):
        await trader.reconcile(FakeDB(), CloseFailClient(), active_expired, pos, T0)
    assert state["errors"] == 3
    assert state["disarmed"] == ["exchange_errors"]


async def test_manual_bot_lock_uses_live_lock_for_live_place_and_amend():
    events: list[tuple[str, int]] = []

    class FakeDB:
        async def execute(self, sql, *args, **kwargs):
            if "pg_advisory_lock" in sql:
                events.append(("lock", int(args[0])))
            elif "pg_advisory_unlock" in sql:
                events.append(("unlock", int(args[0])))

    db = FakeDB()
    async with manual._bot_lock(db, "live", "place"):
        pass
    async with manual._bot_lock(db, "live", "amend"):
        pass
    async with manual._bot_lock(db, "live", "cancel"):
        pass

    assert events == [
        ("lock", 420229),
        ("unlock", 420229),
        ("lock", 420229),
        ("unlock", 420229),
    ]


async def test_runtime_live_exit_obs_chooser_cadence_and_isolated_live_tick(
    monkeypatch,
):
    evaluated_syms: list[list[str]] = []
    chooser_open_counts: list[int] = []
    tick_calls: list[dict] = []

    class FakeDB:
        async def fetch(self, sql, *args):
            if "FROM trade_bot_trades" in sql:
                assert "env = 'live'" in sql
                return [
                    {"symbol": "LIVEL-USDT-SWAP", "side": "long"},
                ]
            return []

        async def fetchrow(self, sql, *args, timeout=None):
            if "FROM trade_bot_settings" in sql:
                return {"jev_enabled": True}
            return {"decided_at": T0 - timedelta(minutes=20)}

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    class FakeChooser:
        async def choose(
            self, slot_list, *, open_positions_count, now, max_positions=5
        ):
            chooser_open_counts.append(open_positions_count)
            return chooser.ChooserResult(
                chooser_kind="null",
                status="no_key",
                model_id=None,
                picks=[],
                request_json={},
                input_hash="h",
            )

    async def fake_tick_jev(pool, *, decision_id=None):
        tick_calls.append({"decision_id": decision_id})
        raise RuntimeError("boom live")

    async def _noop(val):
        return val

    async def fake_eval(db, syms, now):
        evaluated_syms.append(sorted(syms))
        return {}

    slot_item = slots.ActiveSlot(
        event_id=1,
        slot_index=1,
        symbol="NEW-USDT-SWAP",
        direction="long",
        entered_at=T0,
        enter_reason="s1_slow",
        rule_tier=1,
        rule_sources=["s1_slow"],
        rule_tags=[slots.S1_RULE_TAG],
        strength=1.5,
        price_at_enter=1.0,
        current_price=1.02,
        source="feature",
    )

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = FakePool()
    runtime.redis = None
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {}
    runtime._jev_breaker = chooser.CircuitBreaker()
    runtime.trader = SimpleNamespace(tick_jev=fake_tick_jev)

    async def fake_job(name, fn, *, with_connection=False):
        await fn(FakeDB())

    runtime._job = fake_job
    monkeypatch.setattr(
        rt,
        "run_slots_db_tick",
        lambda db, now, state=None: _noop(
            {
                "slots": [slot_item],
                "updated_at": now,
                "sample_n": 10,
                "short_sample_n": 0,
                "membership_changed": False,
            }
        ),
    )
    monkeypatch.setattr(rt, "evaluate_live_exit_signals", fake_eval)
    monkeypatch.setattr(rt, "record_live_exit_observations", lambda db, s: _noop(0))
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))
    monkeypatch.setattr(rt, "make_chooser", lambda cfg, breaker=None: FakeChooser())
    pick = chooser.ChosenPick(
        symbol="NEW-USDT-SWAP", direction="long", key="NEW-USDT-SWAP:long"
    )
    monkeypatch.setattr(
        rt, "record_jev_decision", lambda db, **kw: _noop((77, [], [pick]))
    )

    await runtime.pick_slots_tick()
    # Live open long was included in exit observations
    assert evaluated_syms == [["LIVEL-USDT-SWAP"]]
    # chooser_open_count == open_live_count == 1
    assert chooser_open_counts == [1]
    # Live tick ran and its error was isolated
    assert tick_calls == [{"decision_id": 77}]


def test_live_auto_api_routes_arm_guards_stop_and_key_change_disarm(
    tmp_path: Path, monkeypatch
):
    _save_live_key(tmp_path)
    state = {
        "row": _live_settings_row(
            jev_enabled=False, allow_long=False, allow_short=False
        ),
        "locks": [],
        "today_pnl": Decimal("0"),
        "fail_positions": False,
        "disarmed_key_change": 0,
    }

    class FakeTx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    class FakeDB:
        def transaction(self):
            return FakeTx()

        async def fetchval(self, sql, *args):
            if "pg_advisory_xact_lock" in sql:
                state["locks"].append(int(args[0]))
                return None
            if "coalesce(sum(pnl_usdt)" in sql:
                return state["today_pnl"]
            return None

        async def fetchrow(self, sql, *args, timeout=None):
            if "INSERT INTO trade_bot_settings" in sql:
                (
                    enabled,
                    allow_l,
                    allow_s,
                    src,
                    auto_lev,
                    long_lev,
                    short_lev,
                    pct,
                    max_pos,
                    daily_loss,
                    cooldown_h,
                ) = args
                prev = state["row"]["jev_enabled"]
                state["row"].update(
                    jev_enabled=enabled,
                    allow_long=allow_l,
                    allow_short=allow_s,
                    order_source=src,
                    auto_leverage=auto_lev,
                    long_leverage=long_lev,
                    short_leverage=short_lev,
                    pct=pct,
                    max_positions=max_pos,
                    jev_max_positions=max_pos,
                    daily_loss_pct=daily_loss,
                    cooldown_hours=cooldown_h,
                )
                if enabled and not prev:
                    state["row"]["armed_at"] = T0
                    state["row"]["disarm_reason"] = None
                    state["row"]["consecutive_errors"] = 0
                elif not enabled and prev:
                    state["row"]["disarmed_at"] = T0
                    state["row"]["disarm_reason"] = "user_stop"
                return {
                    "armed": state["row"]["jev_enabled"],
                    "allow_long": state["row"]["allow_long"],
                    "allow_short": state["row"]["allow_short"],
                    "order_source": state["row"]["order_source"],
                    "auto_leverage": state["row"]["auto_leverage"],
                    "long_leverage": state["row"]["long_leverage"],
                    "short_leverage": state["row"]["short_leverage"],
                    "pct": state["row"]["pct"],
                    "max_notional_usdt": state["row"]["max_notional_usdt"],
                    "max_positions": state["row"]["jev_max_positions"],
                    "jev_max_positions": state["row"]["jev_max_positions"],
                    "daily_loss_pct": state["row"]["daily_loss_pct"],
                    "cooldown_hours": state["row"]["cooldown_hours"],
                    "consecutive_errors": state["row"]["consecutive_errors"],
                    "disarm_reason": state["row"]["disarm_reason"],
                    "armed_at": state["row"]["armed_at"],
                    "disarmed_at": state["row"]["disarmed_at"],
                }
            if "FROM trade_bot_settings" in sql:
                return dict(state["row"])
            return None

        async def fetch(self, sql, *args):
            return []

        async def execute(self, sql, *args):
            if "disarm_reason = 'user_stop'" in sql:
                state["row"]["jev_enabled"] = False
                state["row"]["disarm_reason"] = "user_stop"
            elif "disarm_reason = 'key_changed'" in sql:
                state["row"]["jev_enabled"] = False
                state["row"]["disarm_reason"] = "key_changed"
                state["disarmed_key_change"] += 1

    fake_db = FakeDB()

    @asynccontextmanager
    async def acquire(*, timeout=None):
        yield fake_db

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "uid": "999001",
                            "acctLv": "2",
                            "posMode": "long_short_mode",
                            "perm": "read_only,trade",
                            "ip": "203.0.113.9",
                            "label": "live-auto-test",
                        }
                    ],
                },
            )
        if request.url.path == "/api/v5/account/balance":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "totalEq": "1000",
                            "upl": "0",
                            "details": [{"ccy": "USDT", "availBal": "1000"}],
                        }
                    ],
                },
            )
        if request.url.path == "/api/v5/account/positions":
            if state["fail_positions"]:
                return httpx.Response(500, json={"code": "50000", "msg": "err"})
            return httpx.Response(200, json={"code": "0", "data": []})
        return httpx.Response(200, json={"code": "0", "data": []})

    def factory(settings, keys, env):
        return OkxAdapter(
            settings.okx_rest_url,
            OkxKeys(**keys),
            env,
            transport=httpx.MockTransport(respond),
        )

    monkeypatch.setitem(EXCHANGES, "okx", replace(EXCHANGES["okx"], factory=factory))
    app = FastAPI()
    app.state.settings = _settings_obj(tmp_path)
    app.state.database = SimpleNamespace(pool=SimpleNamespace(acquire=acquire))
    app.include_router(exchange_route.router, prefix="/api")
    app.dependency_overrides[current_user] = lambda: SimpleNamespace(username="op")
    app.dependency_overrides[get_db] = lambda: fake_db
    client = TestClient(app)

    # Demo bot routes are removed (404)
    assert client.get("/api/exchanges/okx/bot/jev?env=live").status_code == 404
    assert client.get("/api/exchanges/okx/bot/jev?env=demo").status_code == 404
    assert client.get("/api/exchanges/okx/bot?env=live").status_code == 404
    assert client.get("/api/exchanges/okx/bot?env=demo").status_code == 404

    # GET live-auto returns default OFF with Cache-Control: no-store
    r_get = client.get("/api/exchanges/okx/bot/live-auto")
    assert r_get.status_code == 200
    assert r_get.headers["cache-control"] == "no-store"
    body = r_get.json()
    assert body["armed"] is False
    assert body["key_configured"] is True
    assert body["jev_key_configured"] is False
    assert body["max_notional_usdt"] == 100.0
    assert body["auto_leverage"] == 1
    assert body["max_positions"] == 5
    assert body["max_leverage"] == 20
    assert body["safe_leverage"] == {"long": 7, "short": 4}
    assert body["sizing_mode"] == "equal_split"

    # Invalid auto_leverage values -> 422 (strict int 1..20)
    for bad_lev in (0, 21, -1, 1.5, "2", True, False, None):
        r_bad_lev = client.put(
            "/api/exchanges/okx/bot/live-auto",
            json={
                "enabled": False,
                "allow_long": True,
                "allow_short": False,
                "order_source": "rule_top2",
                "auto_leverage": bad_lev,
            },
        )
        assert r_bad_lev.status_code == 422

    # Saving boundary leverages (1, 20, 2) while disarmed succeeds without confirm
    for ok_lev in (1, 20, 2):
        r_save_lev = client.put(
            "/api/exchanges/okx/bot/live-auto",
            json={
                "enabled": False,
                "allow_long": False,
                "allow_short": False,
                "order_source": "rule_top2",
                "auto_leverage": ok_lev,
            },
        )
        assert r_save_lev.status_code == 200
        assert r_save_lev.json()["auto_leverage"] == ok_lev
    assert client.get("/api/exchanges/okx/bot/live-auto").json()["auto_leverage"] == 2

    # Invalid pct values on live-auto -> 422 (bounds [0.01, 0.25], max 2 pct decimals)
    for bad_pct in (0, 0.005, 0.26, -0.05, 0.01234, True, "bad"):
        r_bad_pct = client.put(
            "/api/exchanges/okx/bot/live-auto",
            json={
                "enabled": False,
                "allow_long": False,
                "allow_short": False,
                "order_source": "rule_top2",
                "pct": bad_pct,
            },
        )
        assert r_bad_pct.status_code == 422

    # Valid boundary pct values (0.01, 0.075, 0.25) save cleanly while disarmed
    for ok_pct in (0.01, 0.25, 0.075):
        r_ok_pct = client.put(
            "/api/exchanges/okx/bot/live-auto",
            json={
                "enabled": False,
                "allow_long": False,
                "allow_short": False,
                "order_source": "rule_top2",
                "auto_leverage": 2,
                "pct": ok_pct,
            },
        )
        assert r_ok_pct.status_code == 200
        assert r_ok_pct.json()["pct"] == pytest.approx(ok_pct)
    got_pct = client.get("/api/exchanges/okx/bot/live-auto").json()["pct"]
    assert got_pct == pytest.approx(0.075)

    # Arm with no side -> 400
    r_noside = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={
            "enabled": True,
            "allow_long": False,
            "allow_short": False,
            "order_source": "rule_top2",
            "confirm": "开启实盘自动交易",
        },
    )
    assert r_noside.status_code == 400

    # Arm without confirm phrase -> 400
    r_noconf = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={
            "enabled": True,
            "allow_long": True,
            "allow_short": False,
            "order_source": "rule_top2",
            "confirm": "wrong",
        },
    )
    assert r_noconf.status_code == 400

    # Arm when today's loss already breaches daily stop -> 400
    state["today_pnl"] = Decimal("-35")
    r_daily = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={
            "enabled": True,
            "allow_long": True,
            "allow_short": False,
            "order_source": "rule_top2",
            "confirm": "开启实盘自动交易",
        },
    )
    assert r_daily.status_code == 400
    state["today_pnl"] = Decimal("0")

    # Valid arm succeeds with auto_leverage=2 and uses LIVE_LOCK (420229)
    r_arm = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={
            "enabled": True,
            "allow_long": True,
            "allow_short": False,
            "order_source": "rule_top2",
            "auto_leverage": 2,
            "confirm": "开启实盘自动交易",
        },
    )
    assert r_arm.status_code == 200
    assert r_arm.json()["armed"] is True
    assert r_arm.json()["auto_leverage"] == 2
    assert 420229 in state["locks"]

    # While armed, changing leverage without confirm -> 400
    r_change_lev_no_conf = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={
            "enabled": True,
            "allow_long": True,
            "allow_short": False,
            "order_source": "rule_top2",
            "auto_leverage": 3,
        },
    )
    assert r_change_lev_no_conf.status_code == 400
    assert state["row"]["auto_leverage"] == 2

    # While armed, changing leverage WITH confirm -> 200 (up to 20x)
    r_change_lev_ok = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={
            "enabled": True,
            "allow_long": True,
            "allow_short": False,
            "order_source": "rule_top2",
            "auto_leverage": 20,
            "confirm": "开启实盘自动交易",
        },
    )
    assert r_change_lev_ok.status_code == 200
    assert r_change_lev_ok.json()["auto_leverage"] == 20

    # While armed, pct is ignored for live sizing so changing it needs no confirm
    r_change_pct_no_conf = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={
            "enabled": True,
            "allow_long": True,
            "allow_short": False,
            "order_source": "rule_top2",
            "auto_leverage": 20,
            "pct": 0.15,
        },
    )
    assert r_change_pct_no_conf.status_code == 200
    assert r_change_pct_no_conf.json()["pct"] == pytest.approx(0.15)

    # While armed, enabling allow_short without confirm -> 400 (Advisor #5)
    r_add_short = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={
            "enabled": True,
            "allow_long": True,
            "allow_short": True,
            "order_source": "rule_top2",
            "auto_leverage": 20,
        },
    )
    assert r_add_short.status_code == 400

    # Overwriting live key disarms live auto with 'key_changed' (Advisor #5)
    r_put_key = client.put("/api/exchanges/okx/keys/live", json=KEYS)
    assert r_put_key.status_code == 200
    assert state["disarmed_key_change"] == 1
    assert state["row"]["jev_enabled"] is False
    assert state["row"]["disarm_reason"] == "key_changed"

    # Re-arm then POST /stop disarms with user_stop
    r_rearm = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={
            "enabled": True,
            "allow_long": True,
            "allow_short": False,
            "order_source": "rule_top2",
            "confirm": "开启实盘自动交易",
        },
    )
    assert r_rearm.status_code == 200
    r_stop = client.post("/api/exchanges/okx/bot/live-auto/stop")
    assert r_stop.status_code == 200
    assert r_stop.json() == {"armed": False, "disarm_reason": "user_stop"}

    # Deleting live key calls disarm helper cleanly
    assert client.delete("/api/exchanges/okx/keys/live").status_code == 204
    assert state["disarmed_key_change"] == 2


def test_live_auto_migration_verbatim_in_init_db():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_live_auto.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_live_auto.sql").read_text().strip()
    assert migration in init_db
    drop_clause = "DROP CONSTRAINT IF EXISTS trade_bot_settings_max_notional_usdt_check"
    assert drop_clause in migration
    assert "max_notional_usdt <= 100" in migration
    assert "allow_long" in migration and "allow_short" in migration
    assert "ON CONFLICT (exchange, env) DO NOTHING" in migration
    assert "DROP COLUMN IF EXISTS max_notional_usdt" in rollback


@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Requires M2 test database"
)
async def test_live_auto_migration_roundtrip_and_check_constraint():
    conn = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    schema = "live_auto_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        await conn.execute(
            "CREATE TABLE trade_bot_settings (LIKE public.trade_bot_settings "
            "INCLUDING DEFAULTS INCLUDING IDENTITY "
            "INCLUDING CONSTRAINTS INCLUDING INDEXES)"
        )
        mig_sql = (SCRIPTS / "migrate_live_auto.sql").read_text()
        rb_sql = (SCRIPTS / "rollback_live_auto.sql").read_text()
        await conn.execute(rb_sql)
        await conn.execute(mig_sql)
        await conn.execute(mig_sql)
        row = await conn.fetchrow(
            "SELECT * FROM trade_bot_settings WHERE exchange='okx' AND env='live'"
        )
        assert row is not None
        assert row["enabled"] is False
        assert row["jev_enabled"] is False
        assert row["allow_long"] is False
        assert row["allow_short"] is False
        assert row["pct"] == Decimal("0.05")
        assert row["max_notional_usdt"] == Decimal("100")
        assert row["jev_max_positions"] == 2
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "UPDATE trade_bot_settings SET max_notional_usdt = 101 "
                "WHERE exchange='okx' AND env='live'"
            )
        await conn.execute(rb_sql)
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


@pytest.mark.parametrize(
    ("total_eq", "avail", "lever", "expected_size"),
    [
        # total_eq=10000 -> margin=2000 (uncapped)
        (10000.0, 10000.0, 1, Decimal("200")),
        (10000.0, 10000.0, 2, Decimal("400")),
        (10000.0, 10000.0, 3, Decimal("600")),
        (10000.0, 10000.0, 20, Decimal("4000")),
        # total_eq=1000 -> margin=200 (uncapped)
        (1000.0, 1000.0, 1, Decimal("20")),
        (1000.0, 1000.0, 5, Decimal("100")),
        # total_eq=120 -> margin=24
        (120.0, 120.0, 1, Decimal("2")),
        (120.0, 120.0, 5, Decimal("12")),
        # total_eq=92 -> margin=18.4, price=10 -> 1x=1 (18.4/10), 5x=9 (92/10)
        (92.0, 92.0, 1, Decimal("1")),
        (92.0, 92.0, 5, Decimal("9")),
    ],
)
async def test_live_auto_sizing_and_set_leverage_1x_to_20x(
    tmp_path: Path, monkeypatch, total_eq, avail, lever, expected_size
):
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = {
        "AAA-USDT-SWAP": {
            "instId": "AAA-USDT-SWAP",
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
            "lever": "50",
        }
    }
    trader.catalog_until = 9e18
    updates: list[dict] = []
    lev_calls: list[tuple] = []
    orders: list[tuple] = []

    async def fake_update(db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)

    class FakeClient:
        async def balance(self):
            return {"total_eq": total_eq, "avail_usdt": avail, "upl": 0.0}

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def ticker(self, sym):
            return {"last": "10"}

        async def positions(self):
            return []

        async def set_leverage(self, sym, pos_side=None, lever=1):
            lev_calls.append((sym, pos_side, lever))
            return {}

        async def place_order(self, *args):
            orders.append(args)
            return {"ordId": "live-lev"}

        async def order(self, sym, cl_ord_id):
            return None

    class FakeDB:
        async def execute(self, sql, *args):
            return None

    ok = await trader._submit(
        FakeDB(),
        FakeClient(),
        _live_settings_row(auto_leverage=lever),
        301,
        "AAA-USDT-SWAP",
        "long",
        "cl-lev",
        T0,
    )
    assert ok is True
    assert lev_calls == [("AAA-USDT-SWAP", "long", lever)]
    assert len(orders) == 1
    assert orders[0][3] == expected_size
    assert any(u.get("status") == "open" for u in updates)


async def test_live_auto_insufficient_margin_skips_before_exchange_write(
    tmp_path: Path, monkeypatch
):
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = {
        "AAA-USDT-SWAP": {
            "instId": "AAA-USDT-SWAP",
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
        }
    }
    trader.catalog_until = 9e18
    updates: list[dict] = []
    lev_calls: list[tuple] = []
    orders: list[tuple] = []

    async def fake_update(db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)

    class FakeClient:
        async def balance(self):
            return {"total_eq": 50.0, "avail_usdt": 0.0, "upl": 0.0}

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def ticker(self, sym):
            return {"last": "10"}

        async def positions(self):
            return []

        async def set_leverage(self, sym, pos_side=None, lever=1):
            lev_calls.append((sym, pos_side, lever))
            return {}

        async def place_order(self, *args):
            orders.append(args)
            return {"ordId": "never"}

    ok = await trader._submit(
        SimpleNamespace(),
        FakeClient(),
        _live_settings_row(pct=Decimal("1.0"), auto_leverage=3),
        302,
        "AAA-USDT-SWAP",
        "long",
        "cl-insuf",
        T0,
    )
    assert ok is False
    assert lev_calls == []
    assert orders == []
    assert any(u.get("skip_reason") == "insufficient_margin" for u in updates)


@pytest.mark.parametrize("bad_lever", [0, 21, -1, 1.5, "2", True, False, None])
async def test_live_auto_invalid_leverage_refused(
    tmp_path: Path, monkeypatch, bad_lever
):
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = {
        "AAA-USDT-SWAP": {
            "instId": "AAA-USDT-SWAP",
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
        }
    }
    trader.catalog_until = 9e18
    updates: list[dict] = []
    lev_calls: list[tuple] = []
    orders: list[tuple] = []

    async def fake_update(db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)

    class FakeClient:
        async def balance(self):
            return {"total_eq": 10000.0, "avail_usdt": 10000.0, "upl": 0.0}

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def ticker(self, sym):
            return {"last": "10"}

        async def positions(self):
            return []

        async def set_leverage(self, sym, pos_side=None, lever=1):
            lev_calls.append((sym, pos_side, lever))
            return {}

        async def place_order(self, *args):
            orders.append(args)
            return {"ordId": "never"}

    ok = await trader._submit(
        SimpleNamespace(),
        FakeClient(),
        _live_settings_row(auto_leverage=bad_lever),
        303,
        "AAA-USDT-SWAP",
        "long",
        "cl-badlev",
        T0,
    )
    assert ok is False
    assert lev_calls == []
    assert orders == []
    assert any(u.get("skip_reason") == "invalid_leverage" for u in updates)


async def test_okx_client_set_leverage_sends_requested_lever():
    seen: list[dict] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(json.loads(request.content.decode()))
        return httpx.Response(200, json={"code": "0", "data": [{"lever": "3"}]})

    client = OkxAdapter(
        "https://okx.invalid",
        OkxKeys(**KEYS),
        "live",
        transport=httpx.MockTransport(respond),
        allow_live_writes=True,
    )
    client._write_endpoints = WRITE_ENDPOINTS
    await client.set_leverage("BTC-USDT-SWAP", "long")
    await client.set_leverage("BTC-USDT-SWAP", "short", lever=3)
    assert seen == [
        {
            "instId": "BTC-USDT-SWAP",
            "lever": "1",
            "mgnMode": "isolated",
            "posSide": "long",
        },
        {
            "instId": "BTC-USDT-SWAP",
            "lever": "3",
            "mgnMode": "isolated",
            "posSide": "short",
        },
    ]
    for bad in (0, -2, True, "2"):
        with pytest.raises(ValueError, match="Invalid leverage"):
            await client.set_leverage("BTC-USDT-SWAP", "long", lever=bad)


def test_live_auto_leverage_migration_verbatim_in_init_db():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_live_auto_leverage.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_live_auto_leverage.sql").read_text().strip()
    assert migration in init_db
    assert "auto_leverage INTEGER NOT NULL DEFAULT 1" in migration
    assert "CHECK (auto_leverage BETWEEN 1 AND 20)" in migration
    assert "DROP COLUMN IF EXISTS auto_leverage" in rollback


@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Requires M2 test database"
)
async def test_live_auto_leverage_migration_roundtrip_and_check_constraint():
    conn = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    schema = "live_auto_lev_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        await conn.execute(
            "CREATE TABLE trade_bot_settings (LIKE public.trade_bot_settings "
            "INCLUDING DEFAULTS INCLUDING IDENTITY "
            "INCLUDING CONSTRAINTS INCLUDING INDEXES)"
        )
        await conn.execute(
            """INSERT INTO trade_bot_settings (
                   exchange, env, enabled, jev_enabled, pct, max_positions,
                   jev_max_positions, daily_loss_pct, order_source,
                   allow_long, allow_short, max_notional_usdt, consecutive_errors
               )
               VALUES (
                   'okx', 'live', FALSE, FALSE, 0.05, 2,
                   2, 0.03, 'rule_top2',
                   FALSE, FALSE, 100, 0
               )"""
        )
        mig_sql = (SCRIPTS / "migrate_live_auto_leverage.sql").read_text()
        rb_sql = (SCRIPTS / "rollback_live_auto_leverage.sql").read_text()
        await conn.execute(rb_sql)
        await conn.execute(mig_sql)
        await conn.execute(mig_sql)
        row = await conn.fetchrow(
            "SELECT auto_leverage FROM trade_bot_settings "
            "WHERE exchange='okx' AND env='live'"
        )
        assert row is not None
        assert row["auto_leverage"] == 1
        for valid in (1, 2, 3, 20):
            await conn.execute(
                "UPDATE trade_bot_settings SET auto_leverage = $1 "
                "WHERE exchange='okx' AND env='live'",
                valid,
            )
        for bad in (0, 21):
            with pytest.raises(asyncpg.CheckViolationError):
                await conn.execute(
                    "UPDATE trade_bot_settings SET auto_leverage = $1 "
                    "WHERE exchange='okx' AND env='live'",
                    bad,
                )
        await conn.execute(rb_sql)
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


@pytest.mark.parametrize(
    ("total_eq", "avail", "pct", "lever", "expected_size"),
    [
        # eq=1000, 5 slots -> margin=200 (no 100 USDT cap, max_notional_usdt ignored)
        (1000.0, 1000.0, Decimal("0.05"), 1, Decimal("200.0")),
        # eq=120, 5 slots -> margin=24
        (120.0, 120.0, Decimal("0.05"), 1, Decimal("24.0")),
        # eq=92, 5 slots -> margin=18.4 (pct ignored)
        (92.0, 92.0, Decimal("0.01"), 1, Decimal("18.4")),
        (92.0, 92.0, Decimal("0.25"), 1, Decimal("18.4")),
        # 5th slot: avail (18.0) < share (18.4) -> 18*0.97/(1+20*0.002) = 16.78846153
        # notional = 16.78846153 * 20 = 335.7692.. -> floored to lot 0.1 = 335.7
        (92.0, 18.0, Decimal("0.05"), 20, Decimal("335.7")),
    ],
)
async def test_executor_equal_split_uncapped_ignores_pct_and_handles_fifth_slot(
    tmp_path: Path, monkeypatch, total_eq, avail, pct, lever, expected_size
):
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = {
        "AAA-USDT-SWAP": {
            "instId": "AAA-USDT-SWAP",
            "state": "live",
            "ctVal": "1",
            "lotSz": "0.1",
            "minSz": "0.1",
            "tickSz": "0.01",
            "lever": "25",
        }
    }
    trader.catalog_until = 9e18
    orders: list[tuple] = []

    async def fake_update(db, trade_id, **fields):
        return None

    monkeypatch.setattr(executor, "_update", fake_update)

    class FakeClient:
        async def balance(self):
            return {"total_eq": total_eq, "avail_usdt": avail, "upl": 0.0}

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def ticker(self, sym):
            return {"last": "1"}

        async def positions(self):
            return []

        async def set_leverage(self, sym, pos_side=None, lever=1):
            return {}

        async def place_order(self, *args):
            orders.append(args)
            return {"ordId": "eq-split-ord"}

        async def order(self, sym, cl_ord_id):
            return None

    class FakeDB:
        async def execute(self, sql, *args):
            return None

    ok = await trader._submit(
        FakeDB(),
        FakeClient(),
        _live_settings_row(pct=pct, auto_leverage=lever),
        401,
        "AAA-USDT-SWAP",
        "long",
        "cl-eq-split",
        T0,
    )
    assert ok is True
    assert len(orders) == 1
    assert orders[0][3] == expected_size


async def test_executor_equal_split_fails_closed_when_total_eq_non_positive(
    tmp_path: Path, monkeypatch
):
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = {
        "AAA-USDT-SWAP": {
            "instId": "AAA-USDT-SWAP",
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
        }
    }
    trader.catalog_until = 9e18
    monkeypatch.setattr(executor, "_update", AsyncMock())

    class ZeroEqClient:
        async def balance(self):
            return {"total_eq": 0.0, "avail_usdt": 100.0, "upl": 0.0}

        async def ticker(self, sym):
            return {"last": "10"}

    with pytest.raises(OkxUnavailable):
        await trader._submit(
            SimpleNamespace(),
            ZeroEqClient(),
            _live_settings_row(auto_leverage=5),
            402,
            "AAA-USDT-SWAP",
            "long",
            "cl-zero-eq",
            T0,
        )


async def test_live_auto_per_contract_leverage_clamp_no_error_no_disarm(
    tmp_path: Path, monkeypatch
):
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = {
        "ALT10X-USDT-SWAP": {
            "instId": "ALT10X-USDT-SWAP",
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
            "lever": "10",
        },
        "BADLEV-USDT-SWAP": {
            "instId": "BADLEV-USDT-SWAP",
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
            "lever": "0",
        },
    }
    trader.catalog_until = 9e18
    updates: list[dict] = []
    lev_calls: list[tuple] = []
    orders: list[tuple] = []
    errors_recorded: list[int] = []

    async def fake_update(db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)

    class FakeClient:
        async def balance(self):
            return {"total_eq": 500.0, "avail_usdt": 500.0, "upl": 0.0}

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def ticker(self, sym):
            return {"last": "10"}

        async def positions(self):
            return []

        async def set_leverage(self, sym, pos_side=None, lever=1):
            lev_calls.append((sym, pos_side, lever))
            return {}

        async def place_order(self, *args):
            orders.append(args)
            return {"ordId": "clamped"}

        async def order(self, sym, cl_ord_id):
            return None

    class FakeDB:
        async def execute(self, sql, *args):
            return None

        async def fetchval(self, sql, *args):
            if "consecutive_errors + 1" in sql:
                errors_recorded.append(1)
                return len(errors_recorded)
            return None

    # Setting 20x on a 10x contract clamps to 10x (both set_leverage and notional)
    error_state = {"disarmed": False}
    ok = await trader._submit(
        FakeDB(),
        FakeClient(),
        _live_settings_row(auto_leverage=20),
        403,
        "ALT10X-USDT-SWAP",
        "long",
        "cl-clamp",
        T0,
        error_state=error_state,
    )
    assert ok is True
    assert error_state["disarmed"] is False
    assert errors_recorded == []
    assert lev_calls == [("ALT10X-USDT-SWAP", "long", 10)]
    # total_eq=500 -> share=100, effective_lever=10 -> notional=1000 / px 10 = 100
    assert orders[0][3] == Decimal("100")

    # Instrument with invalid max lever=0 skips cleanly before exchange write
    ok_bad = await trader._submit(
        FakeDB(),
        FakeClient(),
        _live_settings_row(auto_leverage=20),
        404,
        "BADLEV-USDT-SWAP",
        "long",
        "cl-bad-inst-lev",
        T0,
        error_state=error_state,
    )
    assert ok_bad is False
    assert errors_recorded == []
    assert any(
        u["id"] == 404 and u.get("skip_reason") == "invalid_leverage" for u in updates
    )


async def test_live_auto_five_positions_cap_opens_fifth_skips_sixth(
    tmp_path: Path, monkeypatch
):
    saved = _save_live_key(tmp_path)
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    inserted: list[tuple] = []
    submitted: list[str] = []

    async def fake_submit(db, client, settings, tid, sym, side, cid, now, **kw):
        submitted.append(sym)
        return True

    trader._submit = fake_submit

    active_four = [
        {"id": i, "symbol": f"OPEN{i}-USDT-SWAP", "side": "long", "status": "open"}
        for i in range(1, 5)
    ]

    class FakeClient:
        async def balance(self):
            return {"total_eq": 500.0, "avail_usdt": 100.0, "upl": 0.0}

        async def account_config(self):
            return {
                "uid": "999001",
                "perm": "read_only,trade",
                "ip": "203.0.113.9",
                "pos_mode": "long_short_mode",
            }

    class FakeDB:
        async def fetchrow(self, sql, *args, timeout=None):
            if "FROM jev_decisions" in sql:
                return {
                    "id": 70,
                    "decided_at": T0,
                    "status": "ok",
                    "picks": json.dumps(
                        [
                            {"symbol": "FIFTH-USDT-SWAP", "direction": "long"},
                            {"symbol": "SIXTH-USDT-SWAP", "direction": "long"},
                        ]
                    ),
                    "rule_top2_picks": "[]",
                    "slots_json": "[]",
                }
            return None

        async def fetch(self, sql, *args):
            if "FROM trade_bot_trades" in sql:
                return active_four
            return []

        async def fetchval(self, sql, *args):
            if "coalesce(sum(pnl_usdt)" in sql:
                return Decimal("0")
            if "INSERT INTO trade_bot_trades" in sql:
                inserted.append(args)
                return 500 + len(inserted)
            return None

    await trader.open_jev_candidates(
        FakeDB(),
        FakeClient(),
        _live_settings_row(order_source="jev", allow_long=True),
        70,
        [],
        T0,
        account_uid="999001",
        saved=saved,
    )
    reasons = {row[1]: row[5] for row in inserted}
    assert submitted == ["FIFTH-USDT-SWAP"]
    assert reasons["FIFTH-USDT-SWAP"] is None
    assert reasons["SIXTH-USDT-SWAP"] == "full"


def test_chooser_five_position_cadence_and_open_positions_available():
    assert chooser.JEV_MAX_PICKS == 2
    assert chooser.DEFAULT_MAX_POSITIONS == 5
    slot = slots.ActiveSlot(
        event_id=1,
        slot_index=1,
        symbol="AAA-USDT-SWAP",
        direction="long",
        entered_at=T0 - timedelta(minutes=30),
        enter_reason="s1_slow",
        rule_tier=1,
        rule_sources=["s1_slow"],
        rule_tags=[slots.S1_RULE_TAG],
        strength=1.5,
        price_at_enter=1.0,
        current_price=1.02,
        source="feature",
    )
    for open_n in (0, 2, 3, 4):
        assert (
            chooser.should_run_chooser(
                slots=[slot],
                membership_changed=False,
                last_decided_at=T0 - timedelta(minutes=15),
                open_positions_count=open_n,
                now=T0,
            )
            == "periodic"
        )
        req, _, _ = chooser.build_jev_request(
            [slot], open_positions_count=open_n, now=T0
        )
        assert req["state"]["open_positions_available"] == 5 - open_n

    assert (
        chooser.should_run_chooser(
            slots=[slot],
            membership_changed=False,
            last_decided_at=T0 - timedelta(minutes=15),
            open_positions_count=5,
            now=T0,
        )
        is None
    )
    req_full, _, _ = chooser.build_jev_request([slot], open_positions_count=5, now=T0)
    assert req_full["state"]["open_positions_available"] == 0


def test_live_auto_20x_migration_verbatim_in_init_db_and_ci_order():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_live_auto_20x.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_live_auto_20x.sql").read_text().strip()
    ci_backend = (SCRIPTS.parent / "ci" / "backend.sh").read_text()
    assert migration in init_db
    assert "CHECK (auto_leverage BETWEEN 1 AND 20)" in migration
    assert "CHECK (jev_max_positions BETWEEN 1 AND 5)" in migration
    assert "jev_max_positions = 5" in migration
    assert "LEAST(auto_leverage, 3)" in rollback
    assert "LEAST(jev_max_positions, 2)" in rollback
    assert "migrate_live_auto_20x" in ci_backend


@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Requires M2 test database"
)
async def test_live_auto_20x_migration_roundtrip_and_check_constraints():
    conn = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    schema = "live_auto_20x_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        await conn.execute(
            "CREATE TABLE trade_bot_settings (LIKE public.trade_bot_settings "
            "INCLUDING DEFAULTS INCLUDING IDENTITY "
            "INCLUDING CONSTRAINTS INCLUDING INDEXES)"
        )
        await conn.execute(
            """INSERT INTO trade_bot_settings (
                   exchange, env, enabled, jev_enabled, pct, max_positions,
                   jev_max_positions, daily_loss_pct, order_source,
                   allow_long, allow_short, max_notional_usdt, auto_leverage,
                   consecutive_errors
               )
               VALUES (
                   'okx', 'live', FALSE, FALSE, 0.05, 2,
                   2, 0.03, 'jev',
                   FALSE, FALSE, 100, 2, 0
               )"""
        )
        mig_sql = (SCRIPTS / "migrate_live_auto_20x.sql").read_text()
        rb_sql = (SCRIPTS / "rollback_live_auto_20x.sql").read_text()
        await conn.execute(rb_sql)
        await conn.execute(mig_sql)
        await conn.execute(mig_sql)
        row = await conn.fetchrow(
            "SELECT auto_leverage, jev_max_positions, max_positions "
            "FROM trade_bot_settings WHERE exchange='okx' AND env='live'"
        )
        assert row is not None
        assert row["jev_max_positions"] == 5
        assert row["max_positions"] == 5
        for valid_lev in (1, 20):
            await conn.execute(
                "UPDATE trade_bot_settings SET auto_leverage = $1 "
                "WHERE exchange='okx' AND env='live'",
                valid_lev,
            )
        for bad_lev in (0, 21):
            with pytest.raises(asyncpg.CheckViolationError):
                await conn.execute(
                    "UPDATE trade_bot_settings SET auto_leverage = $1 "
                    "WHERE exchange='okx' AND env='live'",
                    bad_lev,
                )
        for valid_pos in (1, 5):
            await conn.execute(
                "UPDATE trade_bot_settings SET jev_max_positions = $1 "
                "WHERE exchange='okx' AND env='live'",
                valid_pos,
            )
        for bad_pos in (0, 6):
            with pytest.raises(asyncpg.CheckViolationError):
                await conn.execute(
                    "UPDATE trade_bot_settings SET jev_max_positions = $1 "
                    "WHERE exchange='okx' AND env='live'",
                    bad_pos,
                )
        # Rollback clamps 20x -> 3x and 5 slots -> 2 slots cleanly
        await conn.execute(rb_sql)
        rolled = await conn.fetchrow(
            "SELECT auto_leverage, jev_max_positions FROM trade_bot_settings "
            "WHERE exchange='okx' AND env='live'"
        )
        assert rolled["auto_leverage"] == 3
        assert rolled["jev_max_positions"] == 2
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


async def test_live_invariants_cl_ord_id_byte_identity_and_minute_reconcile(
    monkeypatch,
):
    # Oracle hashes computed before removing demo code — MUST remain byte-identical
    # so open live positions (e.g. MON #44, MMT #84) always reconcile by cl_ord_id.
    oracles = [
        (44, "MON-USDT-SWAP", "long", "jev", "spj0894dc5088f3564149dca27ffe5f4"),
        (84, "MMT-USDT-SWAP", "long", "jev", "spj19e477d55806b1b1a33b1bb41e280"),
        (101, "BTC-USDT-SWAP", "short", "jev", "spjc442f7894f57d94b8d2da6ce9329a"),
        (101, "BTC-USDT-SWAP", "long", "rule_top2", "spraec570ca549c0b3b4709d3fe1b6b7"),
        (
            999,
            "EDEN-USDT-SWAP",
            "short",
            "rule_top2",
            "spr6219897b940e0161996f7346410bf",
        ),
    ]
    for dec_id, sym, side, src, expected in oracles:
        assert (
            executor.jev_client_order_id(dec_id, sym, side, env="live", source=src)
            == expected
        )
        assert executor.jev_client_order_id(dec_id, sym, side, source=src) == expected

    with pytest.raises(ValueError, match="live"):
        executor.jev_client_order_id(44, "MON-USDT-SWAP", "long", env="demo")

    assert executor.LIVE_LOCK == 420229

    # Runtime invariant: when open_live_count == 2 and minute is NOT divisible by 5
    # (and chooser does NOT fire), live reconcile MUST still run every minute!
    fixed_now = datetime(2026, 12, 19, 6, 3, 54, tzinfo=UTC)
    reconcile_calls: list[dict] = []
    seen_open_counts: list[int] = []

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed_now if tz is not None else fixed_now.replace(tzinfo=None)

    class FakeDB:
        async def fetch(self, sql, *args):
            if "FROM trade_bot_trades" in sql:
                return [
                    {"symbol": "MON-USDT-SWAP", "side": "long"},
                    {"symbol": "MMT-USDT-SWAP", "side": "long"},
                ]
            return []

        async def fetchrow(self, sql, *args, timeout=None):
            if "FROM trade_bot_settings" in sql:
                return {"jev_enabled": True}
            return {"decided_at": fixed_now - timedelta(minutes=1)}

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    async def fake_tick_jev(pool, *, decision_id=None):
        reconcile_calls.append({"decision_id": decision_id})

    async def _noop(val):
        return val

    seen_max_positions: list[int] = []

    def spy_should_run(
        *,
        slots,
        membership_changed,
        last_decided_at,
        open_positions_count,
        now,
        max_positions=5,
    ):
        seen_open_counts.append(open_positions_count)
        seen_max_positions.append(max_positions)
        return None

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = FakePool()
    runtime.redis = None
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {}
    runtime._jev_breaker = chooser.CircuitBreaker()
    runtime.trader = SimpleNamespace(
        tradable_symbols=lambda db, env: _noop(None),
        tick_jev=fake_tick_jev,
    )

    async def fake_job(name, fn, *, with_connection=False):
        await fn(FakeDB())

    runtime._job = fake_job
    monkeypatch.setattr(rt, "datetime", FixedDateTime)
    monkeypatch.setattr(
        rt,
        "run_slots_db_tick",
        lambda db, now, state=None: _noop(
            {
                "slots": [],
                "updated_at": now,
                "sample_n": 0,
                "short_sample_n": 0,
                "membership_changed": False,
            }
        ),
    )
    monkeypatch.setattr(rt, "evaluate_live_exit_signals", lambda db, s, n: _noop({}))
    monkeypatch.setattr(rt, "record_live_exit_observations", lambda db, s: _noop(0))
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))
    monkeypatch.setattr(rt, "should_run_chooser", spy_should_run)

    await runtime.pick_slots_tick()
    assert seen_open_counts == [2]
    assert seen_max_positions == [5]
    assert reconcile_calls == [{"decision_id": None}]


def _build_perf_client(
    tmp_path: Path,
    monkeypatch,
    *,
    perf_row: dict | None,
    active_trades: list[dict],
    today_pnl: Decimal,
    okx_positions: list[dict],
    okx_total_eq: str | None,
    save_key: bool = True,
):
    if save_key:
        _save_live_key(tmp_path)
    calls = {"positions": 0, "balance": 0, "perf_queries": []}

    class FakeDB:
        async def fetchrow(self, sql, *args, timeout=None):
            if "FROM trade_bot_settings" in sql:
                return _live_settings_row(jev_enabled=True, allow_long=True)
            if "AS total_realized" in sql:
                calls["perf_queries"].append(
                    {"sql": sql, "args": args, "timeout": timeout}
                )
                return perf_row
            return None

        async def fetch(self, sql, *args):
            if "status IN ('pending', 'open')" in sql:
                return active_trades
            return []

        async def fetchval(self, sql, *args):
            if "coalesce(sum(pnl_usdt), 0)" in sql:
                return today_pnl
            return None

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/account/positions":
            calls["positions"] += 1
            return httpx.Response(200, json={"code": "0", "data": okx_positions})
        if request.url.path == "/api/v5/account/balance":
            calls["balance"] += 1
            if okx_total_eq is None:
                return httpx.Response(500, json={"code": "50000", "msg": "err"})
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "totalEq": okx_total_eq,
                            "upl": "0",
                            "details": [{"ccy": "USDT", "availBal": okx_total_eq}],
                        }
                    ],
                },
            )
        return httpx.Response(200, json={"code": "0", "data": []})

    def factory(settings, keys, env):
        return OkxAdapter(
            settings.okx_rest_url,
            OkxKeys(**keys),
            env,
            transport=httpx.MockTransport(respond),
        )

    monkeypatch.setitem(EXCHANGES, "okx", replace(EXCHANGES["okx"], factory=factory))
    fake_db = FakeDB()
    app = FastAPI()
    app.state.settings = _settings_obj(tmp_path)
    app.include_router(exchange_route.router, prefix="/api")
    app.dependency_overrides[current_user] = lambda: SimpleNamespace(username="op")
    app.dependency_overrides[get_db] = lambda: fake_db
    return TestClient(app), calls


def test_live_auto_performance_aggregate_and_cache(tmp_path: Path, monkeypatch):
    since = T0 - timedelta(days=2)
    active = [
        {
            "id": 101,
            "symbol": "SOL-USDT-SWAP",
            "side": "long",
            "status": "open",
            "size": Decimal("10"),
            "ct_val": Decimal("1"),
            "ref_px": Decimal("100"),
            "entry_px": Decimal("100"),
            "sl_px": Decimal("90"),
            "opened_at": T0,
            "created_at": T0,
            "source": "jev",
        },
        {
            "id": 102,
            "symbol": "DOGE-USDT-SWAP",
            "side": "short",
            "status": "open",
            "size": Decimal("20"),
            "ct_val": Decimal("10"),
            "ref_px": Decimal("0.2"),
            "entry_px": Decimal("0.2"),
            "sl_px": Decimal("0.22"),
            "opened_at": T0,
            "created_at": T0,
            "source": "jev",
        },
    ]
    okx_positions = [
        {
            "instId": "SOL-USDT-SWAP",
            "posSide": "long",
            "mgnMode": "isolated",
            "pos": "10",
            "avgPx": "100",
            "upl": "4.00",
            "uplRatio": "0.04",
        },
        {
            "instId": "DOGE-USDT-SWAP",
            "posSide": "short",
            "mgnMode": "isolated",
            "pos": "20",
            "avgPx": "0.2",
            "upl": "2.27",
            "uplRatio": "0.05",
        },
    ]
    perf_row = {
        "total_realized": Decimal("24.73"),
        "closed_count": 4,
        "wins": 3,
        "losses": 1,
        "fees_funding": Decimal("-0.29"),
        "since": since,
    }
    monkeypatch.setattr(
        exchange_route, "evaluate_live_exit_signals", AsyncMock(return_value={})
    )
    client, calls = _build_perf_client(
        tmp_path,
        monkeypatch,
        perf_row=perf_row,
        active_trades=active,
        today_pnl=Decimal("16.01"),
        okx_positions=okx_positions,
        okx_total_eq="331.0",
    )

    r1 = client.get("/api/exchanges/okx/bot/live-auto")
    assert r1.status_code == 200
    perf = r1.json()["performance"]
    assert perf["total_realized"] == pytest.approx(24.73)
    assert perf["closed_count"] == 4
    assert perf["wins"] == 3
    assert perf["losses"] == 1
    assert perf["win_rate"] == pytest.approx(0.75)
    assert perf["unrealized"] == pytest.approx(6.27)
    assert perf["total"] == pytest.approx(31.0)
    assert perf["today_realized"] == pytest.approx(16.01)
    assert perf["fees_funding"] == pytest.approx(-0.29)
    assert perf["since"] == since.isoformat()
    assert perf["equity"] == pytest.approx(331.0)
    assert perf["total_pct"] == pytest.approx(31.0 / 300.0)

    assert len(calls["perf_queries"]) == 1
    q = calls["perf_queries"][0]
    assert q["args"] == ("live",)
    assert q["timeout"] == 4
    assert "env = $1" in q["sql"]
    assert calls["positions"] == 1
    assert calls["balance"] == 1

    # Second immediate poll hits the 5 s in-process OKX cache (no extra exchange calls)
    r2 = client.get("/api/exchanges/okx/bot/live-auto")
    assert r2.status_code == 200
    assert r2.json()["performance"]["total"] == pytest.approx(31.0)
    assert calls["positions"] == 1
    assert calls["balance"] == 1


def test_live_auto_performance_zero_closed_and_total_pct_guard(
    tmp_path: Path, monkeypatch
):
    # 1) Zero closed trades -> win_rate is None, total_pct is 0.0 when equity > 0
    client0, _ = _build_perf_client(
        tmp_path,
        monkeypatch,
        perf_row={
            "total_realized": Decimal("0"),
            "closed_count": 0,
            "wins": 0,
            "losses": 0,
            "fees_funding": Decimal("0"),
            "since": None,
        },
        active_trades=[],
        today_pnl=Decimal("0"),
        okx_positions=[],
        okx_total_eq="100.0",
    )
    perf0 = client0.get("/api/exchanges/okx/bot/live-auto").json()["performance"]
    assert perf0["closed_count"] == 0
    assert perf0["wins"] == 0
    assert perf0["losses"] == 0
    assert perf0["win_rate"] is None
    assert perf0["unrealized"] == 0.0
    assert perf0["total"] == 0.0
    assert perf0["total_pct"] == 0.0
    assert perf0["since"] is None

    # 2) Denominator equity - total <= 0 -> total_pct is None
    client_neg, _ = _build_perf_client(
        tmp_path,
        monkeypatch,
        perf_row={
            "total_realized": Decimal("25.0"),
            "closed_count": 2,
            "wins": 2,
            "losses": 0,
            "fees_funding": Decimal("-0.10"),
            "since": T0,
        },
        active_trades=[],
        today_pnl=Decimal("25.0"),
        okx_positions=[],
        okx_total_eq="20.0",
    )
    perf_neg = client_neg.get("/api/exchanges/okx/bot/live-auto").json()["performance"]
    assert perf_neg["total"] == pytest.approx(25.0)
    assert perf_neg["equity"] == pytest.approx(20.0)
    assert perf_neg["total_pct"] is None

    # 3) Zero equity -> denominator == 0 -> total_pct is None
    client_zero_eq, _ = _build_perf_client(
        tmp_path,
        monkeypatch,
        perf_row={
            "total_realized": Decimal("0"),
            "closed_count": 0,
            "wins": 0,
            "losses": 0,
            "fees_funding": Decimal("0"),
            "since": None,
        },
        active_trades=[],
        today_pnl=Decimal("0"),
        okx_positions=[],
        okx_total_eq="0",
    )
    perf_zero_eq = client_zero_eq.get("/api/exchanges/okx/bot/live-auto").json()[
        "performance"
    ]
    assert perf_zero_eq["total_pct"] is None
