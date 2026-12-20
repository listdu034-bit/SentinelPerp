"""Tests for separate long/short leverage and configurable live risk settings."""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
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
from backend.exchange.okx_adapter import OkxAdapter
from backend.exchange.okx_keys import OkxKeys
from backend.exchange.registry import EXCHANGES
from backend.features import runtime as rt
from backend.opportunities import chooser, slots
from backend.trading import executor

T0 = datetime(2026, 12, 20, 4, 0, tzinfo=UTC)
SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
KEYS = {
    "api_key": "live-key-1234",
    "secret_key": "live-secret-5678",
    "passphrase": "live-pass-9012",
}


def _save_live_key(tmp_path: Path) -> SavedExchangeKeys:
    store = ExchangeKeyStore(KeyStore(tmp_path))
    record = SavedExchangeKeys(
        keys=KEYS,
        perm="read_only,trade",
        ip="203.0.113.9",
        label="live-risk-test",
        uid="999001",
        saved_at=T0,
    )
    store.save("okx", "live", record)
    return record


def _settings_obj(tmp_path: Path):
    return SimpleNamespace(
        ai_store=lambda: KeyStore(tmp_path),
        okx_rest_url="https://okx.invalid",
        jev_config=lambda: None,
        legacy_library_enabled=False,
    )


def test_live_risk_settings_migration_verbatim_in_init_db_and_ci():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_live_risk_settings.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_live_risk_settings.sql").read_text().strip()
    ci_backend = (SCRIPTS.parent / "ci" / "backend.sh").read_text()
    assert migration in init_db
    assert "long_leverage" in migration and "short_leverage" in migration
    assert "cooldown_hours INTEGER NOT NULL DEFAULT 24" in migration
    assert "CHECK (daily_loss_pct >= 0.01 AND daily_loss_pct <= 0.20)" in migration
    assert "CHECK (cooldown_hours BETWEEN 1 AND 168)" in migration
    assert "DROP COLUMN IF EXISTS long_leverage" in rollback
    assert "DROP COLUMN IF EXISTS cooldown_hours" in rollback
    assert "migrate_live_risk_settings" in ci_backend


@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Requires M2 test database"
)
async def test_live_risk_settings_migration_roundtrip_and_check_constraints():
    conn = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    schema = "live_risk_" + uuid4().hex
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
                   'okx', 'live', FALSE, FALSE, 0.05, 5,
                   5, 0.03, 'jev',
                   FALSE, FALSE, 100, 6, 0
               )"""
        )
        mig_sql = (SCRIPTS / "migrate_live_risk_settings.sql").read_text()
        rb_sql = (SCRIPTS / "rollback_live_risk_settings.sql").read_text()

        # Rollback drops new columns; re-migrate backfills long/short from auto_leverage
        await conn.execute(rb_sql)
        await conn.execute(mig_sql)
        row = await conn.fetchrow(
            "SELECT long_leverage, short_leverage, daily_loss_pct, cooldown_hours "
            "FROM trade_bot_settings WHERE exchange='okx' AND env='live'"
        )
        assert row is not None
        assert row["long_leverage"] == 6
        assert row["short_leverage"] == 6
        assert row["daily_loss_pct"] == Decimal("0.03")
        assert row["cooldown_hours"] == 24

        # Custom values survive idempotent re-run of migration
        await conn.execute(
            "UPDATE trade_bot_settings SET long_leverage = 7, short_leverage = 4, "
            "daily_loss_pct = 0.05, cooldown_hours = 12 "
            "WHERE exchange='okx' AND env='live'"
        )
        await conn.execute(mig_sql)
        kept = await conn.fetchrow(
            "SELECT long_leverage, short_leverage, daily_loss_pct, cooldown_hours "
            "FROM trade_bot_settings WHERE exchange='okx' AND env='live'"
        )
        assert (kept["long_leverage"], kept["short_leverage"]) == (7, 4)
        assert kept["daily_loss_pct"] == Decimal("0.05")
        assert kept["cooldown_hours"] == 12

        # CHECK constraint bounds
        for bad_sql, val in (
            ("UPDATE trade_bot_settings SET long_leverage = $1", 0),
            ("UPDATE trade_bot_settings SET long_leverage = $1", 21),
            ("UPDATE trade_bot_settings SET short_leverage = $1", 0),
            ("UPDATE trade_bot_settings SET short_leverage = $1", 21),
            ("UPDATE trade_bot_settings SET daily_loss_pct = $1", Decimal("0.005")),
            ("UPDATE trade_bot_settings SET daily_loss_pct = $1", Decimal("0.21")),
            ("UPDATE trade_bot_settings SET cooldown_hours = $1", 0),
            ("UPDATE trade_bot_settings SET cooldown_hours = $1", 169),
        ):
            with pytest.raises(asyncpg.CheckViolationError):
                await conn.execute(bad_sql, val)

        # Rollback cleanly removes new columns and restores daily_loss_pct CHECK
        await conn.execute(rb_sql)
        cols = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = $1 AND table_name = 'trade_bot_settings'",
                schema,
            )
        }
        assert "long_leverage" not in cols
        assert "short_leverage" not in cols
        assert "cooldown_hours" not in cols
        assert "auto_leverage" in cols
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


async def test_executor_side_leverage_inst_clamp_and_equal_split_by_setting(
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
            "lever": "20",
        },
        "CAP5-USDT-SWAP": {
            "instId": "CAP5-USDT-SWAP",
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
            "lever": "5",
        },
    }
    trader.catalog_until = 9e18
    lev_calls: list[tuple] = []
    orders: list[tuple] = []

    async def _noop_update(db, trade_id, **fields):
        return None

    monkeypatch.setattr(executor, "_update", _noop_update)

    class FakeClient:
        async def balance(self):
            return {"total_eq": 300.0, "avail_usdt": 300.0, "upl": 0.0}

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
            return {"ordId": "ok-side-lev"}

        async def order(self, sym, cl_ord_id):
            return None

    class FakeDB:
        async def execute(self, sql, *args):
            return None

    # jev_max_positions=3 -> margin = 300/3 = 100 (NOT 300/5=60); long=7x, short=4x
    settings = {
        "long_leverage": 7,
        "short_leverage": 4,
        "auto_leverage": 7,
        "jev_max_positions": 3,
    }
    ok_long = await trader._submit(
        FakeDB(),
        FakeClient(),
        settings,
        1,
        "AAA-USDT-SWAP",
        "long",
        "spjlong0000000000000000000000001",
        T0,
    )
    ok_short = await trader._submit(
        FakeDB(),
        FakeClient(),
        settings,
        2,
        "AAA-USDT-SWAP",
        "short",
        "spjshort000000000000000000000002",
        T0,
        ref_high=Decimal("11.50"),
    )
    # Contract capped at 5x -> long 7x clamps to 5x, short 4x stays 4x
    ok_clamp = await trader._submit(
        FakeDB(),
        FakeClient(),
        settings,
        3,
        "CAP5-USDT-SWAP",
        "long",
        "spjclamp000000000000000000000003",
        T0,
    )
    assert (ok_long, ok_short, ok_clamp) == (True, True, True)
    assert lev_calls == [
        ("AAA-USDT-SWAP", "long", 7),
        ("AAA-USDT-SWAP", "short", 4),
        ("CAP5-USDT-SWAP", "long", 5),
    ]
    # Sizes at px=10, margin=100: 7x->70, 4x->40, 5x->50
    assert [o[3] for o in orders] == [Decimal("70"), Decimal("40"), Decimal("50")]

    # First-attempt clOrdId remains byte-identical to deployed oracle hash
    assert (
        executor.jev_client_order_id(
            44, "MON-USDT-SWAP", "long", env="live", source="jev"
        )
        == "spj0894dc5088f3564149dca27ffe5f4"
    )


async def test_executor_uses_configured_daily_loss_pct_and_cooldown_hours(
    tmp_path: Path,
):
    saved = _save_live_key(tmp_path)
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    disarmed: list[str] = []
    cooldown_cutoffs: list[datetime] = []
    submitted: list[str] = []

    async def fake_submit(db, client, settings, tid, sym, side, cid, now, **kw):
        submitted.append(sym)
        return True

    trader._submit = fake_submit

    class FakeClient:
        async def balance(self):
            return {"total_eq": 1000.0, "avail_usdt": 1000.0, "upl": 0.0}

        async def account_config(self):
            return {
                "uid": "999001",
                "perm": "read_only,trade",
                "ip": "203.0.113.9",
                "pos_mode": "long_short_mode",
            }

    realized_box = {"val": Decimal("-40")}

    class FakeDB:
        async def fetchrow(self, sql, *args):
            if "FROM jev_decisions" in sql:
                return {
                    "id": 91,
                    "decided_at": T0,
                    "status": "ok",
                    "picks": json.dumps(
                        [{"symbol": "AAA-USDT-SWAP", "direction": "long"}]
                    ),
                    "rule_top2_picks": "[]",
                    "slots_json": "[]",
                }
            return None

        async def fetch(self, sql, *args):
            return []

        async def fetchval(self, sql, *args):
            if "coalesce(sum(pnl_usdt)" in sql:
                return realized_box["val"]
            if "created_at > $3" in sql:
                cooldown_cutoffs.append(args[2])
                return None
            if "INSERT INTO trade_bot_trades" in sql:
                return 801
            return None

        async def execute(self, sql, *args):
            if "disarm_reason = $1" in sql:
                disarmed.append(args[0])

    settings = {
        "jev_enabled": True,
        "allow_long": True,
        "allow_short": False,
        "order_source": "jev",
        "jev_max_positions": 3,
        "daily_loss_pct": Decimal("0.05"),
        "cooldown_hours": 6,
        "long_leverage": 5,
        "short_leverage": 3,
    }
    # -40 on 1000 eq is -4% > -5% custom limit -> does NOT disarm; uses 6h cooldown
    await trader.open_jev_candidates(
        FakeDB(),
        FakeClient(),
        settings,
        91,
        [],
        T0,
        account_uid="999001",
        saved=saved,
    )
    assert disarmed == []
    assert submitted == ["AAA-USDT-SWAP"]
    assert cooldown_cutoffs == [T0 - timedelta(hours=6)]

    # -50 on 1000 eq hits -5% custom limit -> disarms with daily_stop
    realized_box["val"] = Decimal("-50")
    await trader.open_jev_candidates(
        FakeDB(),
        FakeClient(),
        settings,
        91,
        [],
        T0,
        account_uid="999001",
        saved=saved,
    )
    assert disarmed == ["daily_stop"]


async def test_runtime_uses_jev_max_positions_setting_for_chooser_and_open_slots(
    monkeypatch,
):
    seen_max_pos: list[int] = []
    seen_avail: list[int] = []
    open_rows_box = {
        "rows": [
            {"symbol": "A1-USDT-SWAP", "side": "long"},
            {"symbol": "A2-USDT-SWAP", "side": "long"},
        ]
    }

    class FakeDB:
        async def fetch(self, sql, *args):
            if "FROM trade_bot_trades" in sql:
                return list(open_rows_box["rows"])
            return []

        async def fetchrow(self, sql, *args):
            if "FROM trade_bot_settings" in sql:
                return {"jev_enabled": True, "jev_max_positions": 3}
            return {"decided_at": datetime.now(UTC) - timedelta(minutes=20)}

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    class CapturingChooser:
        async def choose(
            self, slot_list, *, open_positions_count, now, max_positions=5
        ):
            seen_max_pos.append(max_positions)
            req, _, _ = chooser.build_jev_request(
                slot_list,
                open_positions_count=open_positions_count,
                max_positions=max_positions,
                now=now,
            )
            seen_avail.append(req["state"]["open_positions_available"])
            return chooser.ChooserResult(
                chooser_kind="null",
                status="no_key",
                model_id=None,
                picks=[],
                request_json=req,
                input_hash="h",
            )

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

    async def _noop(val):
        return val

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = FakePool()
    runtime.redis = None
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {}
    runtime._jev_breaker = chooser.CircuitBreaker()
    runtime.trader = SimpleNamespace(tick_jev=lambda *a, **kw: _noop(None))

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
    monkeypatch.setattr(rt, "evaluate_live_exit_signals", lambda db, s, n: _noop({}))
    monkeypatch.setattr(rt, "record_live_exit_observations", lambda db, s: _noop(0))
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))
    monkeypatch.setattr(
        rt, "make_chooser", lambda cfg, breaker=None: CapturingChooser()
    )
    monkeypatch.setattr(rt, "record_jev_decision", lambda db, **kw: _noop((1, [], [])))

    # 2 open < setting 3 -> periodic runs with max_positions=3, open_available=1
    await runtime.pick_slots_tick()
    assert seen_max_pos == [3]
    assert seen_avail == [1]

    # 3 open == setting 3 -> periodic does NOT run
    open_rows_box["rows"].append({"symbol": "A3-USDT-SWAP", "side": "long"})
    await runtime.pick_slots_tick()
    assert seen_max_pos == [3]


def test_api_risk_param_clamps_and_confirm_only_on_risk_increases_while_armed(
    tmp_path: Path, monkeypatch
):
    _save_live_key(tmp_path)
    state = {
        "row": {
            "exchange": "okx",
            "env": "live",
            "enabled": False,
            "jev_enabled": True,
            "pct": Decimal("0.05"),
            "max_positions": 4,
            "jev_max_positions": 4,
            "daily_loss_pct": Decimal("0.05"),
            "cooldown_hours": 24,
            "order_source": "rule_top2",
            "allow_long": True,
            "allow_short": True,
            "max_notional_usdt": Decimal("100"),
            "auto_leverage": 6,
            "long_leverage": 6,
            "short_leverage": 4,
            "consecutive_errors": 0,
            "armed_at": T0,
            "disarmed_at": None,
            "disarm_reason": None,
            "last_run": None,
        }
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
            if "coalesce(sum(pnl_usdt)" in sql:
                return Decimal("0")
            return None

        async def fetch(self, sql, *args):
            return []

        async def fetchrow(self, sql, *args, **kwargs):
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
                    "consecutive_errors": 0,
                    "disarm_reason": None,
                    "armed_at": T0,
                    "disarmed_at": None,
                }
            if "FROM trade_bot_settings" in sql:
                return dict(state["row"])
            return None

    fake_db = FakeDB()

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
                            "label": "live-risk-test",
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
    app = FastAPI()
    app.state.settings = _settings_obj(tmp_path)
    app.include_router(exchange_route.router, prefix="/api")
    app.dependency_overrides[current_user] = lambda: SimpleNamespace(username="op")
    app.dependency_overrides[get_db] = lambda: fake_db
    client = TestClient(app)

    # GET exposes all risk fields
    got = client.get("/api/exchanges/okx/bot/live-auto").json()
    assert got["long_leverage"] == 6
    assert got["short_leverage"] == 4
    assert got["auto_leverage"] == 6
    assert got["jev_max_positions"] == 4
    assert got["max_positions"] == 4
    assert got["daily_loss_pct"] == pytest.approx(0.05)
    assert got["cooldown_hours"] == 24

    base_payload = {
        "enabled": True,
        "allow_long": True,
        "allow_short": True,
        "order_source": "rule_top2",
        "long_leverage": 6,
        "short_leverage": 4,
        "jev_max_positions": 4,
        "daily_loss_pct": 0.05,
        "cooldown_hours": 24,
    }

    # Validation clamps -> 422
    for bad in (
        {"long_leverage": 0},
        {"long_leverage": 21},
        {"long_leverage": None},
        {"short_leverage": 0},
        {"short_leverage": 21},
        {"jev_max_positions": 0},
        {"jev_max_positions": 6},
        {"daily_loss_pct": 0.005},
        {"daily_loss_pct": 0.21},
        {"daily_loss_pct": True},
        {"cooldown_hours": 0},
        {"cooldown_hours": 169},
    ):
        res = client.put(
            "/api/exchanges/okx/bot/live-auto", json={**base_payload, **bad}
        )
        assert res.status_code == 422, bad

    # Risk INCREASES while armed without confirm -> 400
    for inc in (
        {"long_leverage": 7},
        {"short_leverage": 5},
        {"jev_max_positions": 5},
        {"daily_loss_pct": 0.06},
        {"cooldown_hours": 12},
    ):
        res = client.put(
            "/api/exchanges/okx/bot/live-auto", json={**base_payload, **inc}
        )
        assert res.status_code == 400, inc

    # Risk DECREASES while armed without confirm -> 200!
    res_dec = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={
            **base_payload,
            "long_leverage": 5,
            "short_leverage": 3,
            "jev_max_positions": 3,
            "daily_loss_pct": 0.03,
            "cooldown_hours": 48,
        },
    )
    assert res_dec.status_code == 200
    dec_body = res_dec.json()
    assert dec_body["long_leverage"] == 5
    assert dec_body["short_leverage"] == 3
    assert dec_body["auto_leverage"] == 5
    assert dec_body["jev_max_positions"] == 3
    assert dec_body["daily_loss_pct"] == pytest.approx(0.03)
    assert dec_body["cooldown_hours"] == 48

    # Risk INCREASES while armed WITH confirm -> 200 and syncs auto_leverage = long
    res_inc = client.put(
        "/api/exchanges/okx/bot/live-auto",
        json={
            **base_payload,
            "long_leverage": 8,
            "short_leverage": 4,
            "jev_max_positions": 5,
            "daily_loss_pct": 0.06,
            "cooldown_hours": 12,
            "confirm": "开启实盘自动交易",
        },
    )
    assert res_inc.status_code == 200
    inc_body = res_inc.json()
    assert inc_body["long_leverage"] == 8
    assert inc_body["short_leverage"] == 4
    assert inc_body["auto_leverage"] == 8
    assert inc_body["jev_max_positions"] == 5
    assert inc_body["daily_loss_pct"] == pytest.approx(0.06)
    assert inc_body["cooldown_hours"] == 12
