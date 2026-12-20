"""Tests for pre-trade L2 order-book gate, fail-open, retry reuse, and 30m exclusion."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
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

from backend.api.dependencies import get_db, get_redis
from backend.api.routes import picks as picks_route
from backend.config.key_store import KeyStore
from backend.exchange.okx_adapter import OkxAdapter
from backend.exchange.okx_client import OkxError, OkxUnavailable
from backend.exchange.okx_keys import OkxKeys
from backend.features import runtime as rt
from backend.opportunities import chooser, slots
from backend.trading import executor

T0 = datetime(2026, 12, 20, 5, 30, tzinfo=UTC)
SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
KEYS = {
    "api_key": "live-key-1234",
    "secret_key": "live-secret-5678",
    "passphrase": "live-pass-9012",
}


def _settings_obj(tmp_path: Path):
    return SimpleNamespace(
        ai_store=lambda: KeyStore(tmp_path),
        okx_rest_url="https://okx.invalid",
        jev_config=lambda: None,
        legacy_library_enabled=False,
    )


def _catalog(sym: str) -> dict:
    return {
        sym: {
            "instId": sym,
            "state": "live",
            "ctVal": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.01",
            "lever": "20",
        }
    }


def _live_settings(**overrides) -> dict:
    row = {
        "exchange": "okx",
        "env": "live",
        "jev_enabled": True,
        "allow_long": True,
        "allow_short": True,
        "order_source": "jev",
        "jev_max_positions": 5,
        "long_leverage": 5,
        "short_leverage": 4,
        "auto_leverage": 5,
        "daily_loss_pct": Decimal("0.03"),
        "cooldown_hours": 24,
    }
    row.update(overrides)
    return row


async def test_okx_client_books_public_no_auth_2s_timeout_and_parses_levels():
    seen: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if "EMPTY" in str(request.url):
            return httpx.Response(200, json={"code": "0", "data": []})
        return httpx.Response(
            200,
            json={
                "code": "0",
                "data": [
                    {
                        "asks": [
                            ["100.25", "10", "0", "2"],
                            ["100.05", "4", "0", "1"],
                        ],
                        "bids": [
                            ["99.80", "5", "0", "1"],
                            ["99.95", "8", "0", "3"],
                        ],
                        "ts": "1766208600000",
                    }
                ],
            },
        )

    client = OkxAdapter(
        "https://okx.invalid",
        OkxKeys(**KEYS),
        "live",
        transport=httpx.MockTransport(respond),
    )
    book = await client.books("AAA-USDT-SWAP", sz=50)
    assert len(seen) == 1
    assert seen[0].url.path == "/api/v5/market/books"
    assert dict(seen[0].url.params) == {"instId": "AAA-USDT-SWAP", "sz": "50"}
    assert "OK-ACCESS-KEY" not in seen[0].headers
    assert "OK-ACCESS-SIGN" not in seen[0].headers
    assert seen[0].extensions["timeout"]["read"] == 2.0
    assert book["best_bid"] == Decimal("99.95")
    assert book["best_ask"] == Decimal("100.05")
    assert book["bids"] == [
        (Decimal("99.95"), Decimal("8")),
        (Decimal("99.80"), Decimal("5")),
    ]
    assert book["asks"] == [
        (Decimal("100.05"), Decimal("4")),
        (Decimal("100.25"), Decimal("10")),
    ]

    with pytest.raises(OkxUnavailable):
        await client.books("EMPTY-USDT-SWAP", sz=50)


def test_evaluate_order_book_vwap_partial_levels_thresholds_and_cannot_fill():
    assert executor.LIVE_BOOK_MAX_SPREAD_BPS == Decimal("50")
    assert executor.LIVE_BOOK_MAX_IMPACT_BPS == Decimal("50")
    assert executor.LIVE_BOOK_LEVELS == 50

    # Long partial level walk: 4 @ 100.05 + 6 @ 100.25 -> vwap 100.17, impact 17 bps
    book_long = {
        "bids": [(Decimal("99.95"), Decimal("100"))],
        "asks": [
            (Decimal("100.05"), Decimal("4")),
            (Decimal("100.25"), Decimal("10")),
        ],
    }
    res_l = executor.evaluate_order_book(book_long, "long", Decimal("10"))
    assert res_l.available is True
    assert res_l.can_fill is True
    assert res_l.thin is False
    assert res_l.spread_bps_rounded == Decimal("10.00")
    assert res_l.impact_bps_rounded == Decimal("17.00")

    # Short partial level walk: 4 @ 99.95 + 6 @ 99.00 -> vwap 99.38, impact 62 bps > 50
    book_short_thin = {
        "bids": [
            (Decimal("99.95"), Decimal("4")),
            (Decimal("99.00"), Decimal("10")),
        ],
        "asks": [(Decimal("100.05"), Decimal("100"))],
    }
    res_s = executor.evaluate_order_book(book_short_thin, "short", Decimal("10"))
    assert res_s.available is True
    assert res_s.can_fill is True
    assert res_s.thin is True
    assert res_s.spread_bps_rounded == Decimal("10.00")
    assert res_s.impact_bps_rounded == Decimal("62.00")

    # Spread > 50 bps rejects both sides (bid=99.70, ask=100.30 -> 60 bps)
    wide_book = {
        "bids": [(Decimal("99.70"), Decimal("100"))],
        "asks": [(Decimal("100.30"), Decimal("100"))],
    }
    for side in ("long", "short"):
        res_w = executor.evaluate_order_book(wide_book, side, Decimal("10"))
        assert res_w.thin is True
        assert res_w.spread_bps_rounded == Decimal("60.00")

    # Exact 50.00 bps boundary passes
    edge_book = {
        "bids": [(Decimal("99.75"), Decimal("100"))],
        "asks": [(Decimal("100.25"), Decimal("100"))],
    }
    res_edge = executor.evaluate_order_book(edge_book, "long", Decimal("10"))
    assert res_edge.spread_bps_rounded == Decimal("50.00")
    assert res_edge.impact_bps_rounded == Decimal("25.00")
    assert res_edge.thin is False

    # Cannot fill across levels -> thin=True, can_fill=False, impact_bps=None
    shallow_book = {
        "bids": [(Decimal("99.95"), Decimal("100"))],
        "asks": [(Decimal("100.05"), Decimal("5")), (Decimal("100.10"), Decimal("3"))],
    }
    res_unfilled = executor.evaluate_order_book(shallow_book, "long", Decimal("10"))
    assert res_unfilled.available is True
    assert res_unfilled.can_fill is False
    assert res_unfilled.impact_bps is None
    assert res_unfilled.thin is True

    # Empty / missing book -> available=False (fail-open)
    assert executor.evaluate_order_book(None, "long", Decimal("10")).available is False
    assert (
        executor.evaluate_order_book(
            {"bids": [], "asks": [(Decimal("100"), Decimal("10"))]},
            "long",
            Decimal("10"),
        ).available
        is False
    )


async def test_executor_book_gate_thin_skip_pass_columns_fail_open_and_retry_reuse(
    tmp_path: Path, monkeypatch
):
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = _catalog("AAA-USDT-SWAP")
    trader.catalog_until = 9e18

    updates: list[dict] = []
    errors_recorded = 0

    async def fake_update(db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)

    class FakeDB:
        async def execute(self, sql, *args):
            return None

        async def fetchval(self, sql, *args):
            nonlocal errors_recorded
            if "consecutive_errors + 1" in sql:
                errors_recorded += 1
                return errors_recorded
            return None

    class BookClient:
        def __init__(self, book_fn, *, fail_first_51008: bool = False):
            self._book_fn = book_fn
            self._fail_first_51008 = fail_first_51008
            self.books_calls = 0
            self.place_calls: list[tuple] = []

        async def balance(self):
            return {"total_eq": 1000.0, "avail_usdt": 1000.0, "upl": 0.0}

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def ticker(self, sym):
            return {"last": "10"}

        async def positions(self):
            return []

        async def set_leverage(self, sym, pos_side=None, lever=1):
            return {}

        async def books(self, inst_id, sz=50):
            self.books_calls += 1
            return self._book_fn(inst_id, sz)

        async def place_order(self, *args):
            self.place_calls.append(args)
            if self._fail_first_51008 and len(self.place_calls) == 1:
                raise OkxError("51008", "Your available USDT balance is insufficient")
            return {"ordId": "ok-book"}

        async def order(self, sym, cl_ord_id):
            if self._fail_first_51008 and len(self.place_calls) == 1:
                return None
            return {
                "state": "filled",
                "avgPx": "10.0",
                "fillTime": str(int(T0.timestamp() * 1000)),
            }

    # 1) Thin book -> skipped thin_book, columns written, zero place_order, no error
    thin_client = BookClient(
        lambda sym, sz: {
            "bids": [(Decimal("9.99"), Decimal("1000"))],
            "asks": [
                (Decimal("10.01"), Decimal("10")),
                (Decimal("10.10"), Decimal("200")),
            ],
        }
    )
    ok_thin = await trader._submit(
        FakeDB(),
        thin_client,
        _live_settings(long_leverage=5),
        101,
        "AAA-USDT-SWAP",
        "long",
        "spjthin0000000000000000000000001",
        T0,
    )
    assert ok_thin is False
    assert thin_client.books_calls == 1
    assert thin_client.place_calls == []
    assert errors_recorded == 0
    thin_upd = [
        u for u in updates if u["id"] == 101 and u.get("skip_reason") == "thin_book"
    ]
    assert len(thin_upd) == 1
    assert thin_upd[0]["entry_spread_bps"] == Decimal("20.00")
    assert thin_upd[0]["entry_impact_bps"] > Decimal("50")
    assert "book spread 20.00 bps impact" in thin_upd[0]["error"]

    # 2) Fail-open on book fetch error -> warns, logs book_unavailable, places order
    def _boom(sym, sz):
        raise OkxUnavailable("timeout")

    fail_open_client = BookClient(_boom)
    ok_fail_open = await trader._submit(
        FakeDB(),
        fail_open_client,
        _live_settings(long_leverage=5),
        102,
        "AAA-USDT-SWAP",
        "long",
        "spjfailopen000000000000000000002",
        T0,
    )
    assert ok_fail_open is True
    assert len(fail_open_client.place_calls) == 1
    assert any(u["id"] == 102 and u.get("error") == "book_unavailable" for u in updates)

    # 3) Fail-open on empty book -> records book_unavailable, places order
    empty_client = BookClient(lambda sym, sz: {"bids": [], "asks": []})
    ok_empty = await trader._submit(
        FakeDB(),
        empty_client,
        _live_settings(long_leverage=5),
        103,
        "AAA-USDT-SWAP",
        "long",
        "spjempty000000000000000000000003",
        T0,
    )
    assert ok_empty is True
    assert len(empty_client.place_calls) == 1
    assert any(u["id"] == 103 and u.get("error") == "book_unavailable" for u in updates)

    # 4) 51008 retry reuses cached book (1 fetch total) & recomputes smaller-size impact
    # size=100: 80 @ 10.005 + 20 @ 10.055 -> mid=10.00, vwap=10.015, impact=15.00 bps
    # retry size=95: 80 @ 10.005 + 15 @ 10.055 -> vwap=10.0128947.., impact=12.89 bps
    retry_client = BookClient(
        lambda sym, sz: {
            "bids": [(Decimal("9.995"), Decimal("500"))],
            "asks": [
                (Decimal("10.005"), Decimal("80")),
                (Decimal("10.055"), Decimal("100")),
            ],
        },
        fail_first_51008=True,
    )
    ok_retry = await trader._submit(
        FakeDB(),
        retry_client,
        _live_settings(long_leverage=5),
        104,
        "AAA-USDT-SWAP",
        "long",
        "spjretrybk0000000000000000000004",
        T0,
    )
    assert ok_retry is True
    assert retry_client.books_calls == 1
    assert len(retry_client.place_calls) == 2
    assert retry_client.place_calls[0][3] == Decimal("100")
    assert retry_client.place_calls[1][3] == Decimal("95")
    open_104 = [u for u in updates if u["id"] == 104 and u.get("status") == "open"]
    assert len(open_104) == 1
    assert open_104[0]["entry_spread_bps"] == Decimal("10.00")
    assert open_104[0]["entry_impact_bps"] == Decimal("12.89")


async def test_runtime_excludes_thin_book_30m_from_jev_and_never_triggers_cooldown(
    monkeypatch,
):
    # Cooldown query strictly filters status IN ('pending', 'open', 'closed')
    assert "status IN ('pending', 'open', 'closed')" in executor.JEV_COOLDOWN_CHECK_ENV
    assert "skipped" not in executor.JEV_COOLDOWN_CHECK_ENV

    chosen_lists: list[list[str]] = []
    seen_cutoffs: list[datetime] = []
    redis_store: dict[str, str] = {}

    class FakeRedis:
        async def get(self, key: str):
            return redis_store.get(key)

        async def set(self, key: str, val: str, ex: int | None = None):
            redis_store[key] = val

    class FakeDB:
        async def fetch(self, sql, *args):
            if "FROM trade_bot_trades" in sql:
                seen_cutoffs.append(args[0])
                return [
                    {
                        "symbol": "THIN-USDT-SWAP",
                        "side": "long",
                        "status": "skipped",
                        "skip_reason": "thin_book",
                    }
                ]
            return []

        async def fetchrow(self, sql, *args):
            if "FROM trade_bot_settings" in sql:
                return {"jev_enabled": True, "jev_max_positions": 5}
            return None

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeDB()

    class FakeChooser:
        async def choose(
            self, slot_list, *, open_positions_count, now, max_positions=5
        ):
            # thin_book skip MUST NOT count as an open live position
            assert open_positions_count == 0
            chosen_lists.append([s.symbol for s in slot_list])
            return chooser.ChooserResult(
                chooser_kind="null",
                status="no_key",
                model_id=None,
                picks=[],
                request_json={},
                input_hash="h",
            )

    def _slot(rank: int, sym: str) -> slots.ActiveSlot:
        return slots.ActiveSlot(
            event_id=rank,
            slot_index=rank,
            symbol=sym,
            direction="long",
            entered_at=T0 - timedelta(minutes=15),
            enter_reason="s1_slow",
            rule_tier=1,
            rule_sources=["s1_slow"],
            rule_tags=[slots.S1_RULE_TAG],
            strength=2.0 - rank * 0.05,
            price_at_enter=1.0,
            current_price=1.02,
            source="feature",
        )

    pool = [_slot(1, "THIN-USDT-SWAP")] + [
        _slot(i, f"C{i:02d}-USDT-SWAP") for i in range(2, 14)
    ]

    async def _noop(val):
        return val

    runtime = rt.M2Runtime.__new__(rt.M2Runtime)
    runtime.stopping = False
    runtime.running = set()
    runtime.pool = FakePool()
    runtime.redis = FakeRedis()
    runtime.settings = SimpleNamespace(jev_config=lambda: None)
    runtime._pick_slots_state = {}
    runtime._jev_breaker = chooser.CircuitBreaker()
    runtime.trader = SimpleNamespace(
        tradable_symbols=lambda db, env: _noop(None),
        tick_jev=lambda *a, **kw: _noop(None),
    )

    async def fake_job(name, fn, *, with_connection=False):
        await fn(FakeDB())

    runtime._job = fake_job
    monkeypatch.setattr(
        rt,
        "run_slots_db_tick",
        lambda db, now, state=None: _noop(
            {
                "slots": pool,
                "updated_at": now,
                "sample_n": 10,
                "short_sample_n": 0,
                "membership_changed": True,
            }
        ),
    )
    monkeypatch.setattr(rt, "evaluate_live_exit_signals", lambda db, s, n: _noop({}))
    monkeypatch.setattr(rt, "record_live_exit_observations", lambda db, s: _noop(0))
    monkeypatch.setattr(rt, "fill_jev_decision_outcomes", lambda db, now: _noop(0))
    monkeypatch.setattr(rt, "make_chooser", lambda cfg, breaker=None: FakeChooser())
    monkeypatch.setattr(rt, "record_jev_decision", lambda db, **kw: _noop((1, [], [])))

    await runtime.pick_slots_tick()

    assert len(seen_cutoffs) == 1
    assert chosen_lists == [[f"C{i:02d}-USDT-SWAP" for i in range(2, 14)]]

    app = FastAPI()
    app.state.settings = SimpleNamespace(jev_config=lambda: None)
    app.include_router(picks_route.router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: FakeDB()
    app.dependency_overrides[get_redis] = lambda: runtime.redis
    resp = TestClient(app).get("/api/picks/slots")
    assert resp.status_code == 200
    by_sym = {row["symbol"]: row for row in resp.json()["slots"]}
    assert by_sym["THIN-USDT-SWAP"]["thin_book"] is True
    assert by_sym["THIN-USDT-SWAP"]["held"] is False
    assert by_sym["THIN-USDT-SWAP"]["jev_visible"] is False
    assert by_sym["C13-USDT-SWAP"]["thin_book"] is False
    assert by_sym["C13-USDT-SWAP"]["jev_visible"] is True


def test_live_book_gate_migration_verbatim_in_init_db_and_ci():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_live_book_gate.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_live_book_gate.sql").read_text().strip()
    ci_backend = (SCRIPTS.parent / "ci" / "backend.sh").read_text()
    assert migration in init_db
    assert "entry_spread_bps NUMERIC" in migration
    assert "entry_impact_bps NUMERIC" in migration
    assert "DROP COLUMN IF EXISTS entry_spread_bps" in rollback
    assert "migrate_live_book_gate" in ci_backend


@pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Requires M2 test database"
)
async def test_live_book_gate_migration_roundtrip():
    conn = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    schema = "live_book_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        await conn.execute(
            "CREATE TABLE trade_bot_trades (LIKE public.trade_bot_trades "
            "INCLUDING DEFAULTS INCLUDING IDENTITY "
            "INCLUDING CONSTRAINTS INCLUDING INDEXES)"
        )
        mig_sql = (SCRIPTS / "migrate_live_book_gate.sql").read_text()
        rb_sql = (SCRIPTS / "rollback_live_book_gate.sql").read_text()
        await conn.execute(rb_sql)
        await conn.execute(mig_sql)
        await conn.execute(mig_sql)
        cols = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = $1 AND table_name = 'trade_bot_trades'",
                schema,
            )
        }
        assert "entry_spread_bps" in cols
        assert "entry_impact_bps" in cols
        await conn.execute(rb_sql)
        cols_after = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = $1 AND table_name = 'trade_bot_trades'",
                schema,
            )
        }
        assert "entry_spread_bps" not in cols_after
        assert "entry_impact_bps" not in cols_after
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()
