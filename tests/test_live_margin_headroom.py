"""Tests for live margin headroom (0.97) and single 95% retry on 51008."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.config.key_store import KeyStore
from backend.exchange.okx_client import OkxError
from backend.trading import executor, sizing

T0 = datetime(2026, 12, 20, 2, 0, tzinfo=UTC)


def _settings_obj(tmp_path: Path):
    return SimpleNamespace(
        ai_store=lambda: KeyStore(tmp_path),
        okx_rest_url="https://okx.invalid",
    )


def _live_settings(**overrides) -> dict:
    row = {
        "exchange": "okx",
        "env": "live",
        "enabled": False,
        "jev_enabled": True,
        "pct": Decimal("0.05"),
        "max_positions": 5,
        "jev_max_positions": 5,
        "daily_loss_pct": Decimal("0.03"),
        "order_source": "jev",
        "allow_long": True,
        "allow_short": True,
        "max_notional_usdt": Decimal("100"),
        "auto_leverage": 5,
        "consecutive_errors": 0,
    }
    row.update(overrides)
    return row


def _catalog(sym: str, *, lot: str = "0.01", min_sz: str = "0.01") -> dict:
    return {
        sym: {
            "instId": sym,
            "state": "live",
            "ctVal": "1",
            "lotSz": lot,
            "minSz": min_sz,
            "tickSz": "0.01",
            "lever": "20",
        }
    }


def test_floor_size_to_lot_and_cl_ord_id_invariants():
    assert executor.LIVE_AVAILABLE_HEADROOM == Decimal("0.97")
    assert executor.LIVE_RETRY_SIZE_FACTOR == Decimal("0.95")
    floored = sizing.floor_size_to_lot(Decimal("95.00"), Decimal("1"), Decimal("1"))
    assert floored == Decimal("95")
    too_small = sizing.floor_size_to_lot(Decimal("0.95"), Decimal("1"), Decimal("1"))
    assert too_small is None

    # First-attempt clOrdId MUST remain byte-identical to deployed oracle hash.
    first_jev = executor.jev_client_order_id(
        44, "MON-USDT-SWAP", "long", env="live", source="jev"
    )
    assert first_jev == "spj0894dc5088f3564149dca27ffe5f4"
    retry_jev = executor.jev_client_order_id(
        44, "MON-USDT-SWAP", "long", env="live", source="jev", suffix="|retry1"
    )
    expected_retry = (
        "spj"
        + hashlib.sha256(b"jev|44|MON-USDT-SWAP|long|live|retry1").hexdigest()[:29]
    )
    assert retry_jev == expected_retry
    assert retry_jev != first_jev
    assert len(retry_jev) == 32


async def test_headroom_caps_fifth_slot_and_preserves_equal_split_when_ample(
    tmp_path: Path, monkeypatch
):
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = _catalog("RIVER-USDT-SWAP", lot="0.01", min_sz="0.01")
    trader.catalog_until = 9e18
    orders: list[tuple] = []

    monkeypatch.setattr(executor, "_update", lambda db, tid, **kw: _noop(None))

    class FakeDB:
        async def execute(self, sql, *args):
            return None

        async def fetchval(self, sql, *args):
            return None

        async def fetchrow(self, sql, *args):
            if "bn_symbols" in sql:
                sym = args[0]
                return {
                    "symbol": sym,
                    "binance_symbol": sym.replace("-USDT-SWAP", "USDT"),
                    "status": "active",
                    "okx_symbol": sym,
                    "okx_price_mult": 1,
                    "okx_checked_at": T0,
                }
            if "bn_kline_1m" in sql:
                return {"close": Decimal("1"), "time": T0}
            return None

    class HeadroomClient:
        def __init__(self, total_eq: float, avail: float):
            self.total_eq = total_eq
            self.avail = avail

        async def balance(self):
            return {"total_eq": self.total_eq, "avail_usdt": self.avail, "upl": 0.0}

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
            return {"ordId": "o1"}

        async def order(self, sym, cl_ord_id):
            return None

    # 4 slots held -> available ≈ total_eq/5 (20.0 of 100.0), lever=5, fee_denom=1.01:
    # max_affordable = 20 * 0.97 / 1.01 = 19.20792079 <= 0.97 * avail / fee_denom
    # notional = 19.20792079 * 5 = 96.03960395 -> size = 96.03
    ok_tight = await trader._submit(
        FakeDB(),
        HeadroomClient(100.0, 20.0),
        _live_settings(auto_leverage=5),
        101,
        "RIVER-USDT-SWAP",
        "long",
        "spjfirsttight0000000000000000001",
        T0,
    )
    assert ok_tight is True
    assert orders[0][3] == Decimal("96.03")
    max_margin = Decimal("20") * Decimal("0.97") / Decimal("1.01")
    assert orders[0][3] / Decimal("5") <= max_margin

    # Ample available (80.0 of 100.0) -> equal split 100/5 = 20.0 unchanged -> 100.00
    ok_ample = await trader._submit(
        FakeDB(),
        HeadroomClient(100.0, 80.0),
        _live_settings(auto_leverage=5),
        102,
        "RIVER-USDT-SWAP",
        "long",
        "spjfirstample0000000000000000002",
        T0,
    )
    assert ok_ample is True
    assert orders[1][3] == Decimal("100.00")


@pytest.mark.parametrize(
    ("code", "msg"),
    [
        (
            "51008",
            "Your available USDT balance is insufficient, and your available margin "
            "(in USD) is too low for borrowing",
        ),
        ("51004", "Order amount exceeds available balance"),
        ("51131", "Insufficient balance"),
        ("59999", "Your available USDT balance is insufficient"),
    ],
)
async def test_retry_once_at_95pct_on_insufficient_balance_and_sl_uses_filled_size(
    tmp_path: Path, monkeypatch, code, msg
):
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = _catalog("RIVER-USDT-SWAP", lot="1", min_sz="1")
    trader.catalog_until = 9e18

    updates: list[dict] = []
    place_calls: list[tuple] = []
    order_lookups: list[tuple[str, str]] = []
    error_increments = 0

    async def fake_update(db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)

    class RetryClient:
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

        async def place_order(self, *args):
            place_calls.append(args)
            if len(place_calls) == 1:
                raise OkxError(code, msg)
            return {"ordId": "ok-retry1"}

        async def order(self, sym, cl_ord_id):
            order_lookups.append((sym, cl_ord_id))
            if len(place_calls) == 1:
                return None  # idempotency check: first clOrdId did not execute
            return {
                "state": "filled",
                "avgPx": "10.0",
                "fillTime": str(int(T0.timestamp() * 1000)),
            }

    class FakeDB:
        async def fetchrow(self, sql, *args):
            if "bn_symbols" in sql:
                sym = args[0]
                return {
                    "symbol": sym,
                    "binance_symbol": sym.replace("-USDT-SWAP", "USDT"),
                    "status": "active",
                    "okx_symbol": sym,
                    "okx_price_mult": 1,
                    "okx_checked_at": T0,
                }
            if "bn_kline_1m" in sql:
                return {"close": Decimal("10"), "time": T0}
            return None

        async def fetchval(self, sql, *args):
            nonlocal error_increments
            if "consecutive_errors + 1" in sql:
                error_increments += 1
                return error_increments
            return None

        async def execute(self, sql, *args):
            return None

    first_id = executor.jev_client_order_id(
        44, "RIVER-USDT-SWAP", "long", env="live", source="jev"
    )
    retry_id = executor.jev_client_order_id(
        44, "RIVER-USDT-SWAP", "long", env="live", source="jev", suffix="|retry1"
    )
    ok = await trader._submit(
        FakeDB(),
        RetryClient(),
        _live_settings(auto_leverage=5),
        701,
        "RIVER-USDT-SWAP",
        "long",
        first_id,
        T0,
        retry_cl_ord_id=retry_id,
    )
    assert ok is True
    # 1000 / 5 = 200 margin * 5x = 1000 notional / px 10 = 100 contracts -> retry = 95
    assert len(place_calls) == 2
    assert place_calls[0][3] == Decimal("100")
    assert place_calls[0][4] == first_id
    assert place_calls[1][3] == Decimal("95")
    assert place_calls[1][4] == retry_id
    # SL price unchanged and attached to the retry order (which fills 95 contracts).
    assert place_calls[1][5] is None
    assert place_calls[1][6] == Decimal("9.00")
    assert order_lookups == [
        ("RIVER-USDT-SWAP", first_id),
        ("RIVER-USDT-SWAP", retry_id),
    ]
    assert error_increments == 0
    assert any(
        u.get("cl_ord_id") == retry_id
        and u.get("size") == Decimal("95")
        and "retry1" in str(u.get("error") or "")
        for u in updates
    )
    assert any(
        u.get("status") == "open"
        and u.get("size") == Decimal("95")
        and "retry1" in str(u.get("error") or "")
        for u in updates
    )


async def test_no_retry_on_other_codes_or_second_51008_or_exit_close(
    tmp_path: Path, monkeypatch
):
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = _catalog("RIVER-USDT-SWAP", lot="1", min_sz="1")
    trader.catalog_until = 9e18
    updates: list[dict] = []
    errors = 0

    async def fake_update(db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)

    class FakeDB:
        async def fetchrow(self, sql, *args):
            if "bn_symbols" in sql:
                sym = args[0]
                return {
                    "symbol": sym,
                    "binance_symbol": sym.replace("-USDT-SWAP", "USDT"),
                    "status": "active",
                    "okx_symbol": sym,
                    "okx_price_mult": 1,
                    "okx_checked_at": T0,
                }
            if "bn_kline_1m" in sql:
                return {"close": Decimal("10"), "time": T0}
            return None

        async def fetchval(self, sql, *args):
            nonlocal errors
            if "consecutive_errors + 1" in sql:
                errors += 1
                return errors
            return None

        async def execute(self, sql, *args):
            return None

    # 1) Non-balance error code (51020) -> zero retries, no order lookup.
    calls_other: list[tuple] = []
    lookups_other: list[str] = []

    class OtherErrClient:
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

        async def place_order(self, *args):
            calls_other.append(args)
            raise OkxError("51020", "Order amount exceeds max")

        async def order(self, sym, cl_ord_id):
            lookups_other.append(cl_ord_id)
            return None

    ok_other = await trader._submit(
        FakeDB(),
        OtherErrClient(),
        _live_settings(auto_leverage=5),
        201,
        "RIVER-USDT-SWAP",
        "long",
        "spjother000000000000000000000001",
        T0,
    )
    assert ok_other is False
    assert len(calls_other) == 1
    assert lookups_other == []
    assert errors == 1

    # 2) Second 51008 fails -> at most ONE retry (total 2 place_order calls).
    calls_twice: list[tuple] = []

    class Always51008Client(OtherErrClient):
        async def place_order(self, *args):
            calls_twice.append(args)
            raise OkxError("51008", "Your available USDT balance is insufficient")

        async def order(self, sym, cl_ord_id):
            return None

    ok_twice = await trader._submit(
        FakeDB(),
        Always51008Client(),
        _live_settings(auto_leverage=5),
        202,
        "RIVER-USDT-SWAP",
        "long",
        "spjtwice000000000000000000000002",
        T0,
    )
    assert ok_twice is False
    assert len(calls_twice) == 2
    assert errors == 2

    # 3) Exit close_position raising 51008 NEVER retries.
    close_calls = 0

    class Exit51008Client:
        async def positions_history(self, sym):
            return []

        async def account_config(self):
            return {"pos_mode": "long_short_mode"}

        async def close_position(self, sym, side):
            nonlocal close_calls
            close_calls += 1
            raise OkxError("51008", "Your available USDT balance is insufficient")

    active_expired = [
        {
            "id": 9,
            "symbol": "RIVER-USDT-SWAP",
            "side": "long",
            "opened_at": T0 - timedelta(hours=50),
            "missing_since": None,
            "close_confirmed_at": None,
            "close_requested_at": None,
            "source": "jev",
        }
    ]
    pos = [
        {
            "inst_id": "RIVER-USDT-SWAP",
            "side": "long",
            "margin_mode": "isolated",
            "size": 10.0,
        }
    ]
    with pytest.raises(OkxError):
        await trader.reconcile(FakeDB(), Exit51008Client(), active_expired, pos, T0)
    assert close_calls == 1


async def test_no_retry_when_first_cl_ord_id_filled_or_retry_below_min_size(
    tmp_path: Path, monkeypatch
):
    trader = executor.AutoTrader(_settings_obj(tmp_path))
    trader.catalog = _catalog("RIVER-USDT-SWAP", lot="1", min_sz="1")
    trader.catalog_until = 9e18
    updates: list[dict] = []
    errors = 0

    async def fake_update(db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)

    class FakeDB:
        async def fetchrow(self, sql, *args):
            if "bn_symbols" in sql:
                sym = args[0]
                return {
                    "symbol": sym,
                    "binance_symbol": sym.replace("-USDT-SWAP", "USDT"),
                    "status": "active",
                    "okx_symbol": sym,
                    "okx_price_mult": 1,
                    "okx_checked_at": T0,
                }
            if "bn_kline_1m" in sql:
                return {"close": Decimal("10"), "time": T0}
            return None

        async def fetchval(self, sql, *args):
            nonlocal errors
            if "consecutive_errors + 1" in sql:
                errors += 1
                return errors
            return None

        async def execute(self, sql, *args):
            return None

    # 1) First clOrdId already filled -> MUST NOT retry (only 1 place_order call)
    # and tracks the filled position cleanly.
    filled_calls: list[tuple] = []

    class AlreadyFilledClient:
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

        async def place_order(self, *args):
            filled_calls.append(args)
            raise OkxError("51008", "Your available USDT balance is insufficient")

        async def order(self, sym, cl_ord_id):
            return {
                "state": "filled",
                "avgPx": "10.0",
                "fillTime": str(int(T0.timestamp() * 1000)),
            }

    ok_filled = await trader._submit(
        FakeDB(),
        AlreadyFilledClient(),
        _live_settings(auto_leverage=5),
        301,
        "RIVER-USDT-SWAP",
        "long",
        "spjfilled00000000000000000000001",
        T0,
    )
    assert ok_filled is True
    assert len(filled_calls) == 1
    assert errors == 0
    assert any(
        u["id"] == 301
        and u.get("status") == "open"
        and u.get("entry_px") == Decimal("10.0")
        for u in updates
    )

    # 2) Initial size=1 (lot=1, minSz=1) -> 95% floors to 0 < minSz -> skipped!
    min_calls: list[tuple] = []

    class MinSizeClient(AlreadyFilledClient):
        async def balance(self):
            return {"total_eq": 50.0, "avail_usdt": 50.0, "upl": 0.0}

        async def place_order(self, *args):
            min_calls.append(args)
            raise OkxError("51008", "Your available USDT balance is insufficient")

        async def order(self, sym, cl_ord_id):
            return None

    ok_min = await trader._submit(
        FakeDB(),
        MinSizeClient(),
        _live_settings(auto_leverage=1),
        302,
        "RIVER-USDT-SWAP",
        "long",
        "spjminsz000000000000000000000002",
        T0,
    )
    assert ok_min is False
    assert len(min_calls) == 1
    assert errors == 0
    assert any(
        u["id"] == 302
        and u.get("status") == "skipped"
        and u.get("skip_reason") == "insufficient_margin"
        for u in updates
    )


async def _noop(val):
    return val
