"""Tests for the fail-closed OKX coin gate, executor mapping, and safety guards."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.binance.symbols import OKX_PRICE_MAX_DIFF
from backend.opportunities.slots import ActiveSlot, filter_jev_candidates
from backend.trading import executor, sizing
from backend.trading.okx_symbol_gate import (
    BINANCE_PRICE_MAX_AGE,
    OKX_MAPPING_MAX_AGE,
    fetch_fresh_binance_1m_close,
    map_tradable_binance_symbols,
    resolve_okx_order_symbol,
)

T0 = datetime(2027, 1, 2, 12, 0, tzinfo=UTC)
SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def _row(
    symbol: str = "SOL-USDT-SWAP",
    *,
    binance_symbol: str | None = None,
    status: str = "active",
    okx_symbol: str | None = "SOL-USDT-SWAP",
    okx_price_mult: int | None = 1,
    okx_checked_at: datetime | None = T0 - timedelta(minutes=20),
) -> dict:
    return {
        "symbol": symbol,
        "binance_symbol": binance_symbol or symbol.replace("-USDT-SWAP", "USDT"),
        "status": status,
        "okx_symbol": okx_symbol,
        "okx_price_mult": okx_price_mult,
        "okx_checked_at": okx_checked_at,
    }


def _inst(
    inst_id: str,
    *,
    state: str = "live",
    ct_val: str = "1",
    lot_sz: str = "1",
    min_sz: str = "1",
    tick_sz: str = "0.01",
    lever: str = "20",
) -> dict:
    return {
        "instId": inst_id,
        "state": state,
        "ctVal": ct_val,
        "lotSz": lot_sz,
        "minSz": min_sz,
        "tickSz": tick_sz,
        "lever": lever,
    }


class _RowDB:
    def __init__(self, row=None, *, exc: Exception | None = None):
        self._row = row
        self._exc = exc

    async def fetchrow(self, sql, *args):
        if self._exc is not None:
            raise self._exc
        return self._row


# --- 1. Every refusal reason in resolve_okx_order_symbol ---


async def test_gate_refuses_every_error_and_unknown_with_distinct_reasons():
    cat = {"SOL-USDT-SWAP": _inst("SOL-USDT-SWAP")}

    # Invalid symbol / invalid now
    r = await resolve_okx_order_symbol(
        _RowDB(_row()), "", catalog=cat, okx_last="100", binance_last="100", now=T0
    )
    assert (r.ok, r.reason) == (False, "invalid_symbol")

    r = await resolve_okx_order_symbol(
        _RowDB(_row()),
        "SOL-USDT-SWAP",
        catalog=cat,
        okx_last="100",
        binance_last="100",
        now="not-a-dt",  # type: ignore[arg-type]
    )
    assert (r.ok, r.reason) == (False, "invalid_now")

    # DB missing fetchrow or raising exception -> db_error
    r = await resolve_okx_order_symbol(
        SimpleNamespace(),
        "SOL-USDT-SWAP",
        catalog=cat,
        okx_last="100",
        binance_last="100",
        now=T0,
    )
    assert (r.ok, r.reason) == (False, "db_error")

    r = await resolve_okx_order_symbol(
        _RowDB(exc=RuntimeError("db down")),
        "SOL-USDT-SWAP",
        catalog=cat,
        okx_last="100",
        binance_last="100",
        now=T0,
    )
    assert (r.ok, r.reason) == (False, "db_error")

    # No row -> no_bn_symbol
    r = await resolve_okx_order_symbol(
        _RowDB(None),
        "SOL-USDT-SWAP",
        catalog=cat,
        okx_last="100",
        binance_last="100",
        now=T0,
    )
    assert (r.ok, r.reason) == (False, "no_bn_symbol")

    # Inactive row -> bn_symbol_inactive
    r = await resolve_okx_order_symbol(
        _RowDB(_row(status="inactive")),
        "SOL-USDT-SWAP",
        catalog=cat,
        okx_last="100",
        binance_last="100",
        now=T0,
    )
    assert (r.ok, r.reason) == (False, "bn_symbol_inactive")

    # okx_symbol null -> not_on_okx (including BB / ON even when OKX lists that name!)
    for trap in ("BB-USDT-SWAP", "ON-USDT-SWAP"):
        trap_cat = {trap: _inst(trap)}
        r = await resolve_okx_order_symbol(
            _RowDB(_row(trap, okx_symbol=None, okx_price_mult=None)),
            trap,
            catalog=trap_cat,
            okx_last="1.0",
            binance_last="1.0",
            now=T0,
        )
        assert (r.ok, r.reason) == (False, "not_on_okx")

    # Stale or missing okx_checked_at (> 3h) -> mapping_stale
    r_none = await resolve_okx_order_symbol(
        _RowDB(_row(okx_checked_at=None)),
        "SOL-USDT-SWAP",
        catalog=cat,
        okx_last="100",
        binance_last="100",
        now=T0,
    )
    assert (r_none.ok, r_none.reason) == (False, "mapping_stale")

    r_old = await resolve_okx_order_symbol(
        _RowDB(_row(okx_checked_at=T0 - OKX_MAPPING_MAX_AGE - timedelta(seconds=1))),
        "SOL-USDT-SWAP",
        catalog=cat,
        okx_last="100",
        binance_last="100",
        now=T0,
    )
    assert (r_old.ok, r_old.reason) == (False, "mapping_stale")

    # Exactly 3h old still passes
    r_edge = await resolve_okx_order_symbol(
        _RowDB(_row(okx_checked_at=T0 - OKX_MAPPING_MAX_AGE)),
        "SOL-USDT-SWAP",
        catalog=cat,
        okx_last="100",
        binance_last="100",
        now=T0,
    )
    assert r_edge.ok is True

    # Invalid multiplier -> invalid_price_mult
    for bad_mult in (None, 0, -1, True, 1.5):
        r = await resolve_okx_order_symbol(
            _RowDB(_row(okx_price_mult=bad_mult)),  # type: ignore[arg-type]
            "SOL-USDT-SWAP",
            catalog=cat,
            okx_last="100",
            binance_last="100",
            now=T0,
        )
        assert (r.ok, r.reason) == (False, "invalid_price_mult")

    # Catalog missing / empty / unreadable -> catalog_unavailable
    class _BrokenCatalog(dict):
        def get(self, key, default=None):
            raise RuntimeError("catalog broken")

    broken = _BrokenCatalog({"SOL-USDT-SWAP": _inst("SOL-USDT-SWAP")})
    for bad_cat in (None, {}, "not-a-dict", broken):
        r = await resolve_okx_order_symbol(
            _RowDB(_row()),
            "SOL-USDT-SWAP",
            catalog=bad_cat,  # type: ignore[arg-type]
            okx_last="100",
            binance_last="100",
            now=T0,
        )
        assert (r.ok, r.reason) == (False, "catalog_unavailable")

    # Not in catalog -> okx_not_in_catalog
    r = await resolve_okx_order_symbol(
        _RowDB(_row()),
        "SOL-USDT-SWAP",
        catalog={"BTC-USDT-SWAP": _inst("BTC-USDT-SWAP")},
        okx_last="100",
        binance_last="100",
        now=T0,
    )
    assert (r.ok, r.reason) == (False, "okx_not_in_catalog")

    # State != live -> okx_not_live
    r = await resolve_okx_order_symbol(
        _RowDB(_row()),
        "SOL-USDT-SWAP",
        catalog={"SOL-USDT-SWAP": _inst("SOL-USDT-SWAP", state="suspend")},
        okx_last="100",
        binance_last="100",
        now=T0,
    )
    assert (r.ok, r.reason) == (False, "okx_not_live")

    # Missing OKX price -> missing_okx_price
    for bad_px in (None, "", 0, -5, "NaN", float("inf")):
        r = await resolve_okx_order_symbol(
            _RowDB(_row()),
            "SOL-USDT-SWAP",
            catalog=cat,
            okx_last=bad_px,
            binance_last="100",
            now=T0,
        )
        assert (r.ok, r.reason) == (False, "missing_okx_price")

    # Missing or stale (> 3 min) Binance price -> missing_binance_price
    for bad_px in (None, "", 0, -1, "NaN"):
        r = await resolve_okx_order_symbol(
            _RowDB(_row()),
            "SOL-USDT-SWAP",
            catalog=cat,
            okx_last="100",
            binance_last=bad_px,
            now=T0,
        )
        assert (r.ok, r.reason) == (False, "missing_binance_price")

    r_stale_bn = await resolve_okx_order_symbol(
        _RowDB(_row()),
        "SOL-USDT-SWAP",
        catalog=cat,
        okx_last="100",
        binance_last="100",
        now=T0,
        binance_price_time=T0 - BINANCE_PRICE_MAX_AGE - timedelta(seconds=1),
    )
    assert (r_stale_bn.ok, r_stale_bn.reason) == (False, "missing_binance_price")

    # Price mismatch above OKX_PRICE_MAX_DIFF (3%) -> price_mismatch
    assert OKX_PRICE_MAX_DIFF == Decimal("0.03")
    r_hi = await resolve_okx_order_symbol(
        _RowDB(_row()),
        "SOL-USDT-SWAP",
        catalog=cat,
        okx_last=Decimal("103.01"),
        binance_last=Decimal("100"),
        now=T0,
    )
    assert (r_hi.ok, r_hi.reason) == (False, "price_mismatch")

    r_lo = await resolve_okx_order_symbol(
        _RowDB(_row()),
        "SOL-USDT-SWAP",
        catalog=cat,
        okx_last=Decimal("96.99"),
        binance_last=Decimal("100"),
        now=T0,
    )
    assert (r_lo.ok, r_lo.reason) == (False, "price_mismatch")

    # At exact 3% boundary -> passes
    r_ok = await resolve_okx_order_symbol(
        _RowDB(_row()),
        "SOL-USDT-SWAP",
        catalog=cat,
        okx_last=Decimal("103.00"),
        binance_last=Decimal("100"),
        now=T0,
    )
    assert (r_ok.ok, r_ok.okx_symbol, r_ok.price_mult) == (True, "SOL-USDT-SWAP", 1)


# --- 2. Renamed coins and 1000x multiplier (both ways) ---


@pytest.mark.parametrize(
    ("bn_sym", "okx_sym"),
    [
        ("RAYSOL-USDT-SWAP", "RAY-USDT-SWAP"),
        ("LUNA2-USDT-SWAP", "LUNA-USDT-SWAP"),
        ("QNT-USDT-SWAP", "QUANT-USDT-SWAP"),
        ("PHAROS-USDT-SWAP", "PROS-USDT-SWAP"),
        ("AIGENSYN-USDT-SWAP", "AI-USDT-SWAP"),
        ("DATAIP-USDT-SWAP", "DATA-USDT-SWAP"),
    ],
)
async def test_gate_handles_all_renamed_coins(bn_sym: str, okx_sym: str):
    cat = {okx_sym: _inst(okx_sym)}
    r = await resolve_okx_order_symbol(
        _RowDB(_row(bn_sym, okx_symbol=okx_sym, okx_price_mult=1)),
        bn_sym,
        catalog=cat,
        okx_last=Decimal("2.50"),
        binance_last=Decimal("2.51"),
        now=T0,
    )
    assert r.ok is True
    assert r.okx_symbol == okx_sym
    assert r.price_mult == 1


async def test_gate_1000x_multiplier_both_directions():
    cat = {"PEPE-USDT-SWAP": _inst("PEPE-USDT-SWAP")}
    pepe_row = _row(
        "1000PEPE-USDT-SWAP", okx_symbol="PEPE-USDT-SWAP", okx_price_mult=1000
    )

    # Correct direction: okx_last * 1000 == binance_last -> passes
    ok_res = await resolve_okx_order_symbol(
        _RowDB(pepe_row),
        "1000PEPE-USDT-SWAP",
        catalog=cat,
        okx_last=Decimal("0.00001500"),
        binance_last=Decimal("0.01500"),
        now=T0,
    )
    assert (ok_res.ok, ok_res.okx_symbol, ok_res.price_mult) == (
        True,
        "PEPE-USDT-SWAP",
        1000,
    )

    # Inverted prices (wrong direction of 1000x) -> refused as price_mismatch
    inv_res = await resolve_okx_order_symbol(
        _RowDB(pepe_row),
        "1000PEPE-USDT-SWAP",
        catalog=cat,
        okx_last=Decimal("0.01500"),
        binance_last=Decimal("0.00001500"),
        now=T0,
    )
    assert (inv_res.ok, inv_res.reason) == (False, "price_mismatch")

    # Wrong mult=1 on 1000PEPE -> refused as price_mismatch
    unscaled = await resolve_okx_order_symbol(
        _RowDB(
            _row("1000PEPE-USDT-SWAP", okx_symbol="PEPE-USDT-SWAP", okx_price_mult=1)
        ),
        "1000PEPE-USDT-SWAP",
        catalog=cat,
        okx_last=Decimal("0.00001500"),
        binance_last=Decimal("0.01500"),
        now=T0,
    )
    assert (unscaled.ok, unscaled.reason) == (False, "price_mismatch")

    # Freshness helper for bn_kline_1m
    px_ok, ts_ok = await fetch_fresh_binance_1m_close(
        _RowDB({"close": Decimal("0.015"), "time": T0 - timedelta(minutes=2)}),
        "1000PEPE-USDT-SWAP",
        now=T0,
    )
    assert px_ok == Decimal("0.015")
    assert ts_ok == T0 - timedelta(minutes=2)

    px_old, _ = await fetch_fresh_binance_1m_close(
        _RowDB({"close": Decimal("0.015"), "time": T0 - timedelta(minutes=4)}),
        "1000PEPE-USDT-SWAP",
        now=T0,
    )
    assert px_old is None


# --- 3. Stateful DB helper simulating real trade_bot_trades SQL predicates ---


class _StatefulTradeDB:
    """In-memory DB for bn_symbols, bn_kline_1m, conflict, cooldown, unique idx."""

    def __init__(
        self,
        *,
        bn_rows: dict[str, dict],
        kline_rows: dict[str, dict],
        trades: list[dict] | None = None,
        conflict_error: Exception | None = None,
        unique_violation_on_symbol_update: bool = False,
    ):
        self.bn_rows = dict(bn_rows)
        self.kline_rows = dict(kline_rows)
        self.trades: list[dict] = [dict(t) for t in (trades or [])]
        self.conflict_error = conflict_error
        self.unique_violation_on_symbol_update = unique_violation_on_symbol_update

    async def fetchrow(self, sql, *args):
        if "bn_symbols" in sql:
            return self.bn_rows.get(args[0])
        if "bn_kline_1m" in sql:
            return self.kline_rows.get(args[0])
        return None

    async def fetch(self, sql, *args):
        if "bn_symbols" in sql:
            return [
                r
                for r in self.bn_rows.values()
                if r.get("status") == "active" and r.get("okx_symbol") is not None
            ]
        return []

    async def fetchval(self, sql, *args):
        if self.conflict_error is not None and (
            "status IN ('pending', 'open')" in sql
            or "status IN ('pending', 'open', 'closed')" in sql
        ):
            raise self.conflict_error
        # ACTIVE_SYMBOL_CONFLICT_ENV: (trade_id, okx_symbol, binance_symbol, env)
        if "AND id <> $1" in sql and "status IN ('pending', 'open')" in sql:
            trade_id, okx_sym, bn_sym, env = args
            for tr in self.trades:
                if (
                    tr["exchange"] == "okx"
                    and tr["env"] == env
                    and tr["id"] != trade_id
                    and tr["status"] in ("pending", "open")
                    and (
                        tr["symbol"] == okx_sym
                        or (
                            tr.get("binance_symbol") is not None
                            and tr["binance_symbol"] == bn_sym
                        )
                    )
                ):
                    return 1
            return None
        # JEV_COOLDOWN_CHECK_PAIR_ENV: (okx_sym, side, since, env, bn_sym, exclude_id)
        if (
            "status IN ('pending', 'open', 'closed')" in sql
            and "created_at > $3" in sql
        ):
            okx_sym, side, since, env, bn_sym, exclude_id = args
            for tr in self.trades:
                if (
                    tr["exchange"] == "okx"
                    and tr["env"] == env
                    and tr.get("source") in ("jev", "rule_top2")
                    and (exclude_id is None or tr["id"] != exclude_id)
                    and tr["side"] == side
                    and tr["status"] in ("pending", "open", "closed")
                    and tr["created_at"] > since
                    and (
                        tr["symbol"] == okx_sym
                        or (
                            tr.get("binance_symbol") is not None
                            and tr["binance_symbol"] == bn_sym
                        )
                    )
                ):
                    return 1
            return None
        return None

    async def execute(self, sql, *args):
        return None


class _FakeOkxClient:
    def __init__(self, *, tickers: dict[str, str], catalog: dict[str, dict]):
        self.tickers = dict(tickers)
        self._catalog = dict(catalog)
        self.calls: list[tuple] = []

    async def instruments(self):
        self.calls.append(("instruments",))
        return list(self._catalog.values())

    async def ticker(self, sym):
        self.calls.append(("ticker", sym))
        return {"last": self.tickers[sym]}

    async def balance(self):
        return {"total_eq": 1000.0, "avail_usdt": 1000.0, "upl": 0.0}

    async def positions(self):
        self.calls.append(("positions",))
        return []

    async def account_config(self):
        return {"pos_mode": "long_short_mode"}

    async def set_leverage(self, sym, pos_side=None, lever=1):
        self.calls.append(("set_leverage", sym, pos_side, lever))
        return {}

    async def place_order(self, sym, order_side, pos_side, size, cl_ord_id, tp, sl):
        self.calls.append(("place_order", sym, order_side, pos_side, size, tp, sl))
        return {"ordId": "ok-1"}

    async def order(self, sym, cl_ord_id):
        self.calls.append(("order", sym, cl_ord_id))
        return None

    async def close_position(self, sym, side):
        self.calls.append(("close_position", sym, side))
        return {}

    async def positions_history(self, sym):
        self.calls.append(("positions_history", sym))
        return []


class _UniqueViolation(Exception):
    sqlstate = "23505"


# --- 4. Executor _submit: 1000PEPE scaling, OKX inst & binance_symbol saved ---


async def test_executor_submit_1000pepe_scales_prices_and_preserves_bn_symbol(
    monkeypatch,
):
    pepe_inst = _inst(
        "PEPE-USDT-SWAP",
        ct_val="10000000",  # 10M PEPE per contract (~150 USDT at 0.000015)
        lot_sz="1",
        min_sz="1",
        tick_sz="0.0000001",
    )
    client = _FakeOkxClient(
        tickers={"PEPE-USDT-SWAP": "0.0000150"},
        catalog={"PEPE-USDT-SWAP": pepe_inst},
    )
    db = _StatefulTradeDB(
        bn_rows={
            "1000PEPE-USDT-SWAP": _row(
                "1000PEPE-USDT-SWAP",
                okx_symbol="PEPE-USDT-SWAP",
                okx_price_mult=1000,
            )
        },
        kline_rows={
            "1000PEPE-USDT-SWAP": {
                "close": Decimal("0.01500"),
                "time": T0 - timedelta(minutes=1),
            }
        },
    )
    updates: list[dict] = []

    async def fake_update(_db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)
    trader = executor.AutoTrader(SimpleNamespace(is_binance_venue=False))

    # Binance ref_high=0.0165 -> OKX 0.0000165;
    # tp=0.01350004 -> OKX 0.00001350004 -> ceil 0.0000136;
    # sl=0.01620001 -> OKX 0.00001620001 -> ceil 0.0000163 (short stop rounds UP).
    ok = await trader._submit(
        db,
        client,
        {"short_leverage": 4, "jev_max_positions": 5, "cooldown_hours": 24},
        501,
        "1000PEPE-USDT-SWAP",
        "short",
        "spjpepe0000000000000000000000001",
        T0,
        ref_high=Decimal("0.0165"),
        tp_px=Decimal("0.01350004"),
        sl_px=Decimal("0.01620001"),
    )
    assert ok is True
    # Every exchange call used PEPE-USDT-SWAP, never 1000PEPE-USDT-SWAP
    assert ("ticker", "PEPE-USDT-SWAP") in client.calls
    assert ("set_leverage", "PEPE-USDT-SWAP", "short", 4) in client.calls
    place_calls = [c for c in client.calls if c[0] == "place_order"]
    assert len(place_calls) == 1
    _, sym, order_side, pos_side, size, tp, sl = place_calls[0]
    assert (sym, order_side, pos_side) == ("PEPE-USDT-SWAP", "sell", "short")
    # notional = (1000/5)*4 = 800; 1 ct = 0.000015*10_000_000 = 150 USDT -> 5 cts
    assert size == Decimal("5")
    assert tp == Decimal("0.0000136")
    assert sl == Decimal("0.0000163")
    # Preserved Binance symbol and multiplier alongside OKX symbol
    saved_meta = [u for u in updates if "binance_symbol" in u]
    assert len(saved_meta) == 1
    assert saved_meta[0]["symbol"] == "PEPE-USDT-SWAP"
    assert saved_meta[0]["binance_symbol"] == "1000PEPE-USDT-SWAP"
    assert saved_meta[0]["okx_price_mult"] == 1000


# --- 5. Given sl_px / tp_px tick rounding & wrong-side refusals ---


def test_sizing_round_stop_and_target_prices():
    tick = Decimal("0.01")
    px = Decimal("10.00")
    # Short: stop rounds UP, must be > px; target rounds UP (safe side), must be < px
    assert sizing.round_stop_price(Decimal("10.001"), px, tick, "short") == Decimal(
        "10.01"
    )
    assert sizing.round_stop_price(Decimal("10.00"), px, tick, "short") is None
    assert sizing.round_stop_price(Decimal("9.50"), px, tick, "short") is None
    assert sizing.round_target_price(Decimal("9.001"), px, tick, "short") == Decimal(
        "9.01"
    )
    assert sizing.round_target_price(Decimal("10.00"), px, tick, "short") is None
    assert sizing.round_target_price(Decimal("10.50"), px, tick, "short") is None

    # Long: stop rounds DOWN, must be < px; target rounds DOWN (safe side), must be > px
    assert sizing.round_stop_price(Decimal("9.999"), px, tick, "long") == Decimal(
        "9.99"
    )
    assert sizing.round_stop_price(Decimal("10.00"), px, tick, "long") is None
    assert sizing.round_stop_price(Decimal("10.50"), px, tick, "long") is None
    assert sizing.round_target_price(Decimal("11.009"), px, tick, "long") == Decimal(
        "11.00"
    )
    assert sizing.round_target_price(Decimal("10.00"), px, tick, "long") is None
    assert sizing.round_target_price(Decimal("9.50"), px, tick, "long") is None


async def test_executor_submit_refuses_wrong_side_sl_and_tp_without_sending(
    monkeypatch,
):
    client = _FakeOkxClient(
        tickers={"SOL-USDT-SWAP": "10.00"},
        catalog={"SOL-USDT-SWAP": _inst("SOL-USDT-SWAP")},
    )
    db = _StatefulTradeDB(
        bn_rows={"SOL-USDT-SWAP": _row("SOL-USDT-SWAP", okx_symbol="SOL-USDT-SWAP")},
        kline_rows={"SOL-USDT-SWAP": {"close": Decimal("10.00"), "time": T0}},
    )
    updates: list[dict] = []

    async def fake_update(_db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)
    trader = executor.AutoTrader(SimpleNamespace(is_binance_venue=False))

    ok_bad_sl = await trader._submit(
        db,
        client,
        {"short_leverage": 4},
        601,
        "SOL-USDT-SWAP",
        "short",
        "spjbadsl000000000000000000000001",
        T0,
        sl_px=Decimal("9.90"),  # wrong side for short!
    )
    ok_bad_tp = await trader._submit(
        db,
        client,
        {"long_leverage": 4},
        602,
        "SOL-USDT-SWAP",
        "long",
        "spjbadtp000000000000000000000002",
        T0,
        tp_px=Decimal("9.90"),  # wrong side for long!
    )
    assert (ok_bad_sl, ok_bad_tp) == (False, False)
    assert not any(c[0] in ("set_leverage", "place_order") for c in client.calls)
    assert any(u["id"] == 601 and u.get("skip_reason") == "invalid_sl" for u in updates)
    assert any(u["id"] == 602 and u.get("skip_reason") == "invalid_tp" for u in updates)


# --- 6. Cooldown (excludes own row), conflicts, fail-closed, unique race ---


async def test_cooldown_excludes_own_pending_row_and_refuses_older_closed_trade(
    monkeypatch,
):
    client = _FakeOkxClient(
        tickers={"SOL-USDT-SWAP": "10.00"},
        catalog={"SOL-USDT-SWAP": _inst("SOL-USDT-SWAP")},
    )
    own_row = {
        "id": 701,
        "exchange": "okx",
        "env": "live",
        "source": "jev",
        "symbol": "SOL-USDT-SWAP",
        "binance_symbol": None,
        "side": "long",
        "status": "pending",
        "created_at": T0,
    }
    db_own_only = _StatefulTradeDB(
        bn_rows={"SOL-USDT-SWAP": _row("SOL-USDT-SWAP", okx_symbol="SOL-USDT-SWAP")},
        kline_rows={"SOL-USDT-SWAP": {"close": Decimal("10.00"), "time": T0}},
        trades=[own_row],
    )
    updates: list[dict] = []

    async def fake_update(_db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)
    trader = executor.AutoTrader(SimpleNamespace(is_binance_venue=False))

    # 1) Own pending row present -> order ALLOWED (must NOT hit cooldown on itself!)
    ok_self = await trader._submit(
        db_own_only,
        client,
        {"long_leverage": 2, "cooldown_hours": 24},
        701,
        "SOL-USDT-SWAP",
        "long",
        "spjown00000000000000000000000001",
        T0,
    )
    assert ok_self is True
    assert any(c[0] == "place_order" for c in client.calls)

    # 2) Older closed trade inside 24h cooldown -> REFUSED as 'cooldown'
    client2 = _FakeOkxClient(
        tickers={"SOL-USDT-SWAP": "10.00"},
        catalog={"SOL-USDT-SWAP": _inst("SOL-USDT-SWAP")},
    )
    older_closed = {
        "id": 650,
        "exchange": "okx",
        "env": "live",
        "source": "jev",
        "symbol": "SOL-USDT-SWAP",
        "binance_symbol": "SOL-USDT-SWAP",
        "side": "long",
        "status": "closed",
        "created_at": T0 - timedelta(hours=2),
    }
    db_cooldown = _StatefulTradeDB(
        bn_rows={"SOL-USDT-SWAP": _row("SOL-USDT-SWAP", okx_symbol="SOL-USDT-SWAP")},
        kline_rows={"SOL-USDT-SWAP": {"close": Decimal("10.00"), "time": T0}},
        trades=[older_closed, own_row],
    )
    ok_cd = await trader._submit(
        db_cooldown,
        client2,
        {"long_leverage": 2, "cooldown_hours": 24},
        701,
        "SOL-USDT-SWAP",
        "long",
        "spjcd000000000000000000000000002",
        T0,
    )
    assert ok_cd is False
    assert not any(c[0] in ("set_leverage", "place_order") for c in client2.calls)
    assert any(u["id"] == 701 and u.get("skip_reason") == "cooldown" for u in updates)

    # 3) Namespace separation (BB/ON trap): existing OKX trade on BB-USDT-SWAP
    #    must NOT block a Binance coin BB-USDT-SWAP mapped to OTHER-USDT-SWAP.
    bb_okx_trade = {
        "id": 750,
        "exchange": "okx",
        "env": "live",
        "source": "jev",
        "symbol": "BB-USDT-SWAP",
        "binance_symbol": None,
        "side": "long",
        "status": "open",
        "created_at": T0 - timedelta(minutes=10),
    }
    db_bb = _StatefulTradeDB(
        bn_rows={
            "BB-USDT-SWAP": _row(
                "BB-USDT-SWAP", okx_symbol="OTHER-USDT-SWAP", okx_price_mult=1
            )
        },
        kline_rows={"BB-USDT-SWAP": {"close": Decimal("10.00"), "time": T0}},
        trades=[bb_okx_trade],
    )
    client_bb = _FakeOkxClient(
        tickers={"OTHER-USDT-SWAP": "10.00"},
        catalog={"OTHER-USDT-SWAP": _inst("OTHER-USDT-SWAP")},
    )
    trader_bb = executor.AutoTrader(SimpleNamespace(is_binance_venue=False))
    ok_bb_mapped = await trader_bb._submit(
        db_bb,
        client_bb,
        {"long_leverage": 2, "cooldown_hours": 24},
        751,
        "BB-USDT-SWAP",
        "long",
        "spjbb000000000000000000000000003",
        T0,
    )
    assert ok_bb_mapped is True
    assert any(
        c[0] == "place_order" and c[1] == "OTHER-USDT-SWAP" for c in client_bb.calls
    )


async def test_conflict_check_fail_closed_and_same_okx_coin_dedup_and_unique_race(
    monkeypatch,
):
    pepe_cat = {"PEPE-USDT-SWAP": _inst("PEPE-USDT-SWAP", tick_sz="0.0000001")}
    bn_rows = {
        "1000PEPE-USDT-SWAP": _row(
            "1000PEPE-USDT-SWAP", okx_symbol="PEPE-USDT-SWAP", okx_price_mult=1000
        ),
        "ALTPEPE-USDT-SWAP": _row(
            "ALTPEPE-USDT-SWAP", okx_symbol="PEPE-USDT-SWAP", okx_price_mult=1000
        ),
    }
    kline_rows = {
        "1000PEPE-USDT-SWAP": {"close": Decimal("0.015"), "time": T0},
        "ALTPEPE-USDT-SWAP": {"close": Decimal("0.015"), "time": T0},
    }
    updates: list[dict] = []

    async def fake_update(_db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)
    trader = executor.AutoTrader(SimpleNamespace(is_binance_venue=False))

    # 1) DB error in conflict check -> fail closed with 'conflict_check_failed'
    client1 = _FakeOkxClient(tickers={"PEPE-USDT-SWAP": "0.000015"}, catalog=pepe_cat)
    db_err = _StatefulTradeDB(
        bn_rows=bn_rows,
        kline_rows=kline_rows,
        conflict_error=RuntimeError("db timeout"),
    )
    ok_err = await trader._submit(
        db_err,
        client1,
        {"long_leverage": 2},
        801,
        "1000PEPE-USDT-SWAP",
        "long",
        "spjerr00000000000000000000000001",
        T0,
    )
    assert ok_err is False
    assert not any(c[0] in ("set_leverage", "place_order") for c in client1.calls)
    assert any(
        u["id"] == 801 and u.get("skip_reason") == "conflict_check_failed"
        for u in updates
    )

    # 2) Open PEPE trade blocks second 1000PEPE AND another coin mapped to PEPE
    existing_open = {
        "id": 800,
        "exchange": "okx",
        "env": "live",
        "source": "jev",
        "symbol": "PEPE-USDT-SWAP",
        "binance_symbol": "1000PEPE-USDT-SWAP",
        "side": "long",
        "status": "open",
        "created_at": T0 - timedelta(hours=1),
    }
    db_open = _StatefulTradeDB(
        bn_rows=bn_rows, kline_rows=kline_rows, trades=[existing_open]
    )
    for tid, bn_sym in ((802, "1000PEPE-USDT-SWAP"), (803, "ALTPEPE-USDT-SWAP")):
        c = _FakeOkxClient(tickers={"PEPE-USDT-SWAP": "0.000015"}, catalog=pepe_cat)
        ok_dup = await trader._submit(
            db_open,
            c,
            {"long_leverage": 2},
            tid,
            bn_sym,
            "long",
            f"spjdup{tid:026d}",
            T0,
        )
        assert ok_dup is False
        assert not any(call[0] in ("set_leverage", "place_order") for call in c.calls)
        assert any(
            u["id"] == tid and u.get("skip_reason") == "already_open" for u in updates
        )

    # 3) Concurrent race: two signals mapped to PEPE, second hits unique index
    active_okx: set[str] = set()
    race_updates: list[dict] = []

    async def race_update(_db, trade_id, **fields):
        if "symbol" in fields:
            if fields["symbol"] in active_okx:
                raise _UniqueViolation("duplicate active okx symbol")
            active_okx.add(fields["symbol"])
        race_updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", race_update)
    db_race = _StatefulTradeDB(bn_rows=bn_rows, kline_rows=kline_rows)
    c_win = _FakeOkxClient(tickers={"PEPE-USDT-SWAP": "0.000015"}, catalog=pepe_cat)
    c_lose = _FakeOkxClient(tickers={"PEPE-USDT-SWAP": "0.000015"}, catalog=pepe_cat)

    ok_win = await trader._submit(
        db_race,
        c_win,
        {"long_leverage": 2},
        810,
        "1000PEPE-USDT-SWAP",
        "long",
        "spjwin00000000000000000000000001",
        T0,
    )
    ok_lose = await trader._submit(
        db_race,
        c_lose,
        {"long_leverage": 2},
        811,
        "ALTPEPE-USDT-SWAP",
        "long",
        "spjlose0000000000000000000000002",
        T0,
    )
    assert ok_win is True
    assert ok_lose is False
    assert any(call[0] == "place_order" for call in c_win.calls)
    assert not any(call[0] in ("set_leverage", "place_order") for call in c_lose.calls)
    assert any(
        u["id"] == 811 and u.get("skip_reason") == "already_open" for u in race_updates
    )


# --- 7. Closing / reconciling NOT blocked by gate or empty tradable_symbols ---


async def test_closing_and_reconciling_not_blocked_and_empty_tradable_only_stops_open(
    monkeypatch,
):
    trader = executor.AutoTrader(SimpleNamespace(is_binance_venue=False))
    updates: list[dict] = []

    async def fake_update(_db, trade_id, **fields):
        updates.append({"id": trade_id, **fields})

    monkeypatch.setattr(executor, "_update", fake_update)

    # DB has NO bn_symbols row for BB-USDT-SWAP (gate would refuse opening!)
    db = _StatefulTradeDB(bn_rows={}, kline_rows={})
    client = _FakeOkxClient(tickers={}, catalog={})

    # 1) Expired open trade on BB-USDT-SWAP still closes cleanly through reconcile
    expired_trade = {
        "id": 901,
        "symbol": "BB-USDT-SWAP",
        "side": "short",
        "opened_at": T0 - timedelta(hours=50),
        "missing_since": None,
        "close_confirmed_at": None,
        "close_requested_at": None,
        "source": "jev",
    }
    fresh_trade = {
        "id": 902,
        "symbol": "PEPE-USDT-SWAP",
        "side": "short",
        "opened_at": T0 - timedelta(hours=1),
        "missing_since": None,
        "close_confirmed_at": None,
        "close_requested_at": None,
        "source": "jev",
    }
    open_positions = [
        {
            "inst_id": "BB-USDT-SWAP",
            "side": "short",
            "margin_mode": "isolated",
            "size": 10.0,
        },
        {
            "inst_id": "PEPE-USDT-SWAP",
            "side": "short",
            "margin_mode": "isolated",
            "size": 5.0,
        },
    ]

    # Empty tradable_symbols blocks NEW openings in filter_jev_candidates...
    slots = [
        ActiveSlot(
            event_id=1,
            slot_index=0,
            symbol="1000PEPE-USDT-SWAP",
            direction="short",
            entered_at=T0,
            enter_reason="test",
            rule_tier=1,
            rule_sources=["t4"],
            rule_tags=["T4"],
            strength=1.0,
            price_at_enter=0.015,
            current_price=0.015,
            snapshot={},
        ),
        ActiveSlot(
            event_id=2,
            slot_index=1,
            symbol="BB-USDT-SWAP",
            direction="short",
            entered_at=T0,
            enter_reason="test",
            rule_tier=1,
            rule_sources=["t4"],
            rule_tags=["T4"],
            strength=1.0,
            price_at_enter=1.0,
            current_price=1.0,
            snapshot={},
        ),
    ]
    cands, visible, not_listed = filter_jev_candidates(
        slots,
        set(),  # empty fail-closed tradable set
        okx_mapping={"1000PEPE-USDT-SWAP": "PEPE-USDT-SWAP"},
    )
    assert cands == []
    assert visible == set()
    assert not_listed == {"1000PEPE-USDT-SWAP", "BB-USDT-SWAP"}

    # Non-empty tradable with mapping: 1000PEPE passes via PEPE, BB rejected
    cands_ok, _, not_listed_ok = filter_jev_candidates(
        slots,
        {"PEPE-USDT-SWAP", "BB-USDT-SWAP"},
        okx_mapping={"1000PEPE-USDT-SWAP": "PEPE-USDT-SWAP"},
    )
    assert [s.symbol for s in cands_ok] == ["1000PEPE-USDT-SWAP"]
    assert not_listed_ok == {"BB-USDT-SWAP"}

    # ...and mapping check works through bn_symbols (never by raw name!)
    mapped_db = _StatefulTradeDB(
        bn_rows={
            "1000PEPE-USDT-SWAP": _row(
                "1000PEPE-USDT-SWAP", okx_symbol="PEPE-USDT-SWAP", okx_price_mult=1000
            ),
            "BB-USDT-SWAP": _row("BB-USDT-SWAP", okx_symbol=None, okx_price_mult=None),
        },
        kline_rows={},
    )
    okx_map = await map_tradable_binance_symbols(
        mapped_db, {"PEPE-USDT-SWAP", "BB-USDT-SWAP"}, now=T0
    )
    assert okx_map == {"1000PEPE-USDT-SWAP": "PEPE-USDT-SWAP"}
    assert "BB-USDT-SWAP" not in okx_map

    # ...while reconcile STILL closes expired BB and NEVER touches fresh PEPE!
    await trader.reconcile(db, client, [expired_trade, fresh_trade], open_positions, T0)
    assert ("close_position", "BB-USDT-SWAP", "short") in client.calls
    assert not any(
        c[0] == "close_position" and c[1] == "PEPE-USDT-SWAP" for c in client.calls
    )
    assert not any(u["id"] == 902 for u in updates)


def test_okx_coin_gate_migration_verbatim_in_init_db_and_ci():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_okx_coin_gate.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_okx_coin_gate.sql").read_text().strip()
    ci_backend = (SCRIPTS.parent / "ci" / "backend.sh").read_text()
    assert migration in init_db
    assert "ADD COLUMN IF NOT EXISTS binance_symbol TEXT" in migration
    assert "ADD COLUMN IF NOT EXISTS okx_price_mult INTEGER" in migration
    assert "idx_trade_bot_trades_one_active_okx_symbol" in migration
    assert "RAISE EXCEPTION" in migration
    assert "DROP COLUMN IF EXISTS binance_symbol" in rollback
    assert "DROP COLUMN IF EXISTS okx_price_mult" in rollback
    assert "DROP INDEX IF EXISTS idx_trade_bot_trades_one_active_okx_symbol" in rollback
    assert "migrate_okx_coin_gate" in ci_backend
