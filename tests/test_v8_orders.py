"""Unit and fake-OKX integration tests for the V8 automated OKX order engine."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from pydantic import SecretStr

from backend.config.key_store import KeyStore
from backend.exchange.key_store import ExchangeKeyStore, SavedExchangeKeys
from backend.exchange.okx_client import OkxError, OkxUnavailable
from backend.trading import v8_orders, v8_orders_main
from backend.trading.v8_orders import (
    BACKOFF_SCHEDULE_SECONDS,
    DEFAULT_MMR,
    ORDERS_HEARTBEAT_REDIS_KEY,
    V8OrderRunner,
    compute_v8_disaster_stop_okx,
    compute_v8_effective_leverage,
    find_covering_stop_algo,
    is_liq_beyond_stop_short,
    select_position_tier,
    v8_close_cl_ord_id,
    v8_entry_cl_ord_id,
    v8_stop_cl_ord_id,
)

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
T0 = datetime(2027, 1, 2, 12, 0, 0, tzinfo=UTC)


def _save_okx_live_key(tmp_path: Path, *, uid: str = "777001") -> KeyStore:
    ks = KeyStore(tmp_path)
    ExchangeKeyStore(ks).save(
        "okx",
        "live",
        SavedExchangeKeys(
            keys={
                "api_key": SecretStr("k-v8-fake"),
                "secret_key": SecretStr("s-v8-fake"),
                "passphrase": SecretStr("p-v8-fake"),
            },
            perm="read_only,trade",
            ip="198.51.100.7",
            label="v8-test",
            uid=uid,
            saved_at=T0 - timedelta(hours=1),
        ),
    )
    return ks


def _settings(tmp_path: Path, ks: KeyStore):
    return SimpleNamespace(
        ai_store=lambda: ks,
        okx_rest_url="https://okx.invalid",
        venue="binance",
        is_binance_venue=True,
    )


def _healthy_book(px: Decimal, sz: Decimal = Decimal("100000")) -> dict[str, Any]:
    bid = px * Decimal("0.9995")
    ask = px * Decimal("1.0005")
    return {
        "bids": [(bid, sz), (bid * Decimal("0.999"), sz)],
        "asks": [(ask, sz), (ask * Decimal("1.001"), sz)],
    }


class _FakeOkx:
    """In-memory fake OKX client recording every call (zero network)."""

    def __init__(
        self,
        *,
        pos_mode: str = "long_short_mode",
        uid: str = "777001",
        on_call: Any = None,
    ):
        self.pos_mode = pos_mode
        self.uid = uid
        self._on_call = on_call
        self.perm = "read_only,trade"
        self.ip = "198.51.100.7"
        self.avail_usdt = 1000.0
        self.catalog: list[dict[str, Any]] = [
            {
                "instId": "SOL-USDT-SWAP",
                "state": "live",
                "ctType": "linear",
                "settleCcy": "USDT",
                "ctValCcy": "SOL",
                "ctVal": "1",
                "lotSz": "1",
                "minSz": "1",
                "tickSz": "0.01",
                "lever": "20",
            },
            {
                "instId": "PEPE-USDT-SWAP",
                "state": "live",
                "ctType": "linear",
                "settleCcy": "USDT",
                "ctValCcy": "PEPE",
                "ctVal": "10000000",
                "lotSz": "1",
                "minSz": "1",
                "tickSz": "0.00000001",
                "lever": "20",
            },
            {
                "instId": "DOGE-USDT-SWAP",
                "state": "live",
                "ctType": "linear",
                "settleCcy": "USDT",
                "ctValCcy": "DOGE",
                "ctVal": "100",
                "lotSz": "1",
                "minSz": "1",
                "tickSz": "0.0001",
                "lever": "20",
            },
        ]
        self.tickers: dict[str, dict[str, str]] = {
            "SOL-USDT-SWAP": {"last": "100.0"},
            "PEPE-USDT-SWAP": {"last": "0.00001000"},
            "DOGE-USDT-SWAP": {"last": "0.2000"},
        }
        self.marks: dict[str, dict[str, str]] = {
            "SOL-USDT-SWAP": {"markPx": "100.0"},
            "PEPE-USDT-SWAP": {"markPx": "0.00001000"},
            "DOGE-USDT-SWAP": {"markPx": "0.2000"},
        }
        self.books_map: dict[str, dict[str, Any] | None] = {
            "SOL-USDT-SWAP": _healthy_book(Decimal("100.0")),
            "PEPE-USDT-SWAP": _healthy_book(Decimal("0.00001000")),
            "DOGE-USDT-SWAP": _healthy_book(Decimal("0.2000")),
        }
        self.tiers: dict[str, list[dict[str, str]]] = {
            "SOL-USDT-SWAP": [
                {
                    "tier": "1",
                    "minSz": "0",
                    "maxSz": "15000",
                    "mmr": "0.02",
                    "maxLever": "10",
                },
                {
                    "tier": "2",
                    "minSz": "15001",
                    "maxSz": "30000",
                    "mmr": "0.04",
                    "maxLever": "8",
                },
            ],
            "PEPE-USDT-SWAP": [
                {
                    "tier": "1",
                    "minSz": "0",
                    "maxSz": "50000",
                    "mmr": "0.02",
                    "maxLever": "10",
                }
            ],
            "DOGE-USDT-SWAP": [
                {
                    "tier": "1",
                    "minSz": "0",
                    "maxSz": "50000",
                    "mmr": "0.02",
                    "maxLever": "10",
                }
            ],
        }
        self.positions_list: list[dict[str, Any]] = []
        self.raw_pending: list[dict[str, Any]] = []
        self.algos: list[dict[str, Any]] = []
        self.orders_by_cl: dict[str, dict[str, Any]] = {}
        self.orders_by_id: dict[str, dict[str, Any]] = {}
        self.history: list[dict[str, Any]] = []
        self.algo_hist: list[dict[str, Any]] = []

        self.calls: list[tuple[str, Any]] = []
        self.positions_exc: Exception | None = None
        self.algos_exc: Exception | None = None
        self.algo_history_exc: Exception | None = None
        self.instruments_exc: Exception | None = None
        self.account_config_exc: Exception | None = None
        self.books_exc: Exception | None = None
        self.set_leverage_exc: Exception | None = None
        self.set_leverage_response_override: Any = None
        self.cancel_algos_exc: Exception | None = None
        self.place_order_exc: Exception | None = None
        self.close_order_exc: Exception | None = None
        self.auto_fill_on_place: bool = True
        self.close_fill_cap: Decimal | None = None
        self.default_liq_px: float | None = 150.0
        self._ord_seq = 0

    def _record(self, name: str, payload: Any) -> None:
        if self._on_call is not None:
            self._on_call(name, payload)
        self.calls.append((name, payload))

    async def account_config(self) -> dict[str, Any]:
        self._record("account_config", None)
        if self.account_config_exc is not None:
            raise self.account_config_exc
        return {
            "uid": self.uid,
            "acct_lv": "2",
            "pos_mode": self.pos_mode,
            "perm": self.perm,
            "ip": self.ip,
            "label": "v8-test",
        }

    async def instruments(self) -> list[dict[str, Any]]:
        self._record("instruments", None)
        if self.instruments_exc is not None:
            raise self.instruments_exc
        return list(self.catalog)

    async def positions(self) -> list[dict[str, Any]]:
        self._record("positions", None)
        if self.positions_exc is not None:
            raise self.positions_exc
        return [dict(p) for p in self.positions_list]

    async def raw_pending_orders(self) -> list[dict[str, Any]]:
        self._record("raw_pending_orders", None)
        return [dict(o) for o in self.raw_pending]

    async def pending_algo_orders(
        self, inst_id=None, *, ord_type: str = "conditional"
    ) -> list[dict[str, Any]]:
        self._record("pending_algo_orders", (inst_id, ord_type))
        if self.algos_exc is not None:
            raise self.algos_exc
        if ord_type != "conditional":
            return []
        return [
            dict(a) for a in self.algos if inst_id is None or a.get("instId") == inst_id
        ]

    async def balance(self) -> dict[str, Any]:
        self._record("balance", None)
        return {
            "total_eq": self.avail_usdt,
            "avail_usdt": self.avail_usdt,
            "upl": 0.0,
        }

    async def ticker(self, inst_id: str) -> dict[str, str]:
        self._record("ticker", inst_id)
        return dict(self.tickers[inst_id])

    async def mark_price(self, inst_id: str) -> dict[str, str]:
        self._record("mark_price", inst_id)
        return dict(self.marks[inst_id])

    async def books(self, inst_id: str, sz: int = 50) -> dict[str, Any]:
        self._record("books", (inst_id, sz))
        if self.books_exc is not None:
            raise self.books_exc
        book = self.books_map.get(inst_id)
        if book is None:
            raise OkxUnavailable("book unavailable")
        return book

    async def position_tiers(
        self, inst_id: str, *, td_mode: str = "isolated"
    ) -> list[dict[str, str]]:
        self._record("position_tiers", (inst_id, td_mode))
        return list(self.tiers.get(inst_id, []))

    async def set_leverage(
        self, inst_id: str, pos_side: str | None = None, lever: int = 1
    ) -> list[dict[str, Any]]:
        self._record("set_leverage", (inst_id, pos_side, lever))
        if self.set_leverage_exc is not None:
            raise self.set_leverage_exc
        if self.set_leverage_response_override is not None:
            return self.set_leverage_response_override
        row: dict[str, Any] = {"instId": inst_id, "lever": str(lever)}
        if pos_side is not None:
            row["posSide"] = pos_side
        return [row]

    async def place_order(
        self,
        inst_id: str,
        side: str,
        pos_side: str | None,
        size: Decimal,
        cl_ord_id: str,
        tp: Decimal | None,
        sl: Decimal,
        *,
        sl_trigger_px_type: str = "last",
        attach_algo_cl_ord_id: str | None = None,
    ) -> dict[str, Any]:
        self._record(
            "place_order",
            {
                "inst_id": inst_id,
                "side": side,
                "pos_side": pos_side,
                "size": size,
                "cl_ord_id": cl_ord_id,
                "tp": tp,
                "sl": sl,
                "sl_trigger_px_type": sl_trigger_px_type,
                "attach_algo_cl_ord_id": attach_algo_cl_ord_id,
            },
        )
        if self.place_order_exc is not None:
            raise self.place_order_exc
        self._ord_seq += 1
        ord_id = str(90000 + self._ord_seq)
        algo_id = str(80000 + self._ord_seq)
        px = self.tickers[inst_id]["last"]
        if self.auto_fill_on_place:
            rec = {
                "ordId": ord_id,
                "clOrdId": cl_ord_id,
                "instId": inst_id,
                "state": "filled",
                "sz": str(size),
                "accFillSz": str(size),
                "avgPx": px,
                "attachAlgoOrds": [{"attachAlgoId": algo_id}],
            }
            self.orders_by_cl[cl_ord_id] = rec
            self.orders_by_id[ord_id] = rec
            self.positions_list.append(
                {
                    "inst_id": inst_id,
                    "side": "short",
                    "margin_mode": "isolated",
                    "size": float(size),
                    "avg_px": float(px),
                    "mark_px": float(self.marks[inst_id]["markPx"]),
                    "liq_px": self.default_liq_px,
                    "upl": 0.0,
                }
            )
            self.algos.append(
                {
                    "algoId": algo_id,
                    "algoClOrdId": attach_algo_cl_ord_id,
                    "instId": inst_id,
                    "side": "buy",
                    "slOrdPx": "-1",
                    "slTriggerPx": str(sl),
                    "sz": str(size),
                    "state": "live",
                }
            )
        return {"ordId": ord_id, "clOrdId": cl_ord_id}

    async def order(
        self, inst_id: str, cl_ord_id: str | None = None, *, ord_id: str | None = None
    ) -> dict[str, Any] | None:
        self._record("order", (inst_id, cl_ord_id, ord_id))
        if ord_id is not None:
            return self.orders_by_id.get(ord_id)
        if cl_ord_id is not None:
            return self.orders_by_cl.get(cl_ord_id)
        return None

    async def place_market_close(
        self,
        inst_id: str,
        side: str,
        pos_side: str | None,
        size: Decimal,
        cl_ord_id: str,
        *,
        reduce_only: bool = False,
    ) -> dict[str, Any]:
        self._record(
            "place_market_close",
            {
                "inst_id": inst_id,
                "side": side,
                "pos_side": pos_side,
                "size": size,
                "cl_ord_id": cl_ord_id,
                "reduce_only": reduce_only,
            },
        )
        if self.close_order_exc is not None:
            raise self.close_order_exc
        if cl_ord_id in self.orders_by_cl:
            raise OkxError("51016", "Duplicate clOrdId")
        actual_fill = (
            min(size, self.close_fill_cap) if self.close_fill_cap is not None else size
        )
        self._ord_seq += 1
        ord_id = str(70000 + self._ord_seq)
        rec = {
            "ordId": ord_id,
            "clOrdId": cl_ord_id,
            "instId": inst_id,
            "state": "filled" if actual_fill == size else "canceled",
            "sz": str(size),
            "accFillSz": str(actual_fill),
            "avgPx": self.tickers[inst_id]["last"],
        }
        self.orders_by_cl[cl_ord_id] = rec
        self.orders_by_id[ord_id] = rec

        remaining: list[dict[str, Any]] = []
        for pos in self.positions_list:
            if (
                pos.get("inst_id") == inst_id
                and pos.get("side") == "short"
                and pos.get("margin_mode") == "isolated"
            ):
                new_sz = Decimal(str(pos["size"])) - actual_fill
                if new_sz > 0:
                    updated = dict(pos)
                    updated["size"] = float(new_sz)
                    remaining.append(updated)
            else:
                remaining.append(pos)
        self.positions_list = remaining
        return {"ordId": ord_id, "clOrdId": cl_ord_id}

    async def cancel_order(
        self,
        inst_id: str,
        *,
        cl_ord_id: str | None = None,
        ord_id: str | None = None,
    ) -> dict[str, Any] | None:
        self._record("cancel_order", (inst_id, cl_ord_id, ord_id))
        rec = (
            self.orders_by_id.get(ord_id)
            if ord_id is not None
            else self.orders_by_cl.get(cl_ord_id or "")
        )
        if rec is not None:
            rec["state"] = "canceled"
        return {"ordId": ord_id or "", "clOrdId": cl_ord_id or ""}

    async def cancel_algos(self, algos: list[dict[str, str]]) -> list[dict[str, Any]]:
        self._record("cancel_algos", list(algos))
        if self.cancel_algos_exc is not None:
            raise self.cancel_algos_exc
        drop = {a["algoId"] for a in algos}
        self.algos = [a for a in self.algos if a.get("algoId") not in drop]
        return [{"algoId": aid} for aid in drop]

    async def positions_history(
        self, inst_id: str | None = None
    ) -> list[dict[str, Any]]:
        self._record("positions_history", inst_id)
        return [
            dict(h)
            for h in self.history
            if inst_id is None or h.get("instId") == inst_id
        ]

    async def algo_history(
        self,
        inst_id: str,
        *,
        ord_type: str = "oco",
        state: str = "effective",
        algo_cl_ord_id: str | None = None,
        algo_id: str | None = None,
    ) -> list[dict[str, Any]]:
        self._record("algo_history", (inst_id, ord_type, state, algo_cl_ord_id))
        if self.algo_history_exc is not None:
            raise self.algo_history_exc
        out = []
        for a in self.algo_hist:
            if a.get("instId") != inst_id:
                continue
            if a.get("ordType", "conditional") != ord_type:
                continue
            if a.get("state", "effective") != state:
                continue
            if (
                algo_cl_ord_id
                and (a.get("algoClOrdId") or a.get("attachAlgoClOrdId"))
                != algo_cl_ord_id
            ):
                continue
            if algo_id and a.get("algoId") != algo_id:
                continue
            out.append(dict(a))
        return out


class _FakePool:
    """In-memory DB pool implementing all SQL queries of v8_orders.py.

    Strictly asserts that ``bn.v8_trades`` is NEVER written to!
    """

    def __init__(self):
        self.settings: dict[str, Any] = {
            "exchange": "okx",
            "env": "live",
            "max_orders": 3,
            "order_usdt": Decimal("200"),
            "leverage": 5,
            "auto_enabled": False,
            "auto_enabled_at": T0 - timedelta(minutes=30),
            "auto_disabled_at": None,
            "auto_disabled_reason": None,
            "auto_consecutive_errors": 0,
        }
        self.v8_trades: list[dict[str, Any]] = []
        self.bot_trades: list[dict[str, Any]] = []
        self.bn_symbols: dict[str, dict[str, Any]] = {
            "SOL-USDT-SWAP": {
                "symbol": "SOL-USDT-SWAP",
                "binance_symbol": "SOLUSDT",
                "status": "active",
                "okx_symbol": "SOL-USDT-SWAP",
                "okx_price_mult": 1,
                "okx_checked_at": T0 - timedelta(minutes=5),
            },
            "1000PEPE-USDT-SWAP": {
                "symbol": "1000PEPE-USDT-SWAP",
                "binance_symbol": "1000PEPEUSDT",
                "status": "active",
                "okx_symbol": "PEPE-USDT-SWAP",
                "okx_price_mult": 1000,
                "okx_checked_at": T0 - timedelta(minutes=5),
            },
            "DOGE-USDT-SWAP": {
                "symbol": "DOGE-USDT-SWAP",
                "binance_symbol": "DOGEUSDT",
                "status": "active",
                "okx_symbol": "DOGE-USDT-SWAP",
                "okx_price_mult": 1,
                "okx_checked_at": T0 - timedelta(minutes=5),
            },
        }
        self.bn_kline_1m: dict[str, dict[str, Any]] = {
            "SOL-USDT-SWAP": {
                "close": Decimal("100.0"),
                "time": T0 - timedelta(seconds=30),
            },
            "1000PEPE-USDT-SWAP": {
                "close": Decimal("0.0100"),
                "time": T0 - timedelta(seconds=30),
            },
            "DOGE-USDT-SWAP": {
                "close": Decimal("0.2000"),
                "time": T0 - timedelta(seconds=30),
            },
        }
        self._next_id = 1
        self.active_tx_depth = 0
        self.fail_db = False

    def _assert_read_only_v8(self, sql: str) -> None:
        upper = sql.upper()
        if "BN.V8_TRADES" in upper:
            assert not any(
                kw in upper
                for kw in ("INSERT", "UPDATE", "DELETE", "ALTER", "TRUNCATE")
            ), f"v8_orders must NEVER write to bn.v8_trades: {sql}"

    @asynccontextmanager
    async def acquire(self, *, timeout=None):
        pool = self
        if pool.fail_db:
            raise OSError("db connection refused")

        class _Conn:
            @asynccontextmanager
            async def transaction(self):
                pool.active_tx_depth += 1
                try:
                    yield self
                finally:
                    pool.active_tx_depth -= 1

            async def fetchval(self, sql: str, *args):
                pool._assert_read_only_v8(sql)
                if "pg_advisory_xact_lock" in sql:
                    return None
                if "SELECT auto_enabled" in sql:
                    return pool.settings["auto_enabled"]
                if "SET auto_consecutive_errors = coalesce" in sql:
                    pool.settings["auto_consecutive_errors"] += 1
                    return pool.settings["auto_consecutive_errors"]
                if "INSERT INTO trade_bot_trades" in sql and "RETURNING id" in sql:
                    v8_id = args[7]
                    for existing in pool.bot_trades:
                        if existing.get("v8_trade_id") == v8_id:
                            err = RuntimeError("duplicate v8_trade_id")
                            err.sqlstate = "23505"  # type: ignore[attr-defined]
                            raise err
                    tid = pool._next_id
                    pool._next_id += 1
                    row = {
                        "id": tid,
                        "exchange": "okx",
                        "env": "live",
                        "signal_hour": args[0],
                        "symbol": args[1],
                        "binance_symbol": args[2],
                        "okx_price_mult": args[3],
                        "side": "short",
                        "cl_ord_id": args[4],
                        "stop_cl_ord_id": args[5],
                        "account_uid": args[6],
                        "source": "v8",
                        "v8_trade_id": v8_id,
                        "status": "submitting",
                        "size": args[8],
                        "ct_val": args[9],
                        "ref_px": args[10],
                        "sl_px": args[11],
                        "requested_leverage": args[12],
                        "used_leverage": args[13],
                        "leverage_reason": args[14],
                        "margin_usdt": args[15],
                        "pos_mode": args[16],
                        "entry_spread_bps": args[17],
                        "entry_impact_bps": args[18],
                        "ord_id": None,
                        "filled_sz": None,
                        "entry_px": None,
                        "liq_px": None,
                        "stop_algo_id": None,
                        "stop_missing_since": None,
                        "unknown_first_checked_at": None,
                        "missing_since": None,
                        "close_cl_ord_id": None,
                        "close_unknown_since": None,
                        "closed_sz": Decimal("0"),
                        "close_attempts": 0,
                        "stop_cleanup_pending": False,
                        "close_requested_at": None,
                        "exit_reason": None,
                        "exit_px": None,
                        "pnl_usdt": None,
                        "fee_usdt": None,
                        "funding_usdt": None,
                        "trigger_checked_at": None,
                        "opened_at": None,
                        "closed_at": None,
                        "skip_reason": None,
                        "error": None,
                        "created_at": T0,
                    }
                    pool.bot_trades.append(row)
                    return tid
                return None

            async def fetchrow(self, sql: str, *args):
                pool._assert_read_only_v8(sql)
                if "FROM exchange_order_settings" in sql:
                    return dict(pool.settings)
                if "FROM public.bn_symbols" in sql:
                    return pool.bn_symbols.get(args[0])
                if "FROM public.bn_kline_1m" in sql:
                    return pool.bn_kline_1m.get(args[0])
                return None

            async def fetch(self, sql: str, *args):
                pool._assert_read_only_v8(sql)
                if (
                    "FROM trade_bot_trades" in sql
                    and "stop_cleanup_pending = TRUE" in sql
                ):
                    return [
                        dict(r)
                        for r in pool.bot_trades
                        if r["source"] == "v8"
                        and r["status"] == "closed"
                        and bool(r.get("stop_cleanup_pending"))
                    ]
                if (
                    "FROM trade_bot_trades" in sql
                    and "source = 'v8'" in sql
                    and "status = 'closed'" in sql
                ):
                    cutoff = args[0]
                    return [
                        dict(r)
                        for r in pool.bot_trades
                        if r["source"] == "v8"
                        and r["status"] == "closed"
                        and r.get("trigger_checked_at") is None
                        and r.get("closed_at") is not None
                        and r["closed_at"] >= cutoff
                    ]
                if "FROM trade_bot_trades" in sql and "source = 'v8'" in sql:
                    return [
                        dict(r)
                        for r in pool.bot_trades
                        if r["source"] == "v8"
                        and r["status"] in {"submitting", "pending", "open"}
                    ]
                if "FROM bn.v8_trades" in sql and "id = ANY" in sql:
                    ids = set(args[0])
                    return [dict(v) for v in pool.v8_trades if v["id"] in ids]
                if "FROM bn.v8_trades v" in sql:
                    enabled_at, cutoff_decided = args
                    existing_v8_ids = {
                        r["v8_trade_id"]
                        for r in pool.bot_trades
                        if r.get("v8_trade_id") is not None
                    }
                    out = []
                    for v in pool.v8_trades:
                        if v["state"] not in {"pending_entry", "open"}:
                            continue
                        if v["id"] in existing_v8_ids:
                            continue
                        if (
                            v["decided_at"] >= enabled_at
                            and v["decided_at"] >= cutoff_decided
                        ):
                            out.append(dict(v))
                    out.sort(key=lambda r: (r["decision_bar"], r["symbol"]))
                    return out
                return []

            async def execute(self, sql: str, *args):
                pool._assert_read_only_v8(sql)
                if "INSERT INTO trade_bot_trades" in sql and "'skipped'" in sql:
                    v8_id = args[5]
                    if any(r.get("v8_trade_id") == v8_id for r in pool.bot_trades):
                        return None
                    tid = pool._next_id
                    pool._next_id += 1
                    pool.bot_trades.append(
                        {
                            "id": tid,
                            "exchange": "okx",
                            "env": "live",
                            "signal_hour": args[0],
                            "symbol": args[1],
                            "binance_symbol": args[2],
                            "okx_price_mult": args[3],
                            "side": "short",
                            "cl_ord_id": args[4],
                            "source": "v8",
                            "v8_trade_id": v8_id,
                            "status": "skipped",
                            "skip_reason": args[6],
                            "margin_usdt": args[7],
                            "requested_leverage": args[8],
                            "entry_spread_bps": args[9],
                            "entry_impact_bps": args[10],
                            "created_at": T0,
                        }
                    )
                    return None
                if (
                    "UPDATE exchange_order_settings" in sql
                    and "auto_enabled = FALSE" in sql
                ):
                    reason = args[0]
                    if pool.settings["auto_enabled"]:
                        pool.settings["auto_disabled_reason"] = reason
                        pool.settings["auto_disabled_at"] = T0
                    pool.settings["auto_enabled"] = False
                    return None
                if "SET auto_consecutive_errors = 0" in sql:
                    pool.settings["auto_consecutive_errors"] = 0
                    return None
                if sql.startswith("UPDATE trade_bot_trades SET "):
                    tid = args[0]
                    set_part = sql.split("SET ", 1)[1].split(", updated_at", 1)[0]
                    col_names = [
                        part.split("=")[0].strip() for part in set_part.split(",")
                    ]
                    for row in pool.bot_trades:
                        if row["id"] == tid:
                            for col, val in zip(col_names, args[1:], strict=True):
                                row[col] = val
                            break
                    return None
                return None

        yield _Conn()


def _make_v8_trade(
    trade_id: int,
    *,
    symbol: str = "SOL-USDT-SWAP",
    state: str = "pending_entry",
    decision_bar: datetime = T0 - timedelta(minutes=10),
    decided_at: datetime = T0 - timedelta(seconds=5),
    entry_bar: datetime | None = None,
    entry_price: float | None = None,
    rebound_high: float = 105.0,
    high_48h: float = 120.0,
) -> dict[str, Any]:
    return {
        "id": trade_id,
        "symbol": symbol,
        "state": state,
        "decision_bar": decision_bar,
        "decided_at": decided_at,
        "entry_bar": entry_bar,
        "entry_price": entry_price,
        "rebound_high": rebound_high,
        "high_48h": high_48h,
    }


def test_v8_orders_migration_verbatim_in_init_db_ci_and_rollback_note():
    init_db = (SCRIPTS / "init_db.sql").read_text()
    migration = (SCRIPTS / "migrate_v8_orders.sql").read_text().strip()
    rollback = (SCRIPTS / "rollback_v8_orders.sql").read_text()
    ci_backend = (SCRIPTS.parent / "ci" / "backend.sh").read_text()
    assert migration in init_db
    assert "idx_trade_bot_trades_v8_trade_id" in migration
    assert "close_cl_ord_id" in migration
    assert "close_unknown_since" in migration
    assert "closed_sz" in migration
    assert "close_attempts" in migration
    assert "stop_cleanup_pending" in migration
    assert "auto_consecutive_errors" in migration
    assert "migrate_v8_orders" in ci_backend
    assert "roll back the code only" in rollback


def test_disaster_stop_formula_including_multiplier_1000_and_leverage_math():
    s1 = compute_v8_disaster_stop_okx(
        Decimal("120"), Decimal("105"), Decimal("100"), 1, Decimal("0.01")
    )
    assert s1 == Decimal("110.00")

    s2 = compute_v8_disaster_stop_okx(
        Decimal("108"), Decimal("105"), Decimal("100"), 1, Decimal("0.01")
    )
    assert s2 == Decimal("108.00")

    # Multiplier 1000 (e.g. 1000PEPE): rounded UP to tick
    s1000 = compute_v8_disaster_stop_okx(
        Decimal("0.012"),
        Decimal("0.0105"),
        Decimal("0.0100"),
        1000,
        Decimal("0.0000003"),
    )
    assert s1000 == Decimal("0.0000111")

    tiers = [
        {"tier": "1", "minSz": "0", "maxSz": "15000", "mmr": "0.02", "maxLever": "10"},
        {
            "tier": "2",
            "minSz": "15001",
            "maxSz": "30000",
            "mmr": "0.04",
            "maxLever": "8",
        },
    ]
    assert select_position_tier(tiers, Decimal("1000")) == (
        Decimal("0.02"),
        10,
        False,
    )
    assert select_position_tier(tiers, Decimal("20000")) == (
        Decimal("0.04"),
        8,
        False,
    )
    assert select_position_tier(tiers, Decimal("40000")) == (
        DEFAULT_MMR,
        None,
        True,
    )
    assert select_position_tier([], Decimal("100")) == (DEFAULT_MMR, None, False)

    assert compute_v8_effective_leverage(
        5, 20, 10, Decimal("100"), Decimal("110"), Decimal("0.02")
    ) == (5, None)
    assert compute_v8_effective_leverage(
        5, 20, 10, Decimal("100"), Decimal("120"), Decimal("0.02")
    ) == (3, "stop_safety_cap")
    assert compute_v8_effective_leverage(
        5, 20, 10, Decimal("100"), Decimal("180"), Decimal("0.02")
    ) == (None, "stop_too_far_for_1x")

    assert is_liq_beyond_stop_short(None, Decimal("110")) is True
    assert is_liq_beyond_stop_short(Decimal("115"), Decimal("110")) is True
    assert is_liq_beyond_stop_short(Decimal("110"), Decimal("110")) is False


async def test_point1_real_pending_entry_timing_t_plus_295s_vs_t_plus_400s(tmp_path):
    """Point 1: bar close T, decided_at T+295s; T+297s -> 1 order; T+400s -> 0."""
    ks = _save_okx_live_key(tmp_path)
    bar_close = T0
    decision_bar = bar_close - timedelta(minutes=5)
    decided_at = bar_close + timedelta(seconds=295)

    # Loop at T+297s (2s after decided_at, pending_entry, no entry_price yet) -> 1 order
    pool1 = _FakePool()
    pool1.settings["auto_enabled"] = True
    pool1.settings["auto_enabled_at"] = bar_close
    pool1.bn_symbols["SOL-USDT-SWAP"]["okx_checked_at"] = bar_close + timedelta(
        seconds=290
    )
    pool1.bn_kline_1m["SOL-USDT-SWAP"]["time"] = bar_close + timedelta(seconds=290)
    pool1.v8_trades.append(
        _make_v8_trade(
            1001,
            state="pending_entry",
            decision_bar=decision_bar,
            decided_at=decided_at,
            entry_bar=None,
            entry_price=None,
            rebound_high=105.0,
            high_48h=120.0,
        )
    )
    fake_okx1 = _FakeOkx()
    runner1 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx1
    )
    rep1 = await runner1.tick(pool1, now=bar_close + timedelta(seconds=297))
    assert rep1.entries_submitted == 1
    po = next(c[1] for c in fake_okx1.calls if c[0] == "place_order")
    # Planned fill = okx_last (100) * 1 -> stop = min(120, 105 + 5) = 110.00
    assert po["sl"] == Decimal("110.00")

    # Loop at T+400s (105s after decided_at > 90s) -> 0 orders
    pool2 = _FakePool()
    pool2.settings["auto_enabled"] = True
    pool2.settings["auto_enabled_at"] = bar_close
    pool2.bn_symbols["SOL-USDT-SWAP"]["okx_checked_at"] = bar_close + timedelta(
        seconds=390
    )
    pool2.bn_kline_1m["SOL-USDT-SWAP"]["time"] = bar_close + timedelta(seconds=390)
    pool2.v8_trades.append(
        _make_v8_trade(
            1002,
            state="pending_entry",
            decision_bar=decision_bar,
            decided_at=decided_at,
            entry_bar=None,
            entry_price=None,
        )
    )
    fake_okx2 = _FakeOkx()
    runner2 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx2
    )
    rep2 = await runner2.tick(pool2, now=bar_close + timedelta(seconds=400))
    assert rep2.entries_submitted == 0
    assert not any(c[0] == "place_order" for c in fake_okx2.calls)


async def test_point2_algo_read_failure_never_triggers_stop_missing_or_entry(tmp_path):
    """Point 2: failing algos -> unknown stop state, no false close or entry."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.v8_trades.append(_make_v8_trade(2001))

    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    await runner.tick(pool, now=T0)
    assert pool.bot_trades[0]["status"] == "open"

    # Now algo endpoint fails with OkxError; add a fresh candidate too.
    fake_okx.algos_exc = OkxError("50011", "rate limited")
    pool.v8_trades.append(
        _make_v8_trade(
            2002,
            symbol="DOGE-USDT-SWAP",
            rebound_high=0.21,
            high_48h=0.25,
        )
    )
    fake_okx.calls.clear()
    rep = await runner.tick(pool, now=T0 + timedelta(seconds=25))
    assert rep.stop_missing_triggered == 0
    assert rep.closes_sent == 0
    assert rep.entries_submitted == 0
    assert rep.exchange_outage is True
    assert pool.bot_trades[0]["stop_missing_since"] is None
    assert pool.settings["auto_enabled"] is True


async def test_point3_position_lag_guard_unknown_reason_and_10m_history_poll(tmp_path):
    """Point 3: 1 absent snapshot keeps open+stop; >=15s marks unknown & polls hist."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.v8_trades.append(_make_v8_trade(3001))

    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    await runner.tick(pool, now=T0)
    assert pool.bot_trades[0]["status"] == "open"
    assert len(fake_okx.algos) == 1

    # Position momentarily absent (OKX lag), history empty -> stays OPEN & stop kept!
    saved_pos = list(fake_okx.positions_list)
    fake_okx.positions_list.clear()
    await runner.tick(pool, now=T0 + timedelta(seconds=5))
    assert pool.bot_trades[0]["status"] == "open"
    assert pool.bot_trades[0]["missing_since"] == T0 + timedelta(seconds=5)
    assert len(fake_okx.algos) == 1  # stop NOT cancelled!

    # Still absent at +14s (< 15s grace) -> STILL open & stop kept!
    await runner.tick(pool, now=T0 + timedelta(seconds=14))
    assert pool.bot_trades[0]["status"] == "open"
    assert len(fake_okx.algos) == 1

    # Reappearance clears missing_since!
    fake_okx.positions_list = list(saved_pos)
    await runner.tick(pool, now=T0 + timedelta(seconds=16))
    assert pool.bot_trades[0]["missing_since"] is None

    # Truly gone with delayed history: absent at +20s & +36s -> closed 'unknown'
    fake_okx.positions_list.clear()
    await runner.tick(pool, now=T0 + timedelta(seconds=20))
    assert pool.bot_trades[0]["status"] == "open"
    await runner.tick(pool, now=T0 + timedelta(seconds=36))
    assert pool.bot_trades[0]["status"] == "closed"
    assert pool.bot_trades[0]["exit_reason"] == "unknown"
    assert pool.bot_trades[0]["trigger_checked_at"] is None
    assert fake_okx.algos == []

    # 2 min later (within 10m) history arrives (type=2 + fired stop -> 'sl')!
    pool.settings["auto_enabled"] = False
    fake_okx.algo_hist.append(
        {
            "algoId": "80001",
            "algoClOrdId": v8_stop_cl_ord_id(3001),
            "instId": "SOL-USDT-SWAP",
            "ordType": "conditional",
            "state": "effective",
            "actualSz": "10",
            "actualPx": "110.2",
        }
    )
    fake_okx.history.append(
        {
            "instId": "SOL-USDT-SWAP",
            "direction": "short",
            "mgnMode": "isolated",
            "type": "2",
            "closeAvgPx": "110.2",
            "realizedPnl": "-102.0",
            "fee": "-0.5",
            "fundingFee": "0.1",
            "uTime": str(int((T0 + timedelta(seconds=25)).timestamp() * 1000)),
        }
    )
    rep_hist = await runner.tick(pool, now=T0 + timedelta(minutes=2))
    assert rep_hist.history_backfilled == 1
    assert pool.bot_trades[0]["exit_reason"] == "sl"
    assert pool.bot_trades[0]["exit_px"] == Decimal("110.2")
    assert pool.bot_trades[0]["pnl_usdt"] == Decimal("-102.0")
    assert pool.bot_trades[0]["trigger_checked_at"] == T0 + timedelta(minutes=2)


async def test_point4_tracked_close_never_closes_manual_addition_and_survives_restart(
    tmp_path,
):
    """Point 4: persisted close tracking protects manual adds across restarts."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.v8_trades.append(_make_v8_trade(4001))

    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    await runner.tick(pool, now=T0)
    # Our short filled 10 contracts; user manually adds 5 more -> total 15 on OKX!
    assert pool.bot_trades[0]["filled_sz"] == Decimal("10")
    fake_okx.positions_list[0]["size"] = 15.0

    # V8 exits; first close partially fills 6 contracts!
    pool.v8_trades[0]["state"] = "pending_exit"
    fake_okx.close_fill_cap = Decimal("6")
    rep1 = await runner.tick(pool, now=T0 + timedelta(seconds=5))
    assert rep1.closes_sent == 1
    assert pool.bot_trades[0]["close_attempts"] == 1
    assert pool.bot_trades[0]["close_cl_ord_id"] == v8_close_cl_ord_id(4001, 1)
    assert fake_okx.positions_list[0]["size"] == 9.0

    # Simulated RESTART: looks up attempt 1 (6 filled), sends attempt 2 for 4 left!
    fake_okx.close_fill_cap = None
    runner_restarted = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    rep2 = await runner_restarted.tick(pool, now=T0 + timedelta(seconds=10))
    assert rep2.closes_sent == 1
    assert pool.bot_trades[0]["closed_sz"] == Decimal("6")
    assert pool.bot_trades[0]["close_attempts"] == 2
    assert pool.bot_trades[0]["close_cl_ord_id"] == v8_close_cl_ord_id(4001, 2)
    last_close = [c[1] for c in fake_okx.calls if c[0] == "place_market_close"][-1]
    assert last_close["size"] == Decimal("4")
    assert fake_okx.positions_list[0]["size"] == 5.0  # User's 5 contracts intact!

    # Next tick: attempt 2 filled -> closed_sz == 10 -> row DONE, user's 5 untouched!
    fake_okx.calls.clear()
    await runner_restarted.tick(pool, now=T0 + timedelta(seconds=15))
    assert pool.bot_trades[0]["status"] == "closed"
    assert pool.bot_trades[0]["closed_sz"] == Decimal("10")
    assert not any(c[0] == "place_market_close" for c in fake_okx.calls)
    assert fake_okx.positions_list[0]["size"] == 5.0


async def test_point5_never_adopt_unowned_position_when_cl_ord_id_missing(tmp_path):
    """Point 5: missing clOrdId never adopts manual pos; fails after >=30s."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    pool = _FakePool()
    pool.bot_trades.append(
        {
            "id": 51,
            "exchange": "okx",
            "env": "live",
            "symbol": "DOGE-USDT-SWAP",
            "side": "short",
            "cl_ord_id": v8_entry_cl_ord_id(5001),
            "stop_cl_ord_id": v8_stop_cl_ord_id(5001),
            "source": "v8",
            "v8_trade_id": 5001,
            "status": "submitting",
            "sl_px": Decimal("0.22"),
            "pos_mode": "long_short_mode",
            "unknown_first_checked_at": None,
            "close_requested_at": None,
            "close_cl_ord_id": None,
            "closed_sz": Decimal("0"),
            "close_attempts": 0,
            "exit_reason": None,
            "stop_missing_since": None,
            "missing_since": None,
            "created_at": T0,
        }
    )
    pool.v8_trades.append(
        _make_v8_trade(5001, symbol="DOGE-USDT-SWAP", state="pending_exit")
    )
    # User opened a manual short in DOGE during the half minute!
    fake_okx.positions_list.append(
        {
            "inst_id": "DOGE-USDT-SWAP",
            "side": "short",
            "margin_mode": "isolated",
            "size": 50.0,
            "avg_px": 0.20,
            "liq_px": 0.30,
        }
    )

    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    await runner.tick(pool, now=T0)
    assert pool.bot_trades[0]["status"] == "submitting"
    assert not any(c[0] == "place_market_close" for c in fake_okx.calls)

    await runner.tick(pool, now=T0 + timedelta(seconds=31))
    assert pool.bot_trades[0]["status"] == "failed"
    assert not any(c[0] == "place_market_close" for c in fake_okx.calls)
    assert fake_okx.positions_list[0]["size"] == 50.0  # Manual position untouched!


async def test_point6_exits_work_when_catalog_and_account_config_fail(tmp_path):
    """Point 6: failing catalog & account_config must NEVER stop exits or stop check."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.v8_trades.append(_make_v8_trade(6001))

    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    await runner.tick(pool, now=T0)
    assert pool.bot_trades[0]["status"] == "open"

    # Break catalog + account_config and force cache expiry; trigger exit!
    runner.catalog.clear()
    runner.catalog_until = 0.0
    fake_okx.instruments_exc = OkxUnavailable("catalog down")
    fake_okx.account_config_exc = OkxUnavailable("account_config down")
    pool.settings["auto_enabled"] = False
    pool.v8_trades[0]["state"] = "pending_exit"
    fake_okx.calls.clear()

    rep = await runner.tick(pool, now=T0 + timedelta(seconds=5))
    assert rep.closes_sent == 1
    assert not any(c[0] == "instruments" for c in fake_okx.calls)
    assert not any(c[0] == "account_config" for c in fake_okx.calls)


async def test_points_7_and_8_heartbeat_gated_and_lost_lock_exits(tmp_path):
    """Points 7 & 8: heartbeat only after healthy lock+DB+key+OKX; lost lock exits."""
    redis_written: list[str] = []

    class _FakeRedis:
        async def set(self, key: str, value: str, ex: int | None = None):
            redis_written.append(key)

    class _FakeLockConn:
        def __init__(self, alive: bool = True, held: bool = True):
            self.alive = alive
            self.held = held

        async def fetchval(self, sql: str, *args):
            if not self.alive:
                raise OSError("lock connection dropped")
            if sql == "SELECT 1":
                return 1
            return self.held

    pool = _FakePool()
    fake_okx = _FakeOkx()

    # 1) Missing key -> NO heartbeat written!
    ks_empty = KeyStore(tmp_path / "empty")
    runner_nokey = V8OrderRunner(
        _settings(tmp_path / "empty", ks_empty), client_factory=lambda _s, _k: fake_okx
    )
    keep, _ = await v8_orders_main.run_one_iteration(
        lock_conn=_FakeLockConn(),
        pool=pool,
        redis_conn=_FakeRedis(),
        runner=runner_nokey,
        now=T0,
    )
    assert keep is True
    assert redis_written == []

    # 2) DB dead -> NO heartbeat written!
    ks = _save_okx_live_key(tmp_path / "ok")
    runner_ok = V8OrderRunner(
        _settings(tmp_path / "ok", ks), client_factory=lambda _s, _k: fake_okx
    )
    pool.fail_db = True
    keep, _ = await v8_orders_main.run_one_iteration(
        lock_conn=_FakeLockConn(),
        pool=pool,
        redis_conn=_FakeRedis(),
        runner=runner_ok,
        now=T0,
    )
    assert keep is True
    assert redis_written == []
    pool.fail_db = False

    # 3) Lock lost / lock_conn died -> keep_running=False (exit) & NO heartbeat!
    keep_lost, _ = await v8_orders_main.run_one_iteration(
        lock_conn=_FakeLockConn(alive=False),
        pool=pool,
        redis_conn=_FakeRedis(),
        runner=runner_ok,
        now=T0,
    )
    assert keep_lost is False
    assert redis_written == []

    # 4) Healthy lock + DB + key -> heartbeat IS written!
    keep_ok, _ = await v8_orders_main.run_one_iteration(
        lock_conn=_FakeLockConn(alive=True, held=True),
        pool=pool,
        redis_conn=_FakeRedis(),
        runner=runner_ok,
        now=T0,
    )
    assert keep_ok is True
    assert redis_written == [ORDERS_HEARTBEAT_REDIS_KEY]


async def test_points_9_10_11_thin_book_set_leverage_timeout_and_transient_retry(
    tmp_path,
):
    """Points 9-11: thin_book, transient book retry until 90s, set_leverage fail."""
    ks = _save_okx_live_key(tmp_path)

    # A) Thin book (> 50 bps spread) -> skipped 'thin_book' with stored spread & impact
    fake_okx = _FakeOkx()
    fake_okx.books_map["SOL-USDT-SWAP"] = {
        "bids": [(Decimal("99.0"), Decimal("10000"))],
        "asks": [(Decimal("101.0"), Decimal("10000"))],
    }
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.v8_trades.append(_make_v8_trade(9001))
    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    rep = await runner.tick(pool, now=T0)
    assert rep.entries_skipped == 1
    assert pool.bot_trades[0]["skip_reason"] == "thin_book"
    assert pool.bot_trades[0]["entry_spread_bps"] is not None
    assert pool.bot_trades[0]["entry_spread_bps"] > Decimal("50")

    # B) Transient unreadable book retried within 90s, then recorded after 90s.
    fake_okx2 = _FakeOkx()
    fake_okx2.books_exc = OkxUnavailable("book timeout")
    pool2 = _FakePool()
    pool2.settings["auto_enabled"] = True
    decided_at = T0
    pool2.v8_trades.append(_make_v8_trade(9002, decided_at=decided_at))
    runner2 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx2
    )
    # Within 90s: NOT recorded as skipped yet (will retry!)
    await runner2.tick(pool2, now=decided_at + timedelta(seconds=10))
    assert pool2.bot_trades == []
    # Still failing at +50s -> still deferred
    await runner2.tick(pool2, now=decided_at + timedelta(seconds=50))
    assert pool2.bot_trades == []
    # Past 90s -> flushed & recorded as skipped 'book_unreadable'!
    await runner2.tick(pool2, now=decided_at + timedelta(seconds=95))
    assert len(pool2.bot_trades) == 1
    assert pool2.bot_trades[0]["skip_reason"] == "book_unreadable"

    # C) Point 10: set_leverage timeout -> marked 'failed' at once (slot not held!)
    fake_okx3 = _FakeOkx()
    fake_okx3.set_leverage_exc = OkxUnavailable("set_leverage timeout")
    pool3 = _FakePool()
    pool3.settings["auto_enabled"] = True
    pool3.v8_trades.append(_make_v8_trade(9003))
    runner3 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx3
    )
    await runner3.tick(pool3, now=T0)
    assert len(pool3.bot_trades) == 1
    assert pool3.bot_trades[0]["status"] == "failed"
    assert not any(c[0] == "place_order" for c in fake_okx3.calls)


async def test_long_short_net_mode_breaker_backoff_partial_fill_and_manual_guards(
    tmp_path,
):
    """Covers B8 + B_OK 13: switch OFF, modes, slots, manual, partial, stop, breaker."""
    ks = _save_okx_live_key(tmp_path)

    # Switch OFF + legacy 'jev' open row -> zero OKX calls
    pool0 = _FakePool()
    pool0.settings["auto_enabled"] = False
    pool0.v8_trades.append(_make_v8_trade(101))
    pool0.bot_trades.append(
        {"id": 999, "source": "jev", "status": "open", "symbol": "BTC-USDT-SWAP"}
    )
    fake_okx0 = _FakeOkx()
    runner0 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx0
    )
    await runner0.tick(pool0, now=T0)
    assert fake_okx0.calls == []

    # net_mode & long_short_mode + multiplier 1000 + no open DB tx during OKX calls
    for mode in ("long_short_mode", "net_mode"):
        pool = _FakePool()

        def _assert_no_tx(_name, _payload, p=pool):
            assert p.active_tx_depth == 0, "DB tx must never stay open on OKX call"

        fake_okx = _FakeOkx(pos_mode=mode, on_call=_assert_no_tx)
        fake_okx.default_liq_px = 0.00002000
        pool.settings["auto_enabled"] = True
        pool.v8_trades.append(
            _make_v8_trade(
                201,
                symbol="1000PEPE-USDT-SWAP",
                rebound_high=0.0105,
                high_48h=0.0120,
            )
        )
        runner = V8OrderRunner(
            _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
        )
        rep = await runner.tick(pool, now=T0)
        assert rep.entries_submitted == 1
        po = next(c[1] for c in fake_okx.calls if c[0] == "place_order")
        assert po["inst_id"] == "PEPE-USDT-SWAP"
        assert po["sl"] == Decimal("0.00001100")
        assert po["sl_trigger_px_type"] == "mark"
        assert po["pos_side"] == ("short" if mode == "long_short_mode" else None)

        # Exit with switch OFF uses correct posSide/reduceOnly
        pool.settings["auto_enabled"] = False
        pool.v8_trades[0]["state"] = "pending_exit"
        fake_okx.calls.clear()
        rep2 = await runner.tick(pool, now=T0 + timedelta(seconds=5))
        assert rep2.closes_sent == 1
        cc = next(c[1] for c in fake_okx.calls if c[0] == "place_market_close")
        assert cc["pos_side"] == ("short" if mode == "long_short_mode" else None)
        assert cc["reduce_only"] is (mode == "net_mode")

    # Stop missing > 15s + liqPx inside stop + slots full + manual + partial fill.
    fake_okx_sm = _FakeOkx()
    pool_sm = _FakePool()
    pool_sm.settings["auto_enabled"] = True
    pool_sm.v8_trades.append(_make_v8_trade(401))
    runner_sm = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx_sm
    )
    await runner_sm.tick(pool_sm, now=T0)
    fake_okx_sm.algos.clear()
    await runner_sm.tick(pool_sm, now=T0 + timedelta(seconds=5))
    rep_sm = await runner_sm.tick(pool_sm, now=T0 + timedelta(seconds=22))
    assert rep_sm.stop_missing_triggered == 1
    assert pool_sm.settings["auto_enabled"] is False
    assert pool_sm.settings["auto_disabled_reason"] == "stop_missing"

    # liqPx inside stop closes immediately
    fake_okx_liq = _FakeOkx()
    fake_okx_liq.default_liq_px = 109.0
    pool_liq = _FakePool()
    pool_liq.settings["auto_enabled"] = True
    pool_liq.v8_trades.append(_make_v8_trade(402))
    runner_liq = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx_liq
    )
    rep_liq = await runner_liq.tick(pool_liq, now=T0)
    assert rep_liq.closes_sent == 1
    assert pool_liq.bot_trades[0]["exit_reason"] == "liq_inside_stop"

    # Slots full by manual position & manual pending order on same coin
    fake_okx_m = _FakeOkx()
    pool_m = _FakePool()
    pool_m.settings["auto_enabled"] = True
    pool_m.settings["max_orders"] = 1
    fake_okx_m.positions_list.append(
        {
            "inst_id": "BTC-USDT-SWAP",
            "side": "long",
            "margin_mode": "isolated",
            "size": 1.0,
        }
    )
    pool_m.v8_trades.append(_make_v8_trade(501))
    runner_m = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx_m
    )
    await runner_m.tick(pool_m, now=T0)
    assert pool_m.bot_trades[0]["skip_reason"] == "slots_full"
    pool_m.settings["max_orders"] = 5
    fake_okx_m.raw_pending.append(
        {"instId": "DOGE-USDT-SWAP", "clOrdId": "manual-1", "state": "live"}
    )
    pool_m.v8_trades.append(
        _make_v8_trade(502, symbol="DOGE-USDT-SWAP", rebound_high=0.21, high_48h=0.25)
    )
    await runner_m.tick(pool_m, now=T0)
    assert (
        next(r for r in pool_m.bot_trades if r["v8_trade_id"] == 502)["skip_reason"]
        == "symbol_occupied_manual"
    )

    # Exit signal while entry partially filled -> cancels rest, closes exact filled!
    fake_okx_pf = _FakeOkx()
    fake_okx_pf.auto_fill_on_place = False
    pool_pf = _FakePool()
    pool_pf.settings["auto_enabled"] = True
    pool_pf.v8_trades.append(_make_v8_trade(601))
    runner_pf = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx_pf
    )
    await runner_pf.tick(pool_pf, now=T0)
    cl_601 = v8_entry_cl_ord_id(601)
    fake_okx_pf.orders_by_cl[cl_601] = {
        "ordId": "90001",
        "clOrdId": cl_601,
        "instId": "SOL-USDT-SWAP",
        "state": "partially_filled",
        "sz": "10",
        "accFillSz": "4",
        "avgPx": "100.0",
    }
    fake_okx_pf.orders_by_id["90001"] = fake_okx_pf.orders_by_cl[cl_601]
    fake_okx_pf.positions_list.append(
        {
            "inst_id": "SOL-USDT-SWAP",
            "side": "short",
            "margin_mode": "isolated",
            "size": 4.0,
            "avg_px": 100.0,
            "liq_px": 150.0,
        }
    )
    pool_pf.v8_trades[0]["state"] = "cancelled"
    fake_okx_pf.calls.clear()
    rep_pf = await runner_pf.tick(pool_pf, now=T0 + timedelta(seconds=5))
    assert any(c[0] == "cancel_order" for c in fake_okx_pf.calls)
    assert rep_pf.closes_sent == 1
    assert next(c[1] for c in fake_okx_pf.calls if c[0] == "place_market_close")[
        "size"
    ] == Decimal("4")
    assert pool_pf.bot_trades[0]["exit_reason"] == "cancelled"

    # 3-error breaker trips switch while open position still exits + backoff.
    fake_okx_br = _FakeOkx()
    pool_br = _FakePool()
    pool_br.settings["auto_enabled"] = True
    pool_br.v8_trades.append(_make_v8_trade(701))
    runner_br = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx_br
    )
    await runner_br.tick(pool_br, now=T0)
    fake_okx_br.place_order_exc = OkxError("51000", "rejected")
    for idx, vid in enumerate((702, 703, 704)):
        pool_br.v8_trades.append(
            _make_v8_trade(
                vid,
                symbol="DOGE-USDT-SWAP",
                decision_bar=T0 - timedelta(minutes=10) + timedelta(seconds=idx),
                rebound_high=0.21,
                high_48h=0.25,
            )
        )
    await runner_br.tick(pool_br, now=T0 + timedelta(seconds=5))
    assert pool_br.settings["auto_consecutive_errors"] == 3
    assert pool_br.settings["auto_enabled"] is False
    assert pool_br.settings["auto_disabled_reason"] == "exchange_errors"

    pool_br.v8_trades[0]["state"] = "closed"
    fake_okx_br.calls.clear()
    rep_br_exit = await runner_br.tick(pool_br, now=T0 + timedelta(seconds=10))
    assert rep_br_exit.closes_sent == 1

    fake_okx_br.positions_exc = OkxUnavailable("outage")
    pool_br.settings["auto_enabled"] = True
    sleeps = []
    for _ in range(6):
        rep_out = await runner_br.tick(pool_br, now=T0 + timedelta(seconds=20))
        assert rep_out.exchange_outage is True
        sleeps.append(runner_br.next_sleep_seconds())
    assert sleeps == [*BACKOFF_SCHEDULE_SECONDS, 60.0]
    fake_okx_br.positions_exc = None
    await runner_br.tick(pool_br, now=T0 + timedelta(seconds=25))
    assert runner_br.next_sleep_seconds() == v8_orders.LOOP_INTERVAL_SECONDS


async def test_b3_point1_positions_history_types_and_stop_classification(tmp_path):
    """B3 #1: type 1/4 never confirm closed; 3/5=liquidation; 2 checks our stop."""
    ks = _save_okx_live_key(tmp_path)

    # Type 1 (partial close) & type 4 (partial liq) MUST NOT confirm closed immediately!
    for partial_type in ("1", "4"):
        fake_okx = _FakeOkx()
        pool = _FakePool()
        pool.settings["auto_enabled"] = True
        pool.v8_trades.append(_make_v8_trade(9101))
        runner = V8OrderRunner(
            _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
        )
        await runner.tick(pool, now=T0)
        fake_okx.positions_list.clear()
        fake_okx.history.append(
            {
                "instId": "SOL-USDT-SWAP",
                "direction": "short",
                "mgnMode": "isolated",
                "type": partial_type,
                "closeAvgPx": "105.0",
                "realizedPnl": "-20.0",
                "uTime": str(int((T0 + timedelta(seconds=3)).timestamp() * 1000)),
            }
        )
        await runner.tick(pool, now=T0 + timedelta(seconds=5))
        assert pool.bot_trades[0]["status"] == "open"
        assert pool.bot_trades[0]["missing_since"] == T0 + timedelta(seconds=5)

    # Type 3/5 -> 'liquidation'; type 2 without fired stop -> 'manual'.
    for hist_type, expected_reason in (
        ("3", "liquidation"),
        ("5", "liquidation"),
        ("2", "manual"),
    ):
        fake_okx = _FakeOkx()
        pool = _FakePool()
        pool.settings["auto_enabled"] = True
        pool.v8_trades.append(_make_v8_trade(9102))
        runner = V8OrderRunner(
            _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
        )
        await runner.tick(pool, now=T0)
        fake_okx.positions_list.clear()
        fake_okx.history.append(
            {
                "instId": "SOL-USDT-SWAP",
                "direction": "short",
                "mgnMode": "isolated",
                "type": hist_type,
                "closeAvgPx": "98.0",
                "realizedPnl": "20.0",
                "uTime": str(int((T0 + timedelta(seconds=3)).timestamp() * 1000)),
            }
        )
        await runner.tick(pool, now=T0 + timedelta(seconds=5))
        assert pool.bot_trades[0]["status"] == "closed"
        assert pool.bot_trades[0]["exit_reason"] == expected_reason


async def test_b3_point2_stop_fired_with_manual_remaining_and_unreadable_history(
    tmp_path,
):
    """B3 #2: fired stop closes row as 'sl' & keeps switch ON; unreadable=no action."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.v8_trades.append(_make_v8_trade(9201))

    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    await runner.tick(pool, now=T0)
    assert pool.bot_trades[0]["filled_sz"] == Decimal("10")

    # User holds 5 extra manual contracts; our stop fires (closing our 10),
    # leaving 5 on OKX with our stop no longer pending!
    fake_okx.positions_list[0]["size"] = 5.0
    fake_okx.algos.clear()

    # First: if algo_history fails -> unknown, NO watchdog action!
    fake_okx.algo_history_exc = OkxError("50011", "rate limit")
    fake_okx.calls.clear()
    await runner.tick(pool, now=T0 + timedelta(seconds=20))
    assert pool.bot_trades[0]["status"] == "open"
    assert pool.bot_trades[0]["stop_missing_since"] is None
    assert pool.settings["auto_enabled"] is True
    assert not any(c[0] == "place_market_close" for c in fake_okx.calls)

    # Now algo_history returns our fired stop -> closes row 'sl', switch stays ON!
    fake_okx.algo_history_exc = None
    fake_okx.algo_hist.append(
        {
            "algoId": "80001",
            "algoClOrdId": v8_stop_cl_ord_id(9201),
            "instId": "SOL-USDT-SWAP",
            "ordType": "conditional",
            "state": "effective",
            "actualSz": "10",
            "actualPx": "110.0",
        }
    )
    fake_okx.calls.clear()
    rep = await runner.tick(pool, now=T0 + timedelta(seconds=25))
    assert rep.stop_missing_triggered == 0
    assert rep.closes_sent == 0
    assert pool.bot_trades[0]["status"] == "closed"
    assert pool.bot_trades[0]["exit_reason"] == "sl"
    assert pool.bot_trades[0]["closed_sz"] == Decimal("10")
    assert pool.settings["auto_enabled"] is True
    assert fake_okx.positions_list[0]["size"] == 5.0  # User's contracts untouched!


async def test_b3_point3_ambiguous_close_waits_10s_while_rejected_retries_immediately(
    tmp_path,
):
    """B3 #3: ambiguous close not found waits >=10s; rejected retries next loop."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.v8_trades.append(_make_v8_trade(9301))

    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    await runner.tick(pool, now=T0)
    pool.v8_trades[0]["state"] = "pending_exit"

    # 1) Ambiguous close (OkxUnavailable) -> keeps close_cl_ord_id
    fake_okx.close_order_exc = OkxUnavailable("close timeout")
    await runner.tick(pool, now=T0 + timedelta(seconds=5))
    first_cl = pool.bot_trades[0]["close_cl_ord_id"]
    assert first_cl == v8_close_cl_ord_id(9301, 1)

    # Next loop (+8s): order not found -> records close_unknown_since, NO resend!
    fake_okx.close_order_exc = None
    fake_okx.calls.clear()
    rep_wait1 = await runner.tick(pool, now=T0 + timedelta(seconds=8))
    assert rep_wait1.closes_sent == 0
    assert pool.bot_trades[0]["close_cl_ord_id"] == first_cl
    assert pool.bot_trades[0]["close_unknown_since"] == T0 + timedelta(seconds=8)

    # Still < 10s (+15s -> 7s elapsed) -> STILL no resend!
    rep_wait2 = await runner.tick(pool, now=T0 + timedelta(seconds=15))
    assert rep_wait2.closes_sent == 0
    assert pool.bot_trades[0]["close_cl_ord_id"] == first_cl

    # >= 10s later (+19s -> 11s elapsed) -> clears and sends attempt 2!
    rep_send = await runner.tick(pool, now=T0 + timedelta(seconds=19))
    assert rep_send.closes_sent == 1
    assert pool.bot_trades[0]["close_attempts"] == 2
    assert pool.bot_trades[0]["close_cl_ord_id"] == v8_close_cl_ord_id(9301, 2)

    # 2) Rejected close (OkxError) clears clOrdId immediately -> retries next loop!
    fake_okx2 = _FakeOkx()
    pool2 = _FakePool()
    pool2.settings["auto_enabled"] = True
    pool2.v8_trades.append(_make_v8_trade(9302))
    runner2 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx2
    )
    await runner2.tick(pool2, now=T0)
    pool2.v8_trades[0]["state"] = "pending_exit"
    fake_okx2.close_order_exc = OkxError("51000", "temp reject")
    await runner2.tick(pool2, now=T0 + timedelta(seconds=5))
    assert pool2.bot_trades[0]["close_cl_ord_id"] is None

    fake_okx2.close_order_exc = None
    rep_retry = await runner2.tick(pool2, now=T0 + timedelta(seconds=10))
    assert rep_retry.closes_sent == 1
    assert pool2.bot_trades[0]["close_attempts"] == 2


async def test_b3_point4_adopted_order_uses_okx_fill_time_to_match_history(tmp_path):
    """B3 #4: opened_at uses OKX fillTime so already-closed adopted order gets pnl."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    pool = _FakePool()
    cl_id = v8_entry_cl_ord_id(9401)
    fill_dt = T0
    close_dt = T0 + timedelta(seconds=6)
    adopt_dt = T0 + timedelta(seconds=40)

    pool.bot_trades.append(
        {
            "id": 94,
            "exchange": "okx",
            "env": "live",
            "symbol": "SOL-USDT-SWAP",
            "side": "short",
            "cl_ord_id": cl_id,
            "stop_cl_ord_id": v8_stop_cl_ord_id(9401),
            "source": "v8",
            "v8_trade_id": 9401,
            "status": "submitting",
            "sl_px": Decimal("110.00"),
            "pos_mode": "long_short_mode",
            "unknown_first_checked_at": None,
            "close_requested_at": None,
            "close_cl_ord_id": None,
            "close_unknown_since": None,
            "closed_sz": Decimal("0"),
            "close_attempts": 0,
            "exit_reason": None,
            "stop_missing_since": None,
            "missing_since": None,
            "opened_at": None,
            "created_at": T0,
        }
    )
    pool.v8_trades.append(_make_v8_trade(9401, state="open"))
    # Order filled at T0, already closed by SL at T0+6s (no open position at T0+40s)!
    fake_okx.orders_by_cl[cl_id] = {
        "ordId": "94001",
        "clOrdId": cl_id,
        "instId": "SOL-USDT-SWAP",
        "state": "filled",
        "sz": "10",
        "accFillSz": "10",
        "avgPx": "100.0",
        "fillTime": str(int(fill_dt.timestamp() * 1000)),
    }
    fake_okx.history.append(
        {
            "instId": "SOL-USDT-SWAP",
            "direction": "short",
            "mgnMode": "isolated",
            "type": "2",
            "closeAvgPx": "110.0",
            "realizedPnl": "-100.0",
            "fee": "-0.4",
            "fundingFee": "0.0",
            "uTime": str(int(close_dt.timestamp() * 1000)),
        }
    )
    fake_okx.algo_hist.append(
        {
            "algoId": "84001",
            "algoClOrdId": v8_stop_cl_ord_id(9401),
            "instId": "SOL-USDT-SWAP",
            "ordType": "conditional",
            "state": "effective",
            "actualSz": "10",
        }
    )

    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    # Tick 1 at T0+40s adopts the filled order with opened_at == fillTime (T0)!
    await runner.tick(pool, now=adopt_dt)
    assert pool.bot_trades[0]["status"] == "open"
    assert pool.bot_trades[0]["opened_at"] == fill_dt

    # Tick 2 at T0+45s matches history at T0+6s (uses fillTime, not T0+40s!).
    await runner.tick(pool, now=adopt_dt + timedelta(seconds=5))
    assert pool.bot_trades[0]["status"] == "closed"
    assert pool.bot_trades[0]["exit_reason"] == "sl"
    assert pool.bot_trades[0]["exit_px"] == Decimal("110.0")
    assert pool.bot_trades[0]["pnl_usdt"] == Decimal("-100.0")


async def test_audit1_stale_live_and_partial_fill_canceled_after_15s_and_promoted(
    tmp_path,
):
    """Audit #1: cancel live/partially_filled after 15s (or >90s); promote filled>0."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    fake_okx.auto_fill_on_place = False
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.v8_trades.append(_make_v8_trade(9501, decided_at=T0 - timedelta(seconds=5)))

    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    await runner.tick(pool, now=T0)
    cl_id = v8_entry_cl_ord_id(9501)
    fake_okx.orders_by_cl[cl_id] = {
        "ordId": "95001",
        "clOrdId": cl_id,
        "instId": "SOL-USDT-SWAP",
        "state": "partially_filled",
        "sz": "10",
        "accFillSz": "6",
        "avgPx": "100.0",
        "cTime": str(int(T0.timestamp() * 1000)),
    }
    fake_okx.orders_by_id["95001"] = fake_okx.orders_by_cl[cl_id]
    fake_okx.positions_list.append(
        {
            "inst_id": "SOL-USDT-SWAP",
            "side": "short",
            "margin_mode": "isolated",
            "size": 6.0,
            "avg_px": 100.0,
            "liq_px": 108.0,  # inside stop 110 -> triggers liq_inside_stop on promote!
        }
    )

    # At +10s (< 15s) -> still pending, not canceled yet
    fake_okx.calls.clear()
    await runner.tick(pool, now=T0 + timedelta(seconds=10))
    assert pool.bot_trades[0]["status"] == "pending"
    assert not any(c[0] == "cancel_order" for c in fake_okx.calls)

    # At +16s (>= 15s) -> canceled, promoted to open (filled=6), liqPx triggers close!
    rep = await runner.tick(pool, now=T0 + timedelta(seconds=16))
    assert any(c[0] == "cancel_order" for c in fake_okx.calls)
    assert pool.bot_trades[0]["status"] == "open"
    assert pool.bot_trades[0]["filled_sz"] == Decimal("6")
    assert rep.closes_sent == 1
    assert pool.bot_trades[0]["exit_reason"] == "liq_inside_stop"

    # Unfilled live order past 15s -> canceled & marked failed (never fills hours later)
    fake_okx2 = _FakeOkx()
    fake_okx2.auto_fill_on_place = False
    pool2 = _FakePool()
    pool2.settings["auto_enabled"] = True
    pool2.v8_trades.append(_make_v8_trade(9502, decided_at=T0 - timedelta(seconds=5)))
    runner2 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx2
    )
    await runner2.tick(pool2, now=T0)
    cl_id2 = v8_entry_cl_ord_id(9502)
    fake_okx2.orders_by_cl[cl_id2] = {
        "ordId": "95002",
        "clOrdId": cl_id2,
        "instId": "SOL-USDT-SWAP",
        "state": "live",
        "sz": "10",
        "accFillSz": "0",
        "cTime": str(int(T0.timestamp() * 1000)),
    }
    fake_okx2.orders_by_id["95002"] = fake_okx2.orders_by_cl[cl_id2]
    await runner2.tick(pool2, now=T0 + timedelta(seconds=16))
    assert pool2.bot_trades[0]["status"] == "failed"


def test_audit2_strict_stop_coverage_and_user_edited_trigger_below_liq_px():
    """Audit #2 (+ Lead ruling): strict live/buy/market/sz, accept user edit < liqPx."""
    base = {
        "algoId": "a1",
        "algoClOrdId": "spv8s1",
        "instId": "SOL-USDT-SWAP",
        "state": "live",
        "side": "buy",
        "slOrdPx": "-1",
        "slTriggerPx": "110",
        "sz": "10",
    }
    # Valid own stop -> accepted
    assert (
        find_covering_stop_algo(
            [base],
            "SOL-USDT-SWAP",
            "spv8s1",
            "a1",
            Decimal("10"),
            liq_px=Decimal("140"),
        )
        is not None
    )
    # User raised trigger on OKX to 125 (still < liq_px 140, live, market, buy) -> OK!
    user_edited = {**base, "slTriggerPx": "125"}
    assert (
        find_covering_stop_algo(
            [user_edited],
            "SOL-USDT-SWAP",
            "spv8s1",
            "a1",
            Decimal("10"),
            liq_px=Decimal("140"),
        )
        is not None
    )
    # Trigger >= liq_px -> rejected!
    above_liq = {**base, "slTriggerPx": "140"}
    assert (
        find_covering_stop_algo(
            [above_liq],
            "SOL-USDT-SWAP",
            "spv8s1",
            "a1",
            Decimal("10"),
            liq_px=Decimal("140"),
        )
        is None
    )
    # Reject effective, wrong side, limit stop, empty sz (no closeFraction), small sz.
    for bad in (
        {**base, "state": "effective"},
        {**base, "state": ""},
        {**base, "side": "sell"},
        {**base, "slOrdPx": "110"},
        {**base, "sz": ""},
        {**base, "sz": "5"},
    ):
        assert (
            find_covering_stop_algo(
                [bad],
                "SOL-USDT-SWAP",
                "spv8s1",
                "a1",
                Decimal("10"),
                liq_px=Decimal("140"),
            )
            is None
        )
    # closeFraction='1' covers any filled_sz even when sz is empty
    frac_stop = {**base, "sz": "", "closeFraction": "1"}
    assert (
        find_covering_stop_algo(
            [frac_stop],
            "SOL-USDT-SWAP",
            "spv8s1",
            "a1",
            Decimal("10"),
            liq_px=Decimal("140"),
        )
        is not None
    )


async def test_audit3_entry_skipped_already_above_r_even_on_open_state(tmp_path):
    """Audit #3: state='open' with live price >= R/mult skips 'already_above_R'."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    fake_okx.tickers["SOL-USDT-SWAP"] = {"last": "115.0"}
    fake_okx.marks["SOL-USDT-SWAP"] = {"markPx": "115.0"}
    fake_okx.books_map["SOL-USDT-SWAP"] = _healthy_book(Decimal("115.0"))
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.bn_kline_1m["SOL-USDT-SWAP"] = {
        "close": Decimal("115.0"),
        "time": T0 - timedelta(seconds=10),
    }
    # entry_price=100, R=110, H=130 -> stop_bn=120 > 115, but live 115 >= R=110!
    pool.v8_trades.append(
        _make_v8_trade(
            9503,
            state="open",
            entry_bar=T0 - timedelta(minutes=5),
            entry_price=100.0,
            rebound_high=110.0,
            high_48h=130.0,
        )
    )
    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    rep = await runner.tick(pool, now=T0)
    assert rep.entries_submitted == 0
    assert pool.bot_trades[0]["skip_reason"] == "already_above_R"


async def test_audit4_phase2_refetches_fresh_positions_preventing_stale_entry(tmp_path):
    """Audit #4: manual position opened between Phase 1 & Phase 2 blocks entry."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.v8_trades.append(_make_v8_trade(9504, symbol="SOL-USDT-SWAP"))

    # Inject manual SOL position on the 2nd positions() call (Phase 2 refresh!)
    orig_positions = fake_okx.positions
    pos_calls = 0

    async def _positions_with_mid_tick_manual():
        nonlocal pos_calls
        pos_calls += 1
        if pos_calls >= 2:
            return [
                {
                    "inst_id": "SOL-USDT-SWAP",
                    "side": "long",
                    "margin_mode": "isolated",
                    "size": 5.0,
                }
            ]
        return await orig_positions()

    fake_okx.positions = _positions_with_mid_tick_manual  # type: ignore[method-assign]
    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    rep = await runner.tick(pool, now=T0)
    assert pos_calls >= 2
    assert rep.entries_submitted == 0
    assert pool.bot_trades[0]["skip_reason"] == "symbol_occupied_manual"


async def test_audit5_stop_cleanup_pending_retries_until_confirmed_gone(tmp_path):
    """Audit #5: failed cancel_algos sets stop_cleanup_pending & retries next loop."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.v8_trades.append(_make_v8_trade(9505))
    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    await runner.tick(pool, now=T0)

    # Position closes, but cancel_algos transiently fails!
    fake_okx.positions_list.clear()
    fake_okx.history.append(
        {
            "instId": "SOL-USDT-SWAP",
            "direction": "short",
            "mgnMode": "isolated",
            "type": "2",
            "closeAvgPx": "98.0",
            "realizedPnl": "20.0",
            "uTime": str(int((T0 + timedelta(seconds=3)).timestamp() * 1000)),
        }
    )
    fake_okx.cancel_algos_exc = OkxUnavailable("cancel timeout")
    pool.settings["auto_enabled"] = False
    await runner.tick(pool, now=T0 + timedelta(seconds=5))
    assert pool.bot_trades[0]["status"] == "closed"
    assert pool.bot_trades[0]["stop_cleanup_pending"] is True
    assert len(fake_okx.algos) == 1

    # Next tick (switch OFF): cancel_algos succeeds; following tick confirms 0!
    fake_okx.cancel_algos_exc = None
    await runner.tick(pool, now=T0 + timedelta(seconds=10))
    assert fake_okx.algos == []
    await runner.tick(pool, now=T0 + timedelta(seconds=15))
    assert pool.bot_trades[0]["stop_cleanup_pending"] is False


async def test_audit6_null_pos_mode_with_account_config_error_never_guesses(tmp_path):
    """Audit #6: null pos_mode + account_config error defers close (no guess)."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx(pos_mode="net_mode")
    pool = _FakePool()
    pool.bot_trades.append(
        {
            "id": 96,
            "exchange": "okx",
            "env": "live",
            "symbol": "SOL-USDT-SWAP",
            "side": "short",
            "cl_ord_id": v8_entry_cl_ord_id(9506),
            "stop_cl_ord_id": v8_stop_cl_ord_id(9506),
            "source": "v8",
            "v8_trade_id": 9506,
            "status": "open",
            "size": Decimal("10"),
            "filled_sz": Decimal("10"),
            "sl_px": Decimal("110.0"),
            "pos_mode": None,  # missing!
            "closed_sz": Decimal("0"),
            "close_attempts": 0,
            "close_cl_ord_id": None,
            "close_unknown_since": None,
            "close_requested_at": None,
            "stop_missing_since": None,
            "missing_since": None,
            "exit_reason": None,
            "created_at": T0,
        }
    )
    pool.v8_trades.append(_make_v8_trade(9506, state="pending_exit"))
    fake_okx.positions_list.append(
        {
            "inst_id": "SOL-USDT-SWAP",
            "side": "short",
            "margin_mode": "isolated",
            "size": 10.0,
            "avg_px": 100.0,
            "liq_px": 150.0,
        }
    )
    fake_okx.account_config_exc = OkxUnavailable("config down")

    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    rep1 = await runner.tick(pool, now=T0)
    assert rep1.closes_sent == 0  # did NOT guess long_short_mode!

    # Once account_config recovers -> persists net_mode & closes with reduce_only=True!
    fake_okx.account_config_exc = None
    rep2 = await runner.tick(pool, now=T0 + timedelta(seconds=5))
    assert rep2.closes_sent == 1
    assert pool.bot_trades[0]["pos_mode"] == "net_mode"
    cc = next(c[1] for c in fake_okx.calls if c[0] == "place_market_close")
    assert cc["pos_side"] is None
    assert cc["reduce_only"] is True


async def test_audit7_exceeds_max_tier_bad_instrument_and_leverage_mismatch(tmp_path):
    """Audit #7 (+ Lead ruling): exceeds_max_tier, strict specs, set_leverage check."""
    ks = _save_okx_live_key(tmp_path)

    # 7a) Exceeds last tier maxSz -> skipped 'exceeds_max_tier'
    fake_okx1 = _FakeOkx()
    fake_okx1.tiers["SOL-USDT-SWAP"] = [
        {"tier": "1", "minSz": "0", "maxSz": "5", "mmr": "0.02", "maxLever": "10"}
    ]
    pool1 = _FakePool()
    pool1.settings["auto_enabled"] = True
    pool1.v8_trades.append(_make_v8_trade(9507))
    runner1 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx1
    )
    await runner1.tick(pool1, now=T0)
    assert pool1.bot_trades[0]["skip_reason"] == "exceeds_max_tier"

    # 7b) Non-linear / missing lever / ctValCcy=='USDT' -> skipped 'invalid_instrument'
    for bad_patch in (
        {"lever": ""},
        {"ctType": "inverse"},
        {"settleCcy": "BTC"},
        {"ctValCcy": "USDT"},
    ):
        fake_okx_b = _FakeOkx()
        fake_okx_b.catalog[0] = {**fake_okx_b.catalog[0], **bad_patch}
        pool_b = _FakePool()
        pool_b.settings["auto_enabled"] = True
        pool_b.v8_trades.append(_make_v8_trade(9508))
        runner_b = V8OrderRunner(
            _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx_b
        )
        await runner_b.tick(pool_b, now=T0)
        assert pool_b.bot_trades[0]["skip_reason"] == "invalid_instrument"

    # 7c) set_leverage returns higher lever or unreadable -> NO place_order!
    for bad_resp in (
        [{"instId": "SOL-USDT-SWAP", "posSide": "short", "lever": "20"}],
        [],
    ):
        fake_okx_c = _FakeOkx()
        fake_okx_c.set_leverage_response_override = bad_resp
        pool_c = _FakePool()
        pool_c.settings["auto_enabled"] = True
        pool_c.v8_trades.append(_make_v8_trade(9509))
        runner_c = V8OrderRunner(
            _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx_c
        )
        await runner_c.tick(pool_c, now=T0)
        assert pool_c.bot_trades[0]["status"] == "failed"
        assert not any(c[0] == "place_order" for c in fake_okx_c.calls)


async def test_audit8_balance_reservation_on_timeout_and_bounded_filled_sz_fallback(
    tmp_path,
):
    """Audit #8: timeout/success reserve 1.02x margin; null filled_sz bounded."""
    ks = _save_okx_live_key(tmp_path)

    # 8a) Two candidates in same tick; avail=350, order_usdt=200 (1.02x=204).
    # Cand 1 times out -> reserves 204 (leaving 146 < 204) -> Cand 2 skipped!
    fake_okx = _FakeOkx()
    fake_okx.avail_usdt = 350.0
    fake_okx.place_order_exc = OkxUnavailable("timeout")
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.settings["max_orders"] = 5
    pool.v8_trades.extend(
        [
            _make_v8_trade(9510, symbol="SOL-USDT-SWAP"),
            _make_v8_trade(
                9511, symbol="DOGE-USDT-SWAP", rebound_high=0.21, high_48h=0.25
            ),
        ]
    )
    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    await runner.tick(pool, now=T0)
    doge_row = next(r for r in pool.bot_trades if r["v8_trade_id"] == 9511)
    sol_row = next(r for r in pool.bot_trades if r["v8_trade_id"] == 9510)
    assert doge_row["status"] == "submitting"
    assert sol_row["skip_reason"] == "insufficient_balance"
    assert sum(1 for c in fake_okx.calls if c[0] == "place_order") == 1

    # 8b) Open row with filled_sz=None, size=10, account pos=15 -> closes ONLY 10!
    fake_okx2 = _FakeOkx()
    pool2 = _FakePool()
    pool2.bot_trades.append(
        {
            "id": 98,
            "exchange": "okx",
            "env": "live",
            "symbol": "SOL-USDT-SWAP",
            "side": "short",
            "cl_ord_id": v8_entry_cl_ord_id(9512),
            "stop_cl_ord_id": v8_stop_cl_ord_id(9512),
            "source": "v8",
            "v8_trade_id": 9512,
            "status": "open",
            "size": Decimal("10"),
            "filled_sz": None,  # null fallback!
            "sl_px": Decimal("110.0"),
            "pos_mode": "long_short_mode",
            "closed_sz": Decimal("0"),
            "close_attempts": 0,
            "close_cl_ord_id": None,
            "close_unknown_since": None,
            "close_requested_at": None,
            "stop_missing_since": None,
            "missing_since": None,
            "exit_reason": None,
            "created_at": T0,
        }
    )
    pool2.v8_trades.append(_make_v8_trade(9512, state="pending_exit"))
    fake_okx2.positions_list.append(
        {
            "inst_id": "SOL-USDT-SWAP",
            "side": "short",
            "margin_mode": "isolated",
            "size": 15.0,
            "avg_px": 100.0,
            "liq_px": 150.0,
        }
    )
    runner2 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx2
    )
    await runner2.tick(pool2, now=T0)
    cc = next(c[1] for c in fake_okx2.calls if c[0] == "place_market_close")
    assert cc["size"] == Decimal("10")
    assert fake_okx2.positions_list[0]["size"] == 5.0


async def test_audit9_switch_time_gate_uses_decided_at_not_decision_bar(tmp_path):
    """Audit #9: gate strictly on decided_at >= auto_enabled_at."""
    ks = _save_okx_live_key(tmp_path)
    bar_close = T0
    decision_bar = bar_close - timedelta(minutes=5)
    # Switch turned ON at T+100s (AFTER bar_close, BEFORE decided_at=T+295s!) -> ENTERS!
    pool1 = _FakePool()
    pool1.settings["auto_enabled"] = True
    pool1.settings["auto_enabled_at"] = bar_close + timedelta(seconds=100)
    pool1.bn_symbols["SOL-USDT-SWAP"]["okx_checked_at"] = bar_close + timedelta(
        seconds=290
    )
    pool1.bn_kline_1m["SOL-USDT-SWAP"]["time"] = bar_close + timedelta(seconds=290)
    pool1.v8_trades.append(
        _make_v8_trade(
            9513,
            decision_bar=decision_bar,
            decided_at=bar_close + timedelta(seconds=295),
        )
    )
    fake_okx1 = _FakeOkx()
    runner1 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx1
    )
    rep1 = await runner1.tick(pool1, now=bar_close + timedelta(seconds=297))
    assert rep1.entries_submitted == 1

    # Switch turned ON at T+296s (1s AFTER decided_at=T+295s) -> DOES NOT ENTER!
    pool2 = _FakePool()
    pool2.settings["auto_enabled"] = True
    pool2.settings["auto_enabled_at"] = bar_close + timedelta(seconds=296)
    pool2.bn_symbols["SOL-USDT-SWAP"]["okx_checked_at"] = bar_close + timedelta(
        seconds=290
    )
    pool2.bn_kline_1m["SOL-USDT-SWAP"]["time"] = bar_close + timedelta(seconds=290)
    pool2.v8_trades.append(
        _make_v8_trade(
            9514,
            decision_bar=decision_bar,
            decided_at=bar_close + timedelta(seconds=295),
        )
    )
    fake_okx2 = _FakeOkx()
    runner2 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx2
    )
    rep2 = await runner2.tick(pool2, now=bar_close + timedelta(seconds=297))
    assert rep2.entries_submitted == 0
    assert not any(c[0] == "place_order" for c in fake_okx2.calls)


async def test_audit2_seq_a_unresolvable_fired_stop_30s_bound_and_read_failure(
    tmp_path,
):
    """Audit2 Seq A: unresolvable stop waits 30s healthy reads, then closes/disarms."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.v8_trades.append(_make_v8_trade(9601))

    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    await runner.tick(pool, now=T0)
    assert pool.bot_trades[0]["status"] == "open"

    # Stop becomes 'effective' with NO ordId and NO actualSz (only sz='10')!
    # Must NOT fall back to sz/filled_sz and close row while short is still open!
    fake_okx.algos.clear()
    fake_okx.algo_hist.append(
        {
            "algoId": "80001",
            "algoClOrdId": v8_stop_cl_ord_id(9601),
            "instId": "SOL-USDT-SWAP",
            "ordType": "conditional",
            "state": "effective",
            "sz": "10",
            "actualSz": "",
        }
    )

    # T+5s: healthy read sees unresolvable -> stays open, starts 30s timer
    await runner.tick(pool, now=T0 + timedelta(seconds=5))
    assert pool.bot_trades[0]["status"] == "open"
    assert pool.bot_trades[0]["stop_missing_since"] == T0 + timedelta(seconds=5)
    assert pool.settings["auto_enabled"] is True

    # T+20s: read failure (15s elapsed) -> must NOT count towards 30s!
    fake_okx.algo_history_exc = OkxUnavailable("algo history timeout")
    await runner.tick(pool, now=T0 + timedelta(seconds=20))
    assert pool.bot_trades[0]["status"] == "open"
    assert pool.settings["auto_enabled"] is True
    assert pool.bot_trades[0]["stop_missing_since"] == T0 + timedelta(seconds=20)

    # T+36s: 31s wall clock since T+5s, but only 16s healthy -> STILL waiting!
    fake_okx.algo_history_exc = None
    fake_okx.calls.clear()
    rep_wait = await runner.tick(pool, now=T0 + timedelta(seconds=36))
    assert rep_wait.closes_sent == 0
    assert pool.bot_trades[0]["status"] == "open"
    assert pool.settings["auto_enabled"] is True

    # T+51s: >= 30s healthy elapsed -> closes remaining size, stop_missing, switch OFF!
    rep_done = await runner.tick(pool, now=T0 + timedelta(seconds=51))
    assert rep_done.closes_sent == 1
    assert rep_done.stop_missing_triggered == 1
    assert pool.bot_trades[0]["exit_reason"] == "stop_missing"
    assert pool.settings["auto_enabled"] is False
    assert pool.settings["auto_disabled_reason"] == "stop_missing"


async def test_audit2_seq_b_in_flight_child_30s_cancel_and_terminal_partial_close(
    tmp_path,
):
    """Audit2 Seq B: in-flight child waits/cancels at 30s; partial closes remainder."""
    ks = _save_okx_live_key(tmp_path)

    # B1: child partially_filled 4/10 with 5 extra manual contracts on OKX (total 11).
    # While in-flight (< 30s), keep stop IDs; when filled -> close 'sl', keep 5 manual!
    fake_okx1 = _FakeOkx()
    pool1 = _FakePool()
    pool1.settings["auto_enabled"] = True
    pool1.v8_trades.append(_make_v8_trade(9602))
    runner1 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx1
    )
    await runner1.tick(pool1, now=T0)
    fake_okx1.algos.clear()
    fake_okx1.positions_list[0]["size"] = 11.0  # 6 of ours remaining + 5 manual
    fake_okx1.algo_hist.append(
        {
            "algoId": "80001",
            "algoClOrdId": v8_stop_cl_ord_id(9602),
            "instId": "SOL-USDT-SWAP",
            "ordType": "conditional",
            "state": "effective",
            "ordId": "child-9602",
        }
    )
    fake_okx1.orders_by_id["child-9602"] = {
        "ordId": "child-9602",
        "instId": "SOL-USDT-SWAP",
        "state": "partially_filled",
        "sz": "10",
        "accFillSz": "4",
        "avgPx": "110.0",
    }

    fake_okx1.calls.clear()
    await runner1.tick(pool1, now=T0 + timedelta(seconds=5))
    assert pool1.bot_trades[0]["status"] == "open"
    assert pool1.bot_trades[0]["stop_cl_ord_id"] == v8_stop_cl_ord_id(9602)
    assert pool1.bot_trades[0]["closed_sz"] == Decimal("0")
    assert not any(c[0] == "place_market_close" for c in fake_okx1.calls)

    # Child finishes filling all 10 -> row closes 'sl', switch ON, user's 5 untouched!
    fake_okx1.orders_by_id["child-9602"]["state"] = "filled"
    fake_okx1.orders_by_id["child-9602"]["accFillSz"] = "10"
    fake_okx1.positions_list[0]["size"] = 5.0
    await runner1.tick(pool1, now=T0 + timedelta(seconds=8))
    assert pool1.bot_trades[0]["status"] == "closed"
    assert pool1.bot_trades[0]["exit_reason"] == "sl"
    assert pool1.bot_trades[0]["closed_sz"] == Decimal("10")
    assert pool1.settings["auto_enabled"] is True
    assert fake_okx1.positions_list[0]["size"] == 5.0

    # B2: child stays partially_filled 4/10 past 30s -> cancel, read final accFillSz=4,
    # close strictly remaining 6 contracts (user's 5 manual contracts untouched)!
    fake_okx2 = _FakeOkx()
    pool2 = _FakePool()
    pool2.settings["auto_enabled"] = True
    pool2.v8_trades.append(_make_v8_trade(9603))
    runner2 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx2
    )
    await runner2.tick(pool2, now=T0)
    fake_okx2.algos.clear()
    fake_okx2.positions_list[0]["size"] = 11.0  # 6 ours + 5 manual
    fake_okx2.algo_hist.append(
        {
            "algoId": "80001",
            "algoClOrdId": v8_stop_cl_ord_id(9603),
            "instId": "SOL-USDT-SWAP",
            "ordType": "conditional",
            "state": "effective",
            "ordId": "child-9603",
        }
    )
    fake_okx2.orders_by_id["child-9603"] = {
        "ordId": "child-9603",
        "instId": "SOL-USDT-SWAP",
        "state": "partially_filled",
        "sz": "10",
        "accFillSz": "4",
        "avgPx": "110.0",
    }
    await runner2.tick(pool2, now=T0 + timedelta(seconds=5))
    assert pool2.bot_trades[0]["stop_missing_since"] == T0 + timedelta(seconds=5)
    fake_okx2.calls.clear()
    rep_b2 = await runner2.tick(pool2, now=T0 + timedelta(seconds=36))
    assert any(c[0] == "cancel_order" for c in fake_okx2.calls)
    assert rep_b2.closes_sent == 1
    cc2 = next(c[1] for c in fake_okx2.calls if c[0] == "place_market_close")
    assert cc2["size"] == Decimal("6")
    assert pool2.bot_trades[0]["closed_sz"] == Decimal("4")
    assert fake_okx2.positions_list[0]["size"] == 5.0

    # B3: terminal partial stop fill (state='canceled', accFillSz='4') -> closes 6 NOW!
    fake_okx3 = _FakeOkx()
    pool3 = _FakePool()
    pool3.settings["auto_enabled"] = True
    pool3.v8_trades.append(_make_v8_trade(9604))
    runner3 = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx3
    )
    await runner3.tick(pool3, now=T0)
    fake_okx3.algos.clear()
    fake_okx3.positions_list[0]["size"] = 11.0  # 6 ours + 5 manual
    fake_okx3.algo_hist.append(
        {
            "algoId": "80001",
            "algoClOrdId": v8_stop_cl_ord_id(9604),
            "instId": "SOL-USDT-SWAP",
            "ordType": "conditional",
            "state": "effective",
            "ordId": "child-9604",
        }
    )
    fake_okx3.orders_by_id["child-9604"] = {
        "ordId": "child-9604",
        "instId": "SOL-USDT-SWAP",
        "state": "canceled",
        "sz": "10",
        "accFillSz": "4",
        "avgPx": "110.0",
    }
    fake_okx3.calls.clear()
    rep_b3 = await runner3.tick(pool3, now=T0 + timedelta(seconds=5))
    assert rep_b3.closes_sent == 1
    cc3 = next(c[1] for c in fake_okx3.calls if c[0] == "place_market_close")
    assert cc3["size"] == Decimal("6")
    assert pool3.bot_trades[0]["exit_reason"] == "sl"
    assert fake_okx3.positions_list[0]["size"] == 5.0


async def test_audit2_algo_order_failed_triggers_stop_missing_at_once(tmp_path):
    """Audit2: algo state 'order_failed' closes & turns switch off at once."""
    ks = _save_okx_live_key(tmp_path)
    fake_okx = _FakeOkx()
    pool = _FakePool()
    pool.settings["auto_enabled"] = True
    pool.v8_trades.append(_make_v8_trade(9605))

    runner = V8OrderRunner(
        _settings(tmp_path, ks), client_factory=lambda _s, _k: fake_okx
    )
    await runner.tick(pool, now=T0)
    fake_okx.algos.clear()
    fake_okx.algo_hist.append(
        {
            "algoId": "80001",
            "algoClOrdId": v8_stop_cl_ord_id(9605),
            "instId": "SOL-USDT-SWAP",
            "ordType": "conditional",
            "state": "order_failed",
        }
    )
    fake_okx.calls.clear()
    # First tick (no 15s grace!) immediately closes and turns switch OFF!
    rep = await runner.tick(pool, now=T0 + timedelta(seconds=2))
    assert rep.closes_sent == 1
    assert rep.stop_missing_triggered == 1
    assert pool.bot_trades[0]["exit_reason"] == "stop_missing"
    assert pool.settings["auto_enabled"] is False
    assert pool.settings["auto_disabled_reason"] == "stop_missing"
