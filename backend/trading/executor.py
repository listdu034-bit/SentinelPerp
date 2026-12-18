"""Persist demo order intent before touching the exchange."""

import hashlib
import json
import logging
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from time import monotonic

from backend.exchange.key_store import ExchangeKeyStore
from backend.exchange.okx_adapter import create_okx_client
from backend.exchange.okx_client import OkxError, OkxUnavailable
from backend.library.bracket import HOLD
from backend.opportunities.exit_signals import (
    evaluate_live_exit_signals,
    pick_highest_priority_exit,
)
from backend.trading.sizing import (
    bracket_prices,
    contract_size,
    e1a_short_stop_price,
    x2_long_stop_price,
)

log = logging.getLogger(__name__)
LOCK = 420217
SLOT = "exchange = 'okx' AND env = 'demo'"
AUTO_SOURCES = ("jev", "rule_top2")
DEFAULT_ORDER_SOURCE = "rule_top2"
SETTINGS = f"SELECT * FROM trade_bot_settings WHERE {SLOT}"
ACTIVE = (
    f"SELECT * FROM trade_bot_trades WHERE {SLOT} AND status IN ('pending', 'open')"
)
ACTIVE_AUTO = (
    f"SELECT * FROM trade_bot_trades WHERE {SLOT} "
    "AND source IN ('jev', 'rule_top2') "
    "AND status IN ('pending', 'open')"
)
ACTIVE_JEV = ACTIVE_AUTO
JEV_MAX_POSITIONS = 2
JEV_COOLDOWN_HOURS = 24
JEV_DECISION_BY_ID = """
    SELECT id, decided_at, status, picks, rule_top2_picks, slots_json
    FROM jev_decisions
    WHERE id = $1
"""
JEV_LATEST_DECISION = """
    SELECT id, decided_at, status, picks, rule_top2_picks, slots_json
    FROM jev_decisions
    WHERE decided_at >= $1
    ORDER BY decided_at DESC, id DESC
    LIMIT 1
"""
JEV_COOLDOWN_CHECK = f"""
    SELECT 1 FROM trade_bot_trades
    WHERE {SLOT} AND source IN ('jev', 'rule_top2') AND symbol = $1 AND side = $2
      AND status IN ('pending', 'open', 'closed')
      AND created_at > $3
    LIMIT 1
"""
UNCHECKED = f"""
    SELECT * FROM trade_bot_trades
    WHERE {SLOT} AND status = 'closed' AND trigger_checked_at IS NULL
        AND closed_at > $1 AND (account_uid IS NULL OR account_uid = $2)
    ORDER BY closed_at DESC, id DESC LIMIT 5
"""
TODAY_PNL = f"""
    SELECT coalesce(sum(pnl_usdt), 0) FROM trade_bot_trades
    WHERE {SLOT} AND status = 'closed' AND closed_at >= $1::timestamptz
        AND closed_at < $1::timestamptz + interval '24 hours'
"""
CANDIDATES = """
    SELECT s.hour, s.symbol, s.condition_id, s.side
    FROM consensus_signals s
    JOIN consensus_conditions c ON c.id = s.condition_id
    JOIN consensus_runs r ON r.id = s.run_id
    WHERE s.hour = $1 AND s.run_id = $2 AND r.is_current AND c.enabled
        AND s.episode_start AND NOT s.backfill
    ORDER BY s.symbol, s.condition_id
"""


def client_order_id(hour, symbol, condition_id):
    key = f"{hour.astimezone(UTC)}|{symbol}|{condition_id}|demo"
    return "sp" + hashlib.sha256(key.encode()).hexdigest()[:30]


def jev_client_order_id(decision_id, symbol, side, *, env="demo", source="jev"):
    key = f"{source}|{decision_id}|{symbol}|{side}|{env}"
    prefix = "spr" if source == "rule_top2" else "spj"
    return prefix + hashlib.sha256(key.encode()).hexdigest()[:29]


def _parse_jev_picks(raw):
    if raw is None:
        return []
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, list) else []
        except ValueError:
            return []
    return list(raw) if isinstance(raw, list) else []


def day_start(now):
    return now.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)


def _decimal(value):
    return Decimal(str(value)) if value not in (None, "") else None


def _timestamp(value):
    return datetime.fromtimestamp(int(value) / 1000, UTC) if value else None


def _matching_algo(trade, rows, order, closed_at):
    attached = order.get("attachAlgoOrds") or []
    client_ids = {item.get("attachAlgoClOrdId") for item in attached} - {None, ""}
    algo_ids = {item.get("attachAlgoId") for item in attached} - {None, ""}
    order_id = order.get("ordId")
    trade_map = dict(trade)
    sl_only = trade_map.get("tp_px") is None
    linked = []
    fallback = []
    for row in rows:
        if row.get("instId") != trade["symbol"]:
            continue
        actual_side = row.get("actualSide")
        if sl_only:
            if actual_side not in {"sl", None, ""}:
                continue
        elif actual_side not in {"tp", "sl"}:
            continue
        stamp = _timestamp(row.get("uTime"))
        distance = abs(stamp - closed_at) if stamp else timedelta.max
        client_id = row.get("attachAlgoClOrdId") or row.get("algoClOrdId")
        algo_id = row.get("algoId")
        if (
            client_id in client_ids
            or algo_id in algo_ids
            or (order_id and row.get("ordId") == order_id)
        ):
            linked.append((distance, row))
        elif distance <= timedelta(minutes=2) and trade_map.get("sl_px") is not None:
            if sl_only and _decimal(row.get("slTriggerPx")) == trade_map.get("sl_px"):
                fallback.append((distance, row))
            elif (
                not sl_only
                and _decimal(row.get("tpTriggerPx")) == trade_map.get("tp_px")
                and _decimal(row.get("slTriggerPx")) == trade_map.get("sl_px")
            ):
                fallback.append((distance, row))
    return min(linked or fallback, key=lambda match: match[0], default=(None, None))[1]


def _matching_close(trade, rows, *, present=False, closed_at=None):
    matching = []
    exit_types = {"2", "3", "5"} if present else {"2", "3", "4", "5"}
    for row in rows:
        stamp = _timestamp(row.get("uTime"))
        side = row.get("direction") or row.get("posSide")
        if (
            row.get("instId") == trade["symbol"]
            and side == trade["side"]
            and row.get("mgnMode", "isolated") == "isolated"
            and row.get("type") in exit_types
            and stamp
            and stamp > trade["opened_at"]
            and (closed_at is None or stamp == closed_at)
        ):
            matching.append((stamp, row))
    return min(matching, key=lambda item: item[0], default=None)


def _open_positions(positions):
    return [position for position in positions if position["size"]]


def matches_position(trade, position):
    return (
        trade["symbol"] == position["inst_id"]
        and trade["side"] == position["side"]
        and position["margin_mode"] == "isolated"
    )


async def _update(db, trade_id, **fields):
    # Column names are supplied exclusively by the calls below.
    assignments = ", ".join(
        f"{name} = ${index}" for index, name in enumerate(fields, 2)
    )
    await db.execute(
        f"UPDATE trade_bot_trades SET {assignments}, updated_at = now() WHERE id = $1",
        trade_id,
        *fields.values(),
    )


def _pos_side(mode, side):
    if mode == "long_short_mode":
        return side
    if mode == "net_mode":
        return None
    raise OkxUnavailable("OKX 持仓模式不可用")


class DemoTrader:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = {}
        self.catalog_until = 0
        self.leverage = set()
        self.credentials = None

    async def tick(self, pool, *, hour=None, run_id=None, env="demo"):
        if env != "demo":
            return
        try:
            async with pool.acquire() as db:
                if hour is not None:
                    await db.fetchval(
                        "SELECT pg_advisory_lock($1::bigint)", LOCK, timeout=60
                    )
                elif not await db.fetchval(
                    "SELECT pg_try_advisory_lock($1::bigint)", LOCK
                ):
                    return
                try:
                    await self._tick_locked(db, hour, run_id)
                finally:
                    await db.fetchval("SELECT pg_advisory_unlock($1::bigint)", LOCK)
        except Exception:
            log.exception("demo_trade_bot failed")

    async def _tick_locked(self, db, hour, run_id):
        now = datetime.now(UTC)
        await db.execute(
            f"""UPDATE trade_bot_settings SET stopped_reason = NULL, stopped_day = NULL,
                updated_at = now() WHERE {SLOT} AND stopped_reason = 'daily_stop'
                AND stopped_day < $1""",
            now.date(),
        )
        settings = await db.fetchrow(SETTINGS)
        active = await db.fetch(ACTIVE)
        opening = bool(hour is not None and settings and settings["enabled"])
        saved = ExchangeKeyStore(self.settings.ai_store()).load("okx", "demo")
        if not saved:
            return
        if any(
            trade["account_uid"] and trade["account_uid"] != saved.uid
            for trade in active
        ):
            log.warning(
                "demo_trade_bot requires the original demo account for active trades"
            )
            return
        if self.credentials != saved:
            self.leverage.clear()
            self.credentials = saved
        client = create_okx_client(self.settings, saved.keys, "demo")
        try:
            await self._backfill_triggers(db, client, now, saved.uid)
        except Exception:
            log.exception("demo_trade_bot trigger backfill failed")
        if not opening and not active:
            return
        if opening:
            await db.execute(
                f"UPDATE trade_bot_settings SET last_run = $1 WHERE {SLOT}", now
            )
        positions = _open_positions(await client.positions())
        await self.reconcile(db, client, active, positions, now)
        if opening:
            await self.open_candidates(
                db,
                client,
                settings,
                hour,
                run_id,
                positions,
                now,
                account_uid=saved.uid,
            )

    async def _trigger_fields(self, client, trade, closed_at, kind, now):
        fields = {"trigger_checked_at": now, "exit_reason": kind}
        if kind in {"liquidation", "time", "signal"}:
            return fields
        sl_only = dict(trade).get("tp_px") is None
        if sl_only:
            rows = await client.algo_history(trade["symbol"], ord_type="conditional")
        else:
            rows = await client.algo_history(trade["symbol"])
        if not rows:
            return fields
        try:
            order = await client.order(trade["symbol"], trade["cl_ord_id"])
        except (OkxError, OkxUnavailable):
            log.warning("Could not read demo entry order id=%s", trade["id"])
            order = None
        algo = _matching_algo(trade, rows, order or {}, closed_at)
        if algo:
            trigger = algo.get("actualSide") or ("sl" if sl_only else None)
            if trigger in {"tp", "sl"}:
                fields.update(
                    exit_reason=trigger,
                    trigger_kind=trigger,
                    trigger_px=_decimal(algo.get(f"{trigger}TriggerPx")),
                )
        return fields

    async def _backfill_triggers(self, db, client, now, account_uid):
        trades = await db.fetch(UNCHECKED, now - timedelta(days=7), account_uid)
        for trade in trades:
            try:
                fields = await self._trigger_fields(
                    client, trade, trade["closed_at"], trade["exit_reason"], now
                )
                if trade["funding_usdt"] is None and trade["opened_at"] is not None:
                    rows = await client.positions_history(trade["symbol"])
                    match = _matching_close(trade, rows, closed_at=trade["closed_at"])
                    if match:
                        fields["funding_usdt"] = _decimal(match[1].get("fundingFee"))
                await _update(db, trade["id"], **fields)
            except Exception:
                log.exception(
                    "demo_trade_bot trigger backfill failed id=%s", trade["id"]
                )

    async def _read_order(self, db, client, trade, now):
        order = await client.order(trade["symbol"], trade["cl_ord_id"])
        trade_id = trade["id"]
        if order is None:
            if trade["status"] == "pending" and now - trade["created_at"] >= timedelta(
                minutes=10
            ):
                await _update(
                    db, trade_id, status="failed", error="10 分钟内未找到订单"
                )
            return
        entry = _decimal(order.get("avgPx"))
        if order.get("state") in {"canceled", "mmp_canceled"} and not entry:
            await _update(db, trade_id, status="failed", error="订单已取消")
            return
        opened = (
            _timestamp(order.get("fillTime") or order.get("cTime")) if entry else None
        )
        await _update(db, trade_id, status="open", entry_px=entry, opened_at=opened)

    async def reconcile(self, db, client, active, positions, now, *, exit_signals=None):
        for trade in active:
            trade_id = trade["id"]
            opened = trade["opened_at"]
            if opened is None:
                await self._read_order(db, client, trade, now)
                continue
            if trade["missing_since"] is None and any(
                matches_position(trade, position) for position in positions
            ):
                confirmed_at = trade["close_confirmed_at"]
                retry_due = confirmed_at is None or now - confirmed_at >= timedelta(
                    minutes=15
                )
                trade_map = dict(trade)
                sig_trigger = None
                if (
                    exit_signals
                    and trade_map.get("source") in AUTO_SOURCES
                    and trade["side"] == "long"
                    and trade["symbol"] in exit_signals
                ):
                    sig_trigger = pick_highest_priority_exit(
                        exit_signals[trade["symbol"]].triggers,
                        after=opened,
                    )
                time_due = opened + timedelta(hours=HOLD) <= now
                if retry_due and (sig_trigger is not None or time_due):
                    # A full exit can be followed by a new position between polls.
                    if await self._close_from_history(
                        db, client, trade, now, present=True
                    ):
                        continue
                    mode = (await client.account_config())["pos_mode"]
                    side = _pos_side(mode, trade["side"])
                    req_fields = {
                        "close_requested_at": trade["close_requested_at"] or now
                    }
                    if sig_trigger is not None and not trade_map.get("exit_signal"):
                        req_fields["exit_signal"] = sig_trigger.signal
                        req_fields["exit_signal_at"] = sig_trigger.event_at
                    await _update(db, trade_id, **req_fields)
                    try:
                        await client.close_position(trade["symbol"], side)
                    except OkxError:
                        if trade["close_requested_at"] is None:
                            revert = {"close_requested_at": None}
                            if "exit_signal" in req_fields:
                                revert["exit_signal"] = None
                                revert["exit_signal_at"] = None
                            await _update(db, trade_id, **revert)
                        raise
                    await _update(db, trade_id, close_confirmed_at=now)
                continue
            if trade["missing_since"] is None:
                await _update(db, trade_id, missing_since=now)
            await self._close_from_history(db, client, trade, now)

    async def _close_from_history(self, db, client, trade, now, *, present=False):
        rows = await client.positions_history(trade["symbol"])
        match = _matching_close(trade, rows, present=present)
        if match:
            stamp, row = match
            price = _decimal(row.get("closeAvgPx"))
            kind = exit_reason(trade, row["type"], price)
            try:
                trigger_fields = await self._trigger_fields(
                    client, trade, stamp, kind, now
                )
            except Exception:
                log.exception("demo_trade_bot trigger lookup failed id=%s", trade["id"])
                trigger_fields = {"exit_reason": kind, "trigger_checked_at": None}
            await _update(
                db,
                trade["id"],
                status="closed",
                closed_at=stamp,
                exit_px=price,
                pnl_usdt=_decimal(row.get("realizedPnl")),
                fee_usdt=_decimal(row.get("fee")),
                funding_usdt=_decimal(row.get("fundingFee")),
                **trigger_fields,
            )
            return True
        elif trade["missing_since"] and now - trade["missing_since"] >= timedelta(
            hours=1
        ):
            kind = "time" if trade["close_requested_at"] else "unknown"
            await _update(
                db,
                trade["id"],
                status="closed",
                exit_reason=kind,
                closed_at=trade["missing_since"],
                trigger_checked_at=now,
            )
            return True
        return False

    async def open_candidates(
        self, db, client, settings, hour, run_id, positions, now, *, account_uid=None
    ):
        signals = await db.fetch(CANDIDATES, hour, run_id)
        if not signals:
            return
        active = await db.fetch(ACTIVE)
        taken = {trade["symbol"] for trade in active} | {
            position["inst_id"] for position in positions
        }
        count = len(active)
        stopped = settings["stopped_day"] == now.date()
        if not stopped:
            pnl = await db.fetchval(TODAY_PNL, day_start(now))
            equity = _decimal((await client.balance())["total_eq"])
            if equity is None:
                raise OkxUnavailable("OKX 未返回账户权益")
            stopped = pnl <= -settings["daily_loss_pct"] * equity
            if stopped:
                await db.execute(
                    f"""UPDATE trade_bot_settings SET stopped_reason = 'daily_stop',
                        stopped_day = $1, updated_at = now() WHERE {SLOT}""",
                    now.date(),
                )
        seen = set()
        for signal in signals:
            symbol, side = signal["symbol"], signal["side"]
            duplicate = symbol in seen
            seen.add(symbol)
            reason = (
                "daily_stop"
                if stopped
                else "full"
                if count >= settings["max_positions"]
                else "already_open"
                if duplicate or symbol in taken
                else None
            )
            cl_ord_id = client_order_id(hour, symbol, signal["condition_id"])
            trade_id = await db.fetchval(
                """INSERT INTO trade_bot_trades
                   (exchange, env, signal_hour, symbol, condition_id, side,
                    cl_ord_id, status, skip_reason, account_uid)
                   VALUES ('okx', 'demo', $1, $2, $3, $4, $5, $6, $7, $8)
                   ON CONFLICT DO NOTHING RETURNING id""",
                hour,
                symbol,
                signal["condition_id"],
                side,
                cl_ord_id,
                "skipped" if reason else "pending",
                reason,
                account_uid,
            )
            if trade_id is not None and not reason:
                if await self._submit(
                    db, client, settings, trade_id, symbol, side, cl_ord_id, now
                ):
                    count += 1

    async def _submit(
        self,
        db,
        client,
        settings,
        trade_id,
        symbol,
        side,
        cl_ord_id,
        now,
        *,
        sl_only: bool = False,
        ref_high: Decimal | None = None,
    ):
        try:
            if monotonic() >= self.catalog_until:
                self.catalog = {
                    row["instId"]: row for row in await client.instruments()
                }
                self.catalog_until = monotonic() + 3600
            inst = self.catalog.get(symbol)
            if not inst or inst.get("state") != "live":
                await _update(
                    db, trade_id, status="skipped", skip_reason="no_instrument"
                )
                return False
            price = _decimal((await client.ticker(symbol))["last"])
            ct, lot, minimum, tick = (
                _decimal(inst[key]) for key in ("ctVal", "lotSz", "minSz", "tickSz")
            )
            available = _decimal((await client.balance())["avail_usdt"])
            if available is None or any(
                value is None or value <= 0 for value in (price, ct, lot, minimum, tick)
            ):
                raise OkxUnavailable("OKX 合约规格、价格或余额不可用")
            size = contract_size(available, settings["pct"], price, ct, lot, minimum)
            if size is None:
                await _update(db, trade_id, status="skipped", skip_reason="min_size")
                return False
            if sl_only:
                tp = None
                if side == "short":
                    if ref_high is None or ref_high <= 0:
                        await _update(
                            db, trade_id, status="skipped", skip_reason="missing_sl"
                        )
                        return False
                    if price >= ref_high:
                        await _update(
                            db,
                            trade_id,
                            status="skipped",
                            skip_reason="above_ref_high",
                            ref_px=price,
                        )
                        return False
                    sl = e1a_short_stop_price(price, tick, ref_high)
                else:
                    sl = x2_long_stop_price(price, tick)
                if sl is None or sl <= 0:
                    await _update(
                        db, trade_id, status="skipped", skip_reason="invalid_sl"
                    )
                    return False
            else:
                tp, sl = bracket_prices(price, tick, side)
                if min(tp, sl) <= 0:
                    await _update(
                        db, trade_id, status="skipped", skip_reason="no_instrument"
                    )
                    return False
            await _update(
                db, trade_id, size=size, ct_val=ct, ref_px=price, tp_px=tp, sl_px=sl
            )
            positions = _open_positions(await client.positions())
            if any(position["inst_id"] == symbol for position in positions):
                await _update(
                    db, trade_id, status="skipped", skip_reason="already_open"
                )
                return False
            mode = (await client.account_config())["pos_mode"]
            pos_side = _pos_side(mode, side)
            leverage_key = (symbol, pos_side)
            if leverage_key not in self.leverage:
                await client.set_leverage(symbol, pos_side)
                self.leverage.add(leverage_key)
            await client.place_order(
                symbol,
                "buy" if side == "long" else "sell",
                pos_side,
                size,
                cl_ord_id,
                tp,
                sl,
            )
        except OkxError as exc:
            await _update(db, trade_id, status="failed", error=str(exc))
            return False
        except OkxUnavailable:
            log.warning("demo_trade_bot awaiting order reconciliation id=%s", trade_id)
            raise
        await _update(db, trade_id, status="open")
        await self._read_order(
            db,
            client,
            {
                "id": trade_id,
                "symbol": symbol,
                "cl_ord_id": cl_ord_id,
                "status": "open",
            },
            now,
        )
        return True

    async def tick_jev(self, pool, *, decision_id=None, env="demo"):
        """Execute Jev-selected picks on OKX demo account only (never live)."""
        if env != "demo":
            return
        try:
            async with pool.acquire() as db:
                if decision_id is not None:
                    await db.fetchval(
                        "SELECT pg_advisory_lock($1::bigint)", LOCK, timeout=60
                    )
                elif not await db.fetchval(
                    "SELECT pg_try_advisory_lock($1::bigint)", LOCK
                ):
                    return
                try:
                    await self._tick_jev_locked(db, decision_id)
                finally:
                    await db.fetchval("SELECT pg_advisory_unlock($1::bigint)", LOCK)
        except Exception:
            log.exception("demo_trade_bot_jev failed")

    async def _tick_jev_locked(self, db, decision_id):
        now = datetime.now(UTC)
        await db.execute(
            f"""UPDATE trade_bot_settings SET stopped_reason = NULL, stopped_day = NULL,
                updated_at = now() WHERE {SLOT} AND stopped_reason = 'daily_stop'
                AND stopped_day < $1""",
            now.date(),
        )
        settings = await db.fetchrow(SETTINGS)
        active = await db.fetch(ACTIVE_JEV)
        jev_enabled = bool(settings and settings.get("jev_enabled"))
        saved = ExchangeKeyStore(self.settings.ai_store()).load("okx", "demo")
        if not saved:
            return
        if any(
            trade["account_uid"] and trade["account_uid"] != saved.uid
            for trade in active
        ):
            log.warning(
                "demo_trade_bot_jev requires the original demo account for active"
            )
            return
        if self.credentials != saved:
            self.leverage.clear()
            self.credentials = saved
        client = create_okx_client(self.settings, saved.keys, "demo")
        try:
            await self._backfill_triggers(db, client, now, saved.uid)
        except Exception:
            log.exception("demo_trade_bot_jev trigger backfill failed")
        if not jev_enabled and not active:
            return
        if jev_enabled:
            await db.execute(
                f"UPDATE trade_bot_settings SET last_run = $1 WHERE {SLOT}", now
            )
        positions = _open_positions(await client.positions())
        long_syms = [trade["symbol"] for trade in active if trade["side"] == "long"]
        exit_states = (
            await evaluate_live_exit_signals(db, long_syms, now) if long_syms else {}
        )
        # Never swap an open position; longs use signal + SL + 48h, shorts SL + 48h.
        await self.reconcile(
            db, client, active, positions, now, exit_signals=exit_states
        )
        if jev_enabled:
            await self.open_jev_candidates(
                db,
                client,
                settings,
                decision_id,
                positions,
                now,
                account_uid=saved.uid,
            )

    async def open_jev_candidates(
        self, db, client, settings, decision_id, positions, now, *, account_uid=None
    ):
        """Open up to max 2 demo picks (rule_top2 or jev) with SL-only X2/E1a exits."""
        settings_map = dict(settings)
        order_source = settings_map.get("order_source") or DEFAULT_ORDER_SOURCE
        if order_source not in AUTO_SOURCES:
            order_source = DEFAULT_ORDER_SOURCE

        if decision_id is not None:
            decision = await db.fetchrow(JEV_DECISION_BY_ID, decision_id)
        else:
            decision = await db.fetchrow(
                JEV_LATEST_DECISION, now - timedelta(minutes=20)
            )
        if decision is None:
            return
        dec_map = dict(decision)
        if order_source == "jev":
            if dec_map.get("status") != "ok":
                return
            picks = _parse_jev_picks(dec_map.get("picks"))
        else:
            picks = _parse_jev_picks(dec_map.get("rule_top2_picks"))
        if not picks:
            return

        slot_meta = {
            (item["symbol"], item.get("direction", "long")): item
            for item in _parse_jev_picks(dec_map.get("slots_json"))
            if isinstance(item, dict) and item.get("symbol")
        }

        active = await db.fetch(ACTIVE_AUTO)
        taken = {trade["symbol"] for trade in active} | {
            position["inst_id"] for position in positions
        }
        count = len(active)
        max_pos = min(
            JEV_MAX_POSITIONS,
            int(settings_map.get("jev_max_positions") or JEV_MAX_POSITIONS),
        )
        stopped = settings_map.get("stopped_day") == now.date()
        if not stopped:
            pnl = await db.fetchval(TODAY_PNL, day_start(now))
            equity = _decimal((await client.balance())["total_eq"])
            if equity is None:
                raise OkxUnavailable("OKX 未返回账户权益")
            stopped = pnl <= -settings_map["daily_loss_pct"] * equity
            if stopped:
                await db.execute(
                    f"""UPDATE trade_bot_settings SET stopped_reason = 'daily_stop',
                        stopped_day = $1, updated_at = now() WHERE {SLOT}""",
                    now.date(),
                )

        dec_id = int(dec_map["id"])
        dec_at = dec_map["decided_at"]
        cooldown_cutoff = now - timedelta(hours=JEV_COOLDOWN_HOURS)
        seen = set()
        for pick in picks:
            symbol = pick.get("symbol")
            side = pick.get("direction", "long")
            if not symbol or side not in {"long", "short"}:
                continue
            duplicate = symbol in seen
            seen.add(symbol)
            on_cooldown = (
                await db.fetchval(JEV_COOLDOWN_CHECK, symbol, side, cooldown_cutoff)
                is not None
            )
            reason = (
                "daily_stop"
                if stopped
                else "full"
                if count >= max_pos
                else "already_open"
                if duplicate or symbol in taken
                else "cooldown_24h"
                if on_cooldown
                else None
            )
            cl_ord_id = jev_client_order_id(
                dec_id, symbol, side, env="demo", source=order_source
            )
            raw_ref_high = pick.get("ref_high")
            if raw_ref_high is None:
                raw_ref_high = (slot_meta.get((symbol, side)) or {}).get("ref_high")
            ref_high = _decimal(raw_ref_high)
            trade_id = await db.fetchval(
                """INSERT INTO trade_bot_trades
                   (exchange, env, signal_hour, symbol, condition_id, side,
                    cl_ord_id, status, skip_reason, account_uid, source, decision_id)
                   VALUES ('okx', 'demo', $1, $2, NULL, $3, $4, $5, $6, $7, $8, $9)
                   ON CONFLICT DO NOTHING RETURNING id""",
                dec_at,
                symbol,
                side,
                cl_ord_id,
                "skipped" if reason else "pending",
                reason,
                account_uid,
                order_source,
                dec_id,
            )
            if trade_id is not None and not reason:
                if await self._submit(
                    db,
                    client,
                    settings_map,
                    trade_id,
                    symbol,
                    side,
                    cl_ord_id,
                    now,
                    sl_only=True,
                    ref_high=ref_high,
                ):
                    count += 1
                    taken.add(symbol)


def exit_reason(trade, history_type, price):
    if history_type in {"3", "4"}:
        return "liquidation"
    if trade["close_requested_at"]:
        return "signal" if dict(trade).get("exit_signal") else "time"
    if price is None or trade["entry_px"] is None:
        return "unknown"
    if price == trade["entry_px"]:
        return "manual"
    favorable = (price > trade["entry_px"]) == (trade["side"] == "long")
    if dict(trade).get("tp_px") is None and favorable:
        return "manual"
    return "tp" if favorable else "sl"
