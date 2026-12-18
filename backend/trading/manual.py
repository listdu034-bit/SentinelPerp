"""Durable preview and confirmation for the operator's manual OKX orders."""

import json
import re
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from pydantic import TypeAdapter

from backend.exchange.key_store import ExchangeKeyStore
from backend.exchange.okx_client import (
    OkxClient,
    OkxError,
    OkxUnavailable,
    _order_number,
)
from backend.exchange.okx_keys import OkxKeys
from backend.trading import executor
from backend.trading.manual_models import Action, Cancel, ManualSettings
from backend.trading.manual_orders import (
    TRADE,
    ManualRejected,
    entry_order,
    market_contract,
    plan_order,
)

LOCK_IDS = {"demo": 420218, "live": 420219}
_SETTINGS = "SELECT * FROM manual_trade_settings WHERE exchange = 'okx' AND env = $1"
_ACTION = (
    "SELECT * FROM manual_trade_actions WHERE id = $1 AND exchange = 'okx' AND env = $2"
)
_PARSE_ACTION = TypeAdapter(Action)
_REQUIRED_ID = re.compile(r"[0-9]{1,32}\Z")
_PREVIEW_LIFETIME = timedelta(seconds=60)
_UNKNOWN = "结果未确认，请在 OKX 核对"
_RATE_LIMIT = 10
_INSERT = """
    INSERT INTO manual_trade_actions
        (id, exchange, env, account_uid, action, symbol, request, status,
         cl_ord_id, ord_id, expires_at)
    VALUES ($1, 'okx', $2, $3, $4, $5, $6::jsonb, 'preview', $7, $8, $9)
    RETURNING *
"""


def _client(settings, saved, env, *, write=False):
    return OkxClient(
        settings.okx_rest_url,
        OkxKeys(**saved.keys),
        env,
        allow_live_writes=write and env == "live",
        allow_manual_demo_writes=write and env == "demo",
    )


def _permissions(perm):
    return {token.strip() for token in (perm or "").lower().split(",")}


def _id(value):
    if isinstance(value, str) and _REQUIRED_ID.fullmatch(value):
        return value
    return None


def _safe(value, saved):
    if isinstance(value, (tuple, list)):
        return all(_safe(item, saved) for item in value)
    if isinstance(value, dict):
        return all(_safe(item, saved) for item in value.values())
    if isinstance(value, Decimal):
        value = _order_number(value)
    return not isinstance(value, str) or all(
        secret.get_secret_value() not in value for secret in saved.keys.values()
    )


def _json(value):
    if isinstance(value, Decimal):
        return _order_number(value)
    raise TypeError("Unsupported order plan value")


def _result(row):
    return {key: row[key] for key in ("status", "ord_id", "error")}


def _public_settings(row):
    return (
        ManualSettings(**{name: row[name] for name in ManualSettings.model_fields})
        if row
        else ManualSettings()
    )


@asynccontextmanager
async def _lock(db, key):
    # A session lock spans committed intent and result writes, including the
    # intervening exchange request. A transaction lock would release too soon.
    await db.execute("SELECT pg_advisory_lock($1::bigint)", key, timeout=20)
    try:
        yield
    finally:
        await db.execute("SELECT pg_advisory_unlock($1::bigint)", key)


@asynccontextmanager
async def _bot_lock(db, env, action):
    if action in {"place", "amend"} and env in executor.ENV_LOCKS:
        async with _lock(db, executor.ENV_LOCKS[env]):
            yield
    else:
        yield


_demo_bot_lock = _bot_lock


class ManualTrading:
    def __init__(self, db, settings, env, invalidate_account):
        self.db = db
        self.settings = settings
        self.env = env
        self.invalidate_account = invalidate_account

    def _saved(self, *, write=False):
        saved = ExchangeKeyStore(self.settings.ai_store()).load("okx", self.env)
        if saved is None:
            raise ManualRejected("请先保存此交易环境的 OKX 密钥")
        if write:
            if "trade" not in _permissions(saved.perm):
                raise ManualRejected("请保存带交易权限的 OKX 密钥")
            if self.env == "live" and not saved.ip:
                raise ManualRejected("实盘交易密钥必须绑定服务器 IP")
        return saved

    async def _account(self, *, write=False):
        saved = self._saved(write=write)
        client = _client(self.settings, saved, self.env)
        config = await client.account_config()
        uid = _id(config.get("uid"))
        if uid is None or uid != saved.uid or not _safe(uid, saved):
            raise ManualRejected("OKX 账户已变化，请重新保存密钥")
        if write:
            perm = config.get("perm")
            if (
                not isinstance(perm, str)
                or "trade" not in _permissions(perm)
                or "withdraw" in perm.lower()
            ):
                raise ManualRejected("OKX 密钥必须有交易权限且不能有提现权限")
            ip = config.get("ip")
            if self.env == "live" and (not isinstance(ip, str) or not ip.strip()):
                raise ManualRejected("实盘交易密钥必须绑定服务器 IP")
        return saved, client, config

    async def read_settings(self):
        return _public_settings(await self.db.fetchrow(_SETTINGS, self.env))

    async def _arming_state(self, *, for_update=False):
        sql = """SELECT enabled, stop_generation FROM manual_trade_settings
                 WHERE exchange = 'okx' AND env = $1"""
        row = await self.db.fetchrow(
            sql + (" FOR UPDATE" if for_update else ""), self.env
        )
        return (row["enabled"], row["stop_generation"]) if row else (False, 0)

    async def save_settings(self, settings):
        _, generation = await self._arming_state()
        async with _lock(self.db, LOCK_IDS[self.env]):
            if settings.enabled:
                await self._account(write=True)
            row = await self.db.fetchrow(
                """INSERT INTO manual_trade_settings AS stored
                       (exchange, env, enabled, max_notional_usdt, max_positions,
                        max_leverage, daily_loss_usdt)
                   VALUES ('okx', $1, $2, $3, $4, $5, $6)
                   ON CONFLICT (exchange, env) DO UPDATE SET
                       enabled = EXCLUDED.enabled,
                       max_notional_usdt = EXCLUDED.max_notional_usdt,
                       max_positions = EXCLUDED.max_positions,
                       max_leverage = EXCLUDED.max_leverage,
                       daily_loss_usdt = EXCLUDED.daily_loss_usdt,
                       updated_at = now()
                   WHERE NOT EXCLUDED.enabled OR stored.stop_generation = $7
                   RETURNING *""",
                self.env,
                settings.enabled,
                settings.max_notional_usdt,
                settings.max_positions,
                settings.max_leverage,
                settings.daily_loss_usdt,
                generation,
            )
            if row is None:
                raise ManualRejected("手动交易已停止，请重新确认开启")
        return _public_settings(row)

    async def contract(self, symbol):
        return await market_contract(
            _client(self.settings, self._saved(), self.env), symbol
        )

    async def _insert(self, action_id, saved, plan, expires):
        action = plan["action"]
        if not _safe(plan, saved):
            raise ManualRejected("交易数据无效，未保存操作")
        return await self.db.fetchrow(
            _INSERT,
            action_id,
            self.env,
            saved.uid,
            action["action"],
            plan["symbol"],
            json.dumps(plan, default=_json),
            plan["writes"][-1][1]["clOrdId"] if action["action"] == "place" else None,
            action.get("ord_id") or action.get("algo_id"),
            expires,
        )

    async def preview(self, action):
        async with _lock(self.db, LOCK_IDS[self.env]):
            async with _bot_lock(self.db, self.env, action.action):
                saved, client, config = await self._account(write=True)
                action_id = uuid4()
                plan = await plan_order(
                    self.db,
                    client,
                    self.env,
                    config,
                    await self.read_settings(),
                    action,
                    action_id.hex,
                )
                expires = datetime.now(UTC) + _PREVIEW_LIFETIME
                await self._insert(action_id, saved, plan, expires)
        return {"id": action_id, "expires_at": expires, "summary": plan["summary"]}

    async def _finish(self, row, status, *, ord_id=None, error=None):
        updated = await self.db.fetchrow(
            """UPDATE manual_trade_actions SET status = $2,
                   ord_id = coalesce($3, ord_id), error = $4,
                   updated_at = clock_timestamp()
               WHERE id = $1 RETURNING *""",
            row["id"],
            status,
            ord_id,
            error,
        )
        return _result(updated)

    async def confirm(self, action_id):
        async with _lock(self.db, LOCK_IDS[self.env]):
            row = await self.db.fetchrow(_ACTION, action_id, self.env)
            if row is None:
                return None
            if row["status"] == "sending":
                # A process may have stopped after committing intent. Never retry it.
                result = await self._finish(row, "unknown", error=_UNKNOWN)
                await self.invalidate_account()
                try:
                    saved, client, _ = await self._account()
                    if saved.uid == row["account_uid"]:
                        return await self._reconcile(
                            client, saved, row, _decode(row["request"]), result
                        )
                except (ManualRejected, OkxError, OkxUnavailable):
                    pass
                return result
            if row["status"] != "preview":
                return _result(row)
            if row["expires_at"] <= datetime.now(UTC):
                return await self._finish(
                    row, "expired", error="预览已过期，请重新预览"
                )
            async with _bot_lock(self.db, self.env, row["action"]):
                return await self._confirm(row)

    async def _confirm(self, row):
        stored = _decode(row["request"])
        try:
            saved, client, config = await self._account(write=True)
            if saved.uid != row["account_uid"]:
                raise ManualRejected("账户已更换，请重新预览")
            action = _PARSE_ACTION.validate_python(stored["action"])
            current = await plan_order(
                self.db,
                client,
                self.env,
                config,
                await self.read_settings(),
                action,
                row["cl_ord_id"],
            )
            if (
                current["writes"] != stored["writes"]
                or current["target"] != stored["target"]
                or current["risk_increasing"] != stored.get("risk_increasing", False)
            ):
                raise ManualRejected("订单或持仓已变化，请重新预览")
            if self._saved(write=True) != saved:
                raise ManualRejected("密钥已更换，请重新预览")
            if row["expires_at"] <= datetime.now(UTC):
                return await self._finish(
                    row, "expired", error="预览已过期，请重新预览"
                )
            count = await self.db.fetchval(
                """SELECT count(*) FROM manual_trade_actions
                   WHERE exchange = 'okx' AND env = $1
                     AND sent_at > clock_timestamp() - interval '1 minute'
                     AND request->>'source' IS DISTINCT FROM 'stop'""",
                self.env,
            )
            if count >= _RATE_LIMIT:
                raise ManualRejected("确认操作过于频繁，请稍后重试")
        except (ManualRejected, OkxError, OkxUnavailable) as exc:
            return await self._finish(row, "rejected", error=str(exc))
        return await self._send(saved, client, row, stored)

    async def _claim(self, row, plan):
        # Commit the intent before performing any exchange write. The short
        # settings row lock orders the claim against an out-of-band stop.
        generation = None
        async with self.db.transaction():
            if plan.get("risk_increasing"):
                armed, generation = await self._arming_state(for_update=True)
                if not armed:
                    return await self._finish(
                        row, "rejected", error="手动交易已停止"
                    ), None
            claimed = await self.db.execute(
                """UPDATE manual_trade_actions SET status = 'sending',
                       sent_at = clock_timestamp(), updated_at = clock_timestamp()
                   WHERE id = $1 AND status = 'preview'
                     AND ($2::boolean OR expires_at > clock_timestamp())""",
                row["id"],
                plan.get("source") == "stop",
            )
            if claimed != "UPDATE 1":
                return await self._finish(
                    row, "expired", error="预览已过期，请重新预览"
                ), None
        return None, generation

    async def _send(self, saved, reader, row, plan):
        outcome, generation = await self._claim(row, plan)
        if outcome is not None:
            return outcome
        client = _client(self.settings, saved, self.env, write=True)
        wrote = False
        try:
            for index, (path, body) in enumerate(plan["writes"]):
                if generation is not None and await self._arming_state() != (
                    True,
                    generation,
                ):
                    return await self._finish(
                        row, "rejected", error="手动交易已停止，订单没有发出"
                    )
                last = index == len(plan["writes"]) - 1
                wrote = True
                try:
                    results = await client._post(path, body)
                    if len(results) != 1:
                        raise OkxUnavailable("OKX 未返回操作确认")
                    result = results[0]
                    returned_id = _id(result.get("ordId") or result.get("algoId"))
                    if path == TRADE + "order" and returned_id is None:
                        raise OkxUnavailable("OKX 未返回订单编号")
                    if not _safe(returned_id, saved):
                        raise OkxUnavailable("OKX 返回无效的订单编号")
                except (OkxError, OkxUnavailable) as exc:
                    code = exc.code if _safe(exc.code, saved) else "••••"
                    if not last:
                        detail = f"：{code} · {exc}" if code else ""
                        return await self._finish(
                            row,
                            "rejected",
                            error="杠杆设置未确认，订单没有发出" + detail,
                        )
                    if isinstance(exc, OkxError):
                        return await self._finish(
                            row, "rejected", error=f"{code} · {exc}"
                        )
                    outcome = await self._finish(row, "unknown", error=_UNKNOWN)
                    return await self._reconcile(reader, saved, row, plan, outcome)
            return await self._finish(row, "ok", ord_id=returned_id)
        finally:
            if wrote:
                await self.invalidate_account()

    async def _reconcile(self, reader, saved, row, plan, result):
        action, symbol = row["action"], row["symbol"]
        try:
            if action == "place":
                order = await reader.order(symbol, row["cl_ord_id"])
                if (
                    order
                    and order.get("clOrdId") == row["cl_ord_id"]
                    and _id(order.get("ordId"))
                    and _safe(order["ordId"], saved)
                ):
                    return await self._finish(row, "ok", ord_id=_id(order["ordId"]))
            elif action in {"amend", "cancel"}:
                order = await reader.order(symbol, ord_id=row["ord_id"])
                if order and order.get("ordId") == row["ord_id"]:
                    body = plan["writes"][-1][1]
                    if action == "cancel" and order.get("state") == "canceled":
                        return await self._finish(row, "ok")
                    if action == "amend" and all(
                        body[new] == order.get(old)
                        for new, old in (("newPx", "px"), ("newSz", "sz"))
                        if new in body
                    ):
                        return await self._finish(row, "ok")
            elif action in {"amend_tpsl", "cancel_tpsl"}:
                order = await reader.algo_order(row["ord_id"])
                if order and order.get("algoId") == row["ord_id"]:
                    if action == "cancel_tpsl" and order.get("state") == "canceled":
                        return await self._finish(row, "ok")
                    if action == "amend_tpsl":
                        body = plan["writes"][-1][1]
                        if all(
                            body[new] == order.get(old)
                            for new, old in (
                                ("newSlTriggerPx", "slTriggerPx"),
                                ("newTpTriggerPx", "tpTriggerPx"),
                            )
                            if new in body
                        ):
                            return await self._finish(row, "ok")
            elif action == "close":
                await reader.positions()
        except (OkxError, OkxUnavailable):
            pass
        return result

    async def stop(self):
        # Disarm and commit even if the currently running confirmation holds
        # the advisory lock or the subsequent cancellation cannot acquire it.
        await self.db.execute(
            """INSERT INTO manual_trade_settings AS stored
                   (exchange, env, enabled, stop_generation)
               VALUES ('okx', $1, FALSE, 1)
               ON CONFLICT (exchange, env) DO UPDATE SET enabled = FALSE,
                   stop_generation = stored.stop_generation + 1,
                   updated_at = clock_timestamp()""",
            self.env,
        )
        async with _lock(self.db, LOCK_IDS[self.env]):
            result = {"enabled": False, "cancelled": [], "failed": []}
            try:
                saved, reader, _ = await self._account(write=True)
                orders = await reader.manual_pending_orders()
            except (ManualRejected, OkxError, OkxUnavailable) as exc:
                result["failed"].append({"ord_id": None, "error": str(exc)})
                return result
            for order in orders:
                ord_id = _id(order.get("ordId"))
                if not _safe(ord_id, saved):
                    ord_id = None
                try:
                    if not entry_order(order):
                        continue
                    symbol = order.get("instId")
                    if (
                        not ord_id
                        or not isinstance(symbol, str)
                        or not re.fullmatch(r"[A-Z0-9]+-[A-Z0-9]+-SWAP", symbol)
                    ):
                        raise ManualRejected("无法识别开仓挂单")
                    if self._saved(write=True) != saved:
                        raise ManualRejected("密钥已更换，未继续撤单")
                    action = Cancel(action="cancel", ord_id=ord_id)
                    plan = {
                        "action": action.model_dump(),
                        "source": "stop",
                        "symbol": symbol,
                        "target": None,
                        "writes": [
                            [
                                TRADE + "cancel-order",
                                {"instId": symbol, "ordId": ord_id},
                            ]
                        ],
                    }
                    row = await self._insert(uuid4(), saved, plan, datetime.now(UTC))
                    outcome = await self._send(saved, reader, row, plan)
                    if outcome["status"] == "ok":
                        result["cancelled"].append(ord_id)
                    else:
                        result["failed"].append(
                            {"ord_id": ord_id, "error": outcome["error"]}
                        )
                except (ManualRejected, OkxUnavailable) as exc:
                    result["failed"].append({"ord_id": ord_id, "error": str(exc)})
            return result

    async def actions(self, limit):
        rows = await self.db.fetch(
            """SELECT id, action, symbol, ord_id, created_at, updated_at, error,
                      CASE WHEN status = 'preview' AND expires_at <= clock_timestamp()
                           THEN 'expired' WHEN status = 'sending' THEN 'unknown'
                           ELSE status END AS status
               FROM manual_trade_actions WHERE exchange = 'okx' AND env = $1
               ORDER BY created_at DESC LIMIT $2""",
            self.env,
            limit,
        )
        return [dict(row) for row in rows]

    async def tpsl(self):
        saved = self._saved()
        reader = _client(self.settings, saved, self.env)
        result = []
        for kind in ("oco", "conditional"):
            for row in await reader.pending_algos(kind):
                algo_id, symbol = _id(row.get("algoId")), row.get("instId")
                if (
                    not algo_id
                    or not isinstance(symbol, str)
                    or not re.fullmatch(r"[A-Z0-9]+-[A-Z0-9]+-SWAP", symbol)
                ):
                    continue
                item = {
                    "algo_id": algo_id,
                    "symbol": symbol,
                    "side": {"sell": "long", "buy": "short"}.get(row.get("side")),
                    "sl_px": _numeric_text(row.get("slTriggerPx")),
                    "tp_px": _numeric_text(row.get("tpTriggerPx")),
                }
                if _safe(item, saved):
                    result.append(item)
        return result


def _decode(value):
    return json.loads(value) if isinstance(value, str) else value


def _numeric_text(value):
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,24}(?:\.[0-9]{1,24})?", value):
        return value if Decimal(value) else None
    return None
