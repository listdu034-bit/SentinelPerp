"""Build exact OKX requests and validate manual trading risk against fresh reads."""

import asyncio
from datetime import UTC, datetime
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, InvalidOperation

from backend.exchange.okx_client import OkxUnavailable, _order_number
from backend.trading.executor import day_start
from backend.trading.manual_models import (
    Amend,
    Cancel,
    CancelTPSL,
    Close,
    Place,
)
from backend.trading.sizing import contract_size

ZERO = Decimal(0)
FEE_RATE = Decimal("0.001")
TRADE = "/api/v5/trade/"


class ManualRejected(Exception):
    """A user-facing refusal before or in response to a write."""


def number(value, *, positive=False):
    try:
        result = Decimal(str(value))
    except (ValueError, InvalidOperation):
        raise OkxUnavailable("OKX 未返回有效的交易数据") from None
    if (
        not result.is_finite()
        or abs(result) > Decimal("1e24")
        or (result and result.adjusted() < -24)
        or (positive and result <= 0)
    ):
        raise OkxUnavailable("OKX 未返回有效的交易数据")
    return result


def optional_price(value):
    return None if value in (None, "", "0", 0) else number(value, positive=True)


def entry_order(row):
    reduce = row.get("reduceOnly")
    side = row.get("side")
    pos_side = row.get("posSide")
    if side not in {"buy", "sell"} or reduce not in {
        True,
        False,
        "true",
        "false",
        "",
        None,
    }:
        raise OkxUnavailable("无法确认挂单方向")
    if reduce in {True, "true"}:
        return False
    if pos_side in {"long", "short"}:
        return (pos_side == "long") == (side == "buy")
    if pos_side in {"net", "", None} and reduce in {False, "false"}:
        return True
    raise OkxUnavailable("无法确认挂单是否为开仓单")


def position_side(row):
    side = row.get("posSide")
    if side in {"long", "short"}:
        return side
    if side == "net":
        return "long" if number(row.get("pos")) > 0 else "short"
    raise OkxUnavailable("无法确认持仓方向")


def round_step(value, step, rounding):
    return (value / step).to_integral_value(rounding=rounding) * step


def round_trigger(value, tick, side, *, stop):
    up = (side == "long") != stop
    return round_step(value, tick, ROUND_CEILING if up else ROUND_FLOOR)


def require_bracket(side, entry, stop, take):
    direction = 1 if side == "long" else -1
    if stop is not None and (stop <= 0 or (entry - stop) * direction <= 0):
        raise ManualRejected("止损必须位于价格的亏损方向")
    if take is not None and (take <= 0 or (take - entry) * direction <= 0):
        raise ManualRejected("止盈必须位于价格的盈利方向")


def contract_summary(symbol, instruments, ticker):
    inst = next((row for row in instruments if row.get("instId") == symbol), None)
    last = number(ticker.get("last"), positive=True)
    if not inst:
        return {"symbol": symbol, "last": last, "tradable": False}
    tick = number(inst.get("tickSz"), positive=True)
    lot = number(inst.get("lotSz"), positive=True)
    minimum = number(inst.get("minSz"), positive=True)
    ct_val = number(inst.get("ctVal"), positive=True)
    leverage = number(inst.get("lever"), positive=True)
    return {
        "symbol": symbol,
        "last": last,
        "tick": tick,
        "lot": lot,
        "min_size": minimum,
        "ct_val": ct_val,
        "min_notional_usdt": minimum * ct_val * last,
        "max_leverage": min(5, int(leverage)),
        "tradable": inst.get("state") == "live"
        and inst.get("ctType") == "linear"
        and inst.get("settleCcy") == "USDT"
        and symbol.endswith("-USDT-SWAP"),
    }


async def market_contract(client, symbol):
    instruments, ticker = await asyncio.gather(
        client.account_instruments(), client.ticker(symbol)
    )
    return contract_summary(symbol, instruments, ticker)


def _order_summary(symbol, side, size, ct, price, leverage, stop=None, take=None):
    notional = size * ct * price
    return {
        "symbol": symbol,
        "side": side,
        "price": price,
        "size": size,
        "notional_usdt": notional,
        "est_fee_usdt": notional * FEE_RATE,
        "margin_usdt": notional / leverage,
        "leverage": leverage,
        "sl_px": stop,
        "tp_px": take,
        "sl_distance_pct": None if stop is None else abs(price - stop) * 100 / price,
        "tp_distance_pct": None if take is None else abs(take - price) * 100 / price,
        "est_loss_usdt": None if stop is None else abs(price - stop) * size * ct,
        "est_profit_usdt": None if take is None else abs(take - price) * size * ct,
        "warnings": ["手续费按 0.1% 估算，实际成交价和费用可能变化"],
    }


def _limit_price(value, last, tick, side):
    price = round_step(value, tick, ROUND_FLOOR if side == "long" else ROUND_CEILING)
    if price <= 0 or abs(price - last) > last / 10:
        raise ManualRejected("限价必须在最新价的 ±10% 以内")
    return price


def _size(value, contract):
    size = round_step(value, contract["lot"], ROUND_FLOOR)
    if size < contract["min_size"]:
        raise ManualRejected("数量低于 OKX 最小下单数量")
    return size


def _bracket_fields(stop, take, *, amend=False):
    fields = {}
    for prefix, price in (("sl", stop), ("tp", take)):
        if price is not None:
            trigger, execution, trigger_type = (
                f"{prefix}TriggerPx",
                f"{prefix}OrdPx",
                f"{prefix}TriggerPxType",
            )
            if amend:
                trigger = "new" + trigger[0].upper() + trigger[1:]
                execution = "new" + execution[0].upper() + execution[1:]
                trigger_type = "new" + trigger_type[0].upper() + trigger_type[1:]
            fields.update({trigger: _order_number(price), execution: "-1"})
            fields[trigger_type] = "last"
    return fields


def _positions(rows):
    result = [row for row in rows if number(row.get("pos")) != 0]
    if any(
        not isinstance(row.get("instId"), str) or not row["instId"] for row in result
    ):
        raise OkxUnavailable("OKX 未返回有效的持仓合约")
    return result


def _entries(rows):
    result = [row for row in rows if entry_order(row)]
    if any(
        not isinstance(row.get("instId"), str) or not row["instId"] for row in result
    ):
        raise OkxUnavailable("OKX 未返回有效的挂单合约")
    return result


async def _risk(
    db,
    client,
    env,
    settings,
    contract,
    positions,
    orders,
    *,
    symbol,
    notional,
    margin,
    leverage,
    replace_id=None,
    opening=False,
):
    if not settings.enabled:
        raise ManualRejected("手动交易未开启")
    if not contract["tradable"]:
        raise ManualRejected("这个账户暂时不能交易此合约")
    if leverage > min(settings.max_leverage, contract["max_leverage"]):
        raise ManualRejected("杠杆超过当前上限")
    now = datetime.now(UTC)
    balance, history = await asyncio.gather(
        client.balance(),
        client.daily_positions_history(int(day_start(now).timestamp() * 1000)),
    )
    details = balance.get("details")
    if not isinstance(details, list):
        raise OkxUnavailable("无法读取可用 USDT")
    usdt = next(
        (row for row in details if isinstance(row, dict) and row.get("ccy") == "USDT"),
        None,
    )
    if not usdt:
        raise OkxUnavailable("无法读取可用 USDT")
    available = number(usdt.get("availBal"))
    if available < margin:
        raise ManualRejected("可用 USDT 不足以覆盖预计保证金")
    realized = ZERO
    for row in history:
        if not str(row.get("instId", "")).endswith("-USDT-SWAP"):
            raise OkxUnavailable("无法按 USDT 确认当日已实现盈亏")
        # OKX realizedPnl already includes fees, funding and liquidation penalties.
        realized += number(row.get("realizedPnl"))
    if realized <= -settings.daily_loss_usdt:
        raise ManualRejected("已达到当日亏损上限")

    entries = _entries(orders)
    symbols = {symbol} | {row["instId"] for row in positions + entries}
    if len(symbols) > settings.max_positions:
        raise ManualRejected("持仓和开仓挂单的合约数量超过上限")
    current = sum(
        (
            abs(number(row.get("notionalUsd")))
            for row in positions
            if row["instId"] == symbol
        ),
        ZERO,
    )
    ct, last = contract["ct_val"], contract["last"]
    for row in entries:
        if row["instId"] != symbol or (replace_id and row.get("ordId") == replace_id):
            continue
        price = max(optional_price(row.get("px")) or last, last)
        remaining = number(row.get("sz"), positive=True) - number(row.get("accFillSz"))
        if remaining < 0:
            raise OkxUnavailable("无法确认挂单剩余数量")
        current += remaining * ct * price
    if current + notional > settings.max_notional_usdt:
        raise ManualRejected("本合约持仓和开仓挂单合计超过金额上限")
    if env == "live" and opening:
        bot_active = await db.fetchval(
            """SELECT EXISTS(SELECT 1 FROM trade_bot_trades
            WHERE exchange = 'okx' AND env = 'live'
              AND symbol = $1 AND status IN ('pending','open'))""",
            symbol,
        )
        if bot_active:
            raise ManualRejected("实盘自动交易正在使用此合约")


def _find(rows, key, value, error):
    row = next((row for row in rows if row.get(key) == value), None)
    if row is None:
        raise ManualRejected(error)
    return row


def _plan(action, symbol, writes, summary, *, target=None, risk_increasing=False):
    return {
        "action": action.model_dump(mode="json", exclude_none=True),
        "symbol": symbol,
        "writes": writes,
        "summary": summary,
        "target": target,
        "risk_increasing": risk_increasing,
    }


def _position(positions, symbol, side):
    matching = [
        row
        for row in positions
        if row["instId"] == symbol
        and position_side(row) == side
        and row.get("mgnMode") == "isolated"
    ]
    if len(matching) != 1:
        raise ManualRejected("没有可操作的逐仓持仓")
    return matching[0]


async def plan_order(db, client, env, config, settings, action, cl_ord_id):
    mode = config.get("posMode")
    if mode not in {"long_short_mode", "net_mode"}:
        raise ManualRejected("账户持仓模式暂不支持")
    hedge = mode == "long_short_mode"
    if isinstance(action, Place):
        if config.get("acctLv") not in {"2", "3", "4"}:
            raise ManualRejected("请在 OKX 启用支持永续合约的账户模式")
        if not settings.enabled:
            raise ManualRejected("手动交易未开启")
        return await _place(db, client, env, settings, action, cl_ord_id, hedge)
    if isinstance(action, (Amend, Cancel)):
        return await _pending(db, client, env, config, settings, action)
    if isinstance(action, Close):
        positions = _positions(await client.positions())
        row = _position(positions, action.symbol, action.side)
        body = {"instId": action.symbol, "mgnMode": "isolated", "autoCxl": True}
        if hedge:
            body["posSide"] = action.side
        size = abs(number(row.get("pos")))
        return _plan(
            action,
            action.symbol,
            [[TRADE + "close-position", body]],
            {
                "symbol": action.symbol,
                "side": action.side,
                "size": size,
                "warnings": ["按市价平掉该方向的全部逐仓持仓，并取消相关挂单"],
            },
            target={"pos_id": row.get("posId"), "size": _order_number(size)},
        )
    return await _tpsl(db, client, env, config, settings, action)


async def _place(db, client, env, settings, action, cl_ord_id, hedge):
    symbol, side = action.symbol, action.side
    contract, raw_positions, orders = await asyncio.gather(
        market_contract(client, symbol),
        client.positions(),
        client.manual_pending_orders(),
    )
    if not contract["tradable"]:
        raise ManualRejected("这个账户暂时不能交易此合约")
    positions = _positions(raw_positions)
    last, tick, ct = contract["last"], contract["tick"], contract["ct_val"]
    entries = _entries(orders)
    on_symbol = [row for row in positions + entries if row["instId"] == symbol]
    if any(
        row.get("mgnMode", row.get("tdMode")) != "isolated"
        or number(row.get("lever"), positive=True) != action.leverage
        for row in on_symbol
    ):
        raise ManualRejected("请使用该合约现有的逐仓杠杆，或先处理已有仓位和挂单")
    if not hedge and (
        any(row["instId"] == symbol and position_side(row) != side for row in positions)
        or any(
            row["instId"] == symbol and (row["side"] == "buy") != (side == "long")
            for row in entries
        )
    ):
        raise ManualRejected("净持仓模式下请先处理该合约反向持仓和挂单")
    limit = _limit_price(action.px, last, tick, side) if action.px is not None else None
    price = limit or last
    size = (
        contract_size(
            action.notional_usdt,
            Decimal(1),
            price,
            ct,
            contract["lot"],
            contract["min_size"],
        )
        if action.size is None
        else _size(action.size, contract)
    )
    if size is None:
        raise ManualRejected("金额低于 OKX 最小下单金额")
    stop = round_trigger(action.sl_px, tick, side, stop=True)
    take = round_trigger(action.tp_px, tick, side, stop=False) if action.tp_px else None
    require_bracket(side, price, stop, take)
    require_bracket(side, last, stop, take)
    summary = _order_summary(symbol, side, size, ct, price, action.leverage, stop, take)
    await _risk(
        db,
        client,
        env,
        settings,
        contract,
        positions,
        orders,
        symbol=symbol,
        notional=size * ct * max(last, price),
        margin=size * ct * max(last, price) / action.leverage + summary["est_fee_usdt"],
        leverage=action.leverage,
        opening=True,
    )
    order = {
        "instId": symbol,
        "tdMode": "isolated",
        "side": "buy" if side == "long" else "sell",
        "ordType": action.type,
        "sz": _order_number(size),
        "clOrdId": cl_ord_id,
        "attachAlgoOrds": [_bracket_fields(stop, take)],
    }
    leverage = {"instId": symbol, "mgnMode": "isolated", "lever": str(action.leverage)}
    if hedge:
        order["posSide"] = leverage["posSide"] = side
    else:
        order["reduceOnly"] = False
    if limit is not None:
        order["px"] = _order_number(limit)
    normalized = action.model_copy(
        update={
            "size": size,
            "notional_usdt": None,
            "px": limit,
            "sl_px": stop,
            "tp_px": take,
        }
    )
    return _plan(
        normalized,
        symbol,
        [["/api/v5/account/set-leverage", leverage], [TRADE + "order", order]],
        summary,
        risk_increasing=True,
    )


async def _pending(db, client, env, config, settings, action):
    orders = await client.manual_pending_orders()
    row = _find(orders, "ordId", action.ord_id, "找不到这笔待成交的开仓单")
    if not entry_order(row):
        raise ManualRejected("此操作仅适用于开仓挂单")
    symbol = row["instId"]
    side = "long" if row["side"] == "buy" else "short"
    body = {"instId": symbol, "ordId": action.ord_id}
    target = {
        key: row.get(key)
        for key in ("side", "posSide", "px", "sz", "accFillSz", "tdMode")
    }
    if isinstance(action, Cancel):
        return _plan(
            action,
            symbol,
            [[TRADE + "cancel-order", body]],
            {"symbol": symbol, "side": side, "warnings": ["撤销尚未成交的数量"]},
        )
    if not settings.enabled:
        raise ManualRejected("手动交易未开启")
    if config.get("acctLv") not in {"2", "3", "4"}:
        raise ManualRejected("请在 OKX 启用支持永续合约的账户模式")
    if row.get("tdMode") != "isolated" or row.get("ordType") not in {
        "limit",
        "post_only",
    }:
        raise ManualRejected("只能修改逐仓普通限价开仓单")
    contract, raw_positions = await asyncio.gather(
        market_contract(client, symbol), client.positions()
    )
    if not contract["tradable"]:
        raise ManualRejected("这个账户暂时不能交易此合约")
    positions = _positions(raw_positions)
    last, tick, ct = contract["last"], contract["tick"], contract["ct_val"]
    price = _limit_price(
        action.new_px or number(row.get("px"), positive=True), last, tick, side
    )
    size = _size(action.new_size or number(row.get("sz"), positive=True), contract)
    previous_remaining = number(row.get("sz"), positive=True) - number(
        row.get("accFillSz")
    )
    remaining = size - number(row.get("accFillSz"))
    if remaining < contract["min_size"]:
        raise ManualRejected("修改后的待成交数量低于最小下单数量")
    attachments = row.get("attachAlgoOrds")
    if (
        not isinstance(attachments, list)
        or len(attachments) != 1
        or not isinstance(attachments[0], dict)
    ):
        raise ManualRejected("只能修改已附单一止损的开仓单")
    bracket = attachments[0]
    stop, take = (
        optional_price(bracket.get("slTriggerPx")),
        optional_price(bracket.get("tpTriggerPx")),
    )
    if stop is None:
        raise ManualRejected("开仓挂单必须附带止损")
    require_bracket(side, price, stop, take)
    require_bracket(side, last, stop, take)
    leverage = number(row.get("lever"), positive=True)
    summary = _order_summary(symbol, side, remaining, ct, price, leverage, stop, take)
    old_value = previous_remaining * ct * number(row.get("px"), positive=True)
    new_value = remaining * ct * max(price, last)
    await _risk(
        db,
        client,
        env,
        settings,
        contract,
        positions,
        orders,
        symbol=symbol,
        notional=new_value,
        margin=max(ZERO, (new_value - old_value) / leverage),
        leverage=leverage,
        replace_id=action.ord_id,
        opening=True,
    )
    body["cxlOnFail"] = False
    if action.new_px is not None:
        body["newPx"] = _order_number(price)
    if action.new_size is not None:
        body["newSz"] = _order_number(size)
    target.update(sl=_order_number(stop), tp=_order_number(take) if take else None)
    return _plan(
        action,
        symbol,
        [[TRADE + "amend-order", body]],
        summary,
        target=target,
        risk_increasing=True,
    )


async def _tpsl(db, client, env, config, settings, action):
    oco, conditional = await asyncio.gather(
        client.pending_algos("oco"), client.pending_algos("conditional")
    )
    row = _find(oco + conditional, "algoId", action.algo_id, "找不到这笔止盈止损单")
    if row.get("side") not in {"buy", "sell"} or row.get("tdMode") != "isolated":
        raise ManualRejected("只能操作逐仓止盈止损单")
    side = "long" if row["side"] == "sell" else "short"
    if config.get("posMode") == "long_short_mode" and row.get("posSide") != side:
        raise ManualRejected("无法确认止盈止损单对应的持仓方向")
    symbol = row["instId"]
    stop, take = (
        optional_price(row.get("slTriggerPx")),
        optional_price(row.get("tpTriggerPx")),
    )
    if stop is None and take is None:
        raise ManualRejected("无法确认这笔止盈止损单的触发价格")
    target = {
        key: row.get(key)
        for key in ("slTriggerPx", "tpTriggerPx", "side", "posSide", "sz")
    }
    body = {"instId": symbol, "algoId": action.algo_id}
    warnings = []
    if isinstance(action, CancelTPSL):
        reducing = stop is None
        stop_after = take_after = None
        writes = [[TRADE + "cancel-algos", [body]]]
        if stop is not None:
            warnings.append("撤销后这个仓位没有止损")
    else:
        contract = await market_contract(client, symbol)
        if not contract["tradable"]:
            raise ManualRejected("这个账户暂时不能交易此合约")
        tick, last = contract["tick"], contract["last"]
        stop_after = (
            round_trigger(action.sl_px, tick, side, stop=True) if action.sl_px else stop
        )
        take_after = (
            round_trigger(action.tp_px, tick, side, stop=False)
            if action.tp_px
            else take
        )
        require_bracket(side, last, stop_after, take_after)
        loosens = stop is not None and (
            stop_after < stop if side == "long" else stop_after > stop
        )
        reducing = not loosens
        body.update(
            _bracket_fields(
                stop_after if action.sl_px else None,
                take_after if action.tp_px else None,
                amend=True,
            )
        )
        body["cxlOnFail"] = False
        writes = [[TRADE + "amend-algos", body]]
    summary = {
        "symbol": symbol,
        "side": side,
        "sl_px": stop_after,
        "tp_px": take_after,
        "warnings": warnings,
    }
    if not reducing:
        if not settings.enabled:
            raise ManualRejected("手动交易未开启，不能移除或放宽止损")
        if config.get("acctLv") not in {"2", "3", "4"}:
            raise ManualRejected("请在 OKX 启用支持永续合约的账户模式")
        contract, raw_positions, orders = await asyncio.gather(
            market_contract(client, symbol),
            client.positions(),
            client.manual_pending_orders(),
        )
        positions = _positions(raw_positions)
        pos = _position(positions, symbol, side)
        await _risk(
            db,
            client,
            env,
            settings,
            contract,
            positions,
            orders,
            symbol=symbol,
            notional=ZERO,
            margin=ZERO,
            leverage=number(pos.get("lever"), positive=True),
        )
    return _plan(
        action, symbol, writes, summary, target=target, risk_increasing=not reducing
    )
