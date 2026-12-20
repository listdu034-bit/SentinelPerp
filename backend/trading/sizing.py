"""Decimal contract sizing and outward bracket rounding."""

from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal

from backend.library.bracket import SL, TP

X2_LONG_SL_MULT = Decimal("0.90")
E1A_SHORT_SL_MULT = Decimal("1.20")


def floor_size_to_lot(size, lot, minimum):
    if size <= 0 or lot <= 0 or minimum <= 0:
        return None
    contracts = (size / lot).to_integral_value(rounding=ROUND_FLOOR) * lot
    return contracts if contracts >= minimum else None


def contract_size_notional(notional, price, ct_val, lot, minimum):
    if notional <= 0 or price <= 0 or ct_val <= 0 or lot <= 0 or minimum <= 0:
        return None
    contracts = (notional / (price * ct_val * lot)).to_integral_value(
        rounding=ROUND_FLOOR
    ) * lot
    return contracts if contracts >= minimum else None


def contract_size(available, pct, price, ct_val, lot, minimum):
    contracts = (available * pct / (price * ct_val * lot)).to_integral_value(
        rounding=ROUND_FLOOR
    ) * lot
    return contracts if contracts >= minimum else None


def bracket_prices(price, tick, side):
    direction = 1 if side == "long" else -1
    tp = price * (1 + direction * Decimal(str(TP)))
    sl = price * (1 - direction * Decimal(str(SL)))
    upper = ROUND_CEILING if direction == 1 else ROUND_FLOOR
    lower = ROUND_FLOOR if direction == 1 else ROUND_CEILING
    return (
        (tp / tick).to_integral_value(rounding=upper) * tick,
        (sl / tick).to_integral_value(rounding=lower) * tick,
    )


def x2_long_stop_price(price: Decimal, tick: Decimal) -> Decimal | None:
    """Compute X2 long SL (-10%), rounded toward entry (CEILING) so loss <= 10%."""
    if price <= 0 or tick <= 0:
        return None
    raw = price * X2_LONG_SL_MULT
    sl = (raw / tick).to_integral_value(rounding=ROUND_CEILING) * tick
    if sl <= 0 or sl >= price:
        return None
    return sl


def e1a_short_stop_price(
    price: Decimal, tick: Decimal, ref_high: Decimal
) -> Decimal | None:
    """Compute E1a short SL = min(ref_high, price*1.20), rounded down to tick."""
    if price <= 0 or tick <= 0 or ref_high <= 0 or price >= ref_high:
        return None
    raw = min(ref_high, price * E1A_SHORT_SL_MULT)
    sl = (raw / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
    if sl <= price:
        return None
    return sl
