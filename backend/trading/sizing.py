"""Decimal contract sizing and outward bracket rounding."""

from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal

from backend.library.bracket import SL, TP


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
