"""Pure visible-book band math; quantities remain contracts, not base coins."""

from dataclasses import dataclass
from decimal import ROUND_DOWN, Decimal, InvalidOperation, localcontext


@dataclass(frozen=True)
class BandDepth:
    values: dict
    required_10: int


def book_band_depth(row, requested):
    """Invalid/one-sided/crossed snapshots are missing, never zero liquidity.

    Inclusive band edges: bid >= mid*(1-bps/10000), ask <= mid*(1+bps/10000).
    Exhaustion (returned < requested) proves completion even with no farther quote.
    """
    try:
        sides = {
            side: [(Decimal(str(v[0])), Decimal(str(v[1]))) for v in row[side]]
            for side in ("bids", "asks")
        }
        if requested < 1 or any(not x or len(x) > requested for x in sides.values()):
            return None
        levels = [v for side in sides.values() for v in side]
        if any(not v.is_finite() or v <= 0 for pair in levels for v in pair):
            return None
        bids, asks = sides["bids"], sides["asks"]
        if bids[0][0] >= asks[0][0]:
            return None
        for side, reverse in ((bids, True), (asks, False)):
            prices = [p for p, q in side]
            if prices != sorted(set(prices), reverse=reverse):
                return None
        # Precision covers exact products/sums of all source decimals, plus guard
        # digits for midpoint/threshold arithmetic. Coverage ratios are NUMERIC.
        min_exp = min(p.as_tuple().exponent + q.as_tuple().exponent for p, q in levels)
        max_adj = max(p.adjusted() + q.adjusted() + 1 for p, q in levels)
        price_precision = max(
            len(p.as_tuple().digits) + abs(p.as_tuple().exponent) for p, q in levels
        )
        with localcontext() as context:
            context.rounding = ROUND_DOWN
            context.prec = max(
                80, max_adj - min_exp + len(str(len(levels))) + 10, price_precision + 20
            )
            mid = (bids[0][0] + asks[0][0]) / 2
            values = {"mid": mid}
            required = []
            for name, side in (("bid", bids), ("ask", asks)):
                exhausted = len(side) < requested
                extent = mid - side[-1][0] if name == "bid" else side[-1][0] - mid
                values[name + "_exhausted"] = exhausted
                values[name + "_covered_bps"] = (
                    None
                    if exhausted
                    else (extent * 10000 / mid).quantize(
                        Decimal(".0001"), rounding=ROUND_DOWN
                    )
                )
                for bps in (5, 10, 25):
                    covered = exhausted or extent * 10000 >= mid * bps
                    edge = mid * (10000 - bps if name == "bid" else 10000 + bps) / 10000
                    total = sum(
                        (
                            p * q
                            for p, q in side
                            if (p >= edge if name == "bid" else p <= edge)
                        ),
                        Decimal(0),
                    )
                    values[f"{name}_qty_px_{bps}bps"] = total if covered else None
                first = next(
                    (
                        i + 1
                        for i, (p, q) in enumerate(side)
                        if (mid - p if name == "bid" else p - mid) * 10000 >= mid * 10
                    ),
                    None,
                )
                required.append(first or len(side))
            return BandDepth(values, max(required))
    except (InvalidOperation, ValueError, TypeError, KeyError, IndexError):
        return None


def band_invalid_reason(row, requested):
    """Classify rejected band data only; raw top20 validation is independent."""
    try:
        sides = [
            [(Decimal(str(v[0])), Decimal(str(v[1]))) for v in row[s]]
            for s in ("bids", "asks")
        ]
        if any(not side for side in sides):
            return "one_sided"
        if requested < 1 or any(len(side) > requested for side in sides):
            return "level_count"
        if any(not v.is_finite() for side in sides for pair in side for v in pair):
            return "nonfinite"
        if any(v <= 0 for side in sides for pair in side for v in pair):
            return "nonpositive"
        if sides[0][0][0] >= sides[1][0][0]:
            return "crossed"
        return "unordered"
    except (InvalidOperation, ValueError, TypeError, KeyError, IndexError):
        return "malformed"
