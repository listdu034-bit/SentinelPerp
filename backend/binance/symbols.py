"""Pure functions for Binance symbol eligibility, IDs, OKX matching, and tiers."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

import structlog

log = structlog.get_logger(__name__)

# Stablecoin (USDC) and tokenized gold (XAUT, PAXG); not crypto perpetuals.
EXCLUDED_SYMBOLS: frozenset[str] = frozenset({"USDCUSDT", "XAUTUSDT", "PAXGUSDT"})

REVIEWED_NON_ASCII_BASES: dict[str, str] = {
    "币安人生": "BIANRENSHENG",
    "我踏马来了": "WOTAMALAILE",
    "龙虾": "LONGXIA",
    "牛来": "NIULAI",
    "哈基米": "HAJIMI",
}

# OKX=Binance base aliases: AI=AIGENSYN, DATA=DATAIP, LUNA=LUNA2,
# PROS=PHAROS, QUANT=QNT, RAY=RAYSOL. Stored as Binance base -> OKX base.
REVIEWED_OKX_ALIASES: dict[str, str] = {
    "AIGENSYN": "AI",
    "DATAIP": "DATA",
    "LUNA2": "LUNA",
    "PHAROS": "PROS",
    "QNT": "QUANT",
    "RAYSOL": "RAY",
}

MULTIPLIER_PREFIXES: tuple[tuple[str, int], ...] = (
    ("1000000", 1_000_000),
    ("1000", 1_000),
    ("1M", 1_000_000),
)

OKX_PRICE_MAX_DIFF = Decimal("0.03")
OKX_STORED_PRICE_MAX_DIFF = Decimal("0.10")
_ASCII_BASE_RE = re.compile(r"^[A-Z0-9]+$", re.ASCII)
_ASCII_LETTER_RE = re.compile(r"^[A-Z]", re.ASCII)


@dataclass(frozen=True)
class OkxMatch:
    """Resolved OKX counterpart for a Binance contract."""

    okx_symbol: str | None = None
    okx_price_mult: int | None = None
    okx_price_diff_bps: float | None = None
    checked: bool = True


@dataclass(frozen=True)
class OkxPriceFailure:
    """Diagnostic record when a name/alias/multiplier candidate fails price check."""

    binance_symbol: str
    okx_symbol: str
    mult: int
    binance_mark: Decimal | None
    okx_last: Decimal | None
    diff_bps: float | None
    reason: str


def is_excluded(info: Mapping[str, Any]) -> bool:
    """Return True if an otherwise eligible TRADING contract is in EXCLUDED_SYMBOLS."""
    return (
        info.get("contractType") == "PERPETUAL"
        and info.get("quoteAsset") == "USDT"
        and info.get("marginAsset") == "USDT"
        and info.get("underlyingType") == "COIN"
        and info.get("status") == "TRADING"
        and info.get("symbol") in EXCLUDED_SYMBOLS
    )


def eligible(info: Mapping[str, Any]) -> bool:
    """Return True for active crypto USDT-margined perpetual contracts."""
    return (
        info.get("contractType") == "PERPETUAL"
        and info.get("quoteAsset") == "USDT"
        and info.get("marginAsset") == "USDT"
        and info.get("underlyingType") == "COIN"
        and info.get("status") == "TRADING"
        and info.get("symbol") not in EXCLUDED_SYMBOLS
    )


def canonical_id(base_asset: str) -> str:
    """Map a Binance base asset to our canonical `[A-Z0-9]+-USDT-SWAP` ID."""
    if not isinstance(base_asset, str) or not base_asset:
        raise ValueError("base_asset must be a non-empty string")
    if _ASCII_BASE_RE.match(base_asset):
        return f"{base_asset}-USDT-SWAP"
    reviewed = REVIEWED_NON_ASCII_BASES.get(base_asset)
    if reviewed is not None:
        return f"{reviewed}-USDT-SWAP"
    hex_points = "".join(f"{ord(ch):04X}" for ch in base_asset)
    result = f"U{hex_points}-USDT-SWAP"
    log.warning(
        "binance_unreviewed_base_asset",
        base_asset=base_asset,
        canonical_symbol=result,
    )
    return result


def parse_decimal(value: Any) -> Decimal | None:
    """Parse a finite Decimal or return None when absent/empty."""
    if value is None or value == "":
        return None
    try:
        dec = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite():
        return None
    return dec


def parse_onboard_at(info: Mapping[str, Any]) -> datetime | None:
    """Convert exchangeInfo onboardDate (epoch ms) into aware UTC datetime."""
    raw = info.get("onboardDate")
    if raw is None or raw == "":
        return None
    try:
        ms = int(raw)
    except (TypeError, ValueError):
        return None
    if ms <= 0:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def extract_filters(info: Mapping[str, Any]) -> dict[str, Decimal | None]:
    """Extract tick_size, step_size, min_qty, and min_notional from filters."""
    result: dict[str, Decimal | None] = {
        "tick_size": None,
        "step_size": None,
        "min_qty": None,
        "min_notional": None,
    }
    for filt in info.get("filters") or ():
        if not isinstance(filt, Mapping):
            continue
        kind = filt.get("filterType")
        if kind == "PRICE_FILTER":
            result["tick_size"] = parse_decimal(filt.get("tickSize"))
        elif kind == "LOT_SIZE":
            result["step_size"] = parse_decimal(filt.get("stepSize"))
            result["min_qty"] = parse_decimal(filt.get("minQty"))
        elif kind == "MIN_NOTIONAL":
            result["min_notional"] = parse_decimal(filt.get("notional"))
    return result


def resolve_canonical_ids(
    infos: Sequence[Mapping[str, Any]],
    existing_by_binance: Mapping[str, str] | None = None,
) -> tuple[dict[str, str], list[dict[str, str]]]:
    """Assign stable canonical IDs; refuse the newer symbol on any collision."""
    existing = dict(existing_by_binance or {})
    # Reserve every stored symbol ID (including inactive ones) against new claims.
    claimed_by: dict[str, str] = {
        symbol: bn_symbol for bn_symbol, symbol in existing.items()
    }

    def _sort_key(item: Mapping[str, Any]) -> tuple[int, int, str]:
        bn_symbol = str(item["symbol"])
        is_new = 0 if bn_symbol in existing else 1
        raw_onboard = item.get("onboardDate")
        try:
            onboard_ms = int(raw_onboard) if raw_onboard is not None else 10**18
        except (TypeError, ValueError):
            onboard_ms = 10**18
        return (is_new, onboard_ms, bn_symbol)

    resolved: dict[str, str] = {}
    collisions: list[dict[str, str]] = []
    for info in sorted(infos, key=_sort_key):
        bn_symbol = str(info["symbol"])
        if bn_symbol in existing:
            target = existing[bn_symbol]
        else:
            target = canonical_id(str(info["baseAsset"]))
        owner = claimed_by.get(target)
        if owner is not None and owner != bn_symbol:
            log.error(
                "binance_symbol_id_collision",
                canonical_symbol=target,
                existing_binance_symbol=owner,
                refused_binance_symbol=bn_symbol,
            )
            collisions.append(
                {
                    "symbol": target,
                    "owner": owner,
                    "refused": bn_symbol,
                }
            )
            continue
        claimed_by[target] = bn_symbol
        resolved[bn_symbol] = target
    return resolved, collisions


def strip_multiplier_prefix(base_asset: str) -> tuple[str, int] | None:
    """Strip 1000000 / 1000 / 1M prefix only when followed by an ASCII letter."""
    for prefix, mult in MULTIPLIER_PREFIXES:
        if base_asset.startswith(prefix):
            rest = base_asset[len(prefix) :]
            if rest and _ASCII_LETTER_RE.match(rest):
                return rest, mult
    return None


def eligible_okx_instruments(
    instruments: Sequence[Mapping[str, Any]],
) -> dict[str, Mapping[str, Any]]:
    """Filter OKX instruments to live, linear, USDT-settled crypto swaps."""
    result: dict[str, Mapping[str, Any]] = {}
    for inst in instruments:
        inst_id = inst.get("instId")
        if (
            isinstance(inst_id, str)
            and inst_id.endswith("-USDT-SWAP")
            and inst.get("state") == "live"
            and inst.get("ctType") == "linear"
            and inst.get("settleCcy") == "USDT"
            and str(inst.get("instCategory")) == "1"
        ):
            base = inst_id.removesuffix("-USDT-SWAP")
            result[base] = inst
    return result


def _normalize_okx_tickers(
    tickers: Mapping[str, Any] | Sequence[Mapping[str, Any]],
) -> dict[str, Decimal]:
    if isinstance(tickers, Mapping):
        out: dict[str, Decimal] = {}
        for inst_id, price in tickers.items():
            parsed = parse_decimal(price)
            if parsed is not None:
                out[str(inst_id)] = parsed
        return out
    out = {}
    for item in tickers:
        inst_id = item.get("instId")
        parsed = parse_decimal(item.get("last"))
        if isinstance(inst_id, str) and parsed is not None:
            out[inst_id] = parsed
    return out


def okx_match(
    binance_symbols: Sequence[Mapping[str, Any]],
    okx_instruments: Sequence[Mapping[str, Any]],
    okx_tickers: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    binance_marks: Mapping[str, Decimal],
    stored_mappings: Mapping[str, OkxMatch] | None = None,
) -> tuple[dict[str, OkxMatch], list[OkxPriceFailure]]:
    """Match Binance contracts to OKX counterparts with hysteresis.

    - Stored mappings are kept when prices are missing (either side) or within
      10%, and dropped only when the OKX contract is no longer live or price
      differs by >10%. A fresh name match never replaces a still-valid stored
      mapping of the same OKX symbol.
    - New mappings require <=3% price difference. Exact base match wins over
      alias and multiplier matches. One OKX symbol maps to at most one Binance
      symbol.
    """
    okx_by_base = eligible_okx_instruments(okx_instruments)
    okx_by_id = {str(inst["instId"]): inst for inst in okx_by_base.values()}
    okx_prices = _normalize_okx_tickers(okx_tickers)
    stored_map = dict(stored_mappings or {})

    matches: dict[str, OkxMatch] = {}
    price_failures: list[OkxPriceFailure] = []
    # Phase A: evaluate stored mappings first (10% hysteresis, keep on missing price).
    # okx_symbol -> list of (abs_rel_diff_or_inf, bn_symbol, OkxMatch)
    stored_claims: dict[str, list[tuple[Decimal, str, OkxMatch]]] = {}
    dropped_for_price: set[str] = set()
    kept_bn: set[str] = set()

    for entry in binance_symbols:
        bn_symbol = str(entry.get("binance_symbol") or entry["symbol"])
        matches[bn_symbol] = OkxMatch()
        prev = stored_map.get(bn_symbol)
        if prev is None or prev.okx_symbol is None:
            continue

        okx_sym = prev.okx_symbol
        mult = prev.okx_price_mult or 1
        if okx_sym not in okx_by_id:
            log.warning(
                "binance_okx_stored_not_live",
                binance_symbol=bn_symbol,
                okx_symbol=okx_sym,
            )
            continue

        bn_mark = parse_decimal(binance_marks.get(bn_symbol))
        okx_last = okx_prices.get(okx_sym)
        if bn_mark is None or bn_mark <= 0 or okx_last is None or okx_last <= 0:
            log.warning(
                "binance_okx_price_missing_kept_stored",
                binance_symbol=bn_symbol,
                okx_symbol=okx_sym,
                mult=mult,
            )
            price_failures.append(
                OkxPriceFailure(
                    binance_symbol=bn_symbol,
                    okx_symbol=okx_sym,
                    mult=mult,
                    binance_mark=bn_mark,
                    okx_last=okx_last,
                    diff_bps=prev.okx_price_diff_bps,
                    reason="missing_price_kept_stored",
                )
            )
            kept_match = OkxMatch(
                okx_symbol=okx_sym,
                okx_price_mult=prev.okx_price_mult,
                okx_price_diff_bps=prev.okx_price_diff_bps,
                checked=False,
            )
            stored_claims.setdefault(okx_sym, []).append(
                (Decimal("Infinity"), bn_symbol, kept_match)
            )
            continue

        expected = okx_last * Decimal(mult)
        rel_diff = (bn_mark / expected) - Decimal(1)
        abs_rel_diff = abs(rel_diff)
        diff_bps = float(rel_diff * Decimal(10000))
        if abs_rel_diff > OKX_STORED_PRICE_MAX_DIFF:
            log.warning(
                "binance_okx_stored_price_mismatch",
                binance_symbol=bn_symbol,
                okx_symbol=okx_sym,
                mult=mult,
                diff_bps=round(diff_bps, 2),
            )
            price_failures.append(
                OkxPriceFailure(
                    binance_symbol=bn_symbol,
                    okx_symbol=okx_sym,
                    mult=mult,
                    binance_mark=bn_mark,
                    okx_last=okx_last,
                    diff_bps=diff_bps,
                    reason="stored_price_diff_gt_10pct",
                )
            )
            dropped_for_price.add(bn_symbol)
            continue

        kept_match = OkxMatch(
            okx_symbol=okx_sym,
            okx_price_mult=mult,
            okx_price_diff_bps=diff_bps,
            checked=True,
        )
        stored_claims.setdefault(okx_sym, []).append(
            (abs_rel_diff, bn_symbol, kept_match)
        )

    locked_okx: set[str] = set()
    for okx_sym, contenders in stored_claims.items():
        contenders.sort(key=lambda item: (item[0], item[1]))
        _, win_bn, win_match = contenders[0]
        matches[win_bn] = win_match
        kept_bn.add(win_bn)
        locked_okx.add(okx_sym)
        for loser in contenders[1:]:
            log.warning(
                "binance_okx_duplicate_stored_claim",
                okx_symbol=okx_sym,
                winner_binance_symbol=win_bn,
                dropped_binance_symbol=loser[1],
            )

    # Phase B: new mappings (3% limit); never displace a locked stored mapping.
    # okx_symbol -> list of (priority, abs_rel_diff, bn_symbol, mult, diff_bps)
    new_claims: dict[str, list[tuple[int, Decimal, str, int, float]]] = {}

    for entry in binance_symbols:
        bn_symbol = str(entry.get("binance_symbol") or entry["symbol"])
        if bn_symbol in kept_bn or bn_symbol in dropped_for_price:
            continue
        base = str(entry.get("baseAsset") or entry["base_asset"])

        candidate: tuple[str, int, int] | None = None
        if base in okx_by_base:
            candidate = (str(okx_by_base[base]["instId"]), 1, 0)
        elif (
            base in REVIEWED_OKX_ALIASES and REVIEWED_OKX_ALIASES[base] in okx_by_base
        ):
            okx_base = REVIEWED_OKX_ALIASES[base]
            candidate = (str(okx_by_base[okx_base]["instId"]), 1, 1)
        else:
            stripped = strip_multiplier_prefix(base)
            if stripped is not None and stripped[0] in okx_by_base:
                okx_base, mult = stripped
                candidate = (str(okx_by_base[okx_base]["instId"]), mult, 2)

        if candidate is None:
            continue

        okx_sym, mult, priority = candidate
        if okx_sym in locked_okx:
            log.warning(
                "binance_okx_claimed_by_stored",
                binance_symbol=bn_symbol,
                okx_symbol=okx_sym,
            )
            continue

        bn_mark = parse_decimal(binance_marks.get(bn_symbol))
        okx_last = okx_prices.get(okx_sym)
        if bn_mark is None or bn_mark <= 0 or okx_last is None or okx_last <= 0:
            log.warning(
                "binance_okx_price_missing",
                binance_symbol=bn_symbol,
                okx_symbol=okx_sym,
                mult=mult,
            )
            price_failures.append(
                OkxPriceFailure(
                    binance_symbol=bn_symbol,
                    okx_symbol=okx_sym,
                    mult=mult,
                    binance_mark=bn_mark,
                    okx_last=okx_last,
                    diff_bps=None,
                    reason="missing_price",
                )
            )
            continue

        expected = okx_last * Decimal(mult)
        rel_diff = (bn_mark / expected) - Decimal(1)
        abs_rel_diff = abs(rel_diff)
        diff_bps = float(rel_diff * Decimal(10000))
        if abs_rel_diff > OKX_PRICE_MAX_DIFF:
            log.warning(
                "binance_okx_price_mismatch",
                binance_symbol=bn_symbol,
                okx_symbol=okx_sym,
                mult=mult,
                diff_bps=round(diff_bps, 2),
            )
            price_failures.append(
                OkxPriceFailure(
                    binance_symbol=bn_symbol,
                    okx_symbol=okx_sym,
                    mult=mult,
                    binance_mark=bn_mark,
                    okx_last=okx_last,
                    diff_bps=diff_bps,
                    reason="price_diff_gt_3pct",
                )
            )
            continue

        new_claims.setdefault(okx_sym, []).append(
            (priority, abs_rel_diff, bn_symbol, mult, diff_bps)
        )

    for okx_sym, contenders in new_claims.items():
        contenders.sort(key=lambda item: (item[0], item[1], item[2]))
        winner = contenders[0]
        _, _, win_bn, win_mult, win_bps = winner
        matches[win_bn] = OkxMatch(
            okx_symbol=okx_sym,
            okx_price_mult=win_mult,
            okx_price_diff_bps=win_bps,
            checked=True,
        )
        for loser in contenders[1:]:
            log.warning(
                "binance_okx_duplicate_claim",
                okx_symbol=okx_sym,
                winner_binance_symbol=win_bn,
                dropped_binance_symbol=loser[2],
            )

    return matches, price_failures


def rank_by_volume(volumes: Mapping[str, Decimal | None]) -> list[str]:
    """Order symbols by descending 24h quote volume, ties broken by symbol."""
    return sorted(
        volumes,
        key=lambda sym: (
            -(volumes[sym] if volumes[sym] is not None else Decimal(0)),
            sym,
        ),
    )


def assign_tiers(
    volumes: Mapping[str, Decimal | None],
    current: Mapping[str, str],
    daily: bool,
    limit: int = 350,
    hard_cap: int = 400,
) -> dict[str, str]:
    """Assign fast/slow ratio tiers deterministically.

    Daily runs set exact top `limit` to fast. Intraday runs only promote slow or
    new coins entering top `limit`, never demote, and never exceed `hard_cap`
    (highest volume first, ties by symbol).
    """
    if limit < 0 or hard_cap < limit:
        raise ValueError("Require 0 <= limit <= hard_cap")

    ranked = rank_by_volume(volumes)
    top_limit = set(ranked[:limit])

    if daily:
        fast = top_limit
    else:
        existing_fast = [sym for sym in ranked if current.get(sym) == "fast"]
        fast = set(existing_fast[:hard_cap])
        slots = max(0, hard_cap - len(fast))
        if slots > 0:
            candidates = [sym for sym in ranked[:limit] if sym not in fast]
            fast.update(candidates[:slots])

    return {sym: ("fast" if sym in fast else "slow") for sym in ranked}
