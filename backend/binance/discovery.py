"""Discovery and transactional upsert for the Binance symbol catalog (Step S1)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import ccxt.async_support as ccxt
import structlog

from backend.binance.rest import BinanceRestClient, RateLimited
from backend.binance.symbols import (
    OkxMatch,
    OkxPriceFailure,
    assign_tiers,
    eligible,
    eligible_okx_instruments,
    extract_filters,
    is_excluded,
    okx_match,
    parse_decimal,
    parse_onboard_at,
    rank_by_volume,
    resolve_canonical_ids,
)

log = structlog.get_logger(__name__)

MIN_ACTIVE_SYMBOLS = 300
MAX_ACTIVE_DROP_RATIO = Decimal("0.20")
MIN_SIDE_COVERAGE_RATIO = Decimal("0.90")
MIN_OKX_ELIGIBLE_INSTRUMENTS = 100
MAX_OKX_DROP_RATIO = Decimal("0.20")
MIN_OKX_TICKER_COVERAGE_RATIO = Decimal("0.90")
DEFAULT_FUNDING_INTERVAL_HOURS = 8
DEFAULT_OKX_TIMEOUT_SECONDS = 15.0
# Transaction advisory lock serializing non-dry bn_symbols refreshes.
# Reserved in the 4202xx namespace (next unused after trading LIVE_LOCK=420229).
BN_SYMBOLS_LOCK = 420230


class PartialCatalogError(RuntimeError):
    """Raised when Binance returns too few eligible coins or an abrupt drop."""


class OkxPublicSource:
    """Thin ccxt.async_support.okx reader for cross-venue symbol mapping only."""

    def __init__(
        self,
        base_url: str = "https://www.okx.com",
        *,
        timeout: float = DEFAULT_OKX_TIMEOUT_SECONDS,
        exchange: Any = None,
        fetch_transport: Callable[..., Awaitable[Any]] | None = None,
    ):
        self.base_url = base_url.rstrip("/")
        self.timeout = float(timeout)
        self._owns_exchange = exchange is None
        if exchange is None:
            exchange = ccxt.okx(
                {
                    "enableRateLimit": False,
                    "timeout": int(self.timeout * 1000),
                }
            )
            exchange.urls["api"]["rest"] = self.base_url
        self.exchange = exchange
        if fetch_transport is not None:
            self.exchange.fetch = fetch_transport

    async def __aenter__(self) -> OkxPublicSource:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()

    async def close(self) -> None:
        if self._owns_exchange and self.exchange is not None:
            close_fn = getattr(self.exchange, "close", None)
            if callable(close_fn):
                await close_fn()

    @staticmethod
    def _unwrap_data(payload: Any, endpoint: str) -> list[dict]:
        if not isinstance(payload, Mapping) or str(payload.get("code")) != "0":
            code = payload.get("code") if isinstance(payload, Mapping) else None
            raise RuntimeError(f"OKX error code {code} on {endpoint}")
        data = payload.get("data")
        if not isinstance(data, list):
            raise RuntimeError(f"OKX invalid data payload on {endpoint}")
        return data

    async def fetch(self) -> tuple[list[dict], list[dict]]:
        params = {"instType": "SWAP"}
        inst_payload = await self.exchange.publicGetPublicInstruments(params)
        tick_payload = await self.exchange.publicGetMarketTickers(params)
        return (
            self._unwrap_data(inst_payload, "publicGetPublicInstruments"),
            self._unwrap_data(tick_payload, "publicGetMarketTickers"),
        )


@dataclass
class RefreshReport:
    """Summary returned by discovery.refresh for logging and CLI reporting."""

    dry_run: bool
    active_count: int
    excluded_count: int
    fast_count: int
    slow_count: int
    added: int = 0
    relisted: int = 0
    removed: int = 0
    promoted: int = 0
    demoted: int = 0
    unchanged: int = 0
    okx_available: bool = False
    okx_matched_count: int = 0
    okx_unmatched: list[str] = field(default_factory=list)
    okx_price_failures: list[OkxPriceFailure] = field(default_factory=list)
    chinese_ids: list[tuple[str, str, str]] = field(default_factory=list)
    collisions: list[dict[str, str]] = field(default_factory=list)


def _parse_funding_info(
    rows: Any,
) -> dict[str, tuple[int, Decimal | None, Decimal | None]]:
    result: dict[str, tuple[int, Decimal | None, Decimal | None]] = {}
    if not isinstance(rows, list):
        return result
    for item in rows:
        if not isinstance(item, Mapping):
            continue
        bn_symbol = item.get("symbol")
        if not isinstance(bn_symbol, str):
            continue
        raw_interval = item.get("fundingIntervalHours")
        try:
            interval = (
                int(raw_interval)
                if raw_interval is not None
                else DEFAULT_FUNDING_INTERVAL_HOURS
            )
        except (TypeError, ValueError):
            interval = DEFAULT_FUNDING_INTERVAL_HOURS
        cap = parse_decimal(item.get("adjustedFundingRateCap"))
        floor = parse_decimal(item.get("adjustedFundingRateFloor"))
        result[bn_symbol] = (interval, cap, floor)
    return result


def _parse_volumes(rows: Any) -> dict[str, Decimal]:
    result: dict[str, Decimal] = {}
    if not isinstance(rows, list):
        return result
    for item in rows:
        if not isinstance(item, Mapping):
            continue
        bn_symbol = item.get("symbol")
        vol = parse_decimal(item.get("quoteVolume"))
        if isinstance(bn_symbol, str) and vol is not None:
            result[bn_symbol] = vol
    return result


def _parse_marks(rows: Any) -> dict[str, Decimal]:
    result: dict[str, Decimal] = {}
    if not isinstance(rows, list):
        return result
    for item in rows:
        if not isinstance(item, Mapping):
            continue
        bn_symbol = item.get("symbol")
        mark = parse_decimal(item.get("markPrice"))
        if isinstance(bn_symbol, str) and mark is not None:
            result[bn_symbol] = mark
    return result


def _same_value(left: Any, right: Any) -> bool:
    if left is None or right is None:
        return left is right
    if isinstance(left, Decimal) and isinstance(right, Decimal):
        return left == right
    return left == right


_METADATA_FIELDS = (
    "display_name",
    "status",
    "exchange_status",
    "onboard_at",
    "inactive_at",
    "tick_size",
    "step_size",
    "min_qty",
    "min_notional",
    "funding_interval_hours",
    "funding_cap",
    "funding_floor",
    "ratio_tier",
    "tier_since",
    "okx_symbol",
    "okx_price_mult",
)


def _metadata_changed(existing: Mapping[str, Any], new_row: Mapping[str, Any]) -> bool:
    return any(not _same_value(existing[key], new_row[key]) for key in _METADATA_FIELDS)


async def _fetch_okx(
    okx_source: Any,
) -> tuple[bool, list[dict], list[dict]]:
    if okx_source is None:
        return False, [], []
    try:
        if hasattr(okx_source, "fetch") and callable(okx_source.fetch):
            instruments, tickers = await okx_source.fetch()
        elif callable(okx_source):
            instruments, tickers = await okx_source()
        else:
            raise TypeError("okx_source must be callable or define fetch()")
        inst_list, ticker_list = list(instruments), list(tickers)
        if not inst_list or not ticker_list:
            log.warning(
                "binance_discovery_okx_empty",
                instruments=len(inst_list),
                tickers=len(ticker_list),
            )
            return False, [], []
        return True, inst_list, ticker_list
    except Exception as exc:
        log.warning(
            "binance_discovery_okx_failed",
            error_type=type(exc).__name__,
            error=str(exc)[:200],
        )
        return False, [], []


def _is_non_ascii(text: str) -> bool:
    return not text.isascii()


_INSERT_SYMBOL_SQL = """
INSERT INTO bn_symbols (
    symbol, binance_symbol, display_name, status, exchange_status,
    onboard_at, first_seen_at, last_seen_at, inactive_at,
    tick_size, step_size, min_qty, min_notional,
    funding_interval_hours, funding_cap, funding_floor,
    quote_volume_24h, ratio_tier, tier_since,
    okx_symbol, okx_price_mult, okx_checked_at, okx_price_diff_bps,
    updated_at, funding_interval_changed_at
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9,
    $10, $11, $12, $13,
    $14, $15, $16,
    $17, $18, $19,
    $20, $21, $22, $23,
    $24, $25
)
"""

_UPDATE_FULL_SQL = """
UPDATE bn_symbols SET
    display_name = $2,
    status = $3,
    exchange_status = $4,
    onboard_at = $5,
    last_seen_at = $6,
    inactive_at = $7,
    tick_size = $8,
    step_size = $9,
    min_qty = $10,
    min_notional = $11,
    funding_interval_hours = $12,
    funding_cap = $13,
    funding_floor = $14,
    quote_volume_24h = $15,
    ratio_tier = $16,
    tier_since = $17,
    okx_symbol = $18,
    okx_price_mult = $19,
    okx_checked_at = $20,
    okx_price_diff_bps = $21,
    updated_at = $22,
    funding_interval_changed_at = $23
WHERE symbol = $1
"""

_UPDATE_HEARTBEAT_SQL = """
UPDATE bn_symbols SET
    last_seen_at = $2,
    quote_volume_24h = $3,
    okx_checked_at = $4,
    okx_price_diff_bps = $5,
    updated_at = $6
WHERE symbol = $1
"""

_UPDATE_INACTIVE_SQL = """
UPDATE bn_symbols SET
    status = 'inactive',
    exchange_status = $2,
    inactive_at = COALESCE(inactive_at, $3),
    updated_at = $3
WHERE symbol = $1
"""

_INSERT_TIER_CHANGE_SQL = """
INSERT INTO bn_symbol_tier_changes (
    symbol, changed_at, tier, rank, quote_volume_24h
) VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (symbol, changed_at) DO UPDATE SET
    tier = EXCLUDED.tier,
    rank = EXCLUDED.rank,
    quote_volume_24h = EXCLUDED.quote_volume_24h
"""


def _parse_okx_positive_tickers(rows: Any) -> dict[str, Decimal]:
    result: dict[str, Decimal] = {}
    if not isinstance(rows, list):
        return result
    for item in rows:
        if not isinstance(item, Mapping):
            continue
        inst_id = item.get("instId")
        last = parse_decimal(item.get("last"))
        if isinstance(inst_id, str) and last is not None and last > 0:
            result[inst_id] = last
    return result


async def refresh(
    db_pool: Any,
    client: BinanceRestClient,
    okx_source: Any,
    now: datetime | None = None,
    *,
    daily: bool = False,
    dry_run: bool = False,
    fast_limit: int = 350,
    hard_cap: int = 400,
    min_active: int = MIN_ACTIVE_SYMBOLS,
    max_drop_ratio: Decimal = MAX_ACTIVE_DROP_RATIO,
    min_okx_instruments: int = MIN_OKX_ELIGIBLE_INSTRUMENTS,
) -> RefreshReport:
    """Fetch Binance/OKX public data, validate, and upsert bn_symbols atomically."""
    if now is None:
        now = datetime.now(timezone.utc)
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    now = now.astimezone(timezone.utc)

    # Sequential GETs respect the client's 429/418/403 latch immediately.
    exchange_info = await client.exchange_info()
    funding_info_raw = await client.funding_info()
    ticker_24h_raw = await client.ticker_24hr()
    try:
        premium_index_raw = await client.premium_index()
    except RateLimited:
        raise
    except (ccxt.BaseError, TimeoutError, OSError) as exc:
        log.warning(
            "binance_discovery_premium_index_failed",
            error_type=type(exc).__name__,
            error=str(exc)[:200],
        )
        premium_index_raw = []

    raw_symbols = (
        exchange_info.get("symbols") if isinstance(exchange_info, Mapping) else None
    )
    if not isinstance(raw_symbols, list):
        raise PartialCatalogError("exchangeInfo missing symbols list")
    if not isinstance(funding_info_raw, list) or not funding_info_raw:
        raise PartialCatalogError("fundingInfo payload is empty or not a list")
    if not isinstance(ticker_24h_raw, list):
        raise PartialCatalogError("ticker/24hr payload is not a list")

    funding_map = _parse_funding_info(funding_info_raw)
    if not funding_map:
        raise PartialCatalogError("fundingInfo payload contained no valid rows")
    volume_map = _parse_volumes(ticker_24h_raw)
    mark_map = _parse_marks(premium_index_raw)
    if not mark_map:
        log.warning("binance_discovery_empty_premium_index")

    okx_available, okx_instruments, okx_tickers = await _fetch_okx(okx_source)

    raw_status_by_bn: dict[str, str] = {}
    eligible_infos: list[Mapping[str, Any]] = []
    seen_bn_symbols: set[str] = set()
    excluded_count = 0
    for item in raw_symbols:
        if not isinstance(item, Mapping) or not isinstance(item.get("symbol"), str):
            continue
        bn_sym = item["symbol"]
        if bn_sym in seen_bn_symbols:
            log.warning(
                "binance_discovery_duplicate_exchange_symbol",
                binance_symbol=bn_sym,
            )
            continue
        seen_bn_symbols.add(bn_sym)
        raw_status_by_bn[bn_sym] = str(item.get("status") or "UNKNOWN")
        if is_excluded(item):
            excluded_count += 1
        elif eligible(item):
            eligible_infos.append(item)

    async def _execute_with_conn(conn: Any | None) -> RefreshReport:
        existing_rows: list[Mapping[str, Any]] = []
        if conn is not None:
            if not dry_run:
                await conn.execute("SELECT pg_advisory_xact_lock($1)", BN_SYMBOLS_LOCK)
            sql = "SELECT * FROM bn_symbols"
            if not dry_run:
                sql += " FOR UPDATE"
            existing_rows = list(await conn.fetch(sql))

        existing_by_bn = {str(r["binance_symbol"]): dict(r) for r in existing_rows}
        existing_id_map = {bn: str(r["symbol"]) for bn, r in existing_by_bn.items()}
        stored_active_count = sum(1 for r in existing_rows if r["status"] == "active")

        resolved_ids, collisions = resolve_canonical_ids(
            eligible_infos, existing_id_map
        )
        active_infos = [
            info for info in eligible_infos if str(info["symbol"]) in resolved_ids
        ]
        active_count = len(active_infos)

        if active_count < min_active:
            log.error(
                "binance_discovery_aborted_too_few",
                active_count=active_count,
                min_active=min_active,
            )
            raise PartialCatalogError(
                f"Binance returned {active_count} eligible active symbols "
                f"(minimum {min_active})"
            )
        if (
            stored_active_count > 0
            and Decimal(stored_active_count - active_count)
            > Decimal(stored_active_count) * max_drop_ratio
        ):
            log.error(
                "binance_discovery_aborted_drop",
                active_count=active_count,
                stored_active_count=stored_active_count,
                max_drop_ratio=str(max_drop_ratio),
            )
            raise PartialCatalogError(
                f"Active symbols dropped from {stored_active_count} to "
                f"{active_count} (exceeds {max_drop_ratio * 100:.0f}% limit)"
            )

        funding_covered = sum(
            1 for info in active_infos if str(info["symbol"]) in funding_map
        )
        funding_high_coverage = (
            Decimal(funding_covered) >= Decimal(active_count) * MIN_SIDE_COVERAGE_RATIO
        )

        volume_covered = sum(
            1 for info in active_infos if str(info["symbol"]) in volume_map
        )
        if Decimal(volume_covered) < Decimal(active_count) * MIN_SIDE_COVERAGE_RATIO:
            log.error(
                "binance_discovery_aborted_short_ticker_24h",
                covered=volume_covered,
                active_count=active_count,
            )
            raise PartialCatalogError(
                f"ticker/24hr covered {volume_covered}/{active_count} active "
                "symbols (minimum 90%)"
            )

        stored_okx: dict[str, OkxMatch] = {
            bn: OkxMatch(
                okx_symbol=r["okx_symbol"],
                okx_price_mult=r["okx_price_mult"],
                okx_price_diff_bps=r["okx_price_diff_bps"],
                checked=False,
            )
            for bn, r in existing_by_bn.items()
            if r["okx_symbol"] is not None
        }
        stored_active_okx_count = sum(
            1
            for r in existing_rows
            if r["status"] == "active" and r["okx_symbol"] is not None
        )

        okx_usable = okx_available
        eligible_okx: dict[str, Mapping[str, Any]] = {}
        if okx_usable:
            eligible_okx = eligible_okx_instruments(okx_instruments)
            okx_count = len(eligible_okx)
            okx_ticker_prices = _parse_okx_positive_tickers(okx_tickers)
            okx_ticker_covered = sum(
                1
                for inst in eligible_okx.values()
                if str(inst["instId"]) in okx_ticker_prices
            )
            if okx_count < min_okx_instruments:
                log.warning(
                    "binance_discovery_okx_too_few",
                    eligible_okx=okx_count,
                    min_okx=min_okx_instruments,
                )
                okx_usable = False
            elif (
                stored_active_okx_count > 0
                and Decimal(stored_active_okx_count - okx_count)
                > Decimal(stored_active_okx_count) * MAX_OKX_DROP_RATIO
            ):
                log.warning(
                    "binance_discovery_okx_dropped",
                    eligible_okx=okx_count,
                    stored_active_okx=stored_active_okx_count,
                )
                okx_usable = False
            elif (
                Decimal(okx_ticker_covered)
                < Decimal(okx_count) * MIN_OKX_TICKER_COVERAGE_RATIO
            ):
                log.warning(
                    "binance_discovery_okx_short_tickers",
                    covered=okx_ticker_covered,
                    eligible_okx=okx_count,
                )
                okx_usable = False

        okx_matches: dict[str, OkxMatch] = {}
        okx_price_failures: list[OkxPriceFailure] = []
        okx_unmatched: list[str] = []
        if okx_usable and mark_map:
            okx_matches, okx_price_failures = okx_match(
                active_infos,
                okx_instruments,
                okx_tickers,
                mark_map,
                stored_mappings=stored_okx,
            )
            matched_okx_ids = {
                m.okx_symbol for m in okx_matches.values() if m.okx_symbol is not None
            }
            okx_unmatched = sorted(
                str(inst["instId"])
                for inst in eligible_okx.values()
                if str(inst["instId"]) not in matched_okx_ids
            )

        effective_volumes: dict[str, Decimal | None] = {}
        for info in active_infos:
            bn_symbol = str(info["symbol"])
            if bn_symbol in volume_map:
                effective_volumes[bn_symbol] = volume_map[bn_symbol]
            elif bn_symbol in existing_by_bn:
                effective_volumes[bn_symbol] = existing_by_bn[bn_symbol][
                    "quote_volume_24h"
                ]
            else:
                effective_volumes[bn_symbol] = None

        volumes_by_id: dict[str, Decimal | None] = {
            resolved_ids[str(info["symbol"])]: effective_volumes[str(info["symbol"])]
            for info in active_infos
        }
        current_tiers: dict[str, str] = {
            str(r["symbol"]): str(r["ratio_tier"])
            for r in existing_rows
            if r["status"] == "active"
        }
        tiers = assign_tiers(
            volumes_by_id,
            current_tiers,
            daily=daily,
            limit=fast_limit,
            hard_cap=hard_cap,
        )
        ranks = {
            sym: idx for idx, sym in enumerate(rank_by_volume(volumes_by_id), start=1)
        }

        report = RefreshReport(
            dry_run=dry_run,
            active_count=active_count,
            excluded_count=excluded_count,
            fast_count=sum(1 for t in tiers.values() if t == "fast"),
            slow_count=sum(1 for t in tiers.values() if t == "slow"),
            okx_available=okx_usable,
            okx_unmatched=okx_unmatched,
            okx_price_failures=okx_price_failures,
            collisions=collisions,
        )

        new_unknown_funding = 0
        active_bn_set = set(resolved_ids)
        for info in sorted(active_infos, key=lambda x: resolved_ids[str(x["symbol"])]):
            bn_symbol = str(info["symbol"])
            symbol = resolved_ids[bn_symbol]
            display_name = str(info["baseAsset"])
            if _is_non_ascii(display_name):
                report.chinese_ids.append((bn_symbol, symbol, display_name))

            prev = existing_by_bn.get(bn_symbol)
            filters = extract_filters(info)
            if bn_symbol in funding_map:
                f_interval, f_cap, f_floor = funding_map[bn_symbol]
            elif prev is not None:
                f_interval = prev["funding_interval_hours"]
                f_cap = prev["funding_cap"]
                f_floor = prev["funding_floor"]
            elif funding_high_coverage:
                f_interval, f_cap, f_floor = (
                    DEFAULT_FUNDING_INTERVAL_HOURS,
                    None,
                    None,
                )
            else:
                f_interval, f_cap, f_floor = None, None, None
                new_unknown_funding += 1
            vol = effective_volumes[bn_symbol]
            tier = tiers[symbol]
            rank = ranks[symbol]

            if okx_usable and mark_map:
                match = okx_matches.get(bn_symbol, OkxMatch())
                okx_sym = match.okx_symbol
                okx_mult = match.okx_price_mult
                okx_bps = match.okx_price_diff_bps
                if match.checked:
                    okx_checked = now
                elif prev is not None:
                    okx_checked = prev["okx_checked_at"]
                else:
                    okx_checked = None
            elif prev is not None:
                okx_sym = prev["okx_symbol"]
                okx_mult = prev["okx_price_mult"]
                okx_bps = prev["okx_price_diff_bps"]
                okx_checked = prev["okx_checked_at"]
            else:
                okx_sym = okx_mult = okx_bps = okx_checked = None

            if okx_sym is not None:
                report.okx_matched_count += 1

            tier_changed = prev is None or prev["ratio_tier"] != tier
            tier_since = now if tier_changed else prev["tier_since"]
            prev_interval_changed_at = (
                prev["funding_interval_changed_at"]
                if prev is not None and "funding_interval_changed_at" in prev
                else None
            )
            funding_interval_changed = prev is not None and not _same_value(
                prev["funding_interval_hours"], f_interval
            )
            funding_interval_changed_at = (
                now if funding_interval_changed else prev_interval_changed_at
            )
            new_row = {
                "symbol": symbol,
                "binance_symbol": bn_symbol,
                "display_name": display_name,
                "status": "active",
                "exchange_status": str(info.get("status") or "TRADING"),
                "onboard_at": parse_onboard_at(info),
                "first_seen_at": now if prev is None else prev["first_seen_at"],
                "last_seen_at": now,
                "inactive_at": None,
                "tick_size": filters["tick_size"],
                "step_size": filters["step_size"],
                "min_qty": filters["min_qty"],
                "min_notional": filters["min_notional"],
                "funding_interval_hours": f_interval,
                "funding_interval_changed_at": funding_interval_changed_at,
                "funding_cap": f_cap,
                "funding_floor": f_floor,
                "quote_volume_24h": vol,
                "ratio_tier": tier,
                "tier_since": tier_since,
                "okx_symbol": okx_sym,
                "okx_price_mult": okx_mult,
                "okx_checked_at": okx_checked,
                "okx_price_diff_bps": okx_bps,
                "updated_at": now,
            }

            if prev is None:
                report.added += 1
                if not dry_run and conn is not None:
                    await conn.execute(
                        _INSERT_SYMBOL_SQL,
                        new_row["symbol"],
                        new_row["binance_symbol"],
                        new_row["display_name"],
                        new_row["status"],
                        new_row["exchange_status"],
                        new_row["onboard_at"],
                        new_row["first_seen_at"],
                        new_row["last_seen_at"],
                        new_row["inactive_at"],
                        new_row["tick_size"],
                        new_row["step_size"],
                        new_row["min_qty"],
                        new_row["min_notional"],
                        new_row["funding_interval_hours"],
                        new_row["funding_cap"],
                        new_row["funding_floor"],
                        new_row["quote_volume_24h"],
                        new_row["ratio_tier"],
                        new_row["tier_since"],
                        new_row["okx_symbol"],
                        new_row["okx_price_mult"],
                        new_row["okx_checked_at"],
                        new_row["okx_price_diff_bps"],
                        new_row["updated_at"],
                        new_row["funding_interval_changed_at"],
                    )
                    await conn.execute(
                        _INSERT_TIER_CHANGE_SQL,
                        symbol,
                        now,
                        tier,
                        rank,
                        vol,
                    )
            else:
                if prev["status"] != "active":
                    report.relisted += 1
                if tier_changed:
                    if tier == "fast":
                        report.promoted += 1
                    else:
                        report.demoted += 1
                changed = _metadata_changed(prev, new_row)
                if not changed:
                    report.unchanged += 1
                if not dry_run and conn is not None:
                    if changed:
                        await conn.execute(
                            _UPDATE_FULL_SQL,
                            new_row["symbol"],
                            new_row["display_name"],
                            new_row["status"],
                            new_row["exchange_status"],
                            new_row["onboard_at"],
                            new_row["last_seen_at"],
                            new_row["inactive_at"],
                            new_row["tick_size"],
                            new_row["step_size"],
                            new_row["min_qty"],
                            new_row["min_notional"],
                            new_row["funding_interval_hours"],
                            new_row["funding_cap"],
                            new_row["funding_floor"],
                            new_row["quote_volume_24h"],
                            new_row["ratio_tier"],
                            new_row["tier_since"],
                            new_row["okx_symbol"],
                            new_row["okx_price_mult"],
                            new_row["okx_checked_at"],
                            new_row["okx_price_diff_bps"],
                            new_row["updated_at"],
                            new_row["funding_interval_changed_at"],
                        )
                    else:
                        await conn.execute(
                            _UPDATE_HEARTBEAT_SQL,
                            new_row["symbol"],
                            new_row["last_seen_at"],
                            new_row["quote_volume_24h"],
                            new_row["okx_checked_at"],
                            new_row["okx_price_diff_bps"],
                            new_row["updated_at"],
                        )
                    if tier_changed:
                        await conn.execute(
                            _INSERT_TIER_CHANGE_SQL,
                            symbol,
                            now,
                            tier,
                            rank,
                            vol,
                        )

        for bn_symbol, prev in sorted(existing_by_bn.items()):
            if bn_symbol in active_bn_set:
                continue
            raw_status = raw_status_by_bn.get(bn_symbol, "MISSING")
            if prev["status"] == "active":
                report.removed += 1
                if not dry_run and conn is not None:
                    await conn.execute(
                        _UPDATE_INACTIVE_SQL,
                        prev["symbol"],
                        raw_status,
                        now,
                    )
            elif prev["exchange_status"] != raw_status:
                if not dry_run and conn is not None:
                    await conn.execute(
                        _UPDATE_INACTIVE_SQL,
                        prev["symbol"],
                        raw_status,
                        now,
                    )

        if not funding_high_coverage:
            log.warning(
                "binance_discovery_low_funding_info_coverage",
                covered=funding_covered,
                active_count=active_count,
                new_unknown_funding=new_unknown_funding,
            )

        return report

    if db_pool is None:
        report = await _execute_with_conn(None)
    elif dry_run:
        async with db_pool.acquire() as conn:
            report = await _execute_with_conn(conn)
    else:
        async with db_pool.acquire() as conn:
            async with conn.transaction():
                report = await _execute_with_conn(conn)

    log.info(
        "binance_symbols_refreshed",
        dry_run=report.dry_run,
        active=report.active_count,
        excluded=report.excluded_count,
        fast=report.fast_count,
        slow=report.slow_count,
        added=report.added,
        relisted=report.relisted,
        removed=report.removed,
        promoted=report.promoted,
        demoted=report.demoted,
        unchanged=report.unchanged,
        okx_available=report.okx_available,
        okx_matched=report.okx_matched_count,
        okx_price_failures=len(report.okx_price_failures),
        collisions=len(report.collisions),
    )
    return report
