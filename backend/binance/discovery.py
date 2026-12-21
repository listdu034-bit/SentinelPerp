"""Discovery and transactional upsert for the Binance symbol catalog (Step S1)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import aiohttp
import structlog

from backend.binance.http import BinanceHttpClient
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
DEFAULT_FUNDING_INTERVAL_HOURS = 8
DEFAULT_OKX_TIMEOUT_SECONDS = 15.0


class PartialCatalogError(RuntimeError):
    """Raised when Binance returns too few eligible coins or an abrupt drop."""


class OkxPublicSource:
    """Thin public OKX reader for cross-venue symbol mapping only."""

    def __init__(
        self,
        base_url: str = "https://www.okx.com",
        *,
        timeout: float = DEFAULT_OKX_TIMEOUT_SECONDS,
        session: aiohttp.ClientSession | None = None,
        transport: Callable[..., Awaitable[Any]] | None = None,
    ):
        self.base_url = base_url.rstrip("/")
        self.timeout = float(timeout)
        self._session = session
        self._owns_session = session is None and transport is None
        self._transport = transport

    async def __aenter__(self) -> OkxPublicSource:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()

    async def close(self) -> None:
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    async def _get_data(self, path: str, params: Mapping[str, str]) -> list[dict]:
        url = f"{self.base_url}/{path.lstrip('/')}"
        if self._transport is not None:
            response = await self._transport(url, params=params, timeout=self.timeout)
            if isinstance(response, AbstractAsyncContextManager):
                async with response as managed:
                    status = int(managed.status)
                    payload = await managed.json(content_type=None)
            else:
                status = int(response.status)
                payload = response.json()
                if isinstance(payload, Awaitable):
                    payload = await payload
        else:
            if self._session is None:
                self._session = aiohttp.ClientSession()
            timeout = aiohttp.ClientTimeout(total=self.timeout)
            async with self._session.get(
                url, params=params, timeout=timeout
            ) as response:
                status = int(response.status)
                payload = await response.json(content_type=None)

        if status >= 400:
            raise RuntimeError(f"OKX HTTP {status} on {path}")
        if not isinstance(payload, Mapping) or str(payload.get("code")) != "0":
            code = payload.get("code") if isinstance(payload, Mapping) else None
            raise RuntimeError(f"OKX error code {code}")
        data = payload.get("data")
        if not isinstance(data, list):
            raise RuntimeError(f"OKX invalid data payload on {path}")
        return data

    async def fetch(self) -> tuple[list[dict], list[dict]]:
        params = {"instType": "SWAP"}
        instruments = await self._get_data("/api/v5/public/instruments", params)
        tickers = await self._get_data("/api/v5/market/tickers", params)
        return instruments, tickers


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
    "okx_price_diff_bps",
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
        return True, list(instruments), list(tickers)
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
    updated_at
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9,
    $10, $11, $12, $13,
    $14, $15, $16,
    $17, $18, $19,
    $20, $21, $22, $23,
    $24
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
    updated_at = $22
WHERE symbol = $1
"""

_UPDATE_HEARTBEAT_SQL = """
UPDATE bn_symbols SET
    last_seen_at = $2,
    quote_volume_24h = $3,
    updated_at = $4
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


async def refresh(
    db_pool: Any,
    client: BinanceHttpClient,
    okx_source: Any,
    now: datetime | None = None,
    *,
    daily: bool = False,
    dry_run: bool = False,
    fast_limit: int = 350,
    hard_cap: int = 400,
    min_active: int = MIN_ACTIVE_SYMBOLS,
    max_drop_ratio: Decimal = MAX_ACTIVE_DROP_RATIO,
) -> RefreshReport:
    """Fetch Binance/OKX public data, validate, and upsert bn_symbols atomically."""
    if now is None:
        now = datetime.now(timezone.utc)
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    now = now.astimezone(timezone.utc)

    # Sequential GETs respect the client's 429/418 latch immediately.
    exchange_info = await client.get("/fapi/v1/exchangeInfo")
    funding_info_raw = await client.get("/fapi/v1/fundingInfo")
    ticker_24h_raw = await client.get("/fapi/v1/ticker/24hr")
    premium_index_raw = await client.get("/fapi/v1/premiumIndex")

    raw_symbols = (
        exchange_info.get("symbols") if isinstance(exchange_info, Mapping) else None
    )
    if not isinstance(raw_symbols, list):
        raise PartialCatalogError("exchangeInfo missing symbols list")

    funding_map = _parse_funding_info(funding_info_raw)
    volume_map = _parse_volumes(ticker_24h_raw)
    mark_map = _parse_marks(premium_index_raw)

    okx_available, okx_instruments, okx_tickers = await _fetch_okx(okx_source)

    raw_status_by_bn: dict[str, str] = {}
    eligible_infos: list[Mapping[str, Any]] = []
    excluded_count = 0
    for item in raw_symbols:
        if not isinstance(item, Mapping) or not isinstance(item.get("symbol"), str):
            continue
        raw_status_by_bn[item["symbol"]] = str(item.get("status") or "UNKNOWN")
        if is_excluded(item):
            excluded_count += 1
        elif eligible(item):
            eligible_infos.append(item)

    async def _execute_with_conn(conn: Any | None) -> RefreshReport:
        existing_rows: list[Mapping[str, Any]] = []
        if conn is not None:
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

        okx_matches: dict[str, OkxMatch] = {}
        okx_price_failures: list[OkxPriceFailure] = []
        okx_unmatched: list[str] = []
        if okx_available:
            okx_matches, okx_price_failures = okx_match(
                active_infos, okx_instruments, okx_tickers, mark_map
            )
            eligible_okx = eligible_okx_instruments(okx_instruments)
            matched_okx_ids = {
                m.okx_symbol for m in okx_matches.values() if m.okx_symbol is not None
            }
            okx_unmatched = sorted(
                str(inst["instId"])
                for inst in eligible_okx.values()
                if str(inst["instId"]) not in matched_okx_ids
            )

        volumes_by_id: dict[str, Decimal | None] = {
            resolved_ids[str(info["symbol"])]: volume_map.get(str(info["symbol"]))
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
            sym: idx
            for idx, sym in enumerate(rank_by_volume(volumes_by_id), start=1)
        }

        report = RefreshReport(
            dry_run=dry_run,
            active_count=active_count,
            excluded_count=excluded_count,
            fast_count=sum(1 for t in tiers.values() if t == "fast"),
            slow_count=sum(1 for t in tiers.values() if t == "slow"),
            okx_available=okx_available,
            okx_unmatched=okx_unmatched,
            okx_price_failures=okx_price_failures,
            collisions=collisions,
        )

        active_bn_set = set(resolved_ids)
        for info in sorted(active_infos, key=lambda x: resolved_ids[str(x["symbol"])]):
            bn_symbol = str(info["symbol"])
            symbol = resolved_ids[bn_symbol]
            display_name = str(info["baseAsset"])
            if _is_non_ascii(display_name):
                report.chinese_ids.append((bn_symbol, symbol, display_name))

            prev = existing_by_bn.get(bn_symbol)
            filters = extract_filters(info)
            f_interval, f_cap, f_floor = funding_map.get(
                bn_symbol, (DEFAULT_FUNDING_INTERVAL_HOURS, None, None)
            )
            vol = volume_map.get(bn_symbol)
            tier = tiers[symbol]
            rank = ranks[symbol]

            if okx_available:
                match = okx_matches.get(bn_symbol, OkxMatch())
                okx_sym = match.okx_symbol
                okx_mult = match.okx_price_mult
                okx_bps = match.okx_price_diff_bps
                okx_checked = now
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
                        )
                    else:
                        await conn.execute(
                            _UPDATE_HEARTBEAT_SQL,
                            new_row["symbol"],
                            new_row["last_seen_at"],
                            new_row["quote_volume_24h"],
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
