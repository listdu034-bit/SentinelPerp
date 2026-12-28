"""Binance perp -> spot pair mapping, overlap validation, and DB persistence (S1).

Design rules (decision 89 + advisor review):
- Primary candidate resolver: ``/fapi/v1/constituents`` (entries with
  ``exchange == "binance"`` and USDT spot ``TRADING``). Automatically resolves
  aliases like ``LUNA2 -> LUNA``, ``RAYSOL -> RAY``, ``DODOX -> DODO`` and
  ``1000X`` multipliers.
- Fallback order: ``REVIEWED_SPOT_ALIASES`` (dedicated, empty by default; NEVER
  reuses ``REVIEWED_OKX_ALIASES`` because DATAIP/PHAROS are different coins on
  Binance spot), exact base match (incl. non-ASCII like 币安人生/牛来), then
  ``strip_multiplier_prefix``.
- New candidates are validated on >= 24h (up to 30d) hourly close overlap:
  ``median(|spot_close * mult / perp_close - 1|) <= 3%`` (never a live snapshot).
- Already-VALID pairs are NEVER auto-rejected for price divergence (e.g. INIT);
  ``VALID -> DELISTED`` happens only when spot exchangeInfo status != TRADING,
  recording ``delisted_at`` = last closed spot kline timestamp.
- ``first_kline_at`` is fetched once per VALID pair via spot REST
  ``/api/v3/klines?startTime=0&limit=1``.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from statistics import median
from typing import Any

import structlog

from backend.binance.rest import (
    BinanceRestClient,
    BinanceSpotRestClient,
    RateLimited,
)
from backend.binance.symbols import parse_decimal, strip_multiplier_prefix

log = structlog.get_logger(__name__)

# Dedicated reviewed Binance spot aliases (perp base -> spot base).
# Intentionally empty for now; NEVER reuse REVIEWED_OKX_ALIASES!
REVIEWED_SPOT_ALIASES: dict[str, str] = {}

SPOT_OVERLAP_MIN_HOURS = 24
SPOT_OVERLAP_MAX_HOURS = 30 * 24  # 720 hourly bars
SPOT_MEDIAN_MAX_REL_DIFF = Decimal("0.03")
DEFAULT_CONSTITUENTS_DELAY_SECONDS = 1.0  # <= ~60 req/min on futures pool
DEFAULT_FUTURES_WEIGHT_CAP = 1200
DEFAULT_RECHECK_DAYS = 7

_UPSERT_SPOT_PAIR_SQL = """
INSERT INTO public.bn_spot_pairs (
    perp_symbol,
    spot_symbol,
    multiplier,
    source,
    status,
    first_kline_at,
    delisted_at,
    validated_at,
    last_check,
    updated_at
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10
)
ON CONFLICT (perp_symbol) DO UPDATE SET
    spot_symbol = EXCLUDED.spot_symbol,
    multiplier = EXCLUDED.multiplier,
    source = EXCLUDED.source,
    status = EXCLUDED.status,
    first_kline_at = COALESCE(
        public.bn_spot_pairs.first_kline_at, EXCLUDED.first_kline_at
    ),
    delisted_at = EXCLUDED.delisted_at,
    validated_at = EXCLUDED.validated_at,
    last_check = EXCLUDED.last_check,
    updated_at = EXCLUDED.updated_at
"""


@dataclass(frozen=True)
class SpotPairWindow:
    """Validated/stored perp -> spot mapping row used by live WS and gap refill."""

    perp_symbol: str
    spot_symbol: str
    multiplier: int
    source: str
    status: str
    first_kline_at: datetime | None
    delisted_at: datetime | None = None


@dataclass(frozen=True)
class OverlapCheck:
    """Result of >=24h (up to 30d) hourly close overlap validation."""

    valid: bool
    overlap_hours: int
    median_rel_diff: float | None
    latest_rel_diff: float | None
    reason: str


@dataclass(frozen=True)
class SpotMappingSummary:
    """Counts returned by one refresh_spot_pairs run."""

    valid: int
    delisted: int
    rejected: int
    newly_validated: int
    newly_rejected: int
    newly_delisted: int
    skipped_insufficient_overlap: int
    constituents_calls: int
    constituents_stopped_ratelimit: bool
    constituents_stopped_weight: bool = False
    skipped_recent_rejected: int = 0


@dataclass(frozen=True)
class DelistedDiscoverySummary:
    """Counts returned by one discover_delisted_spot_pairs run."""

    checked: int
    newly_delisted: int
    newly_rejected: int
    skipped_before_window: int
    skipped_insufficient_overlap: int
    stopped_ratelimit: bool = False
    stopped_weight: bool = False


def index_spot_exchange_info(
    exchange_info: Mapping[str, Any],
) -> tuple[dict[str, Mapping[str, Any]], dict[str, str]]:
    """Index USDT spot pairs from /api/v3/exchangeInfo.

    Returns (spot_by_symbol_all_statuses, trading_spot_by_base).
    """
    all_usdt: dict[str, Mapping[str, Any]] = {}
    trading_by_base: dict[str, str] = {}
    for item in exchange_info.get("symbols") or ():
        if not isinstance(item, Mapping):
            continue
        if item.get("quoteAsset") != "USDT":
            continue
        spot_sym = item.get("symbol")
        base = item.get("baseAsset")
        if not isinstance(spot_sym, str) or not spot_sym:
            continue
        all_usdt[spot_sym] = item
        if (
            item.get("status") == "TRADING"
            and isinstance(base, str)
            and base
            and base not in trading_by_base
        ):
            trading_by_base[base] = spot_sym
    return all_usdt, trading_by_base


def index_non_trading_spot_by_base(
    exchange_info: Mapping[str, Any],
) -> dict[str, str]:
    """Index non-TRADING (e.g. BREAK) USDT spot pairs by baseAsset."""
    non_trading_by_base: dict[str, str] = {}
    for item in exchange_info.get("symbols") or ():
        if not isinstance(item, Mapping):
            continue
        if item.get("quoteAsset") != "USDT":
            continue
        if item.get("status") == "TRADING":
            continue
        spot_sym = item.get("symbol")
        base = item.get("baseAsset")
        if (
            isinstance(spot_sym, str)
            and spot_sym
            and isinstance(base, str)
            and base
            and base not in non_trading_by_base
        ):
            non_trading_by_base[base] = spot_sym
    return non_trading_by_base


def resolve_delisted_spot_candidate(
    perp_binance_symbol: str,
    *,
    non_trading_by_base: Mapping[str, str],
) -> tuple[str, int, str] | None:
    """Resolve a delisted/BREAK spot candidate using the same base/multiplier rules."""
    if not perp_binance_symbol.endswith("USDT") or len(perp_binance_symbol) <= 4:
        return None
    perp_base = perp_binance_symbol[:-4]

    alias_base = REVIEWED_SPOT_ALIASES.get(perp_base)
    if alias_base is not None and alias_base in non_trading_by_base:
        return non_trading_by_base[alias_base], 1, "reviewed_alias"

    if perp_base in non_trading_by_base:
        return non_trading_by_base[perp_base], 1, "exact"

    stripped = strip_multiplier_prefix(perp_base)
    if stripped is not None:
        rest, mult = stripped
        if rest in non_trading_by_base:
            return non_trading_by_base[rest], mult, "multiplier"

    return None


def extract_constituent_spot(
    payload: Any,
    spot_by_symbol: Mapping[str, Mapping[str, Any]],
) -> tuple[str | None, float | None]:
    """Return (spot_symbol, binance_spot_weight) for exchange == 'binance' USDT spot."""
    if not isinstance(payload, Mapping):
        return None, None
    constituents = payload.get("constituents")
    if not isinstance(constituents, Sequence) or isinstance(constituents, (str, bytes)):
        return None, None
    for entry in constituents:
        if not isinstance(entry, Mapping):
            continue
        exch = str(entry.get("exchange") or "").strip().lower()
        if exch != "binance":
            continue
        raw_sym = entry.get("symbol")
        if not isinstance(raw_sym, str) or not raw_sym.endswith("USDT"):
            continue
        info = spot_by_symbol.get(raw_sym)
        if info is None or info.get("status") != "TRADING":
            continue
        weight = parse_decimal(entry.get("weight"))
        return raw_sym, (float(weight) if weight is not None else None)
    return None, None


def infer_multiplier(perp_base: str, spot_base: str) -> int:
    """Infer integer contract multiplier (1, 1000, 1_000_000) from perp/spot bases."""
    stripped = strip_multiplier_prefix(perp_base)
    if stripped is not None:
        rest, mult = stripped
        if rest == spot_base:
            return mult
    return 1


def resolve_spot_candidate(
    perp_binance_symbol: str,
    *,
    constituent_spot: str | None,
    spot_by_symbol: Mapping[str, Mapping[str, Any]],
    trading_by_base: Mapping[str, str],
) -> tuple[str, int, str] | None:
    """Resolve (spot_symbol, multiplier, source) using strict priority order.

    1. constituents (exchange=='binance' & TRADING USDT spot)
    2. REVIEWED_SPOT_ALIASES (dedicated spot aliases; never OKX aliases)
    3. exact base match (including non-ASCII bases like 币安人生 / 牛来)
    4. strip_multiplier_prefix (e.g. 1000PEPE -> PEPE * 1000)
    """
    if not perp_binance_symbol.endswith("USDT") or len(perp_binance_symbol) <= 4:
        return None
    perp_base = perp_binance_symbol[:-4]

    if constituent_spot is not None:
        info = spot_by_symbol.get(constituent_spot)
        if info is not None and info.get("status") == "TRADING":
            spot_base = str(info.get("baseAsset") or constituent_spot[:-4])
            mult = infer_multiplier(perp_base, spot_base)
            return constituent_spot, mult, "constituents"

    alias_base = REVIEWED_SPOT_ALIASES.get(perp_base)
    if alias_base is not None and alias_base in trading_by_base:
        return trading_by_base[alias_base], 1, "reviewed_alias"

    if perp_base in trading_by_base:
        return trading_by_base[perp_base], 1, "exact"

    stripped = strip_multiplier_prefix(perp_base)
    if stripped is not None:
        rest, mult = stripped
        if rest in trading_by_base:
            return trading_by_base[rest], mult, "multiplier"

    return None


def _index_hourly_closes(klines: Sequence[Any]) -> dict[int, Decimal]:
    closes: dict[int, Decimal] = {}
    for row in klines:
        if (
            not isinstance(row, Sequence)
            or isinstance(row, (str, bytes))
            or len(row) < 5
        ):
            continue
        if isinstance(row[0], bool):
            continue
        try:
            open_ms = int(row[0])
        except (TypeError, ValueError):
            continue
        close_d = parse_decimal(row[4])
        if open_ms > 0 and close_d is not None and close_d > 0:
            closes[open_ms] = close_d
    return closes


def evaluate_overlap_median(
    spot_klines: Sequence[Any],
    perp_klines: Sequence[Any],
    *,
    multiplier: int = 1,
    min_overlap_hours: int = SPOT_OVERLAP_MIN_HOURS,
    max_rel_diff: Decimal = SPOT_MEDIAN_MAX_REL_DIFF,
) -> OverlapCheck:
    """Validate candidate on >= min_overlap_hours hourly closes by median rel diff."""
    spot_closes = _index_hourly_closes(spot_klines)
    perp_closes = _index_hourly_closes(perp_klines)
    common_ts = sorted(set(spot_closes) & set(perp_closes))
    overlap = len(common_ts)
    if overlap < min_overlap_hours:
        return OverlapCheck(
            valid=False,
            overlap_hours=overlap,
            median_rel_diff=None,
            latest_rel_diff=None,
            reason="insufficient_overlap",
        )
    mult_d = Decimal(int(multiplier))
    diffs = [
        abs((spot_closes[ts] * mult_d) / perp_closes[ts] - Decimal(1))
        for ts in common_ts
    ]
    med = median(diffs)
    latest = diffs[-1]
    if med <= max_rel_diff:
        return OverlapCheck(
            valid=True,
            overlap_hours=overlap,
            median_rel_diff=float(med),
            latest_rel_diff=float(latest),
            reason="ok",
        )
    return OverlapCheck(
        valid=False,
        overlap_hours=overlap,
        median_rel_diff=float(med),
        latest_rel_diff=float(latest),
        reason="median_diff_gt_3pct",
    )


def _first_open_time_utc(klines: Any) -> datetime | None:
    if not isinstance(klines, Sequence) or isinstance(klines, (str, bytes)):
        return None
    if not klines:
        return None
    row = klines[0]
    if not isinstance(row, Sequence) or isinstance(row, (str, bytes)) or not row:
        return None
    if isinstance(row[0], bool):
        return None
    try:
        ms = int(row[0])
    except (TypeError, ValueError):
        return None
    if ms <= 0:
        return None
    return datetime.fromtimestamp((ms // 60_000) * 60, tz=timezone.utc)


async def fetch_first_kline_at(
    spot_client: BinanceSpotRestClient, spot_symbol: str
) -> datetime | None:
    """Fetch exact first 1m spot kline timestamp via startTime=0&limit=1."""
    rows = await spot_client.klines(spot_symbol, interval="1m", start_time=0, limit=1)
    return _first_open_time_utc(rows)


async def fetch_last_kline_at(
    spot_client: BinanceSpotRestClient, spot_symbol: str
) -> datetime | None:
    """Fetch last 1m spot kline timestamp for a delisted pair."""
    rows = await spot_client.klines(spot_symbol, interval="1m", limit=1)
    return _first_open_time_utc(rows)


async def load_backfill_spot_pairs(
    pool: Any,
    *,
    symbols: Sequence[str] | None = None,
) -> list[SpotPairWindow]:
    """Load VALID and DELISTED spot pairs for history backfill / coverage."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT perp_symbol, spot_symbol, multiplier, source, status, "
            "first_kline_at, delisted_at "
            "FROM public.bn_spot_pairs "
            "WHERE status IN ('VALID', 'DELISTED') "
            "ORDER BY perp_symbol"
        )
    want = {s.strip().upper() for s in symbols if s and s.strip()} if symbols else None
    out: list[SpotPairWindow] = []
    for r in rows:
        perp_sym = str(r["perp_symbol"])
        spot_sym = str(r["spot_symbol"])
        if want is not None:
            base = perp_sym.removesuffix("-USDT-SWAP").upper()
            if (
                perp_sym.upper() not in want
                and spot_sym.upper() not in want
                and base not in want
            ):
                continue
        out.append(
            SpotPairWindow(
                perp_symbol=perp_sym,
                spot_symbol=spot_sym,
                multiplier=int(r["multiplier"]),
                source=str(r["source"]),
                status=str(r["status"]),
                first_kline_at=r["first_kline_at"],
                delisted_at=r["delisted_at"],
            )
        )
    return out


async def discover_delisted_spot_pairs(
    pool: Any,
    futures_client: BinanceRestClient,
    spot_client: BinanceSpotRestClient,
    *,
    start_date: date,
    now: datetime | None = None,
    futures_weight_cap: int = DEFAULT_FUTURES_WEIGHT_CAP,
) -> DelistedDiscoverySummary:
    """Discover BREAK/delisted USDT spot pairs that traded on/after start_date.

    Validates each candidate against perp 1h closes ending at delisted_at using
    the same >=24h (up to 30d) overlap median <= 3% rule, then persists
    qualified pairs as status='DELISTED' with first_kline_at and delisted_at.
    """
    now_utc = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    start_dt = datetime(
        start_date.year, start_date.month, start_date.day, tzinfo=timezone.utc
    )
    exchange_info = await spot_client.exchange_info()
    spot_by_symbol, _ = index_spot_exchange_info(exchange_info)
    non_trading_by_base = index_non_trading_spot_by_base(exchange_info)

    async with pool.acquire() as conn:
        perps = await conn.fetch(
            "SELECT symbol, binance_symbol FROM public.bn_symbols "
            "WHERE status = 'active' "
            "OR (inactive_at IS NOT NULL AND inactive_at >= $1) "
            "ORDER BY symbol",
            start_dt,
        )
        existing_rows = await conn.fetch(
            "SELECT perp_symbol, status FROM public.bn_spot_pairs"
        )

    existing_status: dict[str, str] = {
        str(r["perp_symbol"]): str(r["status"]) for r in existing_rows
    }

    checked = 0
    newly_delisted = 0
    newly_rejected = 0
    skipped_before_window = 0
    skipped_insufficient = 0
    stopped_rl = False
    stopped_weight = False

    for perp_row in perps:
        perp_sym = str(perp_row["symbol"])
        bn_perp_sym = str(perp_row["binance_symbol"])
        if existing_status.get(perp_sym) in ("VALID", "DELISTED"):
            continue
        candidate = resolve_delisted_spot_candidate(
            bn_perp_sym, non_trading_by_base=non_trading_by_base
        )
        if candidate is None:
            continue
        spot_sym, mult, source = candidate
        checked += 1

        try:
            delisted_at = await fetch_last_kline_at(spot_client, spot_sym)
        except RateLimited as exc:
            stopped_rl = True
            log.warning(
                "binance_spot_delisted_discovery_rate_limited",
                perp_symbol=perp_sym,
                spot_symbol=spot_sym,
                retry_after=exc.retry_after,
            )
            break
        except Exception as exc:
            log.warning(
                "binance_spot_delisted_last_kline_failed",
                perp_symbol=perp_sym,
                spot_symbol=spot_sym,
                error=str(exc)[:160],
            )
            continue

        if delisted_at is None or delisted_at < start_dt:
            skipped_before_window += 1
            continue

        if stopped_weight or stopped_rl:
            break
        cur_weight = _current_futures_weight(futures_client, now_utc)
        if cur_weight is not None and cur_weight > futures_weight_cap:
            stopped_weight = True
            log.warning(
                "binance_spot_delisted_skipped_weight",
                perp_symbol=perp_sym,
                used_weight_1m=cur_weight,
                weight_cap=futures_weight_cap,
            )
            break

        end_ms = int(delisted_at.timestamp() * 1000) + 60_000 - 1
        try:
            spot_1h = await spot_client.klines(
                spot_sym,
                interval="1h",
                end_time=end_ms,
                limit=SPOT_OVERLAP_MAX_HOURS,
            )
            perp_1h = await futures_client.klines(
                bn_perp_sym,
                interval="1h",
                end_time=end_ms,
                limit=SPOT_OVERLAP_MAX_HOURS,
            )
        except RateLimited as exc:
            stopped_rl = True
            log.warning(
                "binance_spot_delisted_overlap_rate_limited",
                perp_symbol=perp_sym,
                spot_symbol=spot_sym,
                retry_after=exc.retry_after,
            )
            break
        except Exception as exc:
            log.warning(
                "binance_spot_delisted_overlap_fetch_failed",
                perp_symbol=perp_sym,
                spot_symbol=spot_sym,
                error=str(exc)[:160],
            )
            continue

        overlap = evaluate_overlap_median(spot_1h, perp_1h, multiplier=mult)
        if overlap.reason == "insufficient_overlap":
            skipped_insufficient += 1
            continue

        spot_info = spot_by_symbol.get(spot_sym) or {}
        check_meta = {
            "reason": overlap.reason,
            "exchange_status": str(spot_info.get("status") or "BREAK"),
            "overlap_hours": overlap.overlap_hours,
            "median_diff_bps": (
                round(overlap.median_rel_diff * 10_000.0, 2)
                if overlap.median_rel_diff is not None
                else None
            ),
            "latest_diff_bps": (
                round(overlap.latest_rel_diff * 10_000.0, 2)
                if overlap.latest_rel_diff is not None
                else None
            ),
            "checked_at": now_utc.isoformat(),
        }

        if overlap.valid:
            first_at: datetime | None = None
            try:
                first_at = await fetch_first_kline_at(spot_client, spot_sym)
            except Exception as exc:
                log.warning(
                    "binance_spot_delisted_first_kline_failed",
                    perp_symbol=perp_sym,
                    spot_symbol=spot_sym,
                    error=str(exc)[:160],
                )
            async with pool.acquire() as conn:
                await conn.execute(
                    _UPSERT_SPOT_PAIR_SQL,
                    perp_sym,
                    spot_sym,
                    mult,
                    source,
                    "DELISTED",
                    first_at,
                    delisted_at,
                    now_utc,
                    json.dumps(check_meta),
                    now_utc,
                )
            newly_delisted += 1
            log.info(
                "binance_spot_delisted_pair_registered",
                perp_symbol=perp_sym,
                spot_symbol=spot_sym,
                multiplier=mult,
                source=source,
                first_kline_at=first_at.isoformat() if first_at else None,
                delisted_at=delisted_at.isoformat(),
            )
        else:
            async with pool.acquire() as conn:
                await conn.execute(
                    _UPSERT_SPOT_PAIR_SQL,
                    perp_sym,
                    spot_sym,
                    mult,
                    source,
                    "REJECTED",
                    None,
                    None,
                    now_utc,
                    json.dumps(check_meta),
                    now_utc,
                )
            newly_rejected += 1
            log.warning(
                "binance_spot_delisted_pair_rejected",
                perp_symbol=perp_sym,
                spot_symbol=spot_sym,
                multiplier=mult,
                source=source,
                median_diff_bps=check_meta["median_diff_bps"],
            )

    return DelistedDiscoverySummary(
        checked=checked,
        newly_delisted=newly_delisted,
        newly_rejected=newly_rejected,
        skipped_before_window=skipped_before_window,
        skipped_insufficient_overlap=skipped_insufficient,
        stopped_ratelimit=stopped_rl,
        stopped_weight=stopped_weight,
    )


async def load_spot_pairs(
    pool: Any,
) -> tuple[list[SpotPairWindow], dict[str, int]]:
    """Load VALID spot pairs and status counts from public.bn_spot_pairs."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT perp_symbol, spot_symbol, multiplier, source, status, "
            "first_kline_at, delisted_at "
            "FROM public.bn_spot_pairs ORDER BY perp_symbol"
        )
    counts = {"VALID": 0, "DELISTED": 0, "REJECTED": 0}
    valid_pairs: list[SpotPairWindow] = []
    for r in rows:
        status = str(r["status"])
        if status in counts:
            counts[status] += 1
        if status == "VALID":
            valid_pairs.append(
                SpotPairWindow(
                    perp_symbol=str(r["perp_symbol"]),
                    spot_symbol=str(r["spot_symbol"]),
                    multiplier=int(r["multiplier"]),
                    source=str(r["source"]),
                    status=status,
                    first_kline_at=r["first_kline_at"],
                    delisted_at=r["delisted_at"],
                )
            )
    return valid_pairs, counts


def _current_futures_weight(futures_client: Any, now_utc: datetime) -> int | None:
    """Read current-minute futures used weight from headers seen on our own calls."""
    fn = getattr(futures_client, "current_minute_weight", None)
    if callable(fn):
        try:
            val = fn(now_utc)
            if isinstance(val, int):
                return val
        except TypeError:
            pass
    raw = getattr(futures_client, "used_weight_1m", None)
    return int(raw) if isinstance(raw, int) else None


async def refresh_spot_pairs(
    pool: Any,
    futures_client: BinanceRestClient,
    spot_client: BinanceSpotRestClient,
    *,
    now: datetime | None = None,
    daily: bool = False,
    constituents_delay_seconds: float = DEFAULT_CONSTITUENTS_DELAY_SECONDS,
    futures_weight_cap: int = DEFAULT_FUTURES_WEIGHT_CAP,
    recheck_days: int = DEFAULT_RECHECK_DAYS,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> SpotMappingSummary:
    """Refresh public.bn_spot_pairs (startup + daily).

    - Existing VALID pairs stay VALID regardless of price divergence (INIT);
      they move to DELISTED only when spot exchangeInfo status != TRADING.
    - New candidates resolve via slow-paced /fapi/v1/constituents (<= ~60/min,
      skipped whenever futures used_weight_1m > futures_weight_cap), then
      fallback (REVIEWED_SPOT_ALIASES -> exact -> strip_multiplier_prefix), and
      validate on >=24h (up to 30d) hourly overlap median <= 3%.
    - Daily runs only re-check REJECTED pairs older than ``recheck_days`` (7d)
      plus brand-new perps.
    """
    now_utc = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    recheck_cutoff = now_utc - timedelta(days=max(1, int(recheck_days)))
    exchange_info = await spot_client.exchange_info()
    spot_by_symbol, trading_by_base = index_spot_exchange_info(exchange_info)

    async with pool.acquire() as conn:
        active_perps = await conn.fetch(
            "SELECT symbol, binance_symbol FROM public.bn_symbols "
            "WHERE status = 'active' ORDER BY symbol"
        )
        existing_rows = await conn.fetch(
            "SELECT perp_symbol, spot_symbol, multiplier, source, status, "
            "first_kline_at, delisted_at, validated_at, last_check, updated_at "
            "FROM public.bn_spot_pairs"
        )

    existing_by_perp: dict[str, dict[str, Any]] = {
        str(r["perp_symbol"]): dict(r) for r in existing_rows
    }
    valid_spot_owners: dict[str, str] = {
        str(r["spot_symbol"]): str(r["perp_symbol"])
        for r in existing_rows
        if str(r["status"]) == "VALID"
    }

    newly_validated = 0
    newly_rejected = 0
    newly_delisted = 0
    skipped_insufficient = 0
    skipped_recent_rejected = 0
    constituents_calls = 0
    constituents_stopped_rl = False
    constituents_stopped_weight = False

    # Phase 1: check already-VALID pairs (delisting & missing first_kline_at ONLY).
    # Never move an already-VALID pair to REJECTED for price divergence!
    for perp_sym, row in list(existing_by_perp.items()):
        if row["status"] != "VALID":
            continue
        spot_sym = str(row["spot_symbol"])
        info = spot_by_symbol.get(spot_sym)
        spot_status = str(info.get("status")) if info is not None else "MISSING"
        if info is None or spot_status != "TRADING":
            delisted_at = row.get("delisted_at")
            if delisted_at is None:
                try:
                    delisted_at = await fetch_last_kline_at(spot_client, spot_sym)
                except Exception as exc:
                    log.warning(
                        "binance_spot_delisted_kline_failed",
                        perp_symbol=perp_sym,
                        spot_symbol=spot_sym,
                        error=str(exc)[:160],
                    )
                if delisted_at is None:
                    delisted_at = now_utc
            check_meta = {
                "reason": "spot_not_trading",
                "exchange_status": spot_status,
                "checked_at": now_utc.isoformat(),
            }
            async with pool.acquire() as conn:
                await conn.execute(
                    _UPSERT_SPOT_PAIR_SQL,
                    perp_sym,
                    spot_sym,
                    int(row["multiplier"]),
                    str(row["source"]),
                    "DELISTED",
                    row.get("first_kline_at"),
                    delisted_at,
                    row.get("validated_at") or now_utc,
                    json.dumps(check_meta),
                    now_utc,
                )
            valid_spot_owners.pop(spot_sym, None)
            existing_by_perp[perp_sym] = {
                **row,
                "status": "DELISTED",
                "delisted_at": delisted_at,
            }
            newly_delisted += 1
            log.info(
                "binance_spot_pair_delisted",
                perp_symbol=perp_sym,
                spot_symbol=spot_sym,
                exchange_status=spot_status,
                delisted_at=delisted_at.isoformat(),
            )
            continue

        # Still TRADING -> stay VALID unconditionally; backfill first_kline_at once.
        if row.get("first_kline_at") is None:
            try:
                first_at = await fetch_first_kline_at(spot_client, spot_sym)
            except Exception as exc:
                log.warning(
                    "binance_spot_first_kline_failed",
                    perp_symbol=perp_sym,
                    spot_symbol=spot_sym,
                    error=str(exc)[:160],
                )
                first_at = None
            if first_at is not None:
                async with pool.acquire() as conn:
                    await conn.execute(
                        "UPDATE public.bn_spot_pairs "
                        "SET first_kline_at = $2, updated_at = $3 "
                        "WHERE perp_symbol = $1 AND first_kline_at IS NULL",
                        perp_sym,
                        first_at,
                        now_utc,
                    )
                existing_by_perp[perp_sym] = {**row, "first_kline_at": first_at}

    # Phase 2: resolve & validate NEW candidates (and re-check REJECTED on daily).
    for perp_row in active_perps:
        perp_sym = str(perp_row["symbol"])
        bn_perp_sym = str(perp_row["binance_symbol"])
        prev = existing_by_perp.get(perp_sym)
        if prev is not None:
            prev_status = str(prev["status"])
            if prev_status == "VALID":
                continue
            if prev_status == "DELISTED":
                # Only re-evaluate if the delisted spot symbol resumed TRADING.
                prev_info = spot_by_symbol.get(str(prev["spot_symbol"]))
                if prev_info is None or prev_info.get("status") != "TRADING":
                    continue
            if prev_status == "REJECTED":
                if not daily:
                    continue
                checked_at = prev.get("validated_at") or prev.get("updated_at")
                if checked_at is not None and checked_at > recheck_cutoff:
                    skipped_recent_rejected += 1
                    continue

        constituent_spot: str | None = None
        constituent_weight: float | None = None
        if not constituents_stopped_rl and not constituents_stopped_weight:
            cur_weight = _current_futures_weight(futures_client, now_utc)
            if cur_weight is not None and cur_weight > futures_weight_cap:
                constituents_stopped_weight = True
                log.warning(
                    "binance_spot_constituents_skipped_weight",
                    perp_symbol=perp_sym,
                    used_weight_1m=cur_weight,
                    weight_cap=futures_weight_cap,
                )
        if not constituents_stopped_rl and not constituents_stopped_weight:
            if constituents_calls > 0 and constituents_delay_seconds > 0:
                await sleep(constituents_delay_seconds)
            try:
                payload = await futures_client.constituents(bn_perp_sym)
                constituents_calls += 1
                constituent_spot, constituent_weight = extract_constituent_spot(
                    payload, spot_by_symbol
                )
                after_weight = _current_futures_weight(futures_client, now_utc)
                if after_weight is not None and after_weight > futures_weight_cap:
                    constituents_stopped_weight = True
                    log.warning(
                        "binance_spot_constituents_skipped_weight",
                        perp_symbol=perp_sym,
                        used_weight_1m=after_weight,
                        weight_cap=futures_weight_cap,
                    )
            except RateLimited as exc:
                constituents_stopped_rl = True
                log.warning(
                    "binance_spot_constituents_rate_limited",
                    perp_symbol=perp_sym,
                    retry_after=exc.retry_after,
                )
            except Exception as exc:
                log.warning(
                    "binance_spot_constituents_failed",
                    perp_symbol=perp_sym,
                    binance_symbol=bn_perp_sym,
                    error_type=type(exc).__name__,
                    error=str(exc)[:160],
                )

        candidate = resolve_spot_candidate(
            bn_perp_sym,
            constituent_spot=constituent_spot,
            spot_by_symbol=spot_by_symbol,
            trading_by_base=trading_by_base,
        )
        if candidate is None:
            continue
        spot_sym, mult, source = candidate

        existing_owner = valid_spot_owners.get(spot_sym)
        if existing_owner is not None and existing_owner != perp_sym:
            check_meta = {
                "reason": "duplicate_spot_symbol",
                "owner_perp_symbol": existing_owner,
                "checked_at": now_utc.isoformat(),
            }
            async with pool.acquire() as conn:
                await conn.execute(
                    _UPSERT_SPOT_PAIR_SQL,
                    perp_sym,
                    spot_sym,
                    mult,
                    source,
                    "REJECTED",
                    None,
                    None,
                    now_utc,
                    json.dumps(check_meta),
                    now_utc,
                )
            newly_rejected += 1
            continue

        # Validate on >=24h (up to 30d) hourly overlap using spot + perp REST klines.
        # Respect the same futures weight cap before calling futures klines.
        if constituents_stopped_weight or constituents_stopped_rl:
            continue
        cur_weight = _current_futures_weight(futures_client, now_utc)
        if cur_weight is not None and cur_weight > futures_weight_cap:
            constituents_stopped_weight = True
            log.warning(
                "binance_spot_constituents_skipped_weight",
                perp_symbol=perp_sym,
                used_weight_1m=cur_weight,
                weight_cap=futures_weight_cap,
            )
            continue
        try:
            spot_1h = await spot_client.klines(
                spot_sym, interval="1h", limit=SPOT_OVERLAP_MAX_HOURS
            )
            perp_1h = await futures_client.klines(
                bn_perp_sym, interval="1h", limit=SPOT_OVERLAP_MAX_HOURS
            )
        except RateLimited as exc:
            log.warning(
                "binance_spot_validation_rate_limited",
                perp_symbol=perp_sym,
                spot_symbol=spot_sym,
                retry_after=exc.retry_after,
            )
            if "fapi" in str(exc.endpoint).lower():
                constituents_stopped_rl = True
            continue
        except Exception as exc:
            log.warning(
                "binance_spot_validation_fetch_failed",
                perp_symbol=perp_sym,
                spot_symbol=spot_sym,
                error_type=type(exc).__name__,
                error=str(exc)[:160],
            )
            continue

        overlap = evaluate_overlap_median(spot_1h, perp_1h, multiplier=mult)
        if overlap.reason == "insufficient_overlap":
            skipped_insufficient += 1
            log.info(
                "binance_spot_pair_insufficient_overlap",
                perp_symbol=perp_sym,
                spot_symbol=spot_sym,
                overlap_hours=overlap.overlap_hours,
            )
            continue

        check_meta = {
            "reason": overlap.reason,
            "overlap_hours": overlap.overlap_hours,
            "median_diff_bps": (
                round(overlap.median_rel_diff * 10_000.0, 2)
                if overlap.median_rel_diff is not None
                else None
            ),
            "latest_diff_bps": (
                round(overlap.latest_rel_diff * 10_000.0, 2)
                if overlap.latest_rel_diff is not None
                else None
            ),
            "binance_spot_index_weight": constituent_weight,
            "checked_at": now_utc.isoformat(),
        }

        if overlap.valid:
            first_at: datetime | None = None
            try:
                first_at = await fetch_first_kline_at(spot_client, spot_sym)
            except Exception as exc:
                log.warning(
                    "binance_spot_first_kline_failed",
                    perp_symbol=perp_sym,
                    spot_symbol=spot_sym,
                    error=str(exc)[:160],
                )
            async with pool.acquire() as conn:
                await conn.execute(
                    _UPSERT_SPOT_PAIR_SQL,
                    perp_sym,
                    spot_sym,
                    mult,
                    source,
                    "VALID",
                    first_at,
                    None,
                    now_utc,
                    json.dumps(check_meta),
                    now_utc,
                )
            valid_spot_owners[spot_sym] = perp_sym
            newly_validated += 1
        else:
            async with pool.acquire() as conn:
                await conn.execute(
                    _UPSERT_SPOT_PAIR_SQL,
                    perp_sym,
                    spot_sym,
                    mult,
                    source,
                    "REJECTED",
                    None,
                    None,
                    now_utc,
                    json.dumps(check_meta),
                    now_utc,
                )
            newly_rejected += 1
            log.warning(
                "binance_spot_pair_rejected",
                perp_symbol=perp_sym,
                spot_symbol=spot_sym,
                multiplier=mult,
                source=source,
                median_diff_bps=check_meta["median_diff_bps"],
            )

    _, counts = await load_spot_pairs(pool)
    return SpotMappingSummary(
        valid=counts["VALID"],
        delisted=counts["DELISTED"],
        rejected=counts["REJECTED"],
        newly_validated=newly_validated,
        newly_rejected=newly_rejected,
        newly_delisted=newly_delisted,
        skipped_insufficient_overlap=skipped_insufficient,
        constituents_calls=constituents_calls,
        constituents_stopped_ratelimit=constituents_stopped_rl,
        constituents_stopped_weight=constituents_stopped_weight,
        skipped_recent_rejected=skipped_recent_rejected,
    )
