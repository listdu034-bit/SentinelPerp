"""Backfill historical case_anchors (hourly_backfill) and causal case_signals.

Dry-run unless --apply. Idempotent via ON CONFLICT DO NOTHING on both
case_anchors and case_signals. Uses hourly X2 / E1a labels (label_basis =
'hourly_backfill') for anchors matured by now (anchor_hour + 49h 15m <= now);
younger anchors are inserted unlabeled so the hourly job labels them with
1m_live once mature.

The api image does not include scripts/. Copy this file and run it with
the working directory and PYTHONPATH set to the app root:

    python /tmp/backfill_case_anchors.py
    python /tmp/backfill_case_anchors.py --apply
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections import OrderedDict, defaultdict
from datetime import datetime, timezone
from typing import Any

import asyncpg

from backend.binance.features import is_pre_live_cycle
from backend.features.hourly import HOUR, floor_hour
from backend.library.case_anchors import (
    HOURLY_TIMEOUT_SQL,
    INSERT_CASE_SIGNAL_SQL,
    LATEST_PUBLISHED_HOUR_SQL,
    MATURITY_DELAY,
    SYMBOL_HOURLY_RANGE_SQL,
    _parse_json,
    compute_vol_p0,
    detect_cycle_anchors,
    label_long_hourly_x2,
    label_short_hourly_e1a,
    score_query,
)
from backend.opportunities.common import EXCLUDED_SYMBOLS, finite
from backend.opportunities.cycle_watch import compute_paper_short_alt_baseline
from backend.opportunities.exit_signals import FORCE_CUSTOM_PLAN_SQL
from backend.opportunities.slots import X2_ALT_HOURLY_SQL, compute_long_x2_alt_baseline

DEFAULT_START = "2026-11-05T00:00:00+00:00"
DEFAULT_BATCH_SIZE = 25
DEFAULT_SLEEP_SECONDS = 0.05
ALT_CACHE_MAX_HOURS = 128
AltHourlyCache = OrderedDict[datetime, dict[str, list[dict[str, Any]]]]

CYCLES_BATCH_SQL = """
SELECT id, symbol, direction, status, start_at, start_price, trigger_at,
       extreme_at, extreme_price, end_at, end_reason, evaluated_at
FROM library_cycles
WHERE direction = 'up'
  AND status <> 'superseded'
  AND coalesce(end_reason, '') <> 'unverified'
  AND symbol <> ALL($1::text[])
  AND trigger_at >= $2
  AND id > $3
ORDER BY id
LIMIT $4
"""

BINANCE_CYCLES_BATCH_SQL = """
SELECT id, symbol, direction, status, start_at, start_price, trigger_at,
       extreme_at, extreme_price, end_at, end_reason, evaluated_at,
       prior_high_close, breakout_at
FROM library_cycles
WHERE direction = 'up'
  AND status <> 'superseded'
  AND coalesce(end_reason, '') <> 'unverified'
  AND symbol <> ALL($1::text[])
  AND trigger_at >= $2
  AND (prior_high_close IS NULL OR breakout_at IS NOT NULL)
  AND id > $3
ORDER BY id
LIMIT $4
"""

INSERT_BACKFILL_ANCHOR_SQL = """
INSERT INTO case_anchors (
    side, symbol, cycle_id, anchor_kind, anchor_hour,
    ref_high, ref_high_at, features,
    entry_price, label_net, label_alt, label_excess,
    label_reason, label_basis, matured_at
)
VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8::jsonb,
    $9, $10, $11, $12,
    $13, $14, $15
)
ON CONFLICT DO NOTHING
RETURNING id
"""

ALL_ANCHORS_CHRONOLOGICAL_SQL = """
SELECT id, side, symbol, cycle_id, anchor_hour, features,
       label_net, label_excess, label_basis, matured_at
FROM case_anchors
WHERE anchor_hour >= $1
ORDER BY anchor_hour ASC, id ASC
"""


def _parse_iso_utc(raw: str) -> datetime:
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


async def _load_alt_hour(
    db: Any,
    entry_hour: datetime,
    cache: AltHourlyCache,
    excluded: list[str],
) -> dict[str, list[dict[str, Any]]]:
    cached = cache.get(entry_hour)
    if cached is not None:
        cache.move_to_end(entry_hour)
        return cached
    rows = await db.fetch(
        X2_ALT_HOURLY_SQL, entry_hour, entry_hour + 47 * HOUR, excluded
    )
    by_sym: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        by_sym[row["symbol"]].append(dict(row))
    cache[entry_hour] = by_sym
    if len(cache) > ALT_CACHE_MAX_HOURS:
        cache.popitem(last=False)
    return by_sym


async def backfill_case_anchors(
    db: Any,
    *,
    start: datetime,
    now: datetime | None = None,
    apply: bool = False,
    skip_signals: bool = False,
    batch_size: int = DEFAULT_BATCH_SIZE,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    venue: str = "okx",
) -> dict[str, Any]:
    """Backfill historical anchors and optionally score them causally."""
    if venue == "binance":
        schemas = list(await db.fetchval("SELECT current_schemas(false)"))
        if not schemas or schemas[0] != "bn":
            raise RuntimeError(
                f"Binance case-anchor backfill requires bn search_path, got {schemas}"
            )
    cur_now = now or datetime.now(timezone.utc)
    excluded = list(EXCLUDED_SYMBOLS)
    latest_cap = floor_hour(cur_now) - HOUR
    latest_pub = await db.fetchval(LATEST_PUBLISHED_HOUR_SQL, latest_cap)
    if latest_pub is None:
        return {
            "mode": "apply" if apply else "dry-run",
            "venue": venue,
            "start": start.isoformat(),
            "cycles_scanned": 0,
            "skipped_pre_live": 0,
            "anchors_found": {"long": 0, "short": 0},
            "anchors_inserted": {"long": 0, "short": 0},
            "anchors_labeled": {"long": 0, "short": 0},
            "anchors_censored": {"long": 0, "short": 0},
            "signals_scored": {"long": 0, "short": 0},
            "signals_fired": {"long": 0, "short": 0},
        }

    alt_hourly_cache: AltHourlyCache = OrderedDict()
    alt_long_cache: dict[datetime, float | None] = {}
    alt_short_cache: dict[datetime, float | None] = {}

    cycles_scanned = 0
    skipped_pre_live = 0
    anchors_found = {"long": 0, "short": 0}
    anchors_inserted = {"long": 0, "short": 0}
    anchors_labeled = {"long": 0, "short": 0}
    anchors_censored = {"long": 0, "short": 0}
    dry_run_anchors: list[dict[str, Any]] = []
    synthetic_id = 0
    last_id = 0

    while True:
        cycles_sql = (
            BINANCE_CYCLES_BATCH_SQL if venue == "binance" else CYCLES_BATCH_SQL
        )
        cycles = await db.fetch(cycles_sql, excluded, start, last_id, batch_size)
        if not cycles:
            break
        for cyc in cycles:
            last_id = int(cyc["id"])
            cycles_scanned += 1
            cyc_dict = dict(cyc)
            start_at: datetime = cyc_dict["start_at"]
            if is_pre_live_cycle(start_at, venue=venue):
                skipped_pre_live += 1
                continue
            end_at: datetime | None = cyc_dict.get("end_at")
            fetch_end = (
                min(latest_pub, end_at + 49 * HOUR)
                if end_at is not None and cyc_dict.get("status") != "open"
                else latest_pub
            )
            async with db.transaction():
                await db.execute(HOURLY_TIMEOUT_SQL)
                await db.execute(FORCE_CUSTOM_PLAN_SQL)
                bars = [
                    dict(r)
                    for r in await db.fetch(
                        SYMBOL_HOURLY_RANGE_SQL,
                        cyc_dict["symbol"],
                        start_at - 168 * HOUR,
                        fetch_end,
                    )
                ]
            if not bars:
                continue

            vol_p0 = compute_vol_p0(bars, start_at)
            specs = detect_cycle_anchors(
                cyc_dict, bars, vol_p0=vol_p0, max_hour=latest_pub
            )
            for spec in specs:
                anchors_found[spec.side] += 1
                entry_price: float | None = None
                label_net: float | None = None
                label_alt: float | None = None
                label_excess: float | None = None
                label_reason: str | None = None
                label_basis: str | None = None
                matured_at: datetime | None = None

                if spec.anchor_hour + MATURITY_DELAY <= cur_now:
                    entry_hour = spec.anchor_hour + HOUR
                    if spec.side == "long":
                        sim = label_long_hourly_x2(
                            bars,
                            anchor_hour=spec.anchor_hour,
                            start_at=start_at,
                            start_price=finite(cyc_dict.get("start_price")),
                            vol_p0=vol_p0,
                        )
                        if entry_hour not in alt_long_cache:
                            by_sym = await _load_alt_hour(
                                db, entry_hour, alt_hourly_cache, excluded
                            )
                            alt_long_cache[entry_hour] = compute_long_x2_alt_baseline(
                                by_sym, entry_hour
                            )
                        alt_val = alt_long_cache[entry_hour]
                    else:
                        sim = label_short_hourly_e1a(
                            bars,
                            anchor_hour=spec.anchor_hour,
                            ref_high=spec.ref_high,
                        )
                        if entry_hour not in alt_short_cache:
                            by_sym = await _load_alt_hour(
                                db, entry_hour, alt_hourly_cache, excluded
                            )
                            short_alt = compute_paper_short_alt_baseline(
                                by_sym, entry_hour
                            )
                            alt_short_cache[entry_hour] = short_alt
                        alt_val = alt_short_cache[entry_hour]

                    entry_price = finite(sim.get("entry_price"))
                    net_val = finite(sim.get("net"))
                    label_reason = str(sim.get("reason") or "censored")
                    label_basis = "hourly_backfill"
                    label_alt = alt_val
                    if net_val is not None and alt_val is not None:
                        label_net = net_val
                        label_excess = net_val - alt_val
                        matured_at = spec.anchor_hour + MATURITY_DELAY
                        anchors_labeled[spec.side] += 1
                    else:
                        anchors_censored[spec.side] += 1

                if apply:
                    async with db.transaction():
                        await db.execute(HOURLY_TIMEOUT_SQL)
                        inserted_id = await db.fetchval(
                            INSERT_BACKFILL_ANCHOR_SQL,
                            spec.side,
                            spec.symbol,
                            spec.cycle_id,
                            spec.anchor_kind,
                            spec.anchor_hour,
                            spec.ref_high,
                            spec.ref_high_at,
                            json.dumps(spec.features, allow_nan=False),
                            entry_price,
                            label_net,
                            label_alt,
                            label_excess,
                            label_reason,
                            label_basis,
                            matured_at,
                        )
                        if inserted_id is not None:
                            anchors_inserted[spec.side] += 1
                else:
                    synthetic_id += 1
                    dry_run_anchors.append(
                        {
                            "id": synthetic_id,
                            "side": spec.side,
                            "symbol": spec.symbol,
                            "cycle_id": spec.cycle_id,
                            "anchor_hour": spec.anchor_hour,
                            "features": spec.features,
                            "label_net": label_net,
                            "label_excess": label_excess,
                            "label_basis": label_basis,
                            "matured_at": matured_at,
                        }
                    )

            if sleep_seconds > 0:
                await asyncio.sleep(sleep_seconds)

    signals_scored = {"long": 0, "short": 0}
    signals_fired = {"long": 0, "short": 0}
    if not skip_signals:
        if apply:
            all_anchors = [
                dict(r) for r in await db.fetch(ALL_ANCHORS_CHRONOLOGICAL_SQL, start)
            ]
        else:
            all_anchors = sorted(
                dry_run_anchors, key=lambda r: (r["anchor_hour"], r["id"])
            )

        by_side: dict[str, list[dict[str, Any]]] = {"long": [], "short": []}
        for row in all_anchors:
            if row["side"] in by_side:
                by_side[row["side"]].append(row)

        for side in ("long", "short"):
            rows = by_side[side]
            matured_pool: list[dict[str, Any]] = []
            # Sort candidates that can enter the pool by matured_at ascending.
            maturable = sorted(
                (
                    r
                    for r in rows
                    if r.get("matured_at") is not None
                    and finite(r.get("label_net")) is not None
                    and finite(r.get("label_excess")) is not None
                ),
                key=lambda r: (r["matured_at"], r["id"]),
            )
            m_idx = 0
            for anchor in rows:
                q_hour: datetime = anchor["anchor_hour"]
                while (
                    m_idx < len(maturable) and maturable[m_idx]["matured_at"] <= q_hour
                ):
                    matured_pool.append(maturable[m_idx])
                    m_idx += 1
                res = score_query(
                    side=side,
                    symbol=str(anchor["symbol"]),
                    cycle_id=int(anchor["cycle_id"]),
                    query_hour=q_hour,
                    query_features=_parse_json(anchor["features"], {}) or {},
                    pool_anchors=matured_pool,
                    query_time=q_hour,
                )
                if res is None:
                    continue
                signals_scored[side] += 1
                if res.fire:
                    signals_fired[side] += 1
                if apply:
                    async with db.transaction():
                        await db.execute(HOURLY_TIMEOUT_SQL)
                        await db.execute(
                            INSERT_CASE_SIGNAL_SQL,
                            cur_now,
                            res.query_hour,
                            res.side,
                            res.symbol,
                            res.cycle_id,
                            "anchor",
                            str(anchor["id"]),
                            res.k,
                            res.pool_cycles,
                            json.dumps(res.neighbours, allow_nan=False),
                            res.win_share,
                            res.mean_net,
                            res.mean_excess,
                            res.fire,
                        )

    return {
        "mode": "apply" if apply else "dry-run",
        "venue": venue,
        "start": start.isoformat(),
        "cycles_scanned": cycles_scanned,
        "skipped_pre_live": skipped_pre_live,
        "anchors_found": anchors_found,
        "anchors_inserted": anchors_inserted,
        "anchors_labeled": anchors_labeled,
        "anchors_censored": anchors_censored,
        "signals_scored": signals_scored,
        "signals_fired": signals_fired,
    }


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--apply", action="store_true", help="Write rows to DB.")
    parser.add_argument(
        "--venue",
        choices=("okx", "binance"),
        default="okx",
        help="Target venue schema (okx=public, binance=bn).",
    )
    parser.add_argument(
        "--start",
        default=DEFAULT_START,
        help=f"UTC ISO start for cycle trigger_at (default {DEFAULT_START}).",
    )
    parser.add_argument(
        "--skip-signals",
        action="store_true",
        help="Only backfill case_anchors; skip scoring into case_signals.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"Cycles per batch (default {DEFAULT_BATCH_SIZE}).",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=DEFAULT_SLEEP_SECONDS,
        help=f"Seconds to pause between cycles (default {DEFAULT_SLEEP_SECONDS}).",
    )
    args = parser.parse_args(argv)
    if args.batch_size < 1:
        parser.error("--batch-size must be >= 1")
    if args.sleep < 0:
        parser.error("--sleep must be >= 0")
    args.start_dt = _parse_iso_utc(args.start)
    return args


async def main(args):
    if "DATABASE_URL" not in os.environ:
        print("DATABASE_URL is required", file=sys.stderr)
        raise SystemExit(2)
    server_settings = {"application_name": f"backfill_case_anchors_{args.venue}"}
    if args.venue == "binance":
        server_settings["search_path"] = "bn,public"
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"],
        server_settings=server_settings,
    )
    try:
        summary = await backfill_case_anchors(
            db,
            start=args.start_dt,
            apply=args.apply,
            skip_signals=args.skip_signals,
            batch_size=args.batch_size,
            sleep_seconds=args.sleep,
            venue=args.venue,
        )
        print(json.dumps(summary, indent=2, ensure_ascii=False), flush=True)
    finally:
        await db.close()


if __name__ == "__main__":
    try:
        asyncio.run(main(arguments()))
    except (RuntimeError, ValueError) as error:
        print(f"Backfill stopped: {error}", file=sys.stderr)
        raise SystemExit(1) from None
    except Exception as error:
        print(f"Backfill stopped: {type(error).__name__}", file=sys.stderr)
        raise SystemExit(1) from None
