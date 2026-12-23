"""Compare open cycles with complete cycles using percentile-rank distances."""

import json
from bisect import bisect_left, bisect_right
from math import isfinite, log, sqrt
from statistics import median

from backend.binance.features import is_pre_live_cycle
from backend.library.cycle_types import CYCLE_TYPE_SQL

RISE_BUCKETS = (("<50", None, 50), ("50–100", 50, 100), (">=100", 100, None))
FEATURES = (
    "rise_pct",
    "hours_up",
    "volume_x_pre",
    "oi_change_pct",
    "retail_change",
    "liquidation_log_ratio",
)
COLUMNS = f"""
c.id, c.symbol, c.start_at, c.top_at, c.end_at, c.evaluated_at, c.rise_pct,
c.fall_pct, c.hours_up, c.hours_down, c.profile, {CYCLE_TYPE_SQL} AS type
"""


def decode(value):
    return json.loads(value) if isinstance(value, str) else value


def finite(value):
    return value if value is not None and isfinite(value) else None


def features(cycle):
    pump = (decode(cycle["profile"]) or {}).get("pump") or {}
    start, end = pump.get("retail_start"), pump.get("retail_end")
    short, long = pump.get("short_liq_usd"), pump.get("long_liq_usd")
    values = (
        cycle["rise_pct"],
        cycle["hours_up"],
        pump.get("volume_x_pre"),
        pump.get("oi_change_pct"),
        end / start - 1 if end is not None and start and start > 0 else None,
        log(short + 1) - log(long + 1)
        if short is not None and long is not None and min(short, long) >= 0
        else None,
    )
    return {name: finite(value) for name, value in zip(FEATURES, values, strict=True)}


def percentile(value, distribution):
    if value is None or not distribution:
        return None
    lo = bisect_left(distribution, value)
    hi = bisect_right(distribution, value)
    return (lo + hi) / (2 * len(distribution))


def ranks(vector, distributions):
    return tuple(percentile(vector[name], distributions[name]) for name in FEATURES)


def overlaps(current, candidate):
    return (
        current["symbol"] == candidate["symbol"]
        and candidate["start_at"] <= current["evaluated_at"]
        and current["start_at"] <= candidate["end_at"]
    )


def nearest(current, candidates, distributions):
    reference = ranks(features(current), distributions)
    matches = []
    for candidate, coordinates in candidates:
        if overlaps(current, candidate):
            continue
        shared = [
            (a - b) ** 2
            for a, b in zip(reference, coordinates, strict=True)
            if a is not None and b is not None
        ]
        if len(shared) >= 4:
            matches.append((sqrt(sum(shared) / len(shared)), candidate["id"]))
    return [
        {"id": identifier, "distance": dist} for dist, identifier in sorted(matches)[:3]
    ]


def prepare(complete):
    vectors = [features(cycle) for cycle in complete]
    distributions = {
        name: sorted(vector[name] for vector in vectors if vector[name] is not None)
        for name in FEATURES
    }
    return [
        (cycle, ranks(vector, distributions))
        for cycle, vector in zip(complete, vectors, strict=True)
    ], distributions


def bucket_bounds(rise_pct):
    return next(
        (label, lo, hi)
        for label, lo, hi in RISE_BUCKETS
        if (lo is None or rise_pct >= lo) and (hi is None or rise_pct < hi)
    )


def midpoint(cycles, field):
    values = [cycle[field] for cycle in cycles if cycle[field] is not None]
    return median(values) if values else None


async def record_matches(db, cycle_ids, hour, *, venue: str = "okx"):
    if not cycle_ids:
        return
    complete_flag_gate = (
        " AND NOT EXISTS ("
        "SELECT 1 FROM library_cycle_feedback f "
        "WHERE f.cycle_id = c.id AND f.source = 'user' AND f.resolved_at IS NULL"
        ")"
        if venue == "binance"
        else ""
    )
    complete = [
        row
        for row in await db.fetch(
            f"""SELECT {COLUMNS} FROM library_cycles c
                WHERE c.direction='up' AND c.status='complete'{complete_flag_gate}"""
        )
        if not is_pre_live_cycle(row["start_at"], venue=venue)
    ]
    current_gate = (
        " AND (c.prior_high_close IS NULL OR c.breakout_at IS NOT NULL)"
        if venue == "binance"
        else ""
    )
    current = [
        row
        for row in await db.fetch(
            f"SELECT {COLUMNS} FROM library_cycles c "
            f"WHERE c.id=ANY($1::bigint[]){current_gate}",
            cycle_ids,
        )
        if not is_pre_live_cycle(row["start_at"], venue=venue)
    ]
    if not current:
        return
    candidates, distributions = prepare(complete)
    by_id = {cycle["id"]: cycle for cycle in complete}
    buckets = {label: [] for label, _, _ in RISE_BUCKETS}
    for cycle in complete:
        if cycle["rise_pct"] is not None:
            buckets[bucket_bounds(cycle["rise_pct"])[0]].append(cycle)
    bucket_falls = {
        label: midpoint(cycles, "fall_pct") for label, cycles in buckets.items()
    }
    records = []
    for cycle in current:
        matches = nearest(cycle, candidates, distributions)
        similar = [by_id[match["id"]] for match in matches]
        bucket = bucket_bounds(cycle["rise_pct"])[0]
        records.append(
            (
                cycle["id"],
                hour,
                cycle["rise_pct"],
                cycle["fall_pct"] or 0,
                cycle["type"],
                json.dumps(matches),
                midpoint(similar, "fall_pct"),
                bucket_falls[bucket],
            )
        )
    await db.executemany(
        """INSERT INTO library_cycle_matches
           (cycle_id, hour, rise_pct, fall_pct, type, matches,
            similar_median_fall_pct, bucket_median_fall_pct)
           VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,$8) ON CONFLICT DO NOTHING""",
        records,
    )


async def bucket_stats(db, rise_pct, *, venue: str = "okx"):
    label, lo, hi = bucket_bounds(rise_pct)
    open_gate = (
        " AND (prior_high_close IS NULL OR breakout_at IS NOT NULL)"
        if venue == "binance"
        else ""
    )
    complete_gate = (
        " AND NOT EXISTS ("
        "SELECT 1 FROM library_cycle_feedback f "
        "WHERE f.cycle_id = library_cycles.id "
        "AND f.source = 'user' AND f.resolved_at IS NULL"
        ")"
        if venue == "binance"
        else ""
    )
    row = await db.fetchrow(
        f"""SELECT count(*) FILTER (WHERE status='complete'{complete_gate}) AS count,
                   percentile_cont(0.5) WITHIN GROUP (ORDER BY fall_pct)
                       FILTER (WHERE status='complete'{complete_gate})
                       AS median_fall_pct,
                   percentile_cont(0.5) WITHIN GROUP (ORDER BY hours_down)
                       FILTER (WHERE status='complete'{complete_gate})
                       AS median_hours_down,
                   count(*) FILTER (WHERE status='open'{open_gate}
                       AND top_at < now() - interval '72 hours')
                       AS open_topped_over_72h
            FROM library_cycles WHERE direction='up' AND rise_pct IS NOT NULL
              AND ($1::float8 IS NULL OR rise_pct >= $1)
              AND ($2::float8 IS NULL OR rise_pct < $2)""",
        lo,
        hi,
    )
    return {"label": label, **dict(row)}


def present(cycle):
    return {
        **{
            key: cycle[key]
            for key in (
                "id",
                "symbol",
                "top_at",
                "rise_pct",
                "fall_pct",
                "hours_up",
                "hours_down",
                "type",
            )
        },
        "features": features(cycle),
    }


async def latest_match(db, cycle_id, *, venue: str = "okx"):
    gate = (
        " AND (c.prior_high_close IS NULL OR c.breakout_at IS NOT NULL)"
        if venue == "binance"
        else ""
    )
    row = await db.fetchrow(
        f"""SELECT {COLUMNS}, m.hour, m.matches, m.similar_median_fall_pct,
                   m.bucket_median_fall_pct, m.rise_pct AS matched_rise_pct,
                   m.fall_pct AS matched_fall_pct, m.type AS matched_type
            FROM library_cycles c JOIN library_cycle_matches m ON m.cycle_id=c.id
            WHERE c.id=$1 AND c.direction='up' AND c.status='open'{gate}
            ORDER BY m.hour DESC LIMIT 1""",
        cycle_id,
    )
    if row is None:
        return None
    matches = decode(row["matches"])
    matched_flag_gate = (
        " AND NOT EXISTS ("
        "SELECT 1 FROM library_cycle_feedback f "
        "WHERE f.cycle_id = c.id AND f.source = 'user' AND f.resolved_at IS NULL"
        ")"
        if venue == "binance"
        else ""
    )
    matched = await db.fetch(
        f"""SELECT {COLUMNS} FROM library_cycles c
            WHERE c.id=ANY($1::bigint[]) AND c.direction='up'
              AND c.status='complete'{matched_flag_gate}""",
        [match["id"] for match in matches],
    )
    by_id = {cycle["id"]: cycle for cycle in matched}
    similar = [
        {**present(by_id[match["id"]]), "distance": match["distance"]}
        for match in matches
        if match["id"] in by_id
    ]
    current = present(row)
    current.update(
        rise_pct=row["matched_rise_pct"],
        fall_pct=row["matched_fall_pct"],
        type=row["matched_type"],
    )
    current["features"]["rise_pct"] = current["rise_pct"]
    return {
        "cycle_id": cycle_id,
        "hour": row["hour"],
        "type": current["type"],
        "rise_pct": current["rise_pct"],
        "fall_pct": current["fall_pct"],
        "current": current,
        "matches": similar,
        "similar_median_fall_pct": row["similar_median_fall_pct"],
        "similar_median_hours_down": midpoint(similar, "hours_down"),
        "bucket_median_fall_pct": row["bucket_median_fall_pct"],
        "bucket": (
            await bucket_stats(db, current["rise_pct"], venue="binance")
            if venue == "binance"
            else await bucket_stats(db, current["rise_pct"])
        ),
    }
