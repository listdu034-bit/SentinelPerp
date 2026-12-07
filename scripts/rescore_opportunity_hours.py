"""Rewrite stored contribution JSON so each term includes the raw value.

[--start, --end) selects hours that already have prediction rows. Each hour
is scored again with the model version that wrote it, not the model that is
active now. Dry-run prints one line per hour and writes nothing:

    2026-12-06T12:00:00+00:00 rows=120 rank_changes=0 changed=40

``rows`` is how many rows those versions score. ``rank_changes`` counts a
symbol whose rank differs, including a ranked row the rewrite would drop.
``changed`` counts rows whose score, rank, eligibility, already-moving flag,
or contributions differ. Rank changes must be 0; the script stops before
writing when any hour has one. --apply uses the live insert, which leaves
outcome columns in place.

The api image does not include scripts/. Copy this file and run it with the
working directory and PYTHONPATH set to the app root:

    docker cp scripts/rescore_opportunity_hours.py \\
        <api>:/tmp/rescore_opportunity_hours.py
    docker exec -w /app -e PYTHONPATH=/app -e DATABASE_URL=... <api> \\
        python /tmp/rescore_opportunity_hours.py --start ... --end ...
"""

import argparse
import asyncio
import json
import os
import sys
from asyncio import to_thread
from datetime import datetime, timedelta

import asyncpg

from backend.features.hourly import align_hour
from backend.opportunities.features import HISTORY
from backend.opportunities.live import (
    HOURLY_SQL,
    INSERT_SQL,
    LOCK_TIMEOUT_SQL,
    STATEMENT_TIMEOUT_SQL,
    _columns,
    _py_hour,
    _score_loaded,
    model_from_row,
)
from backend.storage.collection_modes import QUERY as MODES_QUERY

STORED_SQL = (
    "SELECT hour, symbol, model_version, score, rank, eligible, "
    "already_moving, contributions FROM opportunity_predictions "
    "WHERE hour >= $1 AND hour < $2 "
    "ORDER BY hour, model_version, symbol"
)
VERSIONS_SQL = (
    "SELECT version, kind, label, features, weights, intercept, mean, sd "
    "FROM opportunity_models WHERE version = ANY($1::text[])"
)


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--start", required=True, type=datetime.fromisoformat)
    parser.add_argument("--end", required=True, type=datetime.fromisoformat)
    args = parser.parse_args(argv)
    try:
        args.start = align_hour(args.start, "start")
        args.end = align_hour(args.end, "end")
        if args.start >= args.end:
            raise ValueError("start must precede end")
    except (TypeError, ValueError) as error:
        parser.error(str(error))
    return args


def _rank(value):
    if value is None:
        return None
    return int(value)


def _parsed_note(value):
    if value is None:
        return None
    if isinstance(value, str):
        return json.loads(value)
    return value


def _same_score(left, right):
    if left is None and right is None:
        return True
    if left is None or right is None:
        return False
    return float(left) == float(right)


def _payload_differs(previous, item):
    if not _same_score(previous["score"], item["score"]):
        return True
    if _rank(previous["rank"]) != _rank(item["rank"]):
        return True
    if bool(previous["eligible"]) != bool(item["eligible"]):
        return True
    if bool(previous["already_moving"]) != bool(item["already_moving"]):
        return True
    return _parsed_note(previous["contributions"]) != _parsed_note(
        item["contributions"]
    )


def diff_hour(stored, records):
    """Rows, rank changes, and rows the live insert would rewrite."""
    new = {(item["symbol"], item["model_version"]): item for item in records}
    old = {}
    for row in stored:
        old[(str(row["symbol"]), str(row["model_version"]))] = row
    rank_changes = 0
    changed = 0
    for key, item in new.items():
        previous = old.get(key)
        if previous is None:
            changed += 1
            if _rank(item["rank"]) is not None:
                rank_changes += 1
            continue
        if _rank(previous["rank"]) != _rank(item["rank"]):
            rank_changes += 1
        if _payload_differs(previous, item):
            changed += 1
    for key, previous in old.items():
        if key not in new and _rank(previous["rank"]) is not None:
            rank_changes += 1
    return {
        "rows": len(records),
        "rank_changes": rank_changes,
        "changed": changed,
    }


def format_hour(hour, summary):
    return (
        f"{hour.isoformat()} rows={summary['rows']} "
        f"rank_changes={summary['rank_changes']} "
        f"changed={summary['changed']}"
    )


def _window(rows, hour):
    """Feature rows the live job would load for this hour."""
    start = hour - HISTORY
    end = hour + timedelta(hours=1)
    kept = []
    for row in rows:
        stamp = _py_hour(row["hour"])
        if start <= stamp < end:
            kept.append(row)
    return kept


def _score_plan(rows, modes, plan, models):
    scored = {}
    for hour, versions in plan:
        chosen = [models[version] for version in versions]
        scored[hour] = _score_loaded(_window(rows, hour), modes, chosen, hour)
    return scored


def _plan(stored_rows):
    grouped = {}
    order = []
    versions = []
    seen = set()
    plan = []
    for row in stored_rows:
        hour = _py_hour(row["hour"])
        version = str(row["model_version"])
        row = dict(row)
        row["hour"] = hour
        row["model_version"] = version
        if hour not in grouped:
            grouped[hour] = []
            order.append(hour)
        grouped[hour].append(row)
        if version not in seen:
            seen.add(version)
            versions.append(version)
    for hour in order:
        hour_versions = []
        for row in grouped[hour]:
            if row["model_version"] not in hour_versions:
                hour_versions.append(row["model_version"])
        plan.append((hour, hour_versions))
    return plan, grouped, versions


async def rescore(db, start, end, *, apply):
    """Print one line per stored hour. Write only when ranks are unchanged."""
    await db.execute(LOCK_TIMEOUT_SQL)
    await db.execute(STATEMENT_TIMEOUT_SQL)
    stored_rows = [dict(row) for row in await db.fetch(STORED_SQL, start, end)]
    plan, grouped, versions = _plan(stored_rows)
    if not plan:
        return []
    found = [dict(row) for row in await db.fetch(VERSIONS_SQL, versions)]
    models = {str(row["version"]): model_from_row(row) for row in found}
    missing = [version for version in versions if version not in models]
    if missing:
        raise ValueError(f"missing model {missing[0]}")
    loaded = [
        dict(row) for row in await db.fetch(HOURLY_SQL, start - HISTORY, end)
    ]
    modes = [dict(row) for row in await db.fetch(MODES_QUERY)]
    scored = await to_thread(_score_plan, loaded, modes, plan, models)
    summaries = []
    pending = []
    for hour, _versions in plan:
        records = scored[hour]
        summary = diff_hour(grouped[hour], records)
        summary["hour"] = hour
        summaries.append(summary)
        print(format_hour(hour, summary), flush=True)
        if records:
            pending.append(records)
    if any(item["rank_changes"] for item in summaries):
        raise ValueError("rank changes must be 0")
    if apply:
        for records in pending:
            await db.execute(INSERT_SQL, *_columns(records))
    return summaries


async def main(args):
    if "DATABASE_URL" not in os.environ:
        print("DATABASE_URL is required", file=sys.stderr)
        raise SystemExit(2)
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"],
        server_settings={"application_name": "rescore_opportunity_hours"},
    )
    try:
        await rescore(db, args.start, args.end, apply=args.apply)
    finally:
        await db.close()


if __name__ == "__main__":
    try:
        asyncio.run(main(arguments()))
    except (RuntimeError, ValueError) as error:
        print(f"Rescore stopped: {error}", file=sys.stderr)
        raise SystemExit(1) from None
    except Exception as error:
        print(f"Rescore stopped: {type(error).__name__}", file=sys.stderr)
        raise SystemExit(1) from None
