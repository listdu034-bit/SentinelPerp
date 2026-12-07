"""Add the raw feature value onto stored contribution terms.

[--start, --end) selects hours that already have prediction rows. Each term
gets the raw value of its feature at that hour (``|x|`` uses ``x``). Score,
rank, eligibility, the already-moving flag, outcomes, and the existing term
fields stay as stored. A row whose terms already include ``value`` is left
alone. Dry-run prints one line per hour and writes nothing:

    2026-12-06T12:00:00+00:00 rows=120 update=40

``rows`` counts stored rows whose contributions are a list. ``update`` counts
how many of those still need a value. ``--apply`` loads hourly features only
when some row needs a value, then runs one UPDATE.

The api image does not include scripts/. Copy this file and run it with the
working directory and PYTHONPATH set to the app root:

    docker cp scripts/fill_contribution_values.py \\
        <api>:/tmp/fill_contribution_values.py
    docker exec -w /app -e PYTHONPATH=/app -e DATABASE_URL=... <api> \\
        python /tmp/fill_contribution_values.py --start ... --end ...
"""

import argparse
import asyncio
import json
import os
import sys
from asyncio import to_thread
from datetime import datetime, timedelta

import asyncpg
import pandas as pd

from backend.features.hourly import align_hour
from backend.opportunities.features import FEATURE_NAMES, HISTORY, build
from backend.opportunities.live import (
    HOURLY_SQL,
    LOCK_TIMEOUT_SQL,
    STATEMENT_TIMEOUT_SQL,
    _py_hour,
)
from backend.opportunities.model import _raw_value
from backend.storage.collection_modes import QUERY as MODES_QUERY

STORED_SQL = (
    "SELECT hour, symbol, model_version, contributions "
    "FROM opportunity_predictions "
    "WHERE hour >= $1 AND hour < $2 "
    "ORDER BY hour, model_version, symbol"
)
UPDATE_SQL = (
    "UPDATE opportunity_predictions AS p "
    "SET contributions = v.note::jsonb "
    "FROM unnest($1::timestamptz[], $2::text[], $3::text[], $4::text[]) "
    "AS v(hour, symbol, model_version, note) "
    "WHERE p.hour = v.hour AND p.symbol = v.symbol "
    "AND p.model_version = v.model_version"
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


def _parse_terms(value):
    if value is None:
        return None
    parsed = json.loads(value) if isinstance(value, str) else value
    if not isinstance(parsed, list):
        return None
    return parsed


def _missing_value(terms):
    return any(isinstance(term, dict) and "value" not in term for term in terms)


def _base_feature(name):
    if (
        isinstance(name, str)
        and len(name) > 2
        and name.startswith("|")
        and name.endswith("|")
    ):
        return name[1:-1]
    return name


def _values_at(frame, hour, symbol):
    stamp = pd.Timestamp(hour)
    if stamp.tzinfo is None:
        stamp = stamp.tz_localize("UTC")
    else:
        stamp = stamp.tz_convert("UTC")
    try:
        row = frame.loc[(stamp, symbol)]
    except KeyError:
        return None
    if isinstance(row, pd.DataFrame):
        row = row.iloc[-1]
    return {name: row[name] for name in FEATURE_NAMES}


def _attach(frame, pending):
    hours, symbols, versions, notes = [], [], [], []
    for row, terms in pending:
        values = _values_at(frame, row["hour"], row["symbol"])
        updated = []
        for term in terms:
            if not isinstance(term, dict):
                updated.append(term)
                continue
            copied = dict(term)
            feature = _base_feature(copied.get("feature"))
            copied["value"] = _raw_value(values, feature)
            updated.append(copied)
        hours.append(row["hour"])
        symbols.append(row["symbol"])
        versions.append(row["model_version"])
        notes.append(json.dumps(updated, allow_nan=False))
    return hours, symbols, versions, notes


def _notes(rows, modes, pending):
    return _attach(build(rows, modes), pending)


def _grouped(stored):
    grouped = {}
    order = []
    for row in stored:
        hour = _py_hour(row["hour"])
        if hour not in grouped:
            grouped[hour] = []
            order.append(hour)
        grouped[hour].append(
            {
                "hour": hour,
                "symbol": str(row["symbol"]),
                "model_version": str(row["model_version"]),
                "contributions": row["contributions"],
            }
        )
    return [(hour, grouped[hour]) for hour in order]


def format_hour(hour, rows, update):
    return f"{hour.isoformat()} rows={rows} update={update}"


async def fill_values(db, start, end, *, apply):
    """Print one line per stored hour. Write values only when asked."""
    await db.execute(LOCK_TIMEOUT_SQL)
    await db.execute(STATEMENT_TIMEOUT_SQL)
    stored = [dict(row) for row in await db.fetch(STORED_SQL, start, end)]
    grouped = _grouped(stored)
    if not grouped:
        return []
    summaries = []
    pending = []
    for hour, rows in grouped:
        present = 0
        hour_pending = []
        for row in rows:
            terms = _parse_terms(row["contributions"])
            if terms is None:
                continue
            present += 1
            if _missing_value(terms):
                hour_pending.append((row, terms))
        summaries.append({"hour": hour, "rows": present, "update": len(hour_pending)})
        print(format_hour(hour, present, len(hour_pending)), flush=True)
        pending.extend(hour_pending)
    if not pending or not apply:
        return summaries
    first = min(row["hour"] for row, _terms in pending)
    last = max(row["hour"] for row, _terms in pending)
    loaded = [
        dict(row)
        for row in await db.fetch(
            HOURLY_SQL, first - HISTORY, last + timedelta(hours=1)
        )
    ]
    modes = [dict(row) for row in await db.fetch(MODES_QUERY)]
    packed = await to_thread(_notes, loaded, modes, pending)
    await db.execute(UPDATE_SQL, *packed)
    return summaries


async def main(args):
    if "DATABASE_URL" not in os.environ:
        print("DATABASE_URL is required", file=sys.stderr)
        raise SystemExit(2)
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"],
        server_settings={"application_name": "fill_contribution_values"},
    )
    try:
        await fill_values(db, args.start, args.end, apply=args.apply)
    finally:
        await db.close()


if __name__ == "__main__":
    try:
        asyncio.run(main(arguments()))
    except (RuntimeError, ValueError) as error:
        print(f"Fill stopped: {error}", file=sys.stderr)
        raise SystemExit(1) from None
    except Exception as error:
        print(f"Fill stopped: {type(error).__name__}", file=sys.stderr)
        raise SystemExit(1) from None
