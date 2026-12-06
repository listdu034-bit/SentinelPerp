"""Fit opportunity models and print the walk-forward report. Dry-run unless --apply.

Scored hours are [--start, --end), defaulting to every stored hour. The read
extends that window: feature rows load from start − 168h through end + 24h so
the features and the 24h labels of every scored hour are defined.

--apply inserts the models inactive. --activate requires --apply and, in one
transaction, deactivates the previous active model of each kind, then inserts
the new rows active. A version that already exists is an insert error. The
version is ``{kind}-v1-YYYYMMDDHHMM`` of trained_until, so two ends on the
same calendar day do not collide.

The api image does not include scripts/. Copy this file and run it with the
working directory and PYTHONPATH set to the app root:

    docker cp scripts/fit_opportunity_models.py <api>:/tmp/fit_opportunity_models.py
    docker exec -w /app -e PYTHONPATH=/app -e DATABASE_URL=... <api> \
        python /tmp/fit_opportunity_models.py
"""

import argparse
import asyncio
import json
import os
import sys
from datetime import datetime, timedelta

import asyncpg

from backend.features.hourly import align_hour
from backend.opportunities.backtest import (
    assemble,
    evaluate,
    json_ready,
    predictions_at,
)
from backend.opportunities.features import HISTORY, HOURLY_COLUMNS
from backend.opportunities.labels import LABEL_HOURS
from backend.storage.collection_modes import QUERY as MODES_QUERY

# Re-export so the live job and this script score through one function object.
score_hour = predictions_at

_COLUMN_LIST = ", ".join(HOURLY_COLUMNS)
HOURLY_SQL = (
    f"SELECT {_COLUMN_LIST} FROM feature_hourly "
    "WHERE ($1::timestamptz IS NULL OR hour >= $1) "
    "AND ($2::timestamptz IS NULL OR hour < $2) "
    "ORDER BY hour, symbol"
)
EVENTS_SQL = (
    "SELECT symbol, opened_at FROM mover_events "
    "WHERE ($1::timestamptz IS NULL OR opened_at >= $1) "
    "AND ($2::timestamptz IS NULL OR opened_at < $2)"
)
INSERT_SQL = (
    "INSERT INTO opportunity_models ("
    "version, kind, label, features, weights, intercept, mean, sd, "
    "trained_from, trained_until, calibration, metrics, active"
    ") VALUES ("
    "$1, $2, $3, $4::jsonb, $5::jsonb, $6, $7::jsonb, $8::jsonb, "
    "$9, $10, $11::jsonb, $12::jsonb, $13)"
)
DEACTIVATE_SQL = (
    "UPDATE opportunity_models SET active = FALSE WHERE kind = $1 AND active"
)


def read_window(start, end):
    """Hour bounds to load so [start, end) has features and labels."""
    load_start = None if start is None else start - HISTORY
    load_end = None if end is None else end + timedelta(hours=LABEL_HOURS)
    return load_start, load_end


def _json_value(value):
    if isinstance(value, dict):
        return {key: _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    if isinstance(value, datetime):
        return value.isoformat()
    return value


def json_text(value):
    """JSON text safe for jsonb: null instead of NaN, timestamps as text."""
    return json.dumps(_json_value(json_ready(value)), allow_nan=False)


def format_report(models):
    """Stdout report. The same numbers are stored on each model."""
    lines = []
    for model in models:
        metrics = model["metrics"]
        lines.append(
            f"{model['version']} kind={model['kind']} auc={metrics['auc']} "
            f"folds={len(metrics['folds'])} samples={metrics['samples']}"
        )
        for fold in metrics["folds"]:
            lines.append(
                f"  fold {fold['start'].isoformat()} {fold['end'].isoformat()} "
                f"train={fold['train']} test={fold['test']} auc={fold['auc']} "
                f"train_max_hour={fold['train_max_hour'].isoformat()}"
            )
        calibration = metrics["calibration"]
        for band in calibration["bands"]:
            lines.append(
                f"  band {band['band']} count={band['count']} "
                f"up20={band['up20']} down20={band['down20']} "
                f"up_first={band['up_first']} "
                f"median_max_up={band['median_max_up']} "
                f"median_max_down={band['median_max_down']}"
            )
        base = calibration["base"]
        lines.append(
            f"  base count={base['count']} up20={base['up20']} "
            f"down20={base['down20']} up_first={base['up_first']} "
            f"median_max_up={base['median_max_up']} "
            f"median_max_down={base['median_max_down']}"
        )
        for key, item in metrics["precision"].items():
            lines.append(
                f"  top{key} rate={item['rate']} base={item['base']} "
                f"count={item['count']}"
            )
        recall = metrics["mover_recall"]
        lines.append(
            f"  mover_recall events={recall['events']} hits={recall['hits']} "
            f"share={recall['share']} "
            f"median_lead_hours={recall['median_lead_hours']}"
        )
        lines.append(
            f"  distinct_symbols_per_day={metrics['distinct_symbols_per_day']}"
        )
    return "\n".join(lines)


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--activate", action="store_true")
    parser.add_argument("--start", type=datetime.fromisoformat)
    parser.add_argument("--end", type=datetime.fromisoformat)
    args = parser.parse_args(argv)
    try:
        if args.activate and not args.apply:
            raise ValueError("--activate requires --apply")
        if args.start is not None:
            args.start = align_hour(args.start, "start")
        if args.end is not None:
            args.end = align_hour(args.end, "end")
        if args.start is not None and args.end is not None and args.start >= args.end:
            raise ValueError("start must precede end")
    except (TypeError, ValueError) as error:
        parser.error(str(error))
    return args


async def load(db, start, end):
    """Feature rows, collection modes, and mover events for the scored window."""
    load_start, load_end = read_window(start, end)
    rows = await db.fetch(HOURLY_SQL, load_start, load_end)
    modes = await db.fetch(MODES_QUERY)
    events = await db.fetch(EVENTS_SQL, start, end)
    return (
        [dict(row) for row in rows],
        [dict(row) for row in modes],
        [dict(row) for row in events],
    )


async def fit_models(rows, modes, events, *, start, end):
    if not rows:
        raise ValueError("no samples")
    frame = assemble(rows, modes, start=start, end=end)
    return evaluate(frame, events, end=end)


async def persist(db, models, *, apply, activate):
    """Insert models. Dry-run writes nothing. Activate swaps the active row."""
    if not apply:
        return 0
    async with db.transaction():
        await db.execute("SET LOCAL lock_timeout = '2s'")
        for model in models:
            if activate:
                await db.execute(DEACTIVATE_SQL, model["kind"])
            await db.execute(
                INSERT_SQL,
                model["version"],
                model["kind"],
                model["label"],
                json_text(model["features"]),
                json_text(model["weights"]),
                float(model["intercept"]),
                json_text(model["mean"]),
                json_text(model["sd"]),
                model["trained_from"],
                model["trained_until"],
                json_text(model["calibration"]),
                json_text(model["metrics"]),
                bool(activate),
            )
    return len(models)


async def main(args):
    if "DATABASE_URL" not in os.environ:
        print("DATABASE_URL is required", file=sys.stderr)
        raise SystemExit(2)
    db = await asyncpg.connect(
        os.environ["DATABASE_URL"],
        server_settings={"application_name": "fit_opportunity_models"},
    )
    try:
        rows, modes, events = await load(db, args.start, args.end)
        models = await fit_models(rows, modes, events, start=args.start, end=args.end)
        print(format_report(models), flush=True)
        await persist(db, models, apply=args.apply, activate=args.activate)
    finally:
        await db.close()


if __name__ == "__main__":
    try:
        asyncio.run(main(arguments()))
    except (RuntimeError, ValueError) as error:
        print(f"Fit stopped: {error}", file=sys.stderr)
        raise SystemExit(1) from None
    except Exception as error:
        print(f"Fit stopped: {type(error).__name__}", file=sys.stderr)
        raise SystemExit(1) from None
