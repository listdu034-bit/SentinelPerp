"""Read active opportunity models and their live score window.

Stored calibration and metrics are passed through. Missing keys become null.
asyncpg returns jsonb as text when the pool has no codec, so those columns
are decoded here. The live window is ``[floor(now - days), now)`` in UTC.
Mover recall matches a rank of 10 or better at a stored hour in
``[opened_at - 24h, opened_at - 1h]``, without flooring ``opened_at``.
"""

import json
import math
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from pydantic import BaseModel

from backend.opportunities.backtest import BANDS as SCORE_BANDS

BAND_NAMES = tuple(name for name, _low, _high in SCORE_BANDS)
ALLOWED_DAYS = (7, 14, 30)
STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '8s'"

MODELS_SQL = (
    "SELECT version, kind, label, trained_from, trained_until, created_at, "
    "calibration, metrics FROM opportunity_models WHERE active "
    "ORDER BY kind, created_at DESC"
)
ACTIVE_SQL = (
    "SELECT version, kind, label FROM opportunity_models WHERE active "
    "ORDER BY kind, created_at DESC"
)
COVERAGE_SQL = (
    "SELECT p.model_version, count(DISTINCT p.hour)::int AS scored_hours, "
    "max(p.hour) AS last_scored_hour, count(DISTINCT p.hour) "
    "FILTER (WHERE p.outcome_at IS NOT NULL)::int AS labelled_hours, "
    "count(*) FILTER (WHERE p.outcome_at IS NULL)::int AS pending_rows "
    "FROM opportunity_predictions AS p "
    "JOIN opportunity_models AS m "
    "ON m.version = p.model_version AND m.active "
    "WHERE p.hour >= $1 AND p.hour < $2 "
    "GROUP BY p.model_version"
)
BANDS_SQL = (
    "WITH scored AS ("
    "SELECT p.model_version, CASE "
    "WHEN p.rank BETWEEN 1 AND 3 THEN '1-3' "
    "WHEN p.rank BETWEEN 4 AND 10 THEN '4-10' "
    "WHEN p.rank BETWEEN 11 AND 30 THEN '11-30' "
    "WHEN p.rank >= 31 THEN '31+' END AS band, "
    "p.up20::int AS up20, p.down20::int AS down20, "
    "p.up_first::int AS up_first, p.max_up, p.max_down, "
    "(p.up20 OR p.down20)::int AS either20 "
    "FROM opportunity_predictions AS p "
    "JOIN opportunity_models AS m "
    "ON m.version = p.model_version AND m.active "
    "WHERE p.hour >= $1 AND p.hour < $2 "
    "AND p.outcome_at IS NOT NULL AND p.rank IS NOT NULL"
    ") "
    "SELECT model_version, band, count(*)::int AS count, "
    "avg(up20) AS up20, avg(down20) AS down20, avg(up_first) AS up_first, "
    "percentile_cont(0.5) WITHIN GROUP (ORDER BY max_up) AS median_max_up, "
    "percentile_cont(0.5) WITHIN GROUP (ORDER BY max_down) "
    "AS median_max_down, avg(either20) AS either20 "
    "FROM scored WHERE band IS NOT NULL "
    "GROUP BY GROUPING SETS ((model_version, band), (model_version))"
)
_HIT = "CASE m.kind WHEN 'move' THEN (p.up20 OR p.down20) WHEN 'up' THEN p.up_first END"
PRECISION_SQL = (
    "WITH ranked AS ("
    "SELECT p.model_version, p.hour, p.rank, "
    f"({_HIT}) AS hit "
    "FROM opportunity_predictions AS p "
    "JOIN opportunity_models AS m "
    "ON m.version = p.model_version AND m.active "
    "WHERE p.hour >= $1 AND p.hour < $2 "
    "AND p.outcome_at IS NOT NULL AND p.rank IS NOT NULL"
    "), per_hour AS ("
    "SELECT model_version, hour, "
    "avg(hit::int) FILTER (WHERE rank <= 1 AND hit IS NOT NULL) AS rate1, "
    "count(*) FILTER (WHERE rank <= 1 AND hit IS NOT NULL)::int AS n1, "
    "avg(hit::int) FILTER (WHERE rank <= 3 AND hit IS NOT NULL) AS rate3, "
    "count(*) FILTER (WHERE rank <= 3 AND hit IS NOT NULL)::int AS n3, "
    "avg(hit::int) FILTER (WHERE rank <= 10 AND hit IS NOT NULL) AS rate10, "
    "count(*) FILTER (WHERE rank <= 10 AND hit IS NOT NULL)::int AS n10, "
    "count(*) FILTER (WHERE hit)::int AS hits, count(*)::int AS n "
    "FROM ranked GROUP BY model_version, hour"
    ") "
    "SELECT model_version, avg(rate1) AS top1_rate, "
    "coalesce(sum(n1), 0)::int AS top1_count, "
    "count(rate1)::int AS top1_hours, avg(rate3) AS top3_rate, "
    "coalesce(sum(n3), 0)::int AS top3_count, "
    "count(rate3)::int AS top3_hours, avg(rate10) AS top10_rate, "
    "coalesce(sum(n10), 0)::int AS top10_count, "
    "count(rate10)::int AS top10_hours, "
    "sum(hits)::float8 / nullif(sum(n), 0) AS base_rate, "
    "coalesce(sum(n), 0)::int AS base_count "
    "FROM per_hour GROUP BY model_version"
)
DAILY_SQL = (
    "SELECT p.model_version, (p.hour AT TIME ZONE 'UTC')::date AS day, "
    "count(*) FILTER (WHERE p.outcome_at IS NOT NULL)::int AS labelled_rows, "
    f"avg(({_HIT})::int) FILTER (WHERE p.outcome_at IS NOT NULL "
    "AND p.rank <= 10) AS top10_rate, "
    "count(*) FILTER (WHERE p.outcome_at IS NOT NULL AND p.rank <= 10)::int "
    "AS top10_count, "
    f"avg(({_HIT})::int) FILTER (WHERE p.outcome_at IS NOT NULL "
    "AND p.rank IS NOT NULL) AS base_rate, "
    "count(*) FILTER (WHERE p.outcome_at IS NOT NULL "
    "AND p.rank IS NOT NULL)::int AS base_count "
    "FROM opportunity_predictions AS p "
    "JOIN opportunity_models AS m "
    "ON m.version = p.model_version AND m.active "
    "WHERE p.hour >= $1 AND p.hour < $2 "
    "GROUP BY 1, 2 "
    "HAVING count(*) FILTER (WHERE p.outcome_at IS NOT NULL) > 0 "
    "ORDER BY 2"
)
RECALL_SQL = (
    "WITH events AS ("
    "SELECT e.id, e.symbol, e.opened_at, m.version AS model_version "
    "FROM mover_events AS e "
    "JOIN opportunity_models AS m ON m.active "
    "WHERE e.opened_at >= $1 AND e.opened_at < $2"
    "), hits AS ("
    "SELECT e.id, e.model_version, min(p.hour) AS first_hour "
    "FROM events AS e "
    "JOIN opportunity_predictions AS p "
    "ON p.model_version = e.model_version AND p.symbol = e.symbol "
    "AND p.rank IS NOT NULL AND p.rank <= 10 "
    "AND p.hour >= e.opened_at - interval '24 hours' "
    "AND p.hour <= e.opened_at - interval '1 hour' "
    "GROUP BY e.id, e.model_version"
    ") "
    "SELECT e.model_version, count(*)::int AS events, "
    "count(h.first_hour)::int AS hits, percentile_cont(0.5) WITHIN GROUP ("
    "ORDER BY extract(epoch FROM (e.opened_at - h.first_hour)) / 3600.0"
    ") AS median_lead_hours "
    "FROM events AS e "
    "LEFT JOIN hits AS h ON h.id = e.id AND h.model_version = e.model_version "
    "GROUP BY e.model_version"
)


class FoldAuc(BaseModel):
    start: datetime | None = None
    end: datetime | None = None
    auc: float | None = None
    test: int | None = None


class PrecisionSlice(BaseModel):
    rate: float | None = None
    base: float | None = None
    count: int | None = None
    hours: int | None = None


class Precision(BaseModel):
    top1: PrecisionSlice
    top3: PrecisionSlice
    top10: PrecisionSlice


class BandStats(BaseModel):
    band: str | None = None
    count: int | None = None
    up20: float | None = None
    down20: float | None = None
    up_first: float | None = None
    median_max_up: float | None = None
    median_max_down: float | None = None
    either20: float | None = None


class MoverRecall(BaseModel):
    events: int | None = None
    hits: int | None = None
    share: float | None = None
    median_lead_hours: float | None = None


class BacktestView(BaseModel):
    auc: float | None = None
    fold_auc: list[FoldAuc]
    precision: Precision
    bands: list[BandStats]
    base: BandStats
    mover_recall: MoverRecall
    symbols_per_day: float | None = None


class ModelView(BaseModel):
    version: str
    kind: str
    label: str
    trained_from: datetime | None = None
    trained_until: datetime | None = None
    created_at: datetime | None = None
    backtest: BacktestView


class DailyPoint(BaseModel):
    day: str
    labelled_rows: int
    top10_rate: float | None = None
    base_rate: float | None = None
    top10_count: int
    base_count: int


class LiveModel(BaseModel):
    version: str
    kind: str
    label: str
    scored_hours: int
    last_scored_hour: datetime | None = None
    labelled_hours: int
    pending_rows: int
    bands: list[BandStats]
    base: BandStats
    precision: Precision
    daily: list[DailyPoint]
    mover_recall: MoverRecall


class LiveResponse(BaseModel):
    days: int
    start: datetime
    as_of: datetime
    models: list[LiveModel]


def window_start(now, days):
    """UTC hour floor of ``now - days``."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    moment = now.astimezone(timezone.utc) - timedelta(days=days)
    return moment.replace(minute=0, second=0, microsecond=0)


def _get(row, key):
    try:
        return row[key]
    except (KeyError, IndexError, TypeError):
        return None


def _mapping(value):
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return {}
    if isinstance(value, dict):
        return value
    return {}


def _float(value):
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float, Decimal)):
        number = float(value)
        if math.isfinite(number):
            return number
    return None


def _int(value):
    number = _float(value)
    if number is None or not number.is_integer():
        return None
    return int(number)


def _time(value):
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value
    if isinstance(value, str):
        text = value.replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=timezone.utc)
        return parsed
    return None


def _empty_precision():
    blank = PrecisionSlice()
    return Precision(top1=blank, top3=blank.model_copy(), top10=blank.model_copy())


def _precision_from(metrics):
    raw = _mapping(metrics).get("precision")
    raw = raw if isinstance(raw, dict) else {}

    def slice_for(key):
        item = raw.get(key)
        if item is None and key.isdigit():
            item = raw.get(int(key))
        item = item if isinstance(item, dict) else {}
        hours = item.get("hours")
        return PrecisionSlice(
            rate=_float(item.get("rate")),
            base=_float(item.get("base")),
            count=_int(item.get("count")),
            hours=None if "hours" not in item else _int(hours),
        )

    return Precision(
        top1=slice_for("1"),
        top3=slice_for("3"),
        top10=slice_for("10"),
    )


def _fold_auc(metrics):
    folds = _mapping(metrics).get("folds")
    if not isinstance(folds, list):
        return []
    rows = []
    for fold in folds:
        if not isinstance(fold, dict):
            continue
        rows.append(
            FoldAuc(
                start=_time(fold.get("start")),
                end=_time(fold.get("end")),
                auc=_float(fold.get("auc")),
                test=_int(fold.get("test")),
            )
        )
    return rows


def _either(item):
    for key in ("either20", "up_or_down", "move"):
        if key in item:
            return _float(item.get(key))
    return None


def _band_from_item(item, name):
    item = item if isinstance(item, dict) else {}
    return BandStats(
        band=name,
        count=_int(item.get("count")),
        up20=_float(item.get("up20")),
        down20=_float(item.get("down20")),
        up_first=_float(item.get("up_first")),
        median_max_up=_float(item.get("median_max_up")),
        median_max_down=_float(item.get("median_max_down")),
        either20=_either(item),
    )


def _blank_band(name):
    return BandStats(band=name)


def _bands_from_calibration(calibration):
    raw = _mapping(calibration)
    stored = raw.get("bands")
    by_name = {}
    if isinstance(stored, list):
        for item in stored:
            if isinstance(item, dict) and isinstance(item.get("band"), str):
                by_name[item["band"]] = item
    elif isinstance(stored, dict):
        for name, item in stored.items():
            if isinstance(item, dict):
                by_name[name] = item
    bands = [
        _band_from_item(by_name[name], name) if name in by_name else _blank_band(name)
        for name in BAND_NAMES
    ]
    base_raw = raw.get("base")
    base = (
        _band_from_item(base_raw, None)
        if isinstance(base_raw, dict)
        else _blank_band(None)
    )
    return bands, base


def _recall_from(metrics):
    raw = _mapping(metrics).get("mover_recall")
    raw = raw if isinstance(raw, dict) else {}
    return MoverRecall(
        events=_int(raw.get("events")),
        hits=_int(raw.get("hits")),
        share=_float(raw.get("share")),
        median_lead_hours=_float(raw.get("median_lead_hours")),
    )


def _symbols_per_day(metrics):
    raw = _mapping(metrics)
    if "distinct_symbols_per_day" in raw:
        return _float(raw.get("distinct_symbols_per_day"))
    return _float(raw.get("symbols_per_day"))


def present_model(row):
    """One active model. Unknown jsonb keys are ignored and never raise."""
    metrics = _get(row, "metrics")
    bands, base = _bands_from_calibration(_get(row, "calibration"))
    backtest = BacktestView(
        auc=_float(_mapping(metrics).get("auc")),
        fold_auc=_fold_auc(metrics),
        precision=_precision_from(metrics),
        bands=bands,
        base=base,
        mover_recall=_recall_from(metrics),
        symbols_per_day=_symbols_per_day(metrics),
    )
    return ModelView(
        version="" if _get(row, "version") is None else str(_get(row, "version")),
        kind="" if _get(row, "kind") is None else str(_get(row, "kind")),
        label="" if _get(row, "label") is None else str(_get(row, "label")),
        trained_from=_time(_get(row, "trained_from")),
        trained_until=_time(_get(row, "trained_until")),
        created_at=_time(_get(row, "created_at")),
        backtest=backtest,
    )


def _zero_band(name):
    return BandStats(
        band=name,
        count=0,
        up20=None,
        down20=None,
        up_first=None,
        median_max_up=None,
        median_max_down=None,
        either20=None,
    )


def _band_from_sql(row, name):
    return BandStats(
        band=name,
        count=_int(_get(row, "count")),
        up20=_float(_get(row, "up20")),
        down20=_float(_get(row, "down20")),
        up_first=_float(_get(row, "up_first")),
        median_max_up=_float(_get(row, "median_max_up")),
        median_max_down=_float(_get(row, "median_max_down")),
        either20=_float(_get(row, "either20")),
    )


def _bands_from_sql(rows):
    by_name = {}
    base = None
    for row in rows:
        if _get(row, "band") is None:
            base = _band_from_sql(row, None)
        else:
            by_name[row["band"]] = _band_from_sql(row, row["band"])
    bands = [by_name.get(name) or _zero_band(name) for name in BAND_NAMES]
    return bands, base or _zero_band(None)


def _live_slice(row, prefix, base):
    if row is None:
        return PrecisionSlice(count=0, hours=0)
    return PrecisionSlice(
        rate=_float(_get(row, f"{prefix}_rate")),
        base=base,
        count=_int(_get(row, f"{prefix}_count")) or 0,
        hours=_int(_get(row, f"{prefix}_hours")) or 0,
    )


def _live_precision(row):
    base = None if row is None else _float(_get(row, "base_rate"))
    return Precision(
        top1=_live_slice(row, "top1", base),
        top3=_live_slice(row, "top3", base),
        top10=_live_slice(row, "top10", base),
    )


def _day(value):
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()[:10]
    return str(value)[:10]


def _index(rows, key="model_version"):
    return {_get(row, key): row for row in rows}


def _recall_live(row):
    if row is None:
        return MoverRecall(events=0, hits=0, share=None, median_lead_hours=None)
    events = _int(_get(row, "events")) or 0
    hits = _int(_get(row, "hits")) or 0
    share = None if events == 0 else hits / events
    return MoverRecall(
        events=events,
        hits=hits,
        share=share,
        median_lead_hours=_float(_get(row, "median_lead_hours")),
    )


def _daily_for(rows):
    points = []
    for row in rows:
        day = _day(_get(row, "day"))
        if day is None:
            continue
        points.append(
            DailyPoint(
                day=day,
                labelled_rows=_int(_get(row, "labelled_rows")) or 0,
                top10_rate=_float(_get(row, "top10_rate")),
                base_rate=_float(_get(row, "base_rate")),
                top10_count=_int(_get(row, "top10_count")) or 0,
                base_count=_int(_get(row, "base_count")) or 0,
            )
        )
    return points


def _count(row, key):
    if row is None:
        return 0
    return _int(_get(row, key)) or 0


def assemble_live(models, coverage, bands, precision, daily, recall):
    coverage_by = _index(coverage)
    precision_by = _index(precision)
    recall_by = _index(recall)
    bands_by = {}
    for row in bands:
        bands_by.setdefault(_get(row, "model_version"), []).append(row)
    daily_by = {}
    for row in daily:
        daily_by.setdefault(_get(row, "model_version"), []).append(row)
    views = []
    for model in models:
        version = _get(model, "version")
        covered = coverage_by.get(version)
        band_rows, base = _bands_from_sql(bands_by.get(version, ()))
        views.append(
            LiveModel(
                version="" if version is None else str(version),
                kind="" if _get(model, "kind") is None else str(_get(model, "kind")),
                label="" if _get(model, "label") is None else str(_get(model, "label")),
                scored_hours=_count(covered, "scored_hours"),
                last_scored_hour=None
                if covered is None
                else _time(_get(covered, "last_scored_hour")),
                labelled_hours=_count(covered, "labelled_hours"),
                pending_rows=_count(covered, "pending_rows"),
                bands=band_rows,
                base=base,
                precision=_live_precision(precision_by.get(version)),
                daily=_daily_for(daily_by.get(version, ())),
                mover_recall=_recall_live(recall_by.get(version)),
            )
        )
    return views


async def _fetch(db, sql, *args):
    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute(STATEMENT_TIMEOUT_SQL)
        return await db.fetch(sql, *args)


async def read_models(db):
    rows = await _fetch(db, MODELS_SQL)
    return [present_model(row) for row in rows]


async def read_live(db, *, now, days):
    """Aggregates for the half-open UTC window ending at ``now``."""
    if days not in ALLOWED_DAYS:
        raise ValueError(f"days must be one of {ALLOWED_DAYS}")
    start = window_start(now, days)
    async with db.transaction(isolation="repeatable_read", readonly=True):
        await db.execute(STATEMENT_TIMEOUT_SQL)
        models = await db.fetch(ACTIVE_SQL)
        coverage = await db.fetch(COVERAGE_SQL, start, now)
        bands = await db.fetch(BANDS_SQL, start, now)
        precision = await db.fetch(PRECISION_SQL, start, now)
        daily = await db.fetch(DAILY_SQL, start, now)
        recall = await db.fetch(RECALL_SQL, start, now)
    return LiveResponse(
        days=days,
        start=start,
        as_of=now,
        models=assemble_live(models, coverage, bands, precision, daily, recall),
    )
