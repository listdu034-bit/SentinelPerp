"""Read the hourly opportunity ranking, one symbol, and the 24h lookback.

Hours are UTC. ``T`` is the scored hour. A sparkline or rank history has 24
slots, index 0 at T−23h and index 23 at T. ``r24`` is close(T) / close(T−24h)
− 1. ``range24`` is max high / min low − 1 over the 24 buckets (T−24h, T].
Either is null when a bucket it needs is missing. The list mover is the
latest event in [T+1h−7d, T+1h). Detail events are those in [T−7d, T+24h].
Lookback events opened in [now−7d, now) at or after the model's first scored
hour. ``best_rank`` is the best rank in [opened_at−24h, opened_at−1h].
"""

import json
from datetime import datetime, timedelta, timezone

from pydantic import BaseModel

from backend.opportunities.report import (
    STATEMENT_TIMEOUT_SQL,
    BandStats,
    _bands_from_calibration,
    _float,
    _get,
    _int,
    _mapping,
    _precision_from,
    _time,
)

OTHER = {"up": "move", "move": "up"}
HIST_HOURS = 24
PAST_TTL = 3600
LIVE_TTL = 60

ACTIVE_SQL = (
    "-- Active opportunity model for one kind\n"
    "SELECT version, kind, trained_from, trained_until, calibration, metrics "
    "FROM opportunity_models WHERE active AND kind = $1 "
    "ORDER BY created_at DESC LIMIT 1"
)
LATEST_SQL = (
    "-- Latest scored hour\n"
    "SELECT max(hour) AS hour FROM opportunity_predictions WHERE model_version = $1"
)
NAV_SQL = (
    "-- Previous and next scored hour\n"
    "SELECT "
    "(SELECT max(hour) FROM opportunity_predictions "
    "WHERE model_version = $1 AND hour < $2) AS prev_hour, "
    "(SELECT min(hour) FROM opportunity_predictions "
    "WHERE model_version = $1 AND hour > $2) AS next_hour"
)
COUNTS_SQL = (
    "-- Ranked row count\n"
    "SELECT count(*) FILTER (WHERE rank IS NOT NULL)::int AS ranked "
    "FROM opportunity_predictions WHERE model_version = $1 AND hour = $2"
)
MOVING_SQL = (
    "-- Already-moving symbols\n"
    "SELECT symbol FROM opportunity_predictions "
    "WHERE model_version = $1 AND hour = $2 AND already_moving "
    "ORDER BY symbol"
)
ROWS_SQL = (
    "-- Ranked hour rows\n"
    "WITH hours AS ("
    "SELECT generate_series("
    "$2::timestamptz - interval '23 hours', $2::timestamptz, interval '1 hour'"
    ") AS hour"
    "), syms AS ("
    "SELECT symbol, rank, score, contributions FROM opportunity_predictions "
    "WHERE model_version = $1 AND hour = $2 AND rank IS NOT NULL "
    "AND ($4::int IS NULL OR rank <= $4)"
    "), r24 AS ("
    "SELECT s.symbol, CASE WHEN cur.close IS NOT NULL AND prev.close > 0 "
    "THEN cur.close / prev.close - 1 END AS r24 "
    "FROM syms AS s "
    "LEFT JOIN feature_hourly AS cur "
    "ON cur.symbol = s.symbol AND cur.hour = $2::timestamptz "
    "LEFT JOIN feature_hourly AS prev "
    "ON prev.symbol = s.symbol AND prev.hour = $2::timestamptz - interval '24 hours'"
    "), rng AS ("
    "SELECT f.symbol, CASE "
    "WHEN count(*) FILTER ("
    "WHERE f.high IS NOT NULL AND f.low IS NOT NULL) = 24 AND min(f.low) > 0 "
    "THEN max(f.high) / min(f.low) - 1 END AS range24 "
    "FROM feature_hourly AS f "
    "JOIN syms AS s ON s.symbol = f.symbol "
    "WHERE f.hour > $2::timestamptz - interval '24 hours' "
    "AND f.hour <= $2::timestamptz "
    "GROUP BY f.symbol"
    "), closes AS ("
    "SELECT s.symbol, array_agg(f.close ORDER BY h.hour) AS closes "
    "FROM syms AS s CROSS JOIN hours AS h "
    "LEFT JOIN feature_hourly AS f ON f.symbol = s.symbol AND f.hour = h.hour "
    "GROUP BY s.symbol"
    "), hist AS ("
    "SELECT s.symbol, array_agg(p.rank ORDER BY h.hour) AS rank_hist "
    "FROM syms AS s CROSS JOIN hours AS h "
    "LEFT JOIN opportunity_predictions AS p "
    "ON p.symbol = s.symbol AND p.hour = h.hour AND p.model_version = $1 "
    "GROUP BY s.symbol"
    "), movers AS ("
    "SELECT DISTINCT ON (e.symbol) "
    "e.symbol, e.id, e.opened_at, e.status "
    "FROM mover_events AS e "
    "JOIN syms AS s ON s.symbol = e.symbol "
    "WHERE e.opened_at >= $2::timestamptz + interval '1 hour' - interval '7 days' "
    "AND e.opened_at < $2::timestamptz + interval '1 hour' "
    "ORDER BY e.symbol, e.opened_at DESC, e.id DESC"
    ") "
    "SELECT s.rank, s.symbol, s.score, s.contributions, o.rank AS other_rank, "
    "r24.r24, rng.range24, closes.closes, hist.rank_hist, "
    "movers.id AS mover_id, movers.opened_at AS mover_opened_at, "
    "movers.status AS mover_status "
    "FROM syms AS s "
    "LEFT JOIN opportunity_predictions AS o "
    "ON o.hour = $2::timestamptz AND o.symbol = s.symbol AND o.model_version = $3 "
    "LEFT JOIN r24 ON r24.symbol = s.symbol "
    "LEFT JOIN rng ON rng.symbol = s.symbol "
    "LEFT JOIN closes ON closes.symbol = s.symbol "
    "LEFT JOIN hist ON hist.symbol = s.symbol "
    "LEFT JOIN movers ON movers.symbol = s.symbol "
    "ORDER BY s.rank"
)
SYMBOL_SQL = (
    "-- One symbol at one hour\n"
    "SELECT p.rank, p.score, p.contributions, o.rank AS other_rank, "
    "p.max_up, p.max_down, p.up20, p.down20, p.up_first, "
    "p.outcome_at AS filled_at, hist.up_hist, hist.move_hist "
    "FROM opportunity_predictions AS p "
    "LEFT JOIN opportunity_predictions AS o "
    "ON o.hour = p.hour AND o.symbol = p.symbol AND o.model_version = $3 "
    "LEFT JOIN LATERAL ("
    "SELECT array_agg(up.rank ORDER BY h.hour) AS up_hist, "
    "array_agg(mv.rank ORDER BY h.hour) AS move_hist "
    "FROM generate_series("
    "$2::timestamptz - interval '23 hours', $2::timestamptz, interval '1 hour'"
    ") AS h(hour) "
    "LEFT JOIN opportunity_predictions AS up "
    "ON up.hour = h.hour AND up.symbol = $4 AND up.model_version = $5 "
    "LEFT JOIN opportunity_predictions AS mv "
    "ON mv.hour = h.hour AND mv.symbol = $4 AND mv.model_version = $6"
    ") AS hist ON TRUE "
    "WHERE p.model_version = $1 AND p.hour = $2 AND p.symbol = $4"
)
BARS_SQL = (
    "-- Symbol bars around the score hour\n"
    "SELECT hour, close, high, low FROM feature_hourly "
    "WHERE symbol = $1 AND hour >= $2::timestamptz - interval '47 hours' "
    "AND hour <= $2::timestamptz + $3::integer * interval '1 hour' "
    "ORDER BY hour"
)
SYMBOL_MOVERS_SQL = (
    "-- Symbol mover events around the score hour\n"
    "SELECT id, opened_at, status FROM mover_events "
    "WHERE symbol = $1 AND opened_at >= $2::timestamptz - interval '7 days' "
    "AND opened_at <= $2::timestamptz + interval '24 hours' "
    "ORDER BY opened_at, id"
)
LOOKBACK_ROWS_SQL = (
    "-- Lookback top 10\n"
    "SELECT p.rank, p.symbol, "
    "CASE WHEN p.outcome_at IS NULL THEN NULL ELSE p.max_up END AS max_up, "
    "CASE WHEN p.outcome_at IS NULL THEN NULL ELSE p.max_down END AS max_down, "
    "CASE WHEN p.outcome_at IS NULL THEN NULL ELSE p.up20 END AS up20, "
    "CASE WHEN p.outcome_at IS NULL THEN NULL ELSE p.down20 END AS down20, "
    "CASE WHEN p.outcome_at IS NULL THEN NULL ELSE p.up_first END AS up_first, "
    "CASE WHEN p.outcome_at IS NULL THEN NULL "
    "WHEN $3 = 'up' THEN p.up_first ELSE (p.up20 OR p.down20) END AS hit, "
    "(p.outcome_at IS NULL) AS pending, "
    "CASE WHEN cur.close > 0 AND nxt.close IS NOT NULL "
    "THEN nxt.close / cur.close - 1 END AS change_24h "
    "FROM opportunity_predictions AS p "
    "LEFT JOIN feature_hourly AS cur "
    "ON cur.symbol = p.symbol AND cur.hour = p.hour "
    "LEFT JOIN feature_hourly AS nxt "
    "ON nxt.symbol = p.symbol AND nxt.hour = p.hour + interval '24 hours' "
    "WHERE p.model_version = $1 AND p.hour = $2 AND p.rank IS NOT NULL "
    "AND p.rank <= 10 "
    "ORDER BY p.rank"
)
LOOKBACK_MOVERS_SQL = (
    "-- Lookback mover lead\n"
    "WITH first_hour AS ("
    "SELECT min(hour) AS hour FROM opportunity_predictions WHERE model_version = $1"
    "), events AS ("
    "SELECT e.id, e.symbol, e.opened_at, e.status "
    "FROM mover_events AS e "
    "JOIN first_hour AS f ON e.opened_at >= f.hour "
    "WHERE e.opened_at >= $2::timestamptz - interval '7 days' "
    "AND e.opened_at < $2::timestamptz"
    "), best AS ("
    "SELECT e.id, min(p.rank) FILTER (WHERE p.rank IS NOT NULL) AS best_rank, "
    "min(p.hour) FILTER (WHERE p.rank IS NOT NULL AND p.rank <= 10) AS first_top "
    "FROM events AS e "
    "LEFT JOIN opportunity_predictions AS p "
    "ON p.model_version = $1 AND p.symbol = e.symbol "
    "AND p.hour >= e.opened_at - interval '24 hours' "
    "AND p.hour <= e.opened_at - interval '1 hour' "
    "GROUP BY e.id"
    ") "
    "SELECT e.id, e.symbol, e.opened_at, e.status, b.best_rank, "
    "CASE WHEN b.first_top IS NULL THEN NULL ELSE "
    "extract(epoch FROM (e.opened_at - b.first_top)) / 3600.0 END AS lead_hours "
    "FROM events AS e "
    "JOIN best AS b ON b.id = e.id "
    "ORDER BY b.best_rank NULLS LAST, e.opened_at, e.symbol"
)


class ContributionView(BaseModel):
    feature: str
    rank: float | None = None
    weight_times_value: float | None = None
    value: float | None = None


class ModelRef(BaseModel):
    version: str
    kind: str
    trained_from: datetime | None = None
    trained_until: datetime | None = None
    fold_start: datetime | None = None
    fold_end: datetime | None = None


class MoverRef(BaseModel):
    id: int
    opened_at: datetime
    status: str


class RankingRow(BaseModel):
    rank: int
    symbol: str
    score: float | None = None
    other_rank: int | None = None
    r24: float | None = None
    range24: float | None = None
    closes: list[float | None]
    rank_hist: list[int | None]
    contributions: list[ContributionView] | None = None
    mover: MoverRef | None = None


class RankingResponse(BaseModel):
    hour: datetime | None = None
    prev_hour: datetime | None = None
    next_hour: datetime | None = None
    model: ModelRef | None = None
    next_score_at: datetime
    ranked: int
    already_moving: list[str]
    bands: list[BandStats]
    base: BandStats | None = None
    rows: list[RankingRow]


class OutcomeView(BaseModel):
    max_up: float | None = None
    max_down: float | None = None
    up20: bool | None = None
    down20: bool | None = None
    up_first: bool | None = None
    filled_at: datetime | None = None


class BarView(BaseModel):
    hour: datetime
    close: float | None = None
    high: float | None = None
    low: float | None = None


class RankSeries(BaseModel):
    up: list[int | None]
    move: list[int | None]


class SymbolResponse(BaseModel):
    symbol: str
    hour: datetime
    rank: int | None = None
    other_rank: int | None = None
    score: float | None = None
    contributions: list[ContributionView] | None = None
    band: BandStats | None = None
    base: BandStats | None = None
    rank_hist: RankSeries
    movers: list[MoverRef]
    bars: list[BarView]
    outcome: OutcomeView | None = None


class LookbackRow(BaseModel):
    rank: int
    symbol: str
    max_up: float | None = None
    max_down: float | None = None
    up20: bool | None = None
    down20: bool | None = None
    up_first: bool | None = None
    change_24h: float | None = None
    hit: bool | None = None
    pending: bool


class LookbackMover(BaseModel):
    id: int
    symbol: str
    opened_at: datetime
    status: str
    best_rank: int | None = None
    lead_hours: float | None = None


class LookbackCounts(BaseModel):
    total: int
    best_le_10: int
    best_11_30: int
    worse_or_never: int


class LookbackResponse(BaseModel):
    hour: datetime | None = None
    prev_hour: datetime | None = None
    next_hour: datetime | None = None
    rows: list[LookbackRow]
    movers: list[LookbackMover]
    counts: LookbackCounts


def next_score_at(now):
    """The next :13:30 of an hour (UTC) strictly after ``now``."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    moment = now.astimezone(timezone.utc)
    slot = moment.replace(minute=13, second=30, microsecond=0)
    if slot <= moment:
        slot += timedelta(hours=1)
    return slot


def cache_ttl(hour, latest):
    """A past scored hour can sit for an hour. The latest hour stays at 60s."""
    if hour is not None and latest is not None and hour < latest:
        return PAST_TTL
    return LIVE_TTL


def present_contributions(value):
    """Decode jsonb text. A term stored without ``value`` gets null."""
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        value = value.decode()
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return None
    if not isinstance(value, list):
        return None
    notes = []
    for item in value:
        if not isinstance(item, dict):
            continue
        feature = item.get("feature")
        notes.append(
            ContributionView(
                feature="" if feature is None else str(feature),
                rank=_float(item.get("rank")),
                weight_times_value=_float(item.get("weight_times_value")),
                value=None if "value" not in item else _float(item.get("value")),
            )
        )
    return notes


def _bool(value):
    if isinstance(value, bool):
        return value
    return None


def _series(value, cast, width=HIST_HOURS):
    items = [] if value is None else list(value)
    if len(items) < width:
        items = [*items, *([None] * (width - len(items)))]
    return [None if item is None else cast(item) for item in items[:width]]


def _fold_span(metrics):
    folds = _mapping(metrics).get("folds")
    starts, ends = [], []
    if isinstance(folds, list):
        for fold in folds:
            if not isinstance(fold, dict):
                continue
            start = _time(fold.get("start"))
            end = _time(fold.get("end"))
            if start is not None:
                starts.append(start)
            if end is not None:
                ends.append(end)
    if not starts or not ends:
        return None, None
    return min(starts), max(ends)


def _model_ref(row):
    if row is None:
        return None, [], None
    bands, base = _bands_from_calibration(_get(row, "calibration"))
    fold_start, fold_end = _fold_span(_get(row, "metrics"))
    ref = ModelRef(
        version=str(_get(row, "version")),
        kind=str(_get(row, "kind")),
        trained_from=_time(_get(row, "trained_from")),
        trained_until=_time(_get(row, "trained_until")),
        fold_start=fold_start,
        fold_end=fold_end,
    )
    return ref, bands, base


def _band_for_rank(rank, bands):
    if rank is None:
        return None
    if rank <= 3:
        name = "1-3"
    elif rank <= 10:
        name = "4-10"
    elif rank <= 30:
        name = "11-30"
    else:
        name = "31+"
    for band in bands:
        if band.band == name:
            return band
    return None


def _mover(row):
    opened = _time(_get(row, "mover_opened_at"))
    mover_id = _int(_get(row, "mover_id"))
    status = _get(row, "mover_status")
    if opened is None or mover_id is None or status is None:
        return None
    return MoverRef(id=mover_id, opened_at=opened, status=str(status))


def _ranking_row(row):
    rank = _int(_get(row, "rank"))
    return RankingRow(
        rank=0 if rank is None else rank,
        symbol=str(_get(row, "symbol")),
        score=_float(_get(row, "score")),
        other_rank=_int(_get(row, "other_rank")),
        r24=_float(_get(row, "r24")),
        range24=_float(_get(row, "range24")),
        closes=_series(_get(row, "closes"), _float),
        rank_hist=_series(_get(row, "rank_hist"), _int),
        contributions=present_contributions(_get(row, "contributions")),
        mover=_mover(row),
    )


def _empty_ranking(now, *, hour, model, bands, base):
    return RankingResponse(
        hour=hour,
        prev_hour=None,
        next_hour=None,
        model=model,
        next_score_at=next_score_at(now),
        ranked=0,
        already_moving=[],
        bands=bands,
        base=base,
        rows=[],
    )


def _counts(movers):
    top = 0
    mid = 0
    for mover in movers:
        rank = mover.best_rank
        if rank is not None and rank <= 10:
            top += 1
        elif rank is not None and rank <= 30:
            mid += 1
    total = len(movers)
    return LookbackCounts(
        total=total,
        best_le_10=top,
        best_11_30=mid,
        worse_or_never=total - top - mid,
    )


class _Read:
    def __init__(self, db):
        self.db = db

    async def __aenter__(self):
        self._txn = self.db.transaction(isolation="repeatable_read", readonly=True)
        await self._txn.__aenter__()
        await self.db.execute(STATEMENT_TIMEOUT_SQL)
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return await self._txn.__aexit__(exc_type, exc, tb)

    async def one(self, sql, *args):
        return await self.db.fetchrow(sql, *args)

    async def many(self, sql, *args):
        return await self.db.fetch(sql, *args)


async def _active(read, kind):
    return await read.one(ACTIVE_SQL, kind)


async def _latest(read, version):
    row = await read.one(LATEST_SQL, version)
    if row is None:
        return None
    return _time(_get(row, "hour"))


async def _nav(read, version, hour):
    row = await read.one(NAV_SQL, version, hour)
    if row is None:
        return None, None
    return _time(_get(row, "prev_hour")), _time(_get(row, "next_hour"))


async def read_ranking(db, *, kind, hour, limit, now):
    """Ranking for the active model. The second value is its latest hour."""
    async with _Read(db) as read:
        model_row = await _active(read, kind)
        other_row = await _active(read, OTHER[kind])
        model, bands, base = _model_ref(model_row)
        if model is None:
            return _empty_ranking(now, hour=hour, model=None, bands=[], base=None), None
        latest = await _latest(read, model.version)
        chosen = latest if hour is None else hour
        if chosen is None:
            return (
                _empty_ranking(now, hour=None, model=model, bands=bands, base=base),
                None,
            )
        prev_hour, next_hour = await _nav(read, model.version, chosen)
        counted = await read.one(COUNTS_SQL, model.version, chosen)
        moving = await read.many(MOVING_SQL, model.version, chosen)
        other_version = None if other_row is None else _get(other_row, "version")
        rows = await read.many(ROWS_SQL, model.version, chosen, other_version, limit)
    ranked = 0 if counted is None else _int(_get(counted, "ranked")) or 0
    payload = RankingResponse(
        hour=chosen,
        prev_hour=prev_hour,
        next_hour=next_hour,
        model=model,
        next_score_at=next_score_at(now),
        ranked=ranked,
        already_moving=[str(_get(row, "symbol")) for row in moving],
        bands=bands,
        base=base,
        rows=[_ranking_row(row) for row in rows],
    )
    return payload, latest


async def read_symbol(db, *, kind, symbol, hour, future_hours=24):
    """None when that symbol has no prediction for the active model at hour."""
    async with _Read(db) as read:
        model_row = await _active(read, kind)
        other_row = await _active(read, OTHER[kind])
        up_row = model_row if kind == "up" else other_row
        move_row = model_row if kind == "move" else other_row
        model, bands, base = _model_ref(model_row)
        if model is None:
            return None
        chosen = hour
        if chosen is None:
            chosen = await _latest(read, model.version)
        if chosen is None:
            return None
        other_version = None if other_row is None else _get(other_row, "version")
        up_version = None if up_row is None else _get(up_row, "version")
        move_version = None if move_row is None else _get(move_row, "version")
        row = await read.one(
            SYMBOL_SQL,
            model.version,
            chosen,
            other_version,
            symbol,
            up_version,
            move_version,
        )
        if row is None:
            return None
        bars = await read.many(BARS_SQL, symbol, chosen, future_hours)
        movers = await read.many(SYMBOL_MOVERS_SQL, symbol, chosen)
    rank = _int(_get(row, "rank"))
    filled = _time(_get(row, "filled_at"))
    outcome = None
    if filled is not None:
        outcome = OutcomeView(
            max_up=_float(_get(row, "max_up")),
            max_down=_float(_get(row, "max_down")),
            up20=_bool(_get(row, "up20")),
            down20=_bool(_get(row, "down20")),
            up_first=_bool(_get(row, "up_first")),
            filled_at=filled,
        )
    return SymbolResponse(
        symbol=symbol,
        hour=chosen,
        rank=rank,
        other_rank=_int(_get(row, "other_rank")),
        score=_float(_get(row, "score")),
        contributions=present_contributions(_get(row, "contributions")),
        band=_band_for_rank(rank, bands),
        base=base,
        rank_hist=RankSeries(
            up=_series(_get(row, "up_hist"), _int),
            move=_series(_get(row, "move_hist"), _int),
        ),
        movers=[
            MoverRef(
                id=_int(_get(item, "id")) or 0,
                opened_at=_time(_get(item, "opened_at")),
                status=str(_get(item, "status")),
            )
            for item in movers
            if _time(_get(item, "opened_at")) is not None
        ],
        bars=[
            BarView(
                hour=_time(_get(item, "hour")),
                close=_float(_get(item, "close")),
                high=_float(_get(item, "high")),
                low=_float(_get(item, "low")),
            )
            for item in bars
            if _time(_get(item, "hour")) is not None
        ],
        outcome=outcome,
    )


def _lookback_row(row):
    return LookbackRow(
        rank=_int(_get(row, "rank")) or 0,
        symbol=str(_get(row, "symbol")),
        max_up=_float(_get(row, "max_up")),
        max_down=_float(_get(row, "max_down")),
        up20=_bool(_get(row, "up20")),
        down20=_bool(_get(row, "down20")),
        up_first=_bool(_get(row, "up_first")),
        change_24h=_float(_get(row, "change_24h")),
        hit=_bool(_get(row, "hit")),
        pending=bool(_get(row, "pending")),
    )


def _lookback_mover(row):
    return LookbackMover(
        id=_int(_get(row, "id")) or 0,
        symbol=str(_get(row, "symbol")),
        opened_at=_time(_get(row, "opened_at")),
        status=str(_get(row, "status")),
        best_rank=_int(_get(row, "best_rank")),
        lead_hours=_float(_get(row, "lead_hours")),
    )


async def read_lookback(db, *, kind, hour, now):
    """Top 10 of one hour, and mover ranks over the seven days before ``now``."""
    async with _Read(db) as read:
        model_row = await _active(read, kind)
        model, _bands, _base = _model_ref(model_row)
        if model is None:
            return LookbackResponse(
                hour=hour,
                prev_hour=None,
                next_hour=None,
                rows=[],
                movers=[],
                counts=_counts([]),
            )
        latest = await _latest(read, model.version)
        chosen = hour
        if chosen is None and latest is not None:
            chosen = latest - timedelta(hours=24)
        if chosen is None:
            return LookbackResponse(
                hour=None,
                prev_hour=None,
                next_hour=None,
                rows=[],
                movers=[],
                counts=_counts([]),
            )
        prev_hour, next_hour = await _nav(read, model.version, chosen)
        rows = await read.many(LOOKBACK_ROWS_SQL, model.version, chosen, kind)
        movers = await read.many(LOOKBACK_MOVERS_SQL, model.version, now)
    listed = [
        _lookback_mover(row)
        for row in movers
        if _time(_get(row, "opened_at")) is not None
    ]
    return LookbackResponse(
        hour=chosen,
        prev_hour=prev_hour,
        next_hour=next_hour,
        rows=[_lookback_row(row) for row in rows],
        movers=listed,
        counts=_counts(listed),
    )


LATEST_RANKS_SQL = """
SELECT symbol, rank, score FROM opportunity_predictions
WHERE model_version = $1 AND hour = $2 AND rank IS NOT NULL
ORDER BY rank
"""


async def read_latest_up(db):
    """Latest scores and backtest precision without the ranking page's histories."""
    async with _Read(db) as read:
        model = await _active(read, "up")
        if model is None:
            return None, [], _precision_from(None).top10
        version = model["version"]
        hour = await _latest(read, version)
        rows = await read.many(LATEST_RANKS_SQL, version, hour) if hour else []
    return hour, rows, _precision_from(model["metrics"]).top10
