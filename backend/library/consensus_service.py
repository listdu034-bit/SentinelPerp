"""Store consensus runs and backtest the current conditions.

One run is active at a time. Pandas stays off the event loop. A backtest
failure after a successful extraction still keeps the conditions.
"""

import asyncio
import json
import logging
from bisect import bisect_left
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from time import monotonic
from uuid import UUID, uuid4

import numpy as np
import pandas as pd

from backend.analysis.provider_errors import classify_provider
from backend.analysis.snapshot import canonical
from backend.features.hourly import floor_hour
from backend.library.consensus import (
    BACKTEST_START,
    CONSENSUS_FEATURES,
    MIN_SIDE,
    PROMPT_VERSION,
    SPLIT_VERSIONS,
    SUPPORT_HOURS,
    agrees,
    build_prompt,
    collect_conditions,
    labelled_mask,
    marker_hour,
    ranges_for,
    score_all,
    support_case_ids,
)
from backend.library.consensus_extraction import prepare_evidence, public_agreement
from backend.library.consensus_filter import (
    generate_filter,
    holdout_diagnostics,
    refine_candidates,
)
from backend.opportunities.backtest import assemble
from backend.opportunities.features import HISTORY, HOURLY_COLUMNS
from backend.opportunities.labels import OUTCOME_LAG
from backend.opportunities.live import HOURLY_SQL
from backend.storage.collection_modes import QUERY as MODES_QUERY

log = logging.getLogger(__name__)
CONSENSUS_LOCK = 420217
DAILY_NEW_CASES = 5
BUSY_MESSAGE = "已有提取在进行"
UNCONFIGURED_MESSAGE = "AI 服务未配置"
INTERRUPTED_MESSAGE = "提取已中断，请重试。"
STATEMENT_TIMEOUT_SQL = "SET LOCAL statement_timeout = '60s'"
LOCK_SQL = "SELECT pg_advisory_xact_lock($1)"
COUNT_SQL = "SELECT count(*) FROM library_cases"
CASES_SQL = """
SELECT id, symbol, bottom_at, top_at, end_bottom_at, created_at
FROM library_cases
ORDER BY created_at, id
"""
ACTIVE_SQL = """
SELECT id FROM consensus_runs
WHERE status IN ('pending', 'running')
LIMIT 1
"""
DAILY_EXISTS_SQL = """
SELECT EXISTS (
    SELECT 1 FROM consensus_runs
    WHERE trigger = 'daily'
      AND created_at >= date_trunc('day', $1::timestamptz AT TIME ZONE 'UTC')
          AT TIME ZONE 'UTC'
)
"""
SINCE_COMPLETED_SQL = """
SELECT count(*) FROM library_cases
WHERE created_at > coalesce(
    (SELECT max(created_at) FROM consensus_runs WHERE status = 'completed'),
    '-infinity'::timestamptz
)
"""
INSERT_SQL = """
INSERT INTO consensus_runs (
    id, status, provider, model, prompt_version, trigger,
    case_ids, skipped_cases, input
) VALUES (
    $1, 'pending', $2, $3, $4, $5, $6::uuid[], $7::jsonb, $8::jsonb
)
RETURNING id, created_at, status, trigger, prompt_version, model,
    case_ids, skipped_cases, input
"""
HOLDOUT_USES_SQL = """
WITH windows AS (
    SELECT (r.input->>'cutoff')::timestamptz AS start_at,
           CASE WHEN r.prompt_version = 'consensus-v6' THEN
               CASE WHEN history.end_at IS NOT NULL THEN
                   least(history.end_at, r.created_at - interval '49 hours')
               END
           ELSE (r.input->>'holdout_end')::timestamptz END AS end_at
    FROM consensus_runs r
    LEFT JOIN LATERAL (
        SELECT max((c.stats->'base'->>'to')::timestamptz) AS end_at
        FROM consensus_conditions c
        WHERE c.run_id = r.id AND r.prompt_version = 'consensus-v6'
    ) history ON true
    WHERE r.status = 'completed'
      AND r.prompt_version IN ('consensus-v6', 'consensus-v7')
)
SELECT count(*) FROM windows
WHERE start_at < $2::timestamptz AND end_at > $1::timestamptz AND end_at > start_at
"""
MARK_RUNNING_SQL = """
UPDATE consensus_runs
SET status = 'running', updated_at = now()
WHERE id = $1 AND status = 'pending'
"""
SAVE_INPUT_SQL = """
UPDATE consensus_runs
SET case_ids = $2::uuid[], skipped_cases = $3::jsonb, input = $4::jsonb,
    updated_at = now()
WHERE id = $1 AND status = 'running'
"""
COMPLETE_SQL = """
UPDATE consensus_runs
SET status = 'completed', is_current = true, result = $2::jsonb,
    duration_ms = $3, error = NULL, error_kind = NULL, updated_at = now(),
    input = coalesce(input, '{}'::jsonb) || $4::jsonb
WHERE id = $1
"""
CLEAR_CURRENT_SQL = """
UPDATE consensus_runs SET is_current = false WHERE is_current
"""
FAIL_SQL = """
UPDATE consensus_runs
SET status = 'failed', error = $2, error_kind = $3, duration_ms = $4,
    result = coalesce($5::jsonb, result), updated_at = now()
WHERE id = $1 AND status IN ('pending', 'running')
"""
RECOVER_SQL = """
UPDATE consensus_runs
SET status = 'failed', error_kind = 'interrupted', error = $1,
    updated_at = now()
WHERE status IN ('pending', 'running')
"""
INSERT_CONDITION_SQL = """
INSERT INTO consensus_conditions (
    id, run_id, ordinal, name, side, clauses, rationale,
    support_count, support_total, support_case_ids,
    stats, verdict, unstable, enabled, stats_at
) VALUES (
    $1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10::uuid[],
    $11::jsonb, $12, $13, $14, $15
)
"""
UPDATE_STATS_SQL = """
UPDATE consensus_conditions
SET stats = $2::jsonb,
    verdict = CASE WHEN $7 THEN verdict ELSE $3 END,
    unstable = CASE WHEN $7 THEN unstable ELSE $4 END,
    stats_at = $5,
    enabled = CASE WHEN enabled_by_user OR $7
                   THEN enabled ELSE $6 END
WHERE id = $1
"""
UPDATE_ENABLED_SQL = """
UPDATE consensus_conditions
SET enabled = $2, enabled_by_user = true
WHERE id = $1
RETURNING id, name, side, clauses, rationale, support_count, support_total,
    support_case_ids, stats, verdict, unstable, enabled
"""
CURRENT_SQL = """
SELECT id, created_at, status, trigger, prompt_version, model,
       case_ids, skipped_cases, input
FROM consensus_runs
WHERE is_current
ORDER BY created_at DESC
LIMIT 1
"""
RUNNING_SQL = """
SELECT id FROM consensus_runs
WHERE status IN ('pending', 'running')
LIMIT 1
"""
FAILED_SQL = """
SELECT error, error_kind, created_at
FROM consensus_runs
WHERE status = 'failed'
ORDER BY created_at DESC
LIMIT 1
"""
CONDITIONS_SQL = """
SELECT id, name, side, clauses, rationale, support_count, support_total,
       support_case_ids, stats, verdict, unstable, enabled
FROM consensus_conditions
WHERE run_id = $1
ORDER BY ordinal
"""
SYMBOLS_SQL = """
SELECT id, symbol FROM library_cases WHERE id = ANY($1::uuid[])
"""
SINCE_SQL = """
SELECT count(*) FROM library_cases
WHERE created_at > coalesce($1::timestamptz, '-infinity'::timestamptz)
"""


class ConsensusBusy(Exception):
    message = BUSY_MESSAGE


class ConsensusUnconfigured(Exception):
    message = UNCONFIGURED_MESSAGE


class ConsensusTooFew(Exception):
    def __init__(self, long_n, short_n, *, counted):
        self.long_n = int(long_n)
        self.short_n = int(short_n)
        self.counted = counted
        super().__init__(self.message)

    @property
    def message(self):
        if not self.counted:
            return (
                f"特征库只有 {self.long_n} 个案例，"
                f"至少需要 {MIN_SIDE} 个有数据的案例才能提取。"
            )
        return (
            f"起涨前只有 {self.long_n} 个案例有数据，至少需要 {MIN_SIDE} 个；"
            f"见顶回落只有 {self.short_n} 个案例有数据，至少需要 {MIN_SIDE} 个"
        )


@dataclass
class Prepared:
    case_ids: list
    skipped: dict
    snapshots: dict
    ranges: dict
    prompt: str
    allowed: set
    frame: object
    training: dict | None = None
    metadata: dict | None = None


# 53 cases, 224k hourly rows, fresh process, cgroup memory.peak / current:
# baseline — / 126 MB; fetch 286 / 286; columnar 320 / 313;
# assemble 840 / 346; trim 840 / 303. The +520 MB is inside one assemble of
# 34 + 7 days and grows with the backtest. Seven scored days per chunk.
_FRAME_COLUMNS = (
    *CONSENSUS_FEATURES,
    "close",
    "high",
    "low",
    "eligible",
    "up20",
    "down20",
)
_RAW_NUMBERS = tuple(name for name in HOURLY_COLUMNS if name not in {"hour", "symbol"})
SCORE_CHUNK = timedelta(days=7)


def load_bounds(hours, now):
    """One window covering snapshot history and the backtest."""
    snapshot_start = min(hours) - timedelta(hours=SUPPORT_HOURS) - HISTORY
    snapshot_end = max(hours) + timedelta(hours=1)
    backtest_end = floor_hour(now) + timedelta(hours=1)
    return (
        min(snapshot_start, BACKTEST_START - HISTORY),
        max(snapshot_end, backtest_end),
    )


def _positional(row):
    try:
        row[0]
    except (KeyError, IndexError, TypeError):
        return False
    return True


def _columns_from_records(rows):
    """Columnar values. Numeric inputs become float arrays, not per-row dicts."""
    if not rows:
        return {}
    names = list(rows[0].keys())
    count = len(rows)
    positional = _positional(rows[0])
    columns = [[None] * count for _name in names]
    for row_index, row in enumerate(rows):
        for col_index, name in enumerate(names):
            value = row[col_index] if positional else row[name]
            columns[col_index][row_index] = value
    numbers = set(_RAW_NUMBERS)
    data = {}
    for name, values in zip(names, columns, strict=True):
        if name in numbers:
            numeric = pd.to_numeric(values, errors="coerce")
            data[name] = np.asarray(numeric, dtype="float64")
            values.clear()
        else:
            data[name] = values
    return data


def _trim_frame(frame):
    """Keep the columns snapshots, support, and the backtest read."""
    data = {}
    for name in _FRAME_COLUMNS:
        if name in frame.columns:
            data[name] = frame[name].to_numpy(copy=True)
        elif name == "eligible":
            data[name] = np.zeros(len(frame), dtype=bool)
        else:
            data[name] = np.full(len(frame), np.nan, dtype=float)
    return pd.DataFrame(data, index=frame.index)


def _slice_columns(columns, start, end):
    """Rows with hour in ``[start, end)``. The fetch is ordered by hour, symbol."""
    hours = columns["hour"]
    lo = bisect_left(hours, start)
    hi = bisect_left(hours, end)
    return {name: values[lo:hi] for name, values in columns.items()}


def _assemble_chunked(columns, modes):
    """Trimmed frame for every stored hour, one scored week at a time.

    A chunk ``[a, b)`` is assembled from ``[a - HISTORY, b + 25 h)`` and
    clipped, so lookback, per-hour ranks, and the 24 h labels match one
    assemble of the whole window. The wide chunk is dropped before the next.
    """
    hours = columns.get("hour") if columns else None
    if not hours:
        wide = assemble(columns or {}, modes)
        trimmed = _trim_frame(wide)
        del wide
        return trimmed
    start = hours[0]
    end = hours[-1] + timedelta(hours=1)
    parts = []
    cursor = start
    while cursor < end:
        nxt = min(cursor + SCORE_CHUNK, end)
        if bisect_left(hours, cursor) == bisect_left(hours, nxt):
            cursor = nxt
            continue
        piece = _slice_columns(columns, cursor - HISTORY, nxt + OUTCOME_LAG)
        wide = assemble(piece, modes, start=cursor, end=nxt)
        del piece
        trimmed = _trim_frame(wide)
        del wide
        if len(trimmed):
            parts.append(trimmed)
        cursor = nxt
    if not parts:
        return _trim_frame(assemble({}, modes))
    if len(parts) == 1:
        return parts[0]
    frame = pd.concat(parts)
    del parts
    return frame


def _assemble_owned(payload):
    """Columnar values, then a chunked frame. Records are not kept."""
    rows, modes = payload
    payload.clear()
    columns = _columns_from_records(rows)
    del rows
    frame = _assemble_chunked(columns, modes)
    del columns, modes
    return frame


def _score_prepared(frame, conditions, cutoff=None):
    started = monotonic()
    scored = score_all(
        frame,
        conditions,
        cutoff=cutoff,
        diagnostics=holdout_diagnostics if cutoff else None,
    )
    return _log_score(conditions, scored, frame, started)


def _log_score(conditions, scored, frame, started):
    hours = scored[0]["stats"]["base"]["hours"] if scored else 0
    if not hours and not frame.empty:
        hours = int(labelled_mask(frame).sum())
    log.info(
        "consensus_backtest conditions=%s hours=%s duration=%.3f",
        len(conditions),
        hours,
        monotonic() - started,
    )
    return scored


def side_report(side, missing, with_data):
    label = "启动" if side == "long" else "见顶回落"
    reason = None
    if with_data < MIN_SIDE:
        reason = f"{label}只有 {with_data} 个案例有数据，至少需要 {MIN_SIDE} 个"
    return {"missing": missing, "with_data": with_data, "skipped": reason}


def public_run(row):
    run = {
        "id": row["id"],
        "created_at": row["created_at"],
        "status": row["status"],
        "trigger": row["trigger"],
        "case_count": len(row.get("case_ids") or []),
        "prompt_version": row.get("prompt_version"),
        "model": row.get("model"),
        "skipped": _json(row.get("skipped_cases")) or {},
    }
    if run["prompt_version"] in SPLIT_VERSIONS:
        payload = _json(row.get("input")) or {}
        for key in ("agreement", "cutoff", "train_case_counts", "holdout_case_counts"):
            if key in payload:
                run[key] = payload[key]
    return run


async def daily_due(conn, now):
    """True when five new cases exist and this UTC day has no daily row."""
    if await conn.fetchval(DAILY_EXISTS_SQL, now):
        return False
    count = await conn.fetchval(SINCE_COMPLETED_SQL)
    return int(count or 0) >= DAILY_NEW_CASES


async def recover_interrupted(conn):
    await conn.execute(RECOVER_SQL, INTERRUPTED_MESSAGE)


class ConsensusService:
    def __init__(
        self, pool, settings, semaphore, generator=None, filter_generator=None
    ):
        self.pool = pool
        self.settings = settings
        self.semaphore = semaphore
        self.generator = generator or collect_generate
        self.filter_generator = filter_generator or generate_filter
        self.task = None
        self._refreshing = False

    def configured(self):
        return self.settings.ai_config() is not None

    def _task_busy(self):
        return self.task is not None and not self.task.done()

    async def start_manual(self):
        return await self.start("manual")

    async def maybe_daily(self, now=None):
        try:
            return await self.start("daily", now=now)
        except Exception:
            log.exception("consensus_daily failed")
            return None

    async def start(self, trigger, now=None):
        now = now or datetime.now(timezone.utc)
        config = self.settings.ai_config()
        if config is None:
            return _gate(trigger, ConsensusUnconfigured(), "unconfigured")
        if self._task_busy():
            return _gate(trigger, ConsensusBusy(), "busy")
        run = await self._begin(config, trigger, now)
        if run is None:
            return None
        self._launch(run, config)
        return public_run(run)

    async def prepare(self, conn):
        cases = [dict(row) for row in await conn.fetch(CASES_SQL)]
        if len(cases) < MIN_SIDE:
            raise ConsensusTooFew(len(cases), len(cases), counted=False)
        hours = [
            hour
            for case in cases
            for hour in (
                marker_hour(case["bottom_at"]),
                floor_hour(case["top_at"]),
                floor_hour(case["end_bottom_at"]),
            )
        ]
        load_start, load_end = load_bounds(hours, datetime.now(timezone.utc))
        rows, modes = await self._load(conn, load_start, load_end)
        payload = [rows, modes]
        del rows, modes

        def work():
            frame = _assemble_owned(payload)
            snapshots, training, stages, contrast, cutoff = prepare_evidence(
                frame, cases
            )
            skipped = {
                side: side_report(side, len(cases) - len(rows), len(training[side]))
                for side, rows in snapshots.items()
            }
            allowed = {side for side, rows in training.items() if len(rows) >= MIN_SIDE}
            if not allowed:
                raise ConsensusTooFew(
                    len(training["long"]), len(training["short"]), counted=True
                )
            return Prepared(
                case_ids=[row["id"] for row in cases],
                skipped=skipped,
                snapshots=snapshots,
                ranges={side: ranges_for(rows) for side, rows in training.items()},
                prompt=build_prompt(training, allowed, stages, contrast),
                allowed=allowed,
                frame=frame,
                training=training,
                metadata={
                    "agreement": public_agreement(stages),
                    "cutoff": cutoff.isoformat(),
                    "train_case_counts": {
                        side: len(rows) for side, rows in training.items()
                    },
                    "holdout_case_counts": {
                        side: sum(row["hour"] > cutoff for row in rows)
                        for side, rows in snapshots.items()
                    },
                },
            )

        return await asyncio.to_thread(work)

    async def _begin(self, config, trigger, now):
        async with self._connect() as conn:
            async with conn.transaction():
                await conn.execute(LOCK_SQL, CONSENSUS_LOCK)
                if await conn.fetchrow(ACTIVE_SQL):
                    return _gate(trigger, ConsensusBusy(), "busy")
                if trigger == "daily" and not await daily_due(conn, now):
                    log.info("consensus_daily skipped=not_due")
                    return None
                if (
                    trigger == "daily"
                    and int(await conn.fetchval(COUNT_SQL) or 0) < MIN_SIDE
                ):
                    return None
                row = await conn.fetchrow(
                    INSERT_SQL,
                    uuid4(),
                    config.provider,
                    config.model,
                    PROMPT_VERSION,
                    trigger,
                    [],
                    canonical({}),
                    canonical({}),
                )
                return dict(row)

    def _launch(self, run, config):
        task = asyncio.create_task(self._execute(run["id"], config))
        self.task = task
        task.add_done_callback(_consume)

    async def _execute(self, run_id, config):
        started = monotonic()
        calls = {"candidate": 0, "filter": 0}

        async def counted_candidate(*args):
            calls["candidate"] += 1
            return await self.generator(*args)

        async def counted_filter(*args):
            calls["filter"] += 1
            return await self.filter_generator(*args)

        try:
            async with self._connect() as conn:
                await conn.execute(MARK_RUNNING_SQL, run_id)
                total = int(await conn.fetchval(COUNT_SQL) or 0)
                if total < MIN_SIDE:
                    raise ConsensusTooFew(total, total, counted=False)
                prepared = await self.prepare(conn)
                await self._save_input(conn, run_id, prepared)

            def training_support(condition):
                rows = prepared.training[condition["side"]]
                return len(
                    support_case_ids(prepared.frame, rows, condition["clauses"])
                ), len(rows)

            async with self.semaphore:
                conditions = await collect_conditions(
                    counted_candidate,
                    config,
                    prepared.prompt,
                    prepared.ranges,
                    prepared.allowed,
                    self.settings.ai_timeout_seconds,
                    support=training_support if prepared.training is not None else None,
                    per_side=2,
                )
                cutoff = (prepared.metadata or {}).get("cutoff")
                if cutoff is not None and prepared.training is not None:
                    conditions = await refine_candidates(
                        prepared.frame,
                        conditions,
                        prepared.training,
                        cutoff,
                        counted_filter,
                        config,
                        self.settings.ai_timeout_seconds,
                    )
            stored = await asyncio.to_thread(_with_support, prepared, conditions)
            scored = None
            try:
                scored = await asyncio.to_thread(
                    _score_prepared,
                    prepared.frame,
                    stored,
                    (prepared.metadata or {}).get("cutoff"),
                )
            except Exception:
                log.exception("consensus_backtest failed")
            async with self._connect() as conn:
                await self._complete(
                    conn,
                    run_id,
                    stored,
                    scored,
                    _elapsed(started),
                    conditions,
                    calls=calls,
                )
        except asyncio.CancelledError:
            await self._fail(run_id, "interrupted", INTERRUPTED_MESSAGE, started)
            raise
        except Exception as exc:
            kind, text = _failure(exc)
            await self._fail(run_id, kind, text, started, _failed_result(exc, text))
        finally:
            log.info(
                "consensus_model_calls run=%s candidate=%s filter=%s",
                run_id,
                calls["candidate"],
                calls["filter"],
            )

    async def _save_input(self, conn, run_id, prepared):
        payload = {
            "allowed": sorted(prepared.allowed),
            "skipped": prepared.skipped,
            **(prepared.metadata or {}),
        }
        await conn.execute(
            SAVE_INPUT_SQL,
            run_id,
            prepared.case_ids,
            canonical(prepared.skipped),
            canonical(payload),
        )

    async def _complete(
        self, conn, run_id, stored, scored, duration_ms, raw, *, calls=None
    ):
        scored = scored or [None] * len(stored)
        now = datetime.now(timezone.utc)
        async with conn.transaction():
            await conn.execute(LOCK_SQL, CONSENSUS_LOCK)
            for row, score in zip(stored, scored, strict=True):
                data = {
                    key: row[key]
                    for key in ("train_support", "filter", "baseline_model")
                    if key in row
                }
                verdict = stats_at = None
                unstable = enabled = False
                if score is not None:
                    data.update(score["stats"])
                    verdict = score["verdict"]
                    unstable = score["unstable"]
                    enabled = score["enabled"]
                    stats_at = now
                await conn.execute(
                    INSERT_CONDITION_SQL,
                    uuid4(),
                    run_id,
                    row["ordinal"],
                    row["name"],
                    row["side"],
                    canonical(row["clauses"]),
                    row["rationale"],
                    row["support_count"],
                    row["support_total"],
                    [_uuid(item) for item in row["support_case_ids"]],
                    canonical(data) if data else None,
                    verdict,
                    unstable,
                    enabled,
                    stats_at,
                )
            await conn.execute(CLEAR_CURRENT_SQL)
            end = next(
                (
                    item["stats"]["base"]["to"]
                    for item in scored
                    if item and item["stats"].get("base")
                ),
                None,
            )
            metadata = {"holdout_end": end} if end else {}
            result = {
                "conditions": [
                    {
                        key: value
                        for key, value in item.items()
                        if key != "baseline_model"
                    }
                    for item in raw
                ]
            }
            if calls is not None:
                result["model_calls"] = calls
            await conn.execute(
                COMPLETE_SQL,
                run_id,
                canonical(result),
                duration_ms,
                canonical(metadata),
            )

    async def _fail(self, run_id, kind, text, started, result=None):
        try:
            async with self._connect() as conn:
                await conn.execute(
                    FAIL_SQL, run_id, text, kind, _elapsed(started), result
                )
        except Exception:
            log.exception("consensus_fail_write")

    async def refresh_backtest(self):
        if self._task_busy() or self._refreshing:
            log.info("consensus_backtest skipped=busy")
            return None
        self._refreshing = True
        try:
            async with self._connect() as conn:
                if await conn.fetchrow(ACTIVE_SQL):
                    log.info("consensus_backtest skipped=busy")
                    return None
                current = await conn.fetchrow(CURRENT_SQL)
                if current is None:
                    return None
                conditions = [
                    _decoded_condition(row)
                    for row in await conn.fetch(CONDITIONS_SQL, current["id"])
                ]
            if not conditions:
                return None
            legacy = current["prompt_version"] != PROMPT_VERSION
            cutoff = (
                (_json(current.get("input")) or {}).get("cutoff")
                if current["prompt_version"] in SPLIT_VERSIONS
                else None
            )
            scored = await self._score(
                conditions,
                legacy=current["prompt_version"]
                not in SPLIT_VERSIONS | {"consensus-v5"},
                cutoff=cutoff,
            )
            now = datetime.now(timezone.utc)
            async with self._connect() as conn:
                async with conn.transaction():
                    for row, score in zip(conditions, scored, strict=True):
                        stats = score["stats"]
                        for key in ("train_support", "filter", "baseline_model"):
                            if key in (row["stats"] or {}):
                                stats[key] = row["stats"][key]
                        await conn.execute(
                            UPDATE_STATS_SQL,
                            row["id"],
                            canonical(stats),
                            score["verdict"],
                            score["unstable"],
                            now,
                            score["enabled"],
                            legacy,
                        )
            return len(conditions)
        except Exception:
            log.exception("consensus_backtest failed")
            return None
        finally:
            self._refreshing = False

    async def _score(self, conditions, *, legacy=False, cutoff=None):
        async with self._connect() as conn:
            end = floor_hour(datetime.now(timezone.utc)) + timedelta(hours=1)
            rows, modes = await self._load(conn, BACKTEST_START - HISTORY, end)
        payload = [rows, modes]
        del rows, modes

        def work():
            started = monotonic()
            frame = _assemble_owned(payload)
            scored = score_all(
                frame,
                conditions,
                legacy=legacy,
                cutoff=cutoff,
                diagnostics=holdout_diagnostics
                if any("filter" in row for row in conditions)
                else None,
            )
            return _log_score(conditions, scored, frame, started)

        return await asyncio.to_thread(work)

    async def view(self, conn):
        current = await conn.fetchrow(CURRENT_SQL)
        running = await conn.fetchrow(RUNNING_SQL)
        failed = await conn.fetchrow(FAILED_SQL)
        current = None if current is None else dict(current)
        conditions = []
        base = None
        if current is not None:
            rows = await conn.fetch(CONDITIONS_SQL, current["id"])
            decoded = [_decoded_condition(row) for row in rows]
            symbols = await _symbols(conn, _support_ids(decoded))
            for item in decoded:
                stats = item["stats"]
                if isinstance(stats, dict) and stats.get("base") and base is None:
                    base = stats["base"]
                conditions.append(_public_condition(item, symbols))
        since = None if current is None else current["created_at"]
        new_cases = int(await conn.fetchval(SINCE_SQL, since) or 0)
        failure = _failure_view(failed, current)
        run = None if current is None else public_run(current)
        if run and run["prompt_version"] == PROMPT_VERSION and run.get("cutoff"):
            end = (_json(current.get("input")) or {}).get("holdout_end")
            cutoff = datetime.fromisoformat(run["cutoff"])
            stop = datetime.fromisoformat(end) if end else cutoff
            run["holdout_uses"] = (
                int(await conn.fetchval(HOLDOUT_USES_SQL, cutoff, stop) or 0)
                if stop > cutoff
                else 0
            )
        return {
            "run": run,
            "running": running is not None,
            "base": base,
            "conditions": conditions,
            "new_cases_since_run": new_cases,
            "failure": failure,
        }

    async def set_enabled(self, conn, condition_id, enabled):
        row = await conn.fetchrow(UPDATE_ENABLED_SQL, condition_id, enabled)
        if row is None:
            return None
        item = _decoded_condition(row)
        symbols = await _symbols(conn, item["support_case_ids"])
        return _public_condition(item, symbols)

    async def recover(self):
        async with self._connect() as conn:
            await recover_interrupted(conn)

    async def close(self):
        task = self.task
        if task is not None and not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    async def _load(self, conn, start, end):
        async with conn.transaction():
            await conn.execute(STATEMENT_TIMEOUT_SQL)
            rows = await conn.fetch(HOURLY_SQL, start, end)
        modes = await conn.fetch(MODES_QUERY)
        return rows, modes

    @asynccontextmanager
    async def _connect(self):
        acquire = getattr(self.pool, "acquire", None)
        if acquire is None:
            yield self.pool
            return
        async with self.pool.acquire() as conn:
            yield conn


def collect_generate(config, brief, timeout):
    from backend.library.consensus import generate

    return generate(config, brief, timeout)


def _gate(trigger, exc, reason):
    if trigger == "daily":
        log.info("consensus_daily skipped=%s", reason)
        return None
    raise exc


def _consume(task):
    if not task.cancelled():
        task.exception()


def _with_support(prepared, conditions):
    stored = []
    for ordinal, condition in enumerate(conditions):
        snaps = prepared.snapshots[condition["side"]]
        extra = (condition.get("filter") or {}).get("clauses", [])
        bare = condition["clauses"][: -len(extra)] if extra else condition["clauses"]
        ids = support_case_ids(prepared.frame, snaps, bare)
        if extra:
            condition = {
                **condition,
                "filter": {
                    **condition["filter"],
                    "support": {
                        "count": len(
                            support_case_ids(
                                prepared.frame, snaps, condition["clauses"]
                            )
                        ),
                        "total": len(snaps),
                    },
                },
            }
        training = {}
        if prepared.training is not None:
            rows = prepared.training[condition["side"]]
            training["train_support"] = {
                "count": len(support_case_ids(prepared.frame, rows, bare)),
                "total": len(rows),
            }
        stored.append(
            {
                **training,
                **condition,
                "ordinal": ordinal,
                "support_count": len(ids),
                "support_total": len(snaps),
                "support_case_ids": ids,
            }
        )
    return stored


def _decoded_condition(row):
    item = dict(row)
    item["clauses"] = _json(item.get("clauses")) or []
    item["stats"] = _json(item.get("stats"))
    item["support_case_ids"] = list(item.get("support_case_ids") or [])
    for key in ("filter", "baseline_model"):
        if key in (item["stats"] or {}):
            item[key] = item["stats"][key]
    return item


def _public_condition(item, symbols):
    cases = []
    for case_id in item["support_case_ids"]:
        symbol = symbols.get(case_id)
        if symbol is None:
            symbol = symbols.get(str(case_id))
        if symbol is None:
            continue
        cases.append({"id": case_id, "symbol": symbol})
        if len(cases) == 5:
            break
    stats = item["stats"]
    train_support = stats.get("train_support") if isinstance(stats, dict) else None
    if isinstance(stats, dict):
        stats = {
            key: value
            for key, value in stats.items()
            if key not in {"base", "train_support", "filter", "baseline_model"}
        }
        stats = stats or None
    return {
        "id": item["id"],
        "name": item["name"],
        "side": item["side"],
        "clauses": item["clauses"],
        **({"filter": item["filter"]} if "filter" in item else {}),
        "rationale": item["rationale"],
        "support": {
            "count": item["support_count"],
            "total": item["support_total"],
            "cases": cases,
            **({"train": train_support} if train_support is not None else {}),
        },
        "stats": stats,
        "verdict": item["verdict"],
        "agrees": agrees(item["verdict"], item["side"]),
        "unstable": item["unstable"],
        "enabled": item["enabled"],
    }


def _support_ids(conditions):
    ids = []
    for item in conditions:
        ids.extend(item["support_case_ids"])
    return ids


async def _symbols(conn, ids):
    if not ids:
        return {}
    found = await conn.fetch(SYMBOLS_SQL, [_uuid(item) for item in ids])
    symbols = {}
    for row in found:
        symbols[row["id"]] = row["symbol"]
        symbols[str(row["id"])] = row["symbol"]
    return symbols


def _failure_view(failed, current):
    if failed is None:
        return None
    failed = dict(failed)
    current_at = None if current is None else current["created_at"]
    if current_at is not None and failed["created_at"] <= current_at:
        return None
    return {"error": failed["error"], "error_kind": failed["error_kind"]}


def _failed_result(exc, text):
    """Keep the last raw model output of a schema failure for diagnosis."""
    raw = getattr(exc, "raw", None)
    if raw is None:
        return None
    return canonical({"raw": raw, "error": text})


def _failure(exc):
    if isinstance(exc, ConsensusTooFew):
        return "schema", exc.message
    from backend.library.consensus import ConsensusReject

    if isinstance(exc, ConsensusReject):
        return "schema", str(exc)
    if isinstance(exc, TimeoutError):
        return "timeout", "模型超时，请重试。"
    found = classify_provider(exc)
    if found is not None:
        return found.kind, found.text
    return "provider_error", "提取失败，请重试。"


def _json(value):
    if isinstance(value, str):
        return json.loads(value)
    return value


def _uuid(value):
    if isinstance(value, UUID):
        return value
    return UUID(str(value))


def _elapsed(started):
    return int((monotonic() - started) * 1000)
