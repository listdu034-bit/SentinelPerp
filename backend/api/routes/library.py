"""Permanent, verbatim snapshots of user-marked market cycles."""

import json
import logging
import math
from collections import Counter
from datetime import timedelta
from typing import Annotated
from uuid import UUID, uuid4

from asyncpg import QueryCanceledError
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from backend.api.dependencies import get_db
from backend.config.settings import Settings, get_settings
from backend.library.analysis import ensure_digest, select_analysis, tags_match
from backend.library.digest import digest_key

log = logging.getLogger(__name__)

router = APIRouter(prefix="/library")
DB = Annotated[object, Depends(get_db)]
MINUTE = timedelta(minutes=1)
MARKERS = ("bottom_at", "top_at", "end_bottom_at")
HEALTHY = {
    "VALID",
    "ZERO",
    "OBSERVED",
    "NONE_OBSERVED",
    "NOT_COLLECTED",
    "INCOMPLETE_DAY",
}
Title = Annotated[str, Field(min_length=1, max_length=80)]
Tag = Annotated[str, Field(min_length=1, max_length=20)]
Tags = Annotated[list[Tag], Field(max_length=10)]
Notes = Annotated[str, Field(max_length=2000)]


class CaseEdit(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: Title | None = None
    tags: Tags | None = None
    notes: Notes | None = None
    bottom_at: AwareDatetime | None = None
    top_at: AwareDatetime | None = None
    end_bottom_at: AwareDatetime | None = None


class CaseCreate(CaseEdit):
    symbol: Annotated[str, Field(pattern=r"^[A-Z0-9]+-USDT-SWAP$", max_length=80)]
    window_start: AwareDatetime
    window_end: AwareDatetime
    title: Title
    tags: Tags = Field(default_factory=list)
    bottom_at: AwareDatetime
    top_at: AwareDatetime
    end_bottom_at: AwareDatetime
    mover_event_id: int | None = None


def invalid(message):
    raise HTTPException(422, message)


def aligned(time):
    return time.second == time.microsecond == 0


def validate_window(start, end):
    if not aligned(start) or not aligned(end):
        invalid("开始和结束时间必须对齐到整分钟。")
    if not 60 <= (end - start) / MINUTE <= 14 * 1440:
        invalid("案例窗口必须在 60 分钟至 14 天之间。")


async def bounds(db, symbol):
    oldest = await db.fetchval(
        "SELECT time FROM market_features_1m WHERE symbol=$1 ORDER BY time LIMIT 1",
        symbol,
    )
    if oldest is None:
        raise HTTPException(404, "未知合约，或该合约没有保留的分钟数据。")
    latest = await db.fetchval(
        "SELECT time FROM market_features_1m WHERE symbol=$1 AND is_final IS TRUE "
        "ORDER BY time DESC LIMIT 1",
        symbol,
    )
    if latest is None:
        invalid("该合约没有最终分钟。")
    return oldest, latest


def validate_bounds(start, end, oldest, latest):
    if start < oldest:
        invalid("开始时间早于最早保留分钟。")
    if end > latest + MINUTE:
        invalid("结束时间超出最新最终分钟。")


async def feature_columns(db, table):
    return await db.fetch(
        "SELECT attname, quote_ident(attname) AS ident FROM pg_attribute "
        "WHERE attrelid=$1::text::regclass AND attnum>0 AND NOT attisdropped "
        "ORDER BY attnum",
        table,
    )


def status_columns(columns, key="attname"):
    return [col[key] for col in columns if col["attname"].endswith("_status")]


def series_columns(columns):
    return ", ".join(
        ["time", "price_close", "is_final", *status_columns(columns, "ident")]
    )


def healthy_status(column, status):
    return (column == "cvd_status" and status is None) or status in HEALTHY


def quality(rows, expected, statuses):
    counts = {
        key: dict(Counter("NULL" if row[key] is None else row[key] for row in rows))
        for key in statuses
    }
    missing = expected - len(rows)
    affected = sum(
        any(not healthy_status(key, row[key]) for key in statuses) for row in rows
    )
    return {
        "minutes_expected": expected,
        "minutes_present": len(rows),
        "non_final": sum(row["is_final"] is not True for row in rows),
        "status_counts": counts,
        "gap_minutes": missing + affected,
    }


def real_close(value):
    return value is not None and math.isfinite(value)


def suggested_markers(rows):
    closes = sorted(
        (
            (row["time"], row["price_close"])
            for row in rows
            if real_close(row["price_close"])
        ),
    )
    markers = dict.fromkeys(MARKERS)
    if closes:
        index = max(range(len(closes)), key=lambda i: closes[i][1])
        markers["top_at"] = closes[index][0]
        for key, side in (
            ("bottom_at", closes[:index]),
            ("end_bottom_at", closes[index + 1 :]),
        ):
            if side:
                markers[key] = min(side, key=lambda point: point[1])[0]
    return markers, [key for key in MARKERS if markers[key] is None]


def close_series(rows, start, end, statuses=()):
    by_time = {row["time"]: row for row in rows}
    result = []
    for index in range((end - start) // MINUTE):
        time = start + index * MINUTE
        row = by_time.get(time)
        close = row["price_close"] if row is not None else None
        point = {"time": time, "close": close if real_close(close) else None}
        if statuses:
            point["present"] = row is not None
            point["statuses"] = {
                key: row[key] if row is not None else None for key in statuses
            }
        result.append(point)
    return result


def reject_non_final(report):
    if report["non_final"]:
        invalid(f"窗口内有 {report['non_final']} 个分钟尚未最终确定。")


def validate_markers(case):
    start, end = case["window_start"], case["window_end"]
    bottom, top, end_bottom = (case[key] for key in MARKERS)
    if any(time is None or not aligned(time) for time in (bottom, top, end_bottom)):
        invalid("三个标记必须对齐到整分钟。")
    if not start <= bottom < top < end_bottom < end:
        invalid("三个标记必须按起涨底部、顶部、回落底部的顺序落在窗口内。")


def price_ratio(end, start):
    ratio = end / start - 1 if start else None
    return ratio if real_close(ratio) else None


def summarize(rows, case, statuses):
    validate_markers(case)
    start, end = case["window_start"], case["window_end"]
    bottom, top, end_bottom = (case[key] for key in MARKERS)
    closes = {row["time"]: row["price_close"] for row in rows}
    prices = [closes.get(time) for time in (bottom, top, end_bottom)]
    if not all(map(real_close, prices)):
        invalid("三个标记都必须落在有真实收盘价的分钟。")
    low, high, last = prices
    return {
        **quality(rows, (end - start) // MINUTE, statuses),
        "bottom_close": low,
        "top_close": high,
        "end_bottom_close": last,
        "rise_pct": price_ratio(high, low),
        "fall_pct": price_ratio(last, high),
        "rise_minutes": (top - bottom) // MINUTE,
        "fall_minutes": (end_bottom - top) // MINUTE,
    }


def output(row):
    result = dict(row)
    result["summary"] = json.loads(result["summary"])
    return result


CASES_SQL = """
SELECT * FROM library_cases
ORDER BY created_at DESC, id DESC
"""
DIGESTS_SQL = """
SELECT case_id,fingerprint,tags_version,digest->'tags' AS tags
FROM library_case_digests
WHERE (case_id,digest_key) IN (
    SELECT * FROM unnest($1::uuid[],$2::text[])
)
"""
LIST_ANALYSES_SQL = """
SELECT DISTINCT ON (case_id)
    case_id,status,fingerprint,result,created_at,id
FROM library_case_analyses
ORDER BY case_id,created_at DESC,id DESC
"""
ANALYSIS_SQL = """
SELECT * FROM library_case_analyses
WHERE case_id=$1
ORDER BY created_at DESC, id DESC
"""


def _json_object(value):
    if isinstance(value, str):
        return json.loads(value)
    return value


def rule_labels(tags):
    """Labels from ``digest->'tags'``, a JSON string, or a full digest object."""
    parsed = _json_object(tags)
    if isinstance(parsed, dict):
        parsed = parsed.get("tags")
    labels = []
    for tag in parsed or []:
        if isinstance(tag, str):
            labels.append(tag)
        elif isinstance(tag, dict) and tag.get("tag"):
            labels.append(tag["tag"])
    return labels


def choose_analysis(rows):
    if not rows:
        return None
    return max(rows, key=lambda row: (row["created_at"], str(row["id"])))


def _by_case(rows):
    grouped = {}
    for row in rows:
        grouped.setdefault(row["case_id"], []).append(row)
    return grouped


def _with_judgement(case, digest_row, analysis_row):
    data = dict(case)
    data["digest_fingerprint"] = (
        None if digest_row is None else digest_row["fingerprint"]
    )
    data["digest_tags_version"] = (
        None if digest_row is None else digest_row["tags_version"]
    )
    data["digest_tags"] = None if digest_row is None else digest_row["tags"]
    data["analysis_row_status"] = (
        None if analysis_row is None else analysis_row["status"]
    )
    data["analysis_fingerprint"] = (
        None if analysis_row is None else analysis_row["fingerprint"]
    )
    data["analysis_result"] = None if analysis_row is None else analysis_row["result"]
    return data


def list_item(row):
    """Case row plus AI status. User tags stay in ``tags``; rules are separate.

    ``stale`` is only a stored digest whose fingerprint or tag version no longer
    matches the newest analysis. A missing digest is not stale.
    """
    data = output(row)
    tags = data.pop("digest_tags", None)
    fingerprint = data.pop("digest_fingerprint", None)
    version = data.pop("digest_tags_version", None)
    status = data.pop("analysis_row_status", None)
    analysis_fingerprint = data.pop("analysis_fingerprint", None)
    result = data.pop("analysis_result", None)
    failed = data.pop("digest_failed", False)
    parsed = _json_object(result) if result is not None else None
    driver = parsed.get("driver") if isinstance(parsed, dict) else None
    if failed or fingerprint is None:
        # No digest to compare. A failed recompute stays unknown even with no
        # analysis; a plain miss with no analysis is still "none".
        if failed or status is not None:
            data["analysis_status"] = "unknown"
            data["driver"] = driver
        else:
            data["analysis_status"] = "none"
            data["driver"] = None
        data["rule_tags"] = []
        return data
    current = tags_match(version) and analysis_fingerprint == fingerprint
    if status is None:
        data["analysis_status"] = "none"
        data["driver"] = None
    elif current:
        data["analysis_status"] = status
        data["driver"] = driver
    else:
        data["analysis_status"] = "stale"
        data["driver"] = driver
    data["rule_tags"] = rule_labels(tags)
    return data


def case_analyses(request):
    if request is None:
        return None
    runtime = getattr(request.app.state, "m2", None)
    if runtime is None:
        return None
    return getattr(runtime, "case_analyses", None)


async def remember_case(request, case_id, *, enqueue):
    """Store one digest after a marker save. Notes do not recompute it."""
    service = case_analyses(request)
    if service is None or not enqueue:
        return
    try:
        digest = await service.persist(case_id)
        if service.configured():
            await service.request(case_id, digest=digest)
    except Exception as exc:
        log.warning(
            "case_analysis_save_hook_failed case_id=%s error_type=%s",
            case_id,
            type(exc).__name__,
        )


async def load_digest(db, case_id):
    try:
        async with db.transaction(isolation="repeatable_read"):
            await db.execute("SET LOCAL statement_timeout = '8s'")
            case = await read_case(db, case_id)
            digest = await ensure_digest(db, case)
    except QueryCanceledError:
        raise HTTPException(503, "读取案例摘要超时，请重试。") from None
    return case, digest


async def load_analysis(db, case_id):
    try:
        async with db.transaction(isolation="repeatable_read"):
            await db.execute("SET LOCAL statement_timeout = '8s'")
            case = await read_case(db, case_id)
            digest = await ensure_digest(db, case)
            analyses = await db.fetch(ANALYSIS_SQL, case_id)
    except QueryCanceledError:
        raise HTTPException(503, "读取案例摘要超时，请重试。") from None
    return case, digest, analyses


async def read_case(db, case_id, *, lock=False):
    row = await db.fetchrow(
        "SELECT * FROM library_cases WHERE id=$1" + (" FOR UPDATE" if lock else ""),
        case_id,
    )
    if row is None:
        raise HTTPException(404, "案例不存在。")
    return output(row)


@router.get("/bounds")
async def library_bounds(symbol: str, db: DB):
    try:
        async with db.transaction(isolation="repeatable_read", readonly=True):
            await db.execute("SET LOCAL statement_timeout = '8s'")
            oldest, latest = await bounds(db, symbol)
    except QueryCanceledError:
        raise HTTPException(503, "读取分钟范围超时，请重试。") from None
    return {"oldest_start": oldest, "latest_final": latest}


@router.get("/preview")
async def preview(symbol: str, start: AwareDatetime, end: AwareDatetime, db: DB):
    validate_window(start, end)
    try:
        async with db.transaction(isolation="repeatable_read", readonly=True):
            await db.execute("SET LOCAL statement_timeout = '8s'")
            oldest, latest = await bounds(db, symbol)
            validate_bounds(start, end, oldest, latest)
            columns = await feature_columns(db, "market_features_1m")
            rows = await db.fetch(
                f"SELECT {series_columns(columns)} FROM market_features_1m "
                "WHERE symbol=$1 AND time >= $2 AND time < $3 ORDER BY time",
                symbol,
                start,
                end,
            )
    except QueryCanceledError:
        raise HTTPException(503, "读取案例预览超时，请重试。") from None
    report = quality(rows, (end - start) // MINUTE, status_columns(columns))
    reject_non_final(report)
    markers, missing = suggested_markers(rows)
    return {
        **report,
        "oldest_start": oldest,
        "latest_final": latest,
        "series": close_series(rows, start, end),
        "suggested_markers": markers,
        "missing_markers": missing,
    }


@router.post("/cases", status_code=201)
async def create_case(
    body: CaseCreate,
    db: DB,
    settings: Annotated[Settings, Depends(get_settings)],
    request: Request = None,
):
    start, end = body.window_start, body.window_end
    validate_window(start, end)
    validate_markers(body.model_dump())
    case_id = uuid4()
    context = list(
        dict.fromkeys(
            symbol
            for entry in settings.library_context_symbols.split(",")
            if (symbol := entry.strip().upper()) and symbol != body.symbol
        )
    )
    try:
        async with db.transaction(isolation="repeatable_read"):
            await db.execute("SET LOCAL statement_timeout = '8s'")
            validate_bounds(start, end, *await bounds(db, body.symbol))
            await db.execute(
                "INSERT INTO library_cases "
                "(id,symbol,window_start,window_end,bottom_at,top_at,end_bottom_at,"
                "title,tags,notes) "
                "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
                case_id,
                body.symbol,
                start,
                end,
                body.bottom_at,
                body.top_at,
                body.end_bottom_at,
                body.title,
                body.tags,
                body.notes,
            )
            if body.mover_event_id is not None:
                linked = await db.execute(
                    "UPDATE mover_events SET case_id=$1, updated_at=now() "
                    "WHERE id=$2 AND symbol=$3",
                    case_id,
                    body.mover_event_id,
                    body.symbol,
                )
                if linked == "UPDATE 0":
                    invalid("异动记录不存在，或与案例合约不一致。")
            columns = await feature_columns(db, "market_features_1m")
            names = ", ".join(col["ident"] for col in columns)
            copied_context = []
            for symbol in [body.symbol, *context]:
                result = await db.execute(
                    f"INSERT INTO library_case_minutes (case_id, {names}) "
                    f"SELECT $1, {names} FROM market_features_1m "
                    "WHERE symbol=$2 AND time >= $3 AND time < $4",
                    case_id,
                    symbol,
                    start,
                    end,
                )
                if symbol != body.symbol and result != "INSERT 0 0":
                    copied_context.append(symbol)
            rows = await stored_rows(db, case_id, body.symbol, columns)
            summary = summarize(rows, body.model_dump(), status_columns(columns))
            reject_non_final(summary)
            row = await db.fetchrow(
                "UPDATE library_cases SET context_symbols=$2, summary=$3 "
                "WHERE id=$1 RETURNING *",
                case_id,
                copied_context,
                json.dumps(summary, allow_nan=False),
            )
    except QueryCanceledError:
        raise HTTPException(503, "保存案例超时，请重试。") from None
    saved = output(row)
    await remember_case(request, saved["id"], enqueue=True)
    return saved


async def stored_rows(db, case_id, symbol, columns):
    return await db.fetch(
        f"SELECT {series_columns(columns)} FROM library_case_minutes "
        "WHERE case_id=$1 AND symbol=$2 ORDER BY time",
        case_id,
        symbol,
    )


async def _digest_on_miss(db, case):
    """Compute one missing digest in its own short transaction.

    Same statement timeout as the detail read. A timeout or error stays on
    this case. Callers run misses one at a time.
    """
    try:
        async with db.transaction(isolation="repeatable_read"):
            await db.execute("SET LOCAL statement_timeout = '8s'")
            digest = await ensure_digest(db, case)
    except Exception as exc:
        log.warning(
            "case_list_digest_failed case_id=%s exc_type=%s",
            case["id"],
            type(exc).__name__,
        )
        return None
    return {
        "fingerprint": digest["fingerprint"],
        "tags_version": digest["tags_version"],
        "tags": digest.get("tags"),
    }


@router.get("/cases")
async def list_cases(db: DB):
    cases = await db.fetch(CASES_SQL)
    if not cases:
        return []
    digest_rows = await db.fetch(
        DIGESTS_SQL,
        [case["id"] for case in cases],
        [digest_key(case) for case in cases],
    )
    digests = {row["case_id"]: row for row in digest_rows}
    analyses = _by_case(await db.fetch(LIST_ANALYSES_SQL))
    items = []
    for case in cases:
        found = digests.get(case["id"])
        failed = False
        if found is None:
            found = await _digest_on_miss(db, case)
            failed = found is None
        row = _with_judgement(
            case,
            found,
            choose_analysis(analyses.get(case["id"], ())),
        )
        if failed:
            row["digest_failed"] = True
        items.append(list_item(row))
    return items


@router.get("/cases/{case_id}")
async def get_case(case_id: UUID, db: DB):
    return await read_case(db, case_id)


@router.get("/cases/{case_id}/series")
async def get_series(case_id: UUID, db: DB):
    async with db.transaction(isolation="repeatable_read", readonly=True):
        case = await read_case(db, case_id)
        columns = await feature_columns(db, "library_case_minutes")
        return {
            symbol: close_series(
                await stored_rows(db, case_id, symbol, columns),
                case["window_start"],
                case["window_end"],
                status_columns(columns) if symbol == case["symbol"] else (),
            )
            for symbol in [case["symbol"], *case["context_symbols"]]
        }


@router.get("/cases/{case_id}/digest")
async def get_digest(case_id: UUID, db: DB):
    _case, digest = await load_digest(db, case_id)
    return digest


@router.get("/cases/{case_id}/analysis")
async def get_analysis(case_id: UUID, db: DB, request: Request):
    _case, digest, rows = await load_analysis(db, case_id)
    service = case_analyses(request)
    return {
        "fingerprint": digest["fingerprint"],
        "configured": bool(service and service.configured()),
        "analysis": select_analysis(
            digest["fingerprint"],
            rows,
            tags_match=tags_match(digest["tags_version"]),
        ),
    }


@router.post("/cases/{case_id}/analysis")
async def post_analysis(
    case_id: UUID,
    db: DB,
    request: Request,
    response: Response,
    force: bool = False,
):
    await read_case(db, case_id)
    service = case_analyses(request)
    if service is None or not service.configured():
        raise HTTPException(503, "AI 服务未配置")
    try:
        view = await service.request(case_id, force=force)
    except OverflowError:
        raise HTTPException(429, "分析队列已满或正在关闭") from None
    except RuntimeError:
        raise HTTPException(503, "AI 服务未配置") from None
    if view is None:
        raise HTTPException(404, "案例不存在。")
    response.status_code = 200 if view.get("cached") else 202
    return view


@router.patch("/cases/{case_id}")
async def edit_case(case_id: UUID, body: CaseEdit, db: DB, request: Request = None):
    changes = body.model_dump(exclude_unset=True)
    for key in changes.keys() - {"notes"}:
        if changes[key] is None:
            invalid("标题、标签和标记不能设为空值。")
    async with db.transaction():
        previous = await read_case(db, case_id, lock=True)
        case = {**previous, **changes}
        markers_changed = any(case[key] != previous[key] for key in MARKERS)
        if markers_changed:
            columns = await feature_columns(db, "library_case_minutes")
            rows = await stored_rows(db, case_id, case["symbol"], columns)
            case["summary"] = summarize(rows, case, status_columns(columns))
        row = await db.fetchrow(
            "UPDATE library_cases SET title=$2,tags=$3,notes=$4,bottom_at=$5,top_at=$6,"
            "end_bottom_at=$7,summary=$8,updated_at=now() WHERE id=$1 RETURNING *",
            case_id,
            case["title"],
            case["tags"],
            case["notes"],
            *(case[key] for key in MARKERS),
            json.dumps(case["summary"], allow_nan=False),
        )
    saved = output(row)
    await remember_case(request, saved["id"], enqueue=markers_changed)
    return saved


@router.delete("/cases/{case_id}", status_code=204)
async def delete_case(case_id: UUID, db: DB):
    if await db.execute("DELETE FROM library_cases WHERE id=$1", case_id) == "DELETE 0":
        raise HTTPException(404, "案例不存在。")
