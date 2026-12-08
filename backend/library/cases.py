"""Save one library case from a window, for the route and the mover job."""

import json
import math
from collections import Counter
from contextlib import asynccontextmanager
from datetime import timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from uuid import uuid4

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


class CaseError(Exception):
    """A case the caller must not keep. ``kind`` is a short skip reason."""

    def __init__(self, kind, message, status=422):
        super().__init__(message)
        self.kind = kind
        self.message = message
        self.status = status


def reject(kind, message, status=422):
    raise CaseError(kind, message, status)


def context_symbols(value, symbol):
    return list(
        dict.fromkeys(
            item
            for entry in value.split(",")
            if (item := entry.strip().upper()) and item != symbol
        )
    )


def aligned(time):
    return time.second == time.microsecond == 0


def validate_window(start, end):
    if not aligned(start) or not aligned(end):
        reject("bounds", "开始和结束时间必须对齐到整分钟。")
    if not 60 <= (end - start) / MINUTE <= 14 * 1440:
        reject("bounds", "案例窗口必须在 60 分钟至 14 天之间。")


async def bounds(db, symbol):
    oldest = await db.fetchval(
        "SELECT time FROM market_features_1m WHERE symbol=$1 ORDER BY time LIMIT 1",
        symbol,
    )
    if oldest is None:
        reject("no_symbol", "未知合约，或该合约没有保留的分钟数据。", 404)
    latest = await db.fetchval(
        "SELECT time FROM market_features_1m WHERE symbol=$1 AND is_final IS TRUE "
        "ORDER BY time DESC LIMIT 1",
        symbol,
    )
    if latest is None:
        reject("bounds", "该合约没有最终分钟。")
    return oldest, latest


def validate_bounds(start, end, oldest, latest):
    if start < oldest:
        reject("bounds", "开始时间早于最早保留分钟。")
    if end > latest + MINUTE:
        reject("bounds", "结束时间超出最新最终分钟。")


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


def real_close(value):
    return value is not None and math.isfinite(value)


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


def reject_non_final(report):
    if report["non_final"]:
        reject("non_final", f"窗口内有 {report['non_final']} 个分钟尚未最终确定。")


def validate_markers(case):
    start, end = case["window_start"], case["window_end"]
    bottom, top, end_bottom = (case[key] for key in MARKERS)
    if any(time is None or not aligned(time) for time in (bottom, top, end_bottom)):
        reject("bounds", "三个标记必须对齐到整分钟。")
    if not start <= bottom < top < end_bottom < end:
        reject("bounds", "三个标记必须按起涨底部、顶部、回落底部的顺序落在窗口内。")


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
        reject("no_close", "三个标记都必须落在有真实收盘价的分钟。")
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


def move_percent(ratio):
    """Integer percent. A loss uses the Unicode minus, as in −69%."""
    if not real_close(ratio):
        return "—"
    points = int(
        (Decimal(str(ratio)) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    )
    if points < 0:
        return f"−{abs(points)}%"
    return f"+{points}%"


def case_title(symbol, bottom_at, rise_pct, fall_pct):
    base = symbol[: -len("-USDT-SWAP")] if symbol.endswith("-USDT-SWAP") else symbol
    if bottom_at.tzinfo is None:
        bottom_at = bottom_at.replace(tzinfo=timezone.utc)
    moment = bottom_at.astimezone(timezone(timedelta(hours=8)))
    text = f"{base} {moment:%m-%d} {move_percent(rise_pct)} / {move_percent(fall_pct)}"
    return text[:80]


def case_row(row):
    result = dict(row)
    summary = result["summary"]
    result["summary"] = json.loads(summary) if isinstance(summary, str) else summary
    return result


async def stored_rows(db, case_id, symbol, columns):
    return await db.fetch(
        f"SELECT {series_columns(columns)} FROM library_case_minutes "
        "WHERE case_id=$1 AND symbol=$2 ORDER BY time",
        case_id,
        symbol,
    )


async def _link_mover(db, case_id, mover_event_id, symbol):
    linked = await db.execute(
        "UPDATE mover_events SET case_id=$1, updated_at=now() "
        "WHERE id=$2 AND symbol=$3 AND case_id IS NULL",
        case_id,
        mover_event_id,
        symbol,
    )
    if linked != "UPDATE 0":
        return
    existing = await db.fetchrow(
        "SELECT case_id FROM mover_events WHERE id=$1 AND symbol=$2",
        mover_event_id,
        symbol,
    )
    if existing is not None and existing["case_id"] is not None:
        reject("linked", "该异动已存入特征库。", 409)
    reject("missing", "异动记录不存在，或与案例合约不一致。")


@asynccontextmanager
async def _transaction(db, timeout):
    if db.is_in_transaction():
        yield
        return
    async with db.transaction(isolation="repeatable_read"):
        if timeout:
            await db.execute(f"SET LOCAL statement_timeout = '{timeout}'")
        yield


async def create_case(
    db,
    spec,
    *,
    context,
    source="manual",
    review="kept",
    mover_event_id=None,
    fill_title=False,
    statement_timeout="8s",
):
    """Copy the window and link a mover event in one transaction.

    ``fill_title`` replaces the placeholder title with the close summary.
    A caller that already holds a transaction keeps its statement timeout.
    """
    start, end = spec["window_start"], spec["window_end"]
    validate_window(start, end)
    validate_markers(spec)
    case_id = uuid4()
    title = spec["title"]
    async with _transaction(db, statement_timeout):
        validate_bounds(start, end, *await bounds(db, spec["symbol"]))
        await db.execute(
            "INSERT INTO library_cases "
            "(id,symbol,window_start,window_end,bottom_at,top_at,end_bottom_at,"
            "title,tags,notes,source,review) "
            "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
            case_id,
            spec["symbol"],
            start,
            end,
            spec["bottom_at"],
            spec["top_at"],
            spec["end_bottom_at"],
            title,
            spec.get("tags") or [],
            spec.get("notes"),
            source,
            review,
        )
        if mover_event_id is not None:
            await _link_mover(db, case_id, mover_event_id, spec["symbol"])
        columns = await feature_columns(db, "market_features_1m")
        names = ", ".join(col["ident"] for col in columns)
        copied_context = []
        for item in [spec["symbol"], *context]:
            result = await db.execute(
                f"INSERT INTO library_case_minutes (case_id, {names}) "
                f"SELECT $1, {names} FROM market_features_1m "
                "WHERE symbol=$2 AND time >= $3 AND time < $4",
                case_id,
                item,
                start,
                end,
            )
            if item != spec["symbol"] and result != "INSERT 0 0":
                copied_context.append(item)
        rows = await stored_rows(db, case_id, spec["symbol"], columns)
        summary = summarize(rows, spec, status_columns(columns))
        reject_non_final(summary)
        if fill_title:
            title = case_title(
                spec["symbol"],
                spec["bottom_at"],
                summary["rise_pct"],
                summary["fall_pct"],
            )
        row = await db.fetchrow(
            "UPDATE library_cases SET context_symbols=$2, summary=$3, title=$4 "
            "WHERE id=$1 RETURNING *",
            case_id,
            copied_context,
            json.dumps(summary, allow_nan=False),
            title,
        )
    return case_row(row)
