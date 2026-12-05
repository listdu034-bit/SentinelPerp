"""Mover read model, list filters, and the case-library link."""

import statistics
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import get_args

from fastapi import HTTPException

from backend.api.routes import library
from backend.api.routes.movers import (
    DETAIL_SQL,
    LIST_SQL,
    SUMMARY_SQL,
    get_mover,
    list_movers,
    mover_summary,
    router,
)
from backend.movers.present import giveback, present, suggested_window, summarize

UTC = timezone.utc
NOW = datetime(2026, 12, 5, 12, tzinfo=UTC)
SOL = "SOL-USDT-SWAP"


def at(hours=0, minutes=0):
    return datetime(2026, 11, 20, tzinfo=UTC) + timedelta(hours=hours, minutes=minutes)


def row(**changes):
    base = {
        "id": 1,
        "symbol": SOL,
        "status": "back",
        "opened_at": at(24),
        "last_trigger_at": at(24),
        "max_change_24h": 0.25,
        "low_at": at(20),
        "low_price": 80.0,
        "peak_at": at(30),
        "peak_price": 150.0,
        "back_at": at(48),
        "last_at": at(50),
        "last_price": 120.0,
        "ended_at": None,
        "case_id": None,
        "spark": [["2026-11-20T08:00:00+00:00", 90.0]],
        "trough_price": 100.0,
        "latest_final": at(80),
    }
    base.update(changes)
    return base


def test_window_is_exclusive_and_capped():
    low, back, latest = at(20), at(48), at(80)
    start, end, expires = suggested_window(low, back, latest)
    assert start == low - timedelta(hours=12)
    assert end == back + timedelta(hours=12)
    assert expires == start + timedelta(days=60)
    capped_start, capped_end, _ = suggested_window(low, at(24 * 20), at(24 * 40))
    assert capped_end - capped_start == timedelta(days=14)
    limited_start, limited_end, _ = suggested_window(low, at(24 * 20), at(30))
    assert limited_end == at(30) + timedelta(minutes=1)
    open_start, open_end, _ = suggested_window(low, None, at(30))
    assert open_start == start
    assert open_end == at(30) + timedelta(minutes=1)


def test_giveback_and_drawdown_are_null_without_a_usable_span():
    assert giveback(150, 80, 100) == (150 - 100) / (150 - 80)
    assert giveback(150, 80, None) is None
    assert giveback(80, 80, 70) is None
    view = present(
        row(peak_price=0, low_price=0, trough_price=None, latest_final=None), NOW
    )
    assert view["drawdown_now"] is None
    assert view["giveback"] is None
    assert view["rise"] is None
    assert view["saveable"] is False
    fresh = present(row(), NOW)
    assert fresh["rise"] == 150 / 80 - 1
    assert fresh["hours_to_peak"] == 10
    assert fresh["drawdown_now"] == 1 - 120 / 150
    assert fresh["saveable"] is True
    expired = present(row(), fresh["data_expires_at"])
    assert expired["saveable"] is False


def test_summary_counts_zero_buckets_and_ended_giveback():
    origin = NOW - timedelta(days=2)
    events = [
        present(
            row(
                opened_at=origin,
                status="ended",
                rise=None,
                hours_to_peak=10,
                giveback=0.8,
                back_at=origin,
            ),
            NOW,
        ),
        present(
            row(
                id=2,
                opened_at=origin + timedelta(days=1),
                status="rising",
                back_at=None,
                trough_price=None,
                peak_at=at(20),
                low_at=at(20),
            ),
            NOW,
        ),
    ]
    # present() recomputes rise and giveback from prices, so set the view fields
    # the tiles read after overriding the two that the fixture must control.
    events[0]["rise"] = 0.4
    events[0]["hours_to_peak"] = 10
    events[0]["giveback"] = 0.8
    events[1]["rise"] = 0.2
    events[1]["hours_to_peak"] = 80
    events[1]["giveback"] = None
    events[1]["back_at"] = None
    events[1]["status"] = "rising"
    summary = summarize(events, 2, NOW)
    assert summary["count"] == 2
    assert summary["per_day_mean"] == 1
    assert summary["per_day_median"] == 1
    assert summary["per_day_max"] == 1
    assert summary["median_rise"] == statistics.median([0.4, 0.2])
    assert summary["median_hours_to_peak"] == 45
    assert summary["peak_within_60h"] == 1
    assert summary["ended"] == 1
    assert summary["giveback_half"] == 1
    assert summary["giveback_known"] == 1
    assert summary["back_to_start"] == 1
    assert summary["ended_back"] == 1
    empty = summarize([], 7, NOW)
    assert empty["count"] == 0
    assert empty["per_day_mean"] == 0
    assert empty["per_day_median"] == 0
    assert empty["per_day_max"] == 0
    assert empty["median_rise"] is None
    assert empty["median_hours_to_peak"] is None
    assert empty["ended"] == 0


def test_routes_filter_in_sql_and_summary_ignores_status():
    assert "e.status = $2" in LIST_SQL
    assert "e.case_id IS NULL" in LIST_SQL
    assert "ORDER BY e.opened_at DESC, e.id DESC" in LIST_SQL
    assert "LIMIT $4" in LIST_SQL
    assert "e.case_id IS NULL" not in SUMMARY_SQL
    assert "e.status = $2" not in SUMMARY_SQL
    assert "min(price_low)" not in LIST_SQL
    assert "e.trough_price" in LIST_SQL
    assert "latest.latest_final" in LIST_SQL
    paths = [route.path for route in router.routes]
    assert paths.index("/movers/summary") < paths.index("/movers/{event_id}")
    assert get_args(list_movers.__annotations__["days"]) == (7, 30, 60)
    assert get_args(list_movers.__annotations__["status"]) == (
        "all",
        "rising",
        "falling",
        "back",
        "ended",
    )


class FakeDB:
    def __init__(self, rows, *, mover_result="UPDATE 1"):
        self.rows = rows
        self.mover_result = mover_result
        self.log = []
        self.oldest = datetime(2026, 11, 21, tzinfo=UTC)
        self.latest = self.oldest + timedelta(minutes=59)

    def transaction(self, **kwargs):
        return self._Txn()

    class _Txn:
        async def __aenter__(self):
            return None

        async def __aexit__(self, exc_type, exc, tb):
            return False

    async def execute(self, sql, *args):
        self.log.append((sql, args))
        if "UPDATE mover_events" in sql:
            return self.mover_result
        if "library_case_minutes" in sql:
            return "INSERT 0 1"
        return "OK"

    async def fetch(self, sql, *args):
        self.log.append((sql, args))
        if "pg_attribute" in sql:
            return [
                {"attname": "time", "ident": "time"},
                {"attname": "symbol", "ident": "symbol"},
                {"attname": "price_close", "ident": "price_close"},
                {"attname": "is_final", "ident": "is_final"},
            ]
        if "library_case_minutes" in sql:
            return [
                {
                    "time": self.oldest + timedelta(minutes=i),
                    "price_close": 10.0 + i,
                    "is_final": True,
                }
                for i in range(60)
            ]
        return self.rows

    async def fetchrow(self, sql, *args):
        self.log.append((sql, args))
        return {"id": args[0], "summary": "{}", "symbol": SOL}

    async def fetchval(self, sql, *args):
        if "is_final" in sql:
            return self.latest
        return self.oldest


def case_body(**changes):
    start = datetime(2026, 11, 21, tzinfo=UTC)
    return library.CaseCreate(
        **{
            "symbol": SOL,
            "window_start": start,
            "window_end": start + timedelta(minutes=60),
            "bottom_at": start + timedelta(minutes=1),
            "top_at": start + timedelta(minutes=2),
            "end_bottom_at": start + timedelta(minutes=3),
            "title": "SOL 周期",
            **changes,
        }
    )


async def test_list_summary_and_missing_detail():
    opened = datetime.now(UTC) - timedelta(days=1)
    db = FakeDB([row(opened_at=opened, low_at=opened, peak_at=opened)])
    listed = await list_movers(db, status="back", days=7, uncased=True, limit=10)
    assert listed[0]["symbol"] == SOL
    assert listed[0]["spark"][0][1] == 90.0
    listed_sql = next(item for item in db.log if "ORDER BY" in item[0])
    assert listed_sql[1][1:] == ("back", True, 10)
    summary = await mover_summary(db, days=7)
    assert summary["count"] == 1
    assert summary["days"] == 7
    try:
        await get_mover(9, FakeDB([]))
    except HTTPException as error:
        assert error.status_code == 404
        assert error.detail == "异动记录不存在。"
    else:
        raise AssertionError("expected 404")
    assert "WHERE e.id=$1" in DETAIL_SQL


async def test_case_save_links_the_mover_or_rolls_back():
    settings = SimpleNamespace(library_context_symbols="")
    db = FakeDB([], mover_result="UPDATE 1")
    saved = await library.create_case(case_body(mover_event_id=7), db, settings)
    assert saved["symbol"] == SOL
    statements = [item[0] for item in db.log]
    update_at = next(
        i for i, sql in enumerate(statements) if "UPDATE mover_events" in sql
    )
    copy_at = next(
        i for i, sql in enumerate(statements) if "library_case_minutes" in sql
    )
    assert update_at < copy_at
    update = next(item for item in db.log if "UPDATE mover_events" in item[0])
    assert update[1][1:] == (7, SOL)
    assert "case_id=$1" in update[0]
    plain = FakeDB([])
    await library.create_case(case_body(), plain, settings)
    assert not any("mover_events" in sql for sql, _ in plain.log)
    missing = FakeDB([], mover_result="UPDATE 0")
    try:
        await library.create_case(case_body(mover_event_id=7), missing, settings)
    except HTTPException as error:
        assert error.status_code == 422
        assert error.detail == "异动记录不存在，或与案例合约不一致。"
    else:
        raise AssertionError("expected 422")
    assert not any("library_case_minutes" in sql for sql, _ in missing.log)
    assert case_body().mover_event_id is None
