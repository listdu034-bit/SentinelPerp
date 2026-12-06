"""feature_hourly backfill. The database replay is not executed here."""

from datetime import datetime, timezone
from pathlib import Path

import pytest

from scripts.backfill_feature_hourly import (
    LOCK_SQL,
    arguments,
    backfill,
    day_chunks,
    resolve_window,
)

ROOT = Path(__file__).parents[1]
UTC = timezone.utc
NOW = datetime(2026, 11, 7, 0, 30, tzinfo=UTC)
EARLIEST = datetime(2026, 11, 5, 10, 30, tzinfo=UTC)


def test_ci_does_not_execute_the_feature_hourly_backfill():
    ci = (ROOT / "ci/backend.sh").read_text()
    script = (ROOT / "scripts/backfill_feature_hourly.py").read_text()
    assert "feature_hourly python backfill is operational, not a schema backfill" in ci
    assert "mover_events python replay is operational, not a schema backfill" in ci
    assert "Non-SQL backfill needs a reviewed runner adapter" in ci
    assert "HOURLY_LOCK" in script
    assert "420215" not in script


def test_window_stops_at_the_current_hour_and_chunks_by_utc_day():
    start, end = resolve_window(EARLIEST, NOW)
    assert (start, end) == (
        datetime(2026, 11, 5, 10, tzinfo=UTC),
        datetime(2026, 11, 7, tzinfo=UTC),
    )
    assert NOW.replace(minute=10, second=0, microsecond=0) >= end
    assert resolve_window(None, NOW) is None
    assert resolve_window(datetime(2026, 11, 7, 0, 10, tzinfo=UTC), NOW) is None
    limited = resolve_window(
        EARLIEST,
        NOW,
        start=datetime(2026, 11, 6, tzinfo=UTC),
        end=datetime(2026, 11, 7, tzinfo=UTC),
    )
    assert limited == (
        datetime(2026, 11, 6, tzinfo=UTC),
        datetime(2026, 11, 7, tzinfo=UTC),
    )
    with pytest.raises(ValueError):
        resolve_window(EARLIEST, NOW, start=datetime(2026, 11, 8, tzinfo=UTC))
    assert list(day_chunks(start, datetime(2026, 11, 7, 15, tzinfo=UTC))) == [
        (start, datetime(2026, 11, 6, tzinfo=UTC)),
        (datetime(2026, 11, 6, tzinfo=UTC), datetime(2026, 11, 7, tzinfo=UTC)),
        (datetime(2026, 11, 7, tzinfo=UTC), datetime(2026, 11, 7, 15, tzinfo=UTC)),
    ]


def test_arguments_default_to_dry_run_and_reject_partial_hours():
    args = arguments([])
    assert args.apply is False and args.start is None and args.end is None
    applied = arguments(
        [
            "--apply",
            "--start",
            "2026-11-05T00:00:00+00:00",
            "--end",
            "2026-11-06T00:00:00Z",
        ]
    )
    assert applied.apply is True
    assert applied.start == datetime(2026, 11, 5, tzinfo=UTC)
    assert applied.end == datetime(2026, 11, 6, tzinfo=UTC)
    with pytest.raises(SystemExit):
        arguments(["--start", "2026-11-05T00:30:00+00:00"])
    with pytest.raises(SystemExit):
        arguments(["--start", "2026-11-05T00:00:00"])
    with pytest.raises(SystemExit):
        arguments(
            ["--start", "2026-11-06T00:00:00+00:00", "--end", "2026-11-06T00:00:00Z"]
        )


class DB:
    def __init__(self, earliest):
        self.earliest = earliest
        self.calls = []
        self.transactions = []
        self._tx = False
        self.upserts = 0

    def is_in_transaction(self):
        return self._tx

    def transaction(self, **kwargs):
        self.transactions.append(kwargs)
        return self

    async def __aenter__(self):
        self._tx = True

    async def __aexit__(self, *args):
        self._tx = False

    async def execute(self, sql, *args):
        self.calls.append((sql, args))

    async def fetchval(self, sql, *args):
        self.calls.append((sql, args))
        return self.earliest

    async def fetchrow(self, sql, *args):
        self.calls.append((sql, args))
        if "INSERT" in sql:
            self.upserts += 1
            written = 1 if self.upserts <= 2 else 0
            return {"rows": 1, "written": written}
        return {"rows": 1, "would_write": 1}


def writes(db):
    return [
        sql
        for sql, _ in db.calls
        if any(token in sql.upper() for token in ("INSERT", "UPDATE", "DELETE"))
    ]


async def test_dry_run_writes_nothing_and_apply_is_idempotent(monkeypatch):
    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr("scripts.backfill_feature_hourly.asyncio.sleep", sleep)
    db = DB(EARLIEST)
    lines = []
    dry = await backfill(db, now=NOW, emit=lines.append)
    assert writes(db) == []
    assert all(LOCK_SQL not in sql for sql, _ in db.calls)
    assert db.transactions == [{"readonly": True}, {"readonly": True}]
    assert [item["would_write"] for item in dry] == [1, 1]
    assert lines[0].startswith("2026-11-05T10:00:00+00:00 ")
    assert "would_write=1" in lines[0]
    assert lines[1].startswith("2026-11-06T00:00:00+00:00 ")
    assert sleeps == [0.5]

    applied = await backfill(db, apply=True, now=NOW, pause=0, emit=lines.append)
    assert [item["rows_written"] for item in applied] == [1, 1]
    assert any(sql == LOCK_SQL and args == (420215,) for sql, args in db.calls)
    assert writes(db)
    again = await backfill(db, apply=True, now=NOW, pause=0, emit=lines.append)
    assert [item["rows_written"] for item in again] == [0, 0]


async def test_start_and_end_limit_the_chunks():
    db = DB(EARLIEST)
    lines = []
    start = datetime(2026, 11, 6, tzinfo=UTC)
    end = datetime(2026, 11, 7, tzinfo=UTC)
    reports = await backfill(
        db, start=start, end=end, now=NOW, pause=0, emit=lines.append
    )
    assert len(reports) == 1
    assert reports[0]["start"] == start and reports[0]["end"] == end
    queried = [args for sql, args in db.calls if args == (start, end)]
    assert queried
    assert not any(
        args and args[0] == datetime(2026, 11, 5, 10, tzinfo=UTC)
        for _, args in db.calls
    )
    assert writes(db) == []
