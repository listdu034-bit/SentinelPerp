"""Backfill helpers. The database replay is not executed here."""

from datetime import datetime, timedelta, timezone
from pathlib import Path

from backend.movers.engine import LOOKBACK, Bar, fold
from scripts.backfill_mover_events import (
    DELETE_SQL,
    WATERMARK_SQL,
    backfill,
    in_us_hours,
    validate,
)

UTC = timezone.utc
ROOT = Path(__file__).parents[1]
SOL = "SOL-USDT-SWAP"


def test_us_hours_window_includes_the_boundaries_the_script_refuses():
    assert in_us_hours(datetime(2026, 12, 5, 13, 30, tzinfo=UTC))
    assert in_us_hours(datetime(2026, 12, 5, 20, 59, tzinfo=UTC))
    assert not in_us_hours(datetime(2026, 12, 5, 13, 29, tzinfo=UTC))
    assert not in_us_hours(datetime(2026, 12, 5, 21, 0, tzinfo=UTC))
    start = datetime(2026, 11, 5, tzinfo=UTC)
    end = datetime(2026, 11, 6, tzinfo=UTC)
    try:
        validate(start, end, now=datetime(2026, 12, 5, 14, 0, tzinfo=UTC))
    except ValueError as error:
        assert "--allow-us-hours" in str(error)
    else:
        raise AssertionError("expected US-hours refusal")
    assert validate(
        start,
        end,
        now=datetime(2026, 12, 5, 14, 0, tzinfo=UTC),
        allow_us_hours=True,
    ) == (start, end)
    try:
        validate(start, end.replace(second=30), now=datetime(2026, 12, 5, tzinfo=UTC))
    except ValueError as error:
        assert "minute-aligned" in str(error)
    else:
        raise AssertionError("expected alignment refusal")


def test_ci_does_not_execute_the_mover_replay():
    ci = (ROOT / "ci/backend.sh").read_text()
    script = (ROOT / "scripts/backfill_mover_events.py").read_text()
    assert "mover_events python replay is operational, not a schema backfill" in ci
    assert "Non-SQL backfill needs a reviewed runner adapter" in ci
    assert "os.nice(10)" in script
    assert "--allow-us-hours" in script
    assert "case_id IS NULL" in DELETE_SQL
    assert "case_id=EXCLUDED" not in script


class FakeDB:
    def __init__(self, rows, existing=()):
        self.rows = rows
        self.existing = list(existing)
        self.writes = []
        self.reads = []

    def transaction(self, **kwargs):
        return self._Txn()

    class _Txn:
        async def __aenter__(self):
            return None

        async def __aexit__(self, exc_type, exc, tb):
            return False

    async def fetch(self, sql, *args):
        if "collection_modes" in sql:
            return []
        if "ended_at IS NULL" in sql:
            return []
        if sql.startswith("SELECT symbol, opened_at, case_id"):
            return self.existing
        if "market_features_1m" in sql:
            self.reads.append(args)
            start, stop = args
            return [
                row
                for row in self.rows
                if start <= row["time"] < stop and row["is_final"]
            ]
        raise AssertionError(sql)

    async def execute(self, sql, *args):
        self.writes.append((sql, args))
        return "OK"


def feature(when, close, low=None, high=None):
    return {
        "time": when,
        "symbol": SOL,
        "price_high": close if high is None else high,
        "price_low": close if low is None else low,
        "price_close": close,
        "is_final": True,
    }


def quiet_now():
    return datetime(2026, 12, 5, 22, 0, tzinfo=UTC)


async def test_dry_run_counts_days_and_apply_keeps_linked_rows():
    start = datetime(2026, 6, 2, tzinfo=UTC)
    end = start + timedelta(hours=6)
    rows = [
        feature(start - timedelta(hours=24), 100, low=50),
        feature(start, 120, low=80, high=130),
    ]
    existing = [
        {"symbol": SOL, "opened_at": start + timedelta(hours=2), "case_id": None},
        {
            "symbol": SOL,
            "opened_at": start + timedelta(hours=3),
            "case_id": "6b1e8a3e-1c2d-4e5f-9a0b-1c2d3e4f5a6b",
        },
    ]
    lines = []
    dry = FakeDB(rows, existing)
    result = await backfill(
        dry,
        start,
        end,
        now=quiet_now(),
        chunk_hours=1,
        emit=lines.append,
    )
    assert result["events"] == 1
    assert result["deleted"] == 1
    assert result["apply"] is False
    assert result["through"] == end - timedelta(minutes=1)
    assert result["opened"][0][0] == SOL
    assert result["opened"][0][3] == 80
    assert "2026-06-02 1" in lines
    assert not any(item[0] == DELETE_SQL for item in dry.writes)
    assert not any("mover_engine_state" in item[0] for item in dry.writes)
    assert dry.reads[0][0] == start - LOOKBACK

    applied = FakeDB(rows, existing)
    saved = await backfill(
        applied,
        start,
        end,
        apply=True,
        now=quiet_now(),
        chunk_hours=6,
        emit=lines.append,
    )
    deleted = next(item for item in applied.writes if item[0] == DELETE_SQL)
    assert deleted[1][0] == [SOL]
    assert deleted[1][1] == [start + timedelta(hours=2)]
    assert "6b1e8a3e" not in str(deleted[1])
    inserts = [item for item in applied.writes if item[0].startswith("INSERT")]
    assert len(inserts) == 1
    assert saved["through"] == end - timedelta(minutes=1)
    assert any(item[0] == WATERMARK_SQL for item in applied.writes)
    direct = fold(_engine_bars(rows), [], process_until=end)
    assert direct.events[0].opened_at == saved["opened"][0][1]
    assert direct.events[0].low_price == saved["opened"][0][3]


def _engine_bars(rows):
    return [
        Bar(
            row["time"],
            row["symbol"],
            row["price_high"],
            row["price_low"],
            row["price_close"],
            True,
        )
        for row in rows
    ]
