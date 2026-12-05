"""Backfill helpers. The database replay is not executed here."""

from datetime import datetime, timedelta, timezone
from pathlib import Path

from backend.features.rolling import MINUTE
from backend.movers.engine import LOOKBACK, Bar, fold
from backend.movers.live import INSERT_SQL, UPDATE_SQL, WATERMARK_SQL, run_tick
from scripts.backfill_mover_events import (
    DELETE_SQL,
    LOCK_SQL,
    LOCK_TIMEOUT_SQL,
    RESET_LOCK_TIMEOUT_SQL,
    SET_WATERMARK_SQL,
    UNLOCK_SQL,
    backfill,
    in_us_hours,
    replay,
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
    def __init__(self, rows, existing=(), watermark=None):
        self.rows = rows
        self.existing = list(existing)
        self.watermark = watermark
        self.writes = []
        self.reads = []
        self.queries = []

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
        if "is_final IS NOT TRUE" in sql:
            threshold, ceiling = args
            times = sorted(
                {
                    row["time"]
                    for row in self.rows
                    if row["is_final"] is not True
                    and threshold < row["time"] <= ceiling
                }
            )
            return [{"time": item} for item in times]
        if "market_features_1m" in sql:
            self.reads.append(args)
            start, stop = args
            return [
                row
                for row in self.rows
                if start <= row["time"] < stop and row["is_final"]
            ]
        raise AssertionError(sql)

    async def fetchrow(self, sql):
        self.queries.append((sql, ()))
        if "mover_engine_state" in sql:
            return {"processed_through": self.watermark}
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
    assert not any("pg_advisory" in item[0] for item in dry.writes)
    assert not any(item[0] == LOCK_TIMEOUT_SQL for item in dry.writes)
    assert not any("mover_engine_state" in item[0] for item in dry.writes)
    assert not any("mover_engine_state" in item[0] for item in dry.queries)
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
    assert any(item[0] == LOCK_SQL for item in applied.writes)
    assert any(item[0] == UNLOCK_SQL for item in applied.writes)
    assert not any("pg_advisory_xact_lock" in item[0] for item in applied.writes)
    mark = next(item for item in applied.writes if item[0] == SET_WATERMARK_SQL)
    assert mark[1] == (saved["through"],)
    lock_at = next(i for i, item in enumerate(applied.writes) if item[0] == LOCK_SQL)
    mark_at = next(
        i for i, item in enumerate(applied.writes) if item[0] == SET_WATERMARK_SQL
    )
    unlock_at = next(
        i for i, item in enumerate(applied.writes) if item[0] == UNLOCK_SQL
    )
    assert lock_at < mark_at < unlock_at
    assert not any(item[0] == WATERMARK_SQL for item in applied.writes)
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


def _stored_event(args):
    """Row shape live._event reads. INSERT passes rule_version last."""
    body, rule_version = args[:-1], args[-1]
    return {
        "symbol": body[0],
        "opened_at": body[1],
        "last_trigger_at": body[2],
        "max_change_24h": body[3],
        "low_at": body[4],
        "low_price": body[5],
        "peak_at": body[6],
        "peak_price": body[7],
        "back_at": body[8],
        "last_at": body[9],
        "last_price": body[10],
        "status": body[11],
        "ended_at": body[12],
        "spark": body[13],
        "trough_at": body[14],
        "trough_price": body[15],
        "rule_version": rule_version,
        "case_id": None,
    }


class MemoryDB:
    """Enough of a connection for one apply followed by one live tick."""

    def __init__(self, rows):
        self.rows = rows
        self.events = []
        self.watermark = None
        self.writes = []

    def transaction(self, **kwargs):
        return FakeDB._Txn()

    async def fetchrow(self, sql):
        if "mover_engine_state" in sql:
            return {"processed_through": self.watermark}
        raise AssertionError(sql)

    async def fetch(self, sql, *args):
        if "collection_modes" in sql:
            return []
        if "is_final IS NOT TRUE" in sql:
            return []
        if "ended_at IS NULL" in sql:
            rows = [event for event in self.events if event["ended_at"] is None]
            if args:
                rows = [event for event in rows if event["opened_at"] < args[0]]
            return rows
        if sql.startswith("SELECT symbol, opened_at, case_id"):
            return [
                {
                    "symbol": event["symbol"],
                    "opened_at": event["opened_at"],
                    "case_id": event["case_id"],
                }
                for event in self.events
            ]
        if "time = ANY" in sql:
            wanted = set(args[0])
            return [row for row in self.rows if row["time"] in wanted]
        if "symbol = ANY" in sql:
            symbols, start, end = args
            return [
                row
                for row in self.rows
                if row["symbol"] in symbols
                and start < row["time"] <= end
                and row["is_final"] is True
            ]
        if "time >= $1" in sql:
            start, stop = args
            return [
                row
                for row in self.rows
                if start <= row["time"] < stop and row["is_final"]
            ]
        raise AssertionError(sql)

    async def execute(self, sql, *args):
        self.writes.append((sql, args))
        if sql == INSERT_SQL:
            self.events.append(_stored_event(args))
        elif sql == UPDATE_SQL:
            for event in self.events:
                if event["symbol"] == args[0] and event["opened_at"] == args[1]:
                    event.update(_stored_event((*args, event["rule_version"])))
        elif sql == SET_WATERMARK_SQL:
            self.watermark = args[0]
        elif sql == WATERMARK_SQL:
            new = args[0]
            if self.watermark is None or self.watermark < new:
                self.watermark = new
        return "OK"


def _cycle(state):
    return [
        (
            event.symbol,
            event.opened_at,
            event.low_at,
            event.low_price,
            event.peak_at,
            event.peak_price,
            event.trough_at,
            event.trough_price,
            event.last_at,
            event.last_price,
            event.status,
            event.ended_at,
            tuple(tuple(point) for point in event.spark),
        )
        for event in state.events
    ]


async def test_chunked_replay_carry_matches_one_fold():
    start = datetime(2026, 6, 2, tzinfo=UTC)
    end = start + timedelta(hours=12)
    trigger = start + timedelta(hours=6, minutes=1)
    rows = [
        feature(trigger - timedelta(hours=24), 100, low=90),
        feature(trigger - timedelta(hours=1), 95, low=40, high=96),
        feature(trigger, 120, low=80, high=130),
        feature(trigger + timedelta(minutes=10), 115, low=55, high=125),
    ]
    db = FakeDB(rows)
    state = await replay(
        db, start, end, chunk=timedelta(hours=6), timeout_seconds=30
    )
    direct = fold(_engine_bars(rows), [], process_from=start, process_until=end)
    assert state.events[0].low_price == 40
    assert state.events[0].trough_price == 55
    assert state.events[0].trough_at == trigger + timedelta(minutes=10)
    assert _cycle(state) == _cycle(direct)
    assert state.processed_through == direct.processed_through
    assert db.reads[0] == (start - LOOKBACK, start + timedelta(hours=6))
    assert db.reads[1][0] == start + timedelta(hours=6)
    assert len(db.reads) == 2


async def test_end_defaults_to_and_cannot_pass_the_latest_settled_minute():
    now = datetime(2026, 6, 2, 0, 7, 40, tzinfo=UTC)
    ceiling = datetime(2026, 6, 2, 0, 1, tzinfo=UTC)
    start = ceiling - MINUTE
    lines = []
    opened = await backfill(FakeDB([]), start, None, now=now, emit=lines.append)
    assert opened["through"] == ceiling
    assert opened["events"] == 0

    blocked = FakeDB(
        [
            {
                "time": ceiling,
                "symbol": SOL,
                "price_high": 1.0,
                "price_low": 1.0,
                "price_close": 1.0,
                "is_final": False,
            }
        ]
    )
    held = await backfill(blocked, start, None, now=now, emit=lines.append)
    assert held["through"] == ceiling - MINUTE
    try:
        await backfill(
            FakeDB([]),
            start,
            ceiling + 2 * MINUTE,
            now=now,
            emit=lines.append,
        )
    except ValueError as error:
        assert "latest settled" in str(error)
    else:
        raise AssertionError("expected the end cap")


async def test_apply_then_live_tick_tracks_an_event_open_at_end():
    start = datetime(2026, 6, 2, tzinfo=UTC)
    end = start + MINUTE
    now = start + timedelta(minutes=7, seconds=40)
    follow = end
    rows = [
        feature(start - timedelta(hours=24), 100, low=50),
        feature(start, 120, low=80, high=130),
        feature(follow, 110, low=100, high=125),
    ]
    db = MemoryDB(rows)
    saved = await backfill(
        db, start, end, apply=True, now=now, emit=lambda _line: None
    )
    assert saved["through"] == start
    assert db.watermark == start
    assert len(db.events) == 1
    assert db.events[0]["ended_at"] is None
    assert db.events[0]["last_at"] == start
    tick = await run_tick(db, now)
    assert tick["processed"] == 1
    assert tick["through"] == follow
    assert len(db.events) == 1
    assert db.events[0]["opened_at"] == start
    assert db.events[0]["last_at"] == follow
    assert db.events[0]["last_price"] == 110
    assert any(item[0] == UPDATE_SQL for item in db.writes)
    inserts = [item for item in db.writes if item[0] == INSERT_SQL]
    assert len(inserts) == 1


class _Board:
    def __init__(self):
        self.held = False


async def _live_tick(board):
    """The real movers job. A held session lock makes it return before the tick."""
    from backend.features.runtime import M2Runtime

    ran = []

    class Live:
        def transaction(self, **kwargs):
            return FakeDB._Txn()

        async def fetchval(self, sql, *args):
            assert sql == "SELECT pg_try_advisory_xact_lock($1)"
            assert args == (420214,)
            return not board.held

        async def fetchrow(self, sql):
            ran.append("read")
            return None

    class Pool:
        def acquire(self):
            return self

        async def __aenter__(self):
            return Live()

        async def __aexit__(self, *args):
            return False

    stub = type("Stub", (), {"stopping": False, "running": set(), "pool": Pool()})()

    async def callback(db):
        ran.append("tick")
        await db.fetchrow("mover tick")

    await M2Runtime._job(stub, "movers", callback, with_connection=True)
    return bool(ran)


class LockingDB(FakeDB):
    def __init__(self, rows, board):
        super().__init__(rows)
        self.board = board
        self.held_during_read = False
        self.tick_ran_during_read = False

    async def execute(self, sql, *args):
        await super().execute(sql, *args)
        if sql == LOCK_SQL:
            self.board.held = True
        elif sql == UNLOCK_SQL:
            self.board.held = False

    async def fetch(self, sql, *args):
        if (
            self.board.held
            and "market_features_1m" in sql
            and "is_final IS NOT TRUE" not in sql
        ):
            self.held_during_read = True
            self.tick_ran_during_read = await _live_tick(self.board)
        return await super().fetch(sql, *args)


async def test_apply_refuses_an_end_behind_the_stored_watermark():
    start = datetime(2026, 6, 2, tzinfo=UTC)
    end = start + 2 * MINUTE
    now = start + timedelta(hours=1)
    ahead = FakeDB([], watermark=end)
    try:
        await backfill(ahead, start, end, apply=True, now=now, emit=lambda _line: None)
    except ValueError as error:
        assert "re-run must end at the latest settled minute" in str(error)
    else:
        raise AssertionError("expected rewind refusal")
    assert ahead.reads == []
    assert not any(item[0] == SET_WATERMARK_SQL for item in ahead.writes)
    assert any(item[0] == LOCK_SQL for item in ahead.writes)
    assert any(item[0] == UNLOCK_SQL for item in ahead.writes)

    level = FakeDB([], watermark=end - MINUTE)
    held = await backfill(
        level, start, end, apply=True, now=now, emit=lambda _line: None
    )
    assert held["through"] == end - MINUTE
    forward = FakeDB([], watermark=start - MINUTE)
    moved = await backfill(
        forward, start, end, apply=True, now=now, emit=lambda _line: None
    )
    assert moved["through"] == end - MINUTE
    assert any(item[0] == SET_WATERMARK_SQL for item in forward.writes)


async def test_apply_holds_the_lock_during_replay():
    board = _Board()
    start = datetime(2026, 6, 2, tzinfo=UTC)
    end = start + 2 * MINUTE
    now = start + timedelta(hours=1)
    db = LockingDB([], board)
    await backfill(db, start, end, apply=True, now=now, emit=lambda _line: None)
    assert db.held_during_read is True
    assert db.tick_ran_during_read is False
    assert board.held is False
    assert await _live_tick(board) is True


async def test_apply_reports_a_lock_timeout():
    start = datetime(2026, 6, 2, tzinfo=UTC)
    end = start + 2 * MINUTE
    now = start + timedelta(hours=1)

    class Busy(FakeDB):
        async def execute(self, sql, *args):
            self.writes.append((sql, args))
            if sql == LOCK_SQL:
                raise TimeoutError("lock_timeout")
            return "OK"

    busy = Busy([])
    try:
        await backfill(busy, start, end, apply=True, now=now, emit=lambda _line: None)
    except RuntimeError as error:
        assert "movers advisory lock" in str(error)
    else:
        raise AssertionError("expected lock failure")
    assert any(item[0] == LOCK_TIMEOUT_SQL for item in busy.writes)
    assert any(item[0] == RESET_LOCK_TIMEOUT_SQL for item in busy.writes)
    assert not any(item[0] == UNLOCK_SQL for item in busy.writes)
    assert busy.reads == []

