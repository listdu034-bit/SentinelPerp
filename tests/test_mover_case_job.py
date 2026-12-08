"""Control flow of the mover-case job, without a database."""

import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from backend.library.cases import CaseError
from backend.library.mover_cases import plan_case, run_mover_cases

UTC = timezone.utc
BOTTOM = datetime(2026, 11, 29, 16, tzinfo=UTC)
TOP = BOTTOM + timedelta(hours=4)
END_BOTTOM = BOTTOM + timedelta(hours=8)
LATEST = END_BOTTOM + timedelta(hours=12)
BTC = "BTC-USDT-SWAP"
ETH = "ETH-USDT-SWAP"


def settings(**changes):
    values = {
        "library_context_symbols": f"{BTC},{ETH}",
        "mover_cases_enabled": True,
        "mover_cases_per_run": 1,
    }
    values.update(changes)
    return SimpleNamespace(**values)


def event(event_id, opened_at, **changes):
    row = {
        "id": event_id,
        "symbol": "RIVER-USDT-SWAP",
        "opened_at": opened_at,
        "status": "back",
        "low_at": BOTTOM,
        "peak_at": TOP,
        "peak_price": 20.0,
        "trough_at": END_BOTTOM,
        "trough_price": 10.0,
        "back_at": END_BOTTOM,
        "ended_at": None,
        "case_id": None,
        "case_dismissed_at": None,
        "case_skip_reason": None,
    }
    row.update(changes)
    return row


class FakeDB:
    def __init__(self, events, bounds):
        self.events = events
        self.bounds = bounds
        self.held = set()
        self.queued = None
        self.isolations = []
        self.executes = []

    def transaction(self, isolation=None):
        self.isolations.append(isolation)
        return _Tx()

    async def fetch(self, sql):
        assert "FROM mover_events" in sql
        assert "case_id IS NULL" in sql
        assert "case_dismissed_at IS NULL" in sql
        assert "case_skip_reason IS NULL" in sql
        assert "ORDER BY opened_at, id" in sql
        assert "FOR UPDATE" not in sql
        rows = [row for row in self.events if _candidate(row)]
        return sorted(rows, key=lambda row: (row["opened_at"], row["id"]))

    async def fetchrow(self, sql, *args):
        if "market_features_1m" in sql:
            return _bounds_row(self.bounds.get(args[0], (None, None)))
        assert "SKIP LOCKED" in sql and "FOR UPDATE" in sql
        assert "case_id IS NULL" in sql
        event_id, symbol = args
        row = next(
            item
            for item in self.events
            if item["id"] == event_id and item["symbol"] == symbol
        )
        if event_id in self.held or not _open_for_case(row):
            return None
        return {"id": event_id}

    async def fetchval(self, sql):
        if "count(*)" in sql:
            assert "case_skip_reason IS NULL" in sql
            return sum(_candidate(row) for row in self.events)
        assert "source='mover'" in sql
        assert "library_case_analyses" in sql
        assert "ORDER BY c.created_at, c.id" in sql
        return self.queued

    async def execute(self, sql, *args):
        self.executes.append(sql)
        if sql.startswith("SET LOCAL"):
            return "SET"
        assert "case_skip_reason=$2" in sql
        assert "case_id IS NULL" in sql
        assert "case_dismissed_at IS NULL" in sql
        event_id, reason = args
        row = next(item for item in self.events if item["id"] == event_id)
        if not _open_for_case(row):
            return "UPDATE 0"
        row["case_skip_reason"] = reason
        return "UPDATE 1"


class _Tx:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class Analyses:
    def __init__(self, configured=True, error=None):
        self._configured = configured
        self.error = error
        self.persisted = []
        self.requested = []

    def configured(self):
        return self._configured

    async def persist(self, case_id):
        self.persisted.append(case_id)
        if self.error == "persist":
            raise RuntimeError("digest")

    async def request(self, case_id):
        self.requested.append(case_id)
        if self.error == "overflow":
            raise OverflowError("full")
        if self.error == "request":
            raise RuntimeError("down")


def _bounds_row(pair):
    return {"oldest": pair[0], "latest": pair[1]}


def _open_for_case(row):
    return (
        row["case_id"] is None
        and row["case_dismissed_at"] is None
        and row["case_skip_reason"] is None
    )


def _candidate(row):
    return _open_for_case(row) and (
        row["back_at"] is not None or row["status"] == "ended"
    )


def _install(create):
    import backend.library.mover_cases as module

    previous = module.create_case
    module.create_case = create
    return module, previous


def _restore(module, previous):
    module.create_case = previous


def _ready_bounds():
    return {
        "RIVER-USDT-SWAP": (BOTTOM - timedelta(hours=24), LATEST),
        "SOL-USDT-SWAP": (BOTTOM - timedelta(hours=24), LATEST),
        "WAIT-USDT-SWAP": (
            datetime(2026, 6, 1, tzinfo=UTC),
            datetime(2026, 6, 1, 9, tzinfo=UTC),
        ),
    }


def _scan_events():
    waiting = datetime(2026, 6, 1, tzinfo=UTC)
    return [
        event(
            1,
            waiting,
            symbol="WAIT-USDT-SWAP",
            low_at=waiting,
            peak_at=waiting + timedelta(hours=4),
            back_at=waiting + timedelta(hours=8),
            trough_at=waiting + timedelta(hours=8),
        ),
        event(2, datetime(2026, 11, 1, tzinfo=UTC)),
        event(
            4,
            datetime(2026, 12, 2, tzinfo=UTC),
            symbol="NOFALL-USDT-SWAP",
            status="ended",
            back_at=None,
            peak_price=100.0,
            trough_price=90.0,
            ended_at=END_BOTTOM,
        ),
    ]


async def test_scan_saves_the_oldest_ready_event_and_every_skip():
    seen = []

    async def create(db, spec, **kwargs):
        seen.append((spec, kwargs))
        for row in db.events:
            if row["id"] == kwargs["mover_event_id"]:
                row["case_id"] = "case-2"
        return {"id": "case-2"}

    db = FakeDB(_scan_events(), _ready_bounds())
    analyses = Analyses()
    db.queued = "case-2"
    module, previous = _install(create)
    try:
        result = await run_mover_cases(db, settings(), analyses, {})
        db.queued = None
        again = await run_mover_cases(db, settings(), analyses, {})
    finally:
        _restore(module, previous)
    assert result == {
        "created": 1,
        "skipped": 1,
        "analysed": 1,
        "pending_events": 1,
    }
    assert [row["case_id"] for row in db.events] == [None, "case-2", None]
    assert db.events[2]["case_skip_reason"] == "no_fall"
    assert len(seen) == 1
    spec, kwargs = seen[0]
    plan = plan_case(
        db.events[1],
        oldest=BOTTOM - timedelta(hours=24),
        latest=LATEST,
    )
    assert kwargs["mover_event_id"] == 2
    assert kwargs["source"] == "mover"
    assert kwargs["review"] == "pending"
    assert kwargs["fill_title"] is True
    assert kwargs["context"] == [BTC, ETH]
    assert spec["title"] == "待定"
    assert spec["tags"] == []
    assert spec["notes"] is None
    assert spec["window_start"] == plan["start"]
    assert spec["window_end"] == plan["end"]
    assert spec["bottom_at"] == plan["bottom"]
    assert spec["end_bottom_at"] == plan["end_bottom"]
    assert analyses.persisted == ["case-2"]
    assert analyses.requested == ["case-2"]
    assert "repeatable_read" in db.isolations
    assert any("statement_timeout = '30s'" in sql for sql in db.executes)
    assert any("statement_timeout = '8s'" in sql for sql in db.executes)
    assert again["created"] == 0
    assert again["skipped"] == 0
    assert analyses.persisted == ["case-2"]


async def test_validation_gives_up_after_three_failures():
    async def create(db, spec, **kwargs):
        raise CaseError("bounds", "开始时间早于最早保留分钟。")

    db = FakeDB([event(7, BOTTOM)], _ready_bounds())
    attempts = {}
    module, previous = _install(create)
    try:
        for count in (1, 2):
            result = await run_mover_cases(db, settings(), None, attempts)
            assert result["created"] == 0
            assert result["skipped"] == 0
            assert attempts == {7: count}
        result = await run_mover_cases(db, settings(), None, attempts)
    finally:
        _restore(module, previous)
    assert result["skipped"] == 1
    assert result["pending_events"] == 0
    assert attempts == {}
    assert db.events[0]["case_skip_reason"] == "bounds"


async def test_linked_and_timeout_do_not_spend_a_retry():
    async def linked(db, spec, **kwargs):
        raise CaseError("linked", "该异动已存入特征库。", 409)

    db = FakeDB([event(7, BOTTOM)], _ready_bounds())
    attempts = {}
    module, previous = _install(linked)
    try:
        for _ in range(3):
            result = await run_mover_cases(db, settings(), None, attempts)
            assert result["skipped"] == 0
        assert attempts == {}
        assert db.events[0]["case_skip_reason"] is None

        class QueryCanceledError(Exception):
            pass

        async def timeout(db, spec, **kwargs):
            raise QueryCanceledError("cancel")

        module.create_case = timeout
        result = await run_mover_cases(db, settings(), None, attempts)
    finally:
        _restore(module, previous)
    assert result["created"] == 0
    assert attempts == {}
    assert db.events[0]["case_skip_reason"] is None


async def test_a_locked_row_is_left_alone():
    called = False

    async def create(db, spec, **kwargs):
        nonlocal called
        called = True
        return {"id": "case"}

    db = FakeDB([event(7, BOTTOM)], _ready_bounds())
    db.held.add(7)
    module, previous = _install(create)
    try:
        result = await run_mover_cases(db, settings(), None, {})
    finally:
        _restore(module, previous)
    assert called is False
    assert result["created"] == 0
    assert result["skipped"] == 0
    assert db.events[0]["case_id"] is None
    assert db.events[0]["case_skip_reason"] is None


async def test_overflow_and_digest_errors_do_not_fail_the_run():
    async def create(db, spec, **kwargs):
        return {"id": "case-9"}

    db = FakeDB([event(9, BOTTOM)], _ready_bounds())
    db.queued = "case-9"
    overflow = Analyses(error="overflow")
    module, previous = _install(create)
    try:
        result = await run_mover_cases(db, settings(), overflow, {})
        assert result["created"] == 1
        assert result["analysed"] == 0
        assert overflow.requested == ["case-9"]
        db.events[0]["case_id"] = None
        quiet = Analyses(configured=False)
        db.queued = "case-9"
        result = await run_mover_cases(db, settings(), quiet, {})
        assert result["analysed"] == 0
        assert quiet.requested == []
        assert quiet.persisted == ["case-9"]
        db.events[0]["case_id"] = None
        broken = Analyses(error="persist")
        result = await run_mover_cases(db, settings(), broken, {})
    finally:
        _restore(module, previous)
    assert result["created"] == 1
    assert broken.persisted == ["case-9"]


async def test_too_long_is_skipped_without_a_create():
    called = False

    async def create(db, spec, **kwargs):
        nonlocal called
        called = True
        return {"id": "case"}

    bottom = datetime(2026, 1, 1, tzinfo=UTC)
    end_bottom = bottom + timedelta(hours=336)
    row = event(
        5,
        bottom,
        low_at=bottom,
        peak_at=bottom + timedelta(hours=1),
        back_at=end_bottom,
        trough_at=end_bottom,
    )
    db = FakeDB(
        [row],
        {"RIVER-USDT-SWAP": (bottom, end_bottom + timedelta(hours=12))},
    )
    module, previous = _install(create)
    try:
        first = await run_mover_cases(db, settings(), None, {})
        second = await run_mover_cases(db, settings(), None, {})
    finally:
        _restore(module, previous)
    assert called is False
    assert first["skipped"] == 1
    assert second["skipped"] == 0
    assert row["case_skip_reason"] == "too_long"


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.messages = []

    def emit(self, record):
        self.messages.append(record.getMessage())


async def test_skip_and_create_failure_logs_include_the_symbol():
    capture = _Capture()
    logger = logging.getLogger("backend.library.mover_cases")
    level = logger.level
    logger.setLevel(logging.INFO)
    logger.addHandler(capture)
    try:
        missed = event(
            4,
            END_BOTTOM,
            symbol="NOFALL-USDT-SWAP",
            status="ended",
            back_at=None,
            peak_price=100.0,
            trough_price=90.0,
            ended_at=END_BOTTOM,
        )
        await run_mover_cases(FakeDB([missed], {}), settings(), None, {})

        async def create(db, spec, **kwargs):
            raise CaseError("bounds", "开始时间早于最早保留分钟。")

        module, previous = _install(create)
        try:
            await run_mover_cases(
                FakeDB([event(7, BOTTOM)], _ready_bounds()),
                settings(),
                None,
                {},
            )
        finally:
            _restore(module, previous)
    finally:
        logger.removeHandler(capture)
        logger.setLevel(level)
    assert (
        "mover_cases skip event_id=4 symbol=NOFALL-USDT-SWAP reason=no_fall"
        in capture.messages
    )
    assert (
        "mover_cases create_failed event_id=7 symbol=RIVER-USDT-SWAP "
        "kind=bounds attempt=1"
    ) in capture.messages


async def test_tick_releases_the_connection_before_the_analysis_request():
    from backend.features.runtime import M2Runtime

    order = []

    class Pool:
        def __init__(self):
            self.held = False

        def acquire(self):
            pool = self

            class Hold:
                async def __aenter__(self):
                    order.append("acquire")
                    pool.held = True
                    return db

                async def __aexit__(self, exc_type, exc, tb):
                    pool.held = False
                    order.append("release")
                    return False

            return Hold()

    class Recording(Analyses):
        def __init__(self, pool):
            super().__init__()
            self.pool = pool

        async def request(self, case_id):
            order.append("request" if not self.pool.held else "request-held")
            await super().request(case_id)

    db = FakeDB([event(2, datetime(2026, 11, 1, tzinfo=UTC))], _ready_bounds())
    db.queued = "case-2"
    pool = Pool()
    analyses = Recording(pool)

    async def create(db, spec, **kwargs):
        return {"id": "case-2"}

    runtime = SimpleNamespace(
        stopping=False,
        settings=settings(),
        running=set(),
        pool=pool,
        case_analyses=analyses,
        mover_case_attempts={},
    )
    module, previous = _install(create)
    try:
        await M2Runtime.mover_cases_tick(runtime)
    finally:
        _restore(module, previous)
    assert order == ["acquire", "release", "request"]
    assert analyses.requested == ["case-2"]
    assert runtime.running == set()
