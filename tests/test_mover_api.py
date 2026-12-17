"""Case-library mover linking and verification that /api/movers routes are removed."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from backend.api.auth import current_user
from backend.api.dependencies import get_db
from backend.api.limiter import limiter
from backend.api.main import create_app
from backend.api.routes import library
from backend.config.settings import Settings

UTC = timezone.utc
SOL = "SOL-USDT-SWAP"


class FakeDB:
    def __init__(self, rows, *, mover_result="UPDATE 1", mover_row=None):
        self.rows = rows
        self.mover_result = mover_result
        self.mover_row = mover_row
        self.log = []
        self.oldest = datetime(2026, 11, 21, tzinfo=UTC)
        self.latest = self.oldest + timedelta(minutes=59)

    def is_in_transaction(self):
        return False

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
        if "FROM mover_events" in sql:
            return self.mover_row
        return {
            "id": args[0],
            "summary": "{}",
            "symbol": SOL,
            "source": "manual",
            "review": "kept",
        }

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
    assert "case_id IS NULL" in update[0]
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


def _clear_inprogress():
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


@pytest.fixture
def mover_client():
    _clear_inprogress()
    limiter.reset()
    app = create_app(
        Settings(_env_file=None, m2_scheduler_enabled=False, api_docs_enabled=True)
    )
    app.dependency_overrides[current_user] = lambda: {"sub": "operator"}
    db = FakeDB([])

    async def database():
        yield db

    app.dependency_overrides[get_db] = database
    try:
        yield TestClient(app), db
    finally:
        limiter.reset()
        _clear_inprogress()


def test_removed_movers_routes_return_404(mover_client):
    client, _ = mover_client
    for path in ("/api/movers", "/api/movers/summary", "/api/movers/1"):
        assert client.get(path).status_code == 404


def test_create_rejects_a_mover_that_already_has_a_case(mover_client):
    client, db = mover_client
    db.mover_result = "UPDATE 0"
    db.mover_row = {"case_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"}
    start = datetime(2026, 11, 21, tzinfo=UTC)
    response = client.post(
        "/api/library/cases",
        json={
            "symbol": SOL,
            "window_start": start.isoformat(),
            "window_end": (start + timedelta(minutes=60)).isoformat(),
            "bottom_at": (start + timedelta(minutes=1)).isoformat(),
            "top_at": (start + timedelta(minutes=2)).isoformat(),
            "end_bottom_at": (start + timedelta(minutes=3)).isoformat(),
            "title": "SOL 周期",
            "mover_event_id": 7,
        },
    )
    assert response.status_code == 409, response.text
    assert response.json()["error"]["message"] == "该异动已存入特征库。"
    assert not any("library_case_minutes" in sql for sql, _ in db.log)
