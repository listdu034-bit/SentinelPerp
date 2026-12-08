"""HTTP contracts for the case digest and analysis routes."""

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from backend.api.auth import current_user
from backend.api.dependencies import get_db
from backend.api.main import create_app
from backend.api.routes import library
from backend.config.settings import Settings
from backend.library.analysis import LOOKUP_DIGEST, TOUCH_DIGEST, UPSERT_DIGEST
from backend.library.digest import compute_case_digest, digest_key

START = datetime(2026, 11, 28, 14, tzinfo=timezone.utc)
CASE_ID = "11111111-1111-4111-8111-111111111111"


def case_row():
    return {
        "id": CASE_ID,
        "symbol": "ALLO-USDT-SWAP",
        "window_start": START,
        "window_end": START + timedelta(hours=24),
        "bottom_at": START + timedelta(hours=1),
        "top_at": START + timedelta(hours=3),
        "end_bottom_at": START + timedelta(hours=5),
        "title": "ALLO 周期",
        "tags": ["用户"],
        "notes": None,
        "context_symbols": ["BTC-USDT-SWAP"],
        "summary": json.dumps({"rise_pct": 0.2}),
        "created_at": START,
        "updated_at": START,
    }


class DB:
    def __init__(self):
        self.case = case_row()
        self.minutes = []
        self.analyses = []
        self.cases = []
        self.digest_rows = []
        self.stored = None
        self.calls = []
        self.skipped_no_fall = 0
        self.delete_result = "DELETE 1"

    @asynccontextmanager
    async def transaction(self, **kwargs):
        self.calls.append(("transaction", kwargs))
        yield

    async def execute(self, query, *args):
        self.calls.append((query, args))
        if query.lstrip().startswith("DELETE"):
            return self.delete_result
        return "UPDATE 1"

    async def fetchval(self, query, *args):
        self.calls.append((query, args))
        if "case_skip_reason" in query:
            return self.skipped_no_fall
        return 0

    async def fetchrow(self, query, *args):
        self.calls.append((query, args))
        if query == LOOKUP_DIGEST:
            return self.stored
        if "library_cases" in query:
            return self.case
        return None

    async def fetch(self, query, *args):
        self.calls.append((query, args))
        if "library_case_minutes" in query:
            return self.minutes
        if "library_case_analyses" in query and "LATERAL" not in query:
            return self.analyses
        if "library_case_digests" in query:
            if len(args) >= 2:
                wanted = set(zip(args[0], args[1], strict=True))
                return [
                    row
                    for row in self.digest_rows
                    if (row["case_id"], row.get("digest_key")) in wanted
                ]
            return self.digest_rows
        if "FROM library_cases" in query:
            return self.cases
        return []


def analysis_row(fingerprint, **changes):
    base = {
        "id": "22222222-2222-4222-8222-222222222222",
        "case_id": CASE_ID,
        "fingerprint": fingerprint,
        "status": "completed",
        "prompt_version": "case-v1",
        "provider": "deepseek",
        "model": "test-model",
        "result": {"driver": "leverage", "summary": "旧解读"},
        "error": None,
        "error_kind": None,
        "created_at": START,
        "duration_ms": 9,
        "input": {},
    }
    base.update(changes)
    return base


@pytest.fixture
def api():
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)
    app = create_app(
        Settings(_env_file=None, m2_scheduler_enabled=False, api_docs_enabled=True)
    )
    app.dependency_overrides[current_user] = lambda: {"sub": "operator"}
    db = DB()

    async def database():
        yield db

    app.dependency_overrides[get_db] = database
    service = SimpleNamespace(
        configured=lambda: True,
        persist=AsyncMock(),
        request=AsyncMock(
            return_value={"status": "pending", "cached": False, "driver": None}
        ),
    )
    client = TestClient(app)
    client.app.state.m2 = SimpleNamespace(case_analyses=service)
    yield client, db, service
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


def test_new_routes_require_auth_and_a_uuid(api):
    client, _, _ = api
    digest = f"/api/library/cases/{CASE_ID}/digest"
    analysis = f"/api/library/cases/{CASE_ID}/analysis"
    client.app.dependency_overrides.pop(current_user)
    for method, path in (
        ("GET", digest),
        ("GET", analysis),
        ("POST", analysis),
        ("GET", "/api/library/cases"),
    ):
        assert client.request(method, path).status_code == 401
    client.app.dependency_overrides[current_user] = lambda: {"sub": "operator"}
    assert client.get("/api/library/cases/not-a-uuid/digest").status_code == 422
    bad = client.post(analysis, params={"force": "maybe"})
    assert bad.status_code == 422
    assert "案例请求参数无效" in bad.json()["error"]["message"]


def test_digest_is_computed_and_stored_without_calling_the_model(api, monkeypatch):
    client, db, service = api
    seen = []

    async def to_thread(fn, /, *args, **kwargs):
        seen.append((fn, args[1] if len(args) > 1 else None))
        return fn(*args, **kwargs)

    monkeypatch.setattr(asyncio, "to_thread", to_thread)
    response = client.get(f"/api/library/cases/{CASE_ID}/digest")
    assert response.status_code == 200, response.text
    body = response.json()
    assert set(body["phases"]) == {"pre", "rise", "fall", "launch", "after"}
    assert "metrics" in body["phases"]["rise"]
    assert body["tags"] == []
    assert body["tags_version"] == "case-tags-v1"
    assert isinstance(body["hourly"], list) and body["hourly"]
    assert len(body["fingerprint"]) == 64
    assert any(query == UPSERT_DIGEST for query, _args in db.calls)
    assert [fn for fn, _rows in seen] == [compute_case_digest]
    assert seen[0][1] == []
    service.request.assert_not_awaited()
    service.persist.assert_not_awaited()


def test_stored_digest_skips_compute_on_read(api, monkeypatch):
    client, db, service = api
    digest = {
        "fingerprint": "ab" * 32,
        "tags_version": "case-tags-v1",
        "tags": ["持仓随涨大增"],
        "symbol": "ALLO-USDT-SWAP",
        "phases": {},
        "hourly": [],
        "markers": {},
    }
    db.stored = {"digest": digest}

    def fail(*_args, **_kwargs):
        raise AssertionError("compute should not run")

    monkeypatch.setattr(asyncio, "to_thread", fail)
    response = client.get(f"/api/library/cases/{CASE_ID}/digest")
    assert response.status_code == 200, response.text
    assert response.json()["fingerprint"] == digest["fingerprint"]
    assert response.json()["tags"] == ["持仓随涨大增"]
    assert not any("library_case_minutes" in query for query, _args in db.calls)
    assert not any(query == UPSERT_DIGEST for query, _args in db.calls)
    assert not any(query == TOUCH_DIGEST for query, _args in db.calls)
    db.calls.clear()
    db.analyses = [analysis_row(digest["fingerprint"])]
    current = client.get(f"/api/library/cases/{CASE_ID}/analysis").json()
    assert current["analysis"]["stale"] is False
    assert current["fingerprint"] == digest["fingerprint"]
    assert not any("library_case_minutes" in query for query, _args in db.calls)
    assert not any(query == TOUCH_DIGEST for query, _args in db.calls)
    service.request.assert_not_awaited()


def test_analysis_read_reports_none_stale_and_current(api):
    client, db, service = api
    path = f"/api/library/cases/{CASE_ID}/analysis"
    empty = client.get(path)
    assert empty.status_code == 200, empty.text
    assert empty.json()["analysis"] is None
    assert empty.json()["configured"] is True
    fingerprint = empty.json()["fingerprint"]
    db.analyses = [analysis_row("other-fingerprint")]
    stale = client.get(path).json()
    assert stale["analysis"]["stale"] is True
    assert stale["analysis"]["driver"] == "leverage"
    assert stale["analysis"]["status"] == "completed"
    db.analyses = [analysis_row(fingerprint)]
    current = client.get(path).json()
    assert current["analysis"]["stale"] is False
    assert current["fingerprint"] == fingerprint
    service.configured = lambda: False
    db.analyses = []
    unconfigured = client.get(path)
    assert unconfigured.status_code == 200
    assert unconfigured.json()["configured"] is False
    service.request.assert_not_awaited()


def test_failed_row_returns_its_error_and_post_reenqueues(api):
    client, db, service = api
    path = f"/api/library/cases/{CASE_ID}/analysis"
    fingerprint = client.get(path).json()["fingerprint"]
    reason = "AI 账户余额不足，请充值后重试。"
    db.analyses = [
        analysis_row(
            fingerprint,
            status="failed",
            result=None,
            error=reason,
            error_kind="provider_error",
            prompt_version="case-v1",
        )
    ]
    body = client.get(path).json()
    assert body["analysis"]["status"] == "failed"
    assert body["analysis"]["error"] == reason
    assert body["analysis"]["error_kind"] == "provider_error"
    assert body["analysis"]["prompt_version"] == "case-v1"
    service.request.return_value = {
        "status": "pending",
        "cached": False,
        "driver": None,
    }
    posted = client.post(path)
    assert posted.status_code == 202
    assert posted.json()["status"] == "pending"
    assert service.request.await_args.kwargs["force"] is False


def test_post_parses_force_and_maps_queue_and_config_errors(api):
    client, db, service = api
    path = f"/api/library/cases/{CASE_ID}/analysis"
    pending = client.post(path)
    assert pending.status_code == 202
    assert pending.json()["status"] == "pending"
    assert service.request.await_args.kwargs["force"] is False
    service.request.return_value = {
        "status": "completed",
        "cached": True,
        "driver": "leverage",
    }
    forced = client.post(path, params={"force": "true"})
    assert forced.status_code == 200
    assert service.request.await_args.kwargs["force"] is True
    explicit = client.post(path, params={"force": "false"})
    assert explicit.status_code == 200
    assert service.request.await_args.kwargs["force"] is False
    service.request.side_effect = OverflowError("full")
    blocked = client.post(path)
    assert blocked.status_code == 429
    assert blocked.json()["error"]["message"] == "分析队列已满或正在关闭"
    service.configured = lambda: False
    missing = client.post(path)
    assert missing.status_code == 503
    assert missing.json()["error"]["message"] == "AI 服务未配置"
    client.app.state.m2 = SimpleNamespace()
    service.configured = lambda: True
    assert client.post(path).status_code == 503
    db.case = None
    client.app.state.m2 = SimpleNamespace(case_analyses=service)
    assert client.post(path).status_code == 404


def test_case_list_adds_judgement_and_keeps_user_tags(api):
    client, db, _service = api
    row = case_row()
    db.cases = [row]
    db.digest_rows = [
        {
            "case_id": CASE_ID,
            "digest_key": digest_key(row),
            "fingerprint": "fp",
            "tags_version": "case-tags-v1",
            "tags": [{"tag": "持仓随涨大增"}, {"tag": "上涨放量"}],
            "created_at": START,
        }
    ]
    db.analyses = [
        {
            "case_id": CASE_ID,
            "id": "22222222-2222-4222-8222-222222222222",
            "status": "running",
            "fingerprint": "fp",
            "result": None,
            "created_at": START,
        }
    ]
    response = client.get("/api/library/cases")
    assert response.status_code == 200, response.text
    item = response.json()["cases"][0]
    assert item["tags"] == ["用户"]
    assert item["rule_tags"] == ["持仓随涨大增", "上涨放量"]
    assert item["analysis_status"] == "running"
    assert item["driver"] is None
    assert "digest_json" not in item


def test_list_keeps_the_digest_when_markers_return_to_an_earlier_value(api):
    client, db, _service = api
    current = case_row()
    earlier = {**current, "top_at": current["top_at"] - timedelta(minutes=30)}
    key_a = digest_key(current)
    key_b = digest_key(earlier)
    assert key_a != key_b
    db.cases = [current]
    db.digest_rows = [
        {
            "case_id": CASE_ID,
            "digest_key": key_a,
            "fingerprint": "a" * 64,
            "tags_version": "case-tags-v1",
            "tags": ["标记A"],
            "created_at": START,
        },
        {
            "case_id": CASE_ID,
            "digest_key": key_b,
            "fingerprint": "b" * 64,
            "tags_version": "case-tags-v1",
            "tags": ["标记B"],
            "created_at": START + timedelta(hours=2),
        },
    ]
    db.analyses = [
        {
            "case_id": CASE_ID,
            "id": "22222222-2222-4222-8222-222222222222",
            "status": "completed",
            "fingerprint": "a" * 64,
            "result": {"driver": "leverage"},
            "created_at": START,
        }
    ]
    item = client.get("/api/library/cases").json()["cases"][0]
    asked = [args for query, args in db.calls if query == library.DIGESTS_SQL]
    assert asked[-1][0] == [CASE_ID]
    assert asked[-1][1] == [key_a]
    assert item["rule_tags"] == ["标记A"]
    assert item["analysis_status"] == "completed"
    assert item["driver"] == "leverage"
    assert item["tags"] == ["用户"]
    db.digest_rows = [
        {
            "case_id": CASE_ID,
            "digest_key": key_b,
            "fingerprint": "b" * 64,
            "tags_version": "case-tags-v1",
            "tags": ["标记B"],
            "created_at": START,
        }
    ]
    db.analyses = []
    missing = client.get("/api/library/cases").json()["cases"][0]
    assert missing["rule_tags"] == []
    assert missing["analysis_status"] == "none"


def test_list_digest_query_does_not_select_the_digest_column():
    select = library.DIGESTS_SQL.split("FROM", 1)[0]
    assert "digest->'tags'" in select
    assert "digest" not in select.replace("digest->'tags'", "")
    assert "unnest($1::uuid[],$2::text[])" in library.DIGESTS_SQL


def test_list_computes_a_missing_digest_inside_a_short_transaction(api, monkeypatch):
    client, db, _service = api
    row = case_row()
    db.cases = [row]
    db.analyses = [
        {
            "case_id": CASE_ID,
            "id": "22222222-2222-4222-8222-222222222222",
            "status": "completed",
            "fingerprint": "fp",
            "result": {"driver": "leverage"},
            "created_at": START,
        }
    ]
    calls = []

    async def fake_ensure(pool, case, rows=None, *, refresh=False):
        del pool, rows, refresh
        calls.append(case["id"])
        return {
            "fingerprint": "fp",
            "tags_version": "case-tags-v1",
            "tags": [{"tag": "持仓随涨大增"}],
        }

    monkeypatch.setattr(library, "ensure_digest", fake_ensure)
    item = client.get("/api/library/cases").json()["cases"][0]
    assert item["analysis_status"] == "completed"
    assert item["driver"] == "leverage"
    assert item["rule_tags"] == ["持仓随涨大增"]
    assert item["tags"] == ["用户"]
    assert calls == [CASE_ID]
    assert ("transaction", {"isolation": "repeatable_read"}) in db.calls
    assert any(
        query == "SET LOCAL statement_timeout = '8s'" for query, _args in db.calls
    )


def test_list_digest_failure_marks_that_case_unknown(api, monkeypatch, caplog):
    client, db, _service = api
    good = case_row()
    bad_id = "33333333-3333-4333-8333-333333333333"
    bad = {**good, "id": bad_id, "title": "BILL 周期"}
    db.cases = [bad, good]
    db.digest_rows = [
        {
            "case_id": CASE_ID,
            "digest_key": digest_key(good),
            "fingerprint": "fp",
            "tags_version": "case-tags-v1",
            "tags": [{"tag": "持仓随涨大增"}],
            "created_at": START,
        }
    ]
    db.analyses = [
        {
            "case_id": CASE_ID,
            "id": "22222222-2222-4222-8222-222222222222",
            "status": "completed",
            "fingerprint": "fp",
            "result": {"driver": "leverage"},
            "created_at": START,
        },
        {
            "case_id": bad_id,
            "id": "44444444-4444-4444-8444-444444444444",
            "status": "completed",
            "fingerprint": "other",
            "result": {"driver": "short_squeeze"},
            "created_at": START,
        },
    ]

    async def explode(pool, case, rows=None, *, refresh=False):
        del pool, case, rows, refresh
        raise RuntimeError("digest failed")

    monkeypatch.setattr(library, "ensure_digest", explode)
    body = client.get("/api/library/cases").json()["cases"]
    by_id = {item["id"]: item for item in body}
    assert by_id[CASE_ID]["analysis_status"] == "completed"
    assert by_id[CASE_ID]["driver"] == "leverage"
    assert by_id[CASE_ID]["rule_tags"] == ["持仓随涨大增"]
    assert by_id[bad_id]["analysis_status"] == "unknown"
    assert by_id[bad_id]["driver"] == "short_squeeze"
    assert by_id[bad_id]["rule_tags"] == []
    assert by_id[bad_id]["tags"] == ["用户"]
    assert (
        f"case_list_digest_failed case_id={bad_id} exc_type=RuntimeError" in caplog.text
    )


def test_list_item_marks_a_different_fingerprint_or_tag_version_stale():
    row = {
        "id": CASE_ID,
        "summary": "{}",
        "tags": ["用户"],
        "digest_tags": ["起涨前持仓先增"],
        "digest_fingerprint": "fp",
        "digest_tags_version": "case-tags-v1",
        "analysis_row_status": "completed",
        "analysis_fingerprint": "old",
        "analysis_result": {"driver": "unclear"},
    }
    stale = library.list_item(row)
    assert stale["analysis_status"] == "stale"
    assert stale["driver"] == "unclear"
    assert stale["rule_tags"] == ["起涨前持仓先增"]
    assert stale["tags"] == ["用户"]
    row["analysis_fingerprint"] = "fp"
    row["digest_tags_version"] = "case-tags-v0"
    assert library.list_item(row)["analysis_status"] == "stale"
    row["analysis_row_status"] = None
    assert library.list_item(row)["analysis_status"] == "none"
    missing = {
        "id": CASE_ID,
        "summary": "{}",
        "tags": ["用户"],
        "digest_failed": True,
        "analysis_row_status": "completed",
        "analysis_fingerprint": "old",
        "analysis_result": {"driver": "leverage"},
    }
    unknown = library.list_item(missing)
    assert unknown["analysis_status"] == "unknown"
    assert unknown["driver"] == "leverage"
    assert unknown["rule_tags"] == []
    assert unknown["tags"] == ["用户"]
    assert "digest_failed" not in unknown


def test_mover_without_an_analysis_is_queued():
    row = {
        "id": CASE_ID,
        "summary": "{}",
        "tags": [],
        "source": "mover",
        "digest_fingerprint": "fp",
        "digest_tags_version": "case-tags-v1",
        "digest_tags": [],
        "analysis_row_status": None,
    }
    assert library.list_item(row)["analysis_status"] == "queued"
    row["digest_failed"] = True
    row["digest_fingerprint"] = None
    assert library.list_item(row)["analysis_status"] == "unknown"


def test_list_returns_skipped_moves_and_a_queued_case(api):
    client, db, _service = api
    row = {
        **case_row(),
        "source": "mover",
        "review": "pending",
        "mover_event_id": 7,
        "back_at": START,
    }
    db.cases = [row]
    db.skipped_no_fall = 2
    db.digest_rows = [
        {
            "case_id": CASE_ID,
            "digest_key": digest_key(row),
            "fingerprint": "fp",
            "tags_version": "case-tags-v1",
            "tags": [],
            "created_at": START,
        }
    ]
    body = client.get("/api/library/cases").json()
    assert body["skipped_no_fall"] == 2
    item = body["cases"][0]
    assert item["source"] == "mover"
    assert item["review"] == "pending"
    assert item["mover_event_id"] == 7
    assert item["analysis_status"] == "queued"
    db.cases = []
    empty = client.get("/api/library/cases").json()
    assert empty == {"cases": [], "skipped_no_fall": 2}


def test_patch_keeps_a_case_and_delete_marks_the_mover(api):
    client, db, _service = api
    db.case = {**case_row(), "source": "mover", "review": "pending"}
    pending = client.patch(
        f"/api/library/cases/{CASE_ID}",
        json={"review": "pending"},
    )
    assert pending.status_code == 422
    kept = client.patch(
        f"/api/library/cases/{CASE_ID}",
        json={"review": "kept"},
    )
    assert kept.status_code == 200, kept.text
    review_update = next(
        item
        for item in db.calls
        if "UPDATE library_cases" in item[0] and "review=$9" in item[0]
    )
    assert review_update[1][-1] == "kept"
    titled = client.patch(
        f"/api/library/cases/{CASE_ID}",
        json={"title": "新的标题"},
    )
    assert titled.status_code == 200, titled.text
    title_update = next(
        item for item in reversed(db.calls) if "UPDATE library_cases" in item[0]
    )
    assert title_update[1][1] == "新的标题"
    assert title_update[1][-1] == "kept"
    removed = client.delete(f"/api/library/cases/{CASE_ID}")
    assert removed.status_code == 204
    statements = [query for query, _args in db.calls]
    dismiss = next(
        i for i, query in enumerate(statements) if "case_dismissed_at" in query
    )
    delete = next(
        i for i, query in enumerate(statements) if query.lstrip().startswith("DELETE")
    )
    assert dismiss < delete
    db.delete_result = "DELETE 0"
    missing = client.delete(f"/api/library/cases/{CASE_ID}")
    assert missing.status_code == 404


def _request(service):
    runtime = SimpleNamespace(case_analyses=service)
    state = SimpleNamespace(m2=runtime)
    return SimpleNamespace(app=SimpleNamespace(state=state))


async def test_save_hook_persists_without_waiting_for_the_model(caplog):
    service = SimpleNamespace(
        persist=AsyncMock(),
        request=AsyncMock(side_effect=OverflowError("secret-queue")),
        configured=lambda: True,
    )
    await library.remember_case(_request(service), CASE_ID, enqueue=True)
    service.persist.assert_awaited_once()
    service.request.assert_awaited_once()
    assert service.request.await_args.kwargs["digest"] is service.persist.return_value
    assert "secret-queue" not in caplog.text
    assert "OverflowError" in caplog.text
    service.configured = lambda: False
    service.request.reset_mock()
    await library.remember_case(_request(service), CASE_ID, enqueue=True)
    service.request.assert_not_awaited()
    service.configured = lambda: True
    service.persist.reset_mock()
    service.request.reset_mock()
    await library.remember_case(_request(service), CASE_ID, enqueue=False)
    service.persist.assert_not_awaited()
    service.request.assert_not_awaited()
    await library.remember_case(None, CASE_ID, enqueue=True)
