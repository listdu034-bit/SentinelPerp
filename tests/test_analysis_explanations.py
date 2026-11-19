"""Archive lifecycle and provider parameters, entirely in memory."""

import asyncio
import json
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
from langchain_core.runnables import RunnableLambda
from pydantic import SecretStr, ValidationError
from test_rolling_features import SYMBOL, T

from backend.analysis import explain, service
from backend.analysis.snapshot import AnalysisSnapshot, chart_quality


def snapshot():
    series, quality = chart_quality([], T)
    return AnalysisSnapshot(
        symbol=SYMBOL,
        time=T,
        rules_version="v1",
        rules=[],
        series=series,
        quality=quality,
        fingerprint="abc",
    )


def archived(**changes):
    return (
        dict(
            id=uuid4(),
            symbol=SYMBOL,
            time=T,
            rules_version="v1",
            prompt_version=explain.PROMPT_VERSION,
            provider="deepseek",
            model="test-model",
            fingerprint="abc",
            status="pending",
            input=snapshot().model_dump(mode="json"),
            result=None,
            error=None,
            owner_id=None,
            lease_expires_at=None,
            live_lease=False,
            created_at=T,
            updated_at=T,
        )
        | changes
    )


def settings(provider="deepseek"):
    config = SimpleNamespace(
        provider=provider,
        model="test-model",
        api_key=SecretStr("fake-key"),
        base_url="https://example.invalid",
    )
    return SimpleNamespace(
        ai_config=lambda: config,
        analysis_queue_size=10,
        ai_timeout_seconds=10,
    )


def output():
    return explain.Explanation(
        paragraphs=["规则结论保持不变。", "仅引用输入数据。"], data_gaps=[]
    )


class MemoryPool:
    """Minimal atomic SQL contract; no connection to any database."""

    def __init__(self, rows=()):
        self.rows = {r["id"]: r.copy() for r in rows}
        self.calls = []

    def acquire(self):
        return nullcontext(self)

    async def fetchrow(self, query, *args):
        self.calls.append((query, args))
        if query == explain.LOOKUP:
            names = (
                "symbol",
                "time",
                "fingerprint",
                "prompt_version",
                "provider",
                "model",
            )
            row = next(
                (r for r in self.rows.values() if tuple(r[k] for k in names) == args),
                None,
            )
        elif query == explain.INSERT:
            task_id, *key, version, payload = args
            names = (
                "symbol",
                "time",
                "fingerprint",
                "prompt_version",
                "provider",
                "model",
            )
            if any(
                tuple(r[k] for k in names) == tuple(key) for r in self.rows.values()
            ):
                return None
            row = archived(
                id=task_id,
                **dict(zip(names, key)),
                rules_version=version,
                input=json.loads(payload),
            )
            self.rows[task_id] = row
        else:
            row = self.rows.get(args[0])
            if query == explain.CLAIM:
                if not row or row["status"] not in {"pending", "running"}:
                    return None
                if row["live_lease"]:
                    return None
                row.update(status="running", owner_id=args[1], live_lease=True)
            elif query == explain.RESET:
                if not row or not (
                    row["status"] == "failed"
                    or row["status"] == "running"
                    and not row["live_lease"]
                ):
                    return None
                row.update(
                    status="pending",
                    owner_id=None,
                    live_lease=False,
                    error=None,
                    result=None,
                )
        return row.copy() if row else None

    async def fetch(self, query, *args):
        if query == explain.RECOVER:
            return [
                r.copy()
                for r in self.rows.values()
                if r["status"] in {"pending", "running"} and not r["live_lease"]
            ][: args[0]]
        return list(self.rows.values())[: args[0]]

    async def execute(self, query, task_id, payload, owner):
        self.calls.append((query, (task_id, payload, owner)))
        row = self.rows[task_id]
        if row["owner_id"] != owner:
            return
        if "status='completed'" in query:
            row.update(status="completed", result=json.loads(payload), error=None)
        else:
            row.update(status="failed", error=payload)
        row["live_lease"] = False


@pytest.fixture
def snapshot_mock(monkeypatch):
    build = AsyncMock(return_value=snapshot())
    monkeypatch.setattr(explain, "build_snapshot", build)
    return build


async def drain(owner):
    while owner.jobs:
        await asyncio.gather(*list(owner.jobs))


async def test_cache_hit_never_calls_provider(snapshot_mock):
    row = archived(status="completed", result=output().model_dump())
    provider = AsyncMock()
    owner = explain.ExplanationService(
        MemoryPool([row]), settings(), asyncio.Semaphore(1), provider
    )
    result = await owner.request(SYMBOL, T)
    assert result.cached and result.id == row["id"]
    provider.assert_not_awaited()
    assert "input" not in result.model_dump(exclude_unset=True)
    await owner.close()


@pytest.mark.parametrize("status", ["failed", "running", "pending"])
async def test_retry_and_expired_lease_recovery(snapshot_mock, status):
    row = archived(status=status, error="old error")
    pool = MemoryPool([row])
    provider = AsyncMock(return_value=output())
    owner = explain.ExplanationService(pool, settings(), asyncio.Semaphore(1), provider)
    if status == "running":
        await owner.recover_once()
    else:
        result = await owner.request(SYMBOL, T)
        assert result.status == "pending" and not result.cached
    await drain(owner)
    assert pool.rows[row["id"]]["status"] == "completed"
    provider.assert_awaited_once_with(settings().ai_config(), row["input"], 10)
    claim = next(q for q, _ in pool.calls if q == explain.CLAIM)
    assert "lease_expires_at<=now()" in claim
    assert "owner_id=$3" in pool.calls[-1][0]
    await owner.close()


async def test_live_lease_dedup_and_two_instances_claim_once(snapshot_mock):
    row = archived(status="running", live_lease=True)
    pool = MemoryPool([row])
    provider = AsyncMock(return_value=output())
    one = explain.ExplanationService(pool, settings(), asyncio.Semaphore(1), provider)
    assert (await one.request(SYMBOL, T)).status == "running"
    provider.assert_not_awaited()
    pool.rows[row["id"]].update(status="pending", live_lease=False)
    two = explain.ExplanationService(pool, settings(), one.semaphore, provider)
    await asyncio.gather(one._run(row["id"]), two._run(row["id"]))
    assert provider.await_count == 1
    await one.close()
    await two.close()


async def test_unique_key_versions_and_concurrent_insert(snapshot_mock, monkeypatch):
    pool = MemoryPool()
    config = settings()
    provider = AsyncMock(return_value=output())
    owner = explain.ExplanationService(pool, config, asyncio.Semaphore(1), provider)
    rows = await asyncio.gather(owner.request(SYMBOL, T), owner.request(SYMBOL, T))
    await drain(owner)
    assert rows[0].id == rows[1].id and len(pool.rows) == 1
    snapshot_mock.return_value = snapshot().model_copy(update={"fingerprint": "def"})
    await owner.request(SYMBOL, T)
    await drain(owner)
    monkeypatch.setattr(explain, "PROMPT_VERSION", "v4")
    await owner.request(SYMBOL, T)
    await drain(owner)
    config.ai_config().model = "another-model"
    await owner.request(SYMBOL, T)
    await drain(owner)
    assert len(pool.rows) == 4 and provider.await_count == 4
    await owner.close()


async def test_failure_is_generic_and_input_is_explicit(snapshot_mock):
    row = archived(
        input=snapshot().model_dump(mode="json")
        | {
            "rules": [{"verdict": "TRIGGERED"}, {"verdict": "INSUFFICIENT"}],
        }
    )
    pool = MemoryPool([row])
    provider = AsyncMock(side_effect=RuntimeError("secret fake-key provider body"))
    owner = explain.ExplanationService(pool, settings(), asyncio.Semaphore(1), provider)
    await owner._run(row["id"])
    result = await owner.get(row["id"], True)
    assert result.error == "AI 解读失败，请重试"
    assert result.triggered_count == result.insufficient_count == 1
    assert result.input == row["input"]
    recent = (await owner.recent(20))[0].model_dump(exclude_unset=True)
    assert "input" not in recent and "owner_id" not in recent
    await owner.close()


@pytest.mark.parametrize("provider", ["openai", "deepseek"])
async def test_constructed_chat_temperature_and_thinking(monkeypatch, provider):
    model = Mock()
    seen = []

    async def invoke(prompt):
        seen.append(prompt)
        return output()

    model.with_structured_output.return_value = RunnableLambda(invoke)
    constructor = Mock(return_value=model)
    monkeypatch.setattr(service, "ChatOpenAI", constructor)
    original = httpx.AsyncClient

    def forbidden(request):
        raise AssertionError("No AI provider call allowed")

    monkeypatch.setattr(
        service.httpx,
        "AsyncClient",
        lambda **kw: original(transport=httpx.MockTransport(forbidden), **kw),
    )
    data = snapshot().model_dump(mode="json")
    await explain.generate(settings(provider).ai_config(), data, 5)
    kwargs = constructor.call_args.kwargs
    assert kwargs["temperature"] == 0
    assert kwargs["http_async_client"].is_closed
    if provider == "deepseek":
        assert kwargs["extra_body"] == {"thinking": {"type": "disabled"}}
        model.with_structured_output.assert_called_once_with(
            explain.Explanation, method="json_mode"
        )
    else:
        assert "extra_body" not in kwargs
        model.with_structured_output.assert_called_once_with(explain.Explanation)
    system = seen[0].messages[0].content
    if provider == "deepseek":
        assert system == explain.DEEPSEEK_PROMPT.format_messages(snapshot="")[0].content
        assert '只输出一个 JSON 对象，格式：{"paragraphs": ["段落", ...], ' in system
        assert '"data_gaps": ["缺口", ...]}。' in system
        assert "{{" not in system and "}}" not in system
    else:
        assert system == explain.PROMPT.format_messages(snapshot="")[0].content
        assert "只输出一个 JSON 对象" not in system
    assert "请使用简体中文回答" in system
    assert explain.PROMPT_VERSION == "v3"
    assert seen[0].messages[1].content == explain.canonical(data)


async def test_claude_forced_tool_and_temperature(monkeypatch):
    bodies = []

    def respond(request):
        bodies.append(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "content": [
                    {
                        "type": "tool_use",
                        "name": "explanation",
                        "input": output().model_dump(),
                    }
                ]
            },
        )

    original = httpx.AsyncClient
    monkeypatch.setattr(
        service.httpx,
        "AsyncClient",
        lambda **kw: original(transport=httpx.MockTransport(respond), **kw),
    )
    assert await explain.generate(settings("claude").ai_config(), {}, 5) == output()
    assert bodies[0]["system"] == explain.PROMPT.format_messages(snapshot="")[0].content
    assert bodies[0]["temperature"] == 0
    assert bodies[0]["tool_choice"] == {"type": "tool", "name": "explanation"}


@pytest.mark.parametrize(
    "change",
    [
        {"paragraphs": []},
        {"paragraphs": ["x"] * 5},
        {"paragraphs": ["x" * 601]},
        {"data_gaps": ["x"] * 7},
        {"data_gaps": ["x" * 301]},
        {"verdict": "TRIGGERED"},
    ],
)
def test_output_is_bounded_and_cannot_change_verdict(change):
    with pytest.raises(ValidationError):
        explain.Explanation.model_validate(output().model_dump() | change)


def test_migration_plain_table_unique_key_and_init_mirror():
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    migration = (root / "scripts/migrate_analysis_explanations.sql").read_text()
    rollback = (root / "scripts/rollback_analysis_explanations.sql").read_text()
    init = (root / "scripts/init_db.sql").read_text()
    definition = migration.split("CREATE TABLE", 1)[1].split("COMMIT;")[0]
    assert "CREATE TABLE" + definition in init
    assert "create_hypertable" not in migration
    assert (
        "UNIQUE(symbol, time, fingerprint, prompt_version, provider, model)"
        in migration
    )
    assert "analysis_explanations(created_at DESC)" in migration
    assert "DROP TABLE IF EXISTS analysis_explanations" in rollback


@pytest.mark.parametrize("changed", ["provider", "prompt"])
async def test_recovery_never_uses_changed_provider_or_prompt(changed):
    row = archived(status="running")
    if changed == "provider":
        row["model"] = "old-model"
    else:
        row["prompt_version"] = "old-prompt"
    pool = MemoryPool([row])
    provider = AsyncMock(return_value=output())
    owner = explain.ExplanationService(pool, settings(), asyncio.Semaphore(1), provider)
    await owner.recover_once()
    await drain(owner)
    assert pool.rows[row["id"]]["status"] == "failed"
    provider.assert_not_awaited()
    await owner.close()


async def test_shutdown_cancels_workers_and_preserves_generic_failure():
    row = archived()
    entered = asyncio.Event()

    async def blocked(*args):
        entered.set()
        await asyncio.Future()

    pool = MemoryPool([row])
    owner = explain.ExplanationService(pool, settings(), asyncio.Semaphore(1), blocked)
    owner._launch(row["id"])
    await entered.wait()
    await owner.close()
    assert pool.rows[row["id"]]["status"] == "failed"
    assert not owner.jobs and not owner.task_ids


async def test_queue_bound_and_unconfigured_are_explicit(snapshot_mock):
    config = settings()
    owner = explain.ExplanationService(MemoryPool(), config, asyncio.Semaphore(1))
    owner.accepting = False
    with pytest.raises(OverflowError):
        await owner.request(SYMBOL, T)
    config.ai_config = lambda: None
    with pytest.raises(RuntimeError, match="AI 服务未配置"):
        await owner.request(SYMBOL, T)
    snapshot_mock.assert_not_awaited()


def invalid_provider_output(kind):
    if kind == "none":
        return None
    if kind == "invalid":
        return {"paragraphs": [], "data_gaps": []}
    if kind == "parser":
        return explain.OutputParserException("secret-provider-body")
    try:
        explain.Explanation.model_validate({"paragraphs": "secret-provider-body"})
    except ValidationError as error:
        return error


@pytest.mark.parametrize("kind", ["none", "invalid", "validation", "parser"])
async def test_invalid_output_then_success_retries_exact_input_once(kind, caplog):
    row = archived()
    pool = MemoryPool([row])
    config = settings()
    provider = AsyncMock(side_effect=[invalid_provider_output(kind), output()])
    owner = explain.ExplanationService(pool, config, asyncio.Semaphore(1), provider)
    await owner._run(row["id"])
    assert pool.rows[row["id"]]["status"] == "completed"
    assert pool.rows[row["id"]]["result"] == output().model_dump()
    assert provider.await_count == 2
    assert provider.await_args_list[0] == provider.await_args_list[1]
    assert provider.await_args_list[0].args == (config.ai_config(), row["input"], 10)
    assert "Explanation validation attempt 1 failed" in caplog.text
    assert "secret-provider-body" not in caplog.text
    await owner.close()


@pytest.mark.parametrize("kind", ["none", "invalid", "validation", "parser"])
async def test_two_invalid_outputs_fail_after_exactly_two_calls(kind, caplog):
    row = archived()
    pool = MemoryPool([row])
    provider = AsyncMock(
        side_effect=[
            invalid_provider_output(kind),
            invalid_provider_output(kind),
        ]
    )
    owner = explain.ExplanationService(pool, settings(), asyncio.Semaphore(1), provider)
    await owner._run(row["id"])
    stored = pool.rows[row["id"]]
    assert stored["status"] == "failed" and stored["result"] is None
    assert stored["error"] == "AI 解读失败，请重试"
    assert provider.await_count == 2
    assert provider.await_args_list[0] == provider.await_args_list[1]
    assert "Explanation validation attempt 2 failed" in caplog.text
    assert "secret-provider-body" not in caplog.text
    assert "secret-provider-body" not in stored["error"]
    await owner.close()


async def test_transport_failure_is_not_an_output_validation_retry(caplog):
    row = archived()
    pool = MemoryPool([row])
    provider = AsyncMock(side_effect=RuntimeError("secret-provider-body"))
    owner = explain.ExplanationService(pool, settings(), asyncio.Semaphore(1), provider)
    await owner._run(row["id"])
    provider.assert_awaited_once()
    assert pool.rows[row["id"]]["status"] == "failed"
    assert "secret-provider-body" not in caplog.text
    await owner.close()
