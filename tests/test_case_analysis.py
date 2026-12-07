"""Case narrative schema, evidence, lease and idempotent enqueue. No database."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
from langchain_core.exceptions import OutputParserException
from langchain_core.runnables import RunnableLambda
from openai import APIConnectionError, APIStatusError, APITimeoutError
from pydantic import SecretStr, ValidationError

from backend.analysis import explain
from backend.analysis import service as ai_service
from backend.analysis.provider_errors import classify_provider
from backend.library import analysis

START = datetime(2026, 11, 28, 14, tzinfo=timezone.utc)
NOW = datetime(2026, 12, 5, 7, tzinfo=timezone.utc)
CASE_ID = uuid4()
SECRET = "secret-provider-body"


def at(minutes):
    return START + timedelta(minutes=minutes)


def case_row():
    return {
        "id": CASE_ID,
        "symbol": "ALLO-USDT-SWAP",
        "window_start": START,
        "window_end": at(24 * 60),
        "bottom_at": at(60),
        "top_at": at(180),
        "end_bottom_at": at(300),
        "context_symbols": ["BTC-USDT-SWAP"],
    }


def minute(offset, **fields):
    base = {
        "time": at(offset),
        "symbol": "ALLO-USDT-SWAP",
        "price_close": None,
        "oi_usd": None,
        "oi_status": None,
        "funding_rate": None,
        "funding_status": None,
        "delta_usd": None,
        "volume_usd": None,
        "trade_status": None,
        "basis_mark_index_bps": None,
        "basis_status": None,
        "obi_10bps": None,
        "obi_10bps_status": None,
        "long_liq_usd": None,
        "short_liq_usd": None,
        "liq_status": None,
        "account_ls_ratio": None,
        "account_ls_status": None,
        "top_account_ls_ratio": None,
        "top_account_ls_status": None,
    }
    base.update(fields)
    return base


async def load_sample(pool, case_id):
    del pool, case_id
    return case_row(), [
        minute(60, price_close=10),
        minute(179, price_close=12),
        minute(180, price_close=11),
        minute(299, price_close=9),
        minute(400, price_close=8),
    ]


def narrative(**changes):
    base = {
        "summary": "上涨伴随价格抬升。",
        "driver": "leverage",
        "driver_evidence": ["rise.price"],
        "phases": {"pre": "起涨前平稳。", "rise": "价格上涨。", "fall": "价格回落。"},
        "signals": [{"text": "上涨段有价格。", "evidence": ["rise.price"]}],
        "data_gaps": [],
    }
    base.update(changes)
    return base


def settings(provider="deepseek"):
    config = SimpleNamespace(
        provider=provider,
        model="test-model",
        api_key=SecretStr("fake-key"),
        base_url="https://example.invalid",
    )
    return SimpleNamespace(
        ai_config=lambda: config,
        analysis_queue_size=4,
        ai_timeout_seconds=10,
    )


def pending(**changes):
    base = {
        "id": uuid4(),
        "case_id": CASE_ID,
        "fingerprint": "fp",
        "prompt_version": analysis.PROMPT_VERSION,
        "provider": "deepseek",
        "model": "test-model",
        "status": "pending",
        "input": {"symbol": "ALLO-USDT-SWAP", "usable_ids": ["rise.price"]},
        "result": None,
        "error": None,
        "error_kind": None,
        "owner_id": None,
        "lease_expires_at": None,
        "live_lease": False,
        "duration_ms": None,
        "created_at": NOW,
        "updated_at": NOW,
    }
    base.update(changes)
    return base


class MemoryPool:
    """Atomic stand-in for the case-analysis SQL. It never opens a connection."""

    def __init__(self, rows=()):
        self.rows = {row["id"]: row.copy() for row in rows}
        self.calls = []
        self.digests = {}
        self.by_key = {}

    async def fetchrow(self, query, *args):
        self.calls.append((query, args))
        if query == analysis.LOOKUP_DIGEST:
            return self.by_key.get((args[0], args[1]))
        if query == analysis.LOOKUP:
            names = (
                "case_id",
                "fingerprint",
                "prompt_version",
                "provider",
                "model",
            )
            row = next(
                (
                    item
                    for item in self.rows.values()
                    if tuple(item[name] for name in names) == args
                ),
                None,
            )
        elif query == analysis.INSERT:
            task_id, *key, payload = args
            names = (
                "case_id",
                "fingerprint",
                "prompt_version",
                "provider",
                "model",
            )
            if any(
                tuple(item[name] for name in names) == tuple(key)
                for item in self.rows.values()
            ):
                return None
            row = pending(
                id=task_id,
                **dict(zip(names, key, strict=True)),
                input=json.loads(payload),
            )
            self.rows[task_id] = row
        else:
            row = self.rows.get(args[0])
            if query == analysis.CLAIM:
                if (
                    not row
                    or row["status"] not in {"pending", "running"}
                    or row["live_lease"]
                ):
                    return None
                row.update(status="running", owner_id=args[1], live_lease=True)
            elif query == analysis.RESET:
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
                    result=None,
                    error=None,
                    error_kind=None,
                    duration_ms=None,
                )
            elif query == analysis.FORCE_RESET:
                if not row or row["status"] == "pending":
                    return None
                row.update(
                    status="pending",
                    owner_id=None,
                    live_lease=False,
                    result=None,
                    error=None,
                    error_kind=None,
                    duration_ms=None,
                )
        return None if row is None else row.copy()

    async def fetch(self, query, *args):
        self.calls.append((query, args))
        if query != analysis.RECOVER:
            return []
        return [
            row.copy()
            for row in self.rows.values()
            if row["status"] in {"pending", "running"} and not row["live_lease"]
        ][: args[0]]

    async def execute(self, query, *args):
        self.calls.append((query, args))
        if query == analysis.UPSERT_DIGEST:
            digest = json.loads(args[3])
            self.digests[(args[0], args[1])] = digest
            self.by_key[(args[0], args[4])] = {"digest": digest}
            return
        if query == analysis.TOUCH_DIGEST:
            return
        row = self.rows.get(args[0])
        if row is None:
            return
        if query == analysis.COMPLETE:
            _task, payload, owner, duration = args
            if row["owner_id"] != owner:
                return
            row.update(
                status="completed",
                result=json.loads(payload),
                error=None,
                error_kind=None,
                duration_ms=duration,
                live_lease=False,
            )
        elif query == analysis.FAIL:
            _task, text, kind, duration, owner = args
            if row["owner_id"] != owner:
                return
            row.update(
                status="failed",
                error=text,
                error_kind=kind,
                result=None,
                duration_ms=duration,
                live_lease=False,
            )


def service(pool, generator=None, config=None, loader=load_sample):
    return analysis.CaseAnalysisService(
        pool,
        config or settings(),
        asyncio.Semaphore(2),
        generator if generator is not None else AsyncMock(return_value=narrative()),
        loader,
    )


async def drain(owner):
    while owner.jobs:
        await asyncio.gather(*list(owner.jobs))


def only_row(pool):
    assert len(pool.rows) == 1
    return next(iter(pool.rows.values()))


def test_prompts_state_length_limits_and_the_exact_symbol():
    for prompt in (analysis.PROMPT, analysis.DEEPSEEK_PROMPT):
        text = prompt.format_messages(digest="ALLO-USDT-SWAP")[0].content
        assert "summary 不超过 220 字，尽量不超过 120 字。" in text
        assert "各不超过 400 字，尽量不超过 250 字。" in text
        assert "text 不超过 160 字，signals 不超过 5 条。" in text
        assert "data_gaps 不超过 6 条。" in text
        assert "driver_evidence 写 1 到 4 个指标 id，只能来自输入。" in text
        assert "合约符号必须与输入中的写法完全一致，不得改写。" in text
    assert "JSON" in analysis.DEEPSEEK_PROMPT.format_messages(digest="x")[0].content


def test_case_v1_row_stays_readable():
    row = pending(
        prompt_version="case-v1",
        status="completed",
        result=narrative(),
        error=None,
    )
    view = analysis.public_view(row)
    assert view["prompt_version"] == "case-v1"
    assert view["status"] == "completed"
    assert view["result"]["summary"] == narrative()["summary"]
    assert view["driver"] == "leverage"
    selected = analysis.select_analysis(row["fingerprint"], [row])
    assert selected["prompt_version"] == "case-v1"
    assert selected["stale"] is False


def test_schema_rejects_unknown_driver_length_and_extra_fields():
    analysis.CaseNarrative.model_validate(narrative())
    analysis.CaseNarrative.model_validate(narrative(summary="长" * 200))
    with pytest.raises(ValidationError):
        analysis.CaseNarrative.model_validate(narrative(driver="momentum"))
    with pytest.raises(ValidationError):
        analysis.CaseNarrative.model_validate(narrative(summary=""))
    with pytest.raises(ValidationError):
        analysis.CaseNarrative.model_validate(narrative(summary="长" * 221))
    with pytest.raises(ValidationError):
        analysis.CaseNarrative.model_validate(narrative(extra=True))
    with pytest.raises(ValidationError):
        analysis.CaseNarrative.model_validate(narrative(driver_evidence=["x" * 81]))
    with pytest.raises(ValidationError):
        analysis.CaseNarrative.model_validate(narrative(driver_evidence=[]))
    with pytest.raises(ValidationError):
        analysis.CaseNarrative.model_validate(
            narrative(signals=[{"text": "多", "evidence": ["rise.price"]}] * 6)
        )
    with pytest.raises(ValidationError):
        analysis.CaseNarrative.model_validate(narrative(data_gaps=["缺" * 201]))
    with pytest.raises(ValidationError):
        analysis.CaseNarrative.model_validate(narrative(phases={"pre": "只写了一段"}))


def test_evidence_ids_must_exist_and_be_non_null():
    parsed = analysis.CaseNarrative.model_validate(narrative())
    analysis.check_evidence(parsed, {"rise.price"})
    with pytest.raises(analysis.EvidenceError) as missing:
        analysis.check_evidence(parsed, set())
    assert missing.value.ids == ("rise.price",)
    assert (
        analysis.retry_text(missing.value) == "引用了不存在或没有数值的指标：rise.price"
    )
    with pytest.raises(analysis.EvidenceError) as other:
        analysis.check_evidence(
            analysis.CaseNarrative.model_validate(
                narrative(driver_evidence=["missing.metric", "also.null"])
            ),
            {"rise.price"},
        )
    assert other.value.ids == ("missing.metric", "also.null")
    assert "missing.metric" in analysis.retry_text(other.value)
    assert "also.null" in analysis.retry_text(other.value)


def test_parse_splits_invalid_json_fenced_json_and_schema_length():
    with pytest.raises(analysis.InvalidJson):
        analysis.parse_narrative("not json")
    assert analysis._kind(analysis.InvalidJson("invalid json")) == "invalid_json"
    with pytest.raises(analysis.InvalidJson):
        analysis.parse_narrative("```json\nnot json\n```")
    fenced = "```json\n" + json.dumps(narrative(), ensure_ascii=False) + "\n```"
    assert analysis.parse_narrative(fenced).summary == narrative()["summary"]
    single = "```json " + json.dumps(narrative()) + " ```"
    assert analysis.parse_narrative(single).driver == "leverage"
    raw = json.dumps(narrative(summary="字" * 221), ensure_ascii=False)
    with pytest.raises(ValidationError) as caught:
        analysis.parse_narrative(raw)
    assert analysis._kind(caught.value) == "schema"
    assert (
        analysis.retry_text(caught.value)
        == "summary 为 221 字，超过上限 220 字，请缩短"
    )
    both = narrative(
        summary="字" * 221,
        signals=[{"text": "多" * 161, "evidence": ["rise.price"]}],
    )
    with pytest.raises(ValidationError) as many:
        analysis.CaseNarrative.model_validate(both)
    text = analysis.retry_text(many.value)
    assert "summary 为 221 字，超过上限 220 字，请缩短" in text
    assert "signals.0.text 为 161 字，超过上限 160 字，请缩短" in text
    assert analysis.failure_fields(many.value) == ["summary", "signals.0.text"]


def test_select_analysis_prefers_the_current_fingerprint():
    current = pending(fingerprint="new", status="completed")
    older = pending(fingerprint="old", status="completed", created_at=NOW)
    assert analysis.select_analysis("new", [current, older])["stale"] is False
    assert analysis.select_analysis("new", [current, older])["fingerprint"] == "new"
    stale = analysis.select_analysis("missing", [older])
    assert stale["stale"] is True and stale["fingerprint"] == "old"
    assert analysis.select_analysis("new", []) is None
    expired = analysis.select_analysis("new", [current], tags_match=False)
    assert expired["stale"] is True and expired["fingerprint"] == "new"
    assert analysis.tags_match("case-tags-v1") is True
    assert analysis.tags_match("case-tags-v0") is False


def test_digest_upsert_refreshes_the_saved_fingerprint():
    text = analysis.UPSERT_DIGEST
    assert "ON CONFLICT (case_id,fingerprint) DO UPDATE" in text
    assert "created_at=now()" in text
    assert "digest_key=EXCLUDED.digest_key" in text


def test_lease_statements_reuse_the_explanation_text():
    assert (
        explain.statement_for(explain.CLAIM, "analysis_explanations") is explain.CLAIM
    )
    assert analysis.CLAIM == explain.statement_for(
        explain.CLAIM, "library_case_analyses"
    )
    assert "library_case_analyses" in analysis.CLAIM
    assert "lease_expires_at<=now()" in analysis.CLAIM
    assert "analysis_explanations" not in analysis.CLAIM
    assert analysis.RECOVER == explain.statement_for(
        explain.RECOVER, "library_case_analyses"
    )
    assert "analysis_explanations" in explain.RECOVER
    with pytest.raises(ValueError):
        explain.statement_for(explain.CLAIM, "other")
    assert explain.lease_seconds(120) == 150
    assert analysis.PROMPT_VERSION == "case-v2"


@pytest.mark.parametrize("provider", ["deepseek", "openai", "claude"])
async def test_generate_routes_each_provider(monkeypatch, provider):
    seen = {}

    async def chat(config, prompt, inputs, timeout, **kwargs):
        del config, inputs, timeout
        seen["prompt"] = prompt
        seen["deepseek"] = kwargs.get("deepseek")
        return json.dumps(narrative())

    async def claude(config, prompt, inputs, schema, timeout, **kwargs):
        del config, inputs, timeout, prompt
        seen["tool"] = kwargs["tool_name"]
        seen["schema"] = schema
        return narrative()

    monkeypatch.setattr(analysis, "json_mode_text", chat)
    monkeypatch.setattr(analysis, "claude_tool_input", claude)
    config = settings(provider).ai_config()
    raw = await analysis.generate(config, {"symbol": "ALLO-USDT-SWAP"}, 10)
    if provider == "claude":
        assert seen["tool"] == "case_narrative"
        assert seen["schema"] is analysis.CaseNarrative
        assert raw["summary"] == narrative()["summary"]
    else:
        assert seen["deepseek"] is (provider == "deepseek")
        assert seen["prompt"] is analysis.DEEPSEEK_PROMPT
        assert json.loads(raw)["driver"] == "leverage"
    assert "事后回看" in analysis.SYSTEM
    assert "不提供交易建议" in analysis.SYSTEM
    with pytest.raises(ValueError):
        await analysis.generate(SimpleNamespace(provider="local", model="x"), {}, 10)


async def test_json_mode_returns_raw_content_without_a_parser(monkeypatch):
    seen = {}

    async def invoke(prompt):
        seen["prompt"] = prompt
        return SimpleNamespace(content='{"summary":"x"}')

    model = Mock()
    model.bind.return_value = RunnableLambda(invoke)
    constructor = Mock(return_value=model)
    monkeypatch.setattr(ai_service, "ChatOpenAI", constructor)
    original = httpx.AsyncClient

    def forbidden(request):
        raise AssertionError("No provider HTTP request is permitted in this test")

    def client(**kwargs):
        return original(transport=httpx.MockTransport(forbidden), **kwargs)

    monkeypatch.setattr(ai_service.httpx, "AsyncClient", client)
    config = settings("deepseek").ai_config()
    text = await ai_service.json_mode_text(
        config, analysis.DEEPSEEK_PROMPT, {"digest": "{}"}, 9, deepseek=True
    )
    assert text == '{"summary":"x"}'
    model.bind.assert_called_once_with(response_format={"type": "json_object"})
    model.with_structured_output.assert_not_called()
    kwargs = constructor.call_args.kwargs
    assert kwargs["extra_body"] == {"thinking": {"type": "disabled"}}
    assert kwargs["temperature"] == 0
    assert kwargs["api_key"] == "fake-key"
    assert kwargs["http_async_client"].is_closed
    openai = settings("openai").ai_config()
    model.bind.reset_mock()
    await ai_service.json_mode_text(
        openai, analysis.PROMPT, {"digest": "{}"}, 9, deepseek=False
    )
    model.bind.assert_called_once_with(response_format={"type": "json_object"})
    assert "extra_body" not in constructor.call_args.kwargs


async def test_claude_tool_input_is_returned_unvalidated(monkeypatch):
    too_long = "字" * 163

    def respond(request):
        body = json.loads(request.content)
        assert body["tool_choice"] == {"type": "tool", "name": "case_narrative"}
        assert "summary 不超过 220 字，尽量不超过 120 字。" in body["system"]
        assert "不超过 160 字" in body["system"]
        return httpx.Response(
            200,
            json={
                "content": [
                    {
                        "type": "tool_use",
                        "name": "case_narrative",
                        "input": {"summary": too_long},
                    }
                ]
            },
        )

    original = httpx.AsyncClient
    monkeypatch.setattr(
        ai_service.httpx,
        "AsyncClient",
        lambda **kwargs: original(transport=httpx.MockTransport(respond), **kwargs),
    )
    raw = await ai_service.claude_tool_input(
        settings("claude").ai_config(),
        analysis.PROMPT,
        {"digest": "{}"},
        analysis.CaseNarrative,
        5,
        tool_name="case_narrative",
        description="用给定数字写周期解读，不提供交易建议",
        temperature=0,
    )
    assert raw == {"summary": too_long}


async def test_marker_save_computes_once_off_the_loop(monkeypatch):
    calls = []

    async def to_thread(fn, /, *args, **kwargs):
        calls.append((fn, args[1]))
        return fn(*args, **kwargs)

    monkeypatch.setattr(analysis.asyncio, "to_thread", to_thread)
    pool = MemoryPool()
    owner = service(pool)
    digest = await owner.persist(CASE_ID)
    assert [fn for fn, _rows in calls] == [analysis.compute_case_digest]
    assert isinstance(calls[0][1][0], dict)
    await owner.request(CASE_ID, digest=digest)
    assert len(calls) == 1
    again = await owner.persist(CASE_ID)
    assert again["fingerprint"] == digest["fingerprint"]
    assert len(calls) == 1
    assert any(query == analysis.TOUCH_DIGEST for query, _args in pool.calls)
    await owner.close()


async def test_completed_enqueue_is_idempotent_until_forced():
    pool = MemoryPool()
    gen = AsyncMock(return_value=narrative())
    owner = service(pool, gen)
    first = await owner.request(CASE_ID)
    assert first["status"] == "pending" and first["cached"] is False
    await drain(owner)
    stored = only_row(pool)
    assert stored["status"] == "completed"
    assert stored["prompt_version"] == "case-v2"
    assert stored["error"] is None and stored["error_kind"] is None
    assert stored["duration_ms"] >= 0
    assert stored["result"]["driver"] == "leverage"
    sent = gen.await_args.args[1]
    assert "usable_ids" not in sent
    assert "rise.price" in stored["input"]["usable_ids"]
    price = next(
        item
        for item in stored["input"]["phases"]["rise"]["metrics"]
        if item["id"] == "rise.price"
    )
    assert "value" not in price and price["display"]
    digest = next(iter(pool.digests.values()))
    after = digest["phases"]["after"]["start"]
    assert any(point["hour"] >= after for point in digest["hourly"])
    assert all(point["hour"] < after for point in stored["input"]["hourly"])
    claim = next(args for query, args in pool.calls if query == analysis.CLAIM)
    assert claim[2] == 40
    second = await owner.request(CASE_ID)
    assert second["cached"] is True and second["driver"] == "leverage"
    assert gen.await_count == 1 and len(pool.rows) == 1
    forced = await owner.request(CASE_ID, force=True)
    assert forced["cached"] is False and forced["status"] == "pending"
    await drain(owner)
    assert gen.await_count == 2 and len(pool.rows) == 1
    assert only_row(pool)["status"] == "completed"
    assert any(query == analysis.FORCE_RESET for query, _args in pool.calls)
    await owner.close()


async def test_failed_and_expired_rows_rerun_but_a_live_lease_does_not():
    pool = MemoryPool()
    gen = AsyncMock(return_value=narrative())
    owner = service(pool, gen)
    await owner.request(CASE_ID)
    await drain(owner)
    stored = only_row(pool)
    stored.update(status="failed", error_kind="timeout", live_lease=False)
    await owner.request(CASE_ID)
    await drain(owner)
    assert gen.await_count == 2
    assert only_row(pool)["status"] == "completed"
    assert any(query == analysis.RESET for query, _args in pool.calls)
    stored = only_row(pool)
    stored.update(status="running", live_lease=True, owner_id=uuid4())
    view = await owner.request(CASE_ID)
    assert view["status"] == "running"
    assert gen.await_count == 2
    forced = await owner.request(CASE_ID, force=True)
    assert forced["status"] == "pending"
    await drain(owner)
    assert gen.await_count == 3
    assert only_row(pool)["status"] == "completed"
    await owner.close()


async def test_bad_evidence_is_retried_once_then_stored(caplog):
    bad = narrative(driver_evidence=["missing.metric"])
    pool = MemoryPool()
    gen = AsyncMock(side_effect=[bad, narrative()])
    owner = service(pool, gen)
    await owner.request(CASE_ID)
    await drain(owner)
    assert gen.await_count == 2
    first, second = (call.args[1] for call in gen.await_args_list)
    assert "retry_error" not in first and "usable_ids" not in first
    assert second["retry_error"] == "引用了不存在或没有数值的指标：missing.metric"
    assert only_row(pool)["status"] == "completed"
    gen.side_effect = [bad, bad]
    stored = only_row(pool)
    stored.update(status="failed", live_lease=False, result=None)
    await owner.request(CASE_ID)
    await drain(owner)
    failed = only_row(pool)
    assert gen.await_count == 4
    assert failed["status"] == "failed"
    assert failed["error_kind"] == "invalid_evidence"
    assert failed["error"] == "引用了不存在或没有数值的指标：missing.metric"
    assert failed["result"] is None
    assert "exc_type=EvidenceError" in caplog.text
    await owner.close()


@pytest.mark.parametrize(
    ("output", "kind"),
    [
        ({"driver": "nope"}, "schema"),
        (OutputParserException(SECRET), "invalid_json"),
        ("not json", "invalid_json"),
        ("```json\nstill not\n```", "invalid_json"),
    ],
)
async def test_schema_and_json_errors_retry_then_fail(output, kind, caplog):
    pool = MemoryPool()
    gen = AsyncMock(side_effect=[output, output])
    owner = service(pool, gen)
    await owner.request(CASE_ID)
    await drain(owner)
    failed = only_row(pool)
    assert gen.await_count == 2
    assert failed["status"] == "failed" and failed["result"] is None
    assert failed["error_kind"] == kind
    assert SECRET not in caplog.text
    assert SECRET not in failed["error"]
    if kind == "schema":
        assert "driver 的取值不在允许范围内" in failed["error"]
        assert "fields=summary,driver," in caplog.text
        assert "exc_type=ValidationError" in caplog.text
    else:
        assert failed["error"] == "模型返回的不是有效 JSON，请只输出一个 JSON 对象。"
        name = (
            "OutputParserException"
            if isinstance(output, OutputParserException)
            else "InvalidJson"
        )
        assert f"exc_type={name}" in caplog.text
        assert "fields=-" in caplog.text
    assert "case_analysis_retry" in caplog.text
    assert "case_analysis_failed" in caplog.text
    await owner.close()


async def test_long_summary_retries_with_the_limit_then_succeeds(caplog):
    long = json.dumps(narrative(summary="字" * 221), ensure_ascii=False)
    good = "```json\n" + json.dumps(narrative(), ensure_ascii=False) + "\n```"
    pool = MemoryPool()
    gen = AsyncMock(side_effect=[long, good])
    owner = service(pool, gen)
    await owner.request(CASE_ID)
    await drain(owner)
    assert gen.await_count == 2
    first, second = (call.args[1] for call in gen.await_args_list)
    assert "retry_error" not in first
    assert second["retry_error"] == "summary 为 221 字，超过上限 220 字，请缩短"
    assert only_row(pool)["status"] == "completed"
    assert "fields=summary" in caplog.text
    assert "error_kind=schema" in caplog.text
    assert "exc_type=ValidationError" in caplog.text
    gen.side_effect = [long, long]
    stored = only_row(pool)
    stored.update(status="failed", live_lease=False, result=None)
    await owner.request(CASE_ID)
    await drain(owner)
    failed = only_row(pool)
    assert failed["error_kind"] == "schema"
    assert failed["error"] == "summary 为 221 字，超过上限 220 字，请缩短"
    assert "case_analysis_failed" in caplog.text
    assert "fields=summary" in caplog.text
    await owner.close()


def _request():
    return httpx.Request("POST", "https://example.invalid/v1/chat/completions")


def openai_status(status, body):
    response = httpx.Response(
        status,
        json=body,
        request=_request(),
        headers={
            "x-api-key": "sk-test-secret",
            "Authorization": "Bearer sk-test-secret",
        },
    )
    return APIStatusError(
        f"Error code: {status} {SECRET} sk-test-secret",
        response=response,
        body=body,
    )


def claude_status(status, body):
    request = httpx.Request("POST", "https://example.invalid/v1/messages")
    response = httpx.Response(
        status,
        json=body,
        request=request,
        headers={"x-api-key": "sk-test-secret"},
    )
    return httpx.HTTPStatusError(
        f"{status} {SECRET} sk-test-secret", request=request, response=response
    )


def _no_secret(caplog, error):
    for secret in (SECRET, "sk-test-secret", "fake-key", "Bearer"):
        assert secret not in error
        assert secret not in caplog.text


@pytest.mark.parametrize(
    ("exc", "text", "status", "code"),
    [
        (
            openai_status(
                402,
                {
                    "error": {
                        "message": f"Insufficient Balance {SECRET}",
                        "type": "insufficient_balance_error",
                        "code": "insufficient_balance_error",
                    }
                },
            ),
            "AI 账户余额不足，请充值后重试。",
            402,
            "insufficient_balance_error",
        ),
        (
            openai_status(
                401,
                {
                    "error": {
                        "message": SECRET,
                        "type": "authentication_error",
                        "code": "invalid_api_key",
                    }
                },
            ),
            "AI 密钥无效或无权限，请在设置页检查。",
            401,
            "invalid_api_key",
        ),
        (
            openai_status(
                429,
                {
                    "error": {
                        "message": SECRET,
                        "type": "rate_limit_error",
                        "code": "rate_limit_exceeded",
                    }
                },
            ),
            "AI 服务请求过于频繁或额度已用完，请稍后重试。",
            429,
            "rate_limit_exceeded",
        ),
        (
            openai_status(
                500,
                {"error": {"message": SECRET, "type": "server_error"}},
            ),
            "AI 服务暂时不可用，请稍后重试。",
            500,
            "server_error",
        ),
        (
            APIConnectionError(message=f"{SECRET} sk-test-secret", request=_request()),
            "AI 服务暂时不可用，请稍后重试。",
            None,
            None,
        ),
        (
            claude_status(
                402,
                {
                    "type": "error",
                    "error": {"type": "insufficient_balance", "message": SECRET},
                },
            ),
            "AI 账户余额不足，请充值后重试。",
            402,
            "insufficient_balance",
        ),
        (
            claude_status(
                429,
                {
                    "type": "error",
                    "error": {"type": "rate_limit_error", "message": SECRET},
                },
            ),
            "AI 服务请求过于频繁或额度已用完，请稍后重试。",
            429,
            "rate_limit_error",
        ),
        (
            claude_status(
                529,
                {
                    "type": "error",
                    "error": {"type": "overloaded_error", "message": SECRET},
                },
            ),
            "AI 服务暂时不可用，请稍后重试。",
            529,
            "overloaded_error",
        ),
    ],
    ids=[
        "openai-402",
        "openai-401",
        "openai-429",
        "openai-500",
        "openai-connection",
        "claude-402",
        "claude-429",
        "claude-529",
    ],
)
async def test_provider_failures_store_a_reason_without_secrets(
    exc, text, status, code, caplog
):
    pool = MemoryPool()
    gen = AsyncMock(side_effect=exc)
    owner = service(pool, gen)
    await owner.request(CASE_ID)
    await drain(owner)
    failed = only_row(pool)
    assert gen.await_count == 1
    assert failed["status"] == "failed"
    assert failed["error_kind"] == "provider_error"
    assert failed["error"] == text
    _no_secret(caplog, failed["error"])
    assert f"exc_type={type(exc).__name__}" in caplog.text
    assert f"status={'-' if status is None else status}" in caplog.text
    assert f"provider_code={code or '-'}" in caplog.text
    assert "case_analysis_failed" in caplog.text
    await owner.close()


def test_classify_provider_covers_forbidden_and_timeouts():
    forbidden = openai_status(
        403,
        {"error": {"message": SECRET, "type": "permission_error"}},
    )
    failure = classify_provider(forbidden)
    assert failure.kind == "provider_error"
    assert failure.status == 403
    assert failure.provider_code == "permission_error"
    assert failure.text == "AI 密钥无效或无权限，请在设置页检查。"
    timed = classify_provider(APITimeoutError(_request()))
    assert timed.kind == "timeout"
    assert timed.text == analysis.ERROR_TEXT["timeout"]
    read = httpx.ReadTimeout(SECRET, request=_request())
    assert classify_provider(read).text == analysis.ERROR_TEXT["timeout"]
    balance = classify_provider(
        openai_status(
            400,
            {"error": {"message": SECRET, "type": "insufficient_balance_error"}},
        )
    )
    assert balance.text == "AI 账户余额不足，请充值后重试。"
    assert balance.provider_code == "insufficient_balance_error"
    assert classify_provider(RuntimeError(SECRET)) is None


async def test_timeout_and_provider_errors_are_not_retried(caplog):
    pool = MemoryPool()
    gen = AsyncMock(side_effect=TimeoutError())
    owner = service(pool, gen)
    await owner.request(CASE_ID)
    await drain(owner)
    failed = only_row(pool)
    assert gen.await_count == 1
    assert failed["error_kind"] == "timeout"
    assert failed["error"] == analysis.ERROR_TEXT["timeout"]
    assert failed["status"] == "failed"
    gen.side_effect = RuntimeError(SECRET)
    failed.update(status="failed", live_lease=False, result=None)
    await owner.request(CASE_ID)
    await drain(owner)
    failed = only_row(pool)
    assert gen.await_count == 2
    assert failed["error_kind"] == "provider_error"
    assert failed["error"] == analysis.ERROR_TEXT["provider_error"]
    assert SECRET not in failed["error"] and SECRET not in caplog.text
    assert "provider=deepseek" in caplog.text
    assert "model=test-model" in caplog.text
    assert "duration_ms=" in caplog.text
    assert "error_kind=provider_error" in caplog.text
    await owner.close()


async def test_changed_provider_does_not_call_the_model():
    row = pending(provider="openai", model="other")
    pool = MemoryPool([row])
    gen = AsyncMock(return_value=narrative())
    owner = service(pool, gen, loader=None)
    await owner._run(row["id"])
    gen.assert_not_awaited()
    stored = pool.rows[row["id"]]
    assert stored["status"] == "failed"
    assert stored["error_kind"] == "provider_error"
    assert stored["error"] == analysis.ERROR_TEXT["provider_error"]
    await owner.close()


async def test_queue_full_and_unconfigured_do_not_touch_the_case():
    pool = MemoryPool()
    called = False

    async def explode(db, case_id):
        del db, case_id
        nonlocal called
        called = True
        raise AssertionError("loader should not run")

    config = settings()
    config.analysis_queue_size = 0
    owner = service(pool, config=config, loader=explode)
    with pytest.raises(OverflowError):
        await owner.request(CASE_ID)
    config.analysis_queue_size = 4
    config.ai_config = lambda: None
    with pytest.raises(RuntimeError, match="AI 服务未配置"):
        await owner.request(CASE_ID)
    assert called is False and pool.calls == []

    async def missing(db, case_id):
        del db, case_id
        return None

    owner.loader = missing
    config.ai_config = settings().ai_config
    assert await owner.request(CASE_ID) is None
    assert pool.calls == []
    await owner.close()


async def test_recover_once_runs_an_expired_row_and_two_owners_claim_once():
    row = pending()
    pool = MemoryPool([row])
    gen = AsyncMock(return_value=narrative())
    owner = service(pool, gen, loader=None)
    await owner.recover_once()
    await drain(owner)
    assert gen.await_count == 1
    assert pool.rows[row["id"]]["status"] == "completed"
    assert any(query == analysis.RECOVER for query, _args in pool.calls)
    await owner.close()
    again = pending()
    shared = MemoryPool([again])
    gen = AsyncMock(return_value=narrative())
    first = service(shared, gen, loader=None)
    second = service(shared, gen, loader=None)
    first._launch(again["id"])
    second._launch(again["id"])
    await drain(first)
    await drain(second)
    assert gen.await_count == 1
    assert shared.rows[again["id"]]["status"] == "completed"
    await first.close()
    await second.close()


async def test_shutdown_marks_the_claimed_row_interrupted():
    row = pending()
    pool = MemoryPool([row])
    entered = asyncio.Event()

    async def blocked(config, payload, timeout):
        del config, payload, timeout
        entered.set()
        await asyncio.Future()

    owner = service(pool, blocked, loader=None)
    owner._launch(row["id"])
    await entered.wait()
    await owner.close()
    stored = pool.rows[row["id"]]
    assert stored["status"] == "failed"
    assert stored["error_kind"] == "provider_error"
    assert stored["error"] == analysis.CANCELLED_TEXT
    assert not owner.jobs and not owner.task_ids
