"""Selection for scripts/reanalyze_cases.py. No database connection."""

import asyncio
from uuid import uuid4

from backend.library import analysis
from scripts.reanalyze_cases import STATUS_SQL, execute, main, parse_args, plan
from tests.test_case_analysis import MemoryPool, case_row, minute, narrative, service


def test_plan_includes_missing_and_other_prompt_versions():
    rows = [("a", None), ("b", "case-v0"), ("c", "case-v1"), ("d", "case-v2")]
    assert plan(rows, "case-v1") == ["a", "b", "d"]
    assert plan([], "case-v1") == []


def test_dry_run_is_the_default_and_does_not_enqueue():
    calls = []
    ids = execute(
        ["--prompt-version", "case-v1"],
        rows=[("a", None), ("b", "case-v1")],
        enqueue=calls.append,
    )
    assert ids == ["a"]
    assert calls == []
    assert parse_args(["--prompt-version", "case-v1"]).apply is False


def test_apply_enqueues_only_the_selected_ids():
    calls = []
    ids = execute(
        ["--prompt-version", "case-v2", "--apply"],
        rows=[("a", "case-v1"), ("b", "case-v2")],
        enqueue=calls.append,
    )
    assert ids == ["a"]
    assert calls == [["a"]]


def test_prompt_version_is_required():
    try:
        parse_args([])
    except SystemExit as exc:
        assert exc.code not in (0, None)
    else:
        raise AssertionError("expected an error")


class _Pool:
    """MemoryPool plus the status query ``--apply`` reads after drain."""

    def __init__(self, inner):
        self.inner = inner

    async def fetchrow(self, query, *args):
        return await self.inner.fetchrow(query, *args)

    async def execute(self, query, *args):
        return await self.inner.execute(query, *args)

    async def fetch(self, query, *args):
        if query == STATUS_SQL:
            wanted = {str(item) for item in args[0]}
            found = {}
            for row in self.inner.rows.values():
                key = str(row["case_id"])
                if key in wanted:
                    found[key] = {
                        "case_id": key,
                        "status": row["status"],
                        "error_kind": row["error_kind"],
                    }
            return list(found.values())
        return await self.inner.fetch(query, *args)


def _cases(ids):
    wanted = {str(item) for item in ids}

    async def load(pool, case_id):
        del pool
        if str(case_id) not in wanted:
            return None
        return {**case_row(), "id": case_id}, [
            minute(60, price_close=10),
            minute(179, price_close=12),
            minute(180, price_close=11),
            minute(299, price_close=9),
            minute(400, price_close=8),
        ]

    return load


def _apply(generator):
    ids = [uuid4(), uuid4()]
    inner = MemoryPool()

    async def load():
        return [(str(item), None) for item in ids]

    async def connect():
        pool = _Pool(inner)
        return pool, service(pool, generator, loader=_cases(ids))

    code = main(
        [
            "--prompt-version",
            analysis.PROMPT_VERSION,
            "--apply",
            "--database-url",
            "postgresql://unused",
        ],
        load=load,
        connect=connect,
    )
    return code, ids, inner


def test_apply_waits_until_each_row_is_completed(capsys):
    async def slow(config, payload, timeout):
        del config, payload, timeout
        await asyncio.sleep(0.05)
        return narrative()

    code, ids, pool = _apply(slow)
    assert code == 0
    assert len(pool.rows) == 2
    for row in pool.rows.values():
        assert row["status"] == "completed"
        assert row["error_kind"] is None
        assert row["error"] != analysis.CANCELLED_TEXT
    assert capsys.readouterr().out.splitlines() == [
        f"{ids[0]} completed",
        f"{ids[1]} completed",
    ]


def test_apply_exits_nonzero_when_the_generator_fails(capsys):
    async def broken(config, payload, timeout):
        del config, payload, timeout
        raise RuntimeError("provider down")

    code, ids, pool = _apply(broken)
    assert code == 1
    assert len(pool.rows) == 2
    for row in pool.rows.values():
        assert row["status"] == "failed"
        assert row["error_kind"] == "provider_error"
        assert row["error"] == analysis.ERROR_TEXT["provider_error"]
    assert capsys.readouterr().out.splitlines() == [
        f"{ids[0]} failed provider_error",
        f"{ids[1]} failed provider_error",
    ]
