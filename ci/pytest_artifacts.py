"""Preserve EXPLAIN and partial metrics even if a heavy assertion fails."""

import functools
import itertools
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

import pytest

_counter = itertools.count()
_CAPTURE = {
    "backfill_days",
    "policy_refresh_ms",
    "times",
    "db_times",
    "python_times",
    "python_cpu_times",
    "post_fetch_times",
    "response_bytes",
    "scan_rows",
    "plans",
}


def _directory():
    path = Path(os.environ["CI_PYTEST_ARTIFACTS"])
    path.mkdir(parents=True, exist_ok=True)
    return path


def _wrap(original):
    @functools.wraps(original)
    async def wrapped(self, query, *args, **kwargs):
        normalized = query.lstrip().upper() if isinstance(query, str) else ""
        explain = normalized.startswith("EXPLAIN")
        refresh = normalized.startswith("CALL REFRESH_CONTINUOUS_AGGREGATE")
        if not (explain or refresh):
            return await original(self, query, *args, **kwargs)
        started = perf_counter()
        result = await original(self, query, *args, **kwargs)
        elapsed = (perf_counter() - started) * 1000
        directory = _directory()
        if explain:
            index = next(_counter)
            if isinstance(result, str):
                body = result
            else:
                body = json.dumps([list(row) for row in result], default=str)
            (directory / f"explain-{index:04d}.txt").write_text(body + "\n")
        with (directory / "sql-timings.jsonl").open("a") as output:
            output.write(
                json.dumps(
                    {
                        "completed_utc": datetime.now(timezone.utc).isoformat(),
                        "query": query,
                        "args": args,
                        "ms": elapsed,
                    },
                    default=str,
                )
                + "\n"
            )
        return result

    return wrapped


def pytest_configure(config):
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise RuntimeError("This evidence plugin is for hosted CI only")
    import asyncpg

    for method in ("fetch", "fetchval", "execute"):
        original = getattr(asyncpg.Connection, method)
        setattr(asyncpg.Connection, method, _wrap(original))


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    report = outcome.get_result()
    if not report.failed or call.excinfo is None:
        return
    snapshots = []
    for entry in call.excinfo.traceback:
        values = {
            key: value for key, value in entry.frame.f_locals.items() if key in _CAPTURE
        }
        if values:
            snapshots.append({"file": str(entry.path), "locals": values})
    if snapshots:
        index = next(_counter)
        (_directory() / f"partial-failure-{index:04d}.json").write_text(
            json.dumps(
                {"nodeid": item.nodeid, "passed": False, "snapshots": snapshots},
                default=str,
                indent=2,
            )
            + "\n"
        )
