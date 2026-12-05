"""Enqueue case narratives for one prompt version. Dry-run unless --apply.

The script reads library_cases and prints the ids it would enqueue. It opens
a database connection only from ``main``, and only enqueues when ``--apply``
is set. ``--apply`` waits until those jobs finish, then prints each status.
Tests call ``plan`` and ``execute`` with rows they already have.
"""

import argparse
import asyncio
import os
import sys

SELECT_SQL = """
SELECT c.id::text, a.prompt_version
FROM library_cases c
LEFT JOIN LATERAL (
    SELECT prompt_version
    FROM library_case_analyses
    WHERE case_id = c.id
    ORDER BY created_at DESC, id DESC
    LIMIT 1
) a ON TRUE
ORDER BY c.created_at, c.id
"""


def plan(rows, prompt_version):
    """Cases with no narrative, or a narrative from another prompt version."""
    return [case_id for case_id, version in rows if version != prompt_version]


def parse_args(argv):
    parser = argparse.ArgumentParser(description="Re-enqueue case narratives.")
    parser.add_argument("--prompt-version", required=True)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Enqueue and wait. Without this flag the script only prints ids.",
    )
    parser.add_argument(
        "--database-url",
        default=os.environ.get("DATABASE_URL"),
    )
    return parser.parse_args(argv)


def execute(argv, *, rows, enqueue):
    """Select ids and enqueue only when --apply is present."""
    args = parse_args(argv)
    ids = plan(rows, args.prompt_version)
    if args.apply:
        enqueue(ids)
    return ids


async def _load(database_url):
    import asyncpg

    connection = await asyncpg.connect(database_url)
    try:
        return [tuple(row) for row in await connection.fetch(SELECT_SQL)]
    finally:
        await connection.close()


STATUS_SQL = """
SELECT DISTINCT ON (case_id::text)
       case_id::text AS case_id, status, error_kind
FROM library_case_analyses
WHERE case_id::text = ANY($1::text[])
ORDER BY case_id::text, created_at DESC, id DESC
"""


def _print_statuses(rows):
    """Print one line per case. Exit non-zero unless every row completed."""
    for case_id, status, error_kind in rows:
        if status == "failed":
            print(f"{case_id} failed {error_kind}")
        else:
            print(f"{case_id} {status}")
    if any(status != "completed" for _case_id, status, _kind in rows):
        return 1
    return 0


async def _statuses(pool, case_ids):
    if not case_ids:
        return []
    found = {
        str(row["case_id"]): row
        for row in await pool.fetch(STATUS_SQL, [str(case_id) for case_id in case_ids])
    }
    rows = []
    for case_id in case_ids:
        row = found.get(str(case_id))
        if row is None:
            rows.append((str(case_id), "pending", None))
        else:
            rows.append((str(case_id), row["status"], row["error_kind"]))
    return rows


async def _enqueue(database_url, case_ids, *, connect=None):
    if connect is None:
        import asyncpg

        from backend.config.settings import get_settings
        from backend.library.analysis import CaseAnalysisService

        settings = get_settings()
        pool = await asyncpg.create_pool(database_url)
        service = CaseAnalysisService(
            pool, settings, asyncio.Semaphore(settings.analysis_concurrency)
        )
        close_pool = True
    else:
        pool, service = await connect()
        close_pool = False
    try:
        service.start()
        try:
            for case_id in case_ids:
                await service.request(case_id)
            await service.drain(service.settings.ai_timeout_seconds + 30)
        finally:
            await service.close()
        return await _statuses(pool, case_ids)
    finally:
        if close_pool:
            await pool.close()


def main(argv=None, *, load=None, connect=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    if load is None and not args.database_url:
        raise SystemExit("DATABASE_URL is required")
    rows = asyncio.run(_load(args.database_url) if load is None else load())
    ids = plan(rows, args.prompt_version)
    if not args.apply:
        for case_id in ids:
            print(case_id)
        print(f"dry-run {len(ids)}")
        return 0
    statuses = asyncio.run(_enqueue(args.database_url, ids, connect=connect))
    return _print_statuses(statuses)


if __name__ == "__main__":
    raise SystemExit(main())
