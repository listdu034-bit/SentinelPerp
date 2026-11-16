"""Audit static test environment reads without importing or collecting tests."""

import ast
import json
import os
import re
from pathlib import Path


def environment_reads():
    reads = {}
    for path in sorted(Path("tests").glob("test_*.py")):
        # Also catches environment reads in embedded subprocess probe source.
        source = path.read_text()
        pattern = (
            r"(?:os\.getenv\(|os\.environ\.get\(|os\.environ\[)"
            r"""\s*["']([A-Z][A-Z0-9_]+)["']"""
        )
        for match in re.finditer(pattern, source):
            line = source.count("\n", 0, match.start()) + 1
            reads.setdefault(match[1], []).append(f"{path}:{line}")
        ast.parse(source, filename=str(path))
    return reads


def main():
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("CI-only helper: do not run on the production host")
    directory = Path(os.environ["CI_ARTIFACTS"])
    directory.mkdir(parents=True, exist_ok=True)
    reads = environment_reads()
    (directory / "environment-reads.json").write_text(
        json.dumps(reads, indent=2) + "\n"
    )
    configured = {"TEST_DATABASE_URL", "TEST_M2_DATABASE_URL", "TEST_REDIS_URL"}
    unknown = sorted(
        key for key in reads if key.startswith("TEST_") and key not in configured
    )
    if unknown:
        raise SystemExit(f"New test environment variables need wiring: {unknown}")
    for key in configured:
        if not os.environ.get(key):
            raise SystemExit(f"Missing runner test variable: {key}")
    # Keep probes and settings defaults on the disposable runner services too.
    with Path(os.environ["GITHUB_ENV"]).open("a") as output:
        output.write(f"DATABASE_URL={os.environ['TEST_DATABASE_URL']}\n")
        output.write(f"REDIS_URL={os.environ['TEST_REDIS_URL']}\n")
        # These optional comparison knobs must select the checked-out code.
        output.write("BOOK_HEDGE_TEST_REVISION=\nBOOK_PACER_TEST_REVISION=\n")
    print(json.dumps(reads, indent=2))


if __name__ == "__main__":
    main()
