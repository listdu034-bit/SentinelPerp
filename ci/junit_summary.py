"""Write counts, skipped testcases, JUnit merge, and completeness verification."""

from __future__ import annotations

import argparse
import copy
import glob
import json
import os
import re
import xml.etree.ElementTree as ET
from collections import Counter
from collections.abc import Sequence
from pathlib import Path

_SAMPLE_LIMIT = 20
_STOP_BANNER_RE = re.compile(
    r"^=+\s*(?:warnings summary|short test summary info|ERRORS|FAILURES)\b.*=+$",
    re.IGNORECASE,
)
_SUMMARY_LINE_RE = re.compile(
    r"^(?:\d+\s+tests?\s+collected\b|no tests ran\b|collected\s+\d+\s+items?\b)",
    re.IGNORECASE,
)


def nodeid_to_junit_id(nodeid: str) -> tuple[str, str]:
    """Convert a pytest nodeid to JUnit `(classname, name)` format.

    Handles subdirectories, class methods, nested classes, and parameters
    containing `::`, backslashes, unicode, or `/`. Only the file path before
    the first `::` has `\\` normalized to `/`.
    """
    cleaned = nodeid.strip()
    sep_idx = cleaned.find("::")
    if sep_idx <= 0:
        raise ValueError(f"Invalid pytest nodeid: {nodeid!r}")

    file_part = cleaned[:sep_idx].replace("\\", "/")
    while file_part.startswith("./"):
        file_part = file_part[2:]
    if file_part.endswith(".py"):
        file_part = file_part[:-3]
    module_parts = [seg for seg in file_part.split("/") if seg]

    rest = cleaned[sep_idx + 2 :]
    bracket_idx = rest.find("[")
    if bracket_idx >= 0:
        member_head = rest[:bracket_idx]
        params = rest[bracket_idx:]
    else:
        member_head = rest
        params = ""

    member_parts = [seg for seg in member_head.split("::") if seg and seg != "()"]
    if not member_parts:
        raise ValueError(f"Missing test item in pytest nodeid: {nodeid!r}")

    classname = ".".join([*module_parts, *member_parts[:-1]])
    name = f"{member_parts[-1]}{params}"
    return (classname, name)


def parse_collected_nodeids(text: str) -> list[tuple[str, str]]:
    """Parse `pytest --collect-only -q` output into JUnit `(classname, name)` IDs."""
    collected: list[tuple[str, str]] = []
    for raw_line in text.splitlines():
        stripped = raw_line.strip()
        if not stripped:
            continue
        if _STOP_BANNER_RE.match(stripped):
            break
        if raw_line[0].isspace():
            continue
        if stripped.startswith(("=", "-")):
            continue
        if _SUMMARY_LINE_RE.match(stripped):
            continue
        if "::" not in stripped:
            continue
        collected.append(nodeid_to_junit_id(stripped))
    return collected


def _iter_suites(root: ET.Element) -> list[ET.Element]:
    if root.tag == "testsuite":
        return [root]
    direct = root.findall("testsuite")
    if direct:
        return direct
    return list(root.iter("testsuite"))


def extract_junit_testcases(paths: Sequence[str | Path]) -> list[tuple[str, str]]:
    """Extract `(classname, name)` for every testcase across input JUnit XMLs.

    Empty suites (e.g. `heavy-not-applicable` with 0 testcases) are excluded.
    """
    executed: list[tuple[str, str]] = []
    for path in paths:
        root = ET.parse(path).getroot()
        suites = _iter_suites(root)
        if suites:
            for suite in suites:
                cases = list(suite.iter("testcase"))
                if not cases:
                    continue
                for case in cases:
                    executed.append((case.get("classname", ""), case.get("name", "")))
        else:
            for case in root.iter("testcase"):
                executed.append((case.get("classname", ""), case.get("name", "")))
    return executed


def merge_junit_files(paths: Sequence[str | Path], output_path: str | Path) -> Path:
    """Merge multiple JUnit XML files into a single `<testsuites>` XML file."""
    merged = ET.Element("testsuites", {"name": "merged"})
    total_tests = 0
    total_failures = 0
    total_errors = 0
    total_skipped = 0
    total_time = 0.0

    for path in paths:
        root = ET.parse(path).getroot()
        suites = _iter_suites(root)
        for suite in suites:
            copied = copy.deepcopy(suite)
            merged.append(copied)
            total_tests += int(suite.get("tests", len(list(suite.findall("testcase")))))
            total_failures += int(suite.get("failures", 0))
            total_errors += int(suite.get("errors", 0))
            total_skipped += int(suite.get("skipped", 0))
            try:
                total_time += float(suite.get("time", 0.0) or 0.0)
            except ValueError:
                pass

    merged.set("tests", str(total_tests))
    merged.set("failures", str(total_failures))
    merged.set("errors", str(total_errors))
    merged.set("skipped", str(total_skipped))
    merged.set("time", f"{total_time:.3f}")

    dest = Path(output_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tree = ET.ElementTree(merged)
    tree.write(dest, encoding="utf-8", xml_declaration=True)
    return dest


def _extract_outcome(value: object) -> str | None:
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        for key in ("outcome", "result"):
            candidate = value.get(key)
            if isinstance(candidate, str):
                return candidate
    return None


def load_part_results(
    part_results_json: str | None = None,
    part_status_dir: str | None = None,
) -> tuple[dict[str, str], list[str]]:
    """Load part outcomes from `--part-results-json` and/or `--part-status-dir`."""
    outcomes: dict[str, str] = {}
    errors: list[str] = []

    if part_status_dir is not None:
        status_root = Path(part_status_dir)
        if not status_root.is_dir():
            errors.append(f"Part status directory does not exist: {part_status_dir}")
        else:
            for status_file in sorted(status_root.rglob("part-result.json")):
                try:
                    payload = json.loads(status_file.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError) as exc:
                    errors.append(f"Failed to read {status_file}: {exc}")
                    continue
                if not isinstance(payload, dict):
                    errors.append(f"Expected JSON object in {status_file}")
                    continue
                part = payload.get("part")
                outcome = _extract_outcome(payload)
                if not isinstance(part, str) or not part or outcome is None:
                    errors.append(
                        f"Missing 'part' or 'outcome' in {status_file}: {payload!r}"
                    )
                    continue
                if part in outcomes and outcomes[part] != outcome:
                    errors.append(
                        f"Conflicting outcomes for part {part!r}: "
                        f"{outcomes[part]!r} vs {outcome!r}"
                    )
                    if outcome != "success":
                        outcomes[part] = outcome
                else:
                    outcomes[part] = outcome

    if part_results_json is not None:
        raw_text: str | None = None
        candidate_path = Path(part_results_json)
        if candidate_path.is_file():
            try:
                raw_text = candidate_path.read_text(encoding="utf-8")
            except OSError as exc:
                errors.append(f"Failed to read {part_results_json}: {exc}")
        else:
            raw_text = part_results_json

        if raw_text is not None:
            try:
                payload = json.loads(raw_text)
            except json.JSONDecodeError as exc:
                errors.append(
                    f"Invalid JSON for --part-results-json ({part_results_json!r}): "
                    f"{exc}"
                )
            else:
                if not isinstance(payload, dict):
                    errors.append("--part-results-json must decode to a JSON object")
                else:
                    for part, value in payload.items():
                        outcome = _extract_outcome(value)
                        if outcome is None:
                            errors.append(
                                f"Invalid outcome for part {part!r}: {value!r}"
                            )
                            continue
                        outcomes[str(part)] = outcome

    return outcomes, errors


def _format_test_id(test_id: tuple[str, str]) -> str:
    classname, name = test_id
    return f"{classname}::{name}" if classname else name


def _format_sample(items: list[str], limit: int = _SAMPLE_LIMIT) -> list[str]:
    rendered = [f"- `{item}`" for item in items[:limit]]
    if len(items) > limit:
        rendered.append(f"- ... and {len(items) - limit} more")
    return rendered


def _verify_collected(
    collected_path: str | Path,
    paths: Sequence[str | Path],
    *,
    total_passed: int,
    total_failed: int,
    total_errors: int,
    total_skipped: int,
    no_skips: bool,
) -> tuple[bool, list[str]]:
    lines = ["", "### Collected test ID verification", ""]
    path = Path(collected_path)
    if not path.is_file():
        lines.append(f"FAIL: collected nodeid file not found: `{collected_path}`")
        return False, lines

    collected_list = parse_collected_nodeids(path.read_text(encoding="utf-8"))
    executed_list = extract_junit_testcases(paths)

    collected_counts = Counter(collected_list)
    executed_counts = Counter(executed_list)

    collected_dups = sorted(
        (tid, count) for tid, count in collected_counts.items() if count > 1
    )
    executed_dups = sorted(
        (tid, count) for tid, count in executed_counts.items() if count > 1
    )

    collected_set = set(collected_counts)
    executed_set = set(executed_counts)
    missing = sorted(collected_set - executed_set)
    unexpected = sorted(executed_set - collected_set)

    count_ok = (
        len(collected_list) > 0
        and len(collected_list) == total_passed + total_skipped
        and total_failed == 0
        and total_errors == 0
        and (not no_skips or total_skipped == 0)
    )
    ok = (
        count_ok
        and not collected_dups
        and not executed_dups
        and not missing
        and not unexpected
    )

    lines += [
        "| Check | Count | Status |",
        "|---|---:|---|",
        f"| Collected | {len(collected_list)} | "
        f"{'OK' if len(collected_list) > 0 else 'FAIL'} |",
        f"| Executed (total) | {len(executed_list)} | "
        f"{'OK' if len(executed_list) == len(collected_list) else 'FAIL'} |",
        f"| Executed (unique) | {len(executed_set)} | "
        f"{'OK' if len(executed_set) == len(collected_set) else 'FAIL'} |",
        f"| Passed + Skipped | {total_passed + total_skipped} | "
        f"{'OK' if count_ok else 'FAIL'} |",
        f"| Duplicate executed IDs | {len(executed_dups)} | "
        f"{'OK' if not executed_dups else 'FAIL'} |",
        f"| Missing (`collected - executed`) | {len(missing)} | "
        f"{'OK' if not missing else 'FAIL'} |",
        f"| Unexpected (`executed - collected`) | {len(unexpected)} | "
        f"{'OK' if not unexpected else 'FAIL'} |",
    ]

    if len(collected_list) == 0:
        lines += ["", "FAIL: 0 tests collected from `--verify-collected`."]
    if collected_dups:
        lines += ["", "Duplicate IDs in collected list:"]
        lines += _format_sample(
            [f"{_format_test_id(tid)} (x{count})" for tid, count in collected_dups]
        )
    if executed_dups:
        lines += ["", "Duplicate executed test IDs across JUnit reports:"]
        lines += _format_sample(
            [f"{_format_test_id(tid)} (x{count})" for tid, count in executed_dups]
        )
    if missing:
        lines += ["", "Missing test IDs (`collected - executed`):"]
        lines += _format_sample([_format_test_id(tid) for tid in missing])
    if unexpected:
        lines += ["", "Unexpected test IDs (`executed - collected`):"]
        lines += _format_sample([_format_test_id(tid) for tid in unexpected])
    if not count_ok:
        lines += [
            "",
            (
                "Count invariant violated: "
                f"collected={len(collected_list)}, "
                f"passed={total_passed}, skipped={total_skipped}, "
                f"failed={total_failed}, errors={total_errors}, "
                f"no_skips={no_skips}."
            ),
        ]

    return ok, lines


def _verify_parts(
    part_results_json: str | None,
    part_status_dir: str | None,
    expect_parts_raw: str | None,
) -> tuple[bool, list[str]]:
    lines = ["", "### Matrix part outcomes", ""]
    outcomes, load_errors = load_part_results(
        part_results_json=part_results_json,
        part_status_dir=part_status_dir,
    )
    expected: list[str] = []
    if expect_parts_raw:
        expected = [p.strip() for p in expect_parts_raw.split(",") if p.strip()]

    ordered_parts = list(expected)
    for part in sorted(outcomes):
        if part not in ordered_parts:
            ordered_parts.append(part)

    missing_parts: list[str] = []
    failed_parts: list[tuple[str, str]] = []

    lines += ["| Part | Outcome | Status |", "|---|---|---|"]
    for part in ordered_parts:
        if part not in outcomes:
            missing_parts.append(part)
            lines.append(f"| {part} | missing | FAIL |")
        else:
            outcome = outcomes[part]
            status = "OK" if outcome == "success" else "FAIL"
            if outcome != "success":
                failed_parts.append((part, outcome))
            lines.append(f"| {part} | {outcome} | {status} |")

    ok = not load_errors and not missing_parts and not failed_parts
    if not expected and not outcomes:
        ok = False
        lines += ["", "FAIL: no part outcomes found."]
    if load_errors:
        lines += ["", "Part status load errors:"]
        lines += [f"- {err}" for err in load_errors]
    if missing_parts:
        lines += ["", f"Missing expected parts: {', '.join(missing_parts)}"]
    if failed_parts:
        details = ", ".join(f"{part}={outcome}" for part, outcome in failed_parts)
        lines += ["", f"Non-success parts: {details}"]

    return ok, lines


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", required=True)
    parser.add_argument("--no-skips", action="store_true")
    parser.add_argument("--check-only", action="store_true")
    parser.add_argument(
        "--merge-junit",
        help="Write a single merged <testsuites> XML combining all input JUnit XMLs.",
    )
    parser.add_argument(
        "--verify-collected",
        help="Verify executed JUnit test IDs against pytest --collect-only -q output.",
    )
    parser.add_argument(
        "--part-results-json",
        help="JSON string or file mapping part name -> outcome string.",
    )
    parser.add_argument(
        "--part-status-dir",
        help="Directory containing per-part `part-result.json` files.",
    )
    parser.add_argument(
        "--expect-parts",
        help="Comma-separated list of expected part names that must all succeed.",
    )
    parser.add_argument("patterns", nargs="+")
    return parser


def run(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    paths = sorted(
        {p for pattern in args.patterns for p in glob.glob(pattern, recursive=True)}
    )
    if args.merge_junit:
        merge_resolved = Path(args.merge_junit).resolve()
        paths = [p for p in paths if Path(p).resolve() != merge_resolved]
    lines = [f"### {args.label} test results", ""]
    lines += [
        "| Report | Pass | Fail | Error | Skip |",
        "|---|---:|---:|---:|---:|",
    ]
    total_passed = 0
    total_failed = 0
    total_errors = 0
    skipped = 0
    failed = 0
    for path in paths:
        root = ET.parse(path).getroot()
        cases = list(root.iter("testcase"))
        counts = dict(passed=0, failed=0, errors=0, skipped=0)
        reasons = []
        for case in cases:
            skip = case.find("skipped")
            if skip is not None:
                counts["skipped"] += 1
                reason = skip.get("message") or skip.text or "No reason supplied"
                name = f"{case.get('classname', '')}.{case.get('name', '')}"
                reasons.append(f"- `{name}`: {reason}")
            elif case.find("error") is not None:
                counts["errors"] += 1
            elif case.find("failure") is not None:
                counts["failed"] += 1
            else:
                counts["passed"] += 1
        # Some collection errors are suite-level rather than testcase children.
        suite_errors = sum(int(s.get("errors", 0)) for s in root.iter("testsuite"))
        counts["errors"] = max(counts["errors"], suite_errors)
        total_passed += counts["passed"]
        total_failed += counts["failed"]
        total_errors += counts["errors"]
        skipped += counts["skipped"]
        failed += counts["failed"] + counts["errors"]
        lines.append(
            f"| {path} | {counts['passed']} | {counts['failed']} "
            f"| {counts['errors']} | {counts['skipped']} |"
        )
        lines.extend(["", *reasons, ""] if reasons else [])
    if not paths:
        lines += [
            "",
            "No junit was produced; setup or the test command did not finish.",
        ]

    if args.merge_junit:
        merge_junit_files(paths, args.merge_junit)

    verify_ok = True
    if args.verify_collected:
        verify_ok, verify_lines = _verify_collected(
            args.verify_collected,
            paths,
            total_passed=total_passed,
            total_failed=total_failed,
            total_errors=total_errors,
            total_skipped=skipped,
            no_skips=args.no_skips,
        )
        lines.extend(verify_lines)

    parts_ok = True
    if args.part_results_json or args.part_status_dir or args.expect_parts:
        parts_ok, part_lines = _verify_parts(
            args.part_results_json,
            args.part_status_dir,
            args.expect_parts,
        )
        lines.extend(part_lines)

    text = "\n".join(lines) + "\n"
    print(text)
    if not args.check_only and os.environ.get("CI_ARTIFACTS"):
        directory = Path(os.environ["CI_ARTIFACTS"])
        directory.mkdir(parents=True, exist_ok=True)
        with (directory / "summary.md").open("a") as output:
            output.write(text)
    if not args.check_only and os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as output:
            output.write(text)
    if (
        not paths
        or failed
        or (args.no_skips and skipped)
        or not verify_ok
        or not parts_ok
    ):
        return 1
    return 0


def main() -> None:
    code = run()
    if code:
        raise SystemExit(code)


if __name__ == "__main__":
    main()
