"""Write counts and every skipped testcase to the Actions summary."""

import argparse
import glob
import os
import xml.etree.ElementTree as ET
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", required=True)
    parser.add_argument("--no-skips", action="store_true")
    parser.add_argument("--check-only", action="store_true")
    parser.add_argument("patterns", nargs="+")
    args = parser.parse_args()
    paths = sorted({p for pattern in args.patterns for p in glob.glob(pattern)})
    lines = [f"### {args.label} test results", ""]
    lines += [
        "| Report | Pass | Fail | Error | Skip |",
        "|---|---:|---:|---:|---:|",
    ]
    skipped = failed = 0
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
    if not paths or failed or (args.no_skips and skipped):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
