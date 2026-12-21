"""Prepare a compact git-readable result bundle without querying GitHub APIs."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

LOG_LIMIT = 2 * 1024 * 1024
ALLOWED = {".md", ".txt", ".html", ".xml", ".json", ".jsonl", ".log", ".png"}
EXCLUDED = {"dist", "node_modules", ".git", ".ci-tmp", "__pycache__"}


def artifact_root(incoming, job):
    directory = incoming / job
    # upload-artifact uses a common ancestor when dist and reports are uploaded.
    for candidate in (directory / "ci-artifacts" / job, directory / job, directory):
        if candidate.is_dir():
            return candidate
    return None


def copy_results(source, destination):
    copied = []
    if source is None:
        return copied
    for path in sorted(source.rglob("*")):
        relative = path.relative_to(source)
        if EXCLUDED.intersection(relative.parts):
            continue
        if path.is_symlink() or not path.is_file():
            continue
        if not path.resolve().is_relative_to(source.resolve()):
            continue
        if path.suffix.lower() not in ALLOWED:
            continue
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        size = path.stat().st_size
        truncated = path.suffix.lower() in {".log", ".jsonl"} and size > LOG_LIMIT
        # Bounded memory even for very large install/test logs.
        with path.open("rb") as input_file:
            if truncated:
                input_file.seek(-LOG_LIMIT, 2)
            body = input_file.read()
        if truncated and path.suffix.lower() == ".jsonl":
            # Drop a possibly incomplete first record, retaining valid JSON lines.
            split = body.find(b"\n")
            if split >= 0:
                body = body[split + 1 :]
        target.write_bytes(body)
        copied.append(
            {
                "path": str(relative),
                "source_bytes": size,
                "bytes": len(body),
                "tail_only": truncated,
            }
        )
    return copied


def main():
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("GitHub Actions only")
    branch = os.environ["GITHUB_REF_NAME"]
    parts = branch.split("/")
    if branch.startswith("/") or any(part in {"", ".", ".."} for part in parts):
        raise SystemExit("Unsafe result branch directory")
    run_id, attempt = os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_RUN_ATTEMPT"]
    if not run_id.isdigit() or not attempt.isdigit():
        raise SystemExit("Invalid run identifier")
    relative = Path(*parts) / f"{run_id}-{attempt}"
    payload = Path(os.environ["CI_RESULTS_PAYLOAD"])
    destination = payload / relative
    destination.mkdir(parents=True, exist_ok=True)
    incoming = Path(os.environ["CI_RESULTS_INCOMING"])
    needs = json.loads(os.environ["CI_NEEDS_JSON"])
    downloads = json.loads(os.environ["CI_DOWNLOAD_STEPS_JSON"])
    status = {
        "commit_sha": os.environ["GITHUB_SHA"],
        "ref": os.environ["GITHUB_REF"],
        "branch": branch,
        "repository": os.environ["GITHUB_REPOSITORY"],
        "run_id": run_id,
        "attempt": attempt,
        "run_url": (
            f"{os.environ['GITHUB_SERVER_URL']}/{os.environ['GITHUB_REPOSITORY']}"
            f"/actions/runs/{run_id}/attempts/{attempt}"
        ),
        "collected_utc": datetime.now(timezone.utc).isoformat(),
        "jobs": {},
        "artifact_downloads": {},
    }
    summary = [
        "# Heavy tests results",
        "",
        f"Source: `{branch}` @ `{status['commit_sha']}`",
        f"Run: {status['run_url']}",
        "",
    ]
    for job in ("backend", "binance", "frontend"):
        value = needs.get(job, {})
        encoded = value.get("outputs", {}).get("steps_json")
        steps = json.loads(encoded) if encoded else {}
        source = artifact_root(incoming, job)
        files = copy_results(source, destination / job)
        status["jobs"][job] = {
            "result": value.get("result", "unavailable"),
            "steps": {
                name: {
                    "outcome": data.get("outcome", "unavailable"),
                    "conclusion": data.get("conclusion", "unavailable"),
                }
                for name, data in steps.items()
            },
            "step_outputs_available": bool(encoded),
            "artifact_present": source is not None,
            "files": files,
        }
        download = downloads.get(f"{job}_artifact", {})
        status["artifact_downloads"][job] = {
            "outcome": download.get("outcome", "unavailable"),
            "conclusion": download.get("conclusion", "unavailable"),
        }
        summary += [f"## {job}: {value.get('result', 'unavailable')}", ""]
        summary += ["| Step | Outcome |", "|---|---|"]
        for name, data in status["jobs"][job]["steps"].items():
            summary.append(f"| {name} | {data['outcome']} |")
        if not encoded:
            summary.append("Step outputs unavailable (for example, job cancelled).")
        saved = destination / job / "summary.md"
        if saved.exists():
            summary += ["", saved.read_text(errors="replace"), ""]
        elif source is None:
            summary += ["", "Artifact unavailable; see job and download outcomes.", ""]
    (destination / "status.json").write_text(json.dumps(status, indent=2) + "\n")
    (destination / "SUMMARY.md").write_text("\n".join(summary) + "\n")
    with Path(os.environ["GITHUB_ENV"]).open("a") as output:
        output.write(f"CI_RESULTS_RELATIVE={relative.as_posix()}\n")
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as output:
        output.write("\n".join(summary) + "\n")
    print(f"Prepared compact results: {relative}")


if __name__ == "__main__":
    main()
