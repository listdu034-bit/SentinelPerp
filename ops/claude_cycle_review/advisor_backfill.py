#!/usr/bin/env python3
"""Robust backfill driver for deep cycle reports: advisor writes, Claude audits.

Backlog reports for complete, reviewed Binance cycles are written by the advisor
agent (agy, own quota) inside its worktree (.cycle_reports/, git-excluded),
validated by deterministic code lint, and audited by Claude Sonnet via the host
helper.

Safety guarantees:
- Releases claims (--release-claims) on exit, SIGTERM/SIGINT, blocked advisor,
  and per-cycle missing/invalid advisor JSON so rows never leak in 'running'.
- Runs up to MAX_PASSES (default 3) over remaining incomplete cycle IDs and logs
  export stderr diagnostics whenever a batch exports fewer tasks than expected.
- Waits until all expected output files exist with mtime > prompt time AND the
  advisor agent is idle (agent_status != 'working') for 30s before reading.
- Never auto-answers agent permission dialogs (the only pane key sent is the
  single `alt+m` submit key 4s after `herdr agent prompt`); if an agent is
  'blocked' for > 2 min, logs cleanly, releases claims, and stops.
- Supports parallel writer agents via `--shard K --nshard N` (`cycle_id % N == K`)
  with per-agent run tags/folders and `gemini (<agent> agy)` model labels.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

DEFAULT_ROOT = "/root/.herdr/worktrees/SentinelPerp/advisor/.cycle_reports"
DEFAULT_COMPOSE_FILE = "/root/SentinelPerp/docker-compose.yml"
DEFAULT_HELPER = "/root/ops-tools/claude_cycle_review_helper.py"
DEFAULT_CLAUDE_BIN = "/root/.local/bin/claude"
DEFAULT_ADVISOR_AGENT = "advisor"
DEFAULT_PANE = "w4:p1"
DEFAULT_SHARD = 0
DEFAULT_NSHARD = 1
DEFAULT_SUBMIT_DELAY_SECONDS = 4.0
DEFAULT_ADVISOR_MODEL = "gemini (advisor agy)"
DEFAULT_WRITER_MODEL = "claude-opus-5-5"
DEFAULT_AUDITOR_MODEL = "claude-sonnet-5-5"
DEFAULT_PATCH_PROMPT_VERSION = "cycle-report-v4"
DEFAULT_BATCH_SIZE = 3
DEFAULT_MAX_PASSES = 3
DEFAULT_IDLE_REQUIRED_SECONDS = 30.0
DEFAULT_BLOCKED_LIMIT_SECONDS = 120.0
DEFAULT_WAIT_TIMEOUT_SECONDS = 1500.0
DEFAULT_POLL_SECONDS = 10.0
DEFAULT_LIMIT_SLEEP_SECONDS = 1800

_CODE_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.IGNORECASE)
_STATUS_KV_RE = re.compile(
    r'"?agent_status"?\s*[:=]\s*"?([a-zA-Z_-]+)"?', re.IGNORECASE
)

BACKLOG_SQL = """
SELECT c.id
FROM bn.library_cycles c
WHERE c.status = 'complete'
  AND c.direction = 'up'
  AND c.end_at IS NOT NULL
  AND coalesce(c.end_reason, '') <> 'unverified'
  AND EXISTS (
      SELECT 1 FROM bn.library_cycle_reviews rev
      WHERE rev.cycle_id = c.id
        AND rev.applied IS TRUE
        AND (
            rev.verdict IN ('keep', 'adjust')
            OR (
                rev.verdict = 'merge_next'
                AND (rev.new_bounds->>'end_at') IS NOT NULL
            )
        )
  )
  AND NOT EXISTS (
      SELECT 1 FROM bn.library_cycle_reports r
      WHERE r.cycle_id = c.id
        AND r.status IN ('passed', 'flagged')
        AND coalesce(r.last_cycle_status, 'complete') <> 'open'
  )
ORDER BY (c.start_at >= '2026-12-21 16:00+00') DESC, c.start_at DESC;
"""


PATCH_BACKLOG_SQL_TEMPLATE = """
SELECT c.id
FROM bn.library_cycles c
JOIN bn.library_cycle_reports r ON r.cycle_id = c.id
WHERE c.status = 'complete'
  AND c.direction = 'up'
  AND c.end_at IS NOT NULL
  AND coalesce(c.end_reason, '') <> 'unverified'
  AND EXISTS (
      SELECT 1 FROM bn.library_cycle_reviews rev
      WHERE rev.cycle_id = c.id
        AND rev.applied IS TRUE
        AND (
            rev.verdict IN ('keep', 'adjust')
            OR (
                rev.verdict = 'merge_next'
                AND (rev.new_bounds->>'end_at') IS NOT NULL
            )
        )
  )
  AND r.report IS NOT NULL
  AND r.status IN ('passed', 'flagged')
  AND coalesce(r.last_cycle_status, 'complete') <> 'open'
  AND coalesce(r.prompt_version, '') <> '{pv}'
  AND NOT (
      coalesce(r.audit->'patch_state'->>'target_prompt_version', '') = '{pv}'
      AND coalesce(r.audit->'patch_state'->>'stage', '') IN ('flagged', 'failed')
  )
ORDER BY (c.start_at >= '2026-12-21 16:00+00') DESC, c.start_at DESC;
"""


def build_backlog_sql(
    prompt_version: str | None = None,
    *,
    patch: bool = False,
) -> str:
    """Return backlog SQL for fresh/rewrite runs or --patch upgrades."""
    pv = (prompt_version or "").strip()
    if patch:
        target_pv = pv or DEFAULT_PATCH_PROMPT_VERSION
        escaped = target_pv.replace("'", "''")
        return PATCH_BACKLOG_SQL_TEMPLATE.format(pv=escaped)
    if not pv:
        return BACKLOG_SQL
    escaped = pv.replace("'", "''")
    return BACKLOG_SQL.replace(
        "AND coalesce(r.last_cycle_status, 'complete') <> 'open'",
        "AND coalesce(r.last_cycle_status, 'complete') <> 'open'\n"
        f"        AND coalesce(r.prompt_version, '') = '{escaped}'",
    )


def build_export_cmd(
    reports_cmd: Sequence[str],
    ids: Sequence[int],
    *,
    pending_only: bool,
    patch: bool = False,
) -> list[str]:
    """Build container CLI command for exporting a batch of report tasks."""
    cmd = [
        *reports_cmd,
        "--report-export",
        str(len(ids)),
        "--cycle-ids",
        ",".join(str(x) for x in ids),
    ]
    if pending_only:
        cmd.append("--pending-only")
    if patch:
        cmd.append("--patch")
    return cmd


class AdvisorBlockedError(RuntimeError):
    """Raised when the advisor agent stays blocked beyond the allowed window."""


class ShutdownRequestedError(RuntimeError):
    """Raised on SIGTERM/SIGINT so the driver releases claims and exits cleanly."""


def default_advisor_model(agent: str) -> str:
    """Return the default model label for a writer agent."""
    name = (agent or DEFAULT_ADVISOR_AGENT).strip() or DEFAULT_ADVISOR_AGENT
    return f"gemini ({name} agy)"


def make_run_tag(
    now: float | None = None,
    pid: int | None = None,
    agent: str | None = None,
) -> str:
    """Return a unique run tag so parallel/restarted runs never collide."""
    ts = time.strftime("r%m%d%H%M%S", time.gmtime(now))
    proc_id = os.getpid() if pid is None else int(pid)
    if agent:
        slug = re.sub(r"[^a-zA-Z0-9_-]+", "-", agent.strip()).strip("-")
        if slug:
            return f"{ts}-{slug}-{proc_id}"
    return f"{ts}-{proc_id}"


def filter_shard_ids(
    ids: Sequence[int], shard: int = DEFAULT_SHARD, nshard: int = DEFAULT_NSHARD
) -> list[int]:
    """Filter cycle IDs to one shard (cycle_id % nshard == shard)."""
    total = int(nshard)
    index = int(shard)
    if total < 1:
        raise ValueError(f"nshard must be >= 1, got {total}")
    if not (0 <= index < total):
        raise ValueError(f"shard must be in [0, {total - 1}], got {index}")
    if total == 1:
        return [int(x) for x in ids]
    return [int(x) for x in ids if int(x) % total == index]


def build_submit_cmd(pane: str) -> list[str]:
    """Return the herdr command to submit a queued prompt in agy's pane."""
    target = (pane or DEFAULT_PANE).strip() or DEFAULT_PANE
    return ["herdr", "pane", "send-keys", target, "alt+m"]


def chunk_batches(ids: Sequence[int], batch_size: int) -> list[list[int]]:
    """Split cycle IDs into fixed-size batches preserving order."""
    size = max(1, int(batch_size))
    items = [int(x) for x in ids]
    return [items[i : i + size] for i in range(0, len(items), size)]


def should_continue_pass(
    remaining_ids: Sequence[int],
    pass_num: int,
    max_passes: int = DEFAULT_MAX_PASSES,
) -> bool:
    """Return True if another pass should run over remaining incomplete IDs."""
    return bool(remaining_ids) and 1 <= int(pass_num) <= int(max_passes)


def parse_advisor_status(raw_output: str) -> str:
    """Parse agent_status from `herdr agent get advisor` JSON or text output."""
    text = (raw_output or "").strip()
    if not text:
        return "unknown"
    try:
        doc = json.loads(text)
        if isinstance(doc, dict):
            val = doc.get("agent_status") or doc.get("status")
            if isinstance(val, str) and val.strip():
                return val.strip().lower()
    except json.JSONDecodeError:
        pass
    match = _STATUS_KV_RE.search(text)
    if match:
        return match.group(1).strip().lower()
    return "unknown"


def evaluate_wait_state(
    *,
    expected_ids: set[int],
    fresh_ids: set[int],
    agent_status: str,
    idle_seconds: float,
    blocked_seconds: float,
    idle_required: float = DEFAULT_IDLE_REQUIRED_SECONDS,
    blocked_limit: float = DEFAULT_BLOCKED_LIMIT_SECONDS,
) -> str:
    """Pure state transition for advisor wait loop: 'blocked_abort'|'done'|'wait'."""
    status = (agent_status or "unknown").strip().lower()
    if status == "blocked" and blocked_seconds > blocked_limit:
        return "blocked_abort"
    if expected_ids <= fresh_ids and status != "working":
        if idle_seconds >= idle_required:
            return "done"
    return "wait"


def list_fresh_json_ids(
    out_dir: str | Path,
    expected_ids: set[int],
    prompt_mtime: float,
) -> set[int]:
    """Return expected cycle IDs whose output file exists with mtime > prompt_mtime."""
    root = Path(out_dir)
    if not root.is_dir():
        return set()
    fresh: set[int] = set()
    for cid in expected_ids:
        path = root / f"{cid}.json"
        try:
            st = path.stat()
        except OSError:
            continue
        if st.st_size > 0 and st.st_mtime > prompt_mtime:
            fresh.add(cid)
    return fresh


def collect_fresh_outputs(
    out_dir: str | Path,
    expected_ids: Sequence[int],
    prompt_mtime: float,
) -> tuple[dict[int, dict[str, Any]], list[int], dict[int, str]]:
    """Read and validate advisor JSON outputs newer than prompt_mtime.

    Returns (valid_by_id, bad_or_missing_ids, reasons_by_id).
    """
    root = Path(out_dir)
    valid: dict[int, dict[str, Any]] = {}
    bad: list[int] = []
    reasons: dict[int, str] = {}
    for cid in [int(x) for x in expected_ids]:
        path = root / f"{cid}.json"
        if not path.is_file():
            bad.append(cid)
            reasons[cid] = "missing"
            continue
        try:
            st = path.stat()
        except OSError as exc:
            bad.append(cid)
            reasons[cid] = f"stat_error({type(exc).__name__})"
            continue
        if st.st_mtime <= prompt_mtime:
            bad.append(cid)
            reasons[cid] = "stale_mtime"
            continue
        try:
            txt = path.read_text(encoding="utf-8").strip()
            txt = _CODE_FENCE_RE.sub("", txt).strip()
            parsed = json.loads(txt)
        except Exception as exc:
            bad.append(cid)
            reasons[cid] = f"invalid_json({type(exc).__name__})"
            continue
        if not isinstance(parsed, dict):
            bad.append(cid)
            reasons[cid] = "non_object_json"
            continue
        valid[cid] = parsed
    return valid, bad, reasons


def format_export_stderr(stderr_text: str) -> str:
    """Compact container export stderr diagnostics for single-line logging."""
    cleaned = re.sub(r"\s+", " ", (stderr_text or "").strip())
    return cleaned[:400]


def build_advisor_prompt(
    input_paths: Sequence[str],
    out_dir: str,
    *,
    patch: bool = False,
) -> str:
    """Build explicit file-scoped advisor prompt (no folder listing or shell)."""
    in_list = " ".join(input_paths)
    mode_lead = (
        "Report-patching task (NOT a rewrite from scratch; patch the existing "
        "report included in user_prompt while preserving valid conclusions and "
        "listing every contradiction fix in top-level patch_notes). "
        if patch
        else "Report-writing task (not a review). "
    )
    return (
        f"{mode_lead}"
        "Read ONLY these files (do NOT list any folder, do NOT run any shell "
        f"command): {in_list} . "
        "Each file contains system_prompt (your rules — follow them strictly), "
        "user_prompt (the data pack and instructions), and json_schema. "
        "For each input file, write ONE valid JSON object matching its "
        f"json_schema to {out_dir}/<cycle_id>.json "
        "(pure JSON only, no markdown fences). "
        "Each phase MUST include family_signals with all 9 non-empty keys "
        "(price_path, volume_trades, taker_cvd, oi, funding, basis_mark_index, "
        "ratios_3, liquidations, orderbook): cite BJ hour + pack numbers, or "
        "'无明显信号' or '未采集' (never turn '-' into 0). "
        "Include top-level patch_notes (list of {location, old, new, reason}; "
        "empty [] if no corrections). "
        "Write in simplified Chinese, plain words. Use only numbers present in "
        "the pack; never sum or invent numbers; no forward predictions. "
        "Do not run shell commands or touch any other path. "
        "Main session only, no subagents. Stop when all files are written."
    )


def _log(*parts: Any) -> None:
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    print(stamp, "[advisor_backfill]", *parts, flush=True)


def _sh(cmd: Sequence[str], inp: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(list(cmd), input=inp, capture_output=True, text=True)


class BackfillDriver:
    """Thin stateful driver coordinating container CLI, advisor agent, and auditor."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.root = Path(args.root)
        self.compose_base = [
            "docker",
            "compose",
            "-f",
            args.compose_file,
            "exec",
            "-T",
        ]
        self.reports_cmd = [
            *self.compose_base,
            "api",
            "python",
            "-m",
            "backend.library.cycle_reports",
        ]
        self.helper_cmd = [
            "python3",
            args.helper,
            "--parallel",
            str(args.parallel),
            "--timeout",
            str(args.audit_timeout),
            "--model",
            args.writer_model,
            "--auditor-model",
            args.auditor_model,
            "--claude-bin",
            args.claude_bin,
        ]
        self.run_tag = make_run_tag(agent=args.advisor_agent)
        self.active_claimed: set[int] = set()
        self.stop_requested = False

    def request_stop(self, signum: int, _frame: Any) -> None:
        self.stop_requested = True
        _log(f"received signal {signum}; releasing claims and stopping")
        raise ShutdownRequestedError(f"signal {signum}")

    def backlog_ids(self) -> list[int]:
        cmd = [
            *self.compose_base,
            "timescaledb",
            "sh",
            "-c",
            'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At',
        ]
        res = _sh(
            cmd,
            build_backlog_sql(self.args.prompt_version, patch=bool(self.args.patch)),
        )
        if res.returncode != 0:
            _log("backlog query failed:", format_export_stderr(res.stderr))
            return []
        all_ids = [int(x) for x in res.stdout.split() if x.strip().isdigit()]
        return filter_shard_ids(all_ids, shard=self.args.shard, nshard=self.args.nshard)

    def release_claims(self, cycle_ids: Sequence[int]) -> None:
        ids = sorted({int(x) for x in cycle_ids})
        if not ids:
            return
        cmd = [
            *self.reports_cmd,
            "--release-claims",
            "--cycle-ids",
            ",".join(str(x) for x in ids),
        ]
        res = _sh(cmd)
        if res.returncode == 0:
            _log("released claims:", format_export_stderr(res.stdout))
        else:
            _log(
                f"release-claims failed ids={ids}:",
                format_export_stderr(res.stderr),
            )
        self.active_claimed.difference_update(ids)

    def export_batch(
        self, ids: Sequence[int], *, pending_only: bool
    ) -> tuple[list[dict[str, Any]], str]:
        cmd = build_export_cmd(
            self.reports_cmd,
            ids,
            pending_only=pending_only,
            patch=bool(self.args.patch),
        )
        res = _sh(cmd)
        err_note = format_export_stderr(res.stderr)
        if err_note:
            _log(f"export stderr (ids={list(ids)}):", err_note)
        if res.returncode != 0:
            _log(f"export failed rc={res.returncode} ids={list(ids)}")
            return [], err_note
        tasks = [json.loads(line) for line in res.stdout.splitlines() if line.strip()]
        for task in tasks:
            self.active_claimed.add(int(task["cycle_id"]))
        return tasks, err_note

    def apply_responses(self, lines: Sequence[dict[str, Any]]) -> str:
        if not lines:
            return "none"
        payload = "\n".join(json.dumps(x, ensure_ascii=False) for x in lines) + "\n"
        res = _sh([*self.reports_cmd, "--apply-responses"], payload)
        applied_ids = [int(x["cycle_id"]) for x in lines]
        if res.returncode == 0:
            self.active_claimed.difference_update(applied_ids)
        out = re.sub(r"\s+", " ", res.stdout.strip())[:300]
        err = format_export_stderr(res.stderr)
        return f"{out} {err}".strip()

    def advisor_write(
        self, tasks: Sequence[dict[str, Any]], tag: str
    ) -> list[dict[str, Any]]:
        in_dir = self.root / "in" / tag
        out_dir = self.root / "out" / tag
        in_dir.mkdir(parents=True, exist_ok=True)
        out_dir.mkdir(parents=True, exist_ok=True)

        input_paths: list[str] = []
        expected_ids: list[int] = []
        for task in tasks:
            cid = int(task["cycle_id"])
            expected_ids.append(cid)
            in_file = in_dir / f"{cid}.json"
            payload = {
                k: task[k]
                for k in (
                    "cycle_id",
                    "symbol",
                    "system_prompt",
                    "user_prompt",
                    "json_schema",
                )
            }
            in_file.write_text(
                json.dumps(payload, ensure_ascii=False, indent=1),
                encoding="utf-8",
            )
            input_paths.append(str(in_file))

        prompt_sent_at = time.time()
        msg = build_advisor_prompt(
            input_paths, str(out_dir), patch=bool(self.args.patch)
        )
        prompted = False
        for attempt in range(1, 4):
            res = _sh(["herdr", "agent", "prompt", self.args.advisor_agent, msg])
            if res.returncode == 0:
                prompted = True
                break
            _log(
                f"herdr prompt attempt={attempt} failed:",
                format_export_stderr(res.stderr),
            )
            time.sleep(3)
        if not prompted:
            _log(
                f"failed to prompt {self.args.advisor_agent} "
                f"for ids={expected_ids}; releasing claims"
            )
            self.release_claims(expected_ids)
            return []

        if self.args.submit_delay > 0:
            time.sleep(self.args.submit_delay)
        submit_res = _sh(build_submit_cmd(self.args.pane))
        if submit_res.returncode != 0:
            _log(
                f"herdr submit key failed (pane={self.args.pane}):",
                format_export_stderr(submit_res.stderr),
            )

        expected_set = set(expected_ids)
        deadline = time.time() + self.args.wait_timeout
        idle_since: float | None = None
        blocked_since: float | None = None

        while time.time() < deadline:
            if self.stop_requested:
                raise ShutdownRequestedError("stop requested")
            time.sleep(self.args.poll_seconds)
            now_ts = time.time()
            st_res = _sh(["herdr", "agent", "get", self.args.advisor_agent])
            agent_status = parse_advisor_status(st_res.stdout)
            fresh_ids = list_fresh_json_ids(out_dir, expected_set, prompt_sent_at)

            if agent_status == "blocked":
                if blocked_since is None:
                    blocked_since = now_ts
                    _log(
                        f"advisor is blocked (tag={tag}); waiting up to "
                        f"{self.args.blocked_limit:.0f}s (no auto-answer)"
                    )
            else:
                blocked_since = None

            if expected_set <= fresh_ids and agent_status != "working":
                if idle_since is None:
                    idle_since = now_ts
            else:
                idle_since = None

            idle_elapsed = (now_ts - idle_since) if idle_since is not None else 0.0
            blocked_elapsed = (
                (now_ts - blocked_since) if blocked_since is not None else 0.0
            )
            state = evaluate_wait_state(
                expected_ids=expected_set,
                fresh_ids=fresh_ids,
                agent_status=agent_status,
                idle_seconds=idle_elapsed,
                blocked_seconds=blocked_elapsed,
                idle_required=self.args.idle_required,
                blocked_limit=self.args.blocked_limit,
            )
            if state == "blocked_abort":
                raise AdvisorBlockedError(
                    f"advisor stayed blocked > {self.args.blocked_limit:.0f}s "
                    f"(tag={tag})"
                )
            if state == "done":
                break

        valid_by_id, bad_ids, reasons = collect_fresh_outputs(
            out_dir, expected_ids, prompt_sent_at
        )
        if bad_ids:
            detail = ", ".join(f"{cid}={reasons[cid]}" for cid in bad_ids)
            _log(f"advisor missing/invalid outputs ({tag}): {detail}; releasing claims")
            self.release_claims(bad_ids)

        responses: list[dict[str, Any]] = []
        for task in tasks:
            cid = int(task["cycle_id"])
            if cid not in valid_by_id:
                continue
            resp_item: dict[str, Any] = {
                "cycle_id": cid,
                "response": valid_by_id[cid],
                "model": self.args.advisor_model,
                "task_type": task["task_type"],
                "prompt_version": task["prompt_version"],
            }
            if task.get("patch"):
                resp_item["patch"] = True
            responses.append(resp_item)
        return responses

    def claude_audit(self, tasks: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
        payload = "\n".join(json.dumps(t, ensure_ascii=False) for t in tasks) + "\n"
        res = _sh(self.helper_cmd, payload)
        responses = [
            json.loads(line) for line in res.stdout.splitlines() if line.strip()
        ]
        if res.returncode == 75:
            _log(
                f"claude subscription limit hit during audit; "
                f"sleeping {self.args.limit_sleep}s"
            )
            # Release any audited IDs that did not return a response before sleeping
            done_ids = {int(x["cycle_id"]) for x in responses}
            unreturned = [
                int(t["cycle_id"]) for t in tasks if int(t["cycle_id"]) not in done_ids
            ]
            if unreturned:
                self.release_claims(unreturned)
            if responses:
                _log(
                    "applying completed audits before backoff:",
                    self.apply_responses(responses),
                )
                responses = []
            time.sleep(self.args.limit_sleep)
        elif res.returncode != 0:
            _log(
                f"claude audit helper failed rc={res.returncode}:",
                format_export_stderr(res.stderr),
            )
            done_ids = {int(x["cycle_id"]) for x in responses}
            unreturned = [
                int(t["cycle_id"]) for t in tasks if int(t["cycle_id"]) not in done_ids
            ]
            if unreturned:
                self.release_claims(unreturned)
        return responses

    def run(self) -> int:
        _log(
            f"start agent={self.args.advisor_agent} pane={self.args.pane} "
            f"shard={self.args.shard}/{self.args.nshard} "
            f"model={self.args.advisor_model!r} run_tag={self.run_tag} "
            f"patch={self.args.patch} "
            f"batch={self.args.batch_size} max_passes={self.args.max_passes} "
            f"root={self.root}"
        )
        try:
            for pass_num in range(1, self.args.max_passes + 1):
                ids = self.backlog_ids()
                if not should_continue_pass(ids, pass_num, self.args.max_passes):
                    _log(f"pass {pass_num}: backlog empty; done")
                    return 0
                batches = chunk_batches(ids, self.args.batch_size)
                _log(
                    f"pass {pass_num}/{self.args.max_passes}: "
                    f"{len(ids)} cycle(s) in {len(batches)} batch(es)"
                )
                for b_idx, batch in enumerate(batches, start=1):
                    any_exported = False
                    for step in range(1, 5):
                        tasks, err_note = self.export_batch(
                            batch, pending_only=step > 1
                        )
                        if not tasks:
                            if step == 1 and not err_note:
                                _log(
                                    f"pass {pass_num} batch {b_idx} exported 0 tasks "
                                    f"ids={batch}"
                                )
                            break
                        any_exported = True
                        writes = [t for t in tasks if t["task_type"] == "report_write"]
                        audits = [t for t in tasks if t["task_type"] != "report_write"]
                        if writes:
                            tag = f"{self.run_tag}-p{pass_num}b{b_idx}s{step}"
                            res = self.advisor_write(writes, tag)
                            _log(
                                f"pass {pass_num} batch {b_idx} step {step} "
                                f"advisor wrote {len(res)}/{len(writes)}:",
                                self.apply_responses(res),
                            )
                        if audits:
                            res = self.claude_audit(audits)
                            _log(
                                f"pass {pass_num} batch {b_idx} step {step} "
                                f"claude audited {len(res)}/{len(audits)}:",
                                self.apply_responses(res),
                            )
                    # Release any leftover claim on this batch before moving on
                    leftover = [cid for cid in batch if cid in self.active_claimed]
                    if leftover:
                        self.release_claims(leftover)
                    _log(
                        f"pass {pass_num} batch {b_idx}/{len(batches)} finished "
                        f"ids={batch} exported={any_exported}"
                    )
            rem = self.backlog_ids()
            _log(f"completed {self.args.max_passes} passes; remaining={len(rem)}")
            return 0
        except AdvisorBlockedError as exc:
            _log("STOPPING:", exc)
            return 2
        except ShutdownRequestedError as exc:
            _log("STOPPING cleanly:", exc)
            return 0
        finally:
            if self.active_claimed:
                self.release_claims(sorted(self.active_claimed))


def arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=os.environ.get("REPORT_ROOT", DEFAULT_ROOT))
    parser.add_argument(
        "--compose-file",
        default=os.environ.get("COMPOSE_FILE", DEFAULT_COMPOSE_FILE),
    )
    parser.add_argument("--helper", default=os.environ.get("HELPER", DEFAULT_HELPER))
    parser.add_argument(
        "--claude-bin", default=os.environ.get("CLAUDE_BIN", DEFAULT_CLAUDE_BIN)
    )
    parser.add_argument(
        "--advisor-agent",
        "--agent",
        dest="advisor_agent",
        default=os.environ.get(
            "ADVISOR_AGENT", os.environ.get("AGENT", DEFAULT_ADVISOR_AGENT)
        ),
    )
    parser.add_argument(
        "--pane",
        default=os.environ.get("PANE", DEFAULT_PANE),
    )
    parser.add_argument(
        "--shard",
        type=int,
        default=int(os.environ.get("SHARD", str(DEFAULT_SHARD))),
    )
    parser.add_argument(
        "--nshard",
        type=int,
        default=int(os.environ.get("NSHARD", str(DEFAULT_NSHARD))),
    )
    parser.add_argument(
        "--submit-delay",
        type=float,
        default=DEFAULT_SUBMIT_DELAY_SECONDS,
    )
    parser.add_argument(
        "--advisor-model",
        default=os.environ.get("ADVISOR_MODEL"),
    )
    parser.add_argument(
        "--writer-model",
        default=os.environ.get("REPORT_WRITER_MODEL", DEFAULT_WRITER_MODEL),
    )
    parser.add_argument(
        "--auditor-model",
        default=os.environ.get("REPORT_AUDITOR_MODEL", DEFAULT_AUDITOR_MODEL),
    )
    parser.add_argument(
        "--prompt-version",
        default=os.environ.get("REPORT_PROMPT_VERSION_TARGET") or None,
        help="Optional target prompt_version (e.g. cycle-report-v4) to rewrite older",
    )
    parser.add_argument(
        "--patch",
        action="store_true",
        help="Patch existing passed/flagged reports with v2.1 pack (--patch)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=int(os.environ.get("BATCH", str(DEFAULT_BATCH_SIZE))),
    )
    parser.add_argument(
        "--max-passes",
        type=int,
        default=int(os.environ.get("MAX_PASSES", str(DEFAULT_MAX_PASSES))),
    )
    parser.add_argument("--parallel", type=int, default=2)
    parser.add_argument("--audit-timeout", type=int, default=900)
    parser.add_argument(
        "--idle-required", type=float, default=DEFAULT_IDLE_REQUIRED_SECONDS
    )
    parser.add_argument(
        "--blocked-limit", type=float, default=DEFAULT_BLOCKED_LIMIT_SECONDS
    )
    parser.add_argument(
        "--wait-timeout", type=float, default=DEFAULT_WAIT_TIMEOUT_SECONDS
    )
    parser.add_argument("--poll-seconds", type=float, default=DEFAULT_POLL_SECONDS)
    parser.add_argument("--limit-sleep", type=int, default=DEFAULT_LIMIT_SLEEP_SECONDS)
    args = parser.parse_args(argv)
    if args.nshard < 1:
        parser.error(f"--nshard must be >= 1, got {args.nshard}")
    if not (0 <= args.shard < args.nshard):
        parser.error(f"--shard must be in [0, {args.nshard - 1}], got {args.shard}")
    if not (args.advisor_model or "").strip():
        args.advisor_model = default_advisor_model(args.advisor_agent)
    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = arguments(argv)
    driver = BackfillDriver(args)
    signal.signal(signal.SIGTERM, driver.request_stop)
    signal.signal(signal.SIGINT, driver.request_stop)
    return driver.run()


if __name__ == "__main__":
    raise SystemExit(main())
