#!/usr/bin/env python3
"""Host-side AI status publisher: writes ai:status:claude & ai:status:gemini to Redis.

Runs strictly on the host (never gives containers access to herdr or ~/.claude).
Read-only with respect to /root/ops-tools/logs/claude_cycle_review.log; never
modifies the Claude cycle review worker or helper scripts.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
from collections.abc import Iterable, Sequence
from datetime import datetime, timezone
from typing import Any

DEFAULT_COMPOSE_FILE = "/root/SentinelPerp/docker-compose.yml"
DEFAULT_CLAUDE_LOG_FILE = "/root/ops-tools/logs/claude_cycle_review.log"
DEFAULT_CLAUDE_SERVICE = "claude-cycle-review"
DEFAULT_CLAUDE_KEY = "ai:status:claude"
DEFAULT_GEMINI_KEY = "ai:status:gemini"
DEFAULT_GEMINI_AGENTS = ("advisor", "writer2", "writer3", "antigravity")
DEFAULT_MAX_LOG_BYTES = 2 * 1024 * 1024

_LOG_LINE_RE = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2}))"
    r"\s+\[(?P<src>[^\]]+)\]\s+(?P<msg>.*)$"
)
_KV_RE = re.compile(r"\b([a-z_]+)=([^\s]+)")
_DETAIL_RE = re.compile(r"\bdetail=(.+)$")
_RESET_TEXT_RE = re.compile(
    r"(resets?\s+(?:at\s+)?[^.\n;]{2,60}|try again\s+(?:in|at)\s+[^.\n;]{2,50})",
    re.IGNORECASE,
)
_STATUS_KV_RE = re.compile(
    r'"?agent_status"?\s*[:=]\s*"?([a-zA-Z_-]+)"?', re.IGNORECASE
)


def extract_reset_text(message: str | None) -> str | None:
    """Extract a short reset time hint from a Claude CLI limit message."""
    if not message or not isinstance(message, str):
        return None
    cleaned = re.sub(r"\s+", " ", message).strip()
    match = _RESET_TEXT_RE.search(cleaned)
    if not match:
        return None
    return match.group(1).strip(" .·,;:")[:100]


def _parse_iso_utc(raw: str) -> datetime | None:
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    return (
        dt.replace(tzinfo=timezone.utc)
        if dt.tzinfo is None
        else dt.astimezone(timezone.utc)
    )


def read_log_tail_lines(
    path: str, *, max_bytes: int = DEFAULT_MAX_LOG_BYTES
) -> list[str]:
    """Read the tail of a UTF-8 log file, dropping any partial first line."""
    if not path or not os.path.isfile(path):
        return []
    try:
        size = os.path.getsize(path)
        with open(path, "rb") as fh:
            if size > max_bytes:
                fh.seek(size - max_bytes)
                fh.readline()
            data = fh.read()
    except OSError:
        return []
    return data.decode("utf-8", errors="replace").splitlines()


def parse_claude_log(
    lines: Iterable[str],
    *,
    now: datetime | None = None,
    review_model: str = "claude-opus-5-5",
    writer_model: str = "claude-opus-5-5",
    auditor_model: str = "claude-sonnet-5-5",
    service_active: bool | None = None,
) -> dict[str, Any]:
    """Derive ai:status:claude JSON solely from claude_cycle_review.log lines."""
    ts_now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    today = ts_now.strftime("%Y-%m-%d")

    models = {
        "review": review_model,
        "writer": writer_model,
        "auditor": auditor_model,
    }
    calls_today = 0
    success_today = 0
    last_call_at: str | None = None
    last_success_at: str | None = None
    last_limit_at: str | None = None
    last_limit_reset: str | None = None
    state: str | None = None

    for raw_line in lines:
        match = _LOG_LINE_RE.match(raw_line.strip())
        if not match:
            continue
        ts = _parse_iso_utc(match.group("ts"))
        if ts is None:
            continue
        ts_iso = ts.isoformat()
        is_today = ts.strftime("%Y-%m-%d") == today
        src = match.group("src").strip()
        msg = match.group("msg").strip()

        if src == "claude_cycle_review_helper":
            if msg.startswith("start "):
                if is_today:
                    calls_today += 1
                last_call_at = ts_iso
                state = "running"
                kvs = dict(_KV_RE.findall(msg))
                model = kvs.get("model")
                stage = kvs.get("stage", "")
                if model:
                    if stage == "report_write":
                        models["writer"] = model
                    elif stage == "report_audit":
                        models["auditor"] = model
                    else:
                        models["review"] = model
            elif msg.startswith("done "):
                if is_today:
                    success_today += 1
                last_success_at = ts_iso
            elif msg.startswith(
                ("subscription_limit ", "synthesis_subscription_limit")
            ):
                last_limit_at = ts_iso
                detail_match = _DETAIL_RE.search(msg)
                detail = detail_match.group(1).strip() if detail_match else ""
                reset_hint = extract_reset_text(detail)
                last_limit_reset = reset_hint or (detail[:100] if detail else None)
                state = "rate_limited"
        elif src == "claude_cycle_review":
            if msg.startswith("started "):
                kvs = dict(_KV_RE.findall(msg))
                if kvs.get("model"):
                    models["review"] = kvs["model"]
                state = "running"
            elif msg.startswith(
                (
                    "no eligible cycles; sleeping",
                    "export failed; sleeping",
                    "helper exited rc=",
                )
            ):
                state = "sleeping"
            elif msg.startswith("subscription usage/rate limit hit"):
                last_limit_at = ts_iso
                state = "rate_limited"
            elif msg.startswith(("stopped cleanly", "received shutdown signal")):
                state = "stopped"
            elif (
                msg.startswith("exported ")
                or (" exported " in msg and msg.startswith("report "))
                or msg.startswith("lessons synthesis triggered")
            ):
                state = "running"

    if service_active is False:
        final_state = "stopped"
    elif state is not None:
        final_state = state
    elif service_active is True:
        final_state = "sleeping"
    else:
        final_state = "stopped"

    return {
        "state": final_state,
        "calls_date": today,
        "calls_today": calls_today,
        "success_today": success_today,
        "last_call_at": last_call_at,
        "last_success_at": last_success_at,
        "last_limit_at": last_limit_at,
        "last_limit_reset": last_limit_reset,
        "models": models,
        "updated_at": ts_now.isoformat(),
    }


def parse_herdr_agent(agent_name: str, raw_stdout: str, rc: int) -> dict[str, str]:
    """Parse `herdr agent get <name>` output into {name, status}."""
    name = str(agent_name).strip()
    if rc != 0:
        return {"name": name, "status": "offline"}
    text = (raw_stdout or "").strip()
    if not text:
        return {"name": name, "status": "offline"}
    try:
        doc = json.loads(text)
        if isinstance(doc, dict):
            val = doc.get("agent_status") or doc.get("status")
            if isinstance(val, str) and val.strip():
                return {"name": name, "status": val.strip().lower()}
    except ValueError:
        pass
    match = _STATUS_KV_RE.search(text)
    if match:
        return {"name": name, "status": match.group(1).strip().lower()}
    return {"name": name, "status": "unknown"}


def build_gemini_status(
    agent_rows: Sequence[dict[str, str]], *, now: datetime | None = None
) -> dict[str, Any]:
    """Build the ai:status:gemini JSON payload from per-agent status dicts."""
    ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    agents = [
        {
            "name": str(row.get("name") or "").strip(),
            "status": str(row.get("status") or "offline").strip().lower(),
        }
        for row in agent_rows
        if str(row.get("name") or "").strip()
    ]
    return {
        "agents": agents,
        "working_count": sum(1 for a in agents if a["status"] == "working"),
        "blocked_count": sum(1 for a in agents if a["status"] == "blocked"),
        "online_count": sum(
            1 for a in agents if a["status"] not in ("offline", "unknown")
        ),
        "updated_at": ts.isoformat(),
    }


def _check_systemd_active(service_name: str) -> bool | None:
    if not service_name:
        return None
    try:
        res = subprocess.run(
            ["systemctl", "is-active", service_name],
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    out = (res.stdout or "").strip().lower()
    if res.returncode == 0 and out == "active":
        return True
    if out in ("inactive", "failed", "dead", "deactivating"):
        return False
    return None


def _redis_set(compose_file: str, key: str, payload: dict[str, Any]) -> int:
    raw = json.dumps(payload, ensure_ascii=False)
    res = subprocess.run(
        [
            "docker",
            "compose",
            "-f",
            compose_file,
            "exec",
            "-T",
            "redis",
            "redis-cli",
            "-x",
            "SET",
            key,
        ],
        input=raw,
        capture_output=True,
        text=True,
    )
    return res.returncode


def arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mode",
        choices=["both", "claude", "gemini"],
        default="both",
    )
    parser.add_argument(
        "--compose-file",
        default=os.environ.get("COMPOSE_FILE", DEFAULT_COMPOSE_FILE),
    )
    parser.add_argument(
        "--log-file",
        default=os.environ.get("CLAUDE_LOG_FILE", DEFAULT_CLAUDE_LOG_FILE),
    )
    parser.add_argument(
        "--claude-service",
        default=os.environ.get("CLAUDE_SERVICE", DEFAULT_CLAUDE_SERVICE),
    )
    parser.add_argument("--claude-key", default=DEFAULT_CLAUDE_KEY)
    parser.add_argument("--gemini-key", default=DEFAULT_GEMINI_KEY)
    parser.add_argument(
        "--review-model",
        default=os.environ.get("CLAUDE_MODEL", "claude-opus-5-5"),
    )
    parser.add_argument(
        "--writer-model",
        default=os.environ.get("REPORT_WRITER_MODEL", "claude-opus-5-5"),
    )
    parser.add_argument(
        "--auditor-model",
        default=os.environ.get("REPORT_AUDITOR_MODEL", "claude-sonnet-5-5"),
    )
    parser.add_argument(
        "--agents",
        default=",".join(DEFAULT_GEMINI_AGENTS),
    )
    parser.add_argument("--herdr-bin", default="herdr")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = arguments(argv)
    rc = 0
    if args.mode in ("both", "claude"):
        lines = read_log_tail_lines(args.log_file)
        active = _check_systemd_active(args.claude_service)
        claude_payload = parse_claude_log(
            lines,
            review_model=args.review_model,
            writer_model=args.writer_model,
            auditor_model=args.auditor_model,
            service_active=active,
        )
        rc = max(rc, _redis_set(args.compose_file, args.claude_key, claude_payload))

    if args.mode in ("both", "gemini"):
        agents = [a.strip() for a in str(args.agents).split(",") if a.strip()]
        rows: list[dict[str, str]] = []
        for agent in agents:
            try:
                res = subprocess.run(
                    [args.herdr_bin, "agent", "get", agent],
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                rows.append(parse_herdr_agent(agent, res.stdout, res.returncode))
            except (OSError, subprocess.SubprocessError):
                rows.append({"name": agent, "status": "offline"})
        gemini_payload = build_gemini_status(rows)
        rc = max(rc, _redis_set(args.compose_file, args.gemini_key, gemini_payload))

    return rc


if __name__ == "__main__":
    raise SystemExit(main())
