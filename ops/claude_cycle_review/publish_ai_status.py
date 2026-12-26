#!/usr/bin/env python3
"""Host-side AI status publisher: writes ai:status:claude / ai:status:gemini to Redis.

Runs strictly on the host (never gives containers access to herdr or ~/.claude).
Uses only Python stdlib + `docker compose exec -T redis redis-cli` + `herdr`.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

DEFAULT_COMPOSE_FILE = "/root/SentinelPerp/docker-compose.yml"
DEFAULT_CLAUDE_KEY = "ai:status:claude"
DEFAULT_GEMINI_KEY = "ai:status:gemini"
DEFAULT_GEMINI_AGENTS = ("advisor", "writer2", "writer3", "antigravity")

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


def merge_claude_status(
    existing: dict[str, Any] | None,
    *,
    state: str,
    calls_delta: int = 0,
    succeeded_delta: int = 0,
    limit_hit: bool = False,
    limit_message: str | None = None,
    review_model: str = "claude-opus-5-5",
    writer_model: str = "claude-opus-5-5",
    auditor_model: str = "claude-sonnet-5-5",
    now: datetime | None = None,
) -> dict[str, Any]:
    """Merge one Claude worker step into the persisted ai:status:claude JSON."""
    ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    today = ts.strftime("%Y-%m-%d")
    prev = existing if isinstance(existing, dict) else {}

    same_day = str(prev.get("calls_date") or "") == today
    prev_calls = int(prev.get("calls_today") or 0) if same_day else 0
    prev_ok = int(prev.get("success_today") or 0) if same_day else 0

    calls_inc = max(0, int(calls_delta))
    ok_inc = max(0, int(succeeded_delta))

    last_call_at = ts.isoformat() if calls_inc > 0 else prev.get("last_call_at")
    last_success_at = ts.isoformat() if ok_inc > 0 else prev.get("last_success_at")

    if limit_hit:
        last_limit_at = ts.isoformat()
        reset_hint = extract_reset_text(limit_message)
        last_limit_reset = reset_hint or (
            str(limit_message).strip()[:100] if limit_message else None
        )
    else:
        last_limit_at = prev.get("last_limit_at")
        last_limit_reset = prev.get("last_limit_reset")

    return {
        "state": str(state or "sleeping").strip().lower(),
        "calls_date": today,
        "calls_today": prev_calls + calls_inc,
        "success_today": prev_ok + ok_inc,
        "last_call_at": last_call_at,
        "last_success_at": last_success_at,
        "last_limit_at": last_limit_at,
        "last_limit_reset": last_limit_reset,
        "models": {
            "review": review_model,
            "writer": writer_model,
            "auditor": auditor_model,
        },
        "updated_at": ts.isoformat(),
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


def _redis_get(compose_file: str, key: str) -> dict[str, Any] | None:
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
            "--raw",
            "GET",
            key,
        ],
        capture_output=True,
        text=True,
    )
    if res.returncode != 0 or not res.stdout.strip():
        return None
    try:
        parsed = json.loads(res.stdout.strip())
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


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
    parser.add_argument("--mode", choices=["claude", "gemini"], required=True)
    parser.add_argument(
        "--compose-file",
        default=os.environ.get("COMPOSE_FILE", DEFAULT_COMPOSE_FILE),
    )
    parser.add_argument("--key", default=None)
    parser.add_argument("--state", default="sleeping")
    parser.add_argument("--stats-file", default=None)
    parser.add_argument("--calls-delta", type=int, default=0)
    parser.add_argument("--success-delta", type=int, default=0)
    parser.add_argument("--limit-hit", action="store_true")
    parser.add_argument("--limit-message", default=None)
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
    if args.mode == "claude":
        calls_delta = args.calls_delta
        success_delta = args.success_delta
        limit_hit = bool(args.limit_hit)
        limit_message = args.limit_message
        if args.stats_file and os.path.isfile(args.stats_file):
            try:
                stats = json.loads(open(args.stats_file, encoding="utf-8").read())
                if isinstance(stats, dict):
                    calls_delta = int(stats.get("calls") or calls_delta)
                    success_delta = int(stats.get("succeeded") or success_delta)
                    if stats.get("limit_hit"):
                        limit_hit = True
                    if stats.get("limit_message"):
                        limit_message = str(stats["limit_message"])
            except Exception:
                pass
        key = args.key or DEFAULT_CLAUDE_KEY
        existing = _redis_get(args.compose_file, key)
        payload = merge_claude_status(
            existing,
            state=args.state,
            calls_delta=calls_delta,
            succeeded_delta=success_delta,
            limit_hit=limit_hit,
            limit_message=limit_message,
            review_model=args.review_model,
            writer_model=args.writer_model,
            auditor_model=args.auditor_model,
        )
        return _redis_set(args.compose_file, key, payload)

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
    key = args.key or DEFAULT_GEMINI_KEY
    payload = build_gemini_status(rows)
    return _redis_set(args.compose_file, key, payload)


if __name__ == "__main__":
    raise SystemExit(main())
