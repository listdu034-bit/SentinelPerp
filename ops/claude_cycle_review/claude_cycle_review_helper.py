#!/usr/bin/env python3
"""Host-side stdlib helper: invoke `claude -p` in parallel for exported cycle prompts.

Reads JSONL from stdin (`--export` output) and emits JSONL to stdout
(`--apply-responses` input). Diagnostic logs go strictly to stderr.
Exits with code 75 (EX_TEMPFAIL) if a Claude subscription usage/rate limit is hit
so the wrapper script can back off for 30 minutes while still applying any
already-completed responses.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import sys
from datetime import datetime, timezone
from typing import Any

EXIT_RATE_LIMITED = 75
DEFAULT_MODEL = "claude-opus-5-5"
DEFAULT_AUDITOR_MODEL = "claude-sonnet-5-5"
MODEL_LABEL_SUFFIX = " (claude-code)"
DEFAULT_PARALLEL = 2
MAX_PARALLEL = 4
DEFAULT_TIMEOUT = 600.0

DISALLOWED_TOOLS = (
    "Bash,Read,Edit,Write,MultiEdit,Glob,Grep,WebFetch,WebSearch,"
    "NotebookEdit,Task,Agent,TodoWrite,Skill"
)
EMPTY_MCP_CONFIG = '{"mcpServers":{}}'

VERDICT_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["verdict", "error", "start", "top", "end", "reason"],
    "properties": {
        "verdict": {
            "type": "string",
            "enum": ["keep", "adjust", "reject", "merge_next"],
        },
        "error": {
            "type": "string",
            "enum": [
                "start",
                "top",
                "end",
                "bounce",
                "rebound",
                "too_small",
                "other",
                "none",
            ],
        },
        "start": {"type": "string"},
        "top": {"type": "string"},
        "end": {"type": "string"},
        "reason": {"type": "string"},
    },
}

PHASE_FAMILY_KEYS: tuple[str, ...] = (
    "price_path",
    "volume_trades",
    "taker_cvd",
    "oi",
    "funding",
    "basis_mark_index",
    "ratios_3",
    "liquidations",
    "orderbook",
)

REPORT_WRITER_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": [
        "one_liner",
        "volume",
        "phases",
        "anomalies",
        "tags",
        "hypotheses",
        "watch",
        "data_gaps_note",
        "patch_notes",
    ],
    "properties": {
        "one_liner": {"type": "string"},
        "volume": {"type": "string"},
        "phases": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": [
                    "id",
                    "start_bj",
                    "end_bj",
                    "title",
                    "narrative",
                    "who_buys",
                    "who_sells",
                    "family_signals",
                    "evidence",
                ],
                "properties": {
                    "id": {"type": "string"},
                    "start_bj": {"type": "string"},
                    "end_bj": {"type": "string"},
                    "title": {"type": "string"},
                    "narrative": {"type": "string"},
                    "who_buys": {"type": "string"},
                    "who_sells": {"type": "string"},
                    "family_signals": {
                        "type": "object",
                        "additionalProperties": False,
                        "required": list(PHASE_FAMILY_KEYS),
                        "properties": {
                            k: {"type": "string"} for k in PHASE_FAMILY_KEYS
                        },
                    },
                    "evidence": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["ref", "value"],
                            "properties": {
                                "ref": {"type": "string"},
                                "value": {"type": "string"},
                            },
                        },
                    },
                },
            },
        },
        "anomalies": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["metric", "summary"],
                "properties": {
                    "metric": {"type": "string"},
                    "summary": {"type": "string"},
                },
            },
        },
        "tags": {
            "type": "object",
            "additionalProperties": False,
            "required": [
                "rise_driver",
                "top_signal",
                "fall_driver",
                "crowd_pattern",
            ],
            "properties": {
                "rise_driver": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": [
                            "active_chase_buy",
                            "hybrid_buy_squeeze",
                            "leveraged_long_build",
                            "short_squeeze",
                            "spot_or_external_led",
                            "thin_book_spike",
                        ],
                    },
                },
                "top_signal": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": [
                            "abrupt_dump",
                            "distribution_absorption",
                            "long_crowding_exhaustion",
                            "long_profit_take",
                            "short_capitulation",
                        ],
                    },
                },
                "fall_driver": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": [
                            "long_liq_cascade",
                            "short_attack",
                            "squeeze_bounce_bleed",
                            "voluntary_unwind",
                        ],
                    },
                },
                "crowd_pattern": {
                    "type": "string",
                    "enum": [
                        "broad_consensus_long",
                        "data_insufficient",
                        "retail_contrarian",
                        "retail_fomo_chase",
                        "whale_retail_diverge",
                    ],
                },
            },
        },
        "hypotheses": {"type": "array", "items": {"type": "string"}},
        "watch": {"type": "array", "items": {"type": "string"}},
        "data_gaps_note": {"type": "string"},
        "patch_notes": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["location", "old", "new", "reason"],
                "properties": {
                    "location": {"type": "string"},
                    "old": {"type": "string"},
                    "new": {"type": "string"},
                    "reason": {"type": "string"},
                },
            },
        },
    },
}

REPORT_AUDITOR_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["verdict", "faults", "summary"],
    "properties": {
        "verdict": {"type": "string", "enum": ["pass", "fail"]},
        "faults": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["category", "location", "detail"],
                "properties": {
                    "category": {
                        "type": "string",
                        "enum": [
                            "oi_usd_trap",
                            "oi_drop_overclaim",
                            "ratio_leverage_trap",
                            "liq_overclaim",
                            "funding_floor_trap",
                            "missing_major_event",
                            "forward_prediction",
                            "number_mismatch",
                            "tags_mismatch",
                            "volume",
                            "family_signals",
                            "patch_notes",
                            "user_feedback_unaddressed",
                            "other",
                        ],
                    },
                    "location": {"type": "string"},
                    "detail": {"type": "string"},
                },
            },
        },
        "summary": {"type": "string"},
    },
}

PROGRAM_REPORT_AI_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["audit_flags", "synthesis", "hypotheses", "tags"],
    "properties": {
        "audit_flags": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["leg_id", "issue_type", "reason"],
                "properties": {
                    "leg_id": {"type": "string"},
                    "issue_type": {
                        "type": "string",
                        "enum": [
                            "hidden_intra_leg_event",
                            "mislabeled_leg",
                            "overclaim_on_missing_data",
                            "rule_contradiction",
                        ],
                    },
                    "reason": {"type": "string"},
                },
            },
        },
        "synthesis": {"type": "string", "maxLength": 250},
        "hypotheses": {
            "type": "array",
            "items": {"type": "string"},
            "maxItems": 3,
        },
        "tags": {
            "type": "object",
            "additionalProperties": False,
            "required": [
                "rise_driver",
                "top_signal",
                "fall_driver",
                "crowd_pattern",
            ],
            "properties": {
                "rise_driver": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": [
                            "active_chase_buy",
                            "hybrid_buy_squeeze",
                            "leveraged_long_build",
                            "short_squeeze",
                            "spot_or_external_led",
                            "thin_book_spike",
                        ],
                    },
                    "maxItems": 2,
                },
                "top_signal": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": [
                            "abrupt_dump",
                            "distribution_absorption",
                            "long_crowding_exhaustion",
                            "long_profit_take",
                            "short_capitulation",
                        ],
                    },
                    "maxItems": 2,
                },
                "fall_driver": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": [
                            "long_liq_cascade",
                            "short_attack",
                            "squeeze_bounce_bleed",
                            "voluntary_unwind",
                        ],
                    },
                    "maxItems": 2,
                },
                "crowd_pattern": {
                    "type": "string",
                    "enum": [
                        "broad_consensus_long",
                        "data_insufficient",
                        "retail_contrarian",
                        "retail_fomo_chase",
                        "whale_retail_diverge",
                    ],
                },
            },
        },
    },
}

SYNTHESIS_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["lessons"],
    "properties": {
        "lessons": {
            "type": "array",
            "maxItems": 3,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["text", "replaces_lesson_id", "why"],
                "properties": {
                    "text": {"type": "string", "maxLength": 100},
                    "replaces_lesson_id": {"type": ["integer", "null"]},
                    "why": {"type": "string"},
                },
            },
        }
    },
}

_LIMIT_PATTERNS = (
    "usage limit",
    "rate limit",
    "hit your limit",
    "5-hour limit",
    "weekly limit",
    "out of extra usage",
    "quota exceeded",
    "too many requests",
    "overloaded",
    "http 429",
    "status 429",
    "error 429",
    "code 429",
)
_LIMIT_REGEXES = (re.compile(r"hit your\b.{0,40}\blimit", re.IGNORECASE),)
_CODE_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.IGNORECASE)


def _log(message: str) -> None:
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    sys.stderr.write(f"{stamp} [claude_cycle_review_helper] {message}\n")
    sys.stderr.flush()


def is_subscription_limit(text: str) -> bool:
    low = text.lower()
    if any(pat in low for pat in _LIMIT_PATTERNS):
        return True
    if "resets " in low and "limit" in low:
        return True
    return any(rx.search(text) is not None for rx in _LIMIT_REGEXES)


def extract_json_object(
    stdout_text: str,
    *,
    direct_keys: tuple[str, ...] = ("verdict", "error"),
) -> tuple[dict[str, Any] | None, str | None, bool, bool]:
    """Parse `claude -p --output-format json --json-schema ...` output.

    Returns (payload_dict, error_message, envelope_is_error, is_valid_json_envelope).
    """
    raw = stdout_text.strip()
    if not raw:
        return None, "empty claude output", False, False
    try:
        envelope = json.loads(raw)
    except json.JSONDecodeError as exc:
        return None, f"non-json claude output: {exc}", False, False

    if not isinstance(envelope, dict):
        return None, "unexpected non-object json output", False, False

    if envelope.get("is_error"):
        err_text = str(envelope.get("result") or envelope.get("error") or "is_error")
        return None, err_text, True, True

    # 1) Direct structured_output from --json-schema (Claude Code 2.x standard)
    structured = envelope.get("structured_output")
    if isinstance(structured, dict):
        return structured, None, False, True

    # 2) Direct payload object (if CLI returned raw structured JSON)
    if direct_keys and all(key in envelope for key in direct_keys):
        return envelope, None, False, True

    # 3) Fallback: parse envelope["result"] JSON text (strip optional markdown fences)
    result_val = envelope.get("result")
    if isinstance(result_val, dict):
        return result_val, None, False, True
    if isinstance(result_val, str) and result_val.strip():
        cleaned = _CODE_FENCE_RE.sub("", result_val.strip()).strip()
        try:
            parsed = json.loads(cleaned)
        except json.JSONDecodeError as exc:
            return None, f"result field is not valid json: {exc}", False, True
        if isinstance(parsed, dict):
            return parsed, None, False, True
    return None, "missing structured_output/result in claude envelope", False, True


def extract_verdict_object(
    stdout_text: str,
) -> tuple[dict[str, Any] | None, str | None, bool, bool]:
    """Parse verdict JSON from `claude -p` envelope."""
    return extract_json_object(stdout_text, direct_keys=("verdict", "error"))


def build_claude_command(
    *,
    claude_bin: str,
    model: str,
    system_prompt: str,
    json_schema: dict[str, Any] | None = None,
) -> list[str]:
    schema = VERDICT_JSON_SCHEMA if json_schema is None else json_schema
    return [
        claude_bin,
        "-p",
        "--model",
        model,
        "--output-format",
        "json",
        "--json-schema",
        json.dumps(schema, separators=(",", ":"), ensure_ascii=False),
        "--system-prompt",
        system_prompt,
        "--tools",
        "",
        "--disallowedTools",
        DISALLOWED_TOOLS,
        "--strict-mcp-config",
        "--mcp-config",
        EMPTY_MCP_CONFIG,
        "--safe-mode",
        "--disable-slash-commands",
        "--no-session-persistence",
        "--permission-mode",
        "dontAsk",
        "--permission-prompts",
        "none",
    ]


def _subprocess_env() -> dict[str, str]:
    env = dict(os.environ)
    # Keep /root/.claude OAuth subscription auth; never leak an empty API key var.
    if not env.get("ANTHROPIC_API_KEY"):
        env.pop("ANTHROPIC_API_KEY", None)
    return env


def _resolve_task_schema_and_keys(
    item: dict[str, Any],
) -> tuple[dict[str, Any], tuple[str, ...]]:
    task_type = str(item.get("task_type") or "")
    explicit = item.get("json_schema")
    if task_type == "report_write":
        return (
            explicit if isinstance(explicit, dict) else REPORT_WRITER_JSON_SCHEMA,
            ("one_liner", "phases"),
        )
    if task_type == "report_audit":
        return (
            explicit if isinstance(explicit, dict) else REPORT_AUDITOR_JSON_SCHEMA,
            ("verdict", "faults"),
        )
    if task_type == "program_report_ai":
        return (
            explicit if isinstance(explicit, dict) else PROGRAM_REPORT_AI_JSON_SCHEMA,
            ("audit_flags", "synthesis", "hypotheses", "tags"),
        )
    return (
        explicit if isinstance(explicit, dict) else VERDICT_JSON_SCHEMA,
        ("verdict", "error"),
    )


async def run_one(
    item: dict[str, Any],
    *,
    claude_bin: str,
    model: str,
    auditor_model: str = DEFAULT_AUDITOR_MODEL,
    program_ai_model: str = "",
    timeout: float,
    limit_hit: asyncio.Event,
) -> tuple[dict[str, Any] | None, bool]:
    """Run one cycle review or deep-report prompt via `claude -p`.

    Returns (output_jsonl_dict_or_None, hit_subscription_limit).
    """
    if limit_hit.is_set():
        return None, True

    cycle_id = int(item["cycle_id"])
    symbol = str(item.get("symbol") or "?")
    task_type = item.get("task_type")
    attempt = item.get("attempt", 1)
    stage = item.get("stage") or task_type or "initial"
    if task_type == "program_report_ai":
        chosen_model = program_ai_model.strip() or auditor_model
    elif item.get("model_role") == "auditor" or task_type == "report_audit":
        chosen_model = auditor_model
    else:
        chosen_model = model
    model_label = f"{chosen_model}{MODEL_LABEL_SUFFIX}"
    schema, direct_keys = _resolve_task_schema_and_keys(item)
    cmd = build_claude_command(
        claude_bin=claude_bin,
        model=chosen_model,
        system_prompt=str(item["system_prompt"]),
        json_schema=schema,
    )

    _log(
        f"start cycle_id={cycle_id} symbol={symbol} "
        f"attempt={attempt} stage={stage} model={chosen_model}"
    )
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd="/tmp",
            env=_subprocess_env(),
        )
    except OSError as exc:
        detail = f"{type(exc).__name__}: {exc}"[:200]
        _log(f"spawn_failed cycle_id={cycle_id} symbol={symbol} detail={detail}")
        return {
            "cycle_id": cycle_id,
            "error": detail,
            "model": model_label,
            **({"task_type": str(task_type)} if task_type else {}),
        }, False

    try:
        stdout_b, stderr_b = await asyncio.wait_for(
            proc.communicate(str(item["user_prompt"]).encode("utf-8")),
            timeout=timeout,
        )
    except TimeoutError:
        proc.kill()
        await proc.communicate()
        _log(f"timeout cycle_id={cycle_id} symbol={symbol} after {timeout:.0f}s")
        return {
            "cycle_id": cycle_id,
            "error": f"TimeoutError: claude -p exceeded {timeout:.0f}s",
            "model": model_label,
            **({"task_type": str(task_type)} if task_type else {}),
        }, False

    stdout_text = stdout_b.decode("utf-8", errors="replace")
    stderr_text = stderr_b.decode("utf-8", errors="replace")

    verdict, err, envelope_is_error, is_json_envelope = extract_json_object(
        stdout_text, direct_keys=direct_keys
    )
    prompt_version = item.get("prompt_version")
    if verdict is not None and proc.returncode == 0:
        _log(
            f"done cycle_id={cycle_id} symbol={symbol} stage={stage} "
            f"verdict={verdict.get('verdict')}"
        )
        out_item: dict[str, Any] = {
            "cycle_id": cycle_id,
            "response": verdict,
            "model": model_label,
        }
        if task_type:
            out_item["task_type"] = str(task_type)
        if prompt_version:
            out_item["prompt_version"] = str(prompt_version)
        if item.get("patch"):
            out_item["patch"] = True
        return out_item, False

    # Only scan stderr, an explicit is_error envelope message, or plain non-JSON
    # stdout error text — never scan the full JSON envelope (token counts / IDs).
    limit_sources = [stderr_text]
    if envelope_is_error and err is not None:
        limit_sources.append(err)
    elif not is_json_envelope and stdout_text.strip():
        limit_sources.append(stdout_text)

    if any(is_subscription_limit(src) for src in limit_sources):
        limit_hit.set()
        snippet = (err or stderr_text or stdout_text).strip().replace("\n", " ")[:200]
        _log(f"subscription_limit cycle_id={cycle_id} symbol={symbol} detail={snippet}")
        return None, True

    detail = (
        err
        or stderr_text.strip().replace("\n", " ")[:200]
        or f"claude exited with code {proc.returncode}"
    )
    _log(
        f"failed cycle_id={cycle_id} symbol={symbol} "
        f"rc={proc.returncode} detail={detail}"
    )
    return {
        "cycle_id": cycle_id,
        "error": f"claude_error(rc={proc.returncode}): {detail}"[:200],
        "model": model_label,
        **({"task_type": str(task_type)} if task_type else {}),
        **({"prompt_version": str(prompt_version)} if prompt_version else {}),
        **({"patch": True} if item.get("patch") else {}),
    }, False


async def run_synthesis(
    item: dict[str, Any],
    *,
    claude_bin: str = "claude",
    model: str = DEFAULT_MODEL,
    timeout: float = DEFAULT_TIMEOUT,
) -> tuple[dict[str, Any] | None, bool]:
    """Run one lesson-synthesis prompt via `claude -p` with synthesis JSON schema."""
    model_label = f"{model}{MODEL_LABEL_SUFFIX}"
    schema = item.get("json_schema")
    if not isinstance(schema, dict):
        schema = SYNTHESIS_JSON_SCHEMA
    cmd = build_claude_command(
        claude_bin=claude_bin,
        model=model,
        system_prompt=str(item["system_prompt"]),
        json_schema=schema,
    )
    _log("start lessons_synthesis")
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd="/tmp",
            env=_subprocess_env(),
        )
    except OSError as exc:
        _log(f"synthesis_spawn_failed detail={type(exc).__name__}: {exc}")
        return None, False

    try:
        stdout_b, stderr_b = await asyncio.wait_for(
            proc.communicate(str(item["user_prompt"]).encode("utf-8")),
            timeout=timeout,
        )
    except TimeoutError:
        proc.kill()
        await proc.communicate()
        _log(f"synthesis_timeout after {timeout:.0f}s")
        return None, False

    stdout_text = stdout_b.decode("utf-8", errors="replace")
    stderr_text = stderr_b.decode("utf-8", errors="replace")

    payload, err, envelope_is_error, is_json_envelope = extract_json_object(
        stdout_text, direct_keys=("lessons",)
    )
    if (
        payload is not None
        and proc.returncode == 0
        and isinstance(payload.get("lessons"), list)
    ):
        _log(f"done lessons_synthesis proposed={len(payload['lessons'])}")
        return {
            "lessons": payload["lessons"],
            "trigger": item.get("trigger"),
            "model": model_label,
        }, False

    limit_sources = [stderr_text]
    if envelope_is_error and err is not None:
        limit_sources.append(err)
    elif not is_json_envelope and stdout_text.strip():
        limit_sources.append(stdout_text)

    if any(is_subscription_limit(src) for src in limit_sources):
        snippet = (err or stderr_text or stdout_text).strip().replace("\n", " ")[:200]
        _log(f"synthesis_subscription_limit detail={snippet}")
        return None, True

    detail = (
        err
        or stderr_text.strip().replace("\n", " ")[:200]
        or f"claude exited with code {proc.returncode}"
    )
    _log(f"synthesis_failed rc={proc.returncode} detail={detail}")
    return None, False


async def process_batch(
    items: list[dict[str, Any]],
    *,
    claude_bin: str = "claude",
    model: str = DEFAULT_MODEL,
    auditor_model: str = DEFAULT_AUDITOR_MODEL,
    program_ai_model: str = "",
    parallel: int = DEFAULT_PARALLEL,
    timeout: float = DEFAULT_TIMEOUT,
) -> tuple[list[dict[str, Any]], bool]:
    sem = asyncio.Semaphore(max(1, min(int(parallel), MAX_PARALLEL)))
    limit_hit = asyncio.Event()

    async def _guarded(item: dict[str, Any]) -> tuple[dict[str, Any] | None, bool]:
        async with sem:
            return await run_one(
                item,
                claude_bin=claude_bin,
                model=model,
                auditor_model=auditor_model,
                program_ai_model=program_ai_model,
                timeout=timeout,
                limit_hit=limit_hit,
            )

    results = await asyncio.gather(*(_guarded(item) for item in items))
    outputs: list[dict[str, Any]] = []
    any_limit = False
    for out, hit in results:
        if hit:
            any_limit = True
        if out is not None:
            outputs.append(out)
    return outputs, any_limit


def arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--parallel",
        type=int,
        default=DEFAULT_PARALLEL,
        help=(
            f"max parallel claude -p calls "
            f"(1..{MAX_PARALLEL}, default {DEFAULT_PARALLEL})"
        ),
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help=f"per-call timeout in seconds (default {DEFAULT_TIMEOUT:.0f})",
    )
    parser.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help=f"Claude model name for review/writer (default {DEFAULT_MODEL})",
    )
    parser.add_argument(
        "--auditor-model",
        default=DEFAULT_AUDITOR_MODEL,
        help=f"Claude model name for report auditor (default {DEFAULT_AUDITOR_MODEL})",
    )
    parser.add_argument(
        "--program-ai-model",
        default="",
        help="optional Claude model override for program_report_ai (default: auditor)",
    )
    parser.add_argument(
        "--claude-bin",
        default="claude",
        help="path to claude CLI binary (default: claude)",
    )
    parser.add_argument(
        "--synthesize",
        action="store_true",
        help="read ONE synthesis JSON prompt from stdin and print candidate JSON",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = arguments(argv)
    if args.synthesize:
        raw = sys.stdin.read().strip()
        if not raw:
            return 0
        item = json.loads(raw)
        candidate, hit_limit = asyncio.run(
            run_synthesis(
                item,
                claude_bin=args.claude_bin,
                model=args.model,
                timeout=args.timeout,
            )
        )
        if hit_limit:
            return EXIT_RATE_LIMITED
        if candidate is None:
            return 1
        sys.stdout.write(json.dumps(candidate, ensure_ascii=False) + "\n")
        sys.stdout.flush()
        return 0

    items = [json.loads(line) for line in sys.stdin if line.strip()]
    if not items:
        return 0
    outputs, any_limit = asyncio.run(
        process_batch(
            items,
            claude_bin=args.claude_bin,
            model=args.model,
            auditor_model=args.auditor_model,
            program_ai_model=args.program_ai_model,
            parallel=args.parallel,
            timeout=args.timeout,
        )
    )
    for out in outputs:
        sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\n")
    sys.stdout.flush()
    return EXIT_RATE_LIMITED if any_limit else 0


if __name__ == "__main__":
    raise SystemExit(main())
