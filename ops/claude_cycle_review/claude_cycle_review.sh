#!/usr/bin/env bash
# Host-side worker loop for Binance AI cycle review using the host's Claude Code
# subscription. Credentials stay on the host (/root/.claude); the container only
# exports prompts and applies validated JSON verdicts.
set -euo pipefail

COMPOSE_FILE="${COMPOSE_FILE:-/root/SentinelPerp/docker-compose.yml}"
EXPORT_BATCH="${EXPORT_BATCH:-3}"
REPORT_BATCH="${REPORT_BATCH:-2}"
PARALLEL="${PARALLEL:-2}"
CALL_TIMEOUT="${CALL_TIMEOUT:-600}"
IDLE_SLEEP="${IDLE_SLEEP:-600}"
LIMIT_SLEEP="${LIMIT_SLEEP:-1800}"
ERROR_SLEEP="${ERROR_SLEEP:-60}"
LOG_DIR="${LOG_DIR:-/root/ops-tools/logs}"
LOG_FILE="${LOG_FILE:-$LOG_DIR/claude_cycle_review.log}"
HELPER="${HELPER:-/root/ops-tools/claude_cycle_review_helper.py}"
STATUS_PUBLISHER="${STATUS_PUBLISHER:-/root/ops-tools/publish_ai_status.py}"
export PATH="/root/.local/bin:${PATH:-/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin}"
CLAUDE_MODEL="${CLAUDE_MODEL:-claude-opus-5-5}"
REPORT_WRITER_MODEL="${REPORT_WRITER_MODEL:-claude-opus-5-5}"
REPORT_AUDITOR_MODEL="${REPORT_AUDITOR_MODEL:-claude-sonnet-5-5}"
CLAUDE_BIN="${CLAUDE_BIN:-/root/.local/bin/claude}"

mkdir -p "$LOG_DIR"

STOP=0
REPORT_WORK_DONE=0
ACTIVE_REPORT_IDS=""
SLEEP_PID=""
EXPORT_TMP=""
RESP_TMP=""
REPORT_EXP_TMP=""
REPORT_RESP_TMP=""
SYNTH_TMP=""
CAND_TMP=""
REPLAY1_TMP=""
RESP1_TMP=""
REPLAY2_TMP=""
RESP2_TMP=""
STATS_TMP=""

log() {
  printf '%s [claude_cycle_review] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >> "$LOG_FILE"
}

publish_claude_status() {
  local state="$1"
  local stats_file="${2:-}"
  [[ -f "$STATUS_PUBLISHER" ]] || return 0
  local cmd=(
    python3 "$STATUS_PUBLISHER"
    --mode claude
    --compose-file "$COMPOSE_FILE"
    --state "$state"
    --review-model "$CLAUDE_MODEL"
    --writer-model "$REPORT_WRITER_MODEL"
    --auditor-model "$REPORT_AUDITOR_MODEL"
  )
  if [[ -n "$stats_file" && -f "$stats_file" ]]; then
    cmd+=(--stats-file "$stats_file")
  fi
  "${cmd[@]}" >> "$LOG_FILE" 2>&1 || true
}

publish_gemini_status() {
  [[ -f "$STATUS_PUBLISHER" ]] || return 0
  python3 "$STATUS_PUBLISHER" \
    --mode gemini \
    --compose-file "$COMPOSE_FILE" >> "$LOG_FILE" 2>&1 || true
}

release_active_report_claims() {
  if [[ -n "$ACTIVE_REPORT_IDS" ]]; then
    local ids="$ACTIVE_REPORT_IDS"
    ACTIVE_REPORT_IDS=""
    log "releasing active report claims ids=$ids"
    docker compose -f "$COMPOSE_FILE" exec -T api \
      python -m backend.library.cycle_reports \
      --release-claims --cycle-ids "$ids" >> "$LOG_FILE" 2>&1 || true
  fi
}

cleanup() {
  release_active_report_claims
  for f in "$EXPORT_TMP" "$RESP_TMP" "$REPORT_EXP_TMP" "$REPORT_RESP_TMP" \
           "$SYNTH_TMP" "$CAND_TMP" \
           "$REPLAY1_TMP" "$RESP1_TMP" "$REPLAY2_TMP" "$RESP2_TMP" "$STATS_TMP"; do
    [[ -n "$f" && -f "$f" ]] && rm -f "$f"
  done
}

on_signal() {
  STOP=1
  log "received shutdown signal; exiting"
  if [[ -n "$SLEEP_PID" ]]; then
    kill "$SLEEP_PID" 2>/dev/null || true
  fi
}

sleep_interruptible() {
  local secs=$1
  sleep "$secs" &
  SLEEP_PID=$!
  wait "$SLEEP_PID" 2>/dev/null || true
  SLEEP_PID=""
}

trap cleanup EXIT
trap on_signal SIGTERM SIGINT

run_reports_step() {
  # Process at most ONE report batch (up to REPORT_BATCH cycles: writer -> lint
  # -> auditor -> optional 1 rewrite -> audit). Never starves cycle_review.
  REPORT_WORK_DONE=0
  REPORT_EXP_TMP=$(mktemp /tmp/claude_report_export.XXXXXX.jsonl)
  REPORT_RESP_TMP=$(mktemp /tmp/claude_report_resp.XXXXXX.jsonl)

  local batch_ids=""
  local step
  for step in 1 2 3 4; do
    if (( STOP == 1 )); then
      release_active_report_claims
      return 0
    fi
    : > "$REPORT_EXP_TMP"
    : > "$REPORT_RESP_TMP"
    local export_cmd=(
      docker compose -f "$COMPOSE_FILE" exec -T api
      python -m backend.library.cycle_reports --report-export "$REPORT_BATCH"
    )
    if [[ -n "$batch_ids" ]]; then
      export_cmd+=(--cycle-ids "$batch_ids" --pending-only)
    fi
    if ! "${export_cmd[@]}" > "$REPORT_EXP_TMP" 2>> "$LOG_FILE"; then
      log "report-export failed (step=$step)"
      release_active_report_claims
      return 1
    fi
    if [[ ! -s "$REPORT_EXP_TMP" ]]; then
      ACTIVE_REPORT_IDS=""
      return 0
    fi
    REPORT_WORK_DONE=1
    if [[ -z "$batch_ids" ]]; then
      batch_ids=$(python3 -c '
import json, sys
ids = []
for line in open(sys.argv[1], encoding="utf-8"):
    if line.strip():
        cid = str(json.loads(line)["cycle_id"])
        if cid not in ids:
            ids.append(cid)
print(",".join(ids))
' "$REPORT_EXP_TMP" 2>/dev/null || true)
    fi
    ACTIVE_REPORT_IDS="$batch_ids"

    local rcount
    rcount=$(wc -l < "$REPORT_EXP_TMP")
    log "report step=$step exported $rcount task(s) ids=$batch_ids"

    local rc=0
    STATS_TMP=$(mktemp /tmp/claude_stats.XXXXXX.json)
    publish_claude_status "running"
    set +e
    python3 "$HELPER" \
      --parallel "$PARALLEL" \
      --timeout "$CALL_TIMEOUT" \
      --model "$REPORT_WRITER_MODEL" \
      --auditor-model "$REPORT_AUDITOR_MODEL" \
      --claude-bin "$CLAUDE_BIN" \
      --stats-file "$STATS_TMP" \
      < "$REPORT_EXP_TMP" > "$REPORT_RESP_TMP" 2>> "$LOG_FILE"
    rc=$?
    set -e
    if (( rc == 75 )); then
      publish_claude_status "rate_limited" "$STATS_TMP"
    else
      publish_claude_status "running" "$STATS_TMP"
    fi

    if [[ -s "$REPORT_RESP_TMP" ]]; then
      if rep_out=$(docker compose -f "$COMPOSE_FILE" exec -T api \
          python -m backend.library.cycle_reports --apply-responses \
          < "$REPORT_RESP_TMP" 2>> "$LOG_FILE"); then
        log "report step=$step applied: $(printf '%s' "$rep_out" | tr '\n' ' ' | tr -s ' ')"
      else
        log "report step=$step apply-responses failed"
      fi
    fi

    if (( rc == 75 )); then
      release_active_report_claims
      return 75
    elif (( rc != 0 )); then
      log "report step=$step helper failed rc=$rc"
      release_active_report_claims
      return 1
    fi
    ACTIVE_REPORT_IDS=""
  done
  ACTIVE_REPORT_IDS=""
  return 0
}

run_lessons_step() {
  SYNTH_TMP=$(mktemp /tmp/claude_lessons_synth.XXXXXX.json)
  CAND_TMP=$(mktemp /tmp/claude_lessons_cand.XXXXXX.json)
  REPLAY1_TMP=$(mktemp /tmp/claude_lessons_r1.XXXXXX.jsonl)
  RESP1_TMP=$(mktemp /tmp/claude_lessons_resp1.XXXXXX.jsonl)
  REPLAY2_TMP=$(mktemp /tmp/claude_lessons_r2.XXXXXX.jsonl)
  RESP2_TMP=$(mktemp /tmp/claude_lessons_resp2.XXXXXX.jsonl)

  if ! docker compose -f "$COMPOSE_FILE" exec -T api \
      python -m backend.library.cycle_review --lessons-export \
      > "$SYNTH_TMP" 2>> "$LOG_FILE"; then
    log "lessons-export failed"
    return 1
  fi
  if [[ ! -s "$SYNTH_TMP" ]]; then
    return 0
  fi

  log "lessons synthesis triggered; calling claude -p"
  local rc=0
  set +e
  python3 "$HELPER" --synthesize \
    --timeout "$CALL_TIMEOUT" \
    --model "$CLAUDE_MODEL" \
    --claude-bin "$CLAUDE_BIN" \
    < "$SYNTH_TMP" > "$CAND_TMP" 2>> "$LOG_FILE"
  rc=$?
  set -e
  if (( rc == 75 )); then
    return 75
  elif (( rc != 0 )) || [[ ! -s "$CAND_TMP" ]]; then
    log "lessons synthesis failed rc=$rc"
    return 1
  fi

  local cand_json
  cand_json=$(cat "$CAND_TMP")
  local lesson_count
  lesson_count=$(python3 -c 'import json,sys; print(len(json.loads(sys.argv[1]).get("lessons") or []))' "$cand_json" 2>/dev/null || echo 0)
  if (( lesson_count == 0 )); then
    if noop_out=$(docker compose -f "$COMPOSE_FILE" exec -T api \
        python -m backend.library.cycle_review --lessons-apply-replay \
        --stage 1 --candidate "$cand_json" < /dev/null 2>> "$LOG_FILE"); then
      log "lessons noop recorded: $(printf '%s' "$noop_out" | tr '\n' ' ' | tr -s ' ')"
    fi
    return 0
  fi

  # Stage 1 replay: target mistakes + 15 borderline kept canaries
  if ! docker compose -f "$COMPOSE_FILE" exec -T api \
      python -m backend.library.cycle_review --lessons-replay-export \
      --stage 1 --candidate "$cand_json" \
      > "$REPLAY1_TMP" 2>> "$LOG_FILE"; then
    log "lessons stage 1 replay-export failed"
    return 1
  fi
  if [[ -s "$REPLAY1_TMP" ]]; then
    set +e
    python3 "$HELPER" \
      --parallel "$PARALLEL" \
      --timeout "$CALL_TIMEOUT" \
      --model "$CLAUDE_MODEL" \
      --claude-bin "$CLAUDE_BIN" \
      < "$REPLAY1_TMP" > "$RESP1_TMP" 2>> "$LOG_FILE"
    rc=$?
    set -e
    if (( rc == 75 )); then
      return 75
    elif (( rc != 0 )); then
      log "lessons stage 1 helper failed rc=$rc"
      return 1
    fi
  fi

  local s1_out
  if ! s1_out=$(docker compose -f "$COMPOSE_FILE" exec -T api \
      python -m backend.library.cycle_review --lessons-apply-replay \
      --stage 1 --candidate "$cand_json" \
      < "$RESP1_TMP" 2>> "$LOG_FILE"); then
    log "lessons stage 1 apply-replay failed"
    return 1
  fi
  log "lessons stage 1 result: $(printf '%s' "$s1_out" | tr '\n' ' ' | tr -s ' ')"

  local s1_passed
  s1_passed=$(python3 -c 'import json,sys; print("1" if json.loads(sys.argv[1]).get("passed") else "0")' "$s1_out" 2>/dev/null || echo 0)
  if [[ "$s1_passed" != "1" ]]; then
    return 0
  fi

  # Stage 2 replay: 25-30 additional held-out kept cycles
  if ! docker compose -f "$COMPOSE_FILE" exec -T api \
      python -m backend.library.cycle_review --lessons-replay-export \
      --stage 2 --candidate "$cand_json" \
      > "$REPLAY2_TMP" 2>> "$LOG_FILE"; then
    log "lessons stage 2 replay-export failed"
    return 1
  fi
  if [[ -s "$REPLAY2_TMP" ]]; then
    set +e
    python3 "$HELPER" \
      --parallel "$PARALLEL" \
      --timeout "$CALL_TIMEOUT" \
      --model "$CLAUDE_MODEL" \
      --claude-bin "$CLAUDE_BIN" \
      < "$REPLAY2_TMP" > "$RESP2_TMP" 2>> "$LOG_FILE"
    rc=$?
    set -e
    if (( rc == 75 )); then
      return 75
    elif (( rc != 0 )); then
      log "lessons stage 2 helper failed rc=$rc"
      return 1
    fi
  fi

  local s2_out
  if s2_out=$(docker compose -f "$COMPOSE_FILE" exec -T api \
      python -m backend.library.cycle_review --lessons-apply-replay \
      --stage 2 --candidate "$cand_json" --stage1-metrics "$s1_out" \
      < "$RESP2_TMP" 2>> "$LOG_FILE"); then
    log "lessons stage 2 result: $(printf '%s' "$s2_out" | tr '\n' ' ' | tr -s ' ')"
  else
    log "lessons stage 2 apply-replay failed"
    return 1
  fi
  return 0
}

log "started compose=$COMPOSE_FILE batch=$EXPORT_BATCH parallel=$PARALLEL timeout=${CALL_TIMEOUT}s model=$CLAUDE_MODEL"

while (( STOP == 0 )); do
  publish_gemini_status
  EXPORT_TMP=$(mktemp /tmp/claude_cycle_export.XXXXXX.jsonl)
  RESP_TMP=$(mktemp /tmp/claude_cycle_resp.XXXXXX.jsonl)

  if ! docker compose -f "$COMPOSE_FILE" exec -T api \
      python -m backend.library.cycle_review --export "$EXPORT_BATCH" \
      > "$EXPORT_TMP" 2>> "$LOG_FILE"; then
    log "export failed; sleeping ${ERROR_SLEEP}s"
    cleanup
    sleep_interruptible "$ERROR_SLEEP"
    continue
  fi

  if [[ ! -s "$EXPORT_TMP" ]]; then
    REPORT_WORK_DONE=0
    set +e
    run_reports_step
    reports_rc=$?
    set -e
    if (( reports_rc == 75 )); then
      cleanup
      log "subscription usage/rate limit hit during reports; backing off ${LIMIT_SLEEP}s"
      sleep_interruptible "$LIMIT_SLEEP"
      continue
    fi
    set +e
    run_lessons_step
    lessons_rc=$?
    set -e
    cleanup
    if (( lessons_rc == 75 )); then
      log "subscription usage/rate limit hit during lessons; backing off ${LIMIT_SLEEP}s"
      sleep_interruptible "$LIMIT_SLEEP"
      continue
    fi
    if (( REPORT_WORK_DONE == 1 )); then
      continue
    fi
    publish_claude_status "sleeping"
    log "no eligible cycles; sleeping ${IDLE_SLEEP}s"
    sleep_interruptible "$IDLE_SLEEP"
    continue
  fi

  count=$(wc -l < "$EXPORT_TMP")
  log "exported $count cycle prompt(s)"

  STATS_TMP=$(mktemp /tmp/claude_stats.XXXXXX.json)
  publish_claude_status "running"
  set +e
  python3 "$HELPER" \
    --parallel "$PARALLEL" \
    --timeout "$CALL_TIMEOUT" \
    --model "$CLAUDE_MODEL" \
    --claude-bin "$CLAUDE_BIN" \
    --stats-file "$STATS_TMP" \
    < "$EXPORT_TMP" > "$RESP_TMP" 2>> "$LOG_FILE"
  helper_rc=$?
  set -e
  if (( helper_rc == 75 )); then
    publish_claude_status "rate_limited" "$STATS_TMP"
  else
    publish_claude_status "sleeping" "$STATS_TMP"
  fi

  if [[ -s "$RESP_TMP" ]]; then
    if apply_out=$(docker compose -f "$COMPOSE_FILE" exec -T api \
        python -m backend.library.cycle_review --apply-responses \
        < "$RESP_TMP" 2>> "$LOG_FILE"); then
      compact=$(printf '%s' "$apply_out" | tr '\n' ' ' | tr -s ' ')
      log "applied responses: $compact"
    else
      log "apply-responses failed"
    fi
  fi

  cleanup

  if (( helper_rc == 75 )); then
    log "subscription usage/rate limit hit; backing off ${LIMIT_SLEEP}s"
    sleep_interruptible "$LIMIT_SLEEP"
    continue
  elif (( helper_rc != 0 )); then
    log "helper exited rc=$helper_rc; sleeping ${ERROR_SLEEP}s"
    sleep_interruptible "$ERROR_SLEEP"
    continue
  fi
done

publish_claude_status "stopped"
log "stopped cleanly"
