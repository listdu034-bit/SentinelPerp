#!/usr/bin/env bash
# Host-side worker loop for Binance AI cycle review using the host's Claude Code
# subscription. Credentials stay on the host (/root/.claude); the container only
# exports prompts and applies validated JSON verdicts.
set -euo pipefail

COMPOSE_FILE="${COMPOSE_FILE:-/root/SentinelPerp/docker-compose.yml}"
EXPORT_BATCH="${EXPORT_BATCH:-3}"
PARALLEL="${PARALLEL:-2}"
CALL_TIMEOUT="${CALL_TIMEOUT:-600}"
IDLE_SLEEP="${IDLE_SLEEP:-600}"
LIMIT_SLEEP="${LIMIT_SLEEP:-1800}"
ERROR_SLEEP="${ERROR_SLEEP:-60}"
LOG_DIR="${LOG_DIR:-/root/ops-tools/logs}"
LOG_FILE="${LOG_FILE:-$LOG_DIR/claude_cycle_review.log}"
HELPER="${HELPER:-/root/ops-tools/claude_cycle_review_helper.py}"
export PATH="/root/.local/bin:${PATH:-/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin}"
CLAUDE_MODEL="${CLAUDE_MODEL:-claude-opus-5-5}"
CLAUDE_BIN="${CLAUDE_BIN:-/root/.local/bin/claude}"

mkdir -p "$LOG_DIR"

STOP=0
SLEEP_PID=""
EXPORT_TMP=""
RESP_TMP=""

log() {
  printf '%s [claude_cycle_review] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >> "$LOG_FILE"
}

cleanup() {
  [[ -n "$EXPORT_TMP" && -f "$EXPORT_TMP" ]] && rm -f "$EXPORT_TMP"
  [[ -n "$RESP_TMP" && -f "$RESP_TMP" ]] && rm -f "$RESP_TMP"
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

log "started compose=$COMPOSE_FILE batch=$EXPORT_BATCH parallel=$PARALLEL timeout=${CALL_TIMEOUT}s model=$CLAUDE_MODEL"

while (( STOP == 0 )); do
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
    log "no eligible cycles; sleeping ${IDLE_SLEEP}s"
    cleanup
    sleep_interruptible "$IDLE_SLEEP"
    continue
  fi

  count=$(wc -l < "$EXPORT_TMP")
  log "exported $count cycle prompt(s)"

  set +e
  python3 "$HELPER" \
    --parallel "$PARALLEL" \
    --timeout "$CALL_TIMEOUT" \
    --model "$CLAUDE_MODEL" \
    --claude-bin "$CLAUDE_BIN" \
    < "$EXPORT_TMP" > "$RESP_TMP" 2>> "$LOG_FILE"
  helper_rc=$?
  set -e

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

log "stopped cleanly"
