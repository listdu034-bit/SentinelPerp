#!/usr/bin/env bash
# All execution is restricted to hosted Actions; bash -n is safe on the host.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true ]] || { echo 'GitHub Actions only' >&2; exit 2; }
: "${CI_ARTIFACTS:?}"
mkdir -p "$CI_ARTIFACTS"

require_containers() {
  : "${CI_DB_CONTAINER:?}" "${CI_REDIS_CONTAINER:?}"
  [[ $CI_DB_CONTAINER == heavy-db-* && $CI_REDIS_CONTAINER == heavy-redis-* ]] || exit 2
}

logged() {
  local label=$1 start end status start_ns end_ns
  shift
  start=$(date -u +%FT%TZ)
  start_ns=$(date +%s%N)
  echo "$start START $label" | tee -a "$CI_ARTIFACTS/timings.log"
  # Do not put shell functions in an if condition: that disables errexit
  # throughout their bodies and could hide a failed migration.
  set +e
  ( set -e; "$@" ) > >(tee -a "$CI_ARTIFACTS/$label.log") 2>&1
  status=$?
  set -e
  end=$(date -u +%FT%TZ)
  end_ns=$(date +%s%N)
  echo "$end END $label exit=$status elapsed_ms=$(((end_ns-start_ns)/1000000))" | tee -a "$CI_ARTIFACTS/timings.log"
  return "$status"
}

psql_db() {
  local database=$1
  shift
  # All callers use -c or -f; none supplies SQL through stdin.
  docker exec -i "$CI_DB_CONTAINER" psql -X -U ci_test -d "$database" \
    -v ON_ERROR_STOP=1 "$@" </dev/null
}

merge_base() {
  local base
  base=$(git rev-parse --verify --end-of-options "${BASE_REF:-e8c36c3}^{commit}")
  git merge-base HEAD "$base"
}

bootstrap() {
  local database=$1 omit=${2:-} script reached_omit=0
  # Stop TimescaleDB's per-DB background worker scheduler in disposable CI test
  # databases (ci_test, ci_m2, ci_roundtrip_*) so policy jobs cannot deadlock
  # with migration/test teardown (e.g. delete_job vs policy_retention). Cluster
  # workers stay enabled for private DBs created by tests that explicitly test
  # scheduler races (test_drop_feature_aggregates_integration).
  psql_db "$database" -c "CREATE EXTENSION IF NOT EXISTS timescaledb; SELECT _timescaledb_functions.stop_background_workers();"
  psql_db "$database" -f /task-scripts/init_db.sql
  # init_db alone intentionally precedes M2 on a fresh installation.
  # Match the documented dependencies before adding branch-specific migrations.
  # Roundtrip omits the migration under test, then applies it itself. Later
  # ordered scripts can depend on that omitted one (mover_events references
  # library_cases, which only migrate_case_library creates), so they wait
  # until a roundtrip whose own subject is not their dependency.
  local ordered=(
    migrate_m2 migrate_mark_index_prices migrate_trade_repair
    migrate_liquidations_unique migrate_feature_invalidations
    migrate_invalidation_pending_since migrate_book_close migrate_source_status
    migrate_long_short migrate_long_short_features migrate_mark_index_candles
    migrate_basis_feature migrate_book_band_depth migrate_obi_10bps_feature
    migrate_cvd_rollup migrate_retire_oi_direction migrate_case_library
    migrate_collection_modes migrate_candles_only_mode migrate_mover_events
    migrate_mover_cases
    migrate_feed_episodes
    migrate_case_analysis migrate_liquidation_row_queue
    migrate_feature_hourly migrate_opportunity_score
    migrate_drop_legacy_opportunities migrate_consensus
    migrate_consensus_signals migrate_consensus_bracket migrate_trade_bot
    migrate_demo_real_compare migrate_demo_trigger_recheck migrate_manual_trade
    migrate_top_warning migrate_top_watch migrate_top_position_ratio migrate_phase migrate_phase_cycles migrate_phase_live
    migrate_no_daily migrate_top_warning_past_top migrate_case_minutes_top_position
    migrate_phase_hours migrate_cycle_library migrate_complete_cycles migrate_cycle_matches
    migrate_cycle_watch migrate_cycle_watch_kind
    migrate_pick_slots migrate_slot_x2 migrate_jev_v3
    migrate_fall_labels migrate_st_labels migrate_case_anchors migrate_live_auto
    migrate_live_auto_leverage migrate_candidate_pool migrate_live_auto_20x
    migrate_live_risk_settings migrate_live_book_gate migrate_bn_symbols
    migrate_bn_streams migrate_bn_oi_ratios migrate_bn_book migrate_bn_features
    migrate_bn_switch migrate_bn_history
  )
  local -A applied=()
  for script in "${ordered[@]}"; do
    applied["$script"]=1
    if [[ $script == "$omit" ]]; then
      reached_omit=1
    fi
    if [[ $reached_omit == 0 && -f scripts/$script.sql ]]; then
      psql_db "$database" -f "/task-scripts/$script.sql"
    fi
  done
  for script in scripts/migrate_*.sql; do
    script=${script##*/}; script=${script%.sql}
    if [[ -z ${applied[$script]:-} && $script != "$omit" ]]; then
      psql_db "$database" -f "/task-scripts/$script.sql"
    fi
  done
}

start_services() {
  docker build -f docker/timescaledb.Dockerfile -t "$CI_DB_IMAGE" .
  docker run -d --name "$CI_DB_CONTAINER" --label heavy-tests=true \
    --memory 3g --cpus 2 -p 127.0.0.1:55432:5432 \
    -e POSTGRES_USER=ci_test -e POSTGRES_PASSWORD=ci_disposable -e POSTGRES_DB=ci_test \
    --mount "type=volume,src=$CI_DB_CONTAINER-data,dst=/var/lib/postgresql/data" \
    --mount "type=bind,src=$PWD/scripts,dst=/task-scripts,readonly" \
    "$CI_DB_IMAGE" postgres -c shared_buffers=256MB -c work_mem=16MB \
    -c maintenance_work_mem=128MB -c max_connections=100 \
    -c track_commit_timestamp=on -c timescaledb.max_background_workers=8 \
    -c max_worker_processes=16
  docker run -d --name "$CI_REDIS_CONTAINER" --label heavy-tests=true \
    --memory 256m --cpus 1 -p 127.0.0.1:56379:6379 --tmpfs /data:rw,size=64m \
    redis:7.4-alpine redis-server --save '' --appendonly no \
    --maxmemory 128mb --maxmemory-policy noeviction
  local ready=false
  for ((i=0; i<90; i++)); do
    if docker exec "$CI_DB_CONTAINER" pg_isready -h 127.0.0.1 -U ci_test -d ci_test \
      && docker exec "$CI_REDIS_CONTAINER" redis-cli ping; then ready=true; break; fi
    sleep 2
  done
  [[ $ready == true ]] || { echo 'Disposable services did not become ready'; return 1; }
  docker inspect "$CI_DB_CONTAINER" "$CI_REDIS_CONTAINER" \
    --format '{{.Name}} image={{.Config.Image}} memory={{.HostConfig.Memory}} nano_cpus={{.HostConfig.NanoCpus}}' \
    > "$CI_ARTIFACTS/resources.txt"
  psql_db ci_test -c "SELECT extversion FROM pg_extension WHERE extname='timescaledb'"
}

initialize() {
  psql_db ci_test -c 'CREATE DATABASE ci_m2'
  bootstrap ci_test
  bootstrap ci_m2
  psql_db ci_m2 -c "SELECT extname,extversion FROM pg_extension WHERE extname IN ('timescaledb','vector')"
}

suite() {
  local phase=$1 subdir=$1 status=0
  # Keep the binance suite subdir distinct from the job name so collect_results.py
  # artifact_root() resolves incoming/binance rather than incoming/binance/binance.
  if [[ $phase == binance ]]; then subdir=tests; fi
  local directory="$CI_ARTIFACTS/$subdir"
  mkdir -p "$directory/reports"
  export CI_PYTEST_ARTIFACTS="$directory/reports"
  export CROSS_SECTION_REPORT="$directory/reports/cross-section.json"
  export CROSS_SECTION_STATUS_REPORT="$directory/reports/cross-section-status"
  export BOOK_DB_REPORT="$directory/reports/book-db.json"
  export OBI_MIGRATION_REPORT="$directory/reports/obi-migration.json"
  export BASIS_MIGRATION_REPORT="$directory/reports/basis-migration.json"
  export LS_FEATURE_REPORT="$directory/reports/long-short-feature.json"
  export FUNDING_TIMING_REPORT="$directory/reports/funding-timing.json"
  export TOP_WATCH_REPORT="$directory/reports/top-watch.json"
  # Each test supplies its own old/new probe mode and private probe DSN.
  unset PROBE_MODE PROBE_DSN
  local selectors=(tests) deselections=() heavy=() item
  if [[ $phase == binance ]]; then
    shopt -s nullglob
    selectors=()
    for item in tests/test_bn_*.py; do
      [[ $item == tests/test_bn_features_*.py || $item == tests/test_bn_history_*.py ]] && continue
      [[ $item == tests/test_bn_integrity.py ]] && continue
      [[ $item == tests/test_bn_switch_*.py && $item != tests/test_bn_switch_quotes.py ]] && continue
      selectors+=("$item")
    done
    shopt -u nullglob
    if (( ${#selectors[@]} == 0 )); then
      echo 'No Binance tests found (tests/test_bn_*.py).' >&2
      return 1
    fi
  elif [[ $phase == heavy ]]; then
    mapfile -t heavy < "$CI_ARTIFACTS/heavy-selectors.txt"
    selectors=("${heavy[@]}")
    if (( ${#selectors[@]} == 0 )); then
      echo 'No optional heavy tests apply to this checkout.'
      echo '<testsuites><testsuite name="heavy-not-applicable" tests="0" failures="0" errors="0" skipped="0"/></testsuites>' > "$directory/junit.xml"
      echo 'Not applicable: no selected cases' > "$directory/not-applicable.txt"
      return 0
    fi
  elif [[ $phase == suite-1 || $phase == suite-2 || $phase == suite-3 ]]; then
    mapfile -t heavy < "$CI_ARTIFACTS/heavy-selectors.txt"
    for item in "${heavy[@]}"; do
      [[ -n $item ]] && deselections+=("--deselect=$item")
    done
    local shard_output
    shard_output=$(python ci/shard_tests.py files "$phase")
    selectors=()
    if [[ -n $shard_output ]]; then
      mapfile -t selectors <<< "$shard_output"
    fi
    if (( ${#selectors[@]} == 0 )); then
      echo "No test files assigned to $phase." >&2
      return 1
    fi
  elif [[ $phase == full ]]; then
    mapfile -t heavy < "$CI_ARTIFACTS/heavy-selectors.txt"
    for item in "${heavy[@]}"; do
      [[ -n $item ]] && deselections+=("--deselect=$item")
    done
    local ignores_output ignores=()
    ignores_output=$(python ci/shard_tests.py ignores)
    if [[ -n $ignores_output ]]; then
      mapfile -t ignores <<< "$ignores_output"
      deselections+=("${ignores[@]}")
    fi
  else
    echo "Unknown suite phase: $phase (expected full, suite-1, suite-2, suite-3, heavy, or binance)" >&2
    return 2
  fi
  if python -m pytest -p ci.pytest_artifacts -rA \
    --junitxml="$directory/junit.xml" "${deselections[@]}" "${selectors[@]}"; then status=0; else status=$?; fi
  if [[ -d data ]]; then cp -a data "$directory/legacy-data"; fi
  # A skip is an error even when pytest itself exits successfully.
  if python ci/junit_summary.py --label "$phase" --no-skips --check-only "$directory/junit.xml"; then
    :
  else
    status=1
  fi
  return "$status"
}

select_heavy() {
  python ci/heavy_selection.py "$CI_ARTIFACTS/heavy-selection.json" > "$CI_ARTIFACTS/heavy-selectors.txt"
  {
    echo '### Heavy selection (excluded from full, run once in heavy)'
    echo '```json'
    cat "$CI_ARTIFACTS/heavy-selection.json"
    echo '```'
  } | tee -a "$CI_ARTIFACTS/summary.md" >> "$GITHUB_STEP_SUMMARY"
}

roundtrip() {
  local base file stem rollback backfill database expected index=0 completed=0
  base=$(merge_base)
  git diff --name-only --diff-filter=A "$base" HEAD -- 'scripts/migrate_*.sql' \
    > "$CI_ARTIFACTS/new-migrations.txt"
  if [[ ! -s $CI_ARTIFACTS/new-migrations.txt ]]; then
    echo 'No newly added migration relative to merge-base.'
    echo '### Migration round trips: not applicable (no added migrations)' | tee -a "$CI_ARTIFACTS/summary.md" >> "$GITHUB_STEP_SUMMARY"
    return 0
  fi
  expected=$(wc -l < "$CI_ARTIFACTS/new-migrations.txt")
  # Keep the migration list separate from subprocess stdin.
  while IFS= read -r file <&3; do
    stem=${file##*/}; stem=${stem#migrate_}; stem=${stem%.sql}
    rollback="scripts/rollback_$stem.sql"
    if [[ ! -f $rollback ]]; then
      echo "New migration lacks matching rollback: $file" >&2
      return 1
    fi
    index=$((index+1)); database="ci_roundtrip_$index"
    psql_db ci_test -c "CREATE DATABASE $database"
    # Fresh database; init mirrors may already define an object. Initial migrate
    # still checks idempotence, then rollback + migrate checks actual recreation.
    bootstrap "$database" "migrate_$stem"
    logged "roundtrip-$stem-migrate" psql_db "$database" -f "/task-scripts/migrate_$stem.sql"
    backfill="scripts/backfill_$stem.sql"
    if [[ $stem == opportunity_score ]]; then
      # Operational fit over feature_hourly. Not a schema backfill.
      echo "opportunity_score fit script is operational, not a schema backfill"
    elif [[ -f $backfill ]]; then
      logged "roundtrip-$stem-backfill" psql_db "$database" -f "/task-scripts/backfill_$stem.sql"
    elif [[ -f scripts/backfill_$stem.sh || -f scripts/backfill_$stem.py ]]; then
      # Never invent a backfill CLI or accidentally use its production defaults.
      if [[ $stem == mover_events ]]; then
        # Operational replay of market_features_1m. Not a schema backfill:
        # do not execute it inside the migration round trip.
        echo "mover_events python replay is operational, not a schema backfill"
      elif [[ $stem == feature_hourly ]]; then
        # Same upsert as the hourly job. Not a schema backfill.
        echo "feature_hourly python backfill is operational, not a schema backfill"
      elif [[ $stem == fall_labels ]]; then
        # Operational replay of feature_hourly for completed library_cycles.
        # Not a schema backfill: do not execute it inside the migration round trip.
        echo "fall_labels python backfill is operational, not a schema backfill"
      elif [[ $stem == st_labels ]]; then
        # Operational replay of feature_hourly for completed library_cycles.
        # Not a schema backfill: do not execute it inside the migration round trip.
        echo "st_labels python backfill is operational, not a schema backfill"
      elif [[ $stem == case_anchors ]]; then
        # Operational replay of feature_hourly for causal case anchors.
        # Not a schema backfill: do not execute it inside the migration round trip.
        echo "case_anchors python backfill is operational, not a schema backfill"
      else
        echo "Non-SQL backfill needs a reviewed runner adapter: $stem" >&2
        return 1
      fi
    else
      echo "No backfill for $stem (not applicable)"
    fi
    logged "roundtrip-$stem-rollback" psql_db "$database" -f "/task-scripts/rollback_$stem.sql"
    logged "roundtrip-$stem-remigrate" psql_db "$database" -f "/task-scripts/migrate_$stem.sql"
    psql_db ci_test -c "DROP DATABASE $database WITH (FORCE)"
    completed=$((completed+1))
  done 3< "$CI_ARTIFACTS/new-migrations.txt"
  echo "Migration round trips completed: $completed / $expected"
  if (( completed != expected )); then
    echo "Migration round-trip count mismatch: completed=$completed expected=$expected" >&2
    return 1
  fi
}

cleanup() {
  local name status=0
  for name in "$CI_DB_CONTAINER" "$CI_REDIS_CONTAINER"; do
    if docker container inspect "$name" >/dev/null 2>&1; then
      docker logs "$name" > "$CI_ARTIFACTS/$name.log" 2>&1 || status=1
      docker rm -fv "$name" || status=1
    fi
  done
  if docker volume inspect "$CI_DB_CONTAINER-data" >/dev/null 2>&1; then
    docker volume rm "$CI_DB_CONTAINER-data" || status=1
  fi
  # Only inspect names created by this job; never prune Docker globally.
  for name in "$CI_DB_CONTAINER" "$CI_REDIS_CONTAINER"; do
    if docker container inspect "$name" >/dev/null 2>&1; then
      echo "Container remains: $name"; status=1
    fi
  done
  if docker volume inspect "$CI_DB_CONTAINER-data" >/dev/null 2>&1; then status=1; fi
  return "$status"
}

collect_ids() {
  local out_file=$1 ignores_output ignores=()
  mkdir -p "$(dirname "$out_file")"
  ignores_output=$(python ci/shard_tests.py ignores)
  if [[ -n $ignores_output ]]; then
    mapfile -t ignores <<< "$ignores_output"
  fi
  python -m pytest --collect-only -q "${ignores[@]}" tests > "$out_file"
  echo "Collected test nodeids into $out_file ($(wc -l < "$out_file") lines)"
}

case ${1:-} in
  select) logged select select_heavy ;;
  diff) logged diff git diff --check "$(merge_base)" HEAD ;;
  collect-ids) logged collect-ids collect_ids "${2:?output file required}" ;;
  start) require_containers; logged start start_services ;;
  initialize) require_containers; logged initialize initialize ;;
  suite) require_containers; logged "suite-${2:?full, suite-1, suite-2, suite-3, heavy, or binance}" suite "$2" ;;
  roundtrip) require_containers; logged roundtrip roundtrip ;;
  cleanup) require_containers; logged cleanup cleanup ;;
  *) echo 'Expected select/diff/collect-ids/start/initialize/suite full|suite-1|suite-2|suite-3|heavy|binance/roundtrip/cleanup' >&2; exit 2 ;;
esac
