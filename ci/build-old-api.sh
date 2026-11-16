#!/usr/bin/env bash
# Build the actual pre-migration API only on the hosted runner.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true ]] || { echo 'GitHub Actions only' >&2; exit 2; }
: "${CI_ARTIFACTS:?}" "${GITHUB_ENV:?}" "${RUNNER_TEMP:?}"
mkdir -p "$CI_ARTIFACTS"
git log --reverse --diff-filter=A --format=%H HEAD -- scripts/migrate_long_short_features.sql \
  > "$CI_ARTIFACTS/ls-migration-introduction.txt"
read -r ci_ls_introduction < "$CI_ARTIFACTS/ls-migration-introduction.txt"
[[ -n $ci_ls_introduction ]] || { echo 'Long/short feature introduction not found' >&2; exit 1; }
ci_ls_source=$(git rev-parse --verify "${ci_ls_introduction}^1")
ci_ls_context=$(mktemp -d "$RUNNER_TEMP/ls-old-api.XXXXXX")
trap 'rm -rf -- "$ci_ls_context"' EXIT
git archive "$ci_ls_source" | tar -x -C "$ci_ls_context"
ci_ls_image="heavy-ls-old-api:$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
docker build --file "$ci_ls_context/docker/api.Dockerfile" \
  --label "org.opencontainers.image.revision=$ci_ls_source" \
  --tag "$ci_ls_image" "$ci_ls_context"
{
  echo "LS_OLD_API_IMAGE=$ci_ls_image"
  echo "LS_OLD_API_SOURCE_COMMIT=$ci_ls_source"
} >> "$GITHUB_ENV"
printf '{"api_image":"%s","source_commit":"%s","migration_commit":"%s"}\n' \
  "$ci_ls_image" "$ci_ls_source" "$ci_ls_introduction" \
  > "$CI_ARTIFACTS/ls-old-api-provenance.json"
