#!/usr/bin/env bash
# Only this hosted job has contents:write. Never execute this script on the host.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true ]] || { echo 'GitHub Actions only' >&2; exit 2; }
: "${CI_RESULTS_PAYLOAD:?}" "${CI_RESULTS_RELATIVE:?}" "${GITHUB_TOKEN:?}"
[[ -f $CI_RESULTS_PAYLOAD/$CI_RESULTS_RELATIVE/status.json ]] || exit 2

ci_publish_dir=$(mktemp -d "$RUNNER_TEMP/ci-results-git.XXXXXX")
# Supply the default token through environment-based git configuration, not a
# tokenized remote URL or a command argument. Do not print the credential.
ci_auth=$(printf 'x-access-token:%s' "$GITHUB_TOKEN" | base64 -w0)
echo "::add-mask::$ci_auth"
export GIT_CONFIG_COUNT=1
export GIT_CONFIG_KEY_0="http.$GITHUB_SERVER_URL/.extraheader"
export GIT_CONFIG_VALUE_0="AUTHORIZATION: basic $ci_auth"
git init --quiet --initial-branch=bootstrap "$ci_publish_dir"
git -C "$ci_publish_dir" remote add origin "$GITHUB_SERVER_URL/$GITHUB_REPOSITORY.git"
git -C "$ci_publish_dir" config user.name 'github-actions[bot]'
git -C "$ci_publish_dir" config user.email '41898282+github-actions[bot]@users.noreply.github.com'

ci_remote_status=0
git -C "$ci_publish_dir" ls-remote --exit-code --heads origin refs/heads/ci-results \
  > "$RUNNER_TEMP/ci-results-remote.txt" || ci_remote_status=$?
if (( ci_remote_status == 0 )); then
  git -C "$ci_publish_dir" fetch --no-tags origin refs/heads/ci-results
  git -C "$ci_publish_dir" switch --quiet --create ci-results FETCH_HEAD
elif (( ci_remote_status == 2 )); then
  # First publication: a root commit with no parent from the application branch.
  git -C "$ci_publish_dir" switch --orphan ci-results
else
  echo 'Cannot determine remote ci-results branch' >&2
  exit "$ci_remote_status"
fi

cp -a "$CI_RESULTS_PAYLOAD/." "$ci_publish_dir/"
git -C "$ci_publish_dir" add -- "$CI_RESULTS_RELATIVE"
if ! git -C "$ci_publish_dir" diff --cached --quiet; then
  git -C "$ci_publish_dir" commit -m "CI results: $GITHUB_REF_NAME $GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
fi

# Initial push plus up to three fetch+rebase retries for concurrent publishers.
# Each run appends its own directory; never force push or replace other runs.
for ((ci_retry=0; ci_retry<=3; ci_retry++)); do
  if git -C "$ci_publish_dir" push origin HEAD:refs/heads/ci-results; then
    echo "Published ci-results:$CI_RESULTS_RELATIVE" | tee -a "$GITHUB_STEP_SUMMARY"
    exit 0
  fi
  if (( ci_retry == 3 )); then break; fi
  git -C "$ci_publish_dir" fetch --no-tags origin refs/heads/ci-results
  if git -C "$ci_publish_dir" merge-base HEAD FETCH_HEAD >/dev/null; then
    git -C "$ci_publish_dir" rebase FETCH_HEAD
  else
    # Two refs can create the orphan branch simultaneously, with unrelated roots.
    git -C "$ci_publish_dir" rebase --onto FETCH_HEAD --root
  fi
done
echo 'ci-results push failed after three fetch+rebase retries' >&2
exit 1
