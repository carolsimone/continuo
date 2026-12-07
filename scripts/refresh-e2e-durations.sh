#!/usr/bin/env bash
# Keeps tests/e2e/durations.json, the times ci-sharded's plan job splits the
# e2e suite by, current. The e2e-durations workflow runs it each day in a
# checkout of main.
#
# It takes the latest green ci-sharded run of a push to main and downloads its
# e2e-durations artifact: the times its shards recorded (durations.json) and
# how many shards it planned (shards.txt).
# It lists the suite's tests with `go test -list` and asks
# `scripts/e2e-shards.py refresh` (run by `uv run --project scripts`, with the
# Python scripts/pyproject.toml names) whether the committed file still plans
# shards that run about as long: it does not when, measured with the run's
# times, the slowest shard runs more than MARGIN longer than the fastest and
# the run's times plan a slowest shard at least 5% shorter (MIN_GAIN in
# e2e-shards.py). The verdict's summary goes to the step summary.
#
# When the file needs the run's times, and no pull request from this
# repository's BRANCH is open (a fork's branch of that name does not count),
# it commits the refreshed file on top of the checkout's HEAD as the GitHub
# App whose token is PR_TOKEN, with a sign-off, force-pushes the commit to
# BRANCH and opens a pull request to main with that token. A pull request
# from BRANCH that is still open is left alone, so the next run after its
# merge (or its closing) decides again.
#
# It fails, pushing nothing, when there is no green run, the run has no
# unexpired e2e-durations artifact or one with no shard count, its times
# cover no listed test, or a pull request is needed and
# PR_TOKEN is empty (the App's secrets are not set).
#
# Environment (defaults in brackets; the tests point them at a local fixture):
#   REPO            the repository [$GITHUB_REPOSITORY]
#   GH_TOKEN        the token gh reads the runs and pull requests with
#   PR_TOKEN        the GitHub App token that pushes BRANCH and opens the pull request
#   APP_SLUG        the App's slug, which names the commit's author
#   SHARD_ONE_WORK  the name the first shard's container tests are recorded
#                   under, which the workflow sets as ci-sharded.yml does [required]
#   MARGIN          the spread, as a fraction, above which the file is refreshed [0.2]
#   BRANCH          the branch the pull request comes from [ci/e2e-durations]
#   PUSH_URL        where BRANCH is pushed [https://github.com/$REPO.git, with PR_TOKEN]
#   GH              the gh executable [gh]
#   GO              the go executable [go]
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="${REPO:-${GITHUB_REPOSITORY:-}}"
PR_TOKEN="${PR_TOKEN:-}"
APP_SLUG="${APP_SLUG:-}"
SHARD_ONE_WORK="${SHARD_ONE_WORK:-}"
MARGIN="${MARGIN:-0.2}"
BRANCH="${BRANCH:-ci/e2e-durations}"
GH="${GH:-gh}"
GO="${GO:-go}"
DURATIONS=tests/e2e/durations.json
TITLE="test(e2e): refresh the e2e test durations"

die() { echo "refresh-e2e-durations: $*" >&2; exit 1; }
say() { echo "refresh-e2e-durations: $*" >&2; }

[ -n "$REPO" ] || die "REPO is not set (GITHUB_REPOSITORY in a workflow)"
[ -n "$SHARD_ONE_WORK" ] || die "SHARD_ONE_WORK is not set (the workflow sets it as ci-sharded.yml does)"
root="$(git rev-parse --show-toplevel)"
cd "$root"
[ -f "$DURATIONS" ] || die "no ${DURATIONS} in ${root}"

work="$(mktemp -d "${TMPDIR:-/tmp}/refresh-e2e-durations.XXXXXX")"
trap 'rm -rf "$work"' EXIT

run="$("$GH" run list --repo "$REPO" --workflow ci-sharded.yml --branch main --event push --status success --limit 1 \
  --json databaseId,headSha,url)"
run_id="$(jq -r '.[0].databaseId // empty' <<<"$run")"
[ -n "$run_id" ] || die "no green ci-sharded run of a push to main in ${REPO}"
run_sha="$(jq -r '.[0].headSha' <<<"$run")"
run_url="$(jq -r '.[0].url' <<<"$run")"
say "reading the times of ${run_url} (commit ${run_sha})"

# One "<name>\t<expired>" line per artifact.
artifacts="$("$GH" api "repos/${REPO}/actions/runs/${run_id}/artifacts" --paginate \
  --jq '.artifacts[] | "\(.name)\t\(.expired)"')"
grep -qx "$(printf 'e2e-durations\tfalse')" <<<"$artifacts" \
  || die "${run_url} has no e2e-durations artifact to download (ci-sharded keeps it 30 days)"
"$GH" run download "$run_id" --repo "$REPO" --name e2e-durations --dir "${work}/fresh"
shards="$({ tr -d '[:space:]' < "${work}/fresh/shards.txt"; } 2>/dev/null || true)"
[[ "$shards" =~ ^[1-9][0-9]*$ ]] \
  || die "the e2e-durations artifact of ${run_url} records no shard count (shards.txt), so the plan cannot match the run's"

(cd tests/e2e && "$GO" test -list '.*' .) > "${work}/tests.txt"

uv run --project "${HERE}" "${HERE}/e2e-shards.py" refresh \
  --tests "${work}/tests.txt" \
  --durations "$DURATIONS" \
  --fresh "${work}/fresh/durations.json" \
  --shards "$shards" \
  --reserve-first-from "$SHARD_ONE_WORK" \
  --margin "$MARGIN" \
  --out "${work}/durations.json" \
  --body "${work}/plan.md" > "${work}/verdict.json"

{
  echo "Times from [ci-sharded run ${run_id}](${run_url}) on \`${run_sha}\`, planned in ${shards} shards."
  echo
  cat "${work}/plan.md"
} > "${work}/summary.md"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  cat "${work}/summary.md" >> "$GITHUB_STEP_SUMMARY"
fi

if [ "$(jq -r '.refresh' "${work}/verdict.json")" != true ]; then
  say "the shards stay balanced; nothing to refresh"
  exit 0
fi

# --head matches a branch name in any repository, so a fork's pull request
# from a branch of the same name is left out.
open_prs="$("$GH" pr list --repo "$REPO" --head "$BRANCH" --state open --json url,isCrossRepository)"
open_pr="$(jq -r '[.[] | select(.isCrossRepository | not)][0].url // ""' <<<"$open_prs")"
if [ -n "$open_pr" ]; then
  say "the refresh pull request ${open_pr} is still open; it is left as it is"
  exit 0
fi

[ -n "$PR_TOKEN" ] || die "the shards need new times, but there is no GitHub App token to open the pull request: set the repository secrets E2E_DURATIONS_APP_ID and E2E_DURATIONS_APP_PRIVATE_KEY (tests/e2e/README.md, \"How CI runs it\")"
[ -n "$APP_SLUG" ] || die "APP_SLUG is not set"

bot_id="$("$GH" api "users/${APP_SLUG}[bot]" --jq .id)"
bot_name="${APP_SLUG}[bot]"
bot_email="${bot_id}+${APP_SLUG}[bot]@users.noreply.github.com"

cp "${work}/durations.json" "$DURATIONS"
git add "$DURATIONS"
GIT_AUTHOR_NAME="$bot_name" GIT_AUTHOR_EMAIL="$bot_email" \
  GIT_COMMITTER_NAME="$bot_name" GIT_COMMITTER_EMAIL="$bot_email" \
  git commit -q -s -F - <<EOF
${TITLE}

The times of ci-sharded run ${run_id} (${run_url}), on ${run_sha},
replace the committed ones, so the e2e shards run about as long again.
EOF

push_url="${PUSH_URL:-https://x-access-token:${PR_TOKEN}@github.com/${REPO}.git}"
if ! git push -q --force "$push_url" "HEAD:refs/heads/${BRANCH}" 2>"${work}/push.err"; then
  push_err="$(cat "${work}/push.err")"
  printf '%s\n' "${push_err//"$PR_TOKEN"/***}" >&2
  die "could not push ${BRANCH}"
fi

{
  cat "${work}/summary.md"
  echo
  echo "Opened by the e2e-durations workflow (\`scripts/refresh-e2e-durations.sh\`). It opens no other refresh pull request while this one is open."
} > "${work}/body.md"
url="$(GH_TOKEN="$PR_TOKEN" "$GH" pr create --repo "$REPO" --base main --head "$BRANCH" --title "$TITLE" --body-file "${work}/body.md")"
say "opened ${url}"
