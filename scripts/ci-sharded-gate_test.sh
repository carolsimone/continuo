#!/usr/bin/env bash
# Runs scripts/ci-sharded-gate.sh, the pass rule of ci-sharded's final job,
# against the `needs` context of runs it must pass and fail:
#   * every job succeeded: it passes;
#   * any job failed, was cancelled or was skipped on a pull request that
#     changes code: it fails;
#   * on a docs-only pull request (the changes job succeeded and says so) it
#     passes when changes and checks succeeded and every other job was skipped,
#     and fails when changes or checks did not succeed, or another job failed
#     or was cancelled;
#   * a docs-only flag from a changes job that did not succeed, a needs
#     context that is empty or not JSON, a job entry it cannot read, and a
#     needs context without changes or checks: it fails and says why.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; G="${HERE}/ci-sharded-gate.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ci-sharded-gate_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
pass(){ echo "ok - $1"; }
miss(){ echo "NOT OK - $1"; sed 's/^/    /' "$tmp/out"; fail=1; }

# needs [docs=<true|false>] [<job>=<result>]...: a needs context in which
# every job of ci-sharded succeeded, but for the results given; docs= sets the
# changes job's docs-only output, which a push leaves unset.
needs(){
  local ctx arg
  ctx='{"changes":{"result":"success","outputs":{}},"checks":{"result":"success","outputs":{}},"plan":{"result":"success","outputs":{}},"go-tests":{"result":"success","outputs":{}},"topology-controller-image":{"result":"success","outputs":{}},"trino-seed-load":{"result":"success","outputs":{}},"empty-table-identity":{"result":"success","outputs":{}},"e2e":{"result":"success","outputs":{}}}'
  for arg in "$@"; do
    case "$arg" in
      docs=*) ctx="$(jq --arg v "${arg#docs=}" '.changes.outputs["docs-only"] = $v' <<<"$ctx")" ;;
      *=*)
        jq -e --arg j "${arg%%=*}" 'has($j)' <<<"$ctx" >/dev/null \
          || { echo "${arg%%=*}" >> "$tmp/unknown-jobs"; }
        ctx="$(jq --arg j "${arg%%=*}" --arg r "${arg#*=}" '.[$j].result = $r' <<<"$ctx")" ;;
    esac
  done
  printf '%s' "$ctx"
}
# The jobs a docs-only pull request skips.
DOCS_SKIPS=(plan=skipped go-tests=skipped topology-controller-image=skipped trino-seed-load=skipped empty-table-identity=skipped e2e=skipped)

# expect <pass|fail> <name> <needs json> [<text the output must hold>]
expect(){
  local want="$1" name="$2" ctx="$3" text="${4:-}" rc verb=passes
  [ "$want" = fail ] && verb=fails
  NEEDS="$ctx" bash "$G" > "$tmp/out" 2>&1; rc=$?
  if { [ "$want" = pass ] && [ "$rc" -eq 0 ]; } || { [ "$want" = fail ] && [ "$rc" -eq 1 ]; }; then
    if [ -z "$text" ] || grep -qF -- "$text" "$tmp/out"; then pass "${verb}: ${name}"; return; fi
    miss "${verb}: ${name} (output lacks '${text}')"; return
  fi
  miss "${verb}: ${name} (exit ${rc})"
}

expect pass 'every job succeeded on a code pull request' "$(needs docs=false)"
expect pass 'every job succeeded on a push, whose changes job sets no flag' "$(needs)"
expect fail 'e2e failed' "$(needs docs=false e2e=failure)" '::error::these jobs did not pass: e2e'
expect fail 'go-tests was cancelled' "$(needs docs=false go-tests=cancelled)"
expect fail 'plan was skipped on a code pull request' "$(needs docs=false plan=skipped go-tests=skipped e2e=skipped)"
expect fail 'checks failed on a code pull request' "$(needs docs=false checks=failure)"
expect fail 'changes failed and the rest was skipped' "$(needs changes=failure "${DOCS_SKIPS[@]}")"

expect pass 'docs-only: changes and checks succeeded, the rest skipped' "$(needs docs=true "${DOCS_SKIPS[@]}")" 'docs-only pull request'
expect pass 'docs-only: a job that ran anyway succeeded' "$(needs docs=true "${DOCS_SKIPS[@]}" topology-controller-image=success)"
expect fail 'docs-only: checks failed' "$(needs docs=true "${DOCS_SKIPS[@]}" checks=failure)" '::error::these jobs did not pass: checks'
expect fail 'docs-only: checks was skipped' "$(needs docs=true "${DOCS_SKIPS[@]}" checks=skipped)"
expect fail 'docs-only: checks was cancelled' "$(needs docs=true "${DOCS_SKIPS[@]}" checks=cancelled)"
expect fail 'docs-only: a job that ran anyway failed' "$(needs docs=true "${DOCS_SKIPS[@]}" topology-controller-image=failure)"
expect fail 'docs-only: e2e was cancelled' "$(needs docs=true "${DOCS_SKIPS[@]}" e2e=cancelled)"
expect fail 'docs-only flag from a changes job that failed' "$(needs docs=true changes=failure "${DOCS_SKIPS[@]}")"

expect fail 'an empty needs context' '{}' '::error::NEEDS holds no jobs'
expect fail 'no needs context at all' '' '::error::NEEDS holds no jobs'
expect fail 'a needs context that is not JSON' 'not json' '::error::NEEDS holds no jobs'
expect fail 'a job whose entry is not an object' '{"changes":{"result":"success","outputs":{}},"checks":"success"}' \
  "::error::could not read the jobs' results from NEEDS"
expect fail 'a changes job whose outputs are not an object' '{"changes":{"result":"success","outputs":"x"},"checks":{"result":"success"}}' \
  "::error::could not read the jobs' results from NEEDS"
expect fail 'docs-only, and checks is missing from the needs context' \
  "$(needs docs=true "${DOCS_SKIPS[@]}" | jq 'del(.checks)')" '::error::these jobs did not pass: checks'
expect fail 'a code pull request, and checks is missing from the needs context' \
  "$(needs docs=false | jq 'del(.checks)')" '::error::these jobs did not pass: checks'

expect pass 'prints each job and its result' "$(needs docs=true "${DOCS_SKIPS[@]}")" 'e2e=skipped'

# A case that names a job ci-sharded does not have tests nothing.
if [ -s "$tmp/unknown-jobs" ]; then
  echo "NOT OK - every case names jobs of ci-sharded; unknown: $(sort -u "$tmp/unknown-jobs" | paste -sd ' ' -)"; fail=1
fi

exit "$fail"
