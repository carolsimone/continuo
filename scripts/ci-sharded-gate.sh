#!/usr/bin/env bash
# The pass rule of ci-sharded's final job, the one required check.
#
# Reads the job's `needs` context, as JSON, from the NEEDS environment
# variable, prints each job's result, and exits 0 when the run passes:
#   * every job succeeded, or
#   * the pull request is docs-only (the changes job succeeded and its
#     `docs-only` output is "true"), the jobs that run on every pull request
#     (changes and checks) succeeded, and each other job succeeded or was
#     skipped.
# Otherwise it exits 1 and prints an error that says why: NEEDS holds no jobs,
# a job's result cannot be read, or the named jobs did not pass.
#
# TestCIShardedAlwaysRunJobsAreTheOnesDocsOnlyKeeps in pkg/deploycheck holds
# ALWAYS_RUN to the jobs of ci-sharded.yml that a docs-only pull request does
# not skip.
set -uo pipefail

# The jobs that run on a docs-only pull request too: checks runs make guards,
# which reads documentation.
ALWAYS_RUN='["changes","checks"]'

if ! jq -e 'type == "object" and length > 0' <<<"${NEEDS:-}" >/dev/null 2>&1; then
  echo "::error::NEEDS holds no jobs: ${NEEDS:-<unset>}"
  exit 1
fi

jq -r 'to_entries[] | "\(.key)=\(.value.result)"' <<<"$NEEDS"

if ! docs_only="$(jq -r '.changes.result == "success" and .changes.outputs["docs-only"] == "true"' <<<"$NEEDS")"; then
  echo "::error::could not read the jobs' results from NEEDS"
  exit 1
fi
if [ "$docs_only" = true ]; then
  echo "docs-only pull request: changes and checks must succeed, every other job may be skipped"
fi

# A job passes when it succeeded, or when it was skipped on a docs-only pull
# request and is not one of ALWAYS_RUN. A job of ALWAYS_RUN missing from NEEDS
# does not pass either.
if ! not_passed="$(jq -r --argjson always "$ALWAYS_RUN" --argjson docs_only "$docs_only" '
  def may_skip($job): $docs_only and (($always | index($job)) == null);
  . as $needs
  | [ to_entries[]
      | select(.value.result != "success")
      | select(.value.result != "skipped" or (may_skip(.key) | not))
      | .key ]
    + [ $always[] | select(. as $job | $needs | has($job) | not) ]
  | unique | .[]' <<<"$NEEDS")"; then
  echo "::error::could not read the jobs' results from NEEDS"
  exit 1
fi

if [ -n "$not_passed" ]; then
  echo "::error::these jobs did not pass: $(paste -sd ' ' - <<<"$not_passed")"
  exit 1
fi
