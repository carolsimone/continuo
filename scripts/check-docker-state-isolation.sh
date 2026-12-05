#!/usr/bin/env bash
# Fails if a workflow job that can run on a self-hosted runner uses Docker and
# keeps its Docker client state in the runner user's ~/.docker instead of a
# directory of its own.
#
# A job on a GitHub-hosted runner gets a fresh machine of its own, so it needs
# no private directory. A job counts as GitHub-hosted only when its runs-on is
# one label of GITHUB_HOSTED_LABELS below. Any other runs-on counts as
# self-hosted: `self-hosted`, a label list, an expression, and a single custom
# label, with which GitHub also picks a self-hosted runner (such as
# `ubuntu-build`). A GitHub-hosted label missing from the list only makes the
# guard ask for a step that does no harm.
#
# On a self-hosted runner every job runs as the same OS user, so unless a job
# points DOCKER_CONFIG at a private directory each job reads what the jobs
# before it left in one ~/.docker. Two things live there:
#
#   * buildx/current — the selected builder. Another job's
#     `docker buildx create --use` (every setup-buildx-action does this) moves
#     builds onto a docker-container builder, which is isolated from the
#     daemon's image store; a locally-built base tag such as
#     `FROM continuo-base:latest` then resolves against docker.io and fails
#     with "pull access denied".
#   * config.json — registry credentials, which another job's
#     docker/login-action writes and its post step removes.
#
# Selecting the builder with a `docker buildx use` step does not fix the first
# case: it writes the same shared pointer. Only the per-process BUILDX_BUILDER
# environment variable is private to the job.
set -uo pipefail

WORKFLOW_DIR="${1:-.github/workflows}"
GITHUB_HOSTED_LABELS="ubuntu-latest ubuntu-24.04 ubuntu-22.04 ubuntu-24.04-arm ubuntu-22.04-arm windows-latest windows-2025 windows-2022 macos-latest macos-15 macos-14"
rc=0

# Jobs that can run on a self-hosted runner and touch Docker must isolate
# DOCKER_CONFIG, which .github/actions/isolate-docker-state does.
while IFS= read -r violation; do
  echo "DOCKER STATE VIOLATION: ${violation}" >&2
  rc=1
done < <(
  awk -v hosted=" ${GITHUB_HOSTED_LABELS} " '
    FILENAME != prev_file {
      if (job != "") flush()
      prev_file = FILENAME; in_jobs = 0; job = ""
    }
    /^jobs:[[:space:]]*$/ { in_jobs = 1; next }
    !in_jobs { next }
    # A top-level job key: exactly two spaces of indent, then "<id>:".
    /^  [A-Za-z0-9_-]+:[[:space:]]*$/ {
      if (job != "") flush()
      job = $0; sub(/^  /, "", job); sub(/:.*$/, "", job)
      job_file = FILENAME; body = ""; runs_on = ""; next
    }
    # The job-level runs-on: four spaces of indent. A value on the next lines
    # (a YAML list) is left empty, which counts as self-hosted.
    job != "" && /^    runs-on:/ {
      runs_on = $0; sub(/^    runs-on:[[:space:]]*/, "", runs_on)
      sub(/[[:space:]]+#.*$/, "", runs_on); gsub(/["\047]/, "", runs_on)
    }
    job != "" { body = body "\n" $0 }
    END { if (job != "") flush() }

    function flush() {
      uses_docker = (body ~ /docker\/(login|setup-buildx|build-push)-action/) \
                 || (body ~ /(^|[^-a-z])docker (build|buildx|compose|image|pull|push|run|tag)/)
      isolated = (body ~ /isolate-docker-state/) || (body ~ /DOCKER_CONFIG[:=]/)
      github_hosted = (runs_on != "" && runs_on !~ /[[:space:]]/ && index(hosted, " " runs_on " ") > 0)
      if (uses_docker && !isolated && !github_hosted)
        printf "%s job \"%s\" can run on a self-hosted runner and uses Docker without a private DOCKER_CONFIG (add a `uses: ./.github/actions/isolate-docker-state` step after checkout)\n", job_file, job
    }
  ' "$WORKFLOW_DIR"/*.yml
)

# `docker buildx use` mutates the shared pointer instead of pinning per process.
if grep -rnE '^[^#]*docker buildx use' "$WORKFLOW_DIR"/*.yml >/dev/null 2>&1; then
  echo "DOCKER STATE VIOLATION: 'docker buildx use' writes the shared builder pointer; pin BUILDX_BUILDER in the job env instead" >&2
  grep -rnE '^[^#]*docker buildx use' "$WORKFLOW_DIR"/*.yml >&2
  rc=1
fi

# The CI builds images FROM local-only tags (continuo-base, dbt-base,
# s3-sidecar), which only the docker driver can resolve.
if ! grep -qE '^\s*BUILDX_BUILDER:\s*default\s*$' "$WORKFLOW_DIR/ci-sharded.yml"; then
  echo "DOCKER STATE VIOLATION: ${WORKFLOW_DIR}/ci-sharded.yml must pin BUILDX_BUILDER: default — its builds resolve local-only base tags from the daemon image store" >&2
  rc=1
fi

[ "$rc" -eq 0 ] && echo "Docker state isolation OK: ${WORKFLOW_DIR}"
exit "$rc"
