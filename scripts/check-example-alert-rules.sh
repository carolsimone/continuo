#!/usr/bin/env bash
# Checks the example alert rules of deploy/OBSERVABILITY.md with promtool:
# the rules parse, and the unit tests in scripts/example-alert-rules/ hold
# (for one, WorkerOffline fires after a worker has had no connection for 2
# minutes, and not before).
#
# The rules are the first ```yaml block under "## Example alert rules". The
# script copies them, with the tests, and runs promtool from the pinned
# Prometheus image, so it needs only Docker.
set -euo pipefail

cd "$(dirname "$0")/.."

PROMETHEUS_IMAGE="prom/prometheus:v3.5.0@sha256:63805ebb8d2b3920190daf1cb14a60871b16fd38bed42b857a3182bc621f4996"
guide=deploy/OBSERVABILITY.md

work=$(mktemp -d "${TMPDIR:-/tmp}/example-alert-rules.XXXXXX")
trap 'rm -rf "$work"' EXIT

awk '
  /^## Example alert rules/ { in_section = 1; next }
  in_section && /^## / { exit }
  in_section && !in_block && /^```yaml/ { in_block = 1; next }
  in_block && /^```/ { exit }
  in_block { print }
' "$guide" >"$work/rules.yaml"

if [ ! -s "$work/rules.yaml" ]; then
  echo "FAIL: $guide has no \`\`\`yaml block under \"## Example alert rules\"" >&2
  exit 1
fi
cp scripts/example-alert-rules/*_test.yaml "$work/"
# The files reach the container through its standard input, so the check
# needs no folder Docker can mount (on macOS with colima, a scratch folder is
# not one).
tar -C "$work" -cf - . |
  docker run -i --rm --network none --entrypoint sh "$PROMETHEUS_IMAGE" -c '
    set -e
    mkdir /tmp/rules && cd /tmp/rules && tar -xf -
    promtool check rules rules.yaml
    promtool test rules ./*_test.yaml
  '
echo "Example alert rules OK."
