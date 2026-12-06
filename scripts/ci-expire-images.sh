#!/usr/bin/env bash
# Deletes the versions of a GitHub Container Registry package that were last
# updated more than <days> days ago, so the package ci-sharded's images job
# pushes to does not grow without end. With --untagged-only a version that
# still has a tag is kept, whatever its age: the registry cache keeps one tag
# per target, and only the versions a newer push untagged are deleted.
#
# The package belongs to <owner>, a user or an organization. The token gh uses
# (GH_TOKEN) needs admin access to the package, which a repository's
# GITHUB_TOKEN has on a package that repository's workflows published. A
# version that is already gone (HTTP 404: another run deleted it) is not a
# failure; any other failed delete fails the script, after every other version
# has been tried.
#
# Usage: scripts/ci-expire-images.sh <owner> <package> <days> [--untagged-only]
set -euo pipefail

usage="usage: ci-expire-images.sh <owner> <package> <days> [--untagged-only]"
owner="${1:?$usage}"; package="${2:?$usage}"; days="${3:?$usage}"
untagged_only=false
case "${4:-}" in
  "") ;;
  --untagged-only) untagged_only=true ;;
  *) echo "$usage" >&2; exit 2 ;;
esac
[[ "$days" =~ ^[0-9]+$ ]] || { echo "ci-expire-images: <days> must be a whole number, got ${days}" >&2; exit 2; }

owner_type="$(gh api "users/${owner}" --jq .type)" \
  || { echo "ci-expire-images: could not read whether ${owner} is a user or an organization" >&2; exit 1; }
if [ "$owner_type" = Organization ]; then
  base="orgs/${owner}"
else
  base="users/${owner}"
fi
versions="${base}/packages/container/${package}/versions"

# One line per version to delete: its id.
expired="$(gh api --paginate "${versions}?per_page=100" \
    --jq '.[] | {id, updated_at, tags: (.metadata.container.tags // [])}' \
  | jq -r --argjson days "$days" --argjson untagged_only "$untagged_only" '
      select((.updated_at | fromdateiso8601) < (now - $days * 86400))
      | select(($untagged_only | not) or (.tags | length) == 0)
      | .id')"

if [ -z "$expired" ]; then
  echo "${package}: no version is older than ${days} days."
  exit 0
fi

count=0; failed=()
while read -r id; do
  if out="$(gh api -X DELETE "${versions}/${id}" 2>&1)"; then
    count=$((count + 1))
  elif grep -q 'HTTP 404' <<<"$out"; then
    echo "${versions}/${id} is already gone."
  else
    failed+=("${versions}/${id}: ${out}")
  fi
done <<<"$expired"

echo "${package}: deleted ${count} versions older than ${days} days$( $untagged_only && echo ' with no tag')."
if [ "${#failed[@]}" -gt 0 ]; then
  echo "ci-expire-images: could not delete these versions:" >&2
  printf '  %s\n' "${failed[@]}" >&2
  exit 1
fi
