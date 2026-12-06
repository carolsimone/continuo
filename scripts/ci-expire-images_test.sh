#!/usr/bin/env bash
# Runs scripts/ci-expire-images.sh against a stub gh that serves a package's
# versions from a fixture and logs each delete: versions older than the cutoff
# are deleted and newer ones kept; with --untagged-only a tagged version is
# kept whatever its age; an organization's package is reached under orgs/; a
# version another run already deleted (404) is not a failure, any other failed
# delete fails the script after the rest are tried; an owner gh cannot read
# fails it; and the script refuses to run without its arguments.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/ci-expire-images.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ci-expire-images_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }
command -v jq >/dev/null || { echo "ci-expire-images_test: jq is required" >&2; exit 1; }

mkdir -p "$tmp/bin"
cat > "$tmp/bin/gh" <<'STUB'
#!/usr/bin/env bash
args="$*"
case "$args" in
  "api users/"*" --jq .type")
    [ -z "${STUB_NO_OWNER:-}" ] || { echo "gh: Not Found (HTTP 404)" >&2; exit 1; }
    echo "${STUB_OWNER_TYPE:-User}" ;;
  "api --paginate "*"/versions?per_page=100 --jq "*)
    printf 'list %s\n' "$3" >> "$STUB_LOG"; cat "$STUB_VERSIONS" ;;
  "api -X DELETE "*)
    id="${4##*/}"; printf 'delete %s\n' "$4" >> "$STUB_LOG"
    case " ${STUB_GONE:-} " in *" $id "*) echo "gh: Package version not found (HTTP 404)" >&2; exit 1 ;; esac
    case " ${STUB_FAIL:-} " in *" $id "*) echo "gh: Server Error (HTTP 500)" >&2; exit 1 ;; esac ;;
  *) echo "unexpected gh $args" >&2; exit 2 ;;
esac
STUB
chmod +x "$tmp/bin/gh"

ago(){ jq -nr --argjson s "$1" 'now - $s | floor | todate'; }
day=86400
# Versions: 1 and 2 are ten days old (1 tagged), 3 is two days old, 4 an hour
# old and tagged.
{
  printf '{"id":1,"updated_at":"%s","tags":["catalog-100"]}\n' "$(ago $((10*day)))"
  printf '{"id":2,"updated_at":"%s","tags":[]}\n' "$(ago $((10*day)))"
  printf '{"id":3,"updated_at":"%s","tags":[]}\n' "$(ago $((2*day)))"
  printf '{"id":4,"updated_at":"%s","tags":["catalog-200"]}\n' "$(ago 3600)"
} > "$tmp/versions"

# run [VAR=value...] -- <args...>: runs the script; exit code in $rc, gh calls
# in $tmp/log.
run(){
  local envs=(); while [ "$1" != -- ]; do envs+=("$1"); shift; done; shift
  : > "$tmp/log"
  env ${envs[@]+"${envs[@]}"} PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STUB_VERSIONS="$tmp/versions" \
    bash "$S" "$@" >"$tmp/out" 2>&1
  rc=$?
}
deleted(){ grep '^delete ' "$tmp/log" | sed 's|.*/||' | sort -n | tr '\n' ' '; }

run -- acme ci-images 3
assert "the script passes" "[ $rc -eq 0 ]"
assert "it lists the user's package" "grep -qx 'list users/acme/packages/container/ci-images/versions?per_page=100' '$tmp/log'"
assert "versions older than three days are deleted, newer ones kept" "[ \"\$(deleted)\" = '1 2 ' ]"
assert "a delete names the user's package version" "grep -qx 'delete users/acme/packages/container/ci-images/versions/1' '$tmp/log'"

run -- acme ci-cache 3 --untagged-only
assert "with --untagged-only only old untagged versions are deleted" "[ $rc -eq 0 ] && [ \"\$(deleted)\" = '2 ' ]"

run -- acme ci-images 1
assert "a one-day cutoff deletes the two-day-old version too" "[ \"\$(deleted)\" = '1 2 3 ' ]"

run STUB_OWNER_TYPE=Organization -- acme ci-images 3
assert "an organization's package is reached under orgs/" "grep -qx 'list orgs/acme/packages/container/ci-images/versions?per_page=100' '$tmp/log' && grep -q '^delete orgs/acme/' '$tmp/log'"

run STUB_GONE=1 -- acme ci-images 3
assert "a version already deleted is not a failure" "[ $rc -eq 0 ] && [ \"\$(deleted)\" = '1 2 ' ]"

run STUB_FAIL=1 -- acme ci-images 3
assert "a failed delete fails the script" "[ $rc -ne 0 ]"
assert "a failed delete still tries the rest" "[ \"\$(deleted)\" = '1 2 ' ]"
assert "a failed delete names the version" "grep -q 'versions/1' '$tmp/out'"

run STUB_NO_OWNER=1 -- acme ci-images 3
assert "an owner gh cannot read fails the script before it lists anything" "[ $rc -ne 0 ] && grep -q 'user or an organization' '$tmp/out' && [ ! -s '$tmp/log' ]"

run -- acme ci-images
assert "the script refuses to run without a number of days" "[ $rc -ne 0 ] && [ ! -s '$tmp/log' ]"

run -- acme ci-images three
assert "the script refuses a number of days that is not a number" "[ $rc -ne 0 ] && [ ! -s '$tmp/log' ]"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
