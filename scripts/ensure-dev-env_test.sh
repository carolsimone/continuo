#!/usr/bin/env bash
# Tests scripts/ensure-dev-env.sh on copies of the script in a scratch
# repository, so the worktree's own .env is never touched.
set -uo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ensure-dev-env-test.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/scripts"
cp "$here/ensure-dev-env.sh" "$tmp/scripts/"
fail=0
assert() { if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; fi; }
run() { (cd "$tmp" && bash scripts/ensure-dev-env.sh >/dev/null 2>&1); }

# A missing .env gets every generated variable.
run
assert "a fresh .env holds a GitHub App key" "grep -q '^GITHUB_APP_PRIVATE_KEY=-----BEGIN' '$tmp/.env'"
assert "a fresh .env holds an install key of 32 bytes" \
  "[ \"\$(sed -n 's/^OBJECT_ENCRYPTION_KEY=//p' '$tmp/.env' | base64 -d 2>/dev/null | wc -c | tr -d ' ')\" = 32 ]"
first="$(cat "$tmp/.env")"

# Running again changes nothing: an existing variable is never replaced.
run
assert "a second run leaves the .env as it was" "[ \"\$(cat '$tmp/.env')\" = \"\$first\" ]"

# A .env from before the install key gets it appended, its other lines kept.
printf 'MY_SETTING=kept\nGITHUB_APP_PRIVATE_KEY=old\n' > "$tmp/.env"
run
assert "an older .env keeps its lines" "grep -qx 'MY_SETTING=kept' '$tmp/.env' && grep -qx 'GITHUB_APP_PRIVATE_KEY=old' '$tmp/.env'"
assert "an older .env gets the install key" "grep -q '^OBJECT_ENCRYPTION_KEY=' '$tmp/.env'"
assert "an older .env gets no second GitHub App key" "[ \$(grep -c '^GITHUB_APP_PRIVATE_KEY=' '$tmp/.env') -eq 1 ]"

# Two installs never share a generated key.
rm -f "$tmp/.env"; run; one="$(sed -n 's/^OBJECT_ENCRYPTION_KEY=//p' "$tmp/.env")"
rm -f "$tmp/.env"; run; two="$(sed -n 's/^OBJECT_ENCRYPTION_KEY=//p' "$tmp/.env")"
assert "each generated install key is new" "[ -n '$one' ] && [ '$one' != '$two' ]"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
