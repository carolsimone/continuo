#!/usr/bin/env bash
# Runs scripts/worker-pki.sh in throwaway folders and checks that any user can
# read what it writes: execution-controller's container reads the folder as the
# user of its image, not as the user who ran the script.
#   * generate writes the five files and the token of each tenant named;
#   * a second generate keeps them and makes older, private ones readable;
#   * apply with a kept Secret writes the Secret's files, and generates the
#     token of a tenant the Secret does not hold.
# kubectl is a stub, so no cluster is needed.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/worker-pki.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/worker-pki_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

# The stub cluster keeps the Secret execution-controller-worker-pki, whose every
# value is the text "kept <key>", but holds no token of the tenant fresh.
mkdir -p "$tmp/bin"
cat > "$tmp/bin/kubectl" <<'STUB'
#!/usr/bin/env bash
args="$*"
case "$args" in
  *jsonpath=*token*fresh*) ;;
  *jsonpath=*)
    key="${args##*\{.data.}"; key="${key%%\}*}"
    printf 'kept %s' "${key//\\/}" | base64 ;;
esac
STUB
chmod +x "$tmp/bin/kubectl"

# private DIR: the files of DIR another user cannot read, and DIR itself when
# another user cannot list it. ls prints the same mode text on Linux and macOS.
private(){
  ls -ld "$1" "$1"/* | awk '
    /^d/ { if (substr($1, 8, 1) != "r" || substr($1, 10, 1) != "x") print $NF; next }
    substr($1, 8, 1) != "r" { print $NF }'
}
# files DIR: the names in DIR, sorted, on one line.
files(){ ls "$1" | sort | paste -sd ' ' -; }
all="ca.crt ca.key tls.crt tls.key token token.second"

# A caller whose umask keeps its files private gets a readable folder too.
(umask 077; bash "$S" generate "$tmp/pki" second) >"$tmp/out" 2>&1; rc=$?
assert "generate passes" "[ $rc -eq 0 ]"
assert "generate writes the five files and the tenant's token" "[ \"\$(files '$tmp/pki')\" = '$all' ]"
assert "any user can read what generate wrote" "[ -z \"\$(private '$tmp/pki' | tee '$tmp/out')\" ]"

before="$(cat "$tmp/pki"/* | cksum)"
chmod 700 "$tmp/pki"; chmod 600 "$tmp/pki"/*
bash "$S" generate "$tmp/pki" second >"$tmp/out" 2>&1; rc=$?
assert "a second generate keeps every file" "[ $rc -eq 0 ] && [ \"\$(cat '$tmp/pki'/* | cksum)\" = '$before' ]"
assert "a second generate makes private files readable" "[ -z \"\$(private '$tmp/pki' | tee '$tmp/out')\" ]"

(umask 077; PATH="$tmp/bin:$PATH" bash "$S" apply "$tmp/kept" default second fresh) >"$tmp/out" 2>&1; rc=$?
assert "apply passes with a kept Secret" "[ $rc -eq 0 ]"
assert "apply writes the Secret's files" "[ \"\$(cat '$tmp/kept/ca.key')\" = 'kept ca.key' ] && [ \"\$(cat '$tmp/kept/token.second')\" = 'kept token.second' ]"
assert "apply generates the token the Secret lacks" "grep -qE '^[0-9a-f]{64}\$' '$tmp/kept/token.fresh'"
assert "any user can read what apply wrote" "[ -z \"\$(private '$tmp/kept' | tee '$tmp/out')\" ]"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
