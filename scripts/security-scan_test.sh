#!/usr/bin/env bash
# Runs `scripts/security-scan.sh vuln` over a one-module fixture with stub go, govulncheck
# and uv: a SARIF report whose rebase failed is deleted, so the merge and the upload never
# see module-relative paths, while the scan's own verdict stays the text scan's; a report
# that was rebased is kept; and a missing uv fails the scan before it starts.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
fail=0
pass(){ echo "ok - $1"; }
miss(){ echo "NOT OK - $1"; fail=1; }

tmp="$(mktemp -d "${TMPDIR:-/tmp}/security-scan_test.XXXXXX")"
trap 'rm -rf "${tmp}"' EXIT
# The script canonicalises its own folder, so the fixture's path must be canonical too.
tmp="$(cd "${tmp}" && pwd)"
# The govulncheck version the script pins, which the stub must report or the script installs it.
govulncheck_version="$(sed -n 's/^GOVULNCHECK_VERSION="\(.*\)"$/\1/p' "${HERE}/security-scan.sh")"

repo="${tmp}/repo"
stubs="${tmp}/stubs"
mkdir -p "${repo}/scripts" "${repo}/mod" "${stubs}"
cp "${HERE}/security-scan.sh" "${repo}/scripts/security-scan.sh"
printf 'mod\n' > "${repo}/scripts/lint-ci-modules.txt"

cat > "${stubs}/go" <<'STUB'
#!/usr/bin/env bash
[ "$1 $2" = "env GOPATH" ] && echo "${STUB_GOPATH}" && exit 0
echo "stub go: unexpected call: $*" >&2; exit 1
STUB
cat > "${stubs}/govulncheck" <<'STUB'
#!/usr/bin/env bash
if [ "$1" = "-version" ]; then echo "Scanner: govulncheck@${STUB_GOVULNCHECK_VERSION}"; exit 0; fi
if [ "$1 $2" = "-format sarif" ]; then echo '{"runs":[]}'; fi
exit 0
STUB
cat > "${stubs}/uv" <<'STUB'
#!/usr/bin/env bash
echo "uv $*" >> "${STUB_UV_LOG}"
exit "${STUB_UV_RC:-0}"
STUB
chmod +x "${stubs}/go" "${stubs}/govulncheck" "${stubs}/uv"

scan(){ # scan <uv exit status>: runs the vuln scan with SARIF output and the stubs on the PATH
  rm -rf "${repo}/sarif"; : > "${tmp}/uv.log"
  ( cd "${repo}" && PATH="${stubs}:${PATH}" STUB_GOPATH="${tmp}/gopath" STUB_GOVULNCHECK_VERSION="${govulncheck_version}" \
      STUB_UV_LOG="${tmp}/uv.log" STUB_UV_RC="$1" SARIF_DIR=sarif bash scripts/security-scan.sh vuln ) > "${tmp}/out" 2> "${tmp}/err"
}

scan 0; rc=$?
if [ "$rc" -eq 0 ] && [ -s "${repo}/sarif/govulncheck-mod.sarif" ]; then pass "keeps a report that was rebased"; else miss "keeps a report that was rebased (exit $rc)"; fi
if grep -q "sarif-rebase.py ./mod ${repo}/sarif/govulncheck-mod.sarif" "${tmp}/uv.log" \
  && grep -q -- "--project ${repo}/scripts " "${tmp}/uv.log"; then pass "rebases the report with the scripts project"; else miss "rebases the report with the scripts project ($(cat "${tmp}/uv.log"))"; fi

scan 1; rc=$?
if [ ! -e "${repo}/sarif/govulncheck-mod.sarif" ]; then pass "deletes a report whose rebase failed"; else miss "deletes a report whose rebase failed"; fi
if [ "$rc" -eq 0 ]; then pass "a failed rebase does not change the scan's verdict"; else miss "a failed rebase does not change the scan's verdict (exit $rc)"; fi
if grep -q 'rebase the SARIF report of ./mod' "${tmp}/err"; then pass "names the module whose report was dropped"; else miss "names the module whose report was dropped ($(cat "${tmp}/err"))"; fi

# A PATH of the stubs and the tools the script calls, with no uv.
bare="${tmp}/bare"; mkdir -p "$bare"
for t in go govulncheck; do ln -s "${stubs}/${t}" "${bare}/${t}"; done
for t in bash dirname sed grep mkdir cat env; do ln -s "$(command -v "$t")" "${bare}/${t}"; done
rm -rf "${repo}/sarif"
( cd "${repo}" && PATH="${bare}" STUB_GOPATH="${tmp}/gopath" SARIF_DIR=sarif "${bare}/bash" scripts/security-scan.sh vuln ) > "${tmp}/out" 2> "${tmp}/err"; rc=$?
if [ "$rc" -ne 0 ] && grep -q 'uv is required' "${tmp}/err" && ! grep -q '==> govulncheck' "${tmp}/out"; then pass "fails before the scan when uv is missing"; else miss "fails before the scan when uv is missing (exit $rc, $(cat "${tmp}/err"))"; fi

exit "$fail"
