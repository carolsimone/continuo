#!/usr/bin/env bash
# Runs scripts/ci-pull-images.sh against a stub docker that hands compose and
# buildx to the real docker (so the image list is the one docker-bake.hcl
# defines) and logs every pull and tag: each image of the e2e group is pulled
# once from the registry under <target>-<tag> and tagged with its local name,
# a failed pull fails the script and names the image, and the script refuses
# to run without a registry and a tag.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/ci-pull-images.sh"; REPO="${HERE}/.."
tmp="$(mktemp -d "${TMPDIR:-/tmp}/ci-pull-images_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }
command -v jq >/dev/null || { echo "ci-pull-images_test: jq is required" >&2; exit 1; }

REAL_DOCKER="$(command -v docker)"
mkdir -p "$tmp/bin"
cat > "$tmp/bin/docker" <<STUB
#!/usr/bin/env bash
case "\$1" in
  compose|buildx) exec "$REAL_DOCKER" "\$@" ;;
  pull)
    ref="\${@: -1}"
    printf 'pull %s\n' "\$ref" >> "\$STUB_LOG"
    case " \${STUB_MISSING:-} " in *" \$ref "*) echo "manifest unknown" >&2; exit 1 ;; esac ;;
  tag) printf 'tag %s %s\n' "\$2" "\$3" >> "\$STUB_LOG" ;;
  image) printf 'image %s\n' "\$*" >> "\$STUB_LOG" ;;
  *) echo "unexpected docker \$*" >&2; exit 2 ;;
esac
STUB
chmod +x "$tmp/bin/docker"

# run <args...>: runs the script; exit code in $rc, docker calls in $tmp/log.
run(){
  : > "$tmp/log"
  (cd "$REPO" && PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STACK_DBT_TAG=dbt-7 bash "$S" "$@") >"$tmp/out" 2>&1
  rc=$?
}

project="$(cd "$REPO" && docker compose config --format json | jq -r .name)"
targets=$(cd "$REPO" && STACK_PROJECT="$project" docker buildx bake -f docker-compose.yml -f docker-bake.hcl --print e2e 2>/dev/null | jq -r '.group.e2e.targets | length')

run ghcr.io/acme/ci-images run-42
assert "the script passes" "[ $rc -eq 0 ]"
assert "every image of the e2e group is pulled once ($targets)" "[ \$(grep -c '^pull ' '$tmp/log') -eq $targets ] && [ \$(grep '^pull ' '$tmp/log' | sort -u | wc -l) -eq $targets ]"
assert "a compose service is pulled under <target>-<tag>" "grep -qx 'pull ghcr.io/acme/ci-images:catalog-run-42' '$tmp/log'"
assert "a compose service gets the name compose gives it" "grep -qx 'tag ghcr.io/acme/ci-images:catalog-run-42 ${project}-catalog' '$tmp/log'"
assert "a compose service with its own image name keeps it" "grep -qx 'tag ghcr.io/acme/ci-images:execution-controller-run-42 continuo-execution-controller:latest' '$tmp/log'"
assert "a dbt project image gets STACK_DBT_TAG" "grep -qx 'tag ghcr.io/acme/ci-images:dbt-service-1-run-42 service-1:dbt-7' '$tmp/log'"
assert "a fixture image gets its local name" "grep -qx 'tag ghcr.io/acme/ci-images:e2e-py-mismatch-run-42 continuo-e2e-py-probe:mismatch' '$tmp/log'"
assert "every pulled image is tagged" "[ \$(grep -c '^tag ' '$tmp/log') -eq $targets ]"
assert "the base images are not pulled" "! grep -q 'continuo-base\\|dbt-base' '$tmp/log'"

STUB_MISSING="ghcr.io/acme/ci-images:ui-run-42" run ghcr.io/acme/ci-images run-42
assert "a failed pull fails the script" "[ $rc -ne 0 ]"
assert "a failed pull names the image" "grep -q 'ghcr.io/acme/ci-images:ui-run-42' '$tmp/out'"

run ghcr.io/acme/ci-images
assert "the script refuses to run without a tag" "[ $rc -ne 0 ] && [ ! -s '$tmp/log' ]"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
