#!/usr/bin/env bash
# Runs stack_build_images (scripts/lib/stack-images.sh) against a stub docker
# that hands compose and `buildx bake --print` to the real docker and logs
# every build and image lookup: with no switch it builds and loads the stack
# group; with SKIP_IMAGE_BUILD=1 it builds nothing, passes when every image of
# the e2e group is in the image store, and fails naming each one that is not.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; REPO="${HERE}/../.."
tmp="$(mktemp -d "${TMPDIR:-/tmp}/stack-images_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }
command -v jq >/dev/null || { echo "stack-images_test: jq is required" >&2; exit 1; }

REAL_DOCKER="$(command -v docker)"
mkdir -p "$tmp/bin"
cat > "$tmp/bin/docker" <<STUB
#!/usr/bin/env bash
case "\$1" in
  compose) exec "$REAL_DOCKER" "\$@" ;;
  buildx)
    case " \$* " in *" --print "*) exec "$REAL_DOCKER" "\$@" ;; esac
    printf 'build %s\n' "\$*" >> "\$STUB_LOG" ;;
  image)
    ref="\${@: -1}"
    printf 'inspect %s\n' "\$ref" >> "\$STUB_LOG"
    case " \${STUB_MISSING:-} " in *" \$ref "*) exit 1 ;; esac ;;
  *) echo "unexpected docker \$*" >&2; exit 2 ;;
esac
STUB
chmod +x "$tmp/bin/docker"

# run [VAR=value...]: runs stack_build_images on this repository with the
# given environment; exit code in $rc, docker calls in $tmp/log.
run(){
  : > "$tmp/log"
  env "$@" PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STACK_DBT_TAG=dbt-7 \
    bash -c "source '${HERE}/stack-images.sh' && stack_build_images '$REPO'" >"$tmp/out" 2>&1
  rc=$?
}

run SKIP_IMAGE_BUILD=
assert "with no switch it passes" "[ $rc -eq 0 ]"
assert "with no switch it builds and loads the stack group" "grep -q '^build buildx bake -f docker-compose.yml -f docker-bake.hcl --load stack$' '$tmp/log'"
assert "with no switch it looks up no image" "! grep -q '^inspect' '$tmp/log'"

run SKIP_IMAGE_BUILD=1
assert "with SKIP_IMAGE_BUILD=1 and every image there it passes" "[ $rc -eq 0 ]"
assert "with SKIP_IMAGE_BUILD=1 it builds nothing" "! grep -q '^build' '$tmp/log'"
assert "with SKIP_IMAGE_BUILD=1 it looks up the e2e images under their local names" "grep -qx 'inspect continuo-execution-controller:latest' '$tmp/log' && grep -qx 'inspect service-1:dbt-7' '$tmp/log'"

run SKIP_IMAGE_BUILD=1 "STUB_MISSING=continuo-worker:latest service-2:dbt-7"
assert "with SKIP_IMAGE_BUILD=1 and an image missing it fails" "[ $rc -ne 0 ]"
assert "the failure names every missing image" "grep -q 'continuo-worker:latest' '$tmp/out' && grep -q 'service-2:dbt-7' '$tmp/out'"
assert "a missing image is not built" "! grep -q '^build' '$tmp/log'"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
