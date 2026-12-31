#!/usr/bin/env bash
# Runs stack_build_images (scripts/lib/stack-images.sh) against a stub docker
# that hands compose and `buildx bake --print` to the real docker, so the image
# list is the one docker-bake.hcl defines, and logs every build, pull, tag and
# image lookup:
#   - with no switch it builds and loads every target of the stack group,
#     BUILD_BATCH (default 2) targets per bake run, the base images first, and
#     builds with compose any service a compose profile adds;
#   - with SKIP_IMAGE_BUILD=1 it builds nothing, passes when every image of
#     the e2e group is in the image store, and fails naming each one that is
#     not;
#   - with STACK_PULL_REGISTRY and STACK_PULL_TAG it builds nothing, pulls each
#     image of the e2e group from <registry>:<target>-<tag>, once when the
#     pull succeeds, and tags it with its local name, and fails naming each
#     image it could not pull with its tries and docker's last error;
#   - a pull that fails with an error a later try can get past (a 503 from
#     ghcr, or a part of an image whose name it knows that it does not find yet)
#     is tried again after 5, 15, 30 and 60 s, and passes when a later try pulls; after five
#     tries it fails without blaming an expired image;
#   - a pull of an image the registry does not hold (manifest unknown, or
#     containerd's not found, a tag that holds a number like a 5xx or the word
#     timeout included), that it denies (with the word timeout in its tag or
#     repository too), or whose credential helper is not installed fails on its
#     first try, and only the first says the image may have expired;
#   - when xargs cannot run the pulls it fails, tagging nothing;
#   - in skip and pull mode, a service a compose profile adds that
#     docker-bake.hcl does not build fails it before it pulls;
#   - stack_group_images does the same three things for the images of the one
#     group it is given (container-tests here), and stack_build_images touches
#     none of them;
#   - stack_group_images fails on a group with no target, naming the group.
# The stub stands in for the registry, which cannot be made to answer a
# transient error in a test. It fails the pull of an image named in
# STUB_MISSING with manifest unknown, one in STUB_FAIL with STUB_ERROR every
# time, and one in STUB_FLAKY with a 503 the first time only. A stub sleep
# logs each wait and returns at once.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; REPO="$(cd "${HERE}/../.." && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/stack-images_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }
command -v jq >/dev/null || { echo "stack-images_test: jq is required" >&2; exit 1; }

REAL_DOCKER="$(command -v docker)"; REAL_XARGS="$(command -v xargs)"
mkdir -p "$tmp/bin"
cat > "$tmp/bin/docker" <<STUB
#!/usr/bin/env bash
case "\$1" in
  compose)
    case " \$* " in *" build "*) printf '%s\n' "\$*" >> "\$STUB_LOG"; exit 0 ;; esac
    exec "$REAL_DOCKER" "\$@" ;;
  buildx)
    case " \$* " in *" --print "*) exec "$REAL_DOCKER" "\$@" ;; esac
    printf 'build %s\n' "\$*" >> "\$STUB_LOG" ;;
  pull)
    ref="\${@: -1}"
    printf 'pull %s\n' "\$ref" >> "\$STUB_LOG"
    case " \${STUB_MISSING:-} " in *" \$ref "*) echo "manifest unknown" >&2; exit 1 ;; esac
    case " \${STUB_FAIL:-} " in *" \$ref "*) echo "\$STUB_ERROR" >&2; exit 1 ;; esac
    case " \${STUB_FLAKY:-} " in *" \$ref "*)
      [ "\$(grep -cx "pull \$ref" "\$STUB_LOG")" -gt 1 ] || { echo "\$UNAVAILABLE" >&2; exit 1; } ;;
    esac ;;
  tag) printf 'tag %s %s\n' "\$2" "\$3" >> "\$STUB_LOG" ;;
  image)
    ref="\${@: -1}"
    printf 'inspect %s\n' "\$ref" >> "\$STUB_LOG"
    case " \${STUB_MISSING:-} " in *" \$ref "*) exit 1 ;; esac ;;
  *) echo "unexpected docker \$*" >&2; exit 2 ;;
esac
STUB
chmod +x "$tmp/bin/docker"
cat > "$tmp/bin/sleep" <<'STUB'
#!/usr/bin/env bash
printf 'sleep %s\n' "$*" >> "$STUB_LOG"
STUB
chmod +x "$tmp/bin/sleep"
# The stub xargs runs the real one, or with STUB_XARGS_CLEAR_ENV set runs it
# with an empty environment, so the commands it starts find none of the shell
# functions the caller exported. The real xargs always passes the caller's
# environment on, so a test has no other way to make a pull fail to run.
cat > "$tmp/bin/xargs" <<STUB
#!/usr/bin/env bash
[ -z "\${STUB_XARGS_CLEAR_ENV:-}" ] || exec env -i PATH="\$PATH" "$REAL_XARGS" "\$@"
exec "$REAL_XARGS" "\$@"
STUB
chmod +x "$tmp/bin/xargs"
# UNAVAILABLE is the error docker prints when ghcr answers a blob fetch with a
# 503, which a later try gets past.
export UNAVAILABLE='failed to copy: httpReadSeeker: failed open: unexpected status code https://ghcr.io/v2/acme/ci-images/blobs/sha256:8e8799961d118a68fe54af90875a36340d00cf3bc2e4711df4bf13e34e94d8c6: 503 Service Unavailable - Server message: unavailable'

# run [VAR=value...]: runs stack_build_images, or the function STACK_FUNCTION
# names on the group STACK_GROUP, on the repository REPO (this one, unless the
# caller sets it) with the given environment; exit code in $rc, docker calls in
# $tmp/log.
run(){
  : > "$tmp/log"
  env COMPOSE_PROFILES= SKIP_IMAGE_BUILD= STACK_PULL_REGISTRY= STACK_PULL_TAG= BUILD_BATCH= \
    "$@" PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" STACK_DBT_TAG=dbt-7 \
    bash -c "source '${HERE}/stack-images.sh' && ${STACK_FUNCTION:-stack_build_images} '$REPO' ${STACK_GROUP:-}" >"$tmp/out" 2>&1
  rc=$?
}

project="$(cd "$REPO" && docker compose config --format json | jq -r .name)"
targets=$(cd "$REPO" && STACK_PROJECT="$project" docker buildx bake -f docker-compose.yml -f docker-bake.hcl --print e2e 2>/dev/null | jq -r '.group.e2e.targets | length')

stack_targets=$(cd "$REPO" && STACK_PROJECT="$project" docker buildx bake -f docker-compose.yml -f docker-bake.hcl --print stack 2>/dev/null | jq -r '.target | length')
# bakes: one line per bake run, the targets it built.
bakes(){ grep '^build buildx bake' "$tmp/log" | sed 's/.* --load //'; }

run SKIP_IMAGE_BUILD= STACK_PULL_REGISTRY= STACK_PULL_TAG= BUILD_BATCH=
assert "with no switch it passes" "[ $rc -eq 0 ]"
assert "with no switch it builds every target of the stack group once ($stack_targets)" "[ \$(bakes | tr ' ' '\\n' | grep -c .) -eq $stack_targets ] && [ \$(bakes | tr ' ' '\\n' | sort -u | grep -c .) -eq $stack_targets ]"
assert "with no switch it builds two targets at a time" "[ \$(bakes | awk '{ if (NF > 2) bad=1 } END { print bad+0 }') -eq 0 ] && [ \$(bakes | wc -l) -eq $(( (stack_targets + 1) / 2 )) ]"
assert "the base images are built in the first batch" "[ \"\$(bakes | head -1)\" = 'continuo-base dbt-base' ]"
assert "with no switch it pulls and looks up no image" "! grep -q '^pull\\|^inspect' '$tmp/log'"
assert "with no profile it builds nothing with compose" "! grep -q '^compose' '$tmp/log'"

run BUILD_BATCH=5
assert "BUILD_BATCH sets how many targets a bake run builds" "[ $rc -eq 0 ] && [ \$(bakes | wc -l) -eq $(( (stack_targets + 4) / 5 )) ]"

run BUILD_BATCH=0
assert "a BUILD_BATCH that is not a positive number fails before it builds, naming it" "[ $rc -ne 0 ] && ! grep -q '^build' '$tmp/log' && grep -q 'BUILD_BATCH must be a positive whole number, got 0' '$tmp/out'"

run COMPOSE_PROFILES=trino-seed-load
assert "with a compose profile on, it builds the profile's services with compose too" "[ $rc -eq 0 ] && grep -q '^compose build empty-table-identity-trino seed-load-tests$' '$tmp/log'"
assert "the compose build runs after every bake run" "[ \"\$(tail -1 '$tmp/log')\" = 'compose build empty-table-identity-trino seed-load-tests' ]"

run COMPOSE_PROFILES=trino-seed-load SKIP_IMAGE_BUILD=1
assert "in skip mode a profile service the bake file does not build fails" "[ $rc -ne 0 ] && grep -q 'seed-load-tests' '$tmp/out' && grep -q 'COMPOSE_PROFILES' '$tmp/out'"

run COMPOSE_PROFILES=trino-seed-load STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42
assert "in pull mode a profile service the bake file does not build fails before it pulls" "[ $rc -ne 0 ] && ! grep -q '^pull' '$tmp/log' && grep -q 'COMPOSE_PROFILES.*: empty-table-identity-trino seed-load-tests\\.' '$tmp/out'"

run SKIP_IMAGE_BUILD=1
assert "with SKIP_IMAGE_BUILD=1 and every image there it passes" "[ $rc -eq 0 ]"
assert "with SKIP_IMAGE_BUILD=1 it builds and pulls nothing" "! grep -q '^build\\|^pull' '$tmp/log'"
assert "with SKIP_IMAGE_BUILD=1 it looks up the e2e images under their local names" "grep -qx 'inspect continuo-execution-controller:latest' '$tmp/log' && grep -qx 'inspect service-1:dbt-7' '$tmp/log'"

run SKIP_IMAGE_BUILD=1 "STUB_MISSING=continuo-worker:latest service-2:dbt-7"
assert "with SKIP_IMAGE_BUILD=1 and an image missing it fails" "[ $rc -ne 0 ]"
assert "the failure names every missing image" "grep -q 'continuo-worker:latest' '$tmp/out' && grep -q 'service-2:dbt-7' '$tmp/out'"
assert "a missing image is not built" "! grep -q '^build' '$tmp/log'"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42
assert "in pull mode it passes" "[ $rc -eq 0 ]"
assert "in pull mode it builds nothing" "! grep -q '^build' '$tmp/log'"
assert "in pull mode every image of the e2e group is pulled once ($targets)" "[ \$(grep -c '^pull ' '$tmp/log') -eq $targets ] && [ \$(grep '^pull ' '$tmp/log' | sort -u | wc -l) -eq $targets ]"
assert "a compose service is pulled under <target>-<tag>" "grep -qx 'pull ghcr.io/acme/ci-images:catalog-run-42' '$tmp/log'"
assert "a compose service gets the name compose gives it" "grep -qx 'tag ghcr.io/acme/ci-images:catalog-run-42 ${project}-catalog' '$tmp/log'"
assert "a compose service with its own image name keeps it" "grep -qx 'tag ghcr.io/acme/ci-images:execution-controller-run-42 continuo-execution-controller:latest' '$tmp/log'"
assert "a dbt project image gets STACK_DBT_TAG" "grep -qx 'tag ghcr.io/acme/ci-images:dbt-service-1-run-42 service-1:dbt-7' '$tmp/log'"
assert "a fixture image gets its local name" "grep -qx 'tag ghcr.io/acme/ci-images:e2e-py-mismatch-run-42 continuo-e2e-py-probe:mismatch' '$tmp/log'"
assert "every pulled image is tagged" "[ \$(grep -c '^tag ' '$tmp/log') -eq $targets ]"
assert "the base images are not pulled" "! grep -q 'continuo-base\\|dbt-base' '$tmp/log'"

ui=ghcr.io/acme/ci-images:ui-run-42
# ui_pulls: how many times the stub was asked to pull $ui.
ui_pulls(){ grep -cx "pull $ui" "$tmp/log"; }

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42 "STUB_MISSING=$ui"
assert "in pull mode a failed pull fails" "[ $rc -ne 0 ]"
assert "a failed pull names the image" "grep -q '$ui' '$tmp/out'"
assert "a failed pull tags nothing" "! grep -q '^tag' '$tmp/log'"
assert "an image the registry does not hold is pulled once, with no wait" "[ \$(ui_pulls) -eq 1 ] && ! grep -q '^sleep' '$tmp/log'"
assert "the message names the image, its one try and docker's error" "grep -q '$ui (1 try): manifest unknown' '$tmp/out'"
assert "the message says an expired image needs its run re-run" "grep -q 'expire' '$tmp/out' && grep -q 're-run' '$tmp/out'"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42 "STUB_FLAKY=$ui"
assert "a pull that fails once with a 503 and then pulls passes" "[ $rc -eq 0 ]"
assert "the image that failed once is pulled twice, every other once" "[ \$(ui_pulls) -eq 2 ] && [ \$(grep '^pull ' '$tmp/log' | grep -vcx 'pull $ui') -eq $((targets - 1)) ]"
assert "the second try waits 5 s" "[ \"\$(grep '^sleep' '$tmp/log')\" = 'sleep 5' ]"
assert "every image is tagged after the second try" "[ \$(grep -c '^tag ' '$tmp/log') -eq $targets ]"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42 "STUB_FAIL=$ui" "STUB_ERROR=$UNAVAILABLE"
assert "a pull that always fails with a 503 fails" "[ $rc -ne 0 ]"
assert "it is tried five times, waiting 5, 15, 30 and 60 s" "[ \$(ui_pulls) -eq 5 ] && [ \"\$(grep '^sleep' '$tmp/log' | paste -sd ' ' -)\" = 'sleep 5 sleep 15 sleep 30 sleep 60' ]"
assert "the message names the image, its five tries and docker's last error" "grep -qF \"$ui (5 tries): \$UNAVAILABLE\" '$tmp/out'"
assert "the message does not blame an expired image" "! grep -q 'expire' '$tmp/out'"
assert "a pull that fails five times tags nothing" "! grep -q '^tag' '$tmp/log'"

# The connection to the registry closed in the middle of a blob's request, as
# ghcr did in a CI run: docker's error ends in EOF, which a later try gets past.
run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42 "STUB_FAIL=$ui" \
  'STUB_ERROR=failed to copy: httpReadSeeker: failed open: failed to do request: Get "https://ghcr.io/v2/acme/ci-images/blobs/sha256:5e5ddba2af43741065824e47707b9fb2d5c9ffe57c70fbf2a17575df131135f3": EOF'
assert "a pull whose connection closed (EOF) is tried five times" "[ $rc -ne 0 ] && [ \$(ui_pulls) -eq 5 ]"

# For a short time after a push, ghcr can know an image's name and not find a
# part the image names: its manifest or its configuration.
for part in \
  'content at https://ghcr.io/v2/acme/ci-images/manifests/sha256:35ebafafae26f294193f14afa0b2d09b0620d09e56b4fb36d192091ae94ad7e1 not found' \
  'could not fetch content descriptor sha256:283c56fe64a10ec5ed51b9498e27661f59c1efa2e155b5607a05657c8f9f44f1 (application/vnd.oci.image.config.v1+json) from remote'; do
  run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42 "STUB_FAIL=$ui" \
    "STUB_ERROR=failed to copy: httpReadSeeker: failed open: ${part}: not found"
  assert "a pull that does not find a part of the image yet is tried five times (${part%% *})" "[ $rc -ne 0 ] && [ \$(ui_pulls) -eq 5 ]"
  assert "its message does not blame an expired image (${part%% *})" "! grep -q 'expire' '$tmp/out'"
done

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42 "STUB_FAIL=$ui" \
  "STUB_ERROR=Error response from daemon: failed to resolve reference \"$ui\": $ui: not found"
assert "an image the registry answers not found for fails on its first try" "[ $rc -ne 0 ] && [ \$(ui_pulls) -eq 1 ] && ! grep -q '^sleep' '$tmp/log'"
assert "the message says an image not found may have expired" "grep -q '$ui (1 try): ' '$tmp/out' && grep -q 'expire' '$tmp/out'"

ui512=ghcr.io/acme/ci-images:ui-run-512
run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-512 "STUB_FAIL=$ui512" \
  "STUB_ERROR=Error response from daemon: manifest for $ui512 not found: manifest unknown: manifest unknown"
assert "a missing image whose tag holds a number like a 5xx fails on its first try" "[ $rc -ne 0 ] && [ \$(grep -cx 'pull $ui512' '$tmp/log') -eq 1 ] && ! grep -q '^sleep' '$tmp/log'"
assert "the message says that image may have expired" "grep -q '$ui512 (1 try): ' '$tmp/out' && grep -q 'expire' '$tmp/out'"

uitimeout=ghcr.io/acme/ci-images:ui-timeout-fix
run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=timeout-fix "STUB_FAIL=$uitimeout" \
  "STUB_ERROR=Error response from daemon: manifest for $uitimeout not found: manifest unknown: manifest unknown"
assert "a missing image whose tag holds the word timeout fails on its first try" "[ $rc -ne 0 ] && [ \$(grep -cx 'pull $uitimeout' '$tmp/log') -eq 1 ] && ! grep -q '^sleep' '$tmp/log'"
assert "the message says that image may have expired too" "grep -q '$uitimeout (1 try): ' '$tmp/out' && grep -q 'expire' '$tmp/out'"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=timeout-fix "STUB_FAIL=$uitimeout" \
  'STUB_ERROR=Error response from daemon: Head "https://ghcr.io/v2/acme/ci-images/manifests/ui-timeout-fix": denied'
assert "an error that names only the tag, which holds the word timeout, fails on its first try" "[ $rc -ne 0 ] && [ \$(grep -cx 'pull $uitimeout' '$tmp/log') -eq 1 ] && ! grep -q '^sleep' '$tmp/log'"

run STACK_PULL_REGISTRY=ghcr.io/acme/timeout-images STACK_PULL_TAG=run-42 "STUB_FAIL=ghcr.io/acme/timeout-images:ui-run-42" \
  "STUB_ERROR=Error response from daemon: pull access denied for ghcr.io/acme/timeout-images, repository does not exist or may require 'docker login': denied: requested access to the resource is denied"
assert "an error that names only the repository, which holds the word timeout, fails on its first try" "[ $rc -ne 0 ] && [ \$(grep -cx 'pull ghcr.io/acme/timeout-images:ui-run-42' '$tmp/log') -eq 1 ] && ! grep -q '^sleep' '$tmp/log'"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42 "STUB_FAIL=$ui" \
  'STUB_ERROR=error getting credentials - err: exec: "docker-credential-desktop": executable file not found in $PATH, out: ``'
assert "a pull whose credential helper is not installed fails on its first try" "[ $rc -ne 0 ] && [ \$(ui_pulls) -eq 1 ] && ! grep -q '^sleep' '$tmp/log'"
assert "the message names the credential helper's error" "grep -q '$ui (1 try): error getting credentials' '$tmp/out'"
assert "the message for a missing credential helper does not blame an expired image" "! grep -q 'expire' '$tmp/out'"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42 "STUB_FAIL=$ui" 'STUB_ERROR=Error response from daemon: denied: denied'
assert "a pull the registry denies fails on its first try" "[ $rc -ne 0 ] && [ \$(ui_pulls) -eq 1 ] && ! grep -q '^sleep' '$tmp/log'"
assert "the message for a denied pull names the image and docker's error" "grep -q '$ui (1 try): Error response from daemon: denied: denied' '$tmp/out'"
assert "the message for a denied pull does not blame an expired image" "! grep -q 'expire' '$tmp/out'"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42 STUB_XARGS_CLEAR_ENV=1
assert "a pull command xargs could not run fails" "[ $rc -ne 0 ]"
assert "it says the pulls did not run to their end" "grep -q 'xargs exited' '$tmp/out'"
assert "a pull command xargs could not run tags nothing" "! grep -q '^tag' '$tmp/log'"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=
assert "a pull registry with no tag fails" "[ $rc -ne 0 ] && ! grep -q '^pull\\|^build' '$tmp/log'"

# The test images, which only make test-containers uses.
run
assert "stack_build_images builds no test image" "[ $rc -eq 0 ] && ! grep -q -e '-tests' '$tmp/log'"

STACK_FUNCTION=stack_group_images STACK_GROUP=container-tests
run
assert "stack_group_images builds and loads the images of the group alone" "[ $rc -eq 0 ] && [ \"\$(bakes)\" = 'agent-remediation-tests topology-controller-tests' ]"

run SKIP_IMAGE_BUILD=1
assert "stack_group_images with SKIP_IMAGE_BUILD=1 looks up the two test images and builds nothing" "[ $rc -eq 0 ] && [ \"\$(sort '$tmp/log' | paste -sd ' ' -)\" = 'inspect ${project}-agent-remediation-tests inspect ${project}-topology-controller-tests' ]"

run SKIP_IMAGE_BUILD=1 "STUB_MISSING=${project}-topology-controller-tests"
assert "stack_group_images with SKIP_IMAGE_BUILD=1 fails naming a test image that is not there" "[ $rc -ne 0 ] && grep -q '${project}-topology-controller-tests' '$tmp/out'"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42
assert "stack_group_images in pull mode pulls and tags the two test images and builds nothing" "[ $rc -eq 0 ] && ! grep -q '^build' '$tmp/log' && [ \$(grep -c '^pull ' '$tmp/log') -eq 2 ] && grep -qx 'tag ghcr.io/acme/ci-images:topology-controller-tests-run-42 ${project}-topology-controller-tests' '$tmp/log' && grep -qx 'tag ghcr.io/acme/ci-images:agent-remediation-tests-run-42 ${project}-agent-remediation-tests' '$tmp/log'"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=
assert "stack_group_images with a pull registry and no tag fails" "[ $rc -ne 0 ] && ! grep -q '^pull\\|^build' '$tmp/log'"

mkdir "$tmp/empty"
printf 'name: empty\nservices:\n  redis:\n    image: redis:7\n' > "$tmp/empty/docker-compose.yml"
printf 'group "none" { targets = [] }\n' > "$tmp/empty/docker-bake.hcl"
REPO="$tmp/empty" STACK_GROUP=none run
assert "stack_group_images fails on a group with no target, naming the group" "[ $rc -ne 0 ] && grep -q \"docker-bake.hcl's none group names no target\" '$tmp/out'"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
