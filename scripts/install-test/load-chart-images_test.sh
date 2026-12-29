#!/usr/bin/env bash
# Runs load-chart-images.sh against a stub docker that hands compose and
# `buildx bake --print` to the real docker, so the images are the ones
# docker-bake.hcl defines, and against a stub kind. Both log what they are
# asked to do:
#   - with STACK_PULL_REGISTRY and STACK_PULL_TAG it builds nothing, pulls the
#     image of every target of the chart group and loads each into the kind
#     cluster under the name the chart gives it, with the tag TAG;
#   - every continuo image a render of the chart names at that tag is loaded,
#     and so is every image a release publishes that it names at any tag, so the
#     chart names none at a tag of its own;
#   - without them it builds the chart group and loads the same images;
#   - an image it cannot pull or build, a load kind refuses and a TAG that is
#     not set each fail it, and nothing is loaded when an image is missing;
#   - in a copy of the repository, a list of published images that names none,
#     one that names an image the chart group does not build, and a
#     values.yaml with no image prefix each fail it with the reason, before it
#     pulls or builds.
# The stubs stand in for the registry and the cluster: a test cannot make a
# registry lose an image, and the install jobs of ci-sharded run the script
# against the real ones. STUB_MISSING names the images docker cannot pull,
# STUB_FAIL_BUILD the target whose build fails, STUB_FAIL_LOAD=1 makes kind
# refuse the load.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; REPO="$(cd "${HERE}/../.." && pwd)"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/load-chart-images_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }
for tool in jq helm; do command -v "$tool" >/dev/null || { echo "load-chart-images_test: ${tool} is required" >&2; exit 1; }; done

REAL_DOCKER="$(command -v docker)"
mkdir -p "$tmp/bin"
cat > "$tmp/bin/docker" <<STUB
#!/usr/bin/env bash
case "\$1" in
  compose) exec "$REAL_DOCKER" "\$@" ;;
  buildx)
    case " \$* " in *" --print "*) exec "$REAL_DOCKER" "\$@" ;; esac
    args="\$*"; printf 'build %s\n' "\${args##* --load }" >> "\$STUB_LOG"
    case " \$* " in *" \${STUB_FAIL_BUILD:-none} "*) echo "build failed" >&2; exit 1 ;; esac ;;
  pull)
    ref="\${@: -1}"
    printf 'pull %s\n' "\$ref" >> "\$STUB_LOG"
    case " \${STUB_MISSING:-} " in *" \$ref "*) echo "manifest unknown" >&2; exit 1 ;; esac ;;
  tag) printf 'tag %s %s\n' "\$2" "\$3" >> "\$STUB_LOG" ;;
  image) ;;
  *) echo "unexpected docker \$*" >&2; exit 2 ;;
esac
STUB
cat > "$tmp/bin/kind" <<'STUB'
#!/usr/bin/env bash
printf 'kind %s\n' "$*" >> "$STUB_LOG"
[ -z "${STUB_FAIL_LOAD:-}" ] || { echo "ERROR: no nodes found for cluster" >&2; exit 1; }
STUB
chmod +x "$tmp/bin/docker" "$tmp/bin/kind"

# run [VAR=value...]: runs the script with the given environment; exit code in
# $rc, the stubs' calls in $tmp/log. ROOT is the repository it runs in.
ROOT="$REPO"
run(){
  : > "$tmp/log"
  env SKIP_IMAGE_BUILD= STACK_PULL_REGISTRY= STACK_PULL_TAG= BUILD_BATCH= TAG=ci-42 CLUSTER=chart-test \
    "$@" PATH="$tmp/bin:$PATH" STUB_LOG="$tmp/log" bash "${ROOT}/scripts/install-test/load-chart-images.sh" >"$tmp/out" 2>&1
  rc=$?
}
# loaded: the images of the one kind load, one per line, sorted.
loaded(){ sed -n 's/^kind load docker-image \(.*\) --name chart-test$/\1/p' "$tmp/log" | tr ' ' '\n' | sort; }

# The images a release publishes, under the names the chart gives them.
for name in agent-chat agent-remediation catalog dbt dead-letter-controller egress-proxy \
  execution-controller migrations release-controller remediation run-controller s3-sidecar \
  topology-controller ui worker; do
  echo "ghcr.io/carolsimone/continuo-${name}:ci-42"
done > "$tmp/want"
project="$(cd "$REPO" && docker compose config --format json | jq -r .name)"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42
assert "with a run's images it passes" "[ $rc -eq 0 ]"
assert "it builds nothing" "! grep -q '^build' '$tmp/log'"
assert "it pulls each of the 15 images of the run once" "[ \$(grep -c '^pull ghcr.io/acme/ci-images:.*-run-42$' '$tmp/log') -eq 15 ] && [ \$(grep '^pull ' '$tmp/log' | sort -u | wc -l) -eq 15 ]"
assert "it loads every image a release publishes into the cluster, in one load" "[ \$(grep -c '^kind ' '$tmp/log') -eq 1 ] && [ \"\$(loaded)\" = \"\$(cat '$tmp/want')\" ]"
assert "a component's image gets the chart's name" "grep -qx 'tag ${project}-catalog ghcr.io/carolsimone/continuo-catalog:ci-42' '$tmp/log'"
assert "the worker's image is its production image" "grep -qx 'pull ghcr.io/acme/ci-images:worker-prod-run-42' '$tmp/log' && grep -qx 'tag continuo-worker:latest ghcr.io/carolsimone/continuo-worker:ci-42' '$tmp/log'"
assert "the image named dbt is continuo-dbt" "grep -qx 'pull ghcr.io/acme/ci-images:continuo-dbt-run-42' '$tmp/log' && grep -qx 'tag continuo-dbt:latest ghcr.io/carolsimone/continuo-dbt:ci-42' '$tmp/log'"

loaded > "$tmp/loaded"
published="$(sed -nE 's/^.*(continuo-[a-z0-9-]+):ci-42$/\1/p' "$tmp/want" | paste -sd '|' -)"
helm template continuo "${REPO}/deploy/continuo" --set global.imageTag=ci-42 2>"$tmp/out" \
  | grep -oE "[a-z0-9./-]*(continuo-[a-z0-9-]+:ci-42|(${published}):[A-Za-z0-9._-]+)" | sort -u > "$tmp/rendered"
assert "every image the chart names at the tag, or that a release publishes, is loaded" "[ -s '$tmp/rendered' ] && [ -z \"\$(comm -23 '$tmp/rendered' '$tmp/loaded')\" ]"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42 STUB_MISSING=ghcr.io/acme/ci-images:ui-run-42
assert "an image of the run that is gone fails it, naming the image" "[ $rc -ne 0 ] && grep -q 'ghcr.io/acme/ci-images:ui-run-42' '$tmp/out'"
assert "nothing is loaded when an image is missing" "! grep -q '^kind' '$tmp/log'"

run
assert "without a run's images it builds the 15 images, two at a time, and pulls none" "[ $rc -eq 0 ] && [ \$(sed -n 's/^build //p' '$tmp/log' | tr ' ' '\\n' | sort -u | wc -l) -eq 15 ] && [ \$(grep -c '^build ' '$tmp/log') -eq 8 ] && ! grep -q '^pull' '$tmp/log'"
assert "it loads the images it built under the same names" "[ \"\$(loaded)\" = \"\$(cat '$tmp/want')\" ]"

run STUB_FAIL_BUILD=catalog
assert "a build that fails fails it, and nothing is loaded" "[ $rc -ne 0 ] && ! grep -q '^kind' '$tmp/log'"

run STACK_PULL_REGISTRY=ghcr.io/acme/ci-images STACK_PULL_TAG=run-42 STUB_FAIL_LOAD=1
assert "a load kind refuses fails it" "[ $rc -ne 0 ] && grep -q 'no nodes found' '$tmp/out'"

run TAG=
assert "with no TAG it fails before it pulls or builds, naming TAG" "[ $rc -ne 0 ] && grep -q 'TAG' '$tmp/out' && [ ! -s '$tmp/log' ]"

# copy: a fresh copy of the files the script reads, in ROOT.
copy(){
  ROOT="$tmp/copy"; rm -rf "$ROOT"; mkdir -p "$ROOT/deploy/continuo" "$ROOT/scripts/release"
  cp "$REPO/docker-compose.yml" "$REPO/docker-bake.hcl" "$ROOT/"
  cp "$REPO/deploy/continuo/values.yaml" "$ROOT/deploy/continuo/"
  cp -R "$REPO/scripts/lib" "$REPO/scripts/install-test" "$ROOT/scripts/"
  cp -R "$REPO/scripts/release/lib" "$REPO/scripts/release/continuo-images.txt" "$ROOT/scripts/release/"
}
copy; run
assert "the copy of the repository works as the repository does" "[ $rc -eq 0 ] && [ \"\$(loaded)\" = \"\$(cat '$tmp/want')\" ]"

echo "# no image" > "$ROOT/scripts/release/continuo-images.txt"; run
assert "a list that names no image fails, naming the list" "[ $rc -ne 0 ] && grep -q 'continuo-images.txt names no image' '$tmp/out' && [ ! -s '$tmp/log' ]"

copy; echo "nosuch" >> "$ROOT/scripts/release/continuo-images.txt"; run
assert "a published image the chart group does not build fails, naming it, before it builds" "[ $rc -ne 0 ] && grep -q 'the chart group of docker-bake.hcl builds no image for continuo-nosuch' '$tmp/out' && [ ! -s '$tmp/log' ]"

copy; sed -i.bak '/^  imageRepositoryPrefix:/d' "$ROOT/deploy/continuo/values.yaml"; run
assert "a values.yaml with no image prefix fails, naming the key" "[ $rc -ne 0 ] && grep -q 'global.imageRepositoryPrefix' '$tmp/out' && [ ! -s '$tmp/log' ]"

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
