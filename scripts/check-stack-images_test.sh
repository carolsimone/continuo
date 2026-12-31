#!/usr/bin/env bash
# Runs scripts/check-stack-images.sh against this repository, which passes, and
# against fixture repositories, each with one fault the guard names: a build
# service of docker-compose.yml that the e2e group leaves out, a local tag that
# differs from the image compose gives the service (one behind a profile too), two targets with one local
# tag, a target with no local tag, a target whose registry tag or cache does
# not follow the target's name, and a target the registry would not label with
# its run, an image scripts/lib/registry.sh pushes to the local registry that
# the e2e or the provision group does not build, and an image scripts/setup.sh
# or tests/e2e/provision-k8s-test-env.sh loads into kind that its group does
# not build, and a test image of the compose profile container-tests that the
# bake group of that name leaves out, tags with another name or gives no
# registry cache, a cache whose failed export would fail the build, and an image deploy.yml publishes that the chart group leaves
# out or builds from another Dockerfile, folder, stage or build argument, or
# that the e2e group leaves out, and an image of the chart group that deploy.yml
# does not publish.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; S="${HERE}/check-stack-images.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/check-stack-images_test.XXXXXX")"; trap 'rm -rf "$tmp"' EXIT; fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; sed 's/^/    /' "$tmp/out"; fi; }

# run <dir>: runs the guard on <dir>; exit code in $rc, output in $tmp/out.
run(){ bash "$S" "$1" >"$tmp/out" 2>&1; rc=$?; }

run "${HERE}/.."
assert "this repository passes" "[ $rc -eq 0 ]"

# fixture <name>: a repository with two build services, api (compose names
# its image) and job (image: fixture-job:latest), and a service with no build.
# Its deploy.yml publishes api.
fixture(){
  local d="$tmp/$1"; mkdir -p "$d/api" "$d/job"
  printf 'FROM alpine:3.21\n' > "$d/api/Dockerfile"; cp "$d/api/Dockerfile" "$d/job/Dockerfile"
  cat > "$d/docker-compose.yml" <<'YAML'
name: fixture
services:
  api:
    build: { context: api }
  job:
    build: { context: job }
    image: fixture-job:latest
  redis:
    image: redis:7
  dev:
    profiles: ["dev"]
    build: { context: api }
    image: fixture-dev:latest
  api-tests:
    profiles: ["container-tests"]
    build: { context: api }
YAML
  mkdir -p "$d/scripts/lib"
  cat > "$d/scripts/lib/registry.sh" <<'SH'
CONTINUO_JOB_IMAGES="fixture-job:latest"
PY_FIXTURE_IMAGE="fixture-job:latest"
PY_MISMATCH_IMAGE="fixture-job:latest"
NAMED_USER_IMAGE="fixture-job:latest"
SH
  mkdir -p "$d/.github/workflows"
  publishes "$d" '{image: "api", changed: $api, dockerfile: "api/Dockerfile", context: "api"}'
  mkdir -p "$d/tests/e2e"
  : > "$d/scripts/setup.sh"
  : > "$d/tests/e2e/provision-k8s-test-env.sh"
  echo "$d"
}

# publishes <dir> <entry>...: writes <dir>/.github/workflows/deploy.yml, whose
# build-publish matrix holds the entries, in the form the real file has.
publishes(){
  local d="$1"; shift
  {
    printf "'{\n  include: [\n"
    printf '    %s\n' "$@"
    printf "  ]\n}'\n"
  } > "$d/.github/workflows/deploy.yml"
}

# bake <dir> <e2e targets> <target blocks>: writes <dir>/docker-bake.hcl with
# the variables and functions of the real file. API_TESTS is the target of the
# container-tests group, and CHART the targets of the chart group (api).
api_tests='target "api-tests" {
  inherits = ["_run-label"]
  tags = tags("api-tests", "${STACK_PROJECT}-api-tests")
  cache-from = cache_from("api-tests")
  cache-to = cache_to("api-tests")
}'
bake(){
  local PROVISION="${PROVISION:-\"job\"}" CHART="${CHART:-\"api\"}" CONTAINER_TESTS="${CONTAINER_TESTS:-\"api-tests\"}" API_TESTS="${API_TESTS:-$api_tests}"
  cat > "$1/docker-bake.hcl" <<HCL
variable "STACK_PROJECT" { default = "continuo" }
variable "STACK_REGISTRY" { default = "" }
variable "STACK_TAG" { default = "" }
variable "STACK_CACHE" { default = "" }
function "tags" {
  params = [name, local]
  result = STACK_REGISTRY == "" ? [local] : ["\${STACK_REGISTRY}:\${name}-\${STACK_TAG}"]
}
function "cache_from" {
  params = [name]
  result = STACK_CACHE == "" ? [] : ["type=registry,ref=\${STACK_CACHE}:\${name}"]
}
function "cache_to" {
  params = [name]
  result = STACK_CACHE == "" ? [] : ["type=registry,ref=\${STACK_CACHE}:\${name},mode=max,ignore-error=true"]
}
target "_run-label" {
  labels = STACK_REGISTRY == "" ? {} : { "org.continuo.ci-run" = STACK_TAG }
}
group "stack" { targets = ["e2e"] }
group "provision" { targets = [$PROVISION] }
group "container-tests" { targets = [$CONTAINER_TESTS] }
group "chart" { targets = [$CHART] }
group "e2e" { targets = [$2] }
$API_TESTS
$3
HCL
}
api='target "api" {
  inherits = ["_run-label"]
  tags = tags("api", "${STACK_PROJECT}-api")
  cache-from = cache_from("api")
  cache-to = cache_to("api")
}'
job='target "job" {
  inherits = ["_run-label"]
  tags = tags("job", "fixture-job:latest")
  cache-from = cache_from("job")
  cache-to = cache_to("job")
}'

d="$(fixture good)"; bake "$d" '"api", "job"' "$api
$job"
run "$d"
assert "a bake file that builds every compose image passes" "[ $rc -eq 0 ]"

d="$(fixture missing)"; bake "$d" '"api"' "$api"
run "$d"
assert "a compose build service left out of e2e fails" "[ $rc -ne 0 ] && grep -q 'job' '$tmp/out' && grep -q 'e2e' '$tmp/out'"

d="$(fixture wronglocal)"; bake "$d" '"api", "job"' "$api
${job/fixture-job:latest/job:latest}"
run "$d"
assert "a local tag that is not compose's image fails" "[ $rc -ne 0 ] && grep -q 'fixture-job:latest' '$tmp/out'"

d="$(fixture dup)"; bake "$d" '"api", "job", "other"' "$api
$job
target \"other\" {
  context = \"api\"
  tags = tags(\"other\", \"fixture-job:latest\")
  cache-from = cache_from(\"other\")
  cache-to = cache_to(\"other\")
}"
run "$d"
assert "two targets with one local tag fail" "[ $rc -ne 0 ] && grep -q 'other' '$tmp/out'"

d="$(fixture notag)"; bake "$d" '"api", "job", "other"' "$api
$job
target \"other\" {
  context = \"api\"
  cache-from = cache_from(\"other\")
  cache-to = cache_to(\"other\")
}"
run "$d"
assert "a target with no local tag fails" "[ $rc -ne 0 ] && grep -q 'other' '$tmp/out'"

d="$(fixture remotename)"; bake "$d" '"api", "job"' "$api
${job/tags(\"job\"/tags(\"jobs\"}"
run "$d"
assert "a registry tag that does not name its target fails" "[ $rc -ne 0 ] && grep -q 'job' '$tmp/out'"

d="$(fixture nocache)"; bake "$d" '"api", "job"' "$api
target \"job\" {
  tags = tags(\"job\", \"fixture-job:latest\")
}"
run "$d"
assert "a target with no registry cache fails" "[ $rc -ne 0 ] && grep -q 'cache' '$tmp/out'"

d="$(fixture strictcache)"; bake "$d" '"api", "job"' "$api
$job"
sed -i.bak 's/,ignore-error=true//' "$d/docker-bake.hcl"
run "$d"
assert "a cache whose failed export fails the build fails" "[ $rc -ne 0 ] && grep -q 'ignore-error=true' '$tmp/out'"

d="$(fixture profiled)"; bake "$d" '"api", "job", "dev"' "$api
$job
target \"dev\" {
  inherits = [\"_run-label\"]
  context = \"job\"
  tags = tags(\"dev\", \"fixture-other:latest\")
  cache-from = cache_from(\"dev\")
  cache-to = cache_to(\"dev\")
}"
run "$d"
assert "a target named after a compose service of a profile that builds another image fails" "[ $rc -ne 0 ] && grep -q 'fixture-dev:latest' '$tmp/out'"

d="$(fixture registryname)"; bake "$d" '"api", "job"' "$api
$job"
sed -i.bak 's/^NAMED_USER_IMAGE=.*/NAMED_USER_IMAGE="fixture-named:latest"/' "$d/scripts/lib/registry.sh"
run "$d"
assert "an image scripts/lib/registry.sh pushes that no e2e target builds fails" "[ $rc -ne 0 ] && grep -q 'fixture-named:latest' '$tmp/out'"

d="$(fixture noprovision)"; PROVISION='"api"' bake "$d" '"api", "job"' "$api
$job"
run "$d"
assert "an image scripts/lib/registry.sh pushes that the provision group does not build fails" "[ $rc -ne 0 ] && grep -q 'provision' '$tmp/out' && grep -q 'fixture-job:latest' '$tmp/out'"

d="$(fixture nolabel)"; bake "$d" '"api", "job"' "$api
target \"job\" {
  tags = tags(\"job\", \"fixture-job:latest\")
  cache-from = cache_from(\"job\")
  cache-to = cache_to(\"job\")
}"
run "$d"
assert "a target not labelled with its run in the registry fails" "[ $rc -ne 0 ] && grep -q 'org.continuo.ci-run' '$tmp/out'"

d="$(fixture notestimage)"; CONTAINER_TESTS='"job"' bake "$d" '"api", "job"' "$api
$job"
run "$d"
assert "a test image of the profile container-tests left out of its group fails" "[ $rc -ne 0 ] && grep -q 'compose builds api-tests but the container-tests group of docker-bake.hcl has no target api-tests' '$tmp/out'"

d="$(fixture testimagename)"; API_TESTS="${api_tests/\$\{STACK_PROJECT\}-api-tests/api-tests:latest}" bake "$d" '"api", "job"' "$api
$job"
run "$d"
assert "a test image tagged with another name than compose's fails" "[ $rc -ne 0 ] && grep -q 'compose names its image fixture-api-tests' '$tmp/out'"

d="$(fixture testimagecache)"; API_TESTS="$(grep -v cache-to <<<"$api_tests")" bake "$d" '"api", "job"' "$api
$job"
run "$d"
assert "a test image with no registry cache fails" "[ $rc -ne 0 ] && grep -q 'target api-tests does not write the registry cache' '$tmp/out'"

# The images deploy.yml publishes, which the install test takes from the chart
# group.
api_entry='{image: "api", changed: $api, dockerfile: "api/Dockerfile", context: "api"}'
job_entry='{image: "job", changed: $job, dockerfile: "job/Dockerfile", context: "job"}'

d="$(fixture chartgood)"; publishes "$d" "$api_entry," "$job_entry"; CHART='"api", "job"' bake "$d" '"api", "job"' "$api
$job"
run "$d"
assert "a chart group with every image deploy.yml publishes passes" "[ $rc -eq 0 ]"

d="$(fixture chartmissing)"; publishes "$d" "$api_entry," "$job_entry"; bake "$d" '"api", "job"' "$api
$job"
run "$d"
assert "an image deploy.yml publishes that the chart group leaves out fails" "[ $rc -ne 0 ] && grep -q 'deploy.yml publishes continuo-job, but the chart group of docker-bake.hcl has no target job' '$tmp/out'"

d="$(fixture chartextra)"; CHART='"api", "job"' bake "$d" '"api", "job"' "$api
$job"
run "$d"
assert "an image of the chart group that deploy.yml does not publish fails" "[ $rc -ne 0 ] && grep -q 'target job is in the chart group, but deploy.yml publishes no image it builds' '$tmp/out'"

d="$(fixture chartdockerfile)"; publishes "$d" '{image: "api", changed: $api, dockerfile: "api/Dockerfile.prod", context: "api"}'; bake "$d" '"api", "job"' "$api
$job"
run "$d"
assert "an image the chart group builds from another Dockerfile than deploy.yml fails" "[ $rc -ne 0 ] && grep -q 'target api builds api/Dockerfile in api, but deploy.yml publishes continuo-api from api/Dockerfile.prod in api' '$tmp/out'"

d="$(fixture chartcontext)"; publishes "$d" '{image: "api", changed: $api, dockerfile: "api/Dockerfile", context: "."}'; bake "$d" '"api", "job"' "$api
$job"
run "$d"
assert "an image the chart group builds in another folder than deploy.yml fails" "[ $rc -ne 0 ] && grep -q 'target api builds api/Dockerfile in api, but deploy.yml publishes continuo-api from api/Dockerfile in \\.' '$tmp/out'"

d="$(fixture chartargs)"; bake "$d" '"api", "job"' "$(sed 's/^  tags = /  args = { BASE_IMAGE = "base", MODE = "dev" }\n&/' <<<"$api")
$job"
run "$d"
assert "an image the chart group builds with an argument deploy.yml does not pass fails, BASE_IMAGE aside" "[ $rc -ne 0 ] && grep -q 'target api sets the build arguments MODE, which deploy.yml does not pass' '$tmp/out'"

d="$(fixture chartstage)"; bake "$d" '"api", "job"' "$(sed 's/^  tags = /  target = "dev"\n&/' <<<"$api")
$job"
run "$d"
assert "an image the chart group builds up to a stage fails, since deploy.yml builds the last one" "[ $rc -ne 0 ] && grep -q 'target api stops at the stage dev, but deploy.yml builds the last one' '$tmp/out'"

d="$(fixture chartnote2e)"; publishes "$d" "$api_entry," '{image: "other", changed: $other, dockerfile: "api/Dockerfile", context: "api"}'; CHART='"api", "other"' bake "$d" '"api", "job"' "$api
$job
target \"other\" {
  context = \"api\"
  tags = tags(\"other\", \"fixture-other:latest\")
}"
run "$d"
assert "an image of the chart group that the e2e group leaves out fails" "[ $rc -ne 0 ] && grep -q 'target other is in the chart group but not in the e2e group' '$tmp/out'"

d="$(fixture chartunread)"; publishes "$d" "$api_entry," '{image: "job", changed: $job, context: "job", dockerfile: "job/Dockerfile"}'; bake "$d" '"api", "job"' "$api
$job"
run "$d"
assert "an entry of deploy.yml's matrix in another form fails, showing the form" "[ $rc -ne 0 ] && grep -qF '{image: \"<name>\", changed: <flag>, dockerfile: \"<path>\", context: \"<path>\"}' '$tmp/out'"
for entry in '{"image": "other", "changed": $other, "dockerfile": "job/Dockerfile", "context": "job"}' \
  '{changed: $other, image: "other", dockerfile: "job/Dockerfile", context: "job"}' \
  '{image: "other", changed: $other, dockerfile: "job/Dockerfile", context: "job", build_args: "MODE=dev"}'; do
  publishes "$d" "$api_entry," "$entry"; run "$d"
  assert "a new entry in another form is not passed over: $entry" "[ $rc -ne 0 ] && grep -q 'could not read every image of the build-publish matrix' '$tmp/out'"
done
publishes "$d" "$api_entry"
sed -i.bak 's|include: \[|&{image: "other", changed: $other, dockerfile: "job/Dockerfile", context: "job"},|' "$d/.github/workflows/deploy.yml"; run "$d"
assert "an entry on the line that opens the list is not passed over" "[ $rc -ne 0 ] && grep -q 'other' '$tmp/out'"
publishes "$d" "$api_entry," '{image: "other", changed: $other, dockerfile: "job/Dockerfile", context: "job"}]'
sed -i.bak '/^  \]$/d' "$d/.github/workflows/deploy.yml"; run "$d"
assert "a last entry whose line closes the list is not passed over" "[ $rc -ne 0 ] && grep -q 'could not read every image of the build-publish matrix' '$tmp/out'"
publishes "$d" "$api_entry"
sed -i.bak 's|^  \]$|  ] + [{image: "other", changed: $other, dockerfile: "job/Dockerfile", context: "job"}]|' "$d/.github/workflows/deploy.yml"; run "$d"
assert "a second list joined to the first is not passed over" "[ $rc -ne 0 ] && grep -q 'could not read every image of the build-publish matrix' '$tmp/out'"
echo 'jobs: {}' > "$d/.github/workflows/deploy.yml"; run "$d"
assert "a deploy.yml with no build-publish matrix fails" "[ $rc -ne 0 ] && grep -q 'could not read every image of the build-publish matrix' '$tmp/out'"

d="$(fixture chartnodeploy)"; bake "$d" '"api", "job"' "$api
$job"
rm "$d/.github/workflows/deploy.yml"
run "$d"
assert "a repository with no deploy.yml fails, naming it" "[ $rc -ne 0 ] && grep -q 'deploy.yml' '$tmp/out'"

# kind_loads <dir> <setup images> <provision images>: writes the kind load
# lines of <dir>/scripts/setup.sh and <dir>/tests/e2e/provision-k8s-test-env.sh,
# in the form each script uses.
kind_loads(){
  for img in $2; do echo "kind load docker-image ${img} --name \"\${CLUSTER_NAME}\""; done > "$1/scripts/setup.sh"
  for img in $3; do echo "kind load docker-image ${img} --name continuo || { log_error \"failed\"; exit 1; }"; done > "$1/tests/e2e/provision-k8s-test-env.sh"
}
# load_line <dir> <line>: writes <line> as the whole of <dir>/scripts/setup.sh.
load_line(){ printf '%s\n' "$2" > "$1/scripts/setup.sh"; }

d="$(fixture kindgood)"; bake "$d" '"api", "job"' "$api
$job"
kind_loads "$d" "fixture-job:latest fixture-api" "fixture-job:latest"
run "$d"
assert "images loaded into kind that their groups build pass" "[ $rc -eq 0 ]"

d="$(fixture kindsetup)"; bake "$d" '"api", "job"' "$api
$job"
kind_loads "$d" "fixture-job:latest fixture-proxy:latest" "fixture-job:latest"
run "$d"
assert "an image scripts/setup.sh loads into kind that the e2e group does not build fails" "[ $rc -ne 0 ] && grep -q 'scripts/setup.sh loads fixture-proxy:latest into kind, but no target of the e2e group' '$tmp/out'"

d="$(fixture kindprovision)"; bake "$d" '"api", "job"' "$api
$job"
kind_loads "$d" "fixture-job:latest" "fixture-job:latest fixture-api"
run "$d"
assert "an image the provision script loads into kind that the provision group does not build fails" "[ $rc -ne 0 ] && grep -q 'tests/e2e/provision-k8s-test-env.sh loads fixture-api into kind' '$tmp/out' && grep -q 'provision' '$tmp/out'"

d="$(fixture kindnone)"; bake "$d" '"api", "job"' "$api
$job"
run "$d"
assert "scripts that load nothing into kind pass" "[ $rc -eq 0 ]"

d="$(fixture kindmissing)"; bake "$d" '"api", "job"' "$api
$job"
rm "$d/scripts/setup.sh"
run "$d"
assert "a missing scripts/setup.sh fails, naming it" "[ $rc -ne 0 ] && grep -q 'scripts/setup.sh is missing' '$tmp/out'"

d="$(fixture kindform)"; bake "$d" '"api", "job"' "$api
$job"
load_line "$d" 'kind load docker-image fixture-job:latest fixture-unbuilt:latest --name continuo && echo loaded'
run "$d"
assert "every image of a load line in the form is checked" "[ $rc -ne 0 ] && grep -q 'loads fixture-unbuilt:latest into kind' '$tmp/out' && ! grep -q 'loads fixture-job' '$tmp/out'"
load_line "$d" '  # kind load docker-image fixture-commented:latest --name x'
run "$d"
assert "a commented load line is not read" "[ $rc -eq 0 ]"
# Lines these scripts plausibly hold, which must not be refused.
for line in 'kind load docker-image fixture-job:latest --name continuo || { log_error "failed to load fixture-job into kind cluster continuo"; exit 1; }' \
  'kind load docker-image fixture-job:latest --name ${CLUSTER_NAME}' \
  'kind load docker-image fixture-job:latest --name "$CLUSTER_NAME"' \
  'kind load docker-image fixture-job:latest --name continuo  # the job image' \
  'echo "Could not load the images into the kind cluster"' \
  'echo "Downloading kind ${KIND_VERSION}..."' \
  'kind create cluster --name "${CLUSTER_NAME}" --config kind-config.yaml' \
  'log_info "Loading the controller and worker images into kind..."'; do
  load_line "$d" "$line"; run "$d"
  assert "a plausible line passes: $line" "[ $rc -eq 0 ]"
done

# Every other way of writing a load line fails, naming its line and the form.
for line in 'kind load docker-image "${IMAGE}" --name continuo' \
  'kind load docker-image --quiet fixture-job:latest --name continuo' \
  'kind load docker-image fixture-job:latest --name kind\' \
  'kind load docker-image fixture-job:latest' \
  'kind load docker-image fixture-job:latest --name continuo >/dev/null 2>&1' \
  'kind load docker-image fixture-job:latest --name continuo; echo done' \
  'echo "step #1 done"; kind load docker-image fixture-unbuilt:latest --name continuo' \
  '$(kind load docker-image fixture-unbuilt:latest --name continuo)' \
  '  (kind load docker-image fixture-unbuilt:latest --name continuo)' \
  'kind load docker-image fixture-job:latest --name continuo && kind load docker-image fixture-unbuilt:latest --name continuo' \
  'kind load docker-image fixture-job:latest --name continuo || true; kind load docker-image fixture-unbuilt:latest --name continuo' \
  'kind -v 3 load docker-image fixture-unbuilt:latest --name continuo' \
  'kind  load docker-image fixture-unbuilt:latest --name continuo' \
  "kind load	docker-image fixture-unbuilt:latest --name continuo" \
  'kind load image-archive fixture-unbuilt.tar --name continuo' \
  'KIND_EXPERIMENTAL_PROVIDER=podman kind load docker-image fixture-unbuilt:latest --name continuo' \
  'if true; then kind load docker-image fixture-unbuilt:latest --name continuo; fi' \
  'out="$(kind load docker-image fixture-unbuilt:latest --name continuo)"' \
  'log_info "loaded: `kind load docker-image fixture-unbuilt:latest --name continuo`"'; do
  load_line "$d" "$(printf '%b' "$line")"; run "$d"
  assert "a load line in another form fails, naming the line and the form: $line" "[ $rc -ne 0 ] && grep -q 'scripts/setup.sh:1 ' '$tmp/out' && grep -qF 'kind load docker-image <image>... --name <cluster>' '$tmp/out'"
done

if [ "$fail" -eq 0 ]; then echo "ALL PASS"; else echo "FAILURES"; exit 1; fi
