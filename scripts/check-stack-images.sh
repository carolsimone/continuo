#!/usr/bin/env bash
# Fails if docker-bake.hcl does not define the stack's images the way
# scripts/setup.sh, tests/e2e/provision-k8s-test-env.sh and ci-sharded's
# images job, e2e shards and install job rely
# on (scripts/lib/stack-images.sh describes the file):
#   - every service docker-compose.yml builds and starts with no profile is a
#     target of the e2e group, so a shard that pulls the group holds every
#     image compose would otherwise build;
#   - every service of docker-compose.yml's profile container-tests is a target
#     of the bake group of that name, tagged, cached and labelled the way the
#     targets of the e2e group are, so `make test-containers` pulls each test
#     image it runs;
#   - every target of the stack group has exactly one local tag, no two share
#     one, and a target named after a compose build service (of any profile)
#     is tagged with the image compose gives that service;
#   - with a registry set, every target of the e2e group has exactly the tag
#     <registry>:<target>-<tag>, and reads and writes the registry cache
#     <cache>:<target> (mode=max, and ignore-error=true, so a cache the registry
#     refuses fails no build), and is labelled org.continuo.ci-run=<tag>,
#     so each run pushes image versions of its own, which
#     scripts/ci-expire-images.sh expires by age;
#   - the chart group holds exactly one target for each image the build-publish
#     matrix of .github/workflows/deploy.yml publishes (stack_chart_target),
#     built from the same Dockerfile and folder, up to the last stage and with
#     no build argument but BASE_IMAGE, and each is a target of the e2e group,
#     which ci-sharded's images job pushes. So the install test runs the images
#     a release publishes. Every line of the matrix's `include: [` list must read
#     `{image: "<name>", changed: <flag>, dockerfile: "<path>", context: "<path>"}`,
#     since any other form could hide an image;
#   - every image scripts/lib/registry.sh pushes to the local registry by name
#     (CONTINUO_JOB_IMAGES and the fixture images) is the local tag of a target
#     of the e2e group and of the provision group, which
#     tests/e2e/provision-k8s-test-env.sh builds;
#   - every image scripts/setup.sh loads into kind (`kind load docker-image`)
#     is the local tag of a target of the e2e group, which ci-sharded's e2e
#     shards pull before they run it, and every image
#     tests/e2e/provision-k8s-test-env.sh loads is the local tag of a target
#     of the provision group, which it builds. So an image is never built
#     beside the bake file, where a shard would not have it. Both scripts must
#     exist, a comment line loads nothing, and a load line must read
#     `kind load docker-image <image>... --name <cluster> [|| ...]`, with
#     literal image names, since any other form can hide an image.
#
# Usage: scripts/check-stack-images.sh [repo dir]   (default: this repository)
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${HERE}/lib/stack-images.sh"
DIR="${1:-${HERE}/..}"
command -v jq >/dev/null || { echo "check-stack-images: jq is required" >&2; exit 1; }

compose="$(cd "$DIR" && docker compose config --format json)" || { echo "check-stack-images: docker compose config failed in ${DIR}" >&2; exit 1; }
compose_all="$(cd "$DIR" && docker compose --profile '*' config --format json)" || { echo "check-stack-images: docker compose --profile '*' config failed in ${DIR}" >&2; exit 1; }
local_def="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$DIR" stack chart)" || { echo "check-stack-images: docker buildx bake --print stack chart failed in ${DIR}" >&2; exit 1; }
tests_def="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$DIR" container-tests)" || { echo "check-stack-images: docker buildx bake --print container-tests failed in ${DIR}" >&2; exit 1; }
provision_def="$(STACK_REGISTRY='' STACK_TAG='' STACK_CACHE='' stack_print "$DIR" provision)" || { echo "check-stack-images: docker buildx bake --print provision failed in ${DIR}" >&2; exit 1; }
remote_def="$(STACK_REGISTRY=registry.example/ci STACK_TAG=t1 STACK_CACHE=registry.example/cache stack_print "$DIR" e2e)" || { echo "check-stack-images: docker buildx bake --print e2e failed in ${DIR}" >&2; exit 1; }

remote_tests_def="$(STACK_REGISTRY=registry.example/ci STACK_TAG=t1 STACK_CACHE=registry.example/cache stack_print "$DIR" container-tests)" || { echo "check-stack-images: docker buildx bake --print container-tests failed in ${DIR}" >&2; exit 1; }

[ -f "$DIR/scripts/lib/registry.sh" ] || { echo "check-stack-images: ${DIR} has no scripts/lib/registry.sh" >&2; exit 1; }
# shellcheck disable=SC2086 # CONTINUO_JOB_IMAGES is a list of image names.
registry_images="$( (source "$DIR/scripts/lib/registry.sh" \
  && printf '%s\n' $CONTINUO_JOB_IMAGES "$PY_FIXTURE_IMAGE" "$PY_MISMATCH_IMAGE" "$NAMED_USER_IMAGE") \
  | jq -R . | jq -s .)" || { echo "check-stack-images: could not read the image names of scripts/lib/registry.sh" >&2; exit 1; }

# published: one JSON object per image deploy.yml publishes, with its target
# (stack_chart_target), its Dockerfile and its folder. It fails when the
# matrix's include list holds no image or a line it cannot read.
published() {
  local deploy="$DIR/.github/workflows/deploy.yml" include rows
  [ -f "$deploy" ] || { echo "check-stack-images: ${DIR} has no .github/workflows/deploy.yml, which names the images a release publishes" >&2; return 1; }
  include="$(awk '/include: \[/ { on = 1; sub(/^.*include: \[/, "") } on && /^[[:space:]]*\],?[[:space:]]*$/ { exit } on && NF' "$deploy")"
  rows="$(sed -nE 's/^ *\{image: "([^"]+)", changed: [^,]+, dockerfile: "([^"]+)", context: "([^"]+)"\},?$/\1|\2|\3/p' <<<"$include")"
  if [ -z "$rows" ] || [ "$(grep -c . <<<"$rows")" -ne "$(grep -c . <<<"$include")" ]; then
    echo "check-stack-images: could not read every image of the build-publish matrix in ${deploy}; write each on its own line as: {image: \"<name>\", changed: <flag>, dockerfile: \"<path>\", context: \"<path>\"}" >&2
    return 1
  fi
  while IFS='|' read -r name dockerfile context; do
    jq -n --arg n "$name" --arg t "$(stack_chart_target "$name")" --arg d "$dockerfile" --arg c "$context" \
      '{name: $n, target: $t, dockerfile: $d, context: $c}'
  done <<<"$rows"
}
published_images="$(published)" && published_images="$(jq -s . <<<"$published_images")" || exit 1

# kind_loads <script>: one JSON string per image <script> loads into kind,
# "!<line number>" for a line that loads images in another form than
#   kind load docker-image <image>... --name <cluster> [|| ... | && ...]
# with each image a literal name that starts with a letter or a digit, and the
# cluster a literal name or one variable ("${VARIABLE}", $VARIABLE), and an
# optional trailing comment, or "missing" when <script> does not exist. A shell line can hide an image in many ways (a variable, an
# option, a continued line, a command before or after it), so every line that
# runs kind with `load` later on it (both as whole words, outside quotes and
# comments or inside a command substitution), other than a comment line, must
# have that one form, and its tail must not run kind again.
kind_loads() {
  if [ ! -f "$DIR/$1" ]; then
    jq -n '"missing"'
    return
  fi
  awk '
    # unquoted: text with every quoted string and any trailing comment
    # emptied, so a message or a comment that mentions kind runs nothing.
    function unquoted(text) {
      gsub(/"[^"]*"/, "\"\"", text)
      gsub(/\047[^\047]*\047/, "\047\047", text)
      sub(/(^|[[:space:]])#.*$/, "", text)
      return text
    }
    # kind_and_load: whether text holds kind and then load, as whole words.
    function kind_and_load(text) {
      return text ~ /(^|[^[:alnum:]_.\/-])kind[[:space:]]/ && text ~ /(^|[^[:alnum:]_])load([^[:alnum:]_]|$)/
    }
    # runs_kind: whether text runs kind with load later on it: outside quotes
    # and comments, or inside a command substitution, $(...) or `...`, which
    # bash runs inside double quotes too.
    function runs_kind(text,    rest) {
      if (kind_and_load(unquoted(text))) return 1
      rest = text
      while (match(rest, /\$\([^)]*\)|`[^`]*`/)) {
        if (kind_and_load(substr(rest, RSTART, RLENGTH))) return 1
        rest = substr(rest, RSTART + RLENGTH)
      }
      return 0
    }
    /^[[:space:]]*#/ || !runs_kind($0) { next }
    /^[[:space:]]*kind load docker-image( [A-Za-z0-9][A-Za-z0-9._\/:@-]*)+ --name ([A-Za-z0-9._-]+|"?\$\{?[A-Z_]+\}?"?)( (\|\||&&) .*|[[:space:]]+#.*)?$/ {
      # The tail is what follows the first --name and its value.
      tail = substr($0, index($0, " --name ") + 8)
      sub(/^[^ ]+/, "", tail)
      if (!runs_kind(tail)) {
        for (i = 1; $i != "docker-image"; i++) {}
        for (j = i + 1; $j != "--name"; j++) print $j
        next
      }
    }
    { print "!" NR }' "$DIR/$1" | jq -R .
}
setup_loads="$(kind_loads scripts/setup.sh | jq -s .)" &&
  provision_loads="$(kind_loads tests/e2e/provision-k8s-test-env.sh | jq -s .)" ||
  { echo "check-stack-images: could not read the kind load lines of the setup scripts" >&2; exit 1; }

violations="$(jq -nr --argjson c "$compose" --argjson ca "$compose_all" --argjson l "$local_def" --argjson r "$remote_def" --argjson reg "$registry_images" --argjson p "$provision_def" \
  --argjson published "$published_images" \
  --argjson lt "$tests_def" --argjson rt "$remote_tests_def" \
  --argjson setup_loads "$setup_loads" --argjson provision_loads "$provision_loads" '
  # The targets of a group, its nested groups expanded.
  def members($def; $g): [$def.group[$g].targets[] | if $def.group[.] then members($def; .)[] else . end];
  # A violation for an image (.) that $script loads into kind and that no
  # target of $group builds, given the local tags $built of that group.
  def kind_load($script; $group; $built):
    . as $img
    | if . == "missing" then "\($script) is missing, so the images it loads into kind cannot be checked"
      elif startswith("!") then "\($script):\(.[1:]) loads images into kind in a form this guard cannot read; write it as: kind load docker-image <image>... --name <cluster> [|| ...]"
      elif any($built[]; . == $img) then empty
      else "\($script) loads \(.) into kind, but no target of the \($group) group of docker-bake.hcl builds it" end;
  # A violation for each target of $targets whose local tag is not the image
  # name compose gives the service of its name, of any profile.
  def compose_name($targets; $def):
    $ca.services | to_entries[] | select(.value.build) | .key as $s
    | select(any($targets[]; . == $s))
    | (.value.image // "\($ca.name)-\($s)") as $want
    | ($def.target[$s].tags // [])[0] as $got
    | select(($got // "" | sub(":latest$"; "")) != ($want | sub(":latest$"; "")))
    | "target \($s) is tagged \($got) locally, but compose names its image \($want)";
  # A violation for each target of $targets whose registry tag, cache or label
  # does not follow its name.
  def registry($targets; $def):
    $targets[] | . as $t | $def.target[$t] as $d
    | ( (select(($d.tags // []) != ["registry.example/ci:\($t)-t1"])
          | "target \($t) is tagged \($d.tags // []) in the registry, want [registry.example/ci:\($t)-t1]"),
        (select(([$d["cache-from"][]? | select(.type == "registry" and .ref == "registry.example/cache:\($t)")] | length) != 1)
          | "target \($t) does not read the registry cache registry.example/cache:\($t)"),
        (select(($d.labels // {})["org.continuo.ci-run"] != "t1")
          | "target \($t) is not labelled org.continuo.ci-run=<tag> in the registry, so two runs could push one image version"),
        (select(([$d["cache-to"][]? | select(.type == "registry" and .ref == "registry.example/cache:\($t)" and .mode == "max")] | length) != 1)
          | "target \($t) does not write the registry cache registry.example/cache:\($t) with mode=max"),
        ($d["cache-to"][]? | select(.["ignore-error"] != "true")
          | "target \($t) writes its cache without ignore-error=true, so a cache the registry refuses fails the build") );
  members($r; "e2e") as $e2e
  | members($lt; "container-tests") as $tests
  | members($l; "stack") as $stack
  | members($l; "chart") as $chart
  | ($c.services | to_entries | map(select(.value.build))) as $builds
  | (
      # Every compose build service is pulled with the e2e group.
      ($builds[] | .key as $s | select(any($e2e[]; . == $s) | not) | $s
        | "compose builds \(.) but the e2e group of docker-bake.hcl has no target \(.)"),
      # The stack group holds the e2e group.
      ($e2e[] as $t | select(any($stack[]; . == $t) | not) | $t
        | "target \(.) is in the e2e group but not in the stack group"),
      # The chart group is the images deploy.yml publishes, built the same way,
      # and ci-sharded pushes them with the e2e group.
      ($published[] | . as $img | .target as $t | $l.target[$t] as $d
        | if any($chart[]; . == $t) | not then
            "deploy.yml publishes continuo-\($img.name), but the chart group of docker-bake.hcl has no target \($t)"
          else
            ((if $d.context == "." then "" else "\($d.context)/" end) + $d.dockerfile) as $file
            | (select($file != $img.dockerfile or $d.context != $img.context)
                | "target \($t) builds \($file) in \($d.context), but deploy.yml publishes continuo-\($img.name) from \($img.dockerfile) in \($img.context)"),
              (select($d.target != null)
                | "target \($t) stops at the stage \($d.target), but deploy.yml builds the last one"),
              ([($d.args // {}) | keys[] | select(. != "BASE_IMAGE")] | select(length > 0)
                | "target \($t) sets the build arguments \(join(", ")), which deploy.yml does not pass")
          end),
      ($chart[] as $t | select(any($published[]; .target == $t) | not) | $t
        | "target \(.) is in the chart group, but deploy.yml publishes no image it builds"),
      ($chart[] as $t | select(any($e2e[]; . == $t) | not) | $t
        | "target \(.) is in the chart group but not in the e2e group, which ci-sharded pushes"),
      # One local tag per target.
      ($stack[] | . as $t | ($l.target[$t].tags // []) | select(length != 1)
        | "target \($t) has \(length) local tags, want one: \(.)"),
      # Every service of the profile container-tests is pulled with its group.
      ($ca.services | to_entries[]
        | select(.value.build and any((.value.profiles // [])[]; . == "container-tests")) | .key as $s
        | select(any($tests[]; . == $s) | not)
        | "compose builds \($s) but the container-tests group of docker-bake.hcl has no target \($s)"),
      # A target named after a compose build service is the image of that
      # service, under the name compose gives it.
      compose_name($stack; $l), compose_name($tests; $lt),
      # Every image scripts/lib/registry.sh pushes to the local registry is
      # one the e2e group builds.
      ([$e2e[] | ($l.target[.].tags // [])[0]] as $built
        | $reg[] | select(. != "") | . as $img | select(any($built[]; . == $img) | not)
        | "scripts/lib/registry.sh pushes \($img), but no target of the e2e group builds it"),
      # ... and one tests/e2e/provision-k8s-test-env.sh builds.
      ([members($p; "provision")[] | ($p.target[.].tags // [])[0]] as $built
        | $reg[] | select(. != "") | . as $img | select(any($built[]; . == $img) | not)
        | "scripts/lib/registry.sh pushes \($img), but no target of the provision group builds it"),
      # Every image scripts/setup.sh loads into kind is one the e2e group
      # builds, and every one tests/e2e/provision-k8s-test-env.sh loads is
      # one the provision group builds.
      ([$e2e[] | ($l.target[.].tags // [])[0]] as $built
        | $setup_loads[] | kind_load("scripts/setup.sh"; "e2e"; $built)),
      ([members($p; "provision")[] | ($p.target[.].tags // [])[0]] as $built
        | $provision_loads[] | kind_load("tests/e2e/provision-k8s-test-env.sh"; "provision"; $built)),
      # No two targets share a local tag.
      ([$stack[] | . as $t | {t: $t, tag: (($l.target[$t].tags // [])[0] // "" | sub(":latest$"; ""))}]
        | map(select(.tag != "")) | group_by(.tag)[] | select(length > 1)
        | "targets \(map(.t) | join(", ")) share the local tag \(.[0].tag)"),
      # The registry tag and cache follow the target name.
      registry($e2e; $r), registry($tests; $rt)
    )')" || { echo "check-stack-images: could not read the bake definition" >&2; exit 1; }

if [ -n "$violations" ]; then
  while IFS= read -r v; do echo "STACK IMAGES VIOLATION: ${v}" >&2; done <<<"$violations"
  exit 1
fi
echo "Stack images OK: docker-bake.hcl builds every image docker-compose.yml builds and every image deploy.yml publishes"
