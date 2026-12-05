# shellcheck shell=bash
# The images a continuo release publishes and pins, read from one place each.
# retag-images.sh, pin-image-digests.sh, check-chart-digests.sh and their tests
# source this file.

RELEASE_SCRIPTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# continuo_images prints the name of each image continuo builds and every
# release publishes (ghcr.io/<owner>/continuo-<name>), one per line, from
# continuo-images.txt.
continuo_images(){
  grep -vE '^[[:space:]]*(#|$)' "${RELEASE_SCRIPTS_DIR}/continuo-images.txt"
}

# supported_engines CHART prints each warehouse engine the chart supports, one
# per line, from the chart's own list (`$supported := list ...` in
# templates/_helpers.tpl). It fails when the chart has no such list.
supported_engines(){
  local engines
  engines="$(grep -oE '\$supported := list( "[a-z0-9-]+")+' "$1/templates/_helpers.tpl" | grep -oE '"[a-z0-9-]+"' | tr -d '"')"
  if [ -z "$engines" ]; then
    echo "ERROR: no supported engine list (\$supported := list ...) in $1/templates/_helpers.tpl" >&2
    return 1
  fi
  printf '%s\n' "$engines"
}

# default_runtime_tag CHART prints the tag of the validation runtime image the
# chart names with its default values (validation.imageTag), read by rendering
# the chart. It fails when the render names no continuo-python-runtime image.
default_runtime_tag(){
  local tag
  tag="$(helm template continuo "$1" | grep -oE 'continuo-python-runtime-[a-z0-9-]+:[^"@ ]+' | head -1 | cut -d: -f2)"
  if [ -z "$tag" ]; then
    echo "ERROR: the default render of $1 names no continuo-python-runtime image" >&2
    return 1
  fi
  printf '%s\n' "$tag"
}
