# shellcheck shell=bash
# The images a continuo release publishes and pins, read from one place each,
# and the renders of the charts that name them (deploy/continuo and
# deploy/continuo-worker). retag-images.sh, pin-image-digests.sh,
# check-chart-digests.sh and their tests source this file, and so does
# scripts/install-test/load-chart-images.sh.

RELEASE_SCRIPTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# continuo_images prints the name of each image continuo builds and every
# release publishes (ghcr.io/<owner>/continuo-<name>), one per line, from
# continuo-images.txt.
continuo_images(){
  grep -vE '^[[:space:]]*(#|$)' "${RELEASE_SCRIPTS_DIR}/continuo-images.txt"
}

# supported_engines CHART prints each warehouse engine the chart supports, one
# per line, from the chart's own list (`$supported := list ...` in the
# continuo.validation.image helper of the library chart continuo-lib, which
# the chart carries under charts/). It fails when the chart has no such list.
supported_engines(){
  local engines
  engines="$(grep -RhoE --include='*.tpl' '\$supported := list( "[a-z0-9-]+")+' "$1/templates" "$1/charts" 2>/dev/null | grep -oE '"[a-z0-9-]+"' | tr -d '"')"
  if [ -z "$engines" ]; then
    echo "ERROR: no supported engine list (\$supported := list ...) in the templates of $1" >&2
    return 1
  fi
  printf '%s\n' "$engines"
}

# render_chart CHART [ENGINE] renders CHART as `helm install` would with its
# defaults, by the chart's name (Chart.yaml): continuo-worker with its
# example values (values.example.yaml) too, since its own values leave out
# what every install sets. With ENGINE it renders for that warehouse engine,
# with a destination of the Job network policy (networkPolicy.jobs.destinations),
# which a warehouse outside the chart needs, and, for continuo, without the
# warehouse Secret it builds for its bundled Postgres alone
# (validation.createWarehouseSecret).
render_chart(){
  local chart=$1 eng=${2:-} name args=()
  name="$(awk '$1 == "name:" { print $2; exit }' "$chart/Chart.yaml")"
  case "$name" in
    continuo-worker) args+=(-f "$chart/values.example.yaml") ;;
    continuo) ;;
    *) echo "ERROR: render_chart knows no chart named '${name}' ($chart/Chart.yaml)" >&2; return 1 ;;
  esac
  if [ -n "$eng" ]; then
    args+=(--set "validation.engine=${eng}" --set-json 'networkPolicy.jobs.destinations=[{"cidr":"10.0.0.0/8","ports":[443]}]')
    if [ "$name" = continuo ]; then args+=(--set validation.createWarehouseSecret=false); fi
  fi
  helm template continuo "$chart" ${args[@]+"${args[@]}"}
}

# default_runtime_tag CHART prints the tag of the validation runtime image the
# chart names with its default values (validation.imageTag), read by rendering
# the chart. It fails when the render names no continuo-python-runtime image.
default_runtime_tag(){
  local tag
  tag="$(render_chart "$1" | grep -oE 'continuo-python-runtime-[a-z0-9-]+:[^"@ ]+' | head -1 | cut -d: -f2)"
  if [ -z "$tag" ]; then
    echo "ERROR: the default render of $1 names no continuo-python-runtime image" >&2
    return 1
  fi
  printf '%s\n' "$tag"
}
