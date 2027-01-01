#!/usr/bin/env bash
# The local image registry kind pulls from, in local development and e2e.
#
# kind gets every image a Job runs from this registry, so each image has the
# digest the registry gives it and a Job can name it `image@sha256:…`. The
# registry is a container on the `kind` Docker network, published on the host
# at REGISTRY_BIND_IP:5001, where `docker push` and curl reach it (Docker
# accepts plain HTTP from a registry on a loopback address). Each kind node's
# containerd sends localhost:5001 to the container by name (a hosts.toml under
# /etc/containerd/certs.d, which kind's node images read), so every image is
# named localhost:5001/<repository>, on the host and in kind.
#
# Source it after scripts/lib/common.sh. It sources warehouse-engine.sh: the
# validation image is the one of the stack's warehouse engine. scripts/setup.sh and
# tests/e2e/provision-k8s-test-env.sh call registry_start,
# registry_attach_cluster, push_job_images, registry_pull_on_cluster and
# registry_compose_env, in that order.

# WAREHOUSE_ENGINE.
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/warehouse-engine.sh"

REGISTRY_CONTAINER="continuo-registry"
REGISTRY_IMAGE="registry:3.1.2"
REGISTRY_PORT=5001
# The registry's name in every image reference: execution-controller's
# settings, the record push_job_images writes and each kind node's hosts.toml.
REGISTRY_HOST="localhost:${REGISTRY_PORT}"
# The host address the registry is published on, so only this machine reaches
# it.
REGISTRY_BIND_IP="127.0.0.1"

# The python e2e fixture images (tests/e2e/fixtures/py-probe), which
# scripts/setup.sh and tests/e2e/provision-k8s-test-env.sh build. The e2e
# posts the reference push_job_images records for each as a release's
# image_tag. The mismatch target adds a node whose baked contract differs from
# the one its release carries, so the runtime harness refuses to start it.
PY_FIXTURE_IMAGE="continuo-e2e-py-probe:latest"
PY_MISMATCH_IMAGE="continuo-e2e-py-probe:mismatch"
# An image whose user is a name, not a number (tests/e2e/fixtures/named-user,
# built on continuo-dbt): the named-user e2e test posts its recorded reference
# as a python node's image_tag and expects every attempt to fail image_user.
NAMED_USER_IMAGE="continuo-e2e-named-user:latest"
# The seed check e2e fixture images (tests/e2e/fixtures/seed-check), service-1
# images whose seeds a release check's seed check refuses, which
# push_job_images pushes under their own names, like the dbt project images.
SEED_CHECK_IMAGES="service-1:seed-defects service-1:seed-own-load"
# continuo's own images a Job runs, by their local tags (docker-bake.hcl builds
# them; scripts/check-stack-images.sh holds these names to it): continuo-dbt's,
# s3-sidecar's and the worker's own, which the stage steps of its Jobs and its
# start-up checks run. push_job_images pushes each under the name continuo
# publishes it at (continuo_job_image_target).
CONTINUO_JOB_IMAGES="continuo-dbt:latest s3-sidecar:latest continuo-worker:latest"
# The repository continuo publishes its images under. The registry keeps
# continuo's own images by their published names behind localhost:5001, as a
# mirror of them would, which is where the chart continuo-worker names them
# with global.imageRegistry localhost:5001 and global.imageRepositoryPrefix
# ghcr.io/carolsimone (tests/e2e/deploy-worker.sh).
CONTINUO_IMAGE_REPOSITORY=ghcr.io/carolsimone
# The validation image of the stack's warehouse engine, published by
# continuo-python-runtime, pulled and pushed by push_job_images under its own
# name.
VALIDATION_IMAGE_REF="ghcr.io/carolsimone/continuo-python-runtime-${WAREHOUSE_ENGINE}:v0.29.0"

# The manifest types a pushed image can have: an index (a containerd image
# store pushes one) or a single manifest, in the OCI or the Docker format. The
# registry answers a HEAD that accepts them all with the stored manifest's
# digest.
REGISTRY_MANIFEST_ACCEPT="application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json"

# continuo_job_image_target prints the name a local image of
# CONTINUO_JOB_IMAGES is pushed under: <CONTINUO_IMAGE_REPOSITORY>/continuo-<name>:<tag>,
# so s3-sidecar:latest goes to ghcr.io/carolsimone/continuo-s3-sidecar:latest,
# as continuo publishes it.
continuo_job_image_target(){
  local name=${1%:*} tag=${1##*:}
  echo "${CONTINUO_IMAGE_REPOSITORY}/continuo-${name#continuo-}:${tag}"
}

# registry_curl runs curl against the registry with any proxy of the shell
# left out, since the registry is on this machine.
registry_curl(){ curl --noproxy '*' -sS "$@"; }

# registry_start starts the registry, or keeps the one already running, and
# puts it on the kind network, then waits until it answers. With `fresh` it
# first removes the registry and its storage, so it starts empty. A container
# of the registry's name that runs another image or is not published on
# REGISTRY_BIND_IP:5001 is removed and run again, since a push would not reach
# it.
# The kind network must exist: create the cluster first.
registry_start(){
  local fresh=${1:-} state shape
  if [ "$fresh" = "fresh" ]; then
    docker rm -f -v "$REGISTRY_CONTAINER" >/dev/null 2>&1 || true
  fi
  shape="$(docker inspect -f '{{.Config.Image}} {{range (index .HostConfig.PortBindings "5000/tcp")}}{{.HostIp}}:{{.HostPort}}{{end}}' \
    "$REGISTRY_CONTAINER" 2>/dev/null)" || shape=""
  if [ -n "$shape" ] && [ "$shape" != "${REGISTRY_IMAGE} ${REGISTRY_BIND_IP}:${REGISTRY_PORT}" ]; then
    log_warn "registry_start: ${REGISTRY_CONTAINER} is '${shape}', not '${REGISTRY_IMAGE} ${REGISTRY_BIND_IP}:${REGISTRY_PORT}'; running it again"
    docker rm -f -v "$REGISTRY_CONTAINER" >/dev/null 2>&1 || true
  fi
  state="$(docker inspect -f '{{.State.Running}}' "$REGISTRY_CONTAINER" 2>/dev/null)" || state=""
  case "$state" in
    true) ;;
    false) docker start "$REGISTRY_CONTAINER" >/dev/null || {
      log_error "registry_start: could not start the stopped ${REGISTRY_CONTAINER}"; return 1; } ;;
    *) docker run -d --restart=always --name "$REGISTRY_CONTAINER" \
         -p "${REGISTRY_BIND_IP}:${REGISTRY_PORT}:5000" "$REGISTRY_IMAGE" >/dev/null || {
      log_error "registry_start: could not run ${REGISTRY_IMAGE} as ${REGISTRY_CONTAINER} on ${REGISTRY_BIND_IP}:${REGISTRY_PORT}"; return 1; } ;;
  esac
  if [ -z "$(docker inspect -f '{{if index .NetworkSettings.Networks "kind"}}kind{{end}}' "$REGISTRY_CONTAINER")" ]; then
    docker network connect kind "$REGISTRY_CONTAINER" || {
      log_error "registry_start: could not put ${REGISTRY_CONTAINER} on the kind network (create the kind cluster first)"; return 1; }
  fi
  for _ in $(seq 1 30); do
    registry_curl -f -o /dev/null "http://${REGISTRY_HOST}/v2/" 2>/dev/null && {
      log_info "registry ${REGISTRY_CONTAINER} answers on ${REGISTRY_HOST}"; return 0; }
    sleep 1
  done
  log_error "registry_start: ${REGISTRY_CONTAINER} does not answer on http://${REGISTRY_HOST}/v2/ after 30s"
  return 1
}

# REGISTRY_HOSTS_DIR is the folder of containerd hosts files each kind node
# reads; registry_attach_cluster writes localhost:5001's file there.
REGISTRY_HOSTS_DIR="/etc/containerd/certs.d"

# registry_enable_hosts_dir makes a kind node's containerd read
# REGISTRY_HOSTS_DIR. containerd 2.2 and later read it when the CRI plugin's
# config_path is empty, which is what kind's node images leave it; containerd
# 2.1 reads no hosts folder then. So a node whose
# effective config does not name the folder gets the CRI plugin's registry
# table, with config_path set to it, at the end of its config file, in the
# key its config version uses, and containerd restarts to read it (running
# containers keep running). A config that already declares that table, in
# either quote style, is refused rather than changed: a second table would stop
# containerd. The config file is copied first, and put back (with containerd
# restarted again) when containerd does not come back reading the folder.
registry_enable_hosts_dir(){
  local node=$1 config version table answering backup=/etc/containerd/config.toml.before-registry _
  if registry_cri_reads_hosts_dir "$node"; then
    return 0
  fi
  config="$(docker exec "$node" cat /etc/containerd/config.toml)" || {
    log_error "registry_enable_hosts_dir: could not read /etc/containerd/config.toml on ${node}"; return 1; }
  version="$(printf '%s\n' "$config" | sed -nE 's/^version[[:space:]]*=[[:space:]]*([0-9]+).*/\1/p' | head -1)"
  case "$version" in
    2) table='plugins."io.containerd.grpc.v1.cri".registry' ;;
    3) table="plugins.'io.containerd.cri.v1.images'.registry" ;;
    *) log_error "registry_enable_hosts_dir: ${node}'s containerd config has version '${version}', not 2 or 3"; return 1 ;;
  esac
  # TOML names one key whether it is written with ' or ", so both are compared
  # as ".
  if printf '%s\n' "$config" | tr -d '[:blank:]' | tr "'" '"' | grep -qF "[${table//\'/\"}]"; then
    log_error "registry_enable_hosts_dir: ${node}'s containerd config already declares [${table}]: set its config_path to \"${REGISTRY_HOSTS_DIR}\""
    return 1
  fi
  docker exec "$node" cp /etc/containerd/config.toml "$backup" || {
    log_error "registry_enable_hosts_dir: could not copy /etc/containerd/config.toml to ${backup} on ${node}"; return 1; }
  printf '\n[%s]\n  config_path = "%s"\n' "$table" "$REGISTRY_HOSTS_DIR" |
    docker exec -i "$node" sh -c 'cat >> /etc/containerd/config.toml' &&
    docker exec "$node" systemctl restart containerd || {
    log_error "registry_enable_hosts_dir: could not set config_path on ${node} and restart its containerd"
    registry_restore_containerd_config "$node" "$backup"
    return 1; }
  # `containerd config dump` reads the config file, not the running daemon, so
  # it cannot tell whether containerd came back: crictl, which asks the
  # daemon, must answer first.
  answering=""
  for _ in $(seq 1 30); do
    if docker exec "$node" crictl info >/dev/null 2>&1; then
      answering=1
      break
    fi
    sleep 1
  done
  if [ -z "$answering" ]; then
    log_error "registry_enable_hosts_dir: ${node}'s containerd does not answer 30s after its restart"
    registry_restore_containerd_config "$node" "$backup"
    return 1
  fi
  if ! registry_cri_reads_hosts_dir "$node"; then
    log_error "registry_enable_hosts_dir: ${node}'s containerd still reads no hosts folder after its restart"
    registry_restore_containerd_config "$node" "$backup"
    return 1
  fi
  log_info "${node}'s containerd reads ${REGISTRY_HOSTS_DIR}"
}

# registry_cri_reads_hosts_dir succeeds when the CRI plugin's registry table
# of a kind node's effective containerd config sets config_path to
# REGISTRY_HOSTS_DIR. Only that table counts: another plugin's config_path
# (the transfer plugin has one) does not make the CRI plugin read the folder.
registry_cri_reads_hosts_dir(){
  docker exec "$1" containerd config dump 2>/dev/null | awk -v dir="$REGISTRY_HOSTS_DIR" '
    /^[[:space:]]*\[/ {
      header = $0; gsub(/[[:space:]]/, "", header); gsub(/\047/, "\"", header)
      cri = (header == "[plugins.\"io.containerd.cri.v1.images\".registry]" ||
             header == "[plugins.\"io.containerd.grpc.v1.cri\".registry]")
      next
    }
    cri && $1 == "config_path" {
      value = $0; sub(/^[^=]*=[[:space:]]*/, "", value); gsub(/[\047"[:space:]]/, "", value)
      if (value == dir) found = 1
    }
    END { exit !found }'
}

# registry_restore_containerd_config puts back the containerd config file
# registry_enable_hosts_dir copied, and restarts containerd to read it, so a
# failed change does not leave the node with a config containerd refuses.
registry_restore_containerd_config(){
  local node=$1 backup=$2
  if docker exec "$node" cp "$backup" /etc/containerd/config.toml &&
    docker exec "$node" systemctl restart containerd; then
    log_warn "registry_enable_hosts_dir: put back ${node}'s /etc/containerd/config.toml and restarted its containerd"
  else
    log_error "registry_enable_hosts_dir: could not put back ${node}'s /etc/containerd/config.toml from ${backup}"
  fi
}

# registry_attach_cluster makes every node of the kind cluster pull images
# named localhost:5001/… from the registry container: each node reads the
# hosts folder (registry_enable_hosts_dir) and gets localhost:5001's hosts
# file, which containerd reads on each pull.
registry_attach_cluster(){
  local cluster=$1 dir="${REGISTRY_HOSTS_DIR}/${REGISTRY_HOST}" nodes node
  nodes="$(kind get nodes --name "$cluster")" || nodes=""
  if [ -z "$nodes" ]; then
    log_error "registry_attach_cluster: kind cluster '${cluster}' has no nodes"
    return 1
  fi
  for node in $nodes; do
    registry_enable_hosts_dir "$node" || return 1
    if ! docker exec "$node" mkdir -p "$dir" ||
      ! printf '[host."http://%s:5000"]\n' "$REGISTRY_CONTAINER" |
        docker exec -i "$node" cp /dev/stdin "${dir}/hosts.toml"; then
      log_error "registry_attach_cluster: could not write ${dir}/hosts.toml on ${node}"
      return 1
    fi
  done
  log_info "kind cluster '${cluster}' pulls ${REGISTRY_HOST} from ${REGISTRY_CONTAINER}"
}

# registry_host_platform prints the Docker platform of this machine.
registry_host_platform(){
  local machine
  machine="$(uname -m)"
  case "$machine" in
    x86_64|amd64) echo "linux/amd64" ;;
    aarch64|arm64) echo "linux/arm64" ;;
    *) log_error "registry: unsupported host architecture '${machine}'"; return 1 ;;
  esac
}

# registry_digest prints the digest the registry holds for repository:tag.
registry_digest(){
  local repository=$1 tag=$2 digest
  digest="$(registry_curl -I -H "Accept: ${REGISTRY_MANIFEST_ACCEPT}" \
      "http://${REGISTRY_HOST}/v2/${repository}/manifests/${tag}" 2>/dev/null |
    tr -d '\r' | awk 'tolower($1) == "docker-content-digest:" { print $2 }')"
  [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || return 1
  echo "$digest"
}

# registry_push pushes a local image to the registry, under target
# (repository:tag, the source's own name by default), and appends one line to
# the record file: the source image, the image by tag and the image by digest.
#
# The digest comes from the registry, never from `docker image inspect`: after
# a containerd image store pushes a pulled multi-platform image, which holds
# the blobs of the host's platform only, Docker pushes that platform's
# manifest but records the index's digest, which the registry does not hold.
# A Docker that refuses that push outright gets one more try with
# `--platform`, which pushes the host platform's manifest.
#
# The image is tagged and pushed with its registry name,
# localhost:5001/<target>, which the tests run it by.
registry_push(){
  local record=$1 source=$2 target=${3:-$2} ref platform digest
  ref="${REGISTRY_HOST}/${target}"
  docker tag "$source" "$ref" || {
    log_error "registry_push: could not tag ${source} as ${ref}"; return 1; }
  if ! docker push "$ref"; then
    platform="$(registry_host_platform)" || return 1
    log_warn "registry_push: 'docker push ${ref}' failed; trying the ${platform} manifest alone"
    docker push --platform "$platform" "$ref" || {
      log_error "registry_push: could not push ${ref}, with or without --platform ${platform} (a containerd image store needs Docker 28.0 or later for --platform)"
      return 1; }
  fi
  digest="$(registry_digest "${target%:*}" "${target##*:}")" || {
    log_error "registry_push: the registry names no digest for ${ref}"; return 1; }
  echo "${source} ${ref} ${REGISTRY_HOST}/${target%:*}@${digest}" >>"$record"
}

# push_job_images pushes every image a Job of the e2e runs in kind and writes
# the record file that tests and CI read: the given dbt project images, the
# seed check fixture images, the validation image, which is pulled first,
# continuo's own images (continuo-dbt, s3-sidecar and the worker's, each under
# the name continuo publishes it at) and the python
# fixture images (py-probe's two
# targets and the named-user image). The fixture images
# get a tag of their content, because execution-controller starts a python
# node's image with pull policy IfNotPresent, and a kind node that kept an
# older image under a reused tag would run it. The record is written only
# once every image is in it; the earlier record is removed at once.
push_job_images(){
  local record=$1 tmp image source id
  shift
  rm -f "$record"
  tmp="${record}.tmp"
  printf '%s\n' \
    "# Each image a Job runs in kind, as scripts/lib/registry.sh pushed it to ${REGISTRY_HOST}." \
    "# <source image> <image by tag> <image by digest>" >"$tmp" || {
    log_error "push_job_images: could not write ${tmp}"; rm -f "$tmp"; return 1; }
  docker pull "$VALIDATION_IMAGE_REF" || {
    log_error "push_job_images: could not pull ${VALIDATION_IMAGE_REF}"; rm -f "$tmp"; return 1; }
  # shellcheck disable=SC2086 # SEED_CHECK_IMAGES is a list of image names.
  for image in "$@" $SEED_CHECK_IMAGES "$VALIDATION_IMAGE_REF"; do
    registry_push "$tmp" "$image" || { rm -f "$tmp"; return 1; }
  done
  # shellcheck disable=SC2086 # CONTINUO_JOB_IMAGES is a list of image names.
  for image in $CONTINUO_JOB_IMAGES; do
    registry_push "$tmp" "$image" "$(continuo_job_image_target "$image")" || { rm -f "$tmp"; return 1; }
  done
  for source in "$PY_FIXTURE_IMAGE" "$PY_MISMATCH_IMAGE" "$NAMED_USER_IMAGE"; do
    id="$(docker image inspect --format '{{.Id}}' "$source")" || {
      log_error "push_job_images: no local image ${source}"; rm -f "$tmp"; return 1; }
    id="${id#sha256:}"
    registry_push "$tmp" "$source" "${source%:*}:${id:0:12}" || { rm -f "$tmp"; return 1; }
  done
  mv "$tmp" "$record" || {
    log_error "push_job_images: could not move ${tmp} to ${record}"; rm -f "$tmp"; return 1; }
  log_info "recorded the digest of every Job image in ${record}"
}

# registry_pull_on_cluster pulls every image the record names, by tag and from
# the registry, onto each node of the kind cluster. A Job's pod must start a
# container within the start timeout (JOB_START_TIMEOUT_SECONDS, 60 s in the
# e2e), and pulling and unpacking an image of several hundred MB on a cold node
# can take most of it; pulled here, the pod's own pull only checks the tag.
registry_pull_on_cluster(){
  local cluster=$1 record=$2 nodes node source ref
  [ -r "$record" ] || {
    log_error "registry_pull_on_cluster: cannot read ${record}"; return 1; }
  nodes="$(kind get nodes --name "$cluster")" || nodes=""
  if [ -z "$nodes" ]; then
    log_error "registry_pull_on_cluster: kind cluster '${cluster}' has no nodes"
    return 1
  fi
  for node in $nodes; do
    while read -r source ref _; do
      case "$source" in ''|'#'*) continue ;; esac
      docker exec "$node" crictl pull "$ref" >/dev/null </dev/null || {
        log_error "registry_pull_on_cluster: ${node} could not pull ${ref} from ${REGISTRY_CONTAINER}"; return 1; }
    done <"$record"
  done
  log_info "kind cluster '${cluster}' holds every image ${record} names"
}

# registry_check_record fails unless the record push_job_images writes is
# there and names at least one image: the sign that scripts/setup.sh or
# tests/e2e/provision-k8s-test-env.sh pushed every Job image to the registry.
registry_check_record(){
  local record=$1
  if ! grep -qE '^[^#[:space:]]' "$record" 2>/dev/null; then
    log_error "${record} names no Job image: run tests/e2e/provision-k8s-test-env.sh (or scripts/setup.sh) once, which starts the local registry, pushes every Job image to it and writes ${record}"
    return 1
  fi
}

# registry_pin_refs copies a manifest from stdin to stdout with every image the
# record names by tag, written in double quotes, replaced by the same image by
# digest. The worker runs only images named by digest, so the manifests of
# execution-controller and the worker, which name continuo's own Job images
# by tag for people to read, are pinned as they are applied. An image the
# record does not name is left as it is. It fails when the record names no
# image.
registry_pin_refs(){
  local record=$1
  registry_check_record "$record" || return 1
  awk 'function swap(s, from, to,   out, i) {
         out = ""
         while ((i = index(s, from)) > 0) { out = out substr(s, 1, i - 1) to; s = substr(s, i + length(from)) }
         return out s
       }
       NR == FNR { if ($0 !~ /^#/ && NF == 3) { n++; from[n] = "\"" $2 "\""; to[n] = "\"" $3 "\"" } next }
       { for (k = 1; k <= n; k++) $0 = swap($0, from[k], to[k]); print }' "$record" -
}

# registry_env_refs writes, for each KEY=<image by tag> it is given, the line
# KEY=<that image by digest> into the env file docker compose reads, in place
# of the key's earlier line, and keeps every other line and the file's mode.
# It builds the new file in $TMPDIR, outside the repository, since the env
# file holds secrets. It changes nothing and fails when the record does not
# name one of the images or the env file cannot be read.
registry_env_refs(){
  local record=$1 env_file=$2 pair key ref digest lines="" tmp keys=()
  shift 2
  [ "$#" -gt 0 ] || { log_error "registry_env_refs: no KEY=<image by tag> given"; return 1; }
  registry_check_record "$record" || return 1
  for pair in "$@"; do
    key="${pair%%=*}" ref="${pair#*=}"
    digest="$(awk -v ref="$ref" '$0 !~ /^#/ && NF == 3 && $2 == ref { print $3; exit }' "$record")"
    if [ -z "$digest" ]; then
      log_error "registry_env_refs: ${record} does not name ${ref}"
      return 1
    fi
    keys+=("$key")
    lines+="${key}=${digest}"$'\n'
  done
  if [ -e "$env_file" ] && [ ! -r "$env_file" ]; then
    log_error "registry_env_refs: could not read ${env_file}"
    return 1
  fi
  tmp="$(mktemp "${TMPDIR:-/tmp}/registry-env.XXXXXX")" || {
    log_error "registry_env_refs: could not make a temporary file"; return 1; }
  if ! (
    if [ -f "$env_file" ]; then
      awk -v keys="${keys[*]}" 'BEGIN { n = split(keys, k, " "); for (i = 1; i <= n; i++) drop[k[i] "="] = 1 }
        { for (d in drop) if (index($0, d) == 1) next; print }' "$env_file" || exit 1
    fi
    printf '%s' "$lines"
  ) >"$tmp" || ! cp "$tmp" "$env_file"; then
    log_error "registry_env_refs: could not write ${env_file}"
    rm -f "$tmp"
    return 1
  fi
  rm -f "$tmp"
  log_info "${env_file} names continuo's own Job images by digest"
}

# registry_compose_env writes into the env file docker compose reads the keys
# docker-compose.yml names continuo's own Job images by, each as the image the
# record names by digest, so the worker compose runs, which runs only images
# named by digest, accepts them, and the worker's admission policy admits the
# Jobs whose stage steps run the worker's own image (WORKER_IMAGE). Every
# script that pushes the Job images and rewrites the record calls it.
registry_compose_env(){
  registry_env_refs "$1" "$2" \
    S3_SIDECAR_IMAGE_BY_DIGEST="${REGISTRY_HOST}/$(continuo_job_image_target s3-sidecar:latest)" \
    CONTINUO_DBT_IMAGE_BY_DIGEST="${REGISTRY_HOST}/$(continuo_job_image_target continuo-dbt:latest)" \
    VALIDATION_IMAGE_BY_DIGEST="${REGISTRY_HOST}/${VALIDATION_IMAGE_REF}" \
    WORKER_IMAGE_BY_DIGEST="${REGISTRY_HOST}/$(continuo_job_image_target continuo-worker:latest)"
}

