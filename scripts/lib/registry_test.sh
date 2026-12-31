#!/usr/bin/env bash
# Tests scripts/lib/registry.sh with docker, kind and curl replaced by shell
# functions, so it needs neither Docker nor a kind cluster. Every stub call is
# appended to $CALLS (a file, so a call made inside a command substitution is
# logged too), and the stubs read their answers from the variables below.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${HERE}/common.sh"
# The answers below are the ones of a Postgres stack, whatever engine the
# caller or .env names.
export WAREHOUSE_ENGINE=postgres
source "${HERE}/registry.sh"

fail=0
assert(){ if eval "$2"; then echo "ok - $1"; else echo "NOT OK - $1"; fail=1; fi; }

STUB_DIR="$(mktemp -d "${TMPDIR:-/tmp}/registry-test.XXXXXX")"
trap 'rm -rf "$STUB_DIR"' EXIT
CALLS="${STUB_DIR}/calls"
RECORD="${STUB_DIR}/image-digests"

# Stub answers.
#   REG_STATE      absent | stopped | running: the registry container's state
#   REG_ON_KIND    1 when the registry container is on the kind network
#   REG_SHAPE      the registry container's image and published address
#   REG_READY_RC   exit code of curl's GET of /v2/
#   REG_DIGESTS    1 when the registry answers a manifest HEAD with a digest
#   PUSH_RC        exit code of a plain docker push
#   PLATFORM_PUSH_RC exit code of docker push --platform
#   KIND_NODES     the nodes kind get nodes prints
#   HOSTS_DIR_ON   1 when a node's containerd already reads /etc/containerd/certs.d
#   TRANSFER_DIR_ON 1 when the transfer plugin's config_path names
#                  /etc/containerd/certs.d in a node's effective config
#   RESTART_TAKES  1 when restarting a node's containerd applies its config
#   CONTAINERD_CONFIG the node's /etc/containerd/config.toml
#   CRICTL_RC      exit code of crictl pull on a node
#   CRICTL_INFO_RC exit code of crictl info on a node (0: containerd answers)
reset_stubs(){
  : >"$CALLS"
  rm -f "$RECORD" "${STUB_DIR}"/stdin-* "${STUB_DIR}"/append-* "${STUB_DIR}"/restarted-*
  REG_STATE=running REG_ON_KIND=1 REG_READY_RC=0 REG_DIGESTS=1
  REG_SHAPE="registry:3.1.2 127.0.0.1:5001"
  PUSH_RC=0 PLATFORM_PUSH_RC=0 KIND_NODES="c-control-plane" CRICTL_RC=0 CRICTL_INFO_RC=0
  HOSTS_DIR_ON=1 TRANSFER_DIR_ON=0 RESTART_TAKES=1 CONTAINERD_CONFIG="version = 2"
}

# The digest the registry reports for a manifest: 64 hex characters derived
# from the URL, so each repository and tag gets its own.
digest_of(){ printf 'sha256:%064x' "$(printf '%s' "$1" | cksum | cut -d' ' -f1)"; }

docker(){
  echo "docker $*" >>"$CALLS"
  case "$1" in
    inspect)
      [ "$REG_STATE" = absent ] && return 1
      case "$*" in
        *State.Running*) [ "$REG_STATE" = running ] && echo true || echo false ;;
        *Config.Image*) echo "$REG_SHAPE" ;;
        *Networks*) [ "$REG_ON_KIND" = 1 ] && echo kind ;;
      esac ;;
    image)
      # docker image inspect --format {{.Id}} <ref>
      digest_of "id-${*: -1}" ;;
    exec)
      if [ "$2" = "-i" ]; then
        case "$*" in
          # docker exec -i <node> cp /dev/stdin <hosts.toml>
          *hosts.toml*) cat >"${STUB_DIR}/stdin-$3" ;;
          # docker exec -i <node> sh -c 'cat >> /etc/containerd/config.toml'
          *config.toml*) cat >>"${STUB_DIR}/append-$3" ;;
        esac
        return 0
      fi
      case "$3 $4" in
        "crictl pull") return "$CRICTL_RC" ;;
        "crictl info") return "$CRICTL_INFO_RC" ;;
        "containerd config")
          echo "    [plugins.'io.containerd.cri.v1.images'.registry]"
          if [ "$HOSTS_DIR_ON" = 1 ] || [ -e "${STUB_DIR}/restarted-$2" ]; then
            echo "      config_path = '/etc/containerd/certs.d'"
          else
            echo "      config_path = ''"
          fi
          echo "  [plugins.'io.containerd.transfer.v1.local']"
          if [ "$TRANSFER_DIR_ON" = 1 ]; then
            echo "    config_path = '/etc/containerd/certs.d'"
          else
            echo "    config_path = ''"
          fi ;;
        "cat /etc/containerd/config.toml") printf '%s\n' "$CONTAINERD_CONFIG" ;;
        "systemctl restart") [ "$RESTART_TAKES" = 1 ] && touch "${STUB_DIR}/restarted-$2" ;;
      esac ;;
    rm) REG_STATE=absent REG_ON_KIND=0 ;;
    push)
      if [ "$2" = "--platform" ]; then return "$PLATFORM_PUSH_RC"; fi
      return "$PUSH_RC" ;;
  esac
  return 0
}
kind(){
  echo "kind $*" >>"$CALLS"
  [ "$1 $2" = "get nodes" ] && [ -n "$KIND_NODES" ] && printf '%s\n' $KIND_NODES
  return 0
}
curl(){
  echo "curl $*" >>"$CALLS"
  local url="${*: -1}"
  case "$url" in
    */v2/) return "$REG_READY_RC" ;;
    */manifests/*)
      [ "$REG_DIGESTS" = 1 ] || { printf 'HTTP/1.1 404 Not Found\r\n\r\n'; return 22; }
      printf 'HTTP/1.1 200 OK\r\ndocker-content-digest: %s\r\nContent-Length: 0\r\n\r\n' "$(digest_of "$url")" ;;
  esac
  return 0
}
sleep(){ :; }
uname(){ echo "aarch64"; }
called(){ grep -qF -- "$1" "$CALLS"; }
count(){ grep -cF -- "$1" "$CALLS"; }

# --- registry_start -------------------------------------------------------

reset_stubs; REG_STATE=absent REG_ON_KIND=0
registry_start >/dev/null 2>&1; rc=$?
assert "start with no registry succeeds" "[ $rc -eq 0 ]"
assert "start with no registry runs one on 127.0.0.1:5001" \
  "called 'docker run -d --restart=always --name continuo-registry -p 127.0.0.1:5001:5000 registry:3.1.2'"
assert "start puts the registry on the kind network" "called 'docker network connect kind continuo-registry'"
assert "start waits until the registry answers" "called 'http://localhost:5001/v2/'"
assert "start keeps an existing registry's images" "! called 'docker rm'"

reset_stubs
registry_start >/dev/null 2>&1; rc=$?
assert "start with a running, connected registry succeeds" "[ $rc -eq 0 ]"
assert "start with a running registry runs no second one" "! called 'docker run'"
assert "start with a connected registry connects nothing" "! called 'docker network connect'"

reset_stubs; REG_STATE=stopped
registry_start >/dev/null 2>&1
assert "start with a stopped registry starts it" "called 'docker start continuo-registry'"
assert "start with a stopped registry runs no second one" "! called 'docker run'"

reset_stubs
registry_start fresh >/dev/null 2>&1
assert "a fresh start removes the registry and its storage" "called 'docker rm -f -v continuo-registry'"
assert "a fresh start runs a new registry" "called 'docker run -d --restart=always --name continuo-registry'"

for shape in "registry:2 127.0.0.1:5001" "registry:3.1.2 0.0.0.0:5001" "registry:3.1.2 "; do
  reset_stubs; REG_SHAPE="$shape"
  registry_start >/dev/null 2>&1; rc=$?
  assert "a registry container that is '${shape}' is removed" "called 'docker rm -f -v continuo-registry'"
  assert "a registry container that is '${shape}' is run again" \
    "[ $rc -eq 0 ] && called 'docker run -d --restart=always --name continuo-registry -p 127.0.0.1:5001:5000 registry:3.1.2'"
done

reset_stubs; REG_READY_RC=7
out="$(registry_start 2>&1)"; rc=$?
assert "start fails when the registry never answers" "[ $rc -ne 0 ]"
assert "the failure names the registry address" "[[ \"\$out\" == *'localhost:5001'* ]]"

# --- registry_attach_cluster ----------------------------------------------

reset_stubs; KIND_NODES="c-control-plane c-worker"
registry_attach_cluster c >/dev/null 2>&1; rc=$?
assert "attach succeeds" "[ $rc -eq 0 ]"
for node in c-control-plane c-worker; do
  assert "attach creates the hosts folder on ${node}" \
    "called 'docker exec ${node} mkdir -p /etc/containerd/certs.d/localhost:5001'"
  assert "attach writes ${node}'s hosts.toml" \
    "called 'docker exec -i ${node} cp /dev/stdin /etc/containerd/certs.d/localhost:5001/hosts.toml'"
  assert "${node} pulls localhost:5001 from the registry container" \
    "[ \"\$(cat '${STUB_DIR}/stdin-${node}')\" = '[host.\"http://continuo-registry:5000\"]' ]"
done

reset_stubs; KIND_NODES=""
out="$(registry_attach_cluster c 2>&1)"; rc=$?
assert "attach fails for a cluster with no nodes" "[ $rc -ne 0 ]"
assert "the failure names the cluster" "[[ \"\$out\" == *'c'* ]]"

reset_stubs
registry_attach_cluster c >/dev/null 2>&1
assert "a node that reads the hosts folder is left as it is" "! called 'systemctl restart containerd'"
assert "a node that reads the hosts folder gets no config" "[ ! -e '${STUB_DIR}/append-c-control-plane' ]"

reset_stubs; HOSTS_DIR_ON=0 CONTAINERD_CONFIG=$'# explicitly use v2 config format\nversion = 2'
registry_attach_cluster c >/dev/null 2>&1; rc=$?
assert "a node that ignores the hosts folder is attached" "[ $rc -eq 0 ]"
assert "a version 2 config gets the CRI plugin's hosts folder" \
  "[ \"\$(cat '${STUB_DIR}/append-c-control-plane')\" = \"\$(printf '\\n[plugins.\"io.containerd.grpc.v1.cri\".registry]\\n  config_path = \"/etc/containerd/certs.d\"')\" ]"
assert "containerd restarts to read it" "called 'docker exec c-control-plane systemctl restart containerd'"
assert "the hosts.toml is written too" "[ -s '${STUB_DIR}/stdin-c-control-plane' ]"

reset_stubs; HOSTS_DIR_ON=0 CONTAINERD_CONFIG="version = 3"
registry_attach_cluster c >/dev/null 2>&1; rc=$?
assert "a version 3 config is attached" "[ $rc -eq 0 ]"
assert "a version 3 config gets the CRI images plugin's hosts folder" \
  "grep -qF \"[plugins.'io.containerd.cri.v1.images'.registry]\" '${STUB_DIR}/append-c-control-plane'"

reset_stubs; HOSTS_DIR_ON=0 CONTAINERD_CONFIG=$'version = 2\n[plugins."io.containerd.grpc.v1.cri".registry]\n  config_path = "/etc/other"'
out="$(registry_attach_cluster c 2>&1)"; rc=$?
assert "a config that already declares the registry table is refused" "[ $rc -ne 0 ]"
assert "the refusal names the table" "[[ \"\$out\" == *'io.containerd.grpc.v1.cri'* ]]"
assert "a refused config is not changed" "[ ! -e '${STUB_DIR}/append-c-control-plane' ]"
assert "a refused config restarts nothing" "! called 'systemctl restart containerd'"

reset_stubs; HOSTS_DIR_ON=0 CONTAINERD_CONFIG=$'version = 3\n[plugins."io.containerd.cri.v1.images".registry]\n  config_path = "/etc/other"'
out="$(registry_attach_cluster c 2>&1)"; rc=$?
assert "a version 3 config that declares the registry table with double quotes is refused" "[ $rc -ne 0 ]"
assert "a double-quoted registry table is not declared again" "[ ! -e '${STUB_DIR}/append-c-control-plane' ]"

reset_stubs; HOSTS_DIR_ON=0 TRANSFER_DIR_ON=1 CONTAINERD_CONFIG="version = 2"
registry_attach_cluster c >/dev/null 2>&1; rc=$?
assert "a node whose transfer plugin alone names the hosts folder is attached" "[ $rc -eq 0 ]"
assert "the transfer plugin's config_path does not stand for the CRI plugin's" \
  "[ -s '${STUB_DIR}/append-c-control-plane' ] && called 'docker exec c-control-plane systemctl restart containerd'"

reset_stubs; HOSTS_DIR_ON=0 CONTAINERD_CONFIG="version = 1"
out="$(registry_attach_cluster c 2>&1)"; rc=$?
assert "a config of an unknown version is refused" "[ $rc -ne 0 ]"
assert "a config of an unknown version is not changed" "[ ! -e '${STUB_DIR}/append-c-control-plane' ]"

reset_stubs; HOSTS_DIR_ON=0 CRICTL_INFO_RC=1
out="$(registry_attach_cluster c 2>&1)"; rc=$?
assert "attach fails when containerd does not answer after its restart" "[ $rc -ne 0 ]"
assert "that failure says containerd does not answer" "[[ \"\$out\" == *'does not answer'* ]]"
assert "a containerd that does not answer gets its config put back" \
  "called 'docker exec c-control-plane cp /etc/containerd/config.toml.before-registry /etc/containerd/config.toml'"

reset_stubs; HOSTS_DIR_ON=0 RESTART_TAKES=0
out="$(registry_attach_cluster c 2>&1)"; rc=$?
assert "attach fails when containerd still ignores the hosts folder after the restart" "[ $rc -ne 0 ]"
assert "that failure names the node" "[[ \"\$out\" == *'c-control-plane'* ]]"
assert "the config file is copied before it is changed" \
  "called 'docker exec c-control-plane cp /etc/containerd/config.toml /etc/containerd/config.toml.before-registry'"
assert "the copied config file is put back when containerd does not read the folder" \
  "called 'docker exec c-control-plane cp /etc/containerd/config.toml.before-registry /etc/containerd/config.toml'"

# --- registry_push --------------------------------------------------------

reset_stubs
registry_push "$RECORD" service-1:abc >/dev/null 2>&1; rc=$?
want_digest="$(digest_of 'http://localhost:5001/v2/service-1/manifests/abc')"
assert "push succeeds" "[ $rc -eq 0 ]"
assert "push tags the image for the registry" "called 'docker tag service-1:abc localhost:5001/service-1:abc'"
assert "push pushes the registry tag" "called 'docker push localhost:5001/service-1:abc'"
assert "push records source, image by tag and image by digest from the registry" \
  "[ \"\$(cat '$RECORD')\" = 'service-1:abc localhost:5001/service-1:abc localhost:5001/service-1@${want_digest}' ]"
assert "push never reads a digest from docker, which can name one the registry lacks" "! called 'RepoDigests'"

reset_stubs
registry_push "$RECORD" continuo-e2e-py-probe:latest continuo-e2e-py-probe:0123456789ab >/dev/null 2>&1
assert "push under another path tags that path" \
  "called 'docker tag continuo-e2e-py-probe:latest localhost:5001/continuo-e2e-py-probe:0123456789ab'"
assert "push under another path records it" \
  "[[ \"\$(cat '$RECORD')\" == 'continuo-e2e-py-probe:latest localhost:5001/continuo-e2e-py-probe:0123456789ab localhost:5001/continuo-e2e-py-probe@sha256:'* ]]"

reset_stubs
registry_push "$RECORD" ghcr.io/carolsimone/r:v1 >/dev/null 2>&1
assert "a pulled image keeps its published name under the registry" \
  "called 'docker push localhost:5001/ghcr.io/carolsimone/r:v1'"
assert "its digest is read from its own repository" "called 'http://localhost:5001/v2/ghcr.io/carolsimone/r/manifests/v1'"

reset_stubs; PUSH_RC=1
registry_push "$RECORD" ghcr.io/carolsimone/r:v1 >/dev/null 2>&1; rc=$?
assert "a failed plain push retries with the host platform" \
  "called 'docker push --platform linux/arm64 localhost:5001/ghcr.io/carolsimone/r:v1'"
assert "the platform push records the image" "[ $rc -eq 0 ] && [ -s '$RECORD' ]"

reset_stubs; PUSH_RC=1 PLATFORM_PUSH_RC=1
out="$(registry_push "$RECORD" service-1:abc 2>&1)"; rc=$?
assert "push fails when both pushes fail" "[ $rc -ne 0 ]"
assert "the failure names the image" "[[ \"\$out\" == *'localhost:5001/service-1:abc'* ]]"
assert "a failed push records nothing" "[ ! -s '$RECORD' ]"

reset_stubs; REG_DIGESTS=0
out="$(registry_push "$RECORD" service-1:abc 2>&1)"; rc=$?
assert "push fails when the registry names no digest" "[ $rc -ne 0 ]"
assert "the missing digest failure names the image" "[[ \"\$out\" == *'localhost:5001/service-1:abc'* ]]"
assert "an image without a digest is not recorded" "[ ! -s '$RECORD' ]"

for pair in "x86_64:linux/amd64" "amd64:linux/amd64" "aarch64:linux/arm64" "arm64:linux/arm64"; do
  arch="${pair%%:*}"; want="${pair##*:}"
  reset_stubs; PUSH_RC=1
  uname(){ echo "$arch"; }
  registry_push "$RECORD" service-1:abc >/dev/null 2>&1
  assert "host ${arch} pushes ${want}" "called 'docker push --platform ${want} '"
done
uname(){ echo "sparc64"; }
reset_stubs; PUSH_RC=1
out="$(registry_push "$RECORD" service-1:abc 2>&1)"; rc=$?
assert "an unknown host architecture fails the platform push" "[ $rc -ne 0 ]"
assert "the failure names the architecture" "[[ \"\$out\" == *sparc64* ]]"
uname(){ echo "aarch64"; }

# --- push_job_images ------------------------------------------------------

# validation_image_of ENGINE: the validation image push_job_images pushes on a
# stack of ENGINE.
validation_image_of(){ WAREHOUSE_ENGINE="$1" bash -c 'source "$1/common.sh" && source "$1/registry.sh" && echo "$VALIDATION_IMAGE_REF"' _ "$HERE"; }
for engine in postgres trino duckdb; do
  assert "the validation image of a ${engine} stack is that engine's" \
    "[[ '$(validation_image_of "$engine")' == ghcr.io/carolsimone/continuo-python-runtime-${engine}:v* ]]"
done

runtime=ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.26.0
reset_stubs
echo "stale line" >"$RECORD"
push_job_images "$RECORD" service-1:t1 service-2:t2 >/dev/null 2>&1; rc=$?
assert "push_job_images succeeds" "[ $rc -eq 0 ]"
assert "the validation image is pulled before it is pushed" "called 'docker pull ${runtime}'"
for src in service-1:t1 service-2:t2 service-1:seed-defects service-1:seed-own-load "$runtime"; do
  assert "${src} is pushed under its own name" "called 'docker push localhost:5001/${src}'"
  assert "${src} is recorded" "grep -q '^${src} localhost:5001/${src} localhost:5001/' '$RECORD'"
done
# continuo's own images go under the names continuo publishes them at, where
# the chart continuo-worker names them with global.imageRegistry localhost:5001
# and global.imageRepositoryPrefix ghcr.io/carolsimone.
while read -r src published; do
  assert "${src} is pushed under ${published}" "called 'docker push localhost:5001/${published}'"
  assert "${src} is recorded under ${published}" "grep -q '^${src} localhost:5001/${published} localhost:5001/${published%:*}@sha256:' '$RECORD'"
done <<PUBLISHED
continuo-dbt:latest ghcr.io/carolsimone/continuo-dbt:latest
s3-sidecar:latest ghcr.io/carolsimone/continuo-s3-sidecar:latest
continuo-worker:latest ghcr.io/carolsimone/continuo-worker:latest
PUBLISHED
for src in continuo-e2e-py-probe:latest continuo-e2e-py-probe:mismatch continuo-e2e-named-user:latest; do
  id="$(digest_of "id-${src}")"; id="${id#sha256:}"; repo="${src%:*}"
  assert "${src} is pushed under its content tag" "called 'docker push localhost:5001/${repo}:${id:0:12}'"
  assert "${src} is recorded under its content tag" \
    "grep -q '^${src} localhost:5001/${repo}:${id:0:12} localhost:5001/${repo}@sha256:' '$RECORD'"
done
assert "the record holds one line per image after its header" "[ \"\$(grep -vc '^#' '$RECORD')\" -eq 11 ]"
assert "the record replaces the earlier one" "! grep -q 'stale line' '$RECORD'"
assert "the record's header names its columns" "grep -q '^# <source image> <image by tag> <image by digest>$' '$RECORD'"

reset_stubs; REG_DIGESTS=0
echo "stale line" >"$RECORD"
push_job_images "$RECORD" service-1:t1 >/dev/null 2>&1; rc=$?
assert "push_job_images fails when an image cannot be recorded" "[ $rc -ne 0 ]"
assert "a failed push_job_images leaves no record" "[ ! -e '$RECORD' ]"

reset_stubs
mv(){ return 1; }
out="$(push_job_images "$RECORD" service-1:t1 2>&1)"; rc=$?
unset -f mv
assert "push_job_images fails when it cannot move the record into place" "[ $rc -ne 0 ]"
assert "the failure names the record" "[[ \"\$out\" == *'${RECORD}'* ]]"
assert "a record that was not moved into place leaves nothing behind" "[ ! -e '$RECORD' ] && [ ! -e '${RECORD}.tmp' ]"

reset_stubs
out="$(push_job_images "${STUB_DIR}/no-such-folder/image-digests" service-1:t1 2>&1)"; rc=$?
assert "push_job_images fails when it cannot write the record" "[ $rc -ne 0 ]"
assert "a record it cannot write pushes nothing" "! called 'docker push'"

# --- registry_pull_on_cluster ---------------------------------------------

reset_stubs; KIND_NODES="c-control-plane c-worker"
printf '%s\n' "# a comment" "# <source image> <image by tag> <image by digest>" \
  "service-1:t1 localhost:5001/service-1:t1 localhost:5001/service-1@sha256:aa" \
  "s3-sidecar:latest localhost:5001/s3-sidecar:latest localhost:5001/s3-sidecar@sha256:bb" >"$RECORD"
registry_pull_on_cluster c "$RECORD" >/dev/null 2>&1; rc=$?
assert "pull on the cluster succeeds" "[ $rc -eq 0 ]"
for node in c-control-plane c-worker; do
  for ref in localhost:5001/service-1:t1 localhost:5001/s3-sidecar:latest; do
    assert "${node} pulls ${ref} by tag" "called 'docker exec ${node} crictl pull ${ref}'"
  done
done
assert "pull on the cluster pulls each image once per node, and no comment line" \
  "[ \"\$(count 'crictl pull')\" -eq 4 ]"

reset_stubs; CRICTL_RC=1
printf '%s\n' "service-1:t1 localhost:5001/service-1:t1 localhost:5001/service-1@sha256:aa" >"$RECORD"
out="$(registry_pull_on_cluster c "$RECORD" 2>&1)"; rc=$?
assert "pull on the cluster fails when a node cannot pull" "[ $rc -ne 0 ]"
assert "the failure names the image" "[[ \"\$out\" == *'localhost:5001/service-1:t1'* ]]"

reset_stubs; KIND_NODES=""
registry_pull_on_cluster c "$RECORD" >/dev/null 2>&1; rc=$?
assert "pull on a cluster with no nodes fails" "[ $rc -ne 0 ]"

reset_stubs
out="$(registry_pull_on_cluster c "${STUB_DIR}/no-record" 2>&1)"; rc=$?
assert "pull fails when the record is missing" "[ $rc -ne 0 ]"
assert "the missing record failure names the record" "[[ \"\$out\" == *'no-record'* ]]"
assert "a missing record pulls nothing" "! called 'crictl pull'"

# --- registry_check_record ------------------------------------------------

reset_stubs
out="$(registry_check_record "${STUB_DIR}/no-record" 2>&1)"; rc=$?
assert "check fails when the record is missing" "[ $rc -ne 0 ]"
assert "the missing record names the script that writes it" "[[ \"\$out\" == *'provision-k8s-test-env.sh'* ]]"

reset_stubs
printf '# header\n# <source image> <image by tag> <image by digest>\n' >"$RECORD"
registry_check_record "$RECORD" >/dev/null 2>&1; rc=$?
assert "check fails when the record names no image" "[ $rc -ne 0 ]"

reset_stubs
printf '# header\n\n   \n' >"$RECORD"
registry_check_record "$RECORD" >/dev/null 2>&1; rc=$?
assert "check fails when the record holds only comments and blank lines" "[ $rc -ne 0 ]"

reset_stubs
printf '# header\nservice-1:t localhost:5001/service-1:t localhost:5001/service-1@sha256:%064d\n' 0 >"$RECORD"
registry_check_record "$RECORD" >/dev/null 2>&1; rc=$?
assert "check passes for a record that names an image" "[ $rc -eq 0 ]"

# --- the two scripts that provision kind run every step -------------------
# A script that stops calling a step leaves its Jobs without their images,
# which the e2e would only show as ErrImagePull much later.
for script in scripts/setup.sh tests/e2e/provision-k8s-test-env.sh; do
  for step in registry_start registry_attach_cluster push_job_images registry_pull_on_cluster; do
    assert "${script} calls ${step}" \
      "grep -qE '^[[:space:]]*${step}([[:space:]]|\$)' '${HERE}/../../${script}'"
  done
done
# registry_pin_refs writes a manifest with every image the record names by tag,
# in double quotes, as that image by digest, so the worker, which runs only
# images named by digest, accepts continuo's own images; an image the record
# does not name, or a longer name that starts with a recorded one, is left
# as it is, and a missing record fails.
reset_stubs
printf '%s\n' "# <source image> <image by tag> <image by digest>" \
  "s3-sidecar:latest localhost:5001/s3-sidecar:latest localhost:5001/s3-sidecar@sha256:$(printf 'a%.0s' {1..64})" \
  "continuo-dbt:latest localhost:5001/continuo-dbt:latest localhost:5001/continuo-dbt@sha256:$(printf 'b%.0s' {1..64})" >"$RECORD"
manifest='- name: S3_SIDECAR_IMAGE
  value: "localhost:5001/s3-sidecar:latest"
- name: CONTINUO_DBT_IMAGE
  value: "localhost:5001/continuo-dbt:latest"
- name: OTHER
  value: "localhost:5001/continuo-dbt:latest-rc"
- name: WORKER_IMAGE
  value: "continuo-worker:latest"'
out="$(registry_pin_refs "$RECORD" <<<"$manifest")"; rc=$?
assert "pin refs succeeds with a record" "[ $rc -eq 0 ]"
assert "pin refs names a recorded image by its digest" \
  "grep -qF '\"localhost:5001/s3-sidecar@sha256:$(printf 'a%.0s' {1..64})\"' <<<\"\$out\" && grep -qF '\"localhost:5001/continuo-dbt@sha256:$(printf 'b%.0s' {1..64})\"' <<<\"\$out\""
assert "pin refs leaves an image the record does not name" \
  "grep -qF '\"continuo-worker:latest\"' <<<\"\$out\" && grep -qF '\"localhost:5001/continuo-dbt:latest-rc\"' <<<\"\$out\""
assert "pin refs leaves no recorded image by tag" "! grep -qF '\"localhost:5001/s3-sidecar:latest\"' <<<\"\$out\""
rm -f "$RECORD"
registry_pin_refs "$RECORD" <<<"$manifest" >/dev/null 2>&1; rc=$?
assert "pin refs fails with no record" "[ $rc -ne 0 ]"
# registry_env_refs writes each given key into the env file as the image the
# record names by digest, in place of that key's earlier line, and keeps every
# other line; it fails, changing nothing, on an image the record does not name.
reset_stubs
ENV_FILE="${STUB_DIR}/env"
printf '%s\n' "# <source image> <image by tag> <image by digest>" \
  "s3-sidecar:latest localhost:5001/s3-sidecar:latest localhost:5001/s3-sidecar@sha256:$(printf 'a%.0s' {1..64})" \
  "continuo-dbt:latest localhost:5001/continuo-dbt:latest localhost:5001/continuo-dbt@sha256:$(printf 'b%.0s' {1..64})" >"$RECORD"
printf '%s\n' "# developer settings" "OTHER=1" "S3_SIDECAR_IMAGE_BY_DIGEST=old" >"$ENV_FILE"
registry_env_refs "$RECORD" "$ENV_FILE" \
  S3_SIDECAR_IMAGE_BY_DIGEST=localhost:5001/s3-sidecar:latest \
  CONTINUO_DBT_IMAGE_BY_DIGEST=localhost:5001/continuo-dbt:latest >/dev/null 2>&1; rc=$?
assert "env refs succeeds with a record naming every image" "[ $rc -eq 0 ]"
assert "env refs writes each key as its image by digest" \
  "grep -qxF 'S3_SIDECAR_IMAGE_BY_DIGEST=localhost:5001/s3-sidecar@sha256:$(printf 'a%.0s' {1..64})' '$ENV_FILE' && grep -qxF 'CONTINUO_DBT_IMAGE_BY_DIGEST=localhost:5001/continuo-dbt@sha256:$(printf 'b%.0s' {1..64})' '$ENV_FILE'"
assert "env refs replaces a key's earlier line" \
  "[ \"\$(grep -c '^S3_SIDECAR_IMAGE_BY_DIGEST=' '$ENV_FILE')\" -eq 1 ] && ! grep -qx 'S3_SIDECAR_IMAGE_BY_DIGEST=old' '$ENV_FILE'"
assert "env refs keeps every other line" "grep -qx 'OTHER=1' '$ENV_FILE' && grep -qx '# developer settings' '$ENV_FILE'"
before="$(cat "$ENV_FILE")"
err="$(registry_env_refs "$RECORD" "$ENV_FILE" VALIDATION_IMAGE_BY_DIGEST=localhost:5001/missing:v1 2>&1)"; rc=$?
assert "env refs fails on an image the record does not name" "[ $rc -ne 0 ]"
assert "env refs names the image the record does not name" "grep -qF 'does not name localhost:5001/missing:v1' <<<\"\$err\""
assert "env refs changes nothing when it fails" "[ \"\$(cat '$ENV_FILE')\" = \"\$before\" ]"
# registry_env_refs fails, changing nothing, when it cannot read the env file
# it would rewrite, so the developer's other lines are never lost. (A root
# shell reads any file, so there the case cannot be made.)
printf '%s\n' "OTHER=1" "SECRET=x" >"$ENV_FILE"
chmod 200 "$ENV_FILE"
if [ -r "$ENV_FILE" ]; then
  echo "ok - env refs on an unreadable env file: skipped, this shell reads every file"
else
  mkdir -p "${STUB_DIR}/tmp"
  err="$(TMPDIR="${STUB_DIR}/tmp" registry_env_refs "$RECORD" "$ENV_FILE" S3_SIDECAR_IMAGE_BY_DIGEST=localhost:5001/s3-sidecar:latest 2>&1)"; rc=$?
  chmod 600 "$ENV_FILE"
  assert "env refs fails on an env file it cannot read" "[ $rc -ne 0 ]"
  assert "env refs leaves no temporary file when it fails" "[ -z \"\$(ls -A '${STUB_DIR}/tmp')\" ]"
  assert "env refs says it could not read the env file" "grep -qF 'could not read ${ENV_FILE}' <<<\"\$err\""
  assert "env refs keeps an env file it cannot read as it was" "[ \"\$(cat '$ENV_FILE')\" = \"\$(printf 'OTHER=1\\nSECRET=x')\" ]"
fi
chmod 600 "$ENV_FILE"

# registry_compose_env writes the digest of each of continuo's own Job images
# into the .env docker compose reads, and docker-compose.yml names each image
# by that key, by tag only when no script has written it.
reset_stubs
printf '%s\n' "# <source image> <image by tag> <image by digest>" \
  "s3-sidecar:latest ${REGISTRY_HOST}/ghcr.io/carolsimone/continuo-s3-sidecar:latest ${REGISTRY_HOST}/ghcr.io/carolsimone/continuo-s3-sidecar@sha256:$(printf 'a%.0s' {1..64})" \
  "continuo-dbt:latest ${REGISTRY_HOST}/ghcr.io/carolsimone/continuo-dbt:latest ${REGISTRY_HOST}/ghcr.io/carolsimone/continuo-dbt@sha256:$(printf 'b%.0s' {1..64})" \
  "${VALIDATION_IMAGE_REF} ${REGISTRY_HOST}/${VALIDATION_IMAGE_REF} ${REGISTRY_HOST}/${VALIDATION_IMAGE_REF%:*}@sha256:$(printf 'c%.0s' {1..64})" \
  "continuo-worker:latest ${REGISTRY_HOST}/ghcr.io/carolsimone/continuo-worker:latest ${REGISTRY_HOST}/ghcr.io/carolsimone/continuo-worker@sha256:$(printf 'd%.0s' {1..64})" >"$RECORD"
: >"$ENV_FILE"
registry_compose_env "$RECORD" "$ENV_FILE" >/dev/null 2>&1; rc=$?
assert "compose env succeeds with a record naming continuo's Job images" "[ $rc -eq 0 ]"
while read -r key image; do
  ref="${REGISTRY_HOST}/${image}"
  assert "compose env writes ${key} as ${ref} by digest" \
    "grep -qxF \"${key}=\$(awk -v ref='${ref}' '\$2 == ref { print \$3 }' '$RECORD')\" '$ENV_FILE'"
  assert "docker-compose.yml names ${ref} by ${key}" \
    "grep -qF '\${${key}:-${ref}}' '${HERE}/../../docker-compose.yml'"
done <<IMAGES
S3_SIDECAR_IMAGE_BY_DIGEST ghcr.io/carolsimone/continuo-s3-sidecar:latest
CONTINUO_DBT_IMAGE_BY_DIGEST ghcr.io/carolsimone/continuo-dbt:latest
VALIDATION_IMAGE_BY_DIGEST ${VALIDATION_IMAGE_REF}
WORKER_IMAGE_BY_DIGEST ghcr.io/carolsimone/continuo-worker:latest
IMAGES
for env in "S3_SIDECAR_IMAGE=" "CONTINUO_DBT_IMAGE=" "VALIDATION_IMAGE=" "CONTINUO_IMAGES=" "WORKER_IMAGE="; do
  assert "docker-compose.yml names no ${env%=} by tag alone" \
    "! grep -qE '^[[:space:]]*- ${env}localhost:5001/' '${HERE}/../../docker-compose.yml'"
done
assert "scripts/setup.sh writes the digests after it pushes the images and before compose starts the stack" \
  "awk '/^push_job_images /{p=NR} /^registry_compose_env /{e=NR} /^docker compose up -d\$/{u=NR} END{exit !(p && e && u && p<e && e<u)}' '${HERE}/../setup.sh'"
# Every script that pushes the Job images, and so rewrites the record, writes
# the digests into .env after it.
pushers="$(cd "${HERE}/../.." && git grep -lE '^[[:space:]]*push_job_images ' -- '*.sh' ':!scripts/lib/*')"
assert "two scripts push the Job images" "[ \"\$(wc -l <<<\"\$pushers\")\" -eq 2 ]"
for script in $pushers; do
  assert "${script} writes the digests into .env after it pushes the images" \
    "awk '/^[[:space:]]*push_job_images /{p=NR} /^[[:space:]]*registry_compose_env /{e=NR} END{exit !(p && e && p<e)}' '${HERE}/../../${script}'"
done

# The script that applies the worker's manifest pins its images first
# (provision-k8s-test-env.sh runs it, and pkg/deploycheck's
# TestOnlyDeployWorkerShDeploysTheE2EWorkers holds every other script to
# that), and it records the digests of continuo's images in the copy of the
# chart continuo-worker it installs.
assert "tests/e2e/deploy-worker.sh pins the images of worker-deployment.yaml" \
  "grep -qE 'registry_pin_refs .*worker-deployment.yaml|worker-deployment.yaml.*registry_pin_refs' '${HERE}/../../tests/e2e/deploy-worker.sh'"
assert "tests/e2e/deploy-worker.sh installs the chart continuo-worker from a copy that records the registry's digests" \
  "grep -qE '^[[:space:]]*chart=\"\\$\\(pinned_worker_chart ' '${HERE}/../../tests/e2e/deploy-worker.sh'"
# deploy-worker.sh runs on a kind cluster setup.sh or
# provision-k8s-test-env.sh provisioned: it stops when they never did.
for step in registry_check_record registry_start registry_attach_cluster registry_pull_on_cluster; do
  assert "tests/e2e/deploy-worker.sh calls ${step}" \
    "grep -qE '^[[:space:]]*${step}([[:space:]]|\$)' '${HERE}/../../tests/e2e/deploy-worker.sh'"
done

exit "$fail"
