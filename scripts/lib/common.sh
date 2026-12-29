#!/usr/bin/env bash
# Single source of truth for build/run/wait helpers shared by local dev (via the
# Makefile) and CI jobs. No build/run logic may live inline in ci-sharded.yml —
# the alignment guard (scripts/check-ci-alignment.sh) enforces that.
RED="\033[0;31m"; GREEN="\033[0;32m"; YELLOW="\033[1;33m"; NC="\033[0m"
log_info(){ echo -e "${GREEN}[INFO]${NC} $1" >&2; }
log_warn(){ echo -e "${YELLOW}[WARN]${NC} $1" >&2; }
log_error(){ echo -e "${RED}[ERROR]${NC} $1" >&2; }
wait_for_http_host(){ local u=$1 r=${2:-30} n=${3:-2}; for ((i=1;i<=r;i++)); do
  curl -sf "$u" >/dev/null 2>&1 && { log_info "${u} ready"; return 0; }; sleep "$n"; done
  log_error "${u} not ready after $((r*n))s"; return 1; }
wait_for_container_running(){ local name=$1 r=${2:-30} n=${3:-2}; for ((i=1;i<=r;i++)); do
  [ "$(docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null)" = "true" ] && { log_info "${name} running"; return 0; }; sleep "$n"; done
  log_error "${name} not running after $((r*n))s"; docker logs "$name" --tail 50 2>/dev/null||true; return 1; }
# clear_overrides <container>...: restarts each container that holds a setting a
# test left in /tmp/override.env (x-overridable in docker-compose.yml) with its
# compose settings alone. It works on a stopped container too, so it copies an
# empty file in, where `docker exec` could remove it from a running one only.
clear_overrides(){ local container empty rc=0; empty="$(mktemp "${TMPDIR:-/tmp}/override.XXXXXX")"; chmod a+r "$empty"
  for container in "$@"; do
    [ -n "$(docker cp "${container}:/tmp/override.env" - 2>/dev/null | tar -xOf - 2>/dev/null)" ] || continue
    log_info "${container} holds a setting an interrupted test left: restarting it without"
    { docker cp "$empty" "${container}:/tmp/override.env" && docker restart "$container"; } >/dev/null || rc=1
  done
  rm -f "$empty"; return "$rc"; }
# wait_for_endpoints <container> <seconds> <endpoint>...: waits until every
# endpoint answers, asking them all at the same time from inside <container>,
# which needs curl and bash. An endpoint is an http:// URL, which answers with a
# status below 400, or tcp://<host>:<port>, which takes a connection. It logs how
# long each took, and fails naming each one that did not answer in time.
wait_for_endpoints(){ local container=$1 limit=$2 endpoint pid pids=() rc=0; shift 2
  for endpoint in "$@"; do wait_for_endpoint "$container" "$limit" "$endpoint" & pids+=("$!"); done
  for pid in "${pids[@]}"; do wait "$pid" || rc=1; done
  return "$rc"; }
wait_for_endpoint(){ local container=$1 limit=$2 endpoint=$3 start=$SECONDS address probe
  address="${endpoint#tcp://}"
  if [ "$address" = "$endpoint" ]; then probe=(curl -sf -m 5 -o /dev/null "$endpoint")
  else probe=(timeout 5 bash -c "echo > /dev/tcp/${address%:*}/${address##*:}"); fi
  until docker exec "$container" "${probe[@]}" >/dev/null 2>&1; do
    if [ $((SECONDS - start)) -ge "$limit" ]; then log_error "${endpoint} did not answer within ${limit} s"; return 1; fi
    sleep 1
  done
  log_info "${endpoint} answers after $((SECONDS - start)) s"; }
