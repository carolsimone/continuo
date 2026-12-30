#!/usr/bin/env bash
# Chooses the host ports the test dependencies (Postgres, Redis, Neo4j, MinIO) publish,
# so two worktrees can run their stacks side by side with no port named.
#
# The Makefile runs it before it reads its ports, for `make test-deps-up`,
# `make test-empty-table-identity`, and `make test-go` when it starts the
# dependencies (SKIP_DEPS is not 1).
#
# Usage: bash scripts/pick-test-ports.sh PORTS_FILE WORKTREE_NAME
#
# PORTS_FILE is the file the Makefile includes (TEST_PORTS_FILE, .test-ports in
# the worktree). The script writes it, in the Makefile's syntax, with the six
# ports to use, and prints them in one line on standard error.
#
# A port the caller named (PG_HOST_PORT, REDIS_HOST_PORT, NEO4J_HOST_PORT,
# NEO4J_HTTP_HOST_PORT, MINIO_HOST_PORT, MINIO_CONSOLE_HOST_PORT set in the
# environment) is used as it is and never
# checked for use: the caller asked for it. No other port takes its number, and
# two ports named alike fail. Every other port is the first of these that is
# usable, the six chosen together, and the ports of the set differ:
#   1. the ports PORTS_FILE remembers, so a later run in the worktree finds its
#      stack where it left it;
#   2. the defaults, 5432, 6379, 7687, 7474, 9000 and 9001;
#   3. the defaults plus one offset, a multiple of 10 from 10 to 20000: the
#      offset the worktree's name hashes to, then the 199 after it, so two
#      worktrees start their search in different places and the same worktree
#      always starts in the same one.
# A port is usable when it differs from every port the caller named, and either
# nothing listens on it on 127.0.0.1 (where Docker, and colima's forwarding of
# its ports, publish them) or this worktree's own stack publishes it
# (`docker compose port`; a compose project is named after the worktree's
# directory, or by COMPOSE_PROJECT_NAME), since that stack is the one to reuse.
# A service that listens only on another address of the machine is not seen:
# name the ports then.
# Offset ports stay below 32768, the start of the ranges the operating system
# gives to outgoing connections, and no two services' ports can meet at one
# offset.
# The check and the start of the stack are two steps: two worktrees that choose
# at the same moment can choose the same ports. The second stack then fails to
# start with "port is already allocated", and running the command again chooses
# others, since the ports are in use by then.
#
# Environment:
#   DOCKER_COMPOSE      the compose command (default: docker compose)
#   TEST_PORTS_PROBE    a command that exits 0 when a port, its argument, is in
#                       use; the default connects to it on 127.0.0.1
set -euo pipefail

# Each port: the variable the Makefile and docker-compose.yml read, the compose
# service that publishes it, the port inside the container, and its default.
NAMES=(PG_HOST_PORT REDIS_HOST_PORT NEO4J_HOST_PORT NEO4J_HTTP_HOST_PORT MINIO_HOST_PORT MINIO_CONSOLE_HOST_PORT)
SERVICES=(postgres redis neo4j neo4j minio minio)
INNER=(5432 6379 7687 7474 9000 9001)
DEFAULTS=(5432 6379 7687 7474 9000 9001)

# The offsets are multiples of OFFSET_STEP, OFFSET_SLOTS of them, and TRIES of
# them are tried before the script gives up.
OFFSET_STEP=10
OFFSET_SLOTS=2000
TRIES=200

# port_in_use PORT: succeeds when something listens on PORT.
port_in_use() {
  if [ -n "${TEST_PORTS_PROBE:-}" ]; then
    "$TEST_PORTS_PROBE" "$1"
    return
  fi
  (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null
}

# published_by_own_stack INDEX PORT: succeeds when this worktree's compose
# project publishes PORT for the service of port INDEX.
published_by_own_stack() {
  local out
  # shellcheck disable=SC2086
  out="$(${DOCKER_COMPOSE:-docker compose} port "${SERVICES[$1]}" "${INNER[$1]}" 2>/dev/null)" || return 1
  [ "${out##*:}" = "$2" ]
}

# usable INDEX PORT: succeeds when PORT can serve port INDEX.
usable() {
  ! port_in_use "$2" || published_by_own_stack "$1" "$2"
}

# remembered FILE NAME: the port FILE holds for NAME, empty when it holds none.
remembered() {
  [ -f "$1" ] || return 0
  sed -n "s/^$2 ?= \([0-9][0-9]*\)\$/\1/p" "$1" | tail -n 1
}

# is_port VALUE: succeeds when VALUE is a port number, written with no leading
# zero, so that two spellings of one number cannot pass for two ports.
is_port() {
  case "$1" in
    '' | 0* | *[!0-9]*) return 1 ;;
  esac
  [ "$1" -ge 1 ] && [ "$1" -le 65535 ]
}

# distinct PORT...: succeeds when no two of the PORTs are the same.
distinct() {
  local a b
  for a in "$@"; do
    shift
    for b in "$@"; do
      [ "$a" != "$b" ] || return 1
    done
  done
}

# named[i] is the port the caller named for port i, empty when it named none;
# candidate[i] is the port chosen for port i, and how says where the choice
# came from.
named=()
candidate=()
how=""

# taken_by_named PORT: succeeds when the caller named PORT for one of the ports.
taken_by_named() {
  local n
  for n in "${named[@]}"; do
    [ -z "$n" ] || [ "$n" != "$1" ] || return 0
  done
  return 1
}

# all_usable PORT PORT PORT PORT: succeeds when each of the four PORTs is usable
# for its port: taken by no port the caller named, and free or this stack's own.
# A port the caller named is never checked.
all_usable() {
  local i
  for i in "${!NAMES[@]}"; do
    if [ -z "${named[$i]}" ]; then
      ! taken_by_named "$1" || return 1
      usable "$i" "$1" || return 1
    fi
    shift
  done
}

# offset_ports OFFSET: the defaults plus OFFSET, as four words.
offset_ports() {
  local i out=()
  for i in "${!NAMES[@]}"; do out+=("$((DEFAULTS[i] + $1))"); done
  echo "${out[@]}"
}

# read_named: fills named from the environment, and fails on a value that is no
# port number and on two ports named alike, which Compose cannot publish.
read_named() {
  local i j value
  for i in "${!NAMES[@]}"; do
    value="${!NAMES[$i]:-}"
    if [ -n "$value" ] && ! is_port "$value"; then
      echo "${NAMES[$i]}=$value is not a port number" >&2
      return 1
    fi
    named+=("$value")
  done
  for i in "${!NAMES[@]}"; do
    for j in "${!NAMES[@]}"; do
      if [ "$i" -lt "$j" ] && [ -n "${named[$i]}" ] && [ "${named[$i]}" = "${named[$j]}" ]; then
        echo "${NAMES[$i]} and ${NAMES[$j]} are both ${named[$i]}: two services cannot publish one host port" >&2
        return 1
      fi
    done
  done
}

# search_offsets WORKTREE: sets candidate to the first set of the defaults plus
# an offset in which every port is usable, trying TRIES offsets from the one the
# name of the worktree hashes to; fails when there is none.
search_offsets() {
  local start k offset
  start="$(printf '%s' "$1" | cksum | cut -d' ' -f1)"
  for ((k = 0; k < TRIES; k++)); do
    offset=$((((start + k) % OFFSET_SLOTS + 1) * OFFSET_STEP))
    # shellcheck disable=SC2207
    candidate=($(offset_ports "$offset"))
    if all_usable "${candidate[@]}"; then
      return 0
    fi
  done
  return 1
}

# choose FILE WORKTREE: sets candidate and how, from the ports FILE remembers,
# else the defaults, else an offset of the defaults.
choose() {
  local file="$1" i complete=1
  local remembered_ports=() effective=()
  for i in "${!NAMES[@]}"; do
    remembered_ports+=("$(remembered "$file" "${NAMES[$i]}")")
    [ -n "${named[$i]}" ] || is_port "${remembered_ports[$i]}" || complete=0
    effective+=("${named[$i]:-${remembered_ports[$i]}}")
  done
  if [ "$complete" = 1 ] && distinct "${effective[@]}" && all_usable "${remembered_ports[@]}"; then
    candidate=("${remembered_ports[@]}")
    how="remembered in $file"
  elif all_usable "${DEFAULTS[@]}"; then
    candidate=("${DEFAULTS[@]}")
    how="defaults"
  elif search_offsets "$2"; then
    how="free ports chosen from the name of the worktree"
  else
    echo "no free host ports for the test dependencies after $TRIES tries: name them, for example" \
      "make test-deps-up PG_HOST_PORT=25432 REDIS_HOST_PORT=26379 NEO4J_HOST_PORT=27687 NEO4J_HTTP_HOST_PORT=27474 MINIO_HOST_PORT=29000 MINIO_CONSOLE_HOST_PORT=29001" >&2
    return 1
  fi
}

# write FILE: writes the ports to use to FILE and names them in one line, the
# ports the caller named taking the place of the chosen ones.
write() {
  local file="$1" i line="" lines="" unnamed=0
  for i in "${!NAMES[@]}"; do
    if [ -n "${named[$i]}" ]; then candidate[i]="${named[$i]}"; else unnamed=1; fi
    line+="${NAMES[$i]}=${candidate[$i]} "
    lines+="${NAMES[$i]} ?= ${candidate[$i]}"$'\n'
  done
  if [ "$unnamed" = 0 ]; then
    how="named by the caller"
  elif [ -n "$(printf '%s' "${named[@]}")" ]; then
    how="named by the caller, and for the others: $how"
  fi
  printf '%s' "$lines" >"$file.$$"
  mv "$file.$$" "$file"
  echo "test ports: ${line% } ($how)" >&2
}

main() {
  read_named
  choose "$1" "$2"
  write "$1"
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  if [ "$#" -ne 2 ]; then
    echo "usage: pick-test-ports.sh PORTS_FILE WORKTREE_NAME" >&2
    exit 2
  fi
  main "$@"
fi
