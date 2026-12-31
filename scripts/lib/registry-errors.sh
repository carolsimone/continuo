#!/usr/bin/env bash
# The one place that says which errors of an image registry are worth another
# try, and how a command is tried again after one. Sourced by
# scripts/lib/stack-images.sh, scripts/ci-push-images.sh and
# scripts/deploy/read-published-image.sh.
#
# ghcr.io can accept a layer, a manifest or a tag and, for a short time after,
# answer that it does not know it. Two requests a second apart can get
# different answers, so one read that works does not mean the next one does.

# registry_error_kind <image> <error>: prints the kind of <error>, which docker
# or buildx printed when it pushed, pulled or built on <image> (empty when no
# image is to be found). It reads the error with <image>, its repository and
# its tag taken out, so a name such as ui-timeout-fix or ui-run-512 matches no
# kind.
#   - lag: the registry does not know a part of what it accepted. It refuses a
#     push ("blob unknown to registry"), or it knows an image's name and does
#     not find its manifest, its configuration or a layer ("failed to copy:
#     ...: not found").
#   - transient: an unexpected status code, a reset connection, a connection
#     the registry closed mid-request (an error that ends in ": EOF"), a
#     timeout or a 5xx status line (such as "503 Service Unavailable"), which
#     a later try can get past. An unexpected status code is transient even
#     when its answer says not found. A build step that fails can print the
#     same words, so this kind says nothing about a build.
#   - missing: the registry does not find <image> by its name: "manifest
#     unknown", containerd's "failed to resolve reference ...: not found" or
#     buildx's "<image>: not found". An image that was pushed a moment ago
#     will be found later; one that has expired will not.
#   - other: any other error, such as a denied pull, a build step that fails or
#     another image that is not found.
registry_error_kind() {
  local image="$1" msg="$2"
  if [ -n "$image" ]; then
    msg="${msg//"$image"/}"
    msg="${msg//"${image%:*}"/}"
    msg="${msg//"${image##*:}"/}"
  fi
  if grep -qiE 'blob unknown to registry|failed to copy: .*: not found' <<<"$msg"; then
    echo lag
  elif grep -qiE 'unexpected status code|connection reset|timeout|timed out|deadline exceeded|: (unexpected )?EOF$' <<<"$msg" ||
    grep -qE '(^|[^0-9])5[0-9]{2} [A-Z][a-z]' <<<"$msg"; then
    echo transient
  elif grep -qiE 'manifest unknown|failed to resolve reference.*: not found|: : not found$' <<<"$msg"; then
    echo missing
  else
    echo other
  fi
}

# registry_retry <kinds> <image> <command> [<argument>...]: runs the command,
# and runs it again while it fails with an error of one of <kinds> (kinds of
# registry_error_kind, separated by spaces). Any other failure ends it at once.
# It returns the exit code of the last try.
#
# The command's stderr is printed as it comes. The lines from the first one
# that starts with "ERROR: " are the error that ended the command, or all of
# stderr when there is none: an earlier line of a build can be the error of a
# build cache, which ends nothing. The command's stdout is the caller's, so a
# command must print its result there only when it works.
#
# Environment (defaults in brackets):
#   REGISTRY_TRIES         the tries, the first one included [6]
#   REGISTRY_WAIT_SECONDS  the pause between two tries [20]
registry_retry() {
  local kinds="$1" image="$2" tries="${REGISTRY_TRIES:-6}" wait_seconds="${REGISTRY_WAIT_SECONDS:-20}"
  local log try rc error kind
  shift 2
  log="$(mktemp "${TMPDIR:-/tmp}/registry-retry.XXXXXX")" || return 1
  for ((try = 1; ; try++)); do
    { "$@" 2>&1 >&3 3>&- | tee "$log" >&2; rc="${PIPESTATUS[0]}"; } 3>&1
    [ "$rc" -ne 0 ] || break
    error="$(sed -n '/^ERROR: /,$p' "$log")"
    kind="$(registry_error_kind "$image" "${error:-$(cat "$log")}")"
    case " $kinds " in
      *" $kind "*) ;;
      *) break ;;
    esac
    if [ "$try" -ge "$tries" ]; then
      echo "::error::Giving up after ${tries} tries: the registry still gives the error above, which it usually gets past." >&2
      break
    fi
    echo "::warning::The registry may not know yet what it just accepted; try $((try + 1)) of ${tries} follows in ${wait_seconds} s." >&2
    sleep "$wait_seconds"
  done
  rm -f "$log"
  return "$rc"
}
