#!/usr/bin/env bash
# The one rule on which errors of an image registry are worth another try
# (registry_error_kind and registry_worth_retry), and the loop that tries a
# command again after one (registry_retry). Sourced by
# scripts/lib/stack-images.sh, whose pulls have a loop of their own,
# scripts/ci-push-images.sh and scripts/deploy/read-pushed-image.sh.
#
# ghcr.io can accept a layer, a manifest or a tag and, for a short time after,
# answer that it does not know it. Two requests a second apart can get
# different answers, so one read that works does not mean the next one does.

# registry_error_kind <image> <error>: prints the kind of <error>, which docker,
# buildx or read-pushed-image.sh printed when it pushed, read or built on <image>
# (empty when no image is to be found). It reads the error with <image>, its
# repository and its tag or digest taken out, so a name such as ui-timeout-fix or
# ui-run-512 matches no kind. An error that fits more than one kind is of the
# first of them here:
#   - lag: the registry does not know a part of what it accepted. It refuses a
#     push ("blob unknown to registry"), it knows an image's name and does not
#     find its manifest, its configuration or a layer ("failed to copy: ...:
#     not found", "httpReadSeeker: failed open: ...: not found", or "unknown
#     blob" from docker's own image store), or a tag "still names an earlier
#     push", as read-pushed-image.sh says it.
#   - transient: an unexpected status code, a reset connection, a connection
#     the registry closed mid-request (an error that ends in ": EOF"), a
#     timeout or a 5xx status line (such as "503 Service Unavailable"), which
#     a later try can get past.
#   - missing: the registry does not find <image> by its name: an error that
#     ends in "<image>: not found", or docker's "manifest unknown" for a pull,
#     which can leave out the name. A build says "manifest unknown" of any image
#     it uses, so there it is no such error. An image that was pushed a moment
#     ago will be found later; one that has expired will not.
#   - other: any other error, such as a denied pull, a build step that fails or
#     another image that is not found.
registry_error_kind() {
  local image="$1" msg="$2" name part
  # A colon before the last slash belongs to the registry's port, not to a tag.
  name="${image%@*}"
  [[ "${name##*/}" != *:* ]] || name="${name%:*}"
  for part in "$image" "${image%@*}" "$name" "${image#"$name"?}"; do
    [ -z "$part" ] || msg="${msg//"$part"/}"
  done
  if grep -qiE 'blob unknown to registry|unknown blob|(failed to copy|httpReadSeeker: failed open): .*: not found|still names an earlier push' <<<"$msg"; then
    echo lag
  elif grep -qiE 'unexpected status code|connection reset|timeout|timed out|deadline exceeded|: (unexpected )?EOF$' <<<"$msg" ||
    grep -qE '(^|[^0-9])5[0-9]{2} [A-Z][a-z]' <<<"$msg"; then
    echo transient
  elif grep -qiE '^(Error response from daemon: )?(manifest for +not found: )?manifest unknown|: : not found$' <<<"$msg"; then
    echo missing
  else
    echo other
  fi
}

# registry_worth_retry <use> <kind>: returns 0 when an error of <kind> is worth
# another try for a command of that <use>, 1 when it is not, and 2 when there is
# no such use.
#   - push: builds and pushes images. A build step that fails can print the
#     words of a transient error, so only lag counts.
#   - push-on-base: the same, on a base image that was pushed a moment ago, so
#     one that is missing will be found.
#   - read-back: reads an image that was pushed a moment ago.
#   - pull: pulls an image of an earlier job, which may have expired when it is
#     missing.
registry_worth_retry() {
  case "$1" in
    push) [ "$2" = lag ] ;;
    push-on-base) [ "$2" = lag ] || [ "$2" = missing ] ;;
    read-back) [ "$2" = lag ] || [ "$2" = transient ] || [ "$2" = missing ] ;;
    pull) [ "$2" = lag ] || [ "$2" = transient ] ;;
    *) echo "registry_worth_retry: there is no use named $1" >&2; return 2 ;;
  esac
}

# registry_retry <use> <image> <command> [<argument>...]: runs the command, and
# runs it again while it fails with an error on <image> that is worth another
# try for <use> (registry_worth_retry). Any other failure ends it at once. It
# returns the exit code of the last try.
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
  local use="$1" image="$2" tries="${REGISTRY_TRIES:-6}" wait_seconds="${REGISTRY_WAIT_SECONDS:-20}"
  local log try rc error kind
  shift 2
  log="$(mktemp "${TMPDIR:-/tmp}/registry-retry.XXXXXX")" || return 1
  for ((try = 1; ; try++)); do
    { "$@" 2>&1 >&3 3>&- | tee "$log" >&2; rc="${PIPESTATUS[0]}"; } 3>&1
    [ "$rc" -ne 0 ] || break
    error="$(sed -n '/^ERROR: /,$p' "$log")"
    kind="$(registry_error_kind "$image" "${error:-$(cat "$log")}")"
    registry_worth_retry "$use" "$kind" || break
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
