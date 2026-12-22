#!/bin/sh
# Checks commits: one line, conventional, at most 72 characters, no body and no trailers.
#   scripts/commits.sh <range>          every commit of a range (CI)
#   scripts/commits.sh --message <file> one message (the commit-msg hook)
set -eu
types='build|chore|ci|docs|feat|fix|perf|refactor|revert|style|test'
bad=0
check() {
  subject=$(printf '%s\n' "$1" | sed -n 1p)
  rest=$(printf '%s\n' "$1" | sed 1d | grep -v '^#' | tr -d '[:space:]')
  if ! printf '%s' "$subject" | grep -qE "^($types)(\([a-z0-9-]+\))?!?: [^ ].*[^. ]$"; then
    echo "not a conventional commit: $subject"; bad=1
  fi
  if [ "${#subject}" -gt 72 ]; then echo "over 72 characters: $subject"; bad=1; fi
  if [ -n "$rest" ]; then echo "has a body or trailers: $subject"; bad=1; fi
}
if [ "${1:-}" = --message ]; then
  check "$(cat "$2")"
else
  for commit in $(git rev-list --no-merges "$1"); do check "$(git log -1 --format=%B "$commit")"; done
fi
exit $bad
