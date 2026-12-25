#!/usr/bin/env bash
# Pre-push gate: the fast part of the unit suite on this checkout's interpreter.
#
# The tests listed in tests/slow_tests.txt are left to CI, which also covers
# Python 3.11 and 3.14, Windows and macOS. Skipping them cuts the local run
# from about 12 minutes to a couple. Regenerate the list with
# scripts/dev/slow_tests.py when the suite's slow end moves.
# Run everything with `CNE_SKIP_SLOW=0 git push`; bypass once with
# `git push --no-verify`.
set -uo pipefail

cd "$(git rev-parse --show-toplevel)" || exit 1
# A push from a linked worktree exports GIT_DIR. A test's `git init` in a
# temporary directory then changes this repository (it set core.bare).
# shellcheck disable=SC2046
unset $(git rev-parse --local-env-vars)

py="${CNE_PYTHON:-.venv/bin/python}"
if [ ! -x "$py" ]; then
  py="$(command -v python3)"
fi

# scripts/dev/pre_push_workers.py sizes the workers from the machine's memory.
workers="$("$py" scripts/dev/pre_push_workers.py)" || exit 1
case "$workers" in
  ''|*[!0-9]*)
    echo "pre-push: bad worker count: $workers" >&2
    exit 1
    ;;
esac

echo "pre-push: fast unit tests, $workers workers ($("$py" -V 2>&1))" >&2
log="$(mktemp)"
trap 'rm -f "$log"' EXIT
if ! CNE_SKIP_SLOW="${CNE_SKIP_SLOW:-1}" \
  "$py" -m pytest tests/unit src/equitylake_core/tests -q -x -n "$workers" -p no:cacheprovider >"$log" 2>&1; then
  echo "pre-push: unit tests failed" >&2
  tail -n 40 "$log" >&2
  exit 1
fi
tail -n 1 "$log" >&2

# main and cnequity tags may move only after the pinned engine is on PyPI.
# dev is CI-only and may carry an unpublished engine; a core-v* tag is how that
# engine gets published, so both are exempt.
need_published=0
if [ -t 0 ]; then
  need_published=1
else
  while read -r _local_ref _local_sha remote_ref _remote_sha; do
    case "$remote_ref" in
      refs/heads/main|refs/tags/v*) need_published=1 ;;
    esac
  done
fi
if [ "$need_published" -eq 1 ]; then
  echo "pre-push: pinned equitylake-core must already be on PyPI" >&2
  if ! "$py" scripts/dev/check_core_release.py --tree --require-published; then
    echo "pre-push: publish the engine first with tag core-vX.Y.Z, without updating main" >&2
    exit 1
  fi
fi
