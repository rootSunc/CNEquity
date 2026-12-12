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
