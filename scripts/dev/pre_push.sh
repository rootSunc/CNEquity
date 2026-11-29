#!/usr/bin/env bash
# Pre-push gate: unit tests on this checkout's interpreter, and on Python 3.11
# when that is not already the interpreter under test.
#
# CI runs the suite on 3.11 and 3.14. A clone usually has one interpreter, so
# the supported floor is the run most likely to fail only after the push. The
# floor run uses uv and a cached `.venv-py311`; without uv it is skipped.
# Bypass once with `git push --no-verify`.
set -uo pipefail

cd "$(git rev-parse --show-toplevel)" || exit 1
logs="$(mktemp -d)"
trap 'rm -rf "$logs"' EXIT

py="${CNE_PYTHON:-.venv/bin/python}"
if [ ! -x "$py" ]; then
  py="$(command -v python3)"
fi

floor="3.11"
local_mm="$("$py" -c 'import sys; print("%d.%d" % sys.version_info[:2])')" || exit 1

# A test connection is capped at 2GB (tests/_subprocess_guard/duckdb_bounds.py).
# Split that budget across the suites instead of giving each half the cores:
# on a 15-core 24GB machine half the cores was seven workers per suite, and
# the OS killed them.
run_floor=""
if [ "$local_mm" != "$floor" ] && command -v uv >/dev/null 2>&1; then
  run_floor=1
elif [ "$local_mm" != "$floor" ]; then
  echo "pre-push: uv not found, skipping the Python ${floor} run" >&2
fi
suites=1
if [ -n "$run_floor" ]; then
  suites=2
fi
plan="$("$py" scripts/dev/pre_push_workers.py "$suites")" || exit 1
workers="${plan%% *}"
mode="${plan#* }"
case "$workers" in
  ''|*[!0-9]*)
    echo "pre-push: bad worker plan: $plan" >&2
    exit 1
    ;;
esac

run_suite() {
  local label=$1
  local log=$2
  shift 2
  if ! "$@" >"$log" 2>&1; then
    echo "pre-push: unit tests failed on $label" >&2
    tail -n 40 "$log" >&2
    return 1
  fi
}

main_cmd=("$py" -m pytest tests/unit -q -x -n "$workers" -p no:cacheprovider)
floor_cmd=(
  env UV_PROJECT_ENVIRONMENT=.venv-py311 uv run --frozen --quiet --python "$floor" --group dev
  python -m pytest tests/unit -q -x -n "$workers" -p no:cacheprovider
)

status=0
if [ "$mode" = "parallel" ]; then
  echo "pre-push: $workers workers on each of 2 interpreters" >&2
  run_suite "$("$py" -V 2>&1)" "$logs/main.txt" "${main_cmd[@]}" &
  main_pid=$!
  run_suite "Python ${floor}" "$logs/floor.txt" "${floor_cmd[@]}" &
  floor_pid=$!
  wait "$main_pid" || status=1
  wait "$floor_pid" || status=1
else
  echo "pre-push: $workers workers" >&2
  run_suite "$("$py" -V 2>&1)" "$logs/main.txt" "${main_cmd[@]}" || status=1
  if [ -n "$run_floor" ]; then
    run_suite "Python ${floor}" "$logs/floor.txt" "${floor_cmd[@]}" || status=1
  fi
fi
exit "$status"
