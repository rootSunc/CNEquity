#!/usr/bin/env bash
# Fast-forward origin/main to HEAD once HEAD's files have passed CI.
#
#   scripts/dev/land_main.sh
#
# Run it after the commits are re-dated. Re-dating changes SHAs, not files, so
# the evidence is a green dev or main run of the same tree, normally the last
# scripts/dev/ci_snapshot.sh push. cnequity's floor engine must be on PyPI
# before main moves (#80): when the floor is this tree's engine and is not
# published yet, it is published first with tag core-vX.Y.Z. A newer engine
# above a published floor can wait for the next release. A cnequity release is
# a separate vX.Y.Z tag pushed afterwards.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
py="${CNE_PYTHON:-.venv/bin/python}"
[ -x "$py" ] || py="$(command -v python3)"

die() { echo "land_main: $*" >&2; exit 1; }

git diff --quiet HEAD -- || die "commit or drop uncommitted changes first"
git fetch -q origin main --tags
git merge-base --is-ancestor origin/main HEAD || die "HEAD does not fast-forward origin/main"
[ "$(git rev-parse HEAD)" != "$(git rev-parse origin/main)" ] || die "nothing to land"

echo "land_main: looking for CI evidence of HEAD's tree" >&2
"$py" scripts/dev/ci_evidence.py --commit HEAD \
  || die "push a snapshot (scripts/dev/ci_snapshot.sh) of these files and wait for it to pass"

read -r version floor < <("$py" - <<'PY'
import importlib.util
spec = importlib.util.spec_from_file_location("ccr", "scripts/dev/check_core_release.py")
ccr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ccr)
version, required = ccr.tree_versions()
print(version, required[0] if required else "")
PY
)
[ -n "$floor" ] || die "pyproject.toml does not require equitylake-core>=FLOOR,<NEXT"
on_pypi() {
  "$py" - "$1" <<'PY'
import importlib.util, sys
spec = importlib.util.spec_from_file_location("ccr", "scripts/dev/check_core_release.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
sys.exit(0 if mod.version_on_pypi(sys.argv[1]) else 1)
PY
}

if ! on_pypi "$floor"; then
  [ "$floor" = "$version" ] \
    || die "floor equitylake-core $floor is neither on PyPI nor this tree's engine ($version)"
  tag="core-v$version"
  echo "land_main: equitylake-core $version is not on PyPI; publishing it with $tag" >&2
  if ! git rev-parse -q --verify "refs/tags/$tag" >/dev/null; then
    git tag -a "$tag" -m "equitylake-core $version" HEAD
  fi
  [ "$(git rev-parse "$tag^{commit}")" = "$(git rev-parse HEAD)" ] \
    || die "$tag already exists on another commit"
  git push origin "refs/tags/$tag"
  run=""
  for _ in $(seq 1 30); do
    run=$(gh run list --workflow release.yml --branch "$tag" --limit 1 --json databaseId --jq '.[0].databaseId // empty')
    [ -n "$run" ] && break
    sleep 10
  done
  [ -n "$run" ] || die "no Release run started for $tag"
  gh run watch "$run" --exit-status >/dev/null || die "Release run $run for $tag failed"
  for _ in $(seq 1 30); do
    on_pypi "$version" && break
    sleep 20
  done
  on_pypi "$version" || die "equitylake-core $version is still not visible on PyPI"
elif ! on_pypi "$version"; then
  echo "land_main: equitylake-core $version is not on PyPI yet; the floor $floor is," \
    "so main can move. The next release tag publishes it." >&2
fi

git push origin HEAD:refs/heads/main
echo "land_main: main is now $(git rev-parse --short HEAD)" >&2
