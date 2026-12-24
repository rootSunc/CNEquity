#!/usr/bin/env bash
# Test the current commit's files on CI without publishing its history.
#
#   scripts/dev/ci_snapshot.sh [REV]     # default HEAD
#
# Pushes one commit to dev: REV's tree on top of origin/main, dated like
# origin/main's tip, so no working commit message or time leaves the machine.
# The same tree on the same main gives the same snapshot SHA, so pushing twice
# is a no-op. Once it passes, the tree is CI evidence for any commit that has
# it (scripts/dev/ci_evidence.py); scripts/dev/land_main.sh relies on that.
# Uncommitted changes are not included.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
rev="${1:-HEAD}"

if ! git diff --quiet HEAD -- 2>/dev/null; then
  echo "ci_snapshot: uncommitted changes are not part of the snapshot" >&2
fi

git fetch -q origin main
tree=$(git rev-parse "$rev^{tree}")
base=$(git rev-parse origin/main)
stamp=$(git show -s --format=%cI "$base")
snap=$(GIT_AUTHOR_DATE="$stamp" GIT_COMMITTER_DATE="$stamp" \
  git commit-tree "$tree" -p "$base" -m "ci: test a snapshot of the working tree")

git push --force origin "$snap:refs/heads/dev"
echo "ci_snapshot: tree $tree pushed to dev as $snap" >&2
echo "ci_snapshot: follow it with: gh run list --workflow ci.yml --branch dev --limit 1" >&2
