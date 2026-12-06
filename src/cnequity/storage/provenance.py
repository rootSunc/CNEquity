"""Safe runtime identity for each dataset's publication record and for snapshots.

Which settings count as data-affecting is the config's to say
(:func:`cnequity.config.provenance.config_fingerprint`); this module adds the
code identity.
"""

from __future__ import annotations

import functools
import os
import subprocess
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any

from cnequity.config import Config
from cnequity.config.provenance import config_fingerprint


def _package_version() -> str:
    try:
        return version("cnequity")
    except PackageNotFoundError:
        return "unknown"


@functools.lru_cache(maxsize=1)
def _git_identity() -> tuple[str | None, bool | None]:
    # The checkout's HEAD and working-tree state do not change within a single
    # CLI invocation, and every caller (compaction, snapshot creation) is a
    # short-lived process. Caching collapses repeated lineage stamps in one
    # process to a single pair of subprocesses.
    override = os.getenv("CNEQUITY_GIT_COMMIT")
    if override:
        return override, None
    checkout = Path(__file__).resolve().parents[3]
    try:
        commit = subprocess.run(
            ["git", "-C", str(checkout), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
            timeout=2,
        ).stdout.strip()
        status = subprocess.run(
            ["git", "-C", str(checkout), "status", "--porcelain", "--untracked-files=no"],
            check=True,
            capture_output=True,
            text=True,
            timeout=2,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return None, None
    return commit or None, bool(status.strip())


def runtime_lineage(config: Config) -> dict[str, Any]:
    """Return non-secret code and configuration identity for a run."""
    commit, dirty = _git_identity()
    return {
        "package_version": _package_version(),
        "git_commit": commit,
        "git_dirty": dirty,
        "config_fingerprint": config_fingerprint(config),
    }
