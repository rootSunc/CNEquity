"""The dashboard's UTF-8 log contract must not depend on the host locale."""

from __future__ import annotations

import functools
import os

from cnequity import __version__


def command_environment() -> dict[str, str]:
    env = os.environ.copy()
    env.update(PYTHONUTF8="1", PYTHONIOENCODING="utf-8", PYTHONUNBUFFERED="1")
    return env


@functools.cache
def code_version() -> str:
    """This process's build of cnequity: ``<version>@<commit>`` for an install of a commit.

    Jobs and the executor carry it so an executor hands over to the build that
    queued a job (``equitylake_core.app.executor``). The version alone does not
    change between releases, so a timer pinned to an older commit would
    otherwise run a newer commit's jobs with its own code. The commit is the
    one the install recorded, read without git: the same python must always
    give the same answer, or an executor would hand over to its own kind
    forever. The version is therefore the imported package's: an editable
    checkout's metadata stays at the version it was installed from, and which
    metadata is found depends on ``sys.path``. An editable checkout gives the
    version alone; its workers import the checkout as it is.
    """
    import json
    from importlib.metadata import PackageNotFoundError, distribution

    try:
        found = distribution("cnequity")
    except PackageNotFoundError:
        return __version__
    try:
        origin = json.loads(found.read_text("direct_url.json") or "{}")
    except ValueError:
        origin = {}
    commit = str((origin.get("vcs_info") or {}).get("commit_id") or "")[:12]
    return f"{__version__}@{commit}" if commit else __version__
