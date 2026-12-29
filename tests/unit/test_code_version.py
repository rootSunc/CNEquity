"""Jobs and the executor name the build, not just the release, that made them."""

from __future__ import annotations

import json

from cnequity import __version__
from cnequity.ops import environment


class _Install:
    def __init__(self, origin: dict | None, version: str = __version__):
        self.version = version
        self.origin = origin

    def read_text(self, name: str) -> str | None:
        assert name == "direct_url.json"
        return json.dumps(self.origin) if self.origin is not None else None


def _built(monkeypatch, origin: dict | None, version: str = __version__) -> str:
    install = _Install(origin, version)
    monkeypatch.setattr("importlib.metadata.distribution", lambda name: install)
    environment.code_version.cache_clear()
    try:
        return environment.code_version()
    finally:
        environment.code_version.cache_clear()


def test_installs_of_two_commits_of_one_release_differ(monkeypatch):
    older = _built(monkeypatch, {"url": "file:///c", "vcs_info": {"commit_id": "0123456789abcdef"}})
    newer = _built(monkeypatch, {"url": "file:///c", "vcs_info": {"commit_id": "fedcba9876543210"}})
    assert older == f"{__version__}@0123456789ab"
    assert newer == f"{__version__}@fedcba987654"


def test_a_checkout_or_a_wheel_is_its_version(monkeypatch):
    # No git: the answer may not depend on the working tree or its environment.
    monkeypatch.setattr("subprocess.run", lambda *a, **k: (_ for _ in ()).throw(AssertionError))
    editable = {"url": "file:///c", "dir_info": {"editable": True}}
    assert _built(monkeypatch, editable) == __version__
    assert _built(monkeypatch, None) == __version__


def test_stale_checkout_metadata_does_not_make_a_second_build(monkeypatch):
    """An executor that read other metadata than the submitter would hand over to itself forever."""
    editable = {"url": "file:///c", "dir_info": {"editable": True}}
    assert _built(monkeypatch, editable, version="0.0.1") == __version__
