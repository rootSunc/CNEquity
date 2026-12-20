"""The engine ships as its own distribution, pinned exactly by cnequity."""

from __future__ import annotations

import importlib.util
import zipfile
from pathlib import Path

import tomllib

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "check_core_release", ROOT / "scripts" / "dev" / "check_core_release.py"
)
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


def _wheel(path: Path, name: str, version: str, files: dict[str, str], requires=()) -> Path:
    wheel = path / f"{name}-{version}-py3-none-any.whl"
    meta = [f"Name: {name}", f"Version: {version}", *(f"Requires-Dist: {r}" for r in requires)]
    with zipfile.ZipFile(wheel, "w") as z:
        for member, text in files.items():
            z.writestr(member, text)
        z.writestr(f"{name}-{version}.dist-info/METADATA", "\n".join(meta))
    return wheel


def _dist(tmp_path, core_version="0.1.0", pin="0.1.0", raw="A = 1\n"):
    _wheel(tmp_path, "equitylake_core", core_version, {"equitylake_core/raw.py": raw})
    _wheel(
        tmp_path,
        "cnequity",
        "0.29.0",
        {"cnequity/__init__.py": ""},
        requires=["click>=8.1", f"equitylake-core=={pin}"],
    )
    return tmp_path


def _published(raw: str | None, tmp_path: Path):
    def fetch(version):
        if raw is None:
            return None
        other = tmp_path / "pypi"
        other.mkdir(exist_ok=True)
        return zipfile.ZipFile(
            _wheel(other, "equitylake_core", version, {"equitylake_core/raw.py": raw})
        )

    return fetch


def test_the_pin_follows_the_engines_version():
    market = tomllib.loads((ROOT / "pyproject.toml").read_text())
    core = tomllib.loads((ROOT / "src" / "equitylake_core" / "pyproject.toml").read_text())
    version = core["project"]["version"]
    assert f"equitylake-core=={version}" in market["project"]["dependencies"]


def test_a_new_engine_version_passes(tmp_path):
    assert checker.check(_dist(tmp_path), _published(None, tmp_path)) == []


def test_the_same_engine_already_published_passes(tmp_path):
    assert checker.check(_dist(tmp_path), _published("A = 1\n", tmp_path)) == []


def test_a_changed_engine_under_a_published_version_fails(tmp_path):
    (problem,) = checker.check(_dist(tmp_path), _published("A = 0\n", tmp_path))
    assert "equitylake_core/raw.py" in problem and "bump" in problem


def test_a_pin_to_another_version_fails(tmp_path):
    (problem,) = checker.check(_dist(tmp_path, pin="0.0.9"), _published(None, tmp_path))
    assert "0.0.9" in problem


def test_ci_requires_the_pinned_engine_to_be_published(tmp_path):
    (problem,) = checker.check(_dist(tmp_path), _published(None, tmp_path), require_published=True)
    assert "0.1.0" in problem and "core-v0.1.0" in problem


def test_ci_accepts_a_published_engine_whose_files_match(tmp_path):
    assert (
        checker.check(_dist(tmp_path), _published("A = 1\n", tmp_path), require_published=True)
        == []
    )


def test_a_core_only_release_can_publish_a_new_engine_version(tmp_path):
    _wheel(tmp_path, "equitylake_core", "0.2.0", {"equitylake_core/raw.py": "A = 1\n"})
    assert checker.check(tmp_path, _published(None, tmp_path), core_only=True) == []


def test_a_core_only_release_refuses_changed_files_under_a_published_version(tmp_path):
    _wheel(tmp_path, "equitylake_core", "0.1.0", {"equitylake_core/raw.py": "A = 1\n"})
    (problem,) = checker.check(tmp_path, _published("A = 0\n", tmp_path), core_only=True)
    assert "equitylake_core/raw.py" in problem and "bump" in problem


def test_tree_pin_must_match_the_engine_version(tmp_path):
    (tmp_path / "src" / "equitylake_core").mkdir(parents=True)
    (tmp_path / "src" / "equitylake_core" / "pyproject.toml").write_text(
        '[project]\nname = "equitylake-core"\nversion = "0.3.0"\n',
        encoding="utf-8",
    )
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "cnequity"\ndependencies = ["equitylake-core==0.2.0"]\n',
        encoding="utf-8",
    )
    (problem,) = checker.check_tree(tmp_path, require_published=True, published=lambda _: True)
    assert "0.2.0" in problem and "0.3.0" in problem


def test_tree_refuses_an_unpublished_pin(tmp_path):
    (tmp_path / "src" / "equitylake_core").mkdir(parents=True)
    (tmp_path / "src" / "equitylake_core" / "pyproject.toml").write_text(
        '[project]\nname = "equitylake-core"\nversion = "0.3.0"\n',
        encoding="utf-8",
    )
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "cnequity"\ndependencies = ["equitylake-core==0.3.0"]\n',
        encoding="utf-8",
    )
    (problem,) = checker.check_tree(tmp_path, require_published=True, published=lambda _: False)
    assert "0.3.0" in problem and "core-v0.3.0" in problem
    assert "without updating main" in problem


def test_tree_accepts_a_published_pin(tmp_path):
    (tmp_path / "src" / "equitylake_core").mkdir(parents=True)
    (tmp_path / "src" / "equitylake_core" / "pyproject.toml").write_text(
        '[project]\nname = "equitylake-core"\nversion = "0.3.0"\n',
        encoding="utf-8",
    )
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "cnequity"\ndependencies = ["equitylake-core==0.3.0"]\n',
        encoding="utf-8",
    )
    assert checker.check_tree(tmp_path, require_published=True, published=lambda _: True) == []
