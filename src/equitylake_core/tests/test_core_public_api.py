"""The core's public API: what each module lists in ``__all__``, and nothing else.

A market package and any other caller may use exactly these names; every
other name, with or without a leading underscore, is internal and may change
without notice. ``core_public_api.txt`` pins the list, one ``module.name`` per
line, so adding or removing a public name is a reviewed change to that file.
Regenerate it after a deliberate change with::

    python src/equitylake_core/tests/test_core_public_api.py > src/equitylake_core/tests/core_public_api.txt
"""

from __future__ import annotations

import importlib
import pkgutil
import sys
from pathlib import Path

import equitylake_core

SNAPSHOT = Path(__file__).with_name("core_public_api.txt")


def _modules() -> list[str]:
    found = [equitylake_core.__name__]
    for info in pkgutil.walk_packages(equitylake_core.__path__, "equitylake_core."):
        found.append(info.name)
    return sorted(found)


def public_names() -> list[str]:
    names = []
    for name in _modules():
        module = importlib.import_module(name)
        names.extend(f"{name}.{item}" for item in getattr(module, "__all__", ()))
    return sorted(names)


def test_every_core_module_declares_its_public_names():
    missing = [name for name in _modules() if not hasattr(importlib.import_module(name), "__all__")]
    assert not missing, f"modules without __all__: {missing}"


def test_every_public_name_exists():
    absent = []
    for name in _modules():
        module = importlib.import_module(name)
        absent += [f"{name}.{item}" for item in module.__all__ if not hasattr(module, item)]
    assert not absent, f"__all__ names that are not defined: {absent}"


def test_the_public_api_matches_its_snapshot():
    pinned = SNAPSHOT.read_text(encoding="utf-8").split()
    now = public_names()
    added, removed = sorted(set(now) - set(pinned)), sorted(set(pinned) - set(now))
    assert not added and not removed, (
        f"the core's public API changed (added {added}, removed {removed}); "
        "if that is meant, regenerate core_public_api.txt (see this module's docstring)"
    )


if __name__ == "__main__":
    sys.stdout.write("".join(f"{name}\n" for name in public_names()))
