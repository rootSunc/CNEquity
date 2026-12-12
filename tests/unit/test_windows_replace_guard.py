"""Keep new file replacements on the Windows-safe retry helpers.

Windows denies ``os.replace``/``os.rename`` over a file another handle has
open (an unlocked reader, AV, the search indexer, a sync client). New code
should go through ``equitylake_core.files.replace_with_retry`` or
``write_json_atomic``/``write_parquet_atomic``; a two-step directory swap
uses ``swap_with_backup``.
"""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path

import cnequity

# Both packages: the core and the market built on it.
SRC_ROOT = Path(cnequity.__file__).resolve().parents[1]
PACKAGES = ("cnequity", "equitylake_core")

ALLOWED_DIRECT_REPLACES = {
    # The retry helpers themselves.
    "equitylake_core/files.py": 1,
}


def _direct_replace_counts() -> Counter[str]:
    counts: Counter[str] = Counter()
    # A wheel build of the engine leaves copies under src/equitylake_core/build.
    sources = (p for pkg in PACKAGES for p in (SRC_ROOT / pkg).rglob("*.py"))
    for path in sorted(p for p in sources if "build" not in p.relative_to(SRC_ROOT).parts):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            func = getattr(node, "func", None)
            if (
                isinstance(node, ast.Call)
                and isinstance(func, ast.Attribute)
                and func.attr in {"replace", "rename"}
                and isinstance(func.value, ast.Name)
                and func.value.id == "os"
            ):
                counts[path.relative_to(SRC_ROOT).as_posix()] += 1
    return counts


def test_no_new_direct_os_replace_outside_retry_helpers():
    counts = _direct_replace_counts()
    grown = {
        name: count
        for name, count in counts.items()
        if count > ALLOWED_DIRECT_REPLACES.get(name, 0)
    }
    assert not grown, (
        "Direct os.replace/os.rename fails on Windows while another handle has "
        f"the destination open; use equitylake_core.files.replace_with_retry: {grown}"
    )


def test_direct_replace_allowlist_has_no_stale_entries():
    counts = _direct_replace_counts()
    stale = {
        name: allowed
        for name, allowed in ALLOWED_DIRECT_REPLACES.items()
        if counts.get(name, 0) < allowed
    }
    assert not stale, f"Lower these counts after migrating their sites: {stale}"
