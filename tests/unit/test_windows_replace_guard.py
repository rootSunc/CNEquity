"""Keep new file replacements on the Windows-safe retry helpers.

Windows denies ``os.replace``/``os.rename`` (and ``Path.replace``/``rename``,
which call them) over a file another handle has open (an unlocked reader, AV,
the search indexer, a sync client). New code should go through
``equitylake_core.files.replace_with_retry`` or
``write_json_atomic``/``write_parquet_atomic``; a two-step directory swap
uses ``swap_with_backup``.

A ``Path`` method is recognised by shape: ``x.replace(y)`` or ``x.rename(y)``
with one positional argument on a name or attribute. ``str.replace`` takes two
arguments; polars' ``Expr.replace(mapping)`` is excluded by its literal or
call-chain receiver. A real exception goes in ``ALLOWED_DIRECT_REPLACES``.
"""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path

import pytest

import cnequity

# Both packages: the core and the market built on it.
SRC_ROOT = Path(cnequity.__file__).resolve().parents[1]
PACKAGES = ("cnequity", "equitylake_core")

ALLOWED_DIRECT_REPLACES = {
    # The retry helpers themselves.
    "equitylake_core/files.py": 1,
    # Moves an old install aside to a new name; a refusal means a program still
    # runs from it, so it must be reported at once, not retried.
    "equitylake_core/app/install.py": 1,
}


def _is_direct_replace(node: ast.AST) -> bool:
    func = getattr(node, "func", None)
    if not (
        isinstance(node, ast.Call)
        and isinstance(func, ast.Attribute)
        and func.attr in {"replace", "rename"}
    ):
        return False
    if isinstance(func.value, ast.Name) and func.value.id == "os":
        return True
    return (
        isinstance(func.value, (ast.Name, ast.Attribute))
        and len(node.args) == 1
        and not node.keywords
        and not isinstance(node.args[0], (ast.Constant, ast.Dict, ast.DictComp))
    )


def _direct_replace_counts() -> Counter[str]:
    counts: Counter[str] = Counter()
    # A wheel build of the engine leaves copies under src/equitylake_core/build;
    # the engine's own tests live in the package too.
    sources = (p for pkg in PACKAGES for p in (SRC_ROOT / pkg).rglob("*.py"))
    for path in sorted(sources):
        if {"build", "tests"} & set(path.relative_to(SRC_ROOT).parts):
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        found = sum(_is_direct_replace(node) for node in ast.walk(tree))
        if found:
            counts[path.relative_to(SRC_ROOT).as_posix()] += found
    return counts


@pytest.mark.parametrize(
    ("code", "direct"),
    [
        ("os.replace(tmp, path)", True),
        ("os.rename(tmp, path)", True),
        ("tmp.replace(path)", True),
        ("self.staging.rename(destination)", True),
        ("text.replace('a', 'b')", False),
        ("pl.col('code').str.strip_chars().replace(mapping)", False),
        ("frame.rename({'a': 'b'})", False),
        ("replace_with_retry(tmp, path)", False),
    ],
)
def test_the_detector_tells_path_renames_from_string_and_frame_calls(code, direct):
    (statement,) = ast.parse(code).body
    assert _is_direct_replace(statement.value) is direct


def test_no_new_direct_os_replace_outside_retry_helpers():
    counts = _direct_replace_counts()
    grown = {
        name: count
        for name, count in counts.items()
        if count > ALLOWED_DIRECT_REPLACES.get(name, 0)
    }
    assert not grown, (
        "Direct os.replace/os.rename (or Path.replace/rename) fails on Windows while another handle has "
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
