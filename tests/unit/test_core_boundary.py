"""The engine core may not know which market it serves — a ratchet.

``CORE`` lists the modules that publish, store, read back and schedule
datasets: the part of the lake a second market could reuse unchanged. To stay
reusable they may not

* name a registered dataset in a string literal (``if dataset == "daily_bars"``);
* name a data vendor in a string literal (``"tushare"``, ``"eastmoney_dc"``);
* import a vendor adapter, a step, a derivation, or one of the
  market-specific ``domain`` modules.

What a dataset needs from the core is declared on its ``DatasetSpec``; the
registry (``domain.datasets``, ``domain.schemas``) is the one seam the core
reads the market through.

The core grew without this rule, so ``core_boundary_baseline.txt`` lists every
violation that existed when it was introduced, one ``module -> kind value``
pair per line. The test fails on any pair not in that file, and on any listed
pair that no longer occurs, so the baseline can only shrink. Each line is one
piece of market knowledge still to move out of the core.

Regenerate the file (after a deliberate change to ``CORE`` only) with::

    python tests/unit/test_core_boundary.py > tests/unit/core_boundary_baseline.txt
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path

PACKAGE_ROOT = Path(__file__).resolve().parents[2] / "src" / "cnequity"
CORE_ROOT = PACKAGE_ROOT.parent / "equitylake_core"
BASELINE = Path(__file__).with_name("core_boundary_baseline.txt")

# Modules another market would take as they are. A package name covers every
# module below it.
CORE: tuple[str, ...] = (
    # Catalog upkeep (key checks, retention, export), until it merges into the core.
    "cnequity.storage.catalog_bridge",
    "cnequity.storage.partition_cache",
    # Scheduling: the step registry, the run ledger, the job engine.
    "cnequity.orchestrator.registry",
    "cnequity.orchestrator.manifest",
    "cnequity.orchestrator.outcomes",
    "cnequity.orchestrator.run_lock",
    "cnequity.orchestrator.engine",
    # Row order.
    "cnequity.domain.canonical",
)

# Left out of CORE on purpose: they stay in this package for good, so the rule
# above does not bind them.
#
# * storage.lake_write, storage.parquet: this package's folder-style writer and
#   its adapter onto the core's Write. They go away once the writer hands files
#   to the core directly; they will not become core.
# * storage.snapshots: backup and restore of this lake's meta/ and catalog; the
#   catalog backup itself is the core's backup_sqlite.
# * storage.resume_units, storage.provenance, storage.state: backfill resume
#   points, run identity in publication records, and small JSON records under
#   meta/; every caller is a step or command of this market.
# * storage.raw_archive: overlaps equitylake_core.raw, but this lake's archive
#   layout and its callers live here. Whether to merge is a separate
#   comparison of the two layouts.
# * storage.revisions, storage.revision_records, storage.read_context: the
#   revision store's receipts and pointers, and read pinning by revision id,
#   made from the core's records (equitylake_core.records) for this market's
#   steps and readers.
# * query.reader, query.parquet_scan, query.catalog_read, query.views,
#   query.market: this market's read facade. Rows are read by
#   equitylake_core.read.scan; what stays is choosing the revision, adjustment,
#   universe and PIT rules, and the SQL views built on them.

# Packages that exist only for this market.
_MARKET_PACKAGES: tuple[str, ...] = (
    "cnequity.sources",
    "cnequity.datasets",
    "cnequity.steps",
    "cnequity.derive",
)

# ``domain`` modules that encode this market's rules. Everything else in
# ``domain`` is registry or market-neutral policy.
_MARKET_DOMAIN: frozenset[str] = frozenset(
    {
        "action_evidence",
        "action_sessions",
        "adjustment",
        "announced_halts",
        "bse_codes",
        "cash_entitlements",
        "central_banks",
        "decision_evidence",
        "derivatives",
        "evidence_rules",
        "financial_statements",
        "flash_news",
        "futures_products",
        "holidays_cn",
        "industry_levels",
        "market_profile",
        "market_time",
        "membership",
        "option_pricing",
        "security_identifiers",
        "sentiment",
        "source_defaults",
        "symbols",
        "trading_status",
        "universe_profiles",
        "valuation",
    }
)

# Vendor labels as they appear in specs, rate-limit lanes and row provenance.
# A literal counts when it is the label itself or starts with ``<label>_``.
_VENDORS: tuple[str, ...] = (
    "baostock",
    "bse",
    "cni",
    "cninfo",
    "eastmoney",
    "jin10",
    "nbs",
    "pboc",
    "sina",
    "sw",
    "tdx",
    "ths",
    "tushare",
)


def _module_name(path: Path) -> str:
    relative = path.relative_to(PACKAGE_ROOT.parent).with_suffix("")
    parts = list(relative.parts)
    if parts[-1] == "__init__":
        parts.pop()
    return ".".join(parts)


def _in_core(module: str) -> bool:
    return any(module == name or module.startswith(name + ".") for name in CORE)


def _core_files() -> list[Path]:
    return sorted(path for path in PACKAGE_ROOT.rglob("*.py") if _in_core(_module_name(path)))


def _imported(path: Path, tree: ast.AST) -> set[str]:
    """Every first-party module *path* imports, at module level or inside a function."""
    module = _module_name(path)
    package = module if path.name == "__init__.py" else module.rpartition(".")[0]
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                base = package.split(".")
                base = base[: len(base) - (node.level - 1)]
                target = ".".join([*base, node.module] if node.module else base)
            else:
                target = node.module or ""
            found.add(target)
            # ``from cnequity.domain import symbols`` imports a module too.
            found.update(f"{target}.{alias.name}" for alias in node.names)
    return {name for name in found if name.startswith("cnequity")}


def _market_import(name: str) -> str | None:
    for package in _MARKET_PACKAGES:
        if name == package or name.startswith(package + "."):
            return package
    prefix = "cnequity.domain."
    if name.startswith(prefix):
        module = name[len(prefix) :].split(".")[0]
        if module in _MARKET_DOMAIN:
            return prefix + module
    return None


def _vendor(text: str) -> str | None:
    for vendor in _VENDORS:
        if text == vendor or text.startswith(vendor + "_"):
            return vendor
    return None


def boundary_violations() -> set[str]:
    from cnequity.domain.datasets import DATASETS

    datasets = set(DATASETS)
    violations: set[str] = set()
    for path in _core_files():
        module = _module_name(path)
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for name in _imported(path, tree):
            target = _market_import(name)
            if target is not None:
                violations.add(f"{module} -> imports {target}")
        for node in ast.walk(tree):
            if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
                continue
            if node.value in datasets:
                violations.add(f"{module} -> names dataset {node.value}")
            elif (vendor := _vendor(node.value)) is not None:
                violations.add(f"{module} -> names vendor {vendor}")
    return violations


def _baseline() -> set[str]:
    lines = BASELINE.read_text(encoding="utf-8").splitlines()
    return {line.strip() for line in lines if line.strip() and not line.startswith("#")}


def test_every_core_entry_is_a_module():
    """A rename must move the entry, not silently drop the module from the check."""
    modules = {_module_name(path) for path in PACKAGE_ROOT.rglob("*.py")}
    missing = [name for name in CORE if name not in modules]
    assert not missing, f"CORE names modules that do not exist: {missing}"


def test_the_core_gains_no_market_knowledge():
    new = sorted(boundary_violations() - _baseline())
    assert not new, (
        "the engine core named a dataset or vendor, or imported market code. "
        "Declare the fact on the DatasetSpec, or move the code out of the core:\n  "
        + "\n  ".join(new)
    )


def test_the_baseline_only_shrinks():
    gone = sorted(_baseline() - boundary_violations())
    assert not gone, (
        f"these entries no longer occur; delete them from {BASELINE.name}:\n  " + "\n  ".join(gone)
    )


def test_the_core_imports_no_market_package():
    """EquityLake Core is the dependency, never the dependent."""
    offenders = []
    for path in sorted(CORE_ROOT.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = []
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and not node.level:
                names = [node.module or ""]
            offenders += [
                f"{path.name}: {name}" for name in names if name.split(".")[0] == "cnequity"
            ]
    assert not offenders, offenders


def _core_names_used(path: Path) -> set[tuple[str, str]]:
    """``(core module, name)`` pairs *path* uses: from-imports and attributes of an imported module."""
    import importlib.util

    def is_module(name: str) -> bool:
        try:
            return importlib.util.find_spec(name) is not None
        except ModuleNotFoundError:
            return False

    tree = ast.parse(path.read_text(encoding="utf-8"))
    used: set[tuple[str, str]] = set()
    modules: dict[str, str] = {}  # local name -> core module
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and not node.level and node.module:
            if node.module.split(".")[0] != "equitylake_core":
                continue
            for alias in node.names:
                if is_module(f"{node.module}.{alias.name}"):
                    modules[alias.asname or alias.name] = f"{node.module}.{alias.name}"
                else:
                    used.add((node.module, alias.name))
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.split(".")[0] == "equitylake_core" and alias.asname:
                    modules[alias.asname] = alias.name
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            module = modules.get(node.value.id)
            if module is not None and not is_module(f"{module}.{node.attr}"):
                used.add((module, node.attr))
    return used


def test_the_market_uses_only_the_core_public_api():
    """A name the core leaves out of ``__all__`` is internal: this package may not use it."""
    import importlib

    offenders = []
    for path in sorted(PACKAGE_ROOT.rglob("*.py")):
        for module, name in sorted(_core_names_used(path)):
            if name not in getattr(importlib.import_module(module), "__all__", ()):
                offenders.append(f"{path.relative_to(PACKAGE_ROOT)}: {module}.{name}")
    assert not offenders, (
        "these use core names outside its public API; use a public one, or make the "
        "name public in the core (__all__ and core_public_api.txt):\n  " + "\n  ".join(offenders)
    )


if __name__ == "__main__":
    sys.stdout.write("\n".join(sorted(boundary_violations())) + "\n")


def test_the_registry_uses_the_shared_column_names():
    from cnequity.domain.core_registry import core_registry
    from equitylake_core.concepts import check

    allowed = {
        # A public field in 万股 (10,000 shares) with decimals: 77,089 of 178,203
        # rows on 2026-12-11 are fractional, and volume * price = amount in 万元.
        "block_trades.volume": "public field in 10,000-share units",
        "valuation_metrics.total_mv": "public field older than the shared name",
        "limit_events.total_market_cap": "public field older than the shared name",
    }
    assert check(core_registry(), allowed) == []
