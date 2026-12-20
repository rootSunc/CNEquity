"""Check the engine distribution a release ships next to cnequity.

``cnequity`` pins ``equitylake-core`` exactly, and the release uploads the engine
with ``skip-existing``. Two things can go wrong, and this script stops both:

* the pin names a version other than the engine wheel just built;
* that version is already on PyPI with different files, so a changed engine
  would be skipped and the new cnequity would run on the old one.

CI also passes ``--require-published``: the pin on a public branch must already
be on PyPI, otherwise ``pip install .`` of a clone cannot resolve the engine.
A core-only release may publish a version that is not on PyPI yet.

``--tree`` reads the pin from the checkout, without building wheels. Pre-push
and ``prepare_release.py`` use it so a public branch cannot move to an
unpublished engine.

Usage:
  ``python scripts/dev/check_core_release.py dist``
  ``python scripts/dev/check_core_release.py dist --require-published``
  ``python scripts/dev/check_core_release.py dist --core-only``
  ``python scripts/dev/check_core_release.py --tree --require-published``
"""

from __future__ import annotations

import argparse
import io
import json
import sys
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

import tomllib

CORE = "equitylake-core"
ROOT = Path(__file__).resolve().parents[2]


def _metadata(wheel: zipfile.ZipFile) -> list[str]:
    name = next(n for n in wheel.namelist() if n.endswith(".dist-info/METADATA"))
    return wheel.read(name).decode().splitlines()


def version_of(wheel: zipfile.ZipFile) -> str:
    return next(
        line.split(":", 1)[1].strip() for line in _metadata(wheel) if line.startswith("Version:")
    )


def pinned_core(wheel: zipfile.ZipFile) -> str | None:
    """The exact equitylake-core version a cnequity wheel requires, if any."""
    for line in _metadata(wheel):
        if not line.startswith("Requires-Dist:"):
            continue
        spec = line.split(":", 1)[1].split(";", 1)[0].replace(" ", "")
        name, sep, version = spec.partition("==")
        if sep and name.lower().replace("_", "-") == CORE:
            return version
    return None


def package_files(wheel: zipfile.ZipFile) -> dict[str, bytes]:
    """Every file of the wheel except its own metadata."""
    return {
        n: wheel.read(n) for n in wheel.namelist() if not n.endswith("/") and ".dist-info/" not in n
    }


def differences(local: zipfile.ZipFile, published: zipfile.ZipFile) -> list[str]:
    mine, theirs = package_files(local), package_files(published)
    return sorted(n for n in mine.keys() | theirs.keys() if mine.get(n) != theirs.get(n))


def published_wheel(version: str) -> zipfile.ZipFile | None:
    """The wheel PyPI holds for *version*, or None when the version is new."""
    url = f"https://pypi.org/pypi/{CORE}/{version}/json"
    try:
        with urllib.request.urlopen(url, timeout=30) as response:
            release = json.load(response)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        raise
    wheels = [f for f in release["urls"] if f["packagetype"] == "bdist_wheel"]
    if not wheels:
        return None
    with urllib.request.urlopen(wheels[0]["url"], timeout=60) as response:
        return zipfile.ZipFile(io.BytesIO(response.read()))


def unpublished_problem(version: str) -> str:
    return (
        f"{CORE} {version} is pinned but not on PyPI; publish the engine first "
        f"(push tag core-v{version} without updating main) so pip install of "
        "this tree can resolve it"
    )


def tree_versions(root: Path = ROOT) -> tuple[str, str | None]:
    """The engine version in this checkout, and the exact pin cnequity declares."""
    core = tomllib.loads((root / "src" / "equitylake_core" / "pyproject.toml").read_text())
    market = tomllib.loads((root / "pyproject.toml").read_text())
    version = core["project"]["version"]
    pin = None
    for spec in market["project"]["dependencies"]:
        name, sep, pinned = spec.partition("==")
        if sep and name.strip().lower().replace("_", "-") == CORE:
            pin = pinned.strip()
            break
    return version, pin


def version_on_pypi(version: str) -> bool:
    """True when PyPI already holds *version*."""
    url = f"https://pypi.org/pypi/{CORE}/{version}/json"
    try:
        with urllib.request.urlopen(url, timeout=30) as response:
            return 200 <= response.status < 300
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return False
        raise


def check_tree(
    root: Path = ROOT,
    *,
    require_published: bool = False,
    published=version_on_pypi,
) -> list[str]:
    version, pin = tree_versions(root)
    if pin != version:
        return [f"cnequity requires {CORE}=={pin}, but the engine in this tree is {version}"]
    if require_published and not published(version):
        return [unpublished_problem(version)]
    return []


def check(
    dist: Path,
    fetch=published_wheel,
    *,
    require_published: bool = False,
    core_only: bool = False,
) -> list[str]:
    cores = sorted(dist.glob("equitylake_core-*.whl"))
    markets = sorted(dist.glob("cnequity-*.whl"))
    if core_only:
        if len(cores) != 1:
            return [f"expected one engine wheel in {dist}, found {cores}"]
    elif len(cores) != 1 or len(markets) != 1:
        return [f"expected one engine and one cnequity wheel in {dist}, found {cores + markets}"]
    with zipfile.ZipFile(cores[0]) as core:
        version = version_of(core)
        if not core_only:
            with zipfile.ZipFile(markets[0]) as market:
                pin = pinned_core(market)
            if pin != version:
                return [f"cnequity requires {CORE}=={pin}, but the engine built is {version}"]
        published = fetch(version)
        if published is None:
            return [unpublished_problem(version)] if require_published else []
        changed = differences(core, published)
    if changed:
        shown = ", ".join(changed[:10]) + (" …" if len(changed) > 10 else "")
        return [
            f"{CORE} {version} is already on PyPI with different files ({shown}); "
            "bump src/equitylake_core/pyproject.toml and cnequity's pin together"
        ]
    return []


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("dist", nargs="?", type=Path)
    parser.add_argument(
        "--require-published",
        action="store_true",
        help="fail when the built engine version is not on PyPI",
    )
    parser.add_argument(
        "--core-only",
        action="store_true",
        help="check only the engine wheel, for an independent core release",
    )
    parser.add_argument(
        "--tree",
        action="store_true",
        help="read the pin from this checkout instead of from built wheels",
    )
    args = parser.parse_args()
    if args.tree:
        problems = check_tree(require_published=args.require_published)
    elif args.dist is None:
        parser.error("dist is required unless --tree is set")
    else:
        problems = check(
            args.dist,
            require_published=args.require_published,
            core_only=args.core_only,
        )
    if problems:
        for problem in problems:
            print(problem, file=sys.stderr)
        return 1
    if args.require_published:
        print(f"{CORE}: pin is published; nothing published under that version differs")
    else:
        print(f"{CORE}: version and pin agree; nothing published under that version differs")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
