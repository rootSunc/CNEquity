"""Check the engine distribution a release ships next to cnequity.

``cnequity`` requires ``equitylake-core>=FLOOR,<NEXT``: FLOOR is the oldest
engine it is tested on (the CI jobs ``tests (engine floor, N/3)``), NEXT the next
breaking line (the next minor while the engine is 0.x). The release uploads the
engine with ``skip-existing``. Three things can go wrong, and this script stops
them:

* the engine in the tree or the built wheel falls outside that range, or the
  range does not end at the engine's next breaking line;
* the engine version is already on PyPI with different files, so a changed
  engine would be skipped and the new cnequity would run on the old one;
* with ``--require-published``, FLOOR is not on PyPI, so ``pip install .`` of a
  clone cannot resolve any engine (#80).

A core-only release may publish a version that is not on PyPI yet.

``--tree`` reads the range from the checkout, without building wheels. Pre-push
and ``prepare_release.py`` use it so main cannot move to an unpublished floor.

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


_Range = tuple[str, str]


def _key(version: str) -> tuple[int, ...]:
    return tuple(int(part) for part in version.split("."))


def next_breaking(version: str) -> str:
    """The first version that may break *version*: next minor in 0.x, else next major."""
    major, minor = _key(version)[:2]
    return f"0.{minor + 1}" if major == 0 else f"{major + 1}"


def parse_requirement(spec: str) -> _Range | None:
    """``(floor, ceiling)`` from ``equitylake-core>=F,<C``; None for another package.

    Raises ValueError for an equitylake-core requirement of any other shape.
    """
    spec = spec.split(";", 1)[0].replace(" ", "")
    cut = next((i for i, ch in enumerate(spec) if ch in "<>=!~"), len(spec))
    if spec[:cut].lower().replace("_", "-") != CORE:
        return None
    floor = ceiling = None
    for clause in spec[cut:].split(","):
        if clause.startswith(">="):
            floor = clause[2:]
        elif clause.startswith("<") and not clause.startswith("<="):
            ceiling = clause[1:]
        else:
            raise ValueError(f"{CORE} requirement must be >=FLOOR,<NEXT, not {spec!r}")
    if floor is None or ceiling is None:
        raise ValueError(f"{CORE} requirement must be >=FLOOR,<NEXT, not {spec!r}")
    return floor, ceiling


def required_core(wheel: zipfile.ZipFile) -> _Range | None:
    """The equitylake-core range a cnequity wheel requires, if any."""
    for line in _metadata(wheel):
        if line.startswith("Requires-Dist:"):
            found = parse_requirement(line.split(":", 1)[1])
            if found:
                return found
    return None


def range_problems(version: str, required: _Range | None) -> list[str]:
    """Why the engine *version* does not fit cnequity's requirement, if it does not."""
    if required is None:
        return [f"cnequity does not require {CORE}"]
    floor, ceiling = required
    spec = f"{CORE}>={floor},<{ceiling}"
    if not _key(floor) <= _key(version) < _key(ceiling):
        return [f"cnequity requires {spec}, but the engine is {version}"]
    if ceiling != next_breaking(version):
        return [
            f"cnequity requires {spec}; the range must end at the engine's next "
            f"breaking line, <{next_breaking(version)}"
        ]
    return []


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
        f"{CORE} {version} is cnequity's floor but not on PyPI; publish the engine "
        f"first (push tag core-v{version} without updating main) so pip install of "
        "this tree can resolve it"
    )


def tree_versions(root: Path = ROOT) -> tuple[str, _Range | None]:
    """The engine version in this checkout, and the range cnequity requires."""
    core = tomllib.loads((root / "src" / "equitylake_core" / "pyproject.toml").read_text())
    market = tomllib.loads((root / "pyproject.toml").read_text())
    version = core["project"]["version"]
    required = None
    for spec in market["project"]["dependencies"]:
        required = parse_requirement(spec)
        if required:
            break
    return version, required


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
    version, required = tree_versions(root)
    problems = range_problems(version, required)
    if problems:
        return problems
    assert required is not None
    if require_published and not published(required[0]):
        return [unpublished_problem(required[0])]
    return []


def check(
    dist: Path,
    fetch=published_wheel,
    *,
    require_published: bool = False,
    core_only: bool = False,
    published=version_on_pypi,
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
        floor = None
        if not core_only:
            with zipfile.ZipFile(markets[0]) as market:
                required = required_core(market)
            problems = range_problems(version, required)
            if problems:
                return problems
            assert required is not None
            floor = required[0]
        on_pypi = fetch(version)
        changed = differences(core, on_pypi) if on_pypi is not None else []
    if changed:
        shown = ", ".join(changed[:10]) + (" …" if len(changed) > 10 else "")
        return [
            f"{CORE} {version} is already on PyPI with different files ({shown}); "
            "bump src/equitylake_core/pyproject.toml"
        ]
    if require_published and floor is not None:
        floor_on_pypi = on_pypi is not None if floor == version else published(floor)
        if not floor_on_pypi:
            return [unpublished_problem(floor)]
    return []


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("dist", nargs="?", type=Path)
    parser.add_argument(
        "--require-published",
        action="store_true",
        help="fail when cnequity's floor engine version is not on PyPI",
    )
    parser.add_argument(
        "--core-only",
        action="store_true",
        help="check only the engine wheel, for an independent core release",
    )
    parser.add_argument(
        "--tree",
        action="store_true",
        help="read the range from this checkout instead of from built wheels",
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
        print(f"{CORE}: floor is published; nothing published under that version differs")
    else:
        print(f"{CORE}: version fits the range; nothing published under that version differs")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
