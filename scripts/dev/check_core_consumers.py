"""Run the market packages against one candidate equitylake-core wheel.

A core release builds its wheel before that version is on PyPI, so each market
is installed from its checkout and the wheel replaces the editable engine.
CNEquity is this repository. USEquity is checked when ``USEQUITY_ROOT`` or a
sibling ``USEquity`` checkout is present; pass ``--require-usequity`` to fail
when it is not.

Usage:
  ``python scripts/dev/check_core_consumers.py dist/equitylake_core-*.whl``
  ``python scripts/dev/check_core_consumers.py WHEEL --full``
"""

from __future__ import annotations

import argparse
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CNE_TESTS = (
    "tests/unit/test_core_boundary.py",
    "tests/unit/test_mcp_server.py",
    "tests/unit/test_mcp_failures.py",
    "src/equitylake_core/tests/test_core_scan.py",
    "src/equitylake_core/tests/test_core_lake.py",
)


def _run(command: list[str], cwd: Path) -> None:
    print("+", " ".join(command), flush=True)
    subprocess.run(command, cwd=cwd, check=True)


def _wheel_import(python: Path) -> None:
    _run(
        [
            str(python),
            "-c",
            "from pathlib import Path; import equitylake_core; "
            "path = Path(equitylake_core.__file__).resolve(); "
            "assert 'site-packages' in path.parts, path; print(path)",
        ],
        ROOT,
    )


def _usequity_root() -> Path | None:
    override = os.environ.get("USEQUITY_ROOT")
    if override:
        return Path(override)
    sibling = ROOT.parent / "USEquity"
    return sibling if (sibling / "pyproject.toml").is_file() else None


def check(wheel: Path, *, full: bool, require_usequity: bool) -> None:
    wheel = wheel.resolve()
    if not wheel.is_file():
        raise SystemExit(f"no engine wheel at {wheel}")

    _run(["uv", "sync", "--frozen"], ROOT)
    _run(["uv", "pip", "install", "--reinstall", "--no-deps", str(wheel)], ROOT)
    python = ROOT / ".venv" / "bin" / "python"
    _wheel_import(python)
    tests = ["tests"] if full else list(CNE_TESTS)
    _run([str(python), "-m", "pytest", "-q", *tests], ROOT)

    usequity = _usequity_root()
    if usequity is None:
        if require_usequity:
            raise SystemExit("USEquity checkout not found; set USEQUITY_ROOT")
        print("USEquity checkout not found; skipped")
        return
    command = ["sh", "scripts/check_core_wheel.sh", str(wheel)]
    if full:
        command.append("--full")
    _run(command, usequity)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--full", action="store_true", help="run each market's full test suite")
    parser.add_argument(
        "--require-usequity",
        action="store_true",
        help="fail when the USEquity checkout is missing",
    )
    args = parser.parse_args()
    check(args.wheel, full=args.full, require_usequity=args.require_usequity)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
