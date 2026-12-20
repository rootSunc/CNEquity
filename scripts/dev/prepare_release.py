"""Make the mechanical edits of a release-prep commit, then say what is left.

    python scripts/dev/prepare_release.py 0.27.0 "一句话摘要"

Sets the version everywhere it is written down, writes the release's dataset
contract, dates the changelog, and compares the contract with the previous tag.
It does not write prose: the upgrade row in installation.md (zh and en) and any
contracts/migrations/X.Y.Z/<dataset>.md a breaking change needs are listed for
you to write, and the script exits 1 until they exist.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")


def current_version() -> str:
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    match = re.search(r'^version = "([^"]+)"', text, re.M)
    if match is None:
        raise SystemExit("pyproject.toml has no version line")
    return match.group(1)


def substitute(path: str, pattern: str, replacement: str, *, count: int = 1) -> None:
    file = ROOT / path
    text = file.read_text(encoding="utf-8")
    new, made = re.subn(pattern, replacement, text, flags=re.M)
    if made != count:
        raise SystemExit(f"{path}: expected {count} match(es) of {pattern!r}, found {made}")
    file.write_text(new, encoding="utf-8")


def bump(old: str, new: str) -> None:
    o, n = re.escape(old), new
    substitute("pyproject.toml", rf'^version = "{o}"', f'version = "{n}"')
    substitute("pyproject.toml", rf"contracts/v{o}\.json", f"contracts/v{n}.json")
    substitute("src/cnequity/__init__.py", rf'^__version__ = "{o}"', f'__version__ = "{n}"')
    substitute("CITATION.cff", rf"^version: {o}$", f"version: {n}")
    substitute("docs/site.py", rf'"doc_version", "{o}"', f'"doc_version", "{n}"')
    substitute("server.json", rf'"version": "{o}"', f'"version": "{n}"', count=2)
    substitute("uv.lock", rf'(^name = "cnequity"\nversion = )"{o}"', rf'\g<1>"{n}"')


def date_changelog(version: str, day: str, summary: str) -> None:
    file = ROOT / "CHANGELOG.md"
    text = file.read_text(encoding="utf-8")
    if f"## [{version}]" in text:
        raise SystemExit(f"CHANGELOG.md already has a {version} heading")
    marker = "## [Unreleased]\n"
    start = text.index(marker) + len(marker)
    following = text.find("\n## [", start)
    if not text[start:following].strip():
        raise SystemExit("CHANGELOG.md: nothing under [Unreleased] to release")
    heading = f"\n## [{version}] — {day} · {summary}\n"
    file.write_text(text[:start] + heading + text[start:], encoding="utf-8")


def write_contract(version: str) -> Path:
    out = ROOT / "contracts" / f"v{version}.json"
    subprocess.run(
        [sys.executable, "-m", "cnequity", "contract", "show", "--out", str(out)],
        cwd=ROOT,
        check=True,
    )
    return out


def contract_gaps(version: str, contract: Path) -> list[str]:
    """What the contract check still refuses: a schema bump or migration note."""
    report = ROOT / "build" / f"contract-diff-{version}.json"
    report.parent.mkdir(exist_ok=True)
    subprocess.run(
        [
            sys.executable,
            "scripts/dev/check_release_contract.py",
            "--current",
            str(contract),
            "--output",
            str(report),
        ],
        cwd=ROOT,
        check=False,
    )
    try:
        return list(json.loads(report.read_text(encoding="utf-8"))["policy_errors"])
    except (OSError, ValueError, KeyError):
        return [f"read {report.relative_to(ROOT)}: the contract check wrote no report"]


def upgrade_rows_missing(version: str) -> list[str]:
    return [
        f"add a `| {version} |` row to docs/{lang}/getting-started/installation.md"
        for lang in ("zh", "en")
        if f"| {version} |"
        not in (ROOT / f"docs/{lang}/getting-started/installation.md").read_text(encoding="utf-8")
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("version")
    parser.add_argument("summary", help="the one-line summary after the changelog date")
    parser.add_argument("--date", default=dt.date.today().isoformat())
    args = parser.parse_args()
    if not VERSION_RE.match(args.version):
        parser.error("version must be X.Y.Z")
    old = current_version()
    if old != args.version:
        bump(old, args.version)
        date_changelog(args.version, args.date, args.summary)
        print(f"version {old} -> {args.version}; changelog dated {args.date}")
    contract = write_contract(args.version)
    print(f"wrote {contract.relative_to(ROOT)}")
    todo = upgrade_rows_missing(args.version) + contract_gaps(args.version, contract)
    published = subprocess.run(
        [
            sys.executable,
            "scripts/dev/check_core_release.py",
            "--tree",
            "--require-published",
        ],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if published.returncode != 0:
        detail = (published.stderr or published.stdout).strip() or "pinned engine is not on PyPI"
        todo.append(
            "publish the pinned equitylake-core first "
            f"(push tag core-v… without updating main): {detail}"
        )
    if todo:
        print("\nStill to do by hand:")
        for item in todo:
            print(f"  - {item}")
        print("Then: python scripts/dev/doc_translations.py --mark getting-started/installation.md")
        return 1
    print("\nNothing left for the script; run the tests and commit.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
