"""Reject local/private materials from built wheel and source archive."""

from __future__ import annotations

import argparse
import tarfile
import zipfile
from pathlib import PurePosixPath

RETIRED = {
    "china_egress_backfill.sh",
    "probe_ths_official_limits.py",
    "retry_init_finalize.py",
    "run_init_2016.py",
}
LOCAL_CONFIGS = {"cnequity.toml", "cnequity.demo.toml", "cnequity.sample.toml"}
TEMPLATE = "cnequity/config/templates/cnequity.example.toml"
REQUIRED_FILES = (TEMPLATE, "cnequity/domain/seeds/bse_code_mapping.json")


#: The two distributions built from this repository, by the name their archives start with.
#: Each must carry none of the other's package.
FOREIGN = {"cnequity": "equitylake_core", "equitylake_core": "cnequity"}


def distribution_of(archive: str) -> str:
    name = PurePosixPath(archive).name
    for dist in FOREIGN:
        if name.startswith(f"{dist}-"):
            return dist
    raise ValueError(f"{archive}: neither a cnequity nor an equitylake_core archive")


def check_members(names: list[str], dist: str = "cnequity") -> list[str]:
    bad = []
    foreign = FOREIGN[dist]
    for name in names:
        path = PurePosixPath(name)
        if (
            "private" in path.parts
            or "evidence" in path.parts
            or path.name == "AGENTS.md"
            or path.name.startswith(".env")
            or path.name.endswith(".local.toml")
            or path.name in RETIRED | LOCAL_CONFIGS
        ):
            bad.append(name)
        elif foreign in path.parts:
            bad.append(name)
    if dist != "cnequity":
        return bad
    for required in REQUIRED_FILES:
        if not any(name.endswith(required) for name in names):
            bad.append(f"missing {required}")
    return bad


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("archives", nargs="+")
    args = parser.parse_args()
    for archive in args.archives:
        if archive.endswith(".whl"):
            with zipfile.ZipFile(archive) as handle:
                names = handle.namelist()
        elif archive.endswith(".tar.gz"):
            with tarfile.open(archive) as handle:
                names = handle.getnames()
        else:
            parser.error(f"unsupported archive: {archive}")
        if bad := check_members(names, distribution_of(archive)):
            print(f"{archive}: unexpected or missing package members: {bad}")
            return 1
        print(f"{archive}: {len(names)} members checked")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
