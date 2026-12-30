"""What cnequity promises its users: every `cne` command and option, and `cnequity.query`.

Removing or renaming any of it breaks someone's scripts, so it is a deliberate
change: regenerate the snapshot and say so in CHANGELOG.md.

    python tests/unit/test_public_surface.py > tests/unit/public_surface.txt
"""

from __future__ import annotations

from pathlib import Path

from equitylake_core.app.cli import public_surface

SNAPSHOT = Path(__file__).with_name("public_surface.txt")
MODULES = (
    "cnequity.query",
    "cnequity.query.evidence",
    "cnequity.query.runs",
    "cnequity.query.sources",
    "cnequity.query.symbols",
    "cnequity.query.trading_status",
)


def current() -> list[str]:
    from cnequity.cli.main import cli

    return public_surface(cli, "cne", MODULES)


def test_the_public_surface_matches_its_snapshot():
    pinned = SNAPSHOT.read_text(encoding="utf-8").splitlines()
    now = current()
    added, removed = sorted(set(now) - set(pinned)), sorted(set(pinned) - set(now))
    assert not added and not removed, (
        f"cnequity's public surface changed (added {added}, removed {removed}); if that is "
        "meant, regenerate public_surface.txt (see this module's docstring) and note it "
        "in CHANGELOG.md"
    )


if __name__ == "__main__":
    print("\n".join(current()))
