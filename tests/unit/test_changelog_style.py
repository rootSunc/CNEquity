"""CHANGELOG entries are written in Chinese and public text never links private notes."""

import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
_CJK = re.compile(r"[一-鿿]")
# A Markdown or HTML link into the ignored private/ or evidence/ trees.
_PRIVATE_LINK = re.compile(r"(\]\(|href=[\"'])(\.\./|\./|/)*(private|evidence)/")


def test_every_changelog_entry_is_chinese():
    text = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    english = [
        line for line in text.splitlines() if line.startswith("- ") and not _CJK.search(line)
    ]
    assert english == [], "CHANGELOG entries are written in Chinese"


def test_public_text_does_not_link_private_notes():
    tracked = subprocess.run(
        ["git", "ls-files", "*.md", "*.yml", "*.html"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split()
    hits = [
        f"{name}:{number}"
        for name in tracked
        if not name.startswith(("tests/", "frontend/node_modules/"))
        for number, line in enumerate(
            (ROOT / name).read_text(encoding="utf-8", errors="replace").splitlines(), 1
        )
        if _PRIVATE_LINK.search(line)
    ]
    assert hits == [], "public files link into ignored private/ or evidence/"
