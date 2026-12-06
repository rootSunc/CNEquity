"""Commit message, author, and branch checks.

Commits, authors, and branch names carry only the maintainer's identity: no AI
tool or agent names and no co-author trailers. A message has a conventional
subject and at most three sentences of prose in its body (bullets are free).

    python scripts/dev/commit_msg.py .git/COMMIT_EDITMSG   # commit-msg hook
    python scripts/dev/commit_msg.py --range BASE..HEAD     # CI, every commit

``tests/unit/test_commit_msg.py`` covers the rules.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

_AGENT = re.compile(
    r"\b(claude|codex|copilot|cursor|gemini|chatgpt|openai|anthropic|devin|aider|windsurf)\b",
    re.IGNORECASE,
)
_TRAILER = re.compile(
    r"^\s*(co-authored-by|generated[- ]by|assisted[- ]by)\s*:|generated with \[?claude",
    re.IGNORECASE | re.MULTILINE,
)
_SUBJECT = re.compile(r"^(revert: )?[a-z]+(\([\w./,-]+\))?!?: \S")
_SENTENCE_END = re.compile(r"[.!?](?=\s|$)")
_MAX_PROSE_SENTENCES = 3


def message_errors(message: str) -> list[str]:
    lines = [line for line in message.splitlines() if not line.startswith("#")]
    while lines and not lines[0].strip():
        lines.pop(0)
    if not lines:
        return ["empty commit message"]
    errors = []
    subject = lines[0]
    if subject.startswith(("Merge ", "fixup! ", "squash! ")):
        return errors
    if not _SUBJECT.match(subject):
        errors.append(f"subject is not `type(scope): summary`: {subject!r}")
    if _TRAILER.search("\n".join(lines)):
        errors.append("co-author or generated-by trailer")
    prose = " ".join(
        line.strip()
        for line in lines[1:]
        if line.strip() and not line.lstrip().startswith(("-", "*"))
    )
    sentences = len(_SENTENCE_END.findall(prose))
    if sentences > _MAX_PROSE_SENTENCES:
        errors.append(
            f"body has {sentences} prose sentences; keep it to {_MAX_PROSE_SENTENCES} "
            "or use one-line bullets"
        )
    return errors


def identity_errors(*, branch: str = "", people: tuple[str, ...] = ()) -> list[str]:
    errors = []
    if _AGENT.search(branch.replace("/", " ")):
        errors.append(f"branch name names an AI tool: {branch!r}")
    for person in people:
        if _AGENT.search(person):
            errors.append(f"author or committer names an AI tool: {person!r}")
    return errors


def _git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout.strip()


def _check_hook(path: Path) -> list[str]:
    branch = _git("rev-parse", "--abbrev-ref", "HEAD")
    people = (_git("var", "GIT_AUTHOR_IDENT"), _git("var", "GIT_COMMITTER_IDENT"))
    return message_errors(path.read_text(encoding="utf-8")) + identity_errors(
        branch="" if branch == "HEAD" else branch, people=people
    )


def _check_range(spec: str, branch: str) -> list[str]:
    errors = identity_errors(branch=branch)
    for sha in _git("rev-list", "--no-merges", spec).split():
        info = _git("show", "-s", "--format=%an <%ae>%x00%cn <%ce>%x00%B", sha)
        author, committer, body = info.split("\x00", 2)
        found = message_errors(body) + identity_errors(people=(author, committer))
        errors += [f"{sha[:10]}: {error}" for error in found]
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("message_file", nargs="?", type=Path)
    parser.add_argument("--range", dest="spec")
    parser.add_argument("--branch", default=os.environ.get("BRANCH_NAME", ""))
    args = parser.parse_args(argv)
    if args.spec:
        errors = _check_range(args.spec, args.branch)
    elif args.message_file:
        errors = _check_hook(args.message_file)
    else:
        parser.error("give a commit message file or --range")
    for error in errors:
        print(f"commit_msg: {error}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
