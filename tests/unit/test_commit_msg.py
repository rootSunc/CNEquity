import runpy
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
CHECK = runpy.run_path(str(ROOT / "scripts/dev/commit_msg.py"))
message_errors = CHECK["message_errors"]
identity_errors = CHECK["identity_errors"]


@pytest.mark.parametrize(
    "message",
    [
        "fix(daily_bars): stop the THS fallback after 12 consecutive failures\n\n"
        "During an outage it waited for every symbol. The rest now stay failed.\n",
        'feat(query)!: remove load(universe="all_a")\n\n- one\n- two\n- three\n- four\n',
        "refactor: delete the unused json_codec module\n",
        "fix(corporate_actions): store a split 送转 once beside TDX's combined row\n",
        "Merge branch 'release/v0.26.0'\n",
        "fix(x): y\n\n# Please enter the commit message. Lines starting with '#' are ignored.\n",
    ],
)
def test_maintainer_messages_pass(message):
    assert message_errors(message) == []


@pytest.mark.parametrize(
    ("message", "reason"),
    [
        ("Fix the thing\n", "subject"),
        ("fix(x): y\n\nCo-Authored-By: Claude <noreply@anthropic.com>\n", "trailer"),
        ("fix(x): y\n\n🤖 Generated with [Claude Code](https://claude.com)\n", "trailer"),
        ("fix(x): y\n\nOne. Two. Three. Four.\n", "prose sentences"),
        ("", "empty"),
    ],
)
def test_bad_messages_fail(message, reason):
    assert any(reason in error for error in message_errors(message))


def test_ai_tool_names_are_refused_in_branches_and_identities():
    assert identity_errors(branch="claude/fix-bars")
    assert identity_errors(branch="codex-audit")
    assert identity_errors(people=("Claude <noreply@anthropic.com>",))
    assert identity_errors(branch="release/v0.27.0", people=("rootSunc <a@b.c>",)) == []
