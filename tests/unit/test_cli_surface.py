"""The shape of the top-level command surface, as opposed to what any one does.

Twenty-five flat top-level entries is what these guards exist to stop coming
back: four clusters of near-synonyms sat side by side (`audit` / `verify` /
`verify-bars` / `stability` / `status`), and a deprecated alias outlived its own
removal notice by a whole minor version. Both are drift nothing else catches —
`--help` is the one part of the CLI no test reads.
"""

from __future__ import annotations

import click
import pytest
from click.testing import CliRunner

from cnequity.cli._root import MOVED, SECTIONS
from cnequity.cli.main import cli


def _top_level() -> list[str]:
    return cli.list_commands(click.Context(cli))


def test_every_command_is_assigned_a_help_section():
    """An unsectioned command still prints, under "Other" — which is the bug."""
    sectioned = {name for _, names in SECTIONS for name in names}
    unassigned = sorted(set(_top_level()) - sectioned)
    assert not unassigned, (
        f"{unassigned} would land under 'Other' in `cne --help`; "
        "add each to the right section in cnequity.cli._root.SECTIONS"
    )


def test_sections_do_not_name_commands_that_no_longer_exist():
    registered = set(_top_level())
    stale = sorted({name for _, names in SECTIONS for name in names} - registered)
    assert not stale, f"SECTIONS names commands that are not registered: {stale}"


def test_help_prints_sections_and_no_leftovers():
    result = CliRunner().invoke(cli, ["--help"])
    assert result.exit_code == 0
    for title, _ in SECTIONS:
        assert f"{title}:" in result.output
    assert "Other:" not in result.output


def test_root_config_option_works_before_subcommand_and_beats_envvar(tmp_path, monkeypatch):
    from cnequity.cli._shared import config_is_implicit

    root_cfg = tmp_path / "root.toml"
    sub_cfg = tmp_path / "sub.toml"
    env_cfg = tmp_path / "env.toml"
    for p in (root_cfg, sub_cfg, env_cfg):
        p.write_text("", encoding="utf-8")

    seen: list[tuple[str, bool]] = []

    @cli.command("_test_root_cfg_probe", hidden=True)
    @click.option(
        "--config",
        "config_path",
        default=None,
        callback=__import__("cnequity.cli._shared", fromlist=["_implicit_config"])._implicit_config,
        envvar="CNE_CONFIG",
    )
    def _probe(config_path: str):
        seen.append((config_path, config_is_implicit()))

    try:
        monkeypatch.setenv("CNE_CONFIG", str(env_cfg))
        res1 = CliRunner().invoke(cli, ["--config", str(root_cfg), "_test_root_cfg_probe"])
        assert res1.exit_code == 0, res1.output
        assert seen[-1] == (str(root_cfg), False)

        # Subcommand --config still takes precedence over root --config.
        res2 = CliRunner().invoke(
            cli, ["--config", str(root_cfg), "_test_root_cfg_probe", "--config", str(sub_cfg)]
        )
        assert res2.exit_code == 0, res2.output
        assert seen[-1] == (str(sub_cfg), False)
    finally:
        cli.commands.pop("_test_root_cfg_probe", None)


@pytest.mark.parametrize("name", sorted(MOVED))
def test_a_moved_command_names_its_replacement(name: str):
    """The point of MOVED: the error says where the command went."""
    assert name not in _top_level(), f"{name} is registered, so it has not moved"
    result = CliRunner().invoke(cli, [name])
    assert result.exit_code != 0
    assert MOVED[name] in result.output


def test_moved_replacements_are_reachable_commands():
    """A hint pointing at a command that does not exist is worse than none."""
    for old, replacement in MOVED.items():
        words = replacement.split()
        assert words[0] == "cne", replacement
        command: click.Command = cli
        # Walk only as deep as the groups go: the first word that is not a
        # subcommand is an option or its value (`--profile demo`), not a name
        # to resolve.
        depth = 0
        for word in words[1:]:
            if not isinstance(command, click.Group) or word.startswith("-"):
                break
            found = command.get_command(click.Context(command), word)
            if found is None:
                break
            command = found
            depth += 1
        assert depth, f"{old} -> {replacement}: `{words[1]}` is not a command"
        assert command is not cli, f"{old} -> {replacement} resolves to nothing"


def test_the_run_group_carries_the_whole_run_lifecycle():
    run = cli.get_command(click.Context(cli), "run")
    assert isinstance(run, click.Group)
    assert set(run.list_commands(click.Context(run))) == {
        "daily",
        "events",
        "retry",
        "compact",
        "clean",
        "maintain",
    }


def test_ths_official_capture_does_not_collide_with_the_lake_snapshot():
    """Two unrelated `snapshot` commands was the collision this rename removed."""
    ctx = click.Context(cli)
    group = cli.get_command(ctx, "ths-official")
    assert isinstance(group, click.Group)
    names = group.list_commands(click.Context(group))
    assert "capture" in names
    assert "snapshot" not in names


@pytest.mark.usefixtures("chinese_output")
def test_a_moved_config_action_is_answered_like_a_moved_command():
    """`_root.MOVED` answers a moved command; an argument is not a command, and
    `cne config init` is the first thing a new lake ever runs — Click's own
    rejection names every valid spelling except the one the caller needs."""
    from cnequity.cli.setup_cmds import CONFIG_ACTIONS, CONFIG_ACTIONS_MOVED

    result = CliRunner().invoke(cli, ["config", "init"])

    assert result.exit_code != 0
    assert "已改名" in result.output
    assert "cne config create" in result.output
    # The moved spellings and the live ones must not overlap, or one shadows
    # the other depending on which check runs first.
    assert not set(CONFIG_ACTIONS_MOVED) & set(CONFIG_ACTIONS)


def test_an_unknown_config_action_still_names_the_valid_ones():
    """Dropping the Choice must not cost the ordinary error its usefulness."""
    result = CliRunner().invoke(cli, ["config", "nonsense"])

    assert result.exit_code != 0
    for action in ("validate", "create", "diff"):
        assert action in result.output


def test_the_cli_reference_indexes_every_top_level_command():
    """Every command group must reach the generated effects reference."""
    from pathlib import Path

    reference = (
        Path(__file__).resolve().parents[2] / "docs" / "zh" / "operations" / "cli-surface.md"
    )
    index = reference.read_text(encoding="utf-8").split("## 改名对照")[0]
    missing = sorted(n for n in _top_level() if f"`cne {n}" not in index)
    assert not missing, (
        f"{missing} are registered but absent from the 命令一览 table in {reference.name}"
    )


def test_the_cli_reference_documents_every_move():
    """Same for the rename table: an old spelling users may type must be listed."""
    from pathlib import Path

    reference = (
        Path(__file__).resolve().parents[2] / "docs" / "zh" / "operations" / "cli-surface.md"
    )
    text = reference.read_text(encoding="utf-8")
    assert "## 改名对照" in text, "the rename table is gone"
    # Bound it to that one section. The per-command sections below it also say
    # "原 `cne stability`" and similar, which would make any spelling look
    # documented no matter what the table actually lists.
    table = text.split("## 改名对照", 1)[1].split("\n## ", 1)[0]
    missing = sorted(old for old in MOVED if f"`cne {old}" not in table)
    assert not missing, f"MOVED lists {missing}, which the rename table does not"


def test_delisted_backfill_names_the_canonical_path():
    group = cli.get_command(click.Context(cli), "delisted")
    assert isinstance(group, click.Group)
    assert group.list_commands(click.Context(group)) == ["status"]
    result = CliRunner().invoke(cli, ["delisted", "backfill"])
    assert result.exit_code != 0
    assert "cne backfill daily_bars --profile delisted --start <date>" in result.output


@pytest.mark.parametrize(
    "argv",
    [
        ["STATUS", "--help"],
        ["run", "DAILY", "--help"],
        ["SOURCES", "POLICY", "--help"],
        ["ths-official", "CAPTURE", "--help"],
    ],
)
def test_command_names_are_case_insensitive(argv):
    """`cne STATUS` was a dead end: no match, and no suggestion either.

    Click offers a suggestion by edit distance, and an all-caps spelling is too
    far from its own lowercase to make the cut — so the error named no way
    forward, while `cne Status` did get one.
    """
    result = CliRunner().invoke(cli, argv)
    assert result.exit_code == 0, result.output


def test_a_prefix_is_not_silently_resolved():
    """Case-insensitivity must not turn into guessing at abbreviations."""
    result = CliRunner().invoke(cli, ["stat"])
    assert result.exit_code != 0
    assert "No such command" in result.output
    # …but it should still point at the candidates.
    assert "stats" in result.output and "status" in result.output


def test_the_config_action_accepts_any_case(tmp_path):
    """A free-form argument bypasses `token_normalize_func`; the body normalises."""
    out = tmp_path / "cnequity.toml"
    result = CliRunner().invoke(
        cli, ["config", "CREATE", "--config", str(out), "--data-root", str(tmp_path / "lake")]
    )
    assert result.exit_code == 0, result.output
    assert out.is_file()
    # The moved spelling is answered whatever its case.
    moved = CliRunner().invoke(cli, ["config", "INIT", "--config", str(out)])
    assert moved.exit_code != 0
    assert "cne config create" in moved.output


@pytest.mark.usefixtures("chinese_output")
def test_resilience_refuses_a_config_path_that_does_not_exist():
    """It reads the registry, not the lake — but a typo must not pass silently."""
    result = CliRunner().invoke(cli, ["sources", "resilience", "--config", "/nope/missing.toml"])
    assert result.exit_code != 0
    assert "找不到配置" in result.output
    # Without an explicit --config it still answers, because it needs no lake.
    bare = CliRunner().invoke(cli, ["sources", "resilience"])
    assert bare.exit_code == 0, bare.output


@pytest.mark.usefixtures("chinese_output")
def test_backfill_refuses_a_reversed_date_range(tmp_path):
    """A transposed range used to cost a full sweep and still report success.

    The walk had no days in it, the step raised, the engine logged the
    traceback — and the command printed status=success with rows_written=0.
    """
    cfg = tmp_path / "cnequity.toml"
    cfg.write_text(f'[data]\nroot = "{(tmp_path / "lake").as_posix()}"\n', encoding="utf-8")
    result = CliRunner().invoke(
        cli,
        [
            "backfill",
            "daily_bars",
            "--config",
            str(cfg),
            "--start",
            "2026-01-02",
            "--end",
            "2026-01-01",
        ],
    )
    assert result.exit_code != 0
    assert "--start 必须早于或等于 --end" in result.output


@pytest.mark.usefixtures("chinese_output")
def test_verify_refuses_a_dataset_name_it_does_not_know(tmp_path):
    """A misspelt `--dataset` reported 覆盖完整 and exited 0."""
    cfg = tmp_path / "cnequity.toml"
    cfg.write_text(f'[data]\nroot = "{(tmp_path / "lake").as_posix()}"\n', encoding="utf-8")
    result = CliRunner().invoke(cli, ["verify", "--dataset", "daily_bar", "--config", str(cfg)])
    assert result.exit_code != 0
    assert "未知数据集 'daily_bar'" in result.output
    assert "daily_bars" in result.output, "a near miss should be offered"


@pytest.mark.parametrize(
    ("argv", "needle"),
    [
        (["verify", "--dataset", "DAILY_BARS"], "未知数据集"),
        (["contract", "show", "--dataset", "DAILY_BARS"], "KeyError"),
        (["stats", "show", "--dataset", "DAILY_BARS"], "unknown"),
    ],
)
def test_registry_names_are_case_insensitive(argv, needle, tmp_path):
    """Registry names are lower case, so a name typed in caps must still resolve.

    Only commands that read. `cne backfill` and `cne derive` reach the worker
    pool and the network — an earlier version of this ran them and hung the
    suite instead of testing a name; their resolvers are checked directly
    below.
    """
    cfg = tmp_path / "cnequity.toml"
    cfg.write_text(f'[data]\nroot = "{(tmp_path / "lake").as_posix()}"\n', encoding="utf-8")
    result = CliRunner().invoke(cli, [*argv, "--config", str(cfg)])
    # Whatever else happens, it must not be rejected for the *name*.
    assert needle not in (result.output or ""), result.output


@pytest.mark.parametrize("typed", ["DAILY_BARS", "Daily_Bars", "daily_bars"])
def test_a_dataset_name_resolves_whatever_its_case(typed):
    """Checked at the resolver, which is where the normalisation lives."""
    from cnequity.cli.backfill_cmds import _require_known_dataset

    assert _require_known_dataset(typed) == "daily_bars"


def test_a_derive_target_resolves_whatever_its_case(tmp_path, monkeypatch):
    """`cne derive` lower-cases its target before the registry lookup."""
    from cnequity.cli import maintain_cmds

    # Every input is published.
    monkeypatch.setattr("cnequity.query.parquet_scan.has_dataset", lambda *a, **kw: True)

    seen: list[str] = []
    monkeypatch.setattr(
        maintain_cmds,
        "compute_adj_factors",
        lambda cfg, full=False, output=None: (
            seen.append("called") or type("R", (), {"rows": 0, "failed": [], "fail_ratio": 0.0})()
        ),
    )
    cfg = tmp_path / "cnequity.toml"
    cfg.write_text(f'[data]\nroot = "{(tmp_path / "lake").as_posix()}"\n', encoding="utf-8")
    result = CliRunner().invoke(cli, ["derive", "ADJ_FACTORS", "--config", str(cfg)])
    assert "未知的 derive 目标" not in result.output, result.output
    assert seen, "the target was not resolved to adj_factors"


def test_help_is_not_a_failure(caplog):
    """`--help` on a subcommand logged an unhandled error, traceback and all.

    Click's `Exit` derives from RuntimeError, so the catch-all that records
    failures swallowed the one command every user types first. `SystemExit`
    never reached it — it is a BaseException — which is why a non-zero exit
    from `status --datasets` stayed quiet and this did not.
    """
    import logging

    for args in (["--help"], ["query", "--help"], ["run", "daily", "--help"]):
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="cnequity.cli"):
            result = CliRunner().invoke(cli, args)
        assert result.exit_code == 0, result.output
        assert "Usage:" in result.output
        assert not caplog.records, f"`cne {' '.join(args)}` logged {caplog.records}"


def test_a_real_failure_is_still_recorded(caplog):
    """The other half: quieting `--help` must not quiet actual failures."""
    import logging

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="cnequity.cli"):
        result = CliRunner().invoke(cli, ["query", "--nosuchoption"])

    assert result.exit_code != 0
    assert caplog.records, "a usage error must still leave a record"
