"""The config template, the demo lake, the code's defaults and the docs say the same thing."""

from __future__ import annotations

import dataclasses
import re
import subprocess
from pathlib import Path

import pytest
import tomllib

from cnequity.config import load_config
from cnequity.domain.datasets import DATASETS, best_effort_dataset_names
from cnequity.domain.source_defaults import DEFAULT_SOURCE_INTERVALS

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = ROOT / "src/cnequity/config/templates/cnequity.example.toml"
EXAMPLE = tomllib.loads(TEMPLATE.read_text(encoding="utf-8"))
LANGS = ("zh", "en")


def _page(lang: str, name: str) -> str:
    return (ROOT / "docs" / lang / name).read_text(encoding="utf-8")


def test_an_omitted_setting_means_what_the_template_writes(tmp_path):
    """Pages quote one default per setting, whether or not a config extends the built-in one."""
    full, bare = tmp_path / "full.toml", tmp_path / "bare.toml"
    text = TEMPLATE.read_text(encoding="utf-8")
    full.write_text(text.replace('root = "../data/cnequity"', 'root = "lake"'), encoding="utf-8")
    bare.write_text('[data]\nroot = "lake"\n', encoding="utf-8")
    written, omitted = load_config(full), load_config(bare)
    differ = {
        field.name
        for field in dataclasses.fields(written)
        if getattr(written, field.name) != getattr(omitted, field.name)
    }
    assert differ == {
        "config_path",
        # The schedule, the host pool and the failover pairs are lists only the template holds.
        "daily_waves",
        "schedule_groups",
        "events_groups",
        "best_effort_enabled",
        "init_phases",
        "on_demand_datasets",
        "failover_datasets",
        "tdx_host_pool",
        # Unset, these follow the machine or the per-source tables, which the next test compares.
        "tdx_daily_workers",
        "adj_factor_workers",
        "derive_workers",
        "source_concurrency",
        "source_intervals",
        "sources",
    }


def test_the_template_names_every_source_with_the_interval_the_code_uses():
    # Lanes a vendor's own section paces: EastMoney's hosts, 同花顺's data pages.
    lanes = {"eastmoney_dc", "eastmoney_nid", "ths_data"}
    paced = {
        name: section["min_interval_seconds"]
        for name, section in EXAMPLE["sources"].items()
        if "min_interval_seconds" in section
    }
    assert paced == {k: v for k, v in DEFAULT_SOURCE_INTERVALS.items() if k not in lanes}


@pytest.mark.parametrize("lang", LANGS)
def test_the_configuration_page_covers_every_section_of_the_template(lang):
    page = _page(lang, "getting-started/configuration.md")
    missing = [name for name in EXAMPLE if f"[{name}" not in page]
    assert missing == []


@pytest.mark.parametrize("lang", LANGS)
def test_the_configuration_page_lists_every_environment_variable_a_user_can_set(lang):
    # Set by one process for its own children, by a build, or by the tests.
    internal = {
        "CNEQUITY_GIT_COMMIT",
        "CNE_BARS_CACHE",
        "CNE_EXECUTOR_IDLE_SECONDS",
        "CNE_LAUNCH_ID",
        "CNE_LAUNCH_SOURCE",
        "CNE_NOTIFY_MESSAGE",
        "CNE_NOTIFY_TITLE",
        "CNE_OPS_HANDLER",
        "CNE_RESULT_PATH",
        "CNE_RUN_DIRECT",
        "CNE_TEST_NO_NETWORK",
        "EQUITYLAKE_BATCH_LIMIT_MIB",
        "EQUITYLAKE_BATCH_OWNER",
        "EQUITYLAKE_PARENT_PIPE",
    }
    names: set[str] = set()
    for path in (ROOT / "src").rglob("*.py"):
        if "build" not in path.parts and "tests" not in path.parts:
            names.update(
                re.findall(
                    r'"((?:CNE|CNEQUITY|EQUITYLAKE)_[A-Z_]+)"', path.read_text(encoding="utf-8")
                )
            )
    documented = set(
        re.findall(
            r"`((?:CNE|EQUITYLAKE)_[A-Z_]+)`", _page(lang, "getting-started/configuration.md")
        )
    )
    assert documented == names - internal


def test_a_best_effort_dataset_the_config_names_is_scheduled(tmp_path):
    path = tmp_path / "c.toml"
    path.write_text(
        'extends = "builtin"\n[data]\nroot = "lake"\n[datasets]\nbest_effort = ["all"]\n'
        '[sources.tushare]\nenabled = true\ndaily = true\ntoken = "x"\n',
        encoding="utf-8",
    )
    cfg = load_config(path)
    groups = (*cfg.schedule_groups.values(), *cfg.events_groups.values())
    scheduled = {step for group in groups for step in group.steps}
    # The first two need `steps_add`, as the configuration page says; the last has no source left.
    unscheduled = {"fund_flow_ths", "sector_fund_flow", "northbound_flows"}
    assert best_effort_dataset_names() - scheduled == unscheduled


def test_the_demo_lake_probes_the_templates_hosts_first(tmp_path):
    from cnequity.cli.demo import _write_demo_toml

    _write_demo_toml(tmp_path / "demo.toml", tmp_path / "lake")
    pool = load_config(tmp_path / "demo.toml").tdx_host_pool
    assert pool == EXAMPLE["tdx_protocol"]["hosts"]["standard"]


@pytest.mark.parametrize("lang", LANGS)
def test_the_quickstart_names_the_commands_that_open_a_trial_lake(lang):
    from cnequity.cli._shared import DEMO_CONFIG, SAMPLE_CONFIG, SAMPLE_DATA_ROOT, TRIAL_READERS

    page = _page(lang, "getting-started/quickstart.md")
    (line,) = [text for text in page.splitlines() if "`cne query`" in text and "--config" in text]
    named = set(re.findall(r"`(?:cne )?([a-z]+)[^`]*`", line))
    assert TRIAL_READERS <= named
    for path in (DEMO_CONFIG, SAMPLE_CONFIG, SAMPLE_DATA_ROOT):
        assert path in page


def test_every_dataset_count_is_the_registrys():
    files = subprocess.run(
        ["git", "ls-files", "README*.md", "docs/*index.md", "docs/assets/*.svg"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    counts = {
        (name, int(number))
        for name in files
        for number in re.findall(
            r"(\d+) (?:个数据集|datasets)", (ROOT / name).read_text(encoding="utf-8")
        )
    }
    assert counts, "no page states the count; drop this test"
    assert {item for item in counts if item[1] != len(DATASETS)} == set()
