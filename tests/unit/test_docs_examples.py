"""The research examples page runs as printed."""

from __future__ import annotations

import re
from pathlib import Path

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.config import load_config
from cnequity.domain.schemas import with_provenance
from cnequity.query import scan

ROOT = Path(__file__).resolve().parents[2]
_BLOCK = re.compile(r"```(python|sql|bash)\n(.*?)```", re.S)


def _blocks(lang: str) -> list[tuple[str, str]]:
    page = ROOT / "docs" / lang / "query" / "examples.md"
    return _BLOCK.findall(page.read_text(encoding="utf-8"))


def test_both_languages_print_the_same_code():
    assert _blocks("zh") == _blocks("en")


@pytest.fixture(scope="module")
def sample_config(tmp_path_factory):
    from click.testing import CliRunner

    from cnequity.cli.main import cli

    root = tmp_path_factory.mktemp("examples")
    config = root / "sample.toml"
    result = CliRunner().invoke(
        cli,
        ["init", "--profile", "sample", "--data-root", str(root / "lake")]
        + ["--config-out", str(config)],
    )
    assert result.exit_code == 0, result.output

    # The page has the reader run `cne derive adj_factors`, which goes online.
    cfg = load_config(config)
    bars = scan("daily_bars", config=cfg).select("symbol", "trade_date").collect()
    factors = with_provenance(
        bars.with_columns(adjust_type=pl.lit("hfq"), factor=pl.lit(1.0)),
        source="test",
        data_version="v1",
    )
    publish_rows(cfg, "adj_factors", factors)
    return config


def test_the_return_table_runs_on_a_trial_lake(sample_config, monkeypatch):
    monkeypatch.setenv("CNE_CONFIG", str(sample_config))
    code = next(body for kind, body in _blocks("zh") if kind == "python")
    scope: dict = {}
    exec(compile(code, "examples.md", "exec"), scope)  # noqa: S102
    assert set(scope["returns"].columns) == {"600519.SH", "000001.SZ", "300750.SZ"}
    assert scope["returns"].iloc[1:].notna().all().all()


def test_the_survivorship_query_binds_to_the_views(sample_config):
    from click.testing import CliRunner

    from cnequity.cli.main import cli

    (sql,) = [body for kind, body in _blocks("zh") if kind == "sql"]
    result = CliRunner().invoke(cli, ["query", "--config", str(sample_config), "--sql", sql])
    assert result.exit_code == 0, result.output
    assert "survivors_pct" in result.output
