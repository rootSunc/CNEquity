"""Tests for CNEquity two-tier dataset layering (core vs optional)."""

from __future__ import annotations

import json

import pytest
from click.testing import CliRunner

from cnequity.cli.main import cli
from cnequity.domain.datasets import (
    DATASETS,
    core_dataset_names,
    dataset_layer,
    datasets_by_layer,
)


def test_every_dataset_belongs_to_exactly_one_layer():
    core = set(datasets_by_layer("core"))
    optional = set(datasets_by_layer("optional"))
    assert core == set(core_dataset_names())
    assert core.isdisjoint(optional)
    assert core | optional == set(DATASETS)
    for name in core:
        assert dataset_layer(name) == "core"
    for name in optional:
        assert dataset_layer(name) == "optional"
    with pytest.raises(ValueError, match="Unknown dataset layer"):
        datasets_by_layer("bogus")


def test_contract_layers_cli_outputs_counts_and_names():
    result = CliRunner().invoke(cli, ["contract", "layers", "--json"])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert data["total"] == len(DATASETS)
    assert data["core"]["count"] + data["optional"]["count"] == len(DATASETS)
    assert "daily_bars" in data["core"]["datasets"]
    assert "news_headlines" in data["optional"]["datasets"]
