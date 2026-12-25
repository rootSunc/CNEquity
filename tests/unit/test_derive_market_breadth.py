"""``cne derive market_breadth``: stored breadth brought up to the lake's current inputs."""

import json

import polars as pl
import pytest
from click.testing import CliRunner
from tests.catalog_seed import publish_rows
from tests.unit.test_cell_decisions import BEFORE, DAY, NEXT, SH
from tests.unit.test_cell_decisions import lake as seeded  # noqa: F401 — the fixture

from cnequity.cli.main import cli
from cnequity.derive.market_breadth import compute_market_breadth
from cnequity.domain.schemas import with_provenance
from cnequity.query.breadth import compute_market_breadth_days
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.read_context import revision_store


@pytest.fixture
def lake(seeded):  # noqa: F811
    """The shared lake with a close before ``DAY`` for a stock that traded on it."""
    bars = scan_dataset(seeded, "daily_bars").collect()
    first = bars.filter((pl.col("symbol") == SH) & (pl.col("trade_date") == DAY))
    first = first.with_columns(pl.lit(BEFORE).alias("trade_date"))
    publish_rows(seeded, "daily_bars", pl.concat([bars, first]))
    return seeded


@pytest.fixture
def run(lake, monkeypatch):
    monkeypatch.setattr("cnequity.cli.maintain_cmds._cfg", lambda path: lake)
    monkeypatch.setattr("cnequity.cli.maintain_cmds.attach_log_file", lambda *a, **k: None)

    def invoke(*options, code=0):
        result = CliRunner().invoke(cli, ["derive", "market_breadth", *options])
        assert result.exit_code == code, result.output
        text = result.output
        return json.JSONDecoder().raw_decode(text[text.index("{") :])[0]

    return invoke


def keep(cfg, days=(DAY, NEXT), wrong=0.0):
    rows = pl.concat([compute_market_breadth(cfg, day) for day in days])
    off = (pl.col("trade_date") == days[0]) & (pl.col("metric_id") == "total_count")
    rows = rows.with_columns(value=pl.when(off).then(pl.col("value") + wrong).otherwise("value"))
    publish_rows(cfg, "market_breadth", with_provenance(rows, source="derived", data_version="v1"))


def held(cfg):
    rows = scan_dataset(cfg, "market_breadth").select("trade_date", "metric_id", "value")
    return rows.collect().sort("trade_date", "metric_id")


def expected(cfg, days=(DAY, NEXT)):
    rows = pl.concat([compute_market_breadth(cfg, day) for day in days])
    return rows.sort("trade_date", "metric_id")


def revision(cfg):
    return revision_store(cfg).current_pointer("market_breadth")["revision"]


def test_many_days_at_once_equal_one_day_at_a_time(lake):
    days = scan_dataset(lake, "daily_bars").collect()["trade_date"].unique().sort().to_list()
    found = list(compute_market_breadth_days(lake, days))
    assert [day for day, _ in found] == days
    assert any(not rows.is_empty() for _, rows in found)
    for day, rows in found:
        assert rows.equals(compute_market_breadth(lake, day)), day


def test_a_full_rebuild_writes_only_the_day_that_was_wrong(lake, run):
    keep(lake, wrong=5.0)
    before = scan_dataset(lake, "market_breadth").collect()

    assert run("--full")["days_changed"] == 1

    assert held(lake).equals(expected(lake))
    after = scan_dataset(lake, "market_breadth").collect()
    untouched = [f.filter(pl.col("trade_date") == NEXT).sort("metric_id") for f in (before, after)]
    assert untouched[0].equals(untouched[1].select(untouched[0].columns))


def test_a_rebuild_that_finds_nothing_different_commits_no_rows(lake, run):
    keep(lake)
    before = revision(lake)
    assert run("--full")["days_changed"] == 0
    assert revision(lake) == before
    # What the days were computed from is on record all the same: nothing is left to do.
    assert run()["days"] < 2


def test_without_options_only_days_whose_inputs_changed_are_recomputed(lake, run):
    keep(lake)
    run()
    bars = scan_dataset(lake, "daily_bars").collect()
    here = (pl.col("symbol") == SH) & (pl.col("trade_date") == NEXT)
    lower = pl.when(here).then(pl.col("close") - 0.5).otherwise("close").alias("close")
    publish_rows(lake, "daily_bars", bars.with_columns(lower))

    report = run()

    assert report["last"] == str(NEXT)
    assert held(lake).equals(expected(lake))


def test_a_window_leaves_the_days_outside_it(lake, run):
    keep(lake, wrong=5.0)
    before = held(lake)
    assert run("--start", str(NEXT))["days_changed"] == 0
    assert held(lake).equals(before)
    assert run("--end", str(DAY))["days_changed"] == 1
    assert held(lake).equals(expected(lake))


def test_missing_days_are_added(lake, run):
    keep(lake, days=(DAY,))
    run()
    assert held(lake).equals(expected(lake))


def test_a_stored_day_without_an_answer_keeps_its_rows_and_fails_the_command(
    lake,
    run,
    monkeypatch,
):
    keep(lake)
    before = held(lake)

    def none_for_next(cfg, days):
        for day, rows in compute_market_breadth_days(cfg, days):
            yield day, rows.clear() if day == NEXT else rows

    monkeypatch.setattr("cnequity.derive.market_breadth.compute_market_breadth_days", none_for_next)
    assert run("--full", code=1)["days_without_result"] == [str(NEXT)]
    assert held(lake).equals(before)
