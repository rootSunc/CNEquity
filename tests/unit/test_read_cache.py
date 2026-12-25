"""The on-disk answer cache keeps one answer per slot and never grows with the lake's history."""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl
import pytest
from tests.catalog_seed import publish_rows
from tests.unit.test_lake_write import _bars

from cnequity.config import Config
from cnequity.orchestrator import upkeep
from cnequity.quality import planned_coverage
from cnequity.quality.planned_coverage import answered_entities_on, ledger, planned
from cnequity.quality.verify import covered_through, last_published_day
from cnequity.query import catalog_read
from cnequity.query.reader import list_datasets
from cnequity.services import readiness as readiness_module
from cnequity.services.debts import debts
from cnequity.services.readiness import readiness
from cnequity.services.today import today
from cnequity.storage import instrument_catalog, read_cache
from cnequity.storage.instrument_catalog import load_curated_trading_status
from cnequity.storage.published import catalog_published, day_digests
from cnequity.storage.read_cache import MISS, ReadCache
from equitylake_core import snapshot_store
from equitylake_core.plan import Scope


@pytest.fixture
def cache_home(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    monkeypatch.setattr(read_cache, "_emptied", set())
    return tmp_path / "cache"


def _bytes(folder) -> int:
    return sum(path.stat().st_size for path in folder.rglob("*.pickle"))


def test_a_new_stamp_replaces_the_answer_the_old_one_had(tmp_path, cache_home):
    cache = ReadCache("demo")
    cache.put(tmp_path, "daily_bars", ("rev", 0), date(2024, 1, 2))
    cache.put(tmp_path, "other", ("rev", 0), None)
    size = _bytes(cache_home)
    for revision in range(1, 101):
        cache.put(tmp_path, "daily_bars", ("rev", revision), date(2024, 1, 2))
    assert _bytes(cache_home) == size

    again = ReadCache("demo")  # what the next command sees
    assert again.get(tmp_path, "daily_bars", ("rev", 100)) == date(2024, 1, 2)
    assert again.get(tmp_path, "daily_bars", ("rev", 99)) is MISS
    assert again.get(tmp_path, "other", ("rev", 0)) is None
    assert again.get(tmp_path, "never", ("rev", 0)) is MISS


def test_the_slots_written_longest_ago_make_room(tmp_path, cache_home):
    cache = ReadCache("demo", max_bytes=10_000)
    for slot in range(10):
        cache.put(tmp_path, slot, 1, "x" * 3000)
    cache.put(tmp_path, 8, 2, "y" * 3000)
    kept = [slot for slot in range(10) if ReadCache("demo").get(tmp_path, slot, 1) is not MISS]
    assert kept == [7, 9]
    assert ReadCache("demo").get(tmp_path, 8, 2) == "y" * 3000
    assert _bytes(cache_home) < 11_000


def test_two_commands_keep_each_others_answers(tmp_path, cache_home):
    one, two = ReadCache("demo"), ReadCache("demo")
    assert one.get(tmp_path, "a", 1) is MISS and two.get(tmp_path, "b", 1) is MISS
    one.put(tmp_path, "a", 1, "first")
    two.put(tmp_path, "b", 1, "second")
    later = ReadCache("demo")
    assert (later.get(tmp_path, "a", 1), later.get(tmp_path, "b", 1)) == ("first", "second")


def test_an_answer_of_another_version_or_layout_is_not_read(tmp_path, cache_home):
    ReadCache("demo", version=1).put(tmp_path, "a", 1, "old meaning")
    assert ReadCache("demo", version=2).get(tmp_path, "a", 1) is MISS
    snapshot_store.save_any(tmp_path, "demo", {"version": 1, "items": {("a", 1): "0.30.0"}})
    assert ReadCache("demo").get(tmp_path, "a", 1) is MISS


def test_the_whole_frames_0_30_0_kept_are_given_back(tmp_path, cache_home):
    for name in ("trading_status", "planned", "answered_cells", "answered_on", "published_tables"):
        snapshot_store.save_any(tmp_path, name, {"version": 1, "items": {1: "x" * 100_000}})
    ReadCache("demo").put(tmp_path, "a", 1, "answer")
    assert _bytes(cache_home) < 1000


def test_nothing_is_written_when_the_cache_is_off(tmp_path, cache_home, monkeypatch):
    monkeypatch.setenv("EQUITYLAKE_READ_CACHE", "0")
    ReadCache("demo").put(tmp_path, "a", 1, "answer")
    assert not cache_home.exists()


def _ask_everything(cfg: Config, last: date) -> None:
    load_curated_trading_status(cfg, start=last - timedelta(days=30), end=last)
    with ledger(cfg) as catalog:
        planned(cfg, catalog, Scope(last - timedelta(days=30), last), ["daily_bars"])
    answered_entities_on(cfg, "daily_bars", last)
    covered_through(cfg, "daily_bars")
    last_published_day(cfg, "daily_bars")
    catalog_published(cfg, "daily_bars")
    day_digests(cfg, "daily_bars")
    list_datasets(config=cfg)
    readiness(cfg)
    today(cfg)


def _status(day: date, symbols: list[str]) -> pl.DataFrame:
    bars = _bars(day, dict.fromkeys(symbols, 1.0))
    return bars.select("symbol", "trade_date", "source", "data_version", "fetched_at").with_columns(
        is_trading=pl.lit(True), status=pl.lit("normal"), is_st=pl.lit(False)
    )


def test_the_cache_does_not_grow_with_every_commit(tmp_path, cache_home):
    cfg = Config(data_root=tmp_path / "data")
    symbols = [f"{600000 + n}.SH" for n in range(300)]
    first = date(2024, 1, 2)
    publish_rows(cfg, "trading_status", _status(first, symbols))
    sizes = []
    for commit in range(4):
        # The same day again with other prices: a revision more, not a row more.
        publish_rows(cfg, "daily_bars", _bars(first, dict.fromkeys(symbols, 10.0 + commit)))
        _ask_everything(cfg, first)
        sizes.append(_bytes(cache_home))
    assert max(sizes[1:]) - sizes[1] < 2_000, sizes
    # Neither do the frames this process holds.
    assert len({key[1] for key in planned_coverage._PLANNED if str(tmp_path) in key[0]}) == 1
    assert len({key[1] for key in instrument_catalog._STATUS if str(tmp_path) in key[0]}) == 1
    catalog_read.close(cfg)


def test_status_does_not_count_outstanding_keys_and_readiness_still_does(
    tmp_path, cache_home, monkeypatch
):
    cfg = Config(data_root=tmp_path / "data")
    publish_rows(cfg, "daily_bars", _bars(date(2024, 1, 2), {"600000.SH": 10.0}))
    asked = []
    monkeypatch.setattr(
        readiness_module,
        "outstanding_keys",
        lambda config, names: asked.append(1) or {"daily_bars": 3},
    )
    today(cfg)
    assert asked == []
    uncounted = readiness(cfg, scope=False, outstanding=False)
    assert uncounted.outstanding is None and asked == []
    # A verdict kept without the count is never served to a caller who wants it.
    counted = readiness(cfg, scope=False)
    assert counted.summary()["outstanding_keys"] == {"daily_bars": 3}
    assert counted.code == uncounted.code
    assert readiness(cfg, scope=False).outstanding == {"daily_bars": 3} and len(asked) == 1


def test_debts_are_kept_for_one_snapshot(tmp_path, cache_home, monkeypatch):
    cfg = Config(data_root=tmp_path / "data")
    publish_rows(cfg, "daily_bars", _bars(date(2024, 1, 2), {"600000.SH": 10.0}))
    plans = []
    real = planned_coverage.planned

    def counting(*args, **kwargs):
        plans.append(1)
        return real(*args, **kwargs)

    monkeypatch.setattr(planned_coverage, "planned", counting)
    monkeypatch.setattr(upkeep, "kept_current", lambda config, name, **_: name == "daily_bars")
    found = debts(cfg)
    assert debts(cfg) == found and len(plans) == 1
    publish_rows(cfg, "daily_bars", _bars(date(2024, 1, 3), {"600000.SH": 10.5}))
    debts(cfg)
    assert len(plans) == 2


def test_lost_days_are_owed_even_when_no_dataset_is_kept_current(tmp_path, cache_home, monkeypatch):
    cfg = Config(data_root=tmp_path / "data")
    publish_rows(cfg, "daily_bars", _bars(date(2024, 1, 2), {"600000.SH": 10.0}))
    monkeypatch.setattr(upkeep, "kept_current", lambda config, name, **_: False)
    lost = {"dataset": ["x"], "cells": [2], "first": ["2026-11-05"], "reason": ["gone"]}
    monkeypatch.setattr("equitylake_core.coverage.lost_summary", lambda catalog: pl.DataFrame(lost))
    assert [(d.dataset, d.kind) for d in debts(cfg)] == [("x", "lost")]


def test_a_trading_stock_without_a_listing_date_is_named(tmp_path, cache_home, monkeypatch):
    """No listing date, no owed bar: a new lake missed weeks of 359 Beijing stocks in silence."""
    cfg = Config(data_root=tmp_path / "data")
    day = date(2024, 1, 2)
    listed = {"asset_type": "stock", "delist_date": None, "name": "x", "source": "bse"}
    rows = [
        {"symbol": "920571.BJ", "list_date": None, **listed},
        {"symbol": "920572.BJ", "list_date": date(2021, 11, 15), **listed},
        {"symbol": "920573.BJ", "list_date": None, **listed},  # no bar: may not be listed yet
    ]
    publish_rows(
        cfg,
        "instruments",
        pl.DataFrame(rows, schema_overrides={"list_date": pl.Date, "delist_date": pl.Date}),
    )
    publish_rows(cfg, "daily_bars", _bars(day, {"920571.BJ": 10.0, "920572.BJ": 10.0}))
    assert planned_coverage.undated_traded(cfg, day, day) == ["920571.BJ"]
    assert planned_coverage.undated_traded(cfg, date(2024, 1, 3), date(2024, 1, 4)) == []
    monkeypatch.setattr(upkeep, "kept_current", lambda config, name, **_: name == "daily_bars")
    monkeypatch.setattr("cnequity.orchestrator.run_window.current_anchor", lambda _cfg: day)
    assert [d.cells for d in debts(cfg) if d.kind == "undated"] == [1]


def test_bars_owed_per_stock_are_offered_the_command_that_fills_them(
    tmp_path, cache_home, monkeypatch
):
    cfg = Config(data_root=tmp_path / "data")
    day = date(2024, 1, 3)
    stock = {"asset_type": "stock", "delist_date": None, "name": "x", "source": "bse"}
    frame = pl.DataFrame(
        [
            {"symbol": s, "list_date": date(2021, 11, 15), **stock}
            for s in ("920571.BJ", "920572.BJ")
        ],
        schema_overrides={"delist_date": pl.Date},
    )
    publish_rows(cfg, "instruments", frame)
    publish_rows(cfg, "daily_bars", _bars(day, {"920571.BJ": 10.0}))
    monkeypatch.setattr(upkeep, "kept_current", lambda config, name, **_: name == "daily_bars")
    monkeypatch.setattr("cnequity.orchestrator.run_window.current_anchor", lambda _cfg: day)
    owed = [d for d in debts(cfg) if d.kind == "fillable"]
    assert [d.command for d in owed] == ["cne sync --datasets daily_bars --outstanding"]
