"""The lake catalog as the record of a lake's revisions."""

# ruff: noqa: F811 — the ``cfg`` fixture is shared with test_lake_write.

from __future__ import annotations

from datetime import date

import pytest
from tests.unit.test_lake_write import PUBLISH, _bars, _replace, cfg  # noqa: F401

from cnequity.storage.lake_write import LakeWrite
from cnequity.storage.revisions import RevisionStore


def _store(cfg):
    return RevisionStore(cfg.meta_root, cfg.curated_root, cfg.derived_root)


def _publish(cfg, run_id: str, close: float) -> None:
    with LakeWrite(cfg, run_id) as write:
        january = write.checkout("daily_bars").partition("trade_date=2024-01")
        _replace(january, _bars(date(2024, 1, 2), {"600000.SH": close}))
        write.publish({"daily_bars": PUBLISH})


@pytest.fixture
def lake(cfg):
    """Three revisions of daily_bars; the first one's id comes back with the config."""
    from cnequity.storage import revision_records

    first = _store(cfg).current_pointer("daily_bars")["revision_id"]
    _publish(cfg, "second", 2.0)
    _publish(cfg, "third", 3.0)
    yield cfg, first
    revision_records.forget()


def test_a_publish_is_seen_at_once(lake):
    cfg, _ = lake
    store = _store(cfg)
    before = store.current_pointer("daily_bars")["revision"]
    _publish(cfg, "fourth", 4.0)
    assert store.current_pointer("daily_bars")["revision"] == before + 1
    assert store.current_pointer("daily_bars")["storage"] == "catalog"


def test_a_read_only_catalog_reads_its_records_once_per_snapshot(lake):
    from cnequity.storage.catalog_bridge import (
        keys_unique,
        lake_root,
        revision_snapshot,
        synced_revision_id,
    )
    from equitylake_core.catalog import Catalog

    cfg, first = lake
    with Catalog(lake_root(cfg), read_only=True) as reader:
        current = synced_revision_id(reader, "daily_bars")
        held = revision_snapshot(reader, "daily_bars", first)
        with Catalog(lake_root(cfg)) as writer:
            assert synced_revision_id(writer, "daily_bars") == current
            assert revision_snapshot(writer, "daily_bars", first) == held
            assert keys_unique(writer, "daily_bars") == keys_unique(reader, "daily_bars")
        kept = reader._cnequity_records
        assert synced_revision_id(reader, "daily_bars") == current
        assert reader._cnequity_records is kept  # same snapshot: not read again

        # Another writer publishes: the reader's next question sees the new snapshot.
        _publish(cfg, "fifth", 5.0)
        assert synced_revision_id(reader, "daily_bars") != current
        assert revision_snapshot(reader, "daily_bars", first) == held
