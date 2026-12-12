"""Sources that serve only their current state keep what they said (``kept_archive``)."""

from __future__ import annotations

from datetime import date, datetime, timezone

import httpx
import pytest
from test_share_unlock import _Client, _page, _row

from cnequity.config import Config
from cnequity.datasets.index_constituents import index_snapshots
from cnequity.datasets.share_unlock_schedule import source as su
from cnequity.sources import exchange
from cnequity.sources.archive import kept_archive
from cnequity.storage.raw_archive import RawPayloadArchive

DAY = date(2026, 12, 11)


def _kept(cfg, dataset, source):
    archive = RawPayloadArchive(cfg.meta_root, enabled=True, datasets=[dataset])
    since = datetime.now(timezone.utc).date()
    return {str(r.key): archive.read(r) for r in archive.captures(dataset, source, since=since)}


def test_the_forward_unlock_schedule_is_kept_as_served(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    client = _Client(lambda q: _page([_row("600000", date(2027, 1, 4))]))

    su.fetch_share_unlock_schedule(DAY, client=client, config=cfg)

    (body,) = _kept(cfg, "share_unlock_schedule", "eastmoney").values()
    assert b"2027-01-04" in body


def test_nothing_is_kept_with_the_raw_archive_off_or_without_a_lake(tmp_path):
    assert kept_archive(None, "share_unlock_schedule", source="eastmoney") is None
    off = Config(data_root=tmp_path / "lake", raw_archive_enabled=False)
    assert kept_archive(off, "share_unlock_schedule", source="eastmoney") is None


def test_publisher_books_are_kept_under_their_session_and_index(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "lake")
    asked = []

    def get(config, url, *, params=None, client=None, source="exchange", archive=None, key=None):
        asked.append((key, archive is not None, source))
        raise ValueError("stop after the first request")

    monkeypatch.setattr(exchange, "get", get)
    with pytest.raises(ValueError, match="stop"):
        index_snapshots.fetch_official_books("000300.SH", DAY, None, client=None, config=cfg)
    assert asked == [("index_constituents:2026-12-11:000300.SH:000300cons.xls", True, "exchange")]


def test_an_exchange_answer_is_kept_byte_for_byte(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    workbook = bytes(range(256)) * 4  # an xls is binary
    http = httpx.Client(
        transport=httpx.MockTransport(lambda r: httpx.Response(200, content=workbook))
    )
    key = "index_constituents:2026-12-11:000300.SH:000300closeweight.xls"

    body = exchange.get(
        cfg,
        "https://example.invalid/000300closeweight.xls",
        client=http,
        archive=kept_archive(cfg, "index_constituents", source="exchange"),
        key=key,
    )

    assert body == workbook
    assert _kept(cfg, "index_constituents", "exchange") == {key: workbook}
