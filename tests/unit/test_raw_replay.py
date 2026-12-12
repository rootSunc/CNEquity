"""Published rows are checked against what the archived answers say, re-parsed offline."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import polars as pl
import pytest
from tests.catalog_seed import publish_rows
from tests.unit.test_margin_trading_source import _Client, _page, _row

from cnequity.config import Config
from cnequity.datasets.margin_trading import source as margin
from cnequity.domain.schemas import data_version_for, with_provenance
from cnequity.quality.raw_replay import raw_replay_findings
from cnequity.storage.raw_archive import RawPayloadArchive

DAY = date(2025, 1, 2)


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch):
    monkeypatch.setattr("equitylake_core.source.time.sleep", lambda s: None)


def _fetch(cfg: Config, run_id: str, rows: list[dict]) -> pl.DataFrame:
    archive = margin.archive_for(cfg, run_id, f"daily:{DAY}")
    return margin.fetch_margin_trading(DAY, client=_Client(_page(rows)), archive=archive)


def _publish(cfg: Config, frame: pl.DataFrame) -> None:
    rows = with_provenance(
        frame, source="eastmoney", data_version=data_version_for("margin_trading")
    )
    publish_rows(cfg, "margin_trading", rows)


def _checks(cfg: Config) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {}
    for finding in raw_replay_findings(cfg, DAY):
        if finding["dataset"] == "margin_trading":
            out.setdefault(finding["check"], []).append(finding)
    return out


@pytest.fixture
def cfg(tmp_path):
    return Config(data_root=tmp_path / "data", margin_trading_source="eastmoney")


def test_published_rows_that_replay_from_their_answers_pass(cfg):
    _publish(cfg, _fetch(cfg, "run-1", [_row("600000.SH", RZYE=1), _row("000001.SZ", RZYE=2)]))
    checks = _checks(cfg)
    assert "raw_replay_mismatch" not in checks
    assert checks["raw_replay"][0]["days_reproduced"] == 1


def test_a_published_value_no_answer_holds_is_reported(cfg):
    fetched = _fetch(cfg, "run-1", [_row("600000.SH", RZYE=1)])
    _publish(cfg, fetched.with_columns(margin_balance=pl.lit(99.0)))
    (mismatch,) = _checks(cfg)["raw_replay_mismatch"]
    assert mismatch["trade_date"] == DAY.isoformat()
    assert (mismatch["unsupported_rows"], mismatch["unpublished_rows"]) == (1, 1)


def test_rows_the_newest_answer_holds_must_be_published(cfg):
    first = _fetch(cfg, "run-1", [_row("600000.SH", RZYE=1)])
    _publish(cfg, first)
    # A later run read the day again and the source added a row the lake lacks.
    _fetch(cfg, "run-2", [_row("600000.SH", RZYE=1), _row("000001.SZ", RZYE=2)])
    (mismatch,) = _checks(cfg)["raw_replay_mismatch"]
    assert (mismatch["unsupported_rows"], mismatch["unpublished_rows"]) == (0, 1)


def test_an_older_answer_still_supports_a_row_the_newest_no_longer_holds(cfg):
    """A dataset that keeps what it saw passes when the source later drops a row."""
    both = _fetch(cfg, "run-1", [_row("600000.SH", RZYE=1), _row("000001.SZ", RZYE=2)])
    _publish(cfg, both)
    _fetch(cfg, "run-2", [_row("600000.SH", RZYE=1)])
    assert "raw_replay_mismatch" not in _checks(cfg)


def test_without_archived_answers_nothing_is_claimed(cfg):
    _publish(
        cfg, margin._finish(margin.MarginTrading().parse(margin.request_for(DAY), _page([_row()])))
    )
    assert _checks(cfg) == {}


def test_captures_read_only_recent_days_of_one_source(cfg):
    _fetch(cfg, "run-1", [_row("600000.SH", RZYE=1)])
    archive = RawPayloadArchive(cfg.meta_root, enabled=True, datasets=["margin_trading"])
    today = datetime.now(timezone.utc).date()
    (record,) = archive.captures("margin_trading", "eastmoney", since=today)
    assert record.key == f"margin_trading:{DAY}:p1"
    assert archive.captures("margin_trading", "eastmoney", since=today + timedelta(days=1)) == []
    assert archive.captures("margin_trading", "other", since=today) == []


@pytest.mark.parametrize(
    ("module", "dataset"),
    [
        ("cnequity.datasets.sector_members.source", "sector_members"),
        ("cnequity.datasets.industry_members.eastmoney", "industry_members"),
    ],
)
def test_board_snapshots_replay_from_their_archived_pages(tmp_path, module, dataset):
    """Witness snapshots: EastMoney shows only today, so the pages are the record."""
    import importlib

    from tests.unit.test_datacenter_page_size import FakeDatacenter

    source = importlib.import_module(module)
    cfg = Config(data_root=tmp_path / "data")
    assert cfg.should_archive_raw(dataset)
    # Nested boards, as EastMoney's are: one level-1 board over two level-2
    # boards over six level-3 boards. Board size is what tells the levels apart.
    boards = {1: lambda n: 0, 2: lambda n: n // 15, 3: lambda n: n // 5}
    rows = [
        {
            "SECUCODE": f"{600000 + n:06d}.SH",
            "SECURITY_CODE": f"{600000 + n:06d}",
            "BOARD_CODE": f"BK{level}{pick(n):03d}",
            "BOARD_NAME": f"行业{level}-{pick(n)}",
            "BOARD_TYPE_NEW": "2",
        }
        for n in range(30)
        for level, pick in boards.items()
    ]
    fetch = getattr(source, f"fetch_{dataset}")
    fetched = fetch(DAY, client=FakeDatacenter(rows), config=cfg, run_id="run-1")
    archive = RawPayloadArchive(cfg.meta_root, enabled=True, datasets=[dataset])
    answers: dict[str, list[bytes]] = {}
    for record in archive.captures(dataset, "eastmoney", since=datetime.now(timezone.utc).date()):
        answers.setdefault(str(record.key), []).append(archive.read(record))
    assert answers
    assert source.replay(DAY, answers).equals(fetched)
