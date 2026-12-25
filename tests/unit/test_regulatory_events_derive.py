"""regulatory_events is a projection of announcement_index, not a second fetch.

Both datasets used to issue the identical CNINFO request — same endpoint, same
day, no server-side filter — and keep the rows whose title matched a keyword.
Measured 2026-01-01: 46 pages and 1,375 announcements fetched twice to keep 6
events. The two fetches also ran an hour apart, so they could disagree about
the same day.
"""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl
import pytest
from tests.catalog_seed import publish_rows
from tests.coverage_fakes import covered

from cnequity.config import Config
from cnequity.derive.regulatory_events import (
    derive_regulatory_events,
    regulatory_events_from_announcements,
)
from cnequity.quality.planned_coverage import ANSWER_CHECK
from cnequity.run_scope import set_backfill
from cnequity.steps.macro_risk import step_regulatory_events

DAY = date(2024, 6, 28)


def _announcements(rows: list[tuple[str, str]], day: date = DAY) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "announcement_id": [identifier for identifier, _ in rows],
            "symbol": ["600519.SH"] * len(rows),
            "title": [title for _, title in rows],
            "announce_date": [day] * len(rows),
        }
    )


@pytest.mark.parametrize(
    ("title", "event_type"),
    [
        ("关于收到行政处罚决定书的公告", "penalty"),
        ("关于收到中国证监会处罚决定的公告", "penalty"),
        ("关于收到立案告知书的公告", "investigation"),
        ("关于收到监管函的公告", "regulatory_letter"),
        ("关于收到警示函的公告", "warning_letter"),
        ("关于公司董事被公开处分的公告", "disciplinary"),
    ],
)
def test_a_title_is_classified_by_its_first_matching_keyword(title, event_type):
    events = regulatory_events_from_announcements(_announcements([("A1", title)]))
    assert events["event_type"].to_list() == [event_type]


def test_ordinary_disclosures_are_not_events():
    events = regulatory_events_from_announcements(
        _announcements([("A1", "2024年半年度报告摘要"), ("A2", "关于召开股东大会的通知")])
    )
    assert events.is_empty()


def test_an_event_keeps_the_identity_of_the_filing_it_came_from():
    """`reg-<announcement_id>` is what keeps an event joinable to its filing."""
    events = regulatory_events_from_announcements(
        _announcements([("1225532884", "关于收到行政处罚决定书的公告")])
    )
    assert events["event_id"].to_list() == ["reg-1225532884"]
    assert events["event_date"].to_list() == [DAY]
    assert events.schema["event_date"] == pl.Date


def test_an_empty_input_keeps_the_dataset_schema():
    empty = regulatory_events_from_announcements(pl.DataFrame())
    assert empty.is_empty()
    assert empty.schema["event_date"] == pl.Date


def _seed_announcements(cfg: Config, rows: list[tuple[str, str]], day: date = DAY) -> None:
    part = cfg.curated_root / "announcement_index" / f"announce_date={day.isoformat()}"
    part.mkdir(parents=True, exist_ok=True)
    frame = _announcements(rows, day).with_columns(
        pl.lit("其他").alias("category"),
        pl.lit("/a.pdf").alias("url"),
        pl.lit("cninfo").alias("source"),
        pl.lit("v1").alias("data_version"),
        pl.lit(datetime(2024, 6, 28, tzinfo=timezone.utc)).alias("fetched_at"),
    )
    frame.write_parquet(part / "part-merged.parquet")


def test_the_derive_reads_the_committed_announcements(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    _seed_announcements(cfg, [("A1", "关于收到监管函的公告"), ("A2", "半年度报告")])

    derived = derive_regulatory_events(cfg, start=DAY, end=DAY)
    assert derived.announcements == 2
    assert derived.events["event_id"].to_list() == ["reg-A1"]


def test_the_step_stages_events_without_a_single_request(tmp_path, monkeypatch):
    """The point of the change: no CNINFO call is made for this dataset."""
    import httpx

    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    _seed_announcements(cfg, [("A1", "关于收到行政处罚决定书的公告")])

    def _no_network(*args, **kwargs):
        raise AssertionError("regulatory_events must not fetch")

    monkeypatch.setattr(httpx.Client, "post", _no_network)
    monkeypatch.setattr(httpx.Client, "get", _no_network)

    result = step_regulatory_events(cfg, DAY, "run-derive-reg", {})
    assert result["rows_written"] == 1
    assert result["announcements_scanned"] == 1

    staged = list((cfg.staging_root / "regulatory_events").rglob("*.parquet"))
    assert len(staged) == 1
    rows = pl.read_parquet(staged[0])
    assert rows["event_id"].to_list() == ["reg-A1"]
    # The evidence is still CNINFO's; only the path to it changed.
    assert rows["source"].to_list() == ["cninfo"]


def test_a_window_the_announcements_do_not_cover_yet_is_reported(tmp_path):
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    _seed_announcements(cfg, [("A1", "关于收到监管函的公告")], day=date(2024, 6, 20))

    result = step_regulatory_events(cfg, DAY, "run-behind", {})

    assert result["status"] == "degraded"
    assert result["window"]["end"] == "2024-06-20"
    finding = result["context_updates"]["audit_findings"][0]
    assert finding["check"] == "pending_source_coverage"
    assert finding["covered_through"] == "2024-06-20"


def test_deriving_from_nothing_is_refused(tmp_path, monkeypatch):
    """An empty window is only an answer when there was something to search."""
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    covered(monkeypatch, "announcement_index", DAY)

    with pytest.raises(RuntimeError, match="no rows in 2024"):
        step_regulatory_events(cfg, DAY, "run-empty", {})


def test_without_any_announcement_coverage_the_step_says_so(tmp_path):
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)

    with pytest.raises(RuntimeError, match="no coverage yet"):
        step_regulatory_events(cfg, DAY, "run-bare", {})


def _backfill_slice(cfg: Config, start: date, end: date) -> None:
    """Configure the step exactly as `_backfill_chunked` configures one slice."""
    set_backfill(cfg, active=True, start=start, end=end)


def test_a_backfill_slice_before_the_first_indexed_day_does_not_kill_the_sweep(tmp_path):
    """`cne backfill regulatory_events` defaults to a 2010 floor and walks
    31-day slices, stopping at the first failure. A lake whose announcements
    begin in 2016 (what `scripts/run_init_2016.py` builds) therefore died on
    slice one, telling the operator to go fetch 2010 disclosures it never had.
    """
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    _seed_announcements(cfg, [("A1", "关于收到监管函的公告")], day=date(2016, 1, 4))
    _backfill_slice(cfg, date(2010, 1, 1), date(2010, 1, 31))

    result = step_regulatory_events(cfg, date(2016, 1, 4), "run-2010", {})

    assert result["rows_written"] == 0
    # degraded, not failed: `_backfill_chunked` only stops on "failed".
    assert result["status"] == "degraded"
    finding = result["context_updates"]["audit_findings"][0]
    assert finding["check"] == "before_source_coverage"
    assert finding["covered_from"] == "2016-01-04"
    assert finding["requested_start"] == "2010-01-01"


def test_a_backfill_slice_straddling_the_first_indexed_day_derives_the_covered_part(tmp_path):
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    _seed_announcements(cfg, [("A1", "关于收到立案告知书的公告")], day=date(2016, 1, 4))
    _backfill_slice(cfg, date(2015, 12, 20), date(2016, 1, 19))

    result = step_regulatory_events(cfg, date(2016, 1, 4), "run-straddle", {})

    assert result["rows_written"] == 1
    # The window reports what was derived, not what was asked for.
    assert result["window"]["start"] == "2016-01-04"
    assert result["status"] == "degraded"


def test_an_incremental_lookback_reaching_past_the_first_indexed_day_is_not_a_finding(tmp_path):
    """The reconciliation tail is a fixed lookback, not a coverage claim.

    Reporting it would leave a healthy lake younger than the tail permanently
    degraded, every day, for nothing an operator can act on.
    """
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    _seed_announcements(cfg, [("A1", "关于收到警示函的公告")])

    result = step_regulatory_events(cfg, DAY, "run-young-lake", {})

    assert result["rows_written"] == 1
    # A clean step reports no status at all; the engine supplies "success".
    assert "status" not in result
    assert "context_updates" not in result


def test_a_hole_inside_the_indexed_range_is_still_refused(tmp_path, monkeypatch):
    """Clamping the ends must not explain away a gap in the middle."""
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    _seed_announcements(cfg, [("A1", "关于收到监管函的公告")], day=date(2016, 1, 4))
    covered(monkeypatch, "announcement_index", date(2024, 6, 28))
    _backfill_slice(cfg, date(2020, 1, 1), date(2020, 1, 31))

    with pytest.raises(RuntimeError, match="no rows in 2020-01-01"):
        step_regulatory_events(cfg, date(2024, 6, 28), "run-hole", {})


def test_a_window_with_announcements_but_no_events_is_a_clean_zero(tmp_path):
    """The other half of the refusal above: nothing to *find* is an answer.

    A week of ordinary disclosures really does contain no regulatory filings,
    and that must record as an empty success — only a window with nothing to
    *search* is refused.
    """
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    _seed_announcements(cfg, [("A1", "2024年半年度报告摘要"), ("A2", "关于召开股东大会的通知")])

    result = step_regulatory_events(cfg, DAY, "run-quiet-week", {})

    assert result["rows_written"] == 0
    assert result["announcements_scanned"] == 2
    assert "status" not in result
    assert not list((cfg.staging_root / "regulatory_events").rglob("*.parquet"))


def test_turning_off_cninfo_stops_this_dataset_too(tmp_path):
    """The rows are CNINFO's disclosures however they are obtained.

    Deriving on regardless would keep publishing a tail nothing is refreshing.
    """
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    _seed_announcements(cfg, [("A1", "关于收到监管函的公告")])
    cfg.sources["cninfo"] = False

    with pytest.raises(RuntimeError, match="cninfo source disabled"):
        step_regulatory_events(cfg, DAY, "run-off", {})


def test_a_weekend_with_no_announcements_is_not_a_coverage_gap(tmp_path):
    """The events job exited 2 every Saturday: index through Thursday, window to Saturday."""
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    # 2026-09-25 (Fri) was the Mid-Autumn close, so Thursday 09-24 is the last session.
    _seed_announcements(cfg, [("A1", "关于收到监管函的公告")], day=date(2026, 9, 24))

    result = step_regulatory_events(cfg, date(2026, 9, 26), "run-weekend", {})

    assert result.get("status") != "degraded"
    assert result["window"]["end"] == "2026-09-24"
    assert not result.get("context_updates", {}).get("audit_findings")


def test_an_index_behind_the_last_session_is_still_reported(tmp_path):
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    _seed_announcements(cfg, [("A1", "关于收到监管函的公告")], day=date(2026, 9, 23))

    result = step_regulatory_events(cfg, date(2026, 9, 26), "run-behind-weekend", {})

    assert result["status"] == "degraded"
    assert result["context_updates"]["audit_findings"][0]["check"] == "pending_source_coverage"


def test_a_searched_day_without_an_event_is_answered(tmp_path):
    """Unsaid, a quiet day stayed owed however often its window was derived again."""
    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    quiet, unindexed = date(2024, 6, 26), date(2024, 6, 27)
    publish_rows(
        cfg,
        "announcement_index",
        pl.concat(
            [
                _announcements([("A1", "半年度报告")], day=quiet),
                _announcements([("A2", "关于收到监管函的公告")]),
            ]
        ).with_columns(source=pl.lit("cninfo")),
    )
    _backfill_slice(cfg, quiet, DAY)

    result = step_regulatory_events(cfg, DAY, "run-quiet-day", {})

    answers = [
        item
        for item in result["context_updates"]["audit_findings"]
        if item["check"] == ANSWER_CHECK
    ]
    assert [(item["periods"], item["outcome"]) for item in answers] == [
        ([quiet.isoformat()], "empty")
    ]
    assert unindexed.isoformat() not in answers[0]["periods"]
    assert result.get("status") != "degraded"
