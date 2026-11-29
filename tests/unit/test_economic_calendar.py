"""Economic calendar from 金十数据 (datasets/economic_calendar)."""

from __future__ import annotations

from datetime import date

import httpx
import pytest

from cnequity.datasets.economic_calendar.jin10 import (
    fetch_economic_calendar,
    fetch_economic_calendar_window,
    parse_day,
)
from cnequity.run_scope import set_backfill


def _item(**overrides) -> dict:
    base = {
        "data_id": 1145437,
        "indicator_id": 21,
        "indicator_name": "美联储利率决定(上限)",
        "time_period": "至10月28日",
        "previous": "4.00",
        "consensus": "4.00",
        "actual": "4",
        "revised": None,
        "pub_time": "2026-10-29 02:00",
        "country": "美国",
        "star": 5,
        "unit": "%",
    }
    base.update(overrides)
    return base


def test_parse_day_maps_the_fields():
    (row,) = parse_day([_item()], date(2026, 10, 29))
    assert row == {
        "event_id": "jin10:1145437",
        "indicator_code": "jin10:21",
        "event_date": date(2026, 10, 29),
        "event_time": "02:00",
        "country": "美国",
        "indicator": "美联储利率决定(上限)（至10月28日）",
        "importance": 5,
        "forecast": 4.0,
        "previous": 4.0,
        "actual": 4.0,
        "unit": "%",
    }


def test_parse_day_prefers_the_revised_previous_and_blanks():
    (row,) = parse_day(
        [_item(revised="4.25", actual="", consensus="--")],
        date(2026, 10, 29),
    )
    assert row["previous"] == 4.25
    assert row["actual"] is None
    assert row["forecast"] is None


def test_parse_day_drops_rows_without_identity_or_from_another_day():
    rows = parse_day(
        [
            _item(data_id=None),
            _item(indicator_name=""),
            _item(pub_time="2026-10-30 08:00"),
            _item(pub_time="bad"),
        ],
        date(2026, 10, 29),
    )
    assert rows == []


def test_a_refused_request_is_not_an_empty_day():
    from cnequity.datasets.economic_calendar.jin10 import day_request
    from cnequity.sources import jin10
    from equitylake_core.source import FetchError

    with pytest.raises(FetchError, match="status 401"):
        jin10.payload(day_request(date(2026, 10, 29)), b'{"status": 401, "data": []}')


def test_window_requests_each_day_and_keeps_the_latest_reading():
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        day = request.url.params["date"]
        seen.append(day)
        assert request.headers["x-app-id"]
        actual = "4" if day == "2026-10-29" else ""
        return httpx.Response(
            200,
            json={"status": 200, "data": [_item(pub_time=f"{day} 02:00", actual=actual)]},
        )

    client = httpx.Client(
        transport=httpx.MockTransport(handler),
        headers={"x-app-id": "test"},
    )
    frame = fetch_economic_calendar_window(date(2026, 10, 28), date(2026, 10, 30), client=client)
    assert seen == ["2026-10-28", "2026-10-29", "2026-10-30"]
    # One data_id is one event: the same id on several days collapses to one row.
    assert frame.height == 1


def test_daily_window_is_two_days_back_and_two_weeks_ahead(monkeypatch):
    from cnequity.datasets.economic_calendar import jin10 as module

    calls = {}

    def window(start, end, **_kwargs):
        calls["window"] = (start, end)
        return None

    monkeypatch.setattr(module, "fetch_economic_calendar_window", window)
    fetch_economic_calendar(date(2026, 10, 29))
    assert calls["window"] == (date(2026, 10, 27), date(2026, 11, 12))


def test_backfill_walks_by_month_and_fetches_only_missing_days(tmp_path, monkeypatch):
    import polars as pl

    from cnequity.config import Config
    from cnequity.steps import economic_calendar as newsboard

    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    set_backfill(cfg, active=True, start=date(2008, 1, 30), end=date(2008, 3, 2))
    present = {date(2008, 2, d) for d in range(1, 30)}
    monkeypatch.setattr(newsboard, "_calendar_days_present", lambda config: present)
    windows: list[tuple[date, date]] = []

    def window(start, end, **_kwargs):
        windows.append((start, end))
        return pl.DataFrame(parse_day([_item(pub_time=f"{start} 02:00")], start))

    monkeypatch.setattr(newsboard, "fetch_economic_calendar_window", window)
    result = newsboard.step_economic_calendar(cfg, date(2026, 10, 29), "r-bf", {})
    # February is complete in curated; January and March fetch only their own span.
    assert windows == [(date(2008, 1, 30), date(2008, 1, 31)), (date(2008, 3, 1), date(2008, 3, 2))]
    assert result["months_fetched"] == 2
    assert result["months_skipped"] == 1
    assert result["rows_written"] == 2


def test_an_event_dropped_from_a_later_capture_is_marked_withdrawn(tmp_path):
    import polars as pl

    from cnequity.config import Config
    from cnequity.steps.jin10_snapshot import with_withdrawn as _with_withdrawn

    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    part = cfg.curated_root / "economic_calendar" / "event_date=2026"
    part.mkdir(parents=True)
    old = pl.DataFrame(
        parse_day(
            [
                _item(data_id=1178833, pub_time="2026-11-05 07:30"),
                _item(data_id=1, pub_time="2026-12-30 07:30"),
            ],
            date(2026, 11, 5),
        )
    )
    old.write_parquet(part / "part.parquet")
    fresh = pl.DataFrame(
        parse_day(
            [_item(data_id=1189668, pub_time="2026-11-02 07:30")],
            date(2026, 11, 2),
        )
    )

    out = _with_withdrawn(cfg, "economic_calendar", fresh, date(2026, 10, 31), date(2026, 11, 14))
    flags = dict(zip(out["event_id"], out["withdrawn"], strict=True))
    # The reissued event is current; the one it replaced inside the window is
    # flagged; nothing outside the window is touched.
    assert flags == {"jin10:1189668": False, "jin10:1178833": True}


def test_withdrawn_marking_reads_past_an_earlier_year_without_the_column(tmp_path):
    import polars as pl

    from cnequity.config import Config
    from cnequity.steps.economic_calendar import _calendar_days_present
    from cnequity.steps.jin10_snapshot import with_withdrawn as _with_withdrawn

    cfg = Config(data_root=tmp_path / "data", raw_archive_enabled=False)
    root = cfg.curated_root / "economic_calendar"

    def day(data_id, pub_time, on):
        return pl.DataFrame(parse_day([_item(data_id=data_id, pub_time=pub_time)], on))

    # A backfilled year sorts first and has no `withdrawn`; this year has it.
    (root / "event_date=2025").mkdir(parents=True)
    day(7, "2025-03-03 07:30", date(2025, 3, 3)).write_parquet(
        root / "event_date=2025" / "part.parquet"
    )
    (root / "event_date=2026").mkdir()
    pl.concat(
        [
            day(1178833, "2026-11-05 07:30", date(2026, 11, 5)),
            day(2, "2026-11-04 07:30", date(2026, 11, 4)),
        ]
    ).with_columns(pl.Series("withdrawn", [False, True])).write_parquet(
        root / "event_date=2026" / "part.parquet"
    )
    fresh = day(1189668, "2026-11-02 07:30", date(2026, 11, 2))

    out = _with_withdrawn(cfg, "economic_calendar", fresh, date(2026, 10, 31), date(2026, 11, 14))
    # The row already flagged is not flagged a second time.
    assert dict(zip(out["event_id"], out["withdrawn"], strict=True)) == {
        "jin10:1189668": False,
        "jin10:1178833": True,
    }
    assert date(2025, 3, 3) in _calendar_days_present(cfg)


def test_the_daily_step_publishes_under_its_verified_wire_capture(tmp_path, monkeypatch):
    """Every answer goes into the run capture the publish seals (verify_raw_archive)."""
    from cnequity.config import Config
    from cnequity.sources import jin10
    from cnequity.steps import economic_calendar as step
    from cnequity.storage.raw_archive import RawPayloadArchive

    def handler(request: httpx.Request) -> httpx.Response:
        day = request.url.params["date"]
        return httpx.Response(
            200,
            json={"status": 200, "data": [_item(data_id=day, pub_time=f"{day} 02:00")]},
        )

    real_client = httpx.Client
    monkeypatch.setattr(
        jin10.httpx,
        "Client",
        lambda **kwargs: real_client(transport=httpx.MockTransport(handler), **kwargs),
    )
    cfg = Config(data_root=tmp_path / "data")
    assert cfg.should_archive_raw("economic_calendar")
    result = step.step_economic_calendar(cfg, date(2026, 10, 29), "r-wire", {})
    assert result["rows_written"] == 17
    records = RawPayloadArchive(cfg.meta_root).records("economic_calendar")
    assert len(records) == 17
    assert all(record.http_metadata["wire_exact"] for record in records)
