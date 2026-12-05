"""Per-session adjustment factors survive the trip through segments."""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl

from cnequity.datasets.adj_factors.segments import expand_segments, to_segments

_EARLY = datetime(2024, 6, 1, tzinfo=timezone.utc)
_LATE = datetime(2024, 6, 9, tzinfo=timezone.utc)


def _rows(symbol: str, days: list[int], factors: list[float], **overrides) -> pl.DataFrame:
    n = len(days)
    return pl.DataFrame(
        {
            "symbol": [symbol] * n,
            "trade_date": [date(2024, 6, d) for d in days],
            "adjust_type": ["hfq"] * n,
            "factor": factors,
            "source": overrides.get("source", ["sina"] * n),
            "data_version": ["v1"] * n,
            "fetched_at": overrides.get("fetched_at", [_EARLY] * n),
        },
        schema_overrides={"fetched_at": pl.Datetime("us", "UTC")},
    )


def test_a_segment_runs_until_the_factor_changes():
    rows = _rows("600000.SH", [3, 4, 5, 6, 7], [1.0, 1.0, 1.2, 1.2, 1.2])

    segments = to_segments(rows)

    assert segments.select("valid_from", "valid_through", "factor").rows() == [
        (date(2024, 6, 3), date(2024, 6, 4), 1.0),
        (date(2024, 6, 5), date(2024, 6, 7), 1.2),
    ]


def test_a_new_source_starts_a_segment_even_at_the_same_factor():
    rows = _rows("600000.SH", [3, 4, 5], [1.0, 1.0, 1.0], source=["sina", "sina", "baostock"])

    assert to_segments(rows)["source"].to_list() == ["sina", "baostock"]


def test_a_segment_keeps_its_latest_fetch_time():
    rows = _rows("600000.SH", [3, 4], [1.0, 1.0], fetched_at=[_EARLY, _LATE])

    assert to_segments(rows)["fetched_at"].to_list() == [_LATE]


def test_expanding_returns_each_row_on_its_sessions_and_no_others():
    rows = pl.concat(
        [
            _rows("600000.SH", [3, 4, 5, 7], [1.0, 1.0, 1.2, 1.2]),
            _rows("000001.SZ", [4, 5], [2.0, 2.0]),
        ]
    )
    sessions = pl.DataFrame(
        {
            # 6-06 was not a session for 600000.SH (suspended without a bar),
            # 6-10 is after the factor was last confirmed, and 300750.SZ has
            # no factor at all: none of them gets a row.
            "symbol": ["600000.SH"] * 5 + ["000001.SZ"] * 2 + ["300750.SZ"],
            "trade_date": [date(2024, 6, d) for d in (3, 4, 5, 7, 10, 4, 5, 5)],
        }
    )

    back = expand_segments(to_segments(rows), sessions)

    assert (
        back.select(rows.columns)
        .sort(["symbol", "trade_date"])
        .equals(rows.sort(["symbol", "trade_date"]))
    )


def test_nothing_to_expand_gives_the_row_schema():
    out = expand_segments(to_segments(_rows("600000.SH", [], [])), pl.DataFrame())

    assert out.is_empty()
    assert out.columns == [
        "symbol",
        "trade_date",
        "adjust_type",
        "factor",
        "source",
        "data_version",
        "fetched_at",
    ]
