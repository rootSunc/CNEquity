"""PBOC 社会融资规模增量 (issue #10), on the core source protocol.

Covers the two defects that live parsing turned up: a second, percentage-unit
table stacked in the same sheet, and overlapping year workbooks carrying
different vintages of the same month.
"""

from __future__ import annotations

import io
from datetime import date

import pandas as pd
import pytest

from cnequity.datasets.macro_indicators import source as sf
from cnequity.sources import pboc as _tables
from equitylake_core.source import Policy, Response

# Layout of a real workbook: bilingual title, an explicit unit line, a header
# block, then one row per month. Months the PBOC has not published yet are
# present but blank, and the sheet ends in prose notes.
_HEADER = [
    ["社会融资规模增量统计表", None],
    ["Aggregate Financing to the Real Economy (Flow)", None],
    ["单位：亿元人民币", None],
    ["Unit: 100 million Yuan", None],
    ["月份\nMonth", "社会融资规模增量"],
]
_NOTES = [["注： 1.社会融资规模增量是指……", None]]


def _workbook(rows: list[list], *, extra: list[list] | None = None) -> bytes:
    buf = io.BytesIO()
    pd.DataFrame(_HEADER + rows + _NOTES + (extra or [])).to_excel(buf, header=False, index=False)
    return buf.getvalue()


def test_months_parse_to_month_end():
    content = _workbook([["2026.01", 72185], ["2026.02", 23837]])
    assert _tables.parse_month_column(content, 1) == [
        {"obs_date": date(2026, 1, 31), "value": 72185.0},
        {"obs_date": date(2026, 2, 28), "value": 23837.0},
    ]


def test_october_is_not_read_as_january():
    """`.xlsx` stores the month as a float, so 2026.10 arrives as 2026.1."""
    content = _workbook([[2026.01, 72185], [2026.10, 8680]])
    assert _tables.parse_month_column(content, 1) == [
        {"obs_date": date(2026, 1, 31), "value": 72185.0},
        {"obs_date": date(2026, 10, 31), "value": 8680.0},
    ]


def test_unpublished_months_are_skipped_not_zeroed():
    content = _workbook([["2026.06", 33645], ["2026.07", None], ["2026.08", None]])
    assert _tables.parse_month_column(content, 1) == [
        {"obs_date": date(2026, 6, 30), "value": 33645.0}
    ]


def test_nonfinite_values_are_skipped():
    content = _workbook([["2026.01", "inf"], ["2026.02", "-inf"], ["2026.03", 100.0]])
    assert _tables.parse_month_column(content, 1) == [
        {"obs_date": date(2026, 3, 31), "value": 100.0}
    ]


def test_a_percentage_table_in_the_same_sheet_is_excluded():
    """The 2019 workbook stacks 表2 …增量占比数据 (单位：%) under the 亿元 table.

    Both have a month column, so reading every month-shaped row pulled a column
    of literal 100s into the series. Collection follows the `单位` declaration.
    """
    content = _workbook(
        [["2017.01", 37720]],
        extra=[
            ["表2：2017年以来各月完善后的社会融资规模增量占比数据", None],
            ["单位：%", None],
            ["月份\nMonth", "社会融资规模当月增量"],
            ["2017.01", 100],
            ["2017.02", 100],
        ],
    )
    parsed = _tables.parse_month_column(content, 1)
    assert parsed == [{"obs_date": date(2017, 1, 31), "value": 37720.0}]
    assert all(row["value"] != 100.0 for row in parsed)


def test_rows_before_any_unit_declaration_are_ignored():
    buf = io.BytesIO()
    pd.DataFrame([["2026.01", 999]]).to_excel(buf, header=False, index=False)
    assert _tables.parse_month_column(buf.getvalue(), 1) == []


# --- year discovery and vintage precedence -----------------------------------


_INDEX = """
<a href='/diaochatongjisi/116219/116319/2026ntjsj/index.html'>2026年统计数据</a>
<a href="/diaochatongjisi/116219/116319/3959050/index.html">2020年统计数据</a>
"""


def test_year_sections_accept_either_quote_style():
    """The site mixes single- and double-quoted attributes on one page."""
    assert _tables.year_sections(_INDEX.encode()) == {
        2026: f"{_tables.BASE}/diaochatongjisi/116219/116319/2026ntjsj/index.html",
        2020: f"{_tables.BASE}/diaochatongjisi/116219/116319/3959050/index.html",
    }


def _fake_site(monkeypatch, per_year: dict[int, list[list]], *, failing=(), index_error=None):
    """Answer the PBOC walk from *per_year*; a year in *failing* refuses its workbook.

    Returns the URLs asked, in order.
    """
    asked: list[str] = []
    index = "".join(
        f"<a href='/{y}/index.html'>{y}年统计数据</a>" for y in sorted(per_year, reverse=True)
    )

    def transport(url, headers, timeout):
        asked.append(url)
        path = url.removeprefix(_tables.BASE)
        if url == _tables.STATS_INDEX:
            if index_error is not None:
                raise index_error
            return Response(200, index.encode())
        year = int(path.split("/")[1])
        if path.endswith("/index.html"):
            return Response(200, f"<a href='/{year}/topic.html'>社会融资规模</a>".encode())
        if path.endswith("/topic.html"):
            html = f"社会融资规模增量统计表 <a href='/{year}/wb.xlsx'>下载</a>"
            return Response(200, html.encode())
        if year in failing:
            raise OSError("timeout")
        return Response(200, _workbook(per_year[year]))

    monkeypatch.setattr(
        _tables, "policy", lambda config: Policy(_tables.SOURCE, attempts=1, transport=transport)
    )
    return asked


def test_a_later_workbook_supersedes_an_earlier_vintage(monkeypatch):
    """Workbooks overlap and the newer publication wins.

    The 2019 file restates 2017 under the 完善后 caliber (2017-01 = 37720) while
    the 2017 file still carries the original 36970.49. Descending year order is
    load-bearing, not incidental.
    """
    _fake_site(
        monkeypatch,
        {
            2017: [["2017.01", 36970.493675329046]],
            2019: [["2017.01", 37720], ["2019.01", 46791]],
        },
    )
    rows = sf.fetch_social_financing(start_year=2015)
    by_month = {r["obs_date"]: r["value"] for r in rows}
    assert by_month[date(2017, 1, 31)] == 37720.0
    assert len(rows) == len(by_month), "each month must appear once"


def test_one_unreachable_year_does_not_lose_the_rest(monkeypatch):
    _fake_site(monkeypatch, {2025: [["2025.01", 1.0]], 2026: [["2026.01", 2.0]]}, failing={2025})
    failures: dict[int, str] = {}
    completed: set[int] = set()
    rows = sf.fetch_social_financing(
        start_year=2015, failures_by_year=failures, completed_years=completed
    )
    assert [r["obs_date"] for r in rows] == [date(2026, 1, 31)]
    assert completed == {2026}
    assert "timeout" in failures[2025]


def test_strict_mode_rejects_a_partial_yearly_series(monkeypatch):
    _fake_site(monkeypatch, {2025: [["2025.01", 1.0]], 2026: [["2026.01", 2.0]]}, failing={2025})
    with pytest.raises(sf.PBOCSeriesError, match="2025"):
        sf.fetch_social_financing(start_year=2015, strict=True)


def test_unreachable_index_degrades_to_empty(monkeypatch):
    _fake_site(monkeypatch, {}, index_error=OSError("network down"))
    failures: dict[int, str] = {}
    assert sf.fetch_social_financing(failures_by_year=failures) == []
    assert "statistics index unavailable" in failures[0]


def test_strict_mode_rejects_an_unreachable_index(monkeypatch):
    _fake_site(monkeypatch, {}, index_error=OSError("network down"))
    with pytest.raises(sf.PBOCSeriesError, match="index unavailable"):
        sf.fetch_social_financing(strict=True)


def test_a_topic_page_without_the_workbook_fails_that_year(monkeypatch):
    asked = _fake_site(monkeypatch, {2026: [["2026.01", 2.0]]})
    real = _tables.policy(None).transport

    def no_link(url, headers, timeout):
        if url.endswith("/topic.html"):
            asked.append(url)
            return Response(200, "另一张表".encode())
        return real(url, headers, timeout)

    monkeypatch.setattr(
        _tables, "policy", lambda config: Policy(_tables.SOURCE, attempts=1, transport=no_link)
    )
    failures: dict[int, str] = {}
    assert sf.fetch_social_financing(start_year=2026, failures_by_year=failures) == []
    assert "no 社会融资规模增量统计表 workbook link found" in failures[2026]


@pytest.mark.parametrize("start_year", [2015, 2026])
def test_start_year_bounds_the_sweep(monkeypatch, start_year):
    _fake_site(monkeypatch, {2015: [["2015.01", 1.0]], 2026: [["2026.01", 2.0]]})
    years = {r["obs_date"].year for r in sf.fetch_social_financing(start_year=start_year)}
    assert min(years) >= start_year


def test_fresh_archived_pages_answer_the_next_run_and_a_failed_year_is_asked_again(
    tmp_path, monkeypatch
):
    from cnequity.config import Config

    cfg = Config(data_root=tmp_path / "data")
    asked = _fake_site(
        monkeypatch, {2026: [["2026.01", 100]], 2025: [["2025.01", 100]]}, failing={2025}
    )
    with pytest.raises(sf.PBOCSeriesError, match="2025"):
        sf.fetch_social_financing(
            config=cfg, start_year=2025, strict=True, today=date(2026, 11, 25)
        )
    first = list(asked)
    assert len(first) == 7  # the index, then three pages a year

    asked = _fake_site(monkeypatch, {2026: [["2026.01", 100]], 2025: [["2025.01", 100]]})
    rows = sf.fetch_social_financing(
        config=cfg, start_year=2025, strict=True, today=date(2026, 11, 25)
    )

    assert len(rows) == 2
    # The index and every 2026 page came from the archive; only 2025's
    # workbook, which failed, is asked again (its section and topic pages
    # answered last time and are still fresh).
    assert asked == [f"{_tables.BASE}/2025/wb.xlsx"]


def test_item_row_reads_a_transposed_credit_table():
    """住户存款: items down column 0, months across; October as the float 2026.1."""
    sheet = [
        ["金融机构人民币信贷收支表", None, None, None],
        ["单位：亿元", None, None, None],
        ["项目 Item", "2026.09", 2026.1, "2026.11"],
        ["一、各项存款 Total Deposits", 3.0, 3.1, 3.2],
        ["\u3000\u30001.住户存款 Deposits of Households", 1700000.5, 1710000.0, None],
        ["1.住户贷款 Loans to Households", 9.0, 9.0, 9.0],
    ]
    buf = io.BytesIO()
    pd.DataFrame(sheet).to_excel(buf, header=False, index=False)

    assert _tables.parse_item_row(buf.getvalue(), "住户存款") == [
        {"obs_date": date(2026, 9, 30), "value": 1700000.5},
        {"obs_date": date(2026, 10, 31), "value": 1710000.0},
    ]
    # A sheet in another unit is refused rather than read.
    other = io.BytesIO()
    pd.DataFrame([sheet[0], ["单位：%", None, None, None], *sheet[2:]]).to_excel(
        other, header=False, index=False
    )
    assert _tables.parse_item_row(other.getvalue(), "住户存款") == []
