"""Isolated issuer books and after-close membership dates."""

from datetime import date
from io import BytesIO

import pandas as pd
import pytest

from cnequity.datasets.index_constituents.index_notices import (
    parse_star50_adjustment,
    parse_star50_effective_date,
    parse_star50_launch_date,
    parse_star50_opening,
)


def html(text):
    return ("<html><script>于1999年1月1日</script><p>" + text + "</p></html>").encode()


def opening(*, duplicate=False, count=50, index="000688", wrong_code=False):
    codes = [f"{688001 + i:06d}" for i in range(count)]
    if duplicate:
        codes[-1] = codes[0]
    if wrong_code:
        codes[-1] = "600001"
    rows = {
        "指数代码\nIndex Code": [index] * count,
        "指数名称\nIndex Name": ["科创50"] * count,
        "证券代码\nSecurities Code": codes,
    }
    out = BytesIO()
    pd.DataFrame(rows).to_excel(out, index=False)
    return out.getvalue()


def test_original_opening_is_a_whole_50_member_book():
    book = parse_star50_opening(opening())
    assert len(book) == 50 and "688001.SH" in book


@pytest.mark.parametrize(
    "kwargs", [{"duplicate": True}, {"count": 49}, {"index": "000300"}, {"wrong_code": True}]
)
def test_no_guessed_or_incomplete_opening(kwargs):
    with pytest.raises(ValueError):
        parse_star50_opening(opening(**kwargs))


def test_live_launch_does_not_use_backtested_base_date():
    text = "指数基日为2019年12月31日。将于2020年7月22日收盘后发布上证科创板50成份指数历史行情，7月23日正式发布实时行情。"
    assert parse_star50_launch_date(html(text)) == date(2020, 7, 23)
    with pytest.raises(ValueError):
        parse_star50_launch_date(html(text.replace("7月23日", "7月22日")))
    with pytest.raises(ValueError):
        parse_star50_launch_date(html("指数基日为2019年12月31日。"))


@pytest.mark.parametrize(
    "declared,expected",
    [
        ("于2020年9月14日", date(2020, 9, 14)),
        ("于2021年3月15日起", date(2021, 3, 15)),
        ("自2022年3月11日收市后", date(2022, 3, 14)),
        ("于2022年6月10日收市后", date(2022, 6, 13)),
        ("于2022年9月9日收盘后", date(2022, 9, 13)),
        ("于2024年9月13日收市后", date(2024, 9, 18)),
    ],
)
def test_after_close_dates_advance_over_weekends_and_exchange_holidays(declared, expected):
    assert (
        parse_star50_effective_date(html("决定调整科创50指数样本，" + declared + "生效。"))
        == expected
    )


@pytest.mark.parametrize(
    "text",
    [
        "决定调整科创50指数样本，日期另行通知。",
        "于2020年9月14日生效，于2020年9月15日生效。",
        "于2022年6月11日收市后生效。",
        "于2015年6月12日收市后生效。",
        "于2028年6月9日收市后生效。",
    ],
)
def test_unknown_or_inconsistent_date_is_not_inferred(text):
    with pytest.raises(ValueError):
        parse_star50_effective_date(html(text))


TABLE = """决定于2020年9月14日调整科创50指数样本。
科创50指数样本调整名单：
调出名单 调入名单 证券代码 证券简称 证券代码 证券简称
688011 新光光电 688100 威胜信息
688068 热景生物 688158 优刻得-W
科创50指数备选名单：
排序 证券代码 证券简称 1 688037 芯源微
上证180指数样本调整名单：
调出名单 调入名单 证券代码 证券名称 证券代码 证券名称
600001 旧 600002 新
"""


def test_direction_scope_and_reserve_members_are_not_confused():
    change = parse_star50_adjustment(html(TABLE))
    assert change.effective_date == date(2020, 9, 14)
    assert change.index_symbol == "000688.SH"
    assert change.additions == {"688100.SH", "688158.SH"}
    assert change.removals == {"688011.SH", "688068.SH"}
    assert "688037.SH" not in change.additions


@pytest.mark.parametrize(
    "text",
    [
        TABLE.replace("调出名单 调入名单", "调入名单 调出名单"),
        TABLE.replace("688068", "688011"),
        TABLE.replace("688100", "688011"),
        TABLE.replace("688100", "600001"),
        TABLE.replace("688158", "无代码"),
        "决定于2020年9月14日调整科创50指数样本。附件：科创50指数样本调整名单",
    ],
)
def test_unreadable_attachment_or_invalid_table_requires_evidence(text):
    with pytest.raises(ValueError):
        parse_star50_adjustment(html(text))


def word_xml(text):
    from xml.sax.saxutils import escape
    from zipfile import ZipFile

    output = BytesIO()
    ns = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
    with ZipFile(output, "w") as archive:
        archive.writestr(
            "word/document.xml",
            f'<w:document xmlns:w="{ns}"><w:body><w:p><w:r><w:t>{escape(text)}</w:t></w:r></w:p></w:body></w:document>',
        )
    return output.getvalue()


def test_word_xml_wps_attachment_uses_declared_table_not_reserve_list():
    from cnequity.datasets.index_constituents.index_notices import parse_star50_attachment

    change = parse_star50_attachment(word_xml(TABLE), kind="wps", effective_date=date(2020, 9, 14))
    assert change.additions == {"688100.SH", "688158.SH"}
    assert change.removals == {"688011.SH", "688068.SH"}
    with pytest.raises(ValueError, match="supported Word"):
        parse_star50_attachment(
            b"legacy opaque WPS binary", kind="wps", effective_date=date(2020, 9, 14)
        )


def test_workbook_scopes_target_index_and_ignores_reserve_sheet():
    from cnequity.datasets.index_constituents.index_notices import parse_star50_attachment

    incoming = pd.DataFrame(
        {
            "指数代码": ["000688", "000682"],
            "指数简称": ["科创50", "科创信息"],
            "证券代码": ["688100", "688101"],
        }
    )
    outgoing = pd.DataFrame(
        {
            "指数代码": ["000688", "000682"],
            "指数简称": ["科创50", "科创信息"],
            "证券代码": ["688011", "688012"],
        }
    )
    output = BytesIO()
    with pd.ExcelWriter(output, engine="openpyxl") as writer:
        incoming.to_excel(writer, index=False, sheet_name="调入")
        outgoing.to_excel(writer, index=False, sheet_name="调出")
        pd.DataFrame({"证券代码": ["688037"]}).to_excel(writer, index=False, sheet_name="备选名单")
    change = parse_star50_attachment(
        output.getvalue(), kind="xlsx", effective_date=date(2020, 9, 14)
    )
    assert change.additions == {"688100.SH"} and change.removals == {"688011.SH"}
    with pytest.raises(ValueError, match="incoming/outgoing"):
        parse_star50_attachment(opening(), kind="xlsx", effective_date=date(2020, 9, 14))


def test_pdf_attachment_with_repeated_caption_has_only_one_real_table(monkeypatch):
    from types import SimpleNamespace

    from cnequity.datasets.index_constituents import index_notices

    text = "附件：科创50指数样本调整名单 " + TABLE
    monkeypatch.setattr(
        index_notices,
        "PdfReader",
        lambda _: SimpleNamespace(pages=[SimpleNamespace(extract_text=lambda: text)]),
    )
    change = index_notices.parse_star50_attachment(
        b"isolated PDF", kind="pdf", effective_date=date(2020, 9, 14)
    )
    assert change.additions == {"688100.SH", "688158.SH"}


def test_no_change_requires_explicit_publisher_statement():
    from cnequity.datasets.index_constituents.index_notices import parse_star50_no_change_date

    assert parse_star50_no_change_date(
        html("于2024年12月13日收市后生效，科创50指数样本无变动。")
    ) == date(2024, 12, 16)
    with pytest.raises(ValueError, match="explicitly"):
        parse_star50_no_change_date(html("于2024年12月13日收市后生效，附件中未列出科创50指数。"))
