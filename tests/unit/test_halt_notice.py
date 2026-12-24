"""Only a finished halt, stated in full for this security, is read from a notice."""

from datetime import date

import pytest

from cnequity.domain.halt_notice import stated_halts

# i18n-ignore: the notices are Chinese.
HEAD = "证券代码：920685 证券简称：新芝生物 "  # i18n-ignore
JULY = [(date(2026, 7, 16), date(2026, 7, 30))]


@pytest.mark.parametrize(
    ("text", "halts"),
    [
        ("公司股票自2026年7月16日起停牌。本公司股票自2026年7月30日起复牌。", JULY),  # i18n-ignore
        (
            "股票于2026 年7 月16 日（星期四）开市起停牌，\n于2026年7月30日（星期四）上午开市起复牌",  # i18n-ignore
            JULY,
        ),
        (
            "股票于2026年7月16日至2026年7月29日停牌，将于2026年7月30日开市起复牌",  # i18n-ignore
            JULY,
        ),
        (
            "因此于2026年7月16日在深交所停牌交易。于2026年7月30日在深交所恢复挂牌交易。",  # i18n-ignore
            JULY,
        ),
        # Restarted under another reason: only the last stretch is certain.
        (
            "自2026年7月1日起停牌，自2026年7月16日起停牌，自2026年7月30日起复牌",  # i18n-ignore
            JULY,
        ),
        # A resumption belongs to the stop before it, and a later stop is still open.
        (
            "2026年7月16日起停牌，2026年7月30日起复牌，2026年9月1日起停牌",  # i18n-ignore
            JULY,
        ),
        ("公司股票将于2026年7月30日开市起复牌", []),  # i18n-ignore
        ("自2026年7月16日起停牌，预计不晚于2026年7月30日起复牌", []),  # i18n-ignore
        ("自2026年7月16日起停牌，若获通过，2026年7月30日起复牌", []),  # i18n-ignore
        # The morning traded.
        ("自2026年7月16日下午开市起停牌，2026年7月30日起复牌", []),  # i18n-ignore
        ("公司可转债自2026年7月16日起停牌，2026年7月30日起复牌", []),  # i18n-ignore
        ("自2026年7月16日起停牌，2026年13月30日起复牌", []),  # i18n-ignore
    ],
)
def test_what_counts_as_a_stated_halt(text, halts):
    assert stated_halts(HEAD + text, ["920685", "430685"]) == halts


def test_a_notice_of_another_security_says_nothing():
    text = "自2026年7月16日起停牌，自2026年7月30日起复牌"  # i18n-ignore
    assert stated_halts(HEAD + text, ["600000"]) == []
    assert stated_halts(text, ["920685"]) == []
