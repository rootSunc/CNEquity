"""The halts an issuer's announcement states outright: from which day, until which.

Only a finished statement counts: a day the stock stops trading and a later day
it trades again, both in full in the notice's own text. An expected or
conditional day ("no later than", "if approved"), a halt that starts during the
session, a bond's halt and a notice that names another security say nothing.
Titles are a different matter, see :mod:`cnequity.domain.announced_halts`.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from datetime import date

_DAY = r"(\d{4})年(\d{1,2})月(\d{1,2})日"  # i18n-ignore
_MARKET = r"(?:在?(?:深圳|上海|北京)?(?:深交所|上交所|北交所|证券交易所))?"  # i18n-ignore
_OPENING = r"(?:起|(?:上午)?(?:开市|开盘)(?:时)?起?)?"  # i18n-ignore
# The notices are Chinese, hence the ignored literals.
_STOP = re.compile(
    _DAY  # i18n-ignore
    + rf"(?:至{_DAY})?"  # i18n-ignore
    + _OPENING
    + _MARKET
    + r"(?:连续|临时)?停牌(?!前|公告|进展|的公告)"  # i18n-ignore
)
_RESUME = re.compile(
    _DAY + _OPENING + _MARKET + r"(?:复牌|恢复(?:挂牌)?交易|恢复挂牌)(?!公告|的公告)"  # i18n-ignore
)
_UNSETTLED = re.compile(
    "预计|不晚于|不迟于|最晚|最迟|不超过|争取|承诺|原定|原计划|若|如果|如未|如公司|未能|前复牌"  # i18n-ignore
)
_OTHER_PAPER = re.compile("债|转股|权证|优先股|子公司")  # i18n-ignore
_WEEKDAY = re.compile(r"\((?:星期|周).\)")  # i18n-ignore


def _plain(text: str) -> str:
    text = re.sub(r"\s+", "", text).replace("（", "(").replace("）", ")")
    return _WEEKDAY.sub("", text)


def _days(pattern: re.Pattern[str], text: str) -> set[date]:
    found = set()
    for match in pattern.finditer(text):
        # The words of the same sentence that come before the day.
        lead = re.split("[。；;]", text[max(0, match.start() - 80) : match.start()])[-1]
        if _UNSETTLED.search(lead) or _OTHER_PAPER.search(lead[-20:]):
            continue
        try:
            found.add(date(*(int(part) for part in match.groups()[:3])))
        except ValueError:
            continue
    return found


def stated_halts(text: str, codes: Iterable[str]) -> list[tuple[date, date]]:
    """``(first day without trading, first day trading again)`` for each halt *text* states.

    *codes* are the security's six-digit codes, former ones included; a notice
    that carries none of them after a code heading states nothing about it.
    Where a halt was restarted under another reason only its last stretch is
    certain, so a resumption closes the latest stop before it.
    """
    text = _plain(text)
    named = set(re.findall(r"(?:证券|股票|A股|公司)代码[：:]?(\d{6})", text))  # i18n-ignore
    if not named & set(codes):
        return []
    stops, resumes = _days(_STOP, text), _days(_RESUME, text)
    halts = []
    previous = date.min
    for resume in sorted(resumes):
        starts = [day for day in stops if previous <= day < resume]
        if starts:
            halts.append((max(starts), resume))
        previous = resume
    return halts
