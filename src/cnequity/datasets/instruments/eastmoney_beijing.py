"""Listing dates of the Beijing board, from EastMoney's new-issue report.

The BSE quotation board names who trades but not since when, Baostock has no
Beijing stock, and CNINFO's calendar is asked for recent sessions only, so a
new lake knew the listing date of one Beijing stock in 360. An undated stock
is never owed a bar: a missing one was neither refilled nor reported.

``RPT_NEEQ_ISSUEINFO_LIST`` holds every Beijing issue (and those of the select
tier before the exchange opened) in one page. On 2026-12-25 its
``SELECT_LISTING_DATE`` equalled, for all 360 listed stocks, both the BSE's own
company list (``nqxxCnzq.do``, 18 pages behind a WAF) and the dates a
long-running lake holds.
"""

from __future__ import annotations

from datetime import date

from cnequity.datasets.eastmoney_windows import read_window
from cnequity.domain.bse_codes import legacy_to_current
from cnequity.domain.numeric import leading_date
from cnequity.domain.symbols import format_symbol, is_all_a_symbol

REPORT = "RPT_NEEQ_ISSUEINFO_LIST"
COLUMNS = "SECUCODE,SECURITY_CODE,SELECT_LISTING_DATE"


def parse(raw: list[dict]) -> dict[str, date]:
    """``{symbol: listing date}``, under current codes; a code with two dates has none."""
    renamed = legacy_to_current()
    dates: dict[str, date] = {}
    conflicts: set[str] = set()
    for item in raw:
        listed = leading_date(item.get("SELECT_LISTING_DATE"))
        code = str(item.get("SECURITY_CODE") or "").strip()
        code = renamed.get(code, code)
        if listed is None or not is_all_a_symbol(code, "BJ"):
            continue
        symbol = format_symbol(code, "BJ")
        if dates.setdefault(symbol, listed) != listed:
            conflicts.add(symbol)
    return {symbol: listed for symbol, listed in dates.items() if symbol not in conflicts}


def fetch_beijing_listing_dates(config, *, client=None) -> dict[str, date]:
    from cnequity.sources.eastmoney_client import EastMoneyClient

    owned = client is None
    if owned:
        client = EastMoneyClient(config=config)
    try:
        raw = read_window(
            REPORT, COLUMNS, "", key="instruments:beijing_listings", client=client, config=config
        )
    finally:
        if owned:
            client.close()
    return parse(raw)
