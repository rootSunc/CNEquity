"""ETF total shares, read from the two exchanges that register them.

Three published lists make one day:

* **SSE ETF 规模** and **SSE 交易型货币基金规模**: ``commonQuery.do``, one day a
  request, in 万份. The money-market ETFs are only on the second list.
* **SZSE 基金规模**: an xlsx report over a date window, in 份.

SZSE shows a day twice. The version up the same evening pads its codes with
spaces (``158000␠␠``); the final one, without padding, replaces it by the next
business morning. A padded recent day is therefore not published yet.
"""

from __future__ import annotations

import io
import json
import warnings
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, timedelta

import polars as pl

from cnequity.domain.symbols import format_symbol
from cnequity.orchestrator.outcomes import SourcePayloadError
from cnequity.sources import exchange as exchange_http

SSE_URL = "https://query.sse.com.cn/commonQuery.do"
SSE_REFERER = "https://www.sse.com.cn/"
#: Every fund of a list on one page: the largest held 952 in 2026-12.
SSE_PAGE_SIZE = 5000
SSE_ETF = "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L"
SSE_MONEY = "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_JYXJJ_SEARCH_L"

SZSE_URL = "https://www.szse.cn/api/report/ShowReport"
SZSE_REFERER = "https://fund.szse.cn/"
_SZSE_COLUMNS = ("日期", "基金代码", "基金规模(份)")

#: The first session each list has (SSE and SZSE checked 2026-12-26).
STARTS = {
    "sse_etf": date(2012, 1, 4),
    "sse_money": date(2013, 1, 28),
    "szse": date(2016, 12, 28),
}
#: How long a missing or provisional list may still be on its way: the next
#: business day, with a long weekend in between.
GRACE_DAYS = 5

SCHEMA = {"symbol": pl.Utf8, "trade_date": pl.Date, "total_shares": pl.Float64}


def empty() -> pl.DataFrame:
    return pl.DataFrame(schema=SCHEMA)


def _frame(rows: list[tuple[str, date, float]], label: str) -> pl.DataFrame:
    frame = pl.DataFrame(rows, schema=SCHEMA, orient="row")
    if frame.select("symbol", "trade_date").is_duplicated().any():
        raise SourcePayloadError(f"etf_shares: {label} lists a fund twice")
    return frame.sort("trade_date", "symbol")


def _row(code: str, market: str, day: date, shares: object, scale: float, label: str):
    try:
        value = float(str(shares).replace(",", ""))
    except ValueError:
        value = -1.0
    if len(code) != 6 or not code.isdigit() or not 0 <= value < float("inf"):
        raise SourcePayloadError(f"etf_shares: {label} has an unreadable row: {code!r} {shares!r}")
    return format_symbol(code, market), day, float(round(value * scale))


def parse_sse(body: bytes, day: date, label: str) -> pl.DataFrame:
    """One SSE list; empty when the exchange has nothing for *day*."""
    try:
        page = json.loads(body)["pageHelp"]
        data, total = page["data"] or [], int(page["total"])
        rows = [
            _row(item["SEC_CODE"].strip(), "SH", day, item["TOT_VOL"], 10_000, label)
            for item in data
            if item["STAT_DATE"] == day.isoformat()
        ]
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise SourcePayloadError(f"etf_shares: {label} is unreadable for {day}: {exc}") from exc
    if len(rows) != total:
        raise SourcePayloadError(f"etf_shares: {label} has {len(rows)} of {total} rows for {day}")
    return _frame(rows, label)


def fetch_sse(day: date, sql_id: str, *, config=None, client=None) -> pl.DataFrame:
    body = exchange_http.get(
        config,
        SSE_URL,
        params={
            "isPagination": "true",
            "pageHelp.pageSize": str(SSE_PAGE_SIZE),
            "pageHelp.pageNo": "1",
            "pageHelp.beginPage": "1",
            "pageHelp.cacheSize": "1",
            "pageHelp.endPage": "1",
            "sqlId": sql_id,
            "STAT_DATE": day.isoformat(),
        },
        referer=SSE_REFERER,
        client=client,
    )
    return parse_sse(body, day, "SSE money-market list" if sql_id == SSE_MONEY else "SSE list")


@dataclass(frozen=True)
class SzseReport:
    """The SZSE rows of a window, and its days still in their provisional version."""

    rows: pl.DataFrame
    provisional: frozenset[date]


def parse_szse(body: bytes, start: date, end: date) -> SzseReport:
    import pandas as pd

    try:
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message="Workbook contains no default style")
            sheet = pd.read_excel(io.BytesIO(body), dtype=str)
        records = list(sheet[list(_SZSE_COLUMNS)].itertuples(index=False, name=None))
        dated = [(date.fromisoformat(day), str(code), shares) for day, code, shares in records]
    except Exception as exc:  # noqa: BLE001 — not this report, or its "查询异常" row
        raise SourcePayloadError(f"etf_shares: SZSE report {start}..{end}: {exc}") from exc
    if any(not start <= day <= end for day, _code, _shares in dated):
        raise SourcePayloadError(f"etf_shares: SZSE report has rows outside {start}..{end}")
    rows = [_row(code.strip(), "SZ", day, shares, 1, "SZSE report") for day, code, shares in dated]
    return SzseReport(
        _frame(rows, "SZSE report"),
        frozenset(day for day, code, _shares in dated if code != code.strip()),
    )


def fetch_szse(start: date, end: date, *, config=None) -> SzseReport:
    body = exchange_http.impersonated_get(
        config,
        SZSE_URL,
        params={
            "SHOWTYPE": "xlsx",
            "CATALOGID": "scsj_fund_jjgm",
            "TABKEY": "tab1",
            "jjlb": "ETF",
            "txtStart": start.isoformat(),
            "txtEnd": end.isoformat(),
        },
        headers={"Referer": SZSE_REFERER},
        attempts=exchange_http.ATTEMPTS,
        timeout=60.0,
    )
    return parse_szse(body, start, end)


@dataclass
class EtfShares:
    """Reads days one at a time; with *by_month*, SZSE a calendar month at once.

    *client* is the ``httpx`` client SSE is asked on, kept open across days.
    """

    config: object
    today: date
    client: object = None
    by_month: bool = False
    _reports: dict[date, SzseReport] = field(default_factory=dict)

    def _sse(self, day: date, sql_id: str) -> pl.DataFrame:
        return fetch_sse(day, sql_id, config=self.config, client=self.client)

    def _szse(self, day: date) -> pl.DataFrame:
        start = end = day
        if self.by_month:
            start = day.replace(day=1)
            following = (start + timedelta(days=32)).replace(day=1)
            end = min(following - timedelta(days=1), max(day, self.today))
        if start not in self._reports:
            # Days are walked in order, so only the current window is kept.
            self._reports = {start: fetch_szse(start, end, config=self.config)}
        report = self._reports[start]
        if day in report.provisional and self._may_still_come(day):
            return empty()
        return report.rows.filter(pl.col("trade_date") == day)

    def _may_still_come(self, day: date) -> bool:
        return day >= self.today - timedelta(days=GRACE_DAYS)

    def day(self, day: date) -> tuple[pl.DataFrame, list[str]]:
        """*day*'s rows, and the lists that had none although they cover it.

        A recent day comes back empty until every list has it, so what is
        stored is the whole market's final version.
        """
        if day >= self.today:
            return empty(), []  # the final version is never out on the day itself
        readers: dict[str, Callable[[], pl.DataFrame]] = {
            "szse": lambda: self._szse(day),
            "sse_etf": lambda: self._sse(day, SSE_ETF),
            "sse_money": lambda: self._sse(day, SSE_MONEY),
        }
        frames: list[pl.DataFrame] = []
        missing: list[str] = []
        for name, read in readers.items():
            if day < STARTS[name]:
                continue
            frame = read()
            if not frame.is_empty():
                frames.append(frame)
            elif self._may_still_come(day):
                return empty(), []
            else:
                missing.append(name)
        return (pl.concat(frames).sort("symbol") if frames else empty()), missing
