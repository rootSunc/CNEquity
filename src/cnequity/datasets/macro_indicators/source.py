"""``macro_indicators`` on the core source protocol: EastMoney, Sina, SAFE and the PBOC.

Rows carry their own ``source`` rather than taking the step's blanket value, so
a stored row always names the feed it came from.

Rates, prices, money and credit come from EastMoney's datacenter
(``cnequity.sources.eastmoney_dc``); the offshore and onshore yuan and the
dollar index are Sina forex day-kline closes (:data:`SINA_FX`); the central
parity is SAFE's table (``cnequity.sources.safe``); 社融 and 住户存款 come from
the PBOC, which publishes them (``cnequity.sources.pboc``, answered from the
raw archive while fresh). push2his is not consulted.

Two ways in:

* :func:`fetch_macro_indicators` is a run day: each daily rate report for that
  day, the last year of LPR, every 存款准备金率 change, the whole history of
  each monthly report, the day's FX closes and central parity, and the PBOC
  series. A failed series is recorded in *failures* and does not drop the
  others.
* :func:`fetch_daily_rates_range` is the daily series over a window: one paged
  range query per rate report, one Sina kline per FX series and one SAFE
  table. A failed rate report fails the window; a failed FX source does not.

Monthly observations are stamped at month end. EastMoney reports them at month
*start* (``REPORT_DATE = 2026-07-01``), so they are converted; changing this
convention would double-write every month already stored under a second key.
"""

from __future__ import annotations

import calendar
import logging
import math
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta

import polars as pl

from cnequity.sources import eastmoney_dc, pboc, safe, sina
from equitylake_core.source import Fetcher, FetchError, Request, gather

logger = logging.getLogger(__name__)

DATASET = "macro_indicators"

_TREASURY_REPORT = "RPTA_WEB_TREASURYYIELD"
_TREASURY_COLUMNS = "SOLAR_DATE,EMM00166466,EMG00001310"
_SHIBOR_REPORT = "RPT_IMP_INTRESTRATEN"
_SHIBOR_COLUMNS = "REPORT_DATE,INDICATOR_ID,IR_RATE"
_SHIBOR_FILTER = '(MARKET_CODE="001")(CURRENCY_CODE="CNY")'
#: Shibor tenors by the report's INDICATOR_ID. Measured 2026-12-18: all eight
#: start 2006-10-08 and are published together on every fixing day.
SHIBOR_TENORS = {
    "001": "shibor_on",
    "101": "shibor_1w",
    "102": "shibor_2w",
    "201": "shibor_1m",
    "203": "shibor_3m",
    "206": "shibor_6m",
    "209": "shibor_9m",
    "301": "shibor_1y",
}
_LPR_REPORT = "RPTA_WEB_RATE"
_LPR_COLUMNS = "TRADE_DATE,LPR1Y,LPR5Y"
#: The first reformed (monthly) LPR. Before it RPTA_WEB_RATE's LPR1Y is the
#: old daily 贷款基础利率, a different benchmark under the same column.
LPR_REFORM_DATE = date(2019, 8, 20)
#: Each run reads the last year of LPR rather than its own day: a release
#: dated on a weekend (2026-09-20) is never a run day, and a column added
#: later (LPR5Y, 2026-11-01) gets its recent history on the next run.
LPR_LOOKBACK_DAYS = 366

#: The daily rate reports and the columns they carry them in. Both reports
#: take a ``(COL>='…')(COL<='…')`` range and page it — measured 2026-09-25:
#: inclusive at both ends. The treasury rows also carry the US 10Y; the Shibor
#: rows carry all eight tenors, told apart by a match column (2016..2026 is
#: about 44 pages of 500, measured 2026-12-18). The Shibor key stays
#: ``shibor_3m`` so its unit name (``eastmoney:shibor_3m``) does not change.
#: LPR stays a per-day window: its LPR1Y is the old 贷款基础利率 until 2019-08,
#: so a long range would file a different benchmark under the same indicator.
#:   key: (report, columns, base filter, date column,
#:         ((id, value column, (match column, match value) | None), ...))
_DAILY_SERIES = {
    "cnbond_yield_10y": (
        _TREASURY_REPORT,
        _TREASURY_COLUMNS,
        "",
        "SOLAR_DATE",
        (
            ("cnbond_yield_10y", "EMM00166466", None),
            ("usbond_yield_10y", "EMG00001310", None),
        ),
    ),
    "shibor_3m": (
        _SHIBOR_REPORT,
        _SHIBOR_COLUMNS,
        _SHIBOR_FILTER,
        "REPORT_DATE",
        tuple(
            (tenor_id, "IR_RATE", ("INDICATOR_ID", code))
            for code, tenor_id in SHIBOR_TENORS.items()
        ),
    ),
}

#: First published value of each daily series, measured 2026-09-25. The
#: treasury report has rows from 1990-12-19, but its 10Y column is null until
#: 2002-01-04; every Shibor tenor starts with Shibor itself on 2006-10-08.
DAILY_SERIES_FIRST_OBS = {
    "cnbond_yield_10y": date(2002, 1, 4),
    **{tenor_id: date(2006, 10, 8) for tenor_id in SHIBOR_TENORS.values()},
}

ROW_SCHEMA = {
    "indicator_id": pl.Utf8,
    "obs_date": pl.Date,
    "value": pl.Float64,
    "frequency": pl.Utf8,
    "source": pl.Utf8,
}

# Monthly series published on EastMoney's 经济数据 pages, read directly.
#   pmi_manufacturing  制造业 PMI          data.eastmoney.com/cjsj/pmi.html
#   m2_yoy             M2 同比增长 (%)     data.eastmoney.com/cjsj/hbgyl.html
# `columns` is the full set the page requests; only `value_column` is kept, but
# asking for the page's own column list is what keeps the report accepting it.
MONTHLY_SERIES = {
    "pmi_manufacturing": {
        "report": "RPT_ECONOMY_PMI",
        "columns": "REPORT_DATE,TIME,MAKE_INDEX,MAKE_SAME,NMAKE_INDEX,NMAKE_SAME",
        "value_column": "MAKE_INDEX",
    },
    "m2_yoy": {
        "report": "RPT_ECONOMY_CURRENCY_SUPPLY",
        "columns": (
            "REPORT_DATE,TIME,BASIC_CURRENCY,BASIC_CURRENCY_SAME,"
            "CURRENCY,CURRENCY_SAME,FREE_CASH,FREE_CASH_SAME"
        ),
        # BASIC_CURRENCY is the M2 level; _SAME is its year-on-year change.
        # CURRENCY_SAME is M1 year-on-year change, read from the same response.
        "value_column": "BASIC_CURRENCY_SAME",
        "extra_columns": (("m1_yoy", "CURRENCY_SAME"),),
    },
    "cpi_yoy": {
        "report": "RPT_ECONOMY_CPI",
        "columns": "REPORT_DATE,TIME,NATIONAL_SAME,NATIONAL_BASE,NATIONAL_SEQUENTIAL",
        "value_column": "NATIONAL_SAME",
    },
    "ppi_yoy": {
        "report": "RPT_ECONOMY_PPI",
        "columns": "REPORT_DATE,TIME,BASE,BASE_SAME,BASE_ACCUMULATE",
        "value_column": "BASE_SAME",
    },
    # 外汇和黄金储备, both in 亿美元 (data.eastmoney.com/cjsj/hjwh.html).
    # Measured 2026-12-18: 2008-01 onward; the gold column is null before 2015-06.
    "fx_reserves": {
        "report": "RPT_ECONOMY_GOLD_CURRENCY",
        "columns": (
            "REPORT_DATE,TIME,GOLD_RESERVES,GOLD_RESERVES_SAME,GOLD_RESERVES_SEQUENTIAL,"
            "FOREX,FOREX_SAME,FOREX_SEQUENTIAL"
        ),
        "value_column": "FOREX",
        "extra_columns": (("gold_reserves", "GOLD_RESERVES"),),
    },
    # 新增人民币贷款, the month's increment in 亿元 (data.eastmoney.com/cjsj/xzxd.html).
    "rmb_loans_new": {
        "report": "RPT_ECONOMY_RMB_LOAN",
        "columns": (
            "REPORT_DATE,TIME,RMB_LOAN,RMB_LOAN_SAME,RMB_LOAN_SEQUENTIAL,"
            "RMB_LOAN_ACCUMULATE,LOAN_ACCUMULATE_SAME"
        ),
        "value_column": "RMB_LOAN",
    },
}

#: 存款准备金率 (data.eastmoney.com/cjsj/ckzbj.html): one row per PBOC change,
#: the whole history (58 changes from 2007-01, measured 2026-12-18) in one page.
#: Each row is the ratio after the change, filed on its effective date
#: (TRADE_DATE) with frequency ``event``; a day between changes has no row.
_RRR_REPORT = "RPT_ECONOMY_DEPOSIT_RESERVE"
_RRR_COLUMNS = (
    "REPORT_DATE,PUBLISH_DATE,TRADE_DATE,INTEREST_RATE_BB,INTEREST_RATE_BA,CHANGE_RATE_B,"
    "INTEREST_RATE_SB,INTEREST_RATE_SA,CHANGE_RATE_S,NEXT_SH_RATE,NEXT_SZ_RATE,MONTH_DATE,"
    "TRADE_DATE_NEW"
)
#: (indicator_id, column): 大型 and 中小型 金融机构, after the change.
_RRR_TARGETS = (("rrr_large", "INTEREST_RATE_BA"), ("rrr_small", "INTEREST_RATE_SA"))
_CN_DATE_RE = re.compile(r"^(\d{4})年(\d{1,2})月(\d{1,2})日")

#: Sina's forex day kline: one call returns the whole published history.
#: Measured 2026-10-31: bars start 2014-11-07, fields date, open, low, high,
#: close; the close sits a few pips from EastMoney's push2his print of the
#: same day. push2his is not a fallback: that host refuses requests, and
#: splicing the two prints would invent a day change.
_SINA_FX_URL = (
    "https://vip.stock.finance.sina.com.cn/forex/api/jsonp.php/"
    "var%20_{symbol}=/NewForexService.getDayKLine?symbol={symbol}"
)
#: indicator_id: (Sina symbol, sane close range, label). Measured 2026-12-19:
#: ``fx_susdcny`` starts 1994-08-30 and ``DINIW`` 1985-11-08. Each close is the
#: last price of the session, not an official fixing: Sina's quote for
#: ``fx_susdcny`` is stamped 03:00, the end of the CFETS night session (23:30
#: before 2023), so it differs from CFETS's official 16:30 close (2015-08-11:
#: 6.3248 here against the official 6.3231).
SINA_FX = {
    "usdcnh": ("fx_susdcnh", (1.0, 20.0), "离岸人民币"),
    "usdcny": ("fx_susdcny", (1.0, 20.0), "在岸人民币"),
    "dxy": ("DINIW", (50.0, 200.0), "美元指数"),
}
USDCNH_URL = _SINA_FX_URL.format(symbol="fx_susdcnh")

#: 人民币汇率中间价 from SAFE (``cnequity.sources.safe``): the table quotes CNY
#: per 100 units of each currency below (2026-12-18: 美元 670.6 against CFETS
#: USD/CNY 6.7060, 日元 4.1495 against CFETS 100JPY/CNY 4.1495), filed here per
#: one unit. The euro column is ``-`` before 2002-04-02.
CENTRAL_PARITY = {
    "cny_central_parity_usd": "美元",
    "cny_central_parity_eur": "欧元",
    "cny_central_parity_jpy": "日元",
    "cny_central_parity_hkd": "港元",
}
CENTRAL_PARITY_PER = 100.0
_QUOTED = re.compile(r'"([^"]*)"')
_MONTH_RE = re.compile(r"^(\d{4})[-年/.](\d{1,2})月?")


# --- values and dates --------------------------------------------------------


def _finite_float(value: object) -> float | None:
    if value is None or value == "":
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _parse_obs_date(value: object) -> date | None:
    if value is None:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _to_month_end(value: date) -> date:
    return value.replace(day=calendar.monthrange(value.year, value.month)[1])


def parse_series_obs_date(value: object) -> date | None:
    """A monthly observation date, mapped to the last day of its month.

    Accepts ISO dates (EastMoney's ``2026-07-01 00:00:00``) and separated month
    forms (``2026年07月份``, ``2026-07``). ``None`` when unparseable: the row
    is dropped rather than stamped with a fabricated date.
    """
    if value is None:
        return None
    if isinstance(value, date):
        return _to_month_end(value)
    text = str(value).strip()
    try:
        return _to_month_end(date.fromisoformat(text[:10]))
    except ValueError:
        pass
    match = _MONTH_RE.match(text)
    if match:
        year, month = int(match.group(1)), int(match.group(2))
        if 1 <= month <= 12:
            return date(year, month, calendar.monthrange(year, month)[1])
    return None


def _row(indicator_id: str, obs: date, value: float, frequency: str, source: str) -> dict:
    return {
        "indicator_id": indicator_id,
        "obs_date": obs,
        "value": value,
        "frequency": frequency,
        "source": source,
    }


# --- requests ----------------------------------------------------------------
#
# Keys say what a request is for and the window its rows must fall in:
# ``macro_indicators:<kind>:<series>:<from>:<to>``. ``parse`` reads them back.


def _key(kind: str, series: str, lo: date | None, hi: date) -> str:
    return f"{DATASET}:{kind}:{series}:{lo.isoformat() if lo else ''}:{hi.isoformat()}"


def _read_key(request: Request) -> tuple[str, str, date | None, date]:
    base = request.key.rsplit(":p", 1)[0] if request.source == eastmoney_dc.SOURCE else request.key
    _, kind, series, lo, hi = base.split(":")
    return kind, series, (date.fromisoformat(lo) if lo else None), date.fromisoformat(hi)


def _daily_request(series: str, lo: date, hi: date, *, ranged: bool) -> Request:
    report, columns, base, column, _ = _DAILY_SERIES[series]
    if ranged:
        window = f"({column}>='{lo.isoformat()}')({column}<='{hi.isoformat()}')"
        return eastmoney_dc.report_request(
            report,
            columns,
            key=_key("range", series, lo, hi),
            filter_expr=f"{base}{window}",
            sort_columns=column,
            sort_types="1",
        )
    return eastmoney_dc.report_request(
        report,
        columns,
        key=_key("day", series, hi, hi),
        filter_expr=f"{base}({column}='{hi.isoformat()}')",
    )


def _lpr_request(day: date) -> Request:
    lo = max(LPR_REFORM_DATE, day - timedelta(days=LPR_LOOKBACK_DAYS))
    return eastmoney_dc.report_request(
        _LPR_REPORT,
        _LPR_COLUMNS,
        key=_key("lpr", "lpr_1y", lo, day),
        filter_expr=f"(TRADE_DATE>='{lo.isoformat()}')(TRADE_DATE<='{day.isoformat()}')",
    )


def _monthly_request(series: str, day: date) -> Request:
    spec = MONTHLY_SERIES[series]
    return eastmoney_dc.report_request(
        spec["report"],
        spec["columns"],
        key=_key("monthly", series, None, day),
        sort_columns="REPORT_DATE",
        sort_types="-1",
    )


def _rrr_request(day: date) -> Request:
    return eastmoney_dc.report_request(
        _RRR_REPORT,
        _RRR_COLUMNS,
        key=_key("rrr", "rrr", None, day),
        sort_columns="REPORT_DATE",
        sort_types="-1",
    )


def _sina_fx_request(series: str, lo: date, hi: date) -> Request:
    symbol = SINA_FX[series][0]
    return Request(sina.SOURCE, _key("sinafx", series, lo, hi), _SINA_FX_URL.format(symbol=symbol))


def _usdcnh_request(lo: date, hi: date) -> Request:
    return _sina_fx_request("usdcnh", lo, hi)


def _central_parity_request(lo: date, hi: date) -> Request:
    return Request(
        safe.SOURCE, _key("parity", "cny_central_parity", lo, hi), safe.query_url(lo, hi)
    )


def _fx_requests(lo: date, hi: date, config) -> list[Request]:
    """Sina's FX closes and SAFE's central parity over ``[lo, hi]``."""
    if lo > hi:
        return []
    requests = []
    if _sina_enabled(config):
        requests.extend(_sina_fx_request(series, lo, hi) for series in SINA_FX)
    if _safe_enabled(config):
        requests.append(_central_parity_request(lo, hi))
    return requests


def unit_of(request: Request) -> str:
    """The name a failed request is reported under: ``<publisher>:<series>``."""
    kind, series, _, _ = _read_key(request)
    if kind == "sinafx":
        return f"sina:{series}"
    if kind == "parity":
        return f"safe:{series}"
    return f"eastmoney:{series}"


# --- parsing -----------------------------------------------------------------


def parse_usdcnh(request: Request, body: bytes, lo: date, hi: date) -> list[dict]:
    """``usdcnh`` closes inside ``[lo, hi]``; see :func:`parse_sina_fx`."""
    return parse_sina_fx(request, body, "usdcnh", lo, hi)


def parse_sina_fx(request: Request, body: bytes, series: str, lo: date, hi: date) -> list[dict]:
    """Closes inside ``[lo, hi]`` from one Sina JSONP body.

    A bar outside the window, or a close outside the series' sane range, is
    dropped. A body with no dated bar is refused, so a changed page cannot
    pass as an empty series.
    """
    _, (low, high), label = SINA_FX[series]
    match = _QUOTED.search(body.decode("utf-8", "replace"))
    quoted = match.group(1).strip() if match else ""
    if not quoted:
        raise FetchError(request, f"{label}日K没有行情")
    rows: list[dict] = []
    saw_date = False
    for piece in quoted.split("|"):
        parts = piece.split(",")
        if len(parts) < 5 or not parts[0]:
            continue
        try:
            obs = date.fromisoformat(parts[0][:10])
        except ValueError:
            continue
        saw_date = True
        if not lo <= obs <= hi:
            continue
        close = _finite_float(parts[4])
        if close is None or not low < close < high:
            continue
        rows.append(_row(series, obs, close, "daily", "sina"))
    if not saw_date:
        raise FetchError(request, f"{label}日K没有日期")
    return rows


def parse_central_parity(request: Request, body: bytes, lo: date, hi: date) -> list[dict]:
    """SAFE's central parity rows inside ``[lo, hi]``, per one unit of currency."""
    rows = []
    for item in safe.parse_table(request, body):
        obs = _parse_obs_date(item["date"])
        if obs is None or not lo <= obs <= hi:
            continue
        for indicator_id, column in CENTRAL_PARITY.items():
            value = _finite_float(item.get(column))
            if value is not None and value > 0:
                rows.append(_row(indicator_id, obs, value / CENTRAL_PARITY_PER, "daily", "safe"))
    return rows


def _parse_daily(request: Request, body: bytes, series: str, lo: date, hi: date, ranged: bool):
    _, _, _, column, targets = _DAILY_SERIES[series]
    rows = []
    for item in eastmoney_dc.records(request, body):
        obs = _parse_obs_date(item.get(column))
        if obs is None:
            continue
        for target_id, value_column, match in targets:
            if match is not None and str(item.get(match[0])) != match[1]:
                continue
            value = _finite_float(item.get(value_column))
            if value is None:
                continue
            if not lo <= obs <= hi:
                if ranged:
                    # The report ignored the range filter: file nothing it
                    # was not asked for.
                    raise FetchError(
                        request,
                        f"returned {column}={obs.isoformat()} for the range "
                        f"{lo.isoformat()}..{hi.isoformat()}; the range filter was not applied",
                    )
                continue
            rows.append(_row(target_id, obs, value, "daily", "eastmoney"))
    return rows


def _parse_lpr(request: Request, body: bytes, lo: date, hi: date) -> list[dict]:
    rows = []
    for item in eastmoney_dc.records(request, body):
        obs = _parse_obs_date(item.get("TRADE_DATE"))
        if obs is None or not lo <= obs <= hi:
            continue
        for target_id, value_column in (("lpr_1y", "LPR1Y"), ("lpr_5y", "LPR5Y")):
            value = _finite_float(item.get(value_column))
            if value is not None:
                rows.append(_row(target_id, obs, value, "monthly", "eastmoney"))
    return rows


def _parse_monthly(request: Request, body: bytes, series: str, hi: date) -> list[dict]:
    """Every month up to *hi*: a report returns its whole history (~220 months
    back to 2008) in one page, and a first run backfills the series."""
    spec = MONTHLY_SERIES[series]
    targets = [(series, spec["value_column"]), *spec.get("extra_columns", ())]
    rows = []
    for item in eastmoney_dc.records(request, body):
        obs = parse_series_obs_date(item.get("REPORT_DATE") or item.get("TIME"))
        if obs is None or obs > hi:
            continue
        for target_id, value_column in targets:
            value = _finite_float(item.get(value_column))
            if value is not None:
                rows.append(_row(target_id, obs, value, "monthly", "eastmoney"))
    return rows


def _rrr_effective_date(item: dict) -> date | None:
    obs = _parse_obs_date(item.get("TRADE_DATE_NEW"))
    if obs is not None:
        return obs
    match = _CN_DATE_RE.match(str(item.get("TRADE_DATE") or ""))
    if match is None:
        return None
    try:
        return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
    except ValueError:
        return None


def _parse_rrr(request: Request, body: bytes, hi: date) -> list[dict]:
    """Every change effective on or before *hi*: an announced change does not
    hold before its effective date."""
    rows = []
    for item in eastmoney_dc.records(request, body):
        obs = _rrr_effective_date(item)
        if obs is None or obs > hi:
            continue
        for target_id, value_column in _RRR_TARGETS:
            value = _finite_float(item.get(value_column))
            if value is not None and 0 <= value < 30:
                rows.append(_row(target_id, obs, value, "event", "eastmoney"))
    return rows


class MacroIndicators:
    """The core ``Source``: ``plan`` is done by the two fetches below, which
    know their windows; this parses and pages whatever they asked."""

    def following(self, request: Request, body: bytes, earlier: list[bytes]) -> Request | None:
        if request.source == eastmoney_dc.SOURCE:
            return eastmoney_dc.following(request, body, earlier)
        return None

    def __init__(self, requests: list[Request] | None = None):
        self.requests = requests or []

    def plan(self, gaps: pl.DataFrame) -> list[Request]:
        return list(self.requests)

    def parse(self, request: Request, body: bytes) -> pl.DataFrame:
        kind, series, lo, hi = _read_key(request)
        if kind == "sinafx":
            rows = parse_sina_fx(request, body, series, lo, hi)
        elif kind == "parity":
            rows = parse_central_parity(request, body, lo, hi)
        elif kind in ("day", "range"):
            rows = _parse_daily(request, body, series, lo, hi, kind == "range")
        elif kind == "lpr":
            rows = _parse_lpr(request, body, lo, hi)
        elif kind == "rrr":
            rows = _parse_rrr(request, body, hi)
        else:
            rows = _parse_monthly(request, body, series, hi)
        return pl.DataFrame(rows, schema=ROW_SCHEMA)


# --- fetching ----------------------------------------------------------------


def _unavailable(message: str) -> Exception:
    # Imported here: ``cnequity.orchestrator`` imports the steps, which import this.
    from cnequity.orchestrator.outcomes import SourceUnavailableError

    return SourceUnavailableError(message)


def _gather(requests: list[Request], *, client, config):
    from cnequity.sources.eastmoney_client import EastMoneyClient

    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)
    try:
        policies = {
            eastmoney_dc.SOURCE: eastmoney_dc.policy(client),
            sina.SOURCE: sina.policy(config),
            safe.SOURCE: safe.policy(config),
        }
        got = gather(Fetcher(policies), MacroIndicators(requests), pl.DataFrame())
        eastmoney_dc.settle(client, got.failed)
    finally:
        if owns:
            client.close()
    return got


def _frame(rows: pl.DataFrame) -> pl.DataFrame:
    if rows.is_empty():
        return pl.DataFrame(schema=ROW_SCHEMA)
    return rows.cast(ROW_SCHEMA)


def _sina_enabled(config) -> bool:
    return config is None or config.sources.get("sina", True)


def _safe_enabled(config) -> bool:
    return config is None or config.sources.get("safe", True)


def fetch_daily_rates_range(start: date, end: date, *, client=None, config=None) -> pl.DataFrame:
    """The daily rates, Sina's FX closes and the central parity on every published day in ``[start, end]``.

    The backfill window and the daily run's recent lookback. Days a report
    carries without a value (treasury rows kept for US-only sessions and CN
    holidays) are dropped. A rate report that fails fails the window; Sina and
    SAFE are separate hosts, so losing them does not drop the rates that arrived.
    """
    requests = [_daily_request(series, start, end, ranged=True) for series in _DAILY_SERIES]
    requests.extend(_fx_requests(start, end, config))
    got = _gather(requests, client=client, config=config)
    for failure in got.failed:
        if failure.request.source in (sina.SOURCE, safe.SOURCE):
            logger.warning("macro %s range fetch failed: %s", unit_of(failure.request), failure)
        else:
            raise _unavailable(f"macro_indicators: {failure}")
    return (
        _frame(got.rows)
        .unique(subset=["indicator_id", "obs_date"], keep="last", maintain_order=True)
        .sort(["indicator_id", "obs_date"])
    )


def fetch_macro_indicators(
    trade_date: date,
    *,
    client=None,
    config=None,
    failures: list[tuple[str, str]] | None = None,
    completed_units: set[str] | None = None,
) -> pl.DataFrame:
    """One run day of every series; see the module docstring.

    With *failures*, a series that got no usable answer is recorded there as
    ``(unit, reason)`` and the others are kept; without it, the first failure
    raises. *completed_units* collects the units that answered.
    """
    requests = [
        _daily_request(series, trade_date, trade_date, ranged=False) for series in _DAILY_SERIES
    ]
    requests.append(_lpr_request(trade_date))
    requests.append(_rrr_request(trade_date))
    requests.extend(_fx_requests(trade_date, trade_date, config))
    requests.extend(_monthly_request(series, trade_date) for series in MONTHLY_SERIES)
    got = _gather(requests, client=client, config=config)
    failed = {unit_of(f.request): str(f) for f in got.failed}
    if failed and failures is None:
        raise _unavailable(f"macro_indicators: {got.failed[0]}")
    if failures is not None:
        failures.extend(failed.items())
    if completed_units is not None:
        completed_units.update(unit_of(r) for r in requests if unit_of(r) not in failed)

    rows = _frame(got.rows)
    for unit, read in (
        ("pboc:social_financing", _social_financing_rows),
        ("pboc:household_deposits", _household_deposits_rows),
    ):
        try:
            extra = read(
                trade_date, config=config, failures=failures, completed_units=completed_units
            )
        except Exception as exc:
            if failures is None:
                raise
            failures.append((unit, str(exc)))
            extra = []
        if extra:
            rows = pl.concat([rows, pl.DataFrame(extra, schema=ROW_SCHEMA)], how="vertical")
    if rows.is_empty():
        return pl.DataFrame()
    # Daily reports come first, so an LPR already on the daily report wins
    # over a monthly restatement of the same (indicator_id, obs_date).
    return rows.unique(subset=["indicator_id", "obs_date"], keep="first", maintain_order=True)


# --- 社融, from the PBOC ------------------------------------------------------
#
# 社会融资规模 is a PBOC statistic, read from the PBOC's own 社会融资规模增量统计表
# rather than a republisher, for a reason measured on 2026-08-01: MOFCOM, which
# this replaced, was serving 2026-04 as 6245 after the PBOC had revised it to
# 6238, and its newest month was two release cycles behind. The intermediary was
# propagating a superseded vintage, so it is not a safe backup either.

SOCIAL_FINANCING_TOPIC = "社会融资规模"
SOCIAL_FINANCING_TABLE = "社会融资规模增量统计表"
#: Column 0 is the month, column 1 the headline 增量; the rest are its components.
SOCIAL_FINANCING_COLUMN = 1
SOCIAL_FINANCING_START_YEAR = 2015

# 住户存款 is the 余额 row of the PBOC's 金融机构人民币信贷收支表 (本外币 tables sit
# beside it; this is the 人民币 one). Measured 2026-12-19: 2015 onward each year
# has an .xlsx with items as rows and that year's months as columns, in 亿元,
# under the row label ``1.住户存款``; before 2015 the topic page carries no
# workbook link. The topic page also lists 存款类金融机构人民币信贷收支表, whose
# name contains this one's, but it comes after it on every page checked.
HOUSEHOLD_DEPOSITS_TOPIC = "金融机构信贷收支统计"
HOUSEHOLD_DEPOSITS_TABLE = "金融机构人民币信贷收支表"
HOUSEHOLD_DEPOSITS_ITEM = "住户存款"
HOUSEHOLD_DEPOSITS_START_YEAR = 2015


class PBOCSeriesError(RuntimeError):
    """The publisher did not provide a complete requested series."""


@dataclass(frozen=True)
class PBOCSeries:
    """One PBOC statistic: where its workbook is and how to read it."""

    indicator_id: str
    topic: str
    table: str
    start_year: int
    read: Callable[[bytes], list[dict]]


PBOC_SERIES = {
    "social_financing": PBOCSeries(
        "social_financing",
        SOCIAL_FINANCING_TOPIC,
        SOCIAL_FINANCING_TABLE,
        SOCIAL_FINANCING_START_YEAR,
        lambda body: pboc.parse_month_column(body, SOCIAL_FINANCING_COLUMN),
    ),
    "household_deposits": PBOCSeries(
        "household_deposits",
        HOUSEHOLD_DEPOSITS_TOPIC,
        HOUSEHOLD_DEPOSITS_TABLE,
        HOUSEHOLD_DEPOSITS_START_YEAR,
        lambda body: pboc.parse_item_row(body, HOUSEHOLD_DEPOSITS_ITEM),
    ),
}


class _PBOCWalk:
    """The core ``Source`` for the per-year walks to one series' workbooks."""

    def __init__(self, series: PBOCSeries, requests: list[Request]):
        self.series = series
        self.requests = requests

    def plan(self, gaps: pl.DataFrame) -> list[Request]:
        return list(self.requests)

    def following(self, request: Request, body: bytes, earlier: list[bytes]) -> Request | None:
        return pboc.following(request, body, topic=self.series.topic, table_label=self.series.table)

    def parse(self, request: Request, body: bytes) -> pl.DataFrame:
        schema = {"year": pl.Int32, "obs_date": pl.Date, "value": pl.Float64}
        if pboc.page_of(request) < 3:
            return pl.DataFrame(schema=schema)
        rows = self.series.read(body)
        if not rows:
            raise FetchError(request, "parsed to no rows; layout may have changed")
        year = pboc.year_of(request)
        return pl.DataFrame([{"year": year, **row} for row in rows], schema=schema)


def _pboc_archive(config):
    """Where PBOC answers are kept and reused from: the raw archive, without a run capture.

    Always kept, whatever ``[raw_archive]`` says: these pages and workbooks
    are what the old ``meta/source_cache/pboc`` held, and without them every
    run would walk the site again.
    """
    if config is None or not hasattr(config, "meta_root"):
        return None
    from cnequity.sources.archive import PayloadArchive
    from cnequity.storage.raw_archive import RawPayloadArchive

    kept = RawPayloadArchive(
        config.meta_root,
        enabled=True,
        datasets=[DATASET],
        compression=getattr(config, "raw_archive_compression", "gzip"),
        max_payload_bytes=getattr(config, "raw_archive_max_payload_bytes", None),
    )
    return PayloadArchive(kept, DATASET, source=pboc.SOURCE)


def fetch_social_financing(*, start_year: int = SOCIAL_FINANCING_START_YEAR, **kwargs):
    """社融增量 as ``[{"obs_date", "value"}, ...]``; see :func:`fetch_pboc_series`."""
    return fetch_pboc_series(PBOC_SERIES["social_financing"], start_year=start_year, **kwargs)


def fetch_pboc_series(
    series: PBOCSeries,
    *,
    config=None,
    start_year: int | None = None,
    strict: bool = False,
    failures_by_year: dict[int, str] | None = None,
    completed_years: set[int] | None = None,
    today: date | None = None,
) -> list[dict]:
    """One PBOC series as ``[{"obs_date", "value"}, ...]``, every year from
    *start_year* (the series' own first year by default).

    Newest year first, and the first reading of a month wins. Workbooks overlap:
    the 2019 file restates 2017-2019 under the 完善后 caliber (2017-01 = 37720)
    while the 2017 file still carries the original 36970.49. The later
    publication is the current official series, so descending order is
    load-bearing.

    By default a year that cannot be read is recorded in *failures_by_year*
    (``0`` for the index) and skipped, so a later run fills it. ``strict``
    raises instead, for paths that must not advance on a partial series.
    """
    fetcher = Fetcher({pboc.SOURCE: pboc.policy(config)}, archive=_pboc_archive(config))
    try:
        sections = pboc.year_sections(fetcher.fetch(pboc.index_request()))
    except FetchError as exc:
        logger.warning("PBOC statistics index unavailable: %s", exc)
        if failures_by_year is not None:
            failures_by_year[0] = f"statistics index unavailable: {exc}"
        if strict:
            raise PBOCSeriesError("PBOC statistics index unavailable") from exc
        return []

    on = today or date.today()
    first = series.start_year if start_year is None else start_year
    years = sorted((y for y in sections if y >= first), reverse=True)
    requests = [pboc.table_request(series.indicator_id, y, sections[y], today=on) for y in years]
    got = gather(fetcher, _PBOCWalk(series, requests), pl.DataFrame())
    failures = {pboc.year_of(f.request): str(f) for f in got.failed}
    for year, reason in sorted(failures.items()):
        logger.warning("PBOC %s %s skipped: %s", year, series.table, reason)
    logger.info(
        "PBOC %s: %d request(s), %d answered from the archive",
        series.table,
        fetcher.requests.get(pboc.SOURCE, 0),
        fetcher.reused.get(pboc.SOURCE, 0),
    )

    rows: list[dict] = []
    if not got.rows.is_empty():
        seen: set[date] = set()
        for year in years:
            year_rows = got.rows.filter(pl.col("year") == year)
            if year_rows.is_empty():
                continue
            if completed_years is not None:
                completed_years.add(year)
            for obs, value in year_rows.select("obs_date", "value").iter_rows():
                if obs not in seen:
                    seen.add(obs)
                    rows.append({"obs_date": obs, "value": value})

    if failures_by_year is not None:
        failures_by_year.update(failures)
    if strict and failures:
        details = "; ".join(f"{year}: {reason}" for year, reason in sorted(failures.items()))
        raise PBOCSeriesError(f"PBOC {series.table} series is incomplete: {details}")
    if not rows:
        logger.warning("PBOC %s returned no usable rows", series.table)
        if failures_by_year is not None and not failures:
            failures_by_year[0] = f"PBOC {series.table} returned no usable rows"
        if strict:
            raise PBOCSeriesError(f"PBOC {series.table} returned no usable rows")
    return rows


def _social_financing_rows(trade_date: date, **kwargs) -> list[dict]:
    """社融增量 rows for the run day; see :func:`_pboc_rows`."""
    return _pboc_rows(PBOC_SERIES["social_financing"], trade_date, **kwargs)


def _household_deposits_rows(trade_date: date, **kwargs) -> list[dict]:
    """住户存款 rows for the run day; see :func:`_pboc_rows`."""
    return _pboc_rows(PBOC_SERIES["household_deposits"], trade_date, **kwargs)


def _pboc_rows(
    series: PBOCSeries,
    trade_date: date,
    *,
    config=None,
    failures: list[tuple[str, str]] | None = None,
    completed_units: set[str] | None = None,
) -> list[dict]:
    """One PBOC series' rows for the run day; see :func:`fetch_pboc_series`."""
    # Defaults on, like eastmoney: this is the primary feed for the indicator.
    if config is not None and not config.sources.get("pboc", True):
        return []
    unit = f"pboc:{series.indicator_id}"
    year_failures: dict[int, str] = {}
    completed_years: set[int] = set()
    rows = fetch_pboc_series(
        series,
        config=config,
        strict=failures is None,
        failures_by_year=year_failures,
        completed_years=completed_years,
    )
    if failures is not None:
        failures.extend(
            (f"{unit}:{year or 'index'}", reason) for year, reason in sorted(year_failures.items())
        )
    if completed_units is not None:
        completed_units.update(f"{unit}:{year}" for year in completed_years)
        if not year_failures:
            completed_units.add(unit)
    return [
        _row(series.indicator_id, item["obs_date"], item["value"], "monthly", "pboc")
        for item in rows
        if item["obs_date"] <= trade_date
    ]
