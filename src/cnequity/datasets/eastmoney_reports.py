"""EastMoney datacenter reports, declared: one entry per dataset, one reader for all.

An entry says which report a dataset comes from, what each stored column is
read from, the row's key, and which vendor date its rows must carry. Paging,
re-anchoring past the 100-page cap, pacing, retries, the breaker and the run
capture are ``eastmoney_windows.read_window``'s, the same for every entry.

A report is read three ways, by what its entry declares:

- a window of dates (``by``: the change date a backfill partitions on, or the
  notice date a daily run asks about);
- one day or quarter-end, when the report is keyed by it;
- a snapshot of what the source shows now, stamped with the asked day.

What a declaration cannot say (a derived chain, a rule on the whole answer)
is a function on the entry, not more syntax.
"""

from __future__ import annotations

import functools
import hashlib
import logging
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, timedelta

import polars as pl

from cnequity.datasets.eastmoney_windows import (
    CHANGE_DATE,
    NOTICE_DATE,
    ShareholderCapture,
    ShareholderProgress,
    _range_filter,
    _rows_in_date_window,
    read_window,
    replay_window,
)
from cnequity.domain.industry_levels import em_member_levels
from cnequity.domain.numeric import leading_date
from cnequity.domain.quarters import quarter_ends
from cnequity.domain.symbols import infer_exchange_from_code
from cnequity.domain.valuation import MV_VENDOR_REPORTED
from cnequity.domain.value_rules import apply_value_rules
from cnequity.run_scope import backfill_of
from cnequity.sources.eastmoney_client import EastMoneyClient
from cnequity.sources.eastmoney_common import (
    _to_float,
    _to_int,
    report_period_from_date,
    symbol_from_secucode,
)

logger = logging.getLogger(__name__)

SOURCE = "eastmoney"
VALUATION_SOURCE = "eastmoney_datacenter"

Row = dict[str, object]


@dataclass(frozen=True)
class Column:
    """One stored column: its type and how it is read from a vendor row."""

    dtype: type[pl.DataType]
    read: Callable[[Row, date], object]


def num(name: str) -> Column:
    return Column(pl.Float64, lambda row, _: _to_float(row.get(name)))


def day(name: str) -> Column:
    return Column(pl.Date, lambda row, _: leading_date(row.get(name)))


def text(name: str, missing: str | None = None) -> Column:
    return Column(pl.Utf8, lambda row, _: str(row.get(name) or "").strip() or missing)


def constant(value: str) -> Column:
    return Column(pl.Utf8, lambda row, _: value)


def of(dtype: type[pl.DataType], read: Callable[[Row], object]) -> Column:
    return Column(dtype, lambda row, _: read(row))


#: The reports also list funds, B shares and NEEQ names; those have no symbol here.
SYMBOL = of(pl.Utf8, lambda row: symbol_from_secucode(row.get("SECUCODE")))
#: The asked day: a snapshot has no date of its own.
ASKED = Column(pl.Date, lambda _, asked: asked)


@dataclass(frozen=True)
class Report:
    """One dataset read from one report."""

    report: str
    fields: str  # the vendor columns asked for
    columns: Mapping[str, Column]
    #: The stored key. A row without all of it is dropped, and so is one missing ``need``.
    key: tuple[str, ...]
    need: tuple[str, ...] = ()
    #: How a read is dated -> the vendor date it filters on and every row must carry.
    dates: Mapping[str, str] = field(default_factory=dict)
    #: The vendor date a snapshot's rows must carry, though the query cannot filter on it.
    stamped: str = ""
    where: str = ""
    #: Orders rows that share a ``SECUCODE``, and pages larger than 500 where honoured.
    tiebreak: str | None = None
    page_size: int | None = None
    #: Columns the report fills from its quote service, null unless asked for.
    quotes: str = ""
    finish: Callable[[pl.DataFrame], pl.DataFrame] | None = None
    #: Raises when the asked day cannot be read yet.
    ready: Callable[[date], None] | None = None
    #: Quarter-keyed reports: the first year with rows, and the quarters a daily run rereads.
    first_year: int = 0
    recent: Callable[[date], list[date]] | None = None


# --- vendor quirks ------------------------------------------------------------------


def _net(inflow: str, outflow: str) -> Column:
    def read(row: Row) -> float | None:
        paid, taken = _to_float(row.get(inflow)), _to_float(row.get(outflow))
        return None if paid is None or taken is None else paid - taken

    return of(pl.Float64, read)


def _fund_flow_is_final(asked: date) -> None:
    """The report is refreshed during trading hours under today's date."""
    from cnequity.domain.market_time import last_closed_session, shanghai_today

    if asked >= shanghai_today() and last_closed_session() != asked:
        raise RuntimeError(
            f"fund_flow: {REPORTS['fund_flow'].report} for {asked.isoformat()} "
            "is not final before the 15:30 close"
        )


def northbound_channel(row: Row) -> str | None:
    """The exchange leg; 005 is the two added up, which is neither."""
    name = str(row.get("MUTUAL_TYPE") or "")
    if name in {"001", "1"} or "沪" in name or "SH" in name.upper():
        return "SH"
    if name in {"003", "3"} or "深" in name or "SZ" in name.upper():
        return "SZ"
    return None


_HOLDER_TYPES = {
    "汇总": "summary",
    "基金": "fund",
    "QFII": "qfii",
    "社保": "social_security",
    "保险": "insurance",
    "券商": "broker",
    "信托": "trust",
    "银行": "bank",
    "一般法人": "corporate",
}


def _holder_type(row: Row) -> str:
    name = str(row.get("ORG_TYPE_NAME") or "").strip()
    known = next((value for label, value in _HOLDER_TYPES.items() if label in name), None)
    return known or name.lower().replace(" ", "_") or "other"


# Preference order for ties.
_RATINGS = {
    "RATING_BUY_NUM": "buy",
    "RATING_ADD_NUM": "overweight",
    "RATING_NEUTRAL_NUM": "neutral",
    "RATING_REDUCE_NUM": "underweight",
    "RATING_SALE_NUM": "sell",
}


def _dominant_rating(row: Row) -> str:
    counts = {label: _to_float(row.get(name)) or 0.0 for name, label in _RATINGS.items()}
    label = max(counts, key=lambda rating: counts[rating])
    return label if counts[label] > 0 else ""


def _target_price(row: Row) -> float | None:
    bounds = [_to_float(row.get(name)) for name in ("DEC_AIMPRICEMAX", "DEC_AIMPRICEMIN")]
    known = [bound for bound in bounds if bound is not None]
    return sum(known) / len(known) if known else None


def _first_date(*names: str) -> Column:
    """The first of *names* that carries a date."""
    return of(
        pl.Date, lambda row: next(filter(None, (leading_date(row.get(n)) for n in names)), None)
    )


def _sector_code(row: Row) -> str | None:
    """Board types 2 industry, 3 concept, 4 index or style; 1 is the region.

    Industry is kept because rotation joins board bars to their members by
    name: without it every industry board would carry a signal and no names.
    """
    if str(row.get("BOARD_TYPE_NEW") or "") not in {"2", "3", "4"}:
        return None
    return str(row.get("BOARD_CODE") or "").strip() or None


def _industry_chain(rows: pl.DataFrame) -> pl.DataFrame:
    """One row per stock: the leaf industry and its chain, whatever the page order.

    A stock is listed under its level 1, 2 and 3 boards. Keeping one board per
    stock used to keep whichever level came last, so a stock's industry changed
    level from one day to the next.
    """
    leaf = {
        f"industry_{part}": pl.coalesce(f"l3_{part}", f"l2_{part}", f"l1_{part}")
        for part in ("code", "name")
    }
    return em_member_levels(rows.select("symbol", "board_code", "board_name")).select(
        "symbol",
        pl.lit("eastmoney").alias("classification_system"),
        **leaf,
        **{f"l{n}_{part}": f"l{n}_{part}" for n in (1, 2, 3) for part in ("code", "name")},
        as_of_date=pl.lit(rows["as_of_date"][0], pl.Date),
    )


# i18n-ignore-start: source values
_FORECAST_TYPES = {
    "预增": "increase",
    "略增": "slight_increase",
    "续盈": "continued_profit",
    "扭亏": "turnaround",
    "预减": "decrease",
    "略减": "slight_decrease",
    "首亏": "first_loss",
    "续亏": "continued_loss",
    "减亏": "loss_narrowed",
    "增亏": "loss_widened",
    "不确定": "uncertain",
}
_YEARS = "一二三四五六七八九十"
_COUPON = re.compile(
    r"第?([一二三四五六七八九十])年[^0-9一二三四五六七八九十]{0,12}?(\d+(?:\.\d+)?)\s*%"
)
# i18n-ignore-end


def _forecast_type(row: Row) -> str | None:
    name = str(row.get("PREDICT_TYPE") or "").strip()
    return _FORECAST_TYPES.get(name, "other") if name else None


def _times(name: str, factor: float) -> Column:
    def read(row: Row) -> float | None:
        value = _to_float(row.get(name))
        return None if value is None else round(value * factor, 2)

    return of(pl.Float64, read)


#: What a buyback plan's latest notice says; the other codes are still proposals.
_REPURCHASE_STAGES = {"004": "in_progress", "005": "stopped", "006": "completed"}


def _repurchase_events(plans: pl.DataFrame) -> pl.DataFrame:
    """Up to three announcements per plan: proposed, approved by the meeting, latest notice.

    The report keeps one row per plan, so a progress notice is seen only while
    it is the latest. The id is the plan, stage and day: a corrected amount
    replaces the row instead of adding one.
    """
    nothing = pl.lit(None, pl.Float64)

    def events(stage: pl.Expr, day: str, shares, amount, high, low) -> pl.DataFrame:
        return plans.select(
            "plan",
            "symbol",
            pl.col(day).alias("ann_date"),
            pl.lit(None, pl.Date).alias("progress_date"),
            stage.alias("stage"),
            pl.lit(None, pl.Date).alias("expiry_date"),
            shares.alias("shares"),
            amount.alias("amount"),
            high.alias("price_high"),
            low.alias("price_low"),
        ).filter(pl.col("ann_date").is_not_null() & pl.col("stage").is_not_null())

    cap, floor = pl.col("price_cap"), pl.col("price_floor")
    rows = pl.concat(
        [
            events(pl.lit("plan"), "proposed", nothing, pl.col("amount_cap"), cap, floor),
            events(pl.lit("approved"), "approved", nothing, nothing, cap, floor),
            events(
                pl.col("progress").replace_strict(_REPURCHASE_STAGES, default=None),
                "noticed",
                pl.col("bought_shares"),
                pl.col("bought_amount"),
                pl.col("bought_high"),
                pl.col("bought_low"),
            ),
        ]
    )
    names = [
        hashlib.sha1("\x1f".join(("eastmoney", plan, stage, day.isoformat())).encode()).hexdigest()
        for plan, stage, day in rows.select("plan", "stage", "ann_date").iter_rows()
    ]
    ids = pl.Series("event_id", [name[:20] for name in names], dtype=pl.Utf8)
    return apply_value_rules(rows.select(ids, pl.exclude("plan")), "share_repurchases")


def _anniversary(day: date, years: int) -> date:
    try:
        return day.replace(year=day.year + years)
    except ValueError:  # 29 February
        return date(day.year + years, 2, 28)


def _coupons(row: Row) -> list[float]:
    """The coupon of each interest year, or nothing when the clause is not a plain list."""
    found = _COUPON.findall(str(row.get("INTEREST_RATE_EXPLAIN") or ""))
    in_order = [_YEARS.index(year) for year, _ in found] == list(range(len(found)))
    return [float(rate) for _, rate in found] if in_order else []


def _coupon_schedule(row: Row) -> str | None:
    """In the form the stored history uses: ``20260104-20270103,票面利率:0.30%;…``."""
    begins, rates = leading_date(row.get("VALUE_DATE")), _coupons(row)
    if begins is None or not rates:
        return None
    return ";".join(
        f"{_anniversary(begins, n):%Y%m%d}-"
        f"{_anniversary(begins, n + 1) - timedelta(days=1):%Y%m%d},"
        f"票面利率:{rate:.2f}%"  # i18n-ignore
        for n, rate in enumerate(rates)
    )


def _maturity(row: Row) -> date | None:
    """Issue date plus the term: a redeemed bond's own date is moved to its last day."""
    begins, rates = leading_date(row.get("VALUE_DATE")), _coupons(row)
    return _anniversary(begins, len(rates)) if begins is not None and rates else None


def _conversion_end(row: Row) -> date | None:
    """Also moved once a bond is redeemed, so only a bond still listed states it."""
    return None if row.get("DELIST_DATE") else leading_date(row.get("TRANSFER_END_DATE"))


def _bond_symbol(row: Row) -> str | None:
    """Leaves out NEEQ codes and the bond half of 2006-2009 warrant bonds, which do not convert."""
    code = str(row.get("SECUCODE") or "").strip()
    known = re.fullmatch(r"1\d{5}\.(SH|SZ|BJ)", code) and not code.startswith(("115", "126"))
    return code if known else None


def _bond_stock(row: Row) -> str | None:
    code = str(row.get("CONVERT_STOCK_CODE") or "").strip()
    return f"{code}.{infer_exchange_from_code(code)}" if re.fullmatch(r"\d{6}", code) else None


def _bond_exchange(row: Row) -> str | None:
    return (_bond_symbol(row) or "")[-2:] or None


# --- quarters -----------------------------------------------------------------------


def _latest_two(trade_date: date) -> list[date]:
    """The just-ended quarter may still be filling in: keep the last complete one fresh too."""
    return quarter_ends(date(trade_date.year - 1, 1, 1), trade_date)[-2:][::-1]


def _open_timetables(trade_date: date) -> list[date]:
    """Periods whose disclosure timetable is still moving.

    An annual report may come four months after its period end, and the next
    period's timetable appears around the period end itself.
    """
    return quarter_ends(trade_date - timedelta(days=150), trade_date + timedelta(days=100))


# --- the reports --------------------------------------------------------------------

_CHANGES = {CHANGE_DATE: "END_DATE", NOTICE_DATE: "NOTICE_DATE"}
_WAN = 10_000.0
_BOARD_FIELDS = "SECUCODE,SECURITY_CODE,BOARD_CODE,BOARD_NAME,BOARD_TYPE_NEW"

REPORTS: dict[str, Report] = {
    # Disclosed at 旬末 and 月末 too (2025-07-10 has 894 rows, the quarter-end
    # 5,635), so it is swept by window; quarter-ends alone are its least timely
    # third. A row without a disclosure date is dropped, not dated with a guess.
    "shareholder_counts": Report(
        "RPT_F10_EH_HOLDERNUM",
        "SECUCODE,END_DATE,HOLDER_TOTAL_NUM,TOTAL_NUM_RATIO,AVG_FREE_SHARES,AVG_HOLD_AMT,"
        "NOTICE_DATE",
        {
            "symbol": SYMBOL,
            "count_date": day("END_DATE"),
            "holder_count": num("HOLDER_TOTAL_NUM"),
            "holder_count_change_pct": num("TOTAL_NUM_RATIO"),
            "avg_float_shares": num("AVG_FREE_SHARES"),
            "avg_holding_value": num("AVG_HOLD_AMT"),
            "announce_date": day("NOTICE_DATE"),
        },
        key=("symbol", "count_date", "announce_date"),
        dates=_CHANGES,
    ),
    # END_DATE is the date the share count changed, not a report period: 600519
    # has 16 rows in its whole history. Quarter-ends alone would miss the rest.
    "share_structure": Report(
        "RPT_F10_EH_EQUITY",
        "SECUCODE,END_DATE,TOTAL_SHARES,LIMITED_SHARES,UNLIMITED_SHARES,"
        "LISTED_A_SHARES,FREELIQCI_SHARES,CHANGE_REASON,NOTICE_DATE",
        {
            "symbol": SYMBOL,
            "change_date": day("END_DATE"),
            "total_shares": num("TOTAL_SHARES"),
            "float_shares": num("UNLIMITED_SHARES"),
            "restricted_shares": num("LIMITED_SHARES"),
            "float_a_shares": num("LISTED_A_SHARES"),
            "free_float_shares": num("FREELIQCI_SHARES"),
            "change_reason": text("CHANGE_REASON"),
            "announce_date": day("NOTICE_DATE"),
        },
        key=("symbol", "change_date", "announce_date"),
        need=("symbol", "change_date"),
        dates=_CHANGES,
    ),
    "margin_trading": Report(
        "RPTA_WEB_RZRQ_GGMX",
        "DATE,SCODE,SECUCODE,RZYE,RZMRE,RQYE,RQMCL",
        {
            "symbol": SYMBOL,
            "trade_date": day("DATE"),
            "margin_balance": num("RZYE"),
            "margin_buy": num("RZMRE"),
            "short_balance": num("RQYE"),
            "short_sell_volume": num("RQMCL"),
        },
        key=("symbol", "trade_date"),
        dates={"": "DATE"},
    ),
    # One summary row per code and session.
    "block_trades": Report(
        "RPT_BLOCKTRADE_STA",
        "SECUCODE,SECURITY_CODE,TRADE_DATE,VOLUME,DEAL_AMT,AVERAGE_PRICE,PREMIUM_RATIO",
        {
            "symbol": SYMBOL,
            "trade_date": day("TRADE_DATE"),
            "price": num("AVERAGE_PRICE"),
            "volume": num("VOLUME"),
            "amount": num("DEAL_AMT"),
            "premium_ratio": num("PREMIUM_RATIO"),
        },
        key=("symbol", "trade_date", "price", "volume"),
        need=("symbol", "trade_date"),
        dates={"": "TRADE_DATE"},
    ),
    # A security is listed once per reason.
    "dragon_tiger": Report(
        "RPT_DAILYBILLBOARD_DETAILS",
        "SECUCODE,SECURITY_CODE,TRADE_DATE,EXPLANATION,"
        "BILLBOARD_BUY_AMT,BILLBOARD_SELL_AMT,BILLBOARD_NET_AMT",
        {
            "symbol": SYMBOL,
            "trade_date": day("TRADE_DATE"),
            "reason": text("EXPLANATION", ""),
            "buy_amount": num("BILLBOARD_BUY_AMT"),
            "sell_amount": num("BILLBOARD_SELL_AMT"),
            "net_amount": num("BILLBOARD_NET_AMT"),
        },
        key=("symbol", "trade_date", "reason"),
        dates={"": "TRADE_DATE"},
        tiebreak="EXPLANATION",
    ),
    # 千股千评: PRIME_INFLOW is the super-large and large nets together (push2's
    # f62). It has no medium or small split and holds only the latest session: a
    # filter on a past TRADE_DATE answers 返回数据为空.
    "fund_flow": Report(
        "RPT_DMSK_TS_STOCKNEW",
        "SECUCODE,TRADE_DATE,PRIME_INFLOW,SUPERDEAL_INFLOW,SUPERDEAL_OUTFLOW,"
        "BIGDEAL_INFLOW,BIGDEAL_OUTFLOW",
        {
            "symbol": SYMBOL,
            "trade_date": day("TRADE_DATE"),
            "main_net_inflow": num("PRIME_INFLOW"),
            "super_large_net_inflow": _net("SUPERDEAL_INFLOW", "SUPERDEAL_OUTFLOW"),
            "large_net_inflow": _net("BIGDEAL_INFLOW", "BIGDEAL_OUTFLOW"),
            "medium_net_inflow": of(pl.Float64, lambda _: None),
            "small_net_inflow": of(pl.Float64, lambda _: None),
        },
        key=("symbol", "trade_date"),
        stamped="TRADE_DATE",
        ready=_fund_flow_is_final,
    ),
    # Keyed by date, Beijing included. PB, PS and both market values equal
    # push2's; PE_TTM is baostock's peTTM, not push2's dynamic P/E, so rows carry
    # their own source label (measured 2026-09-26).
    "valuation_metrics": Report(
        "RPT_VALUEANALYSIS_DET",
        "SECUCODE,TRADE_DATE,PE_TTM,PB_MRQ,PS_TTM,TOTAL_MARKET_CAP,NOTLIMITED_MARKETCAP_A",
        {
            "symbol": SYMBOL,
            "trade_date": day("TRADE_DATE"),
            "pe_ttm": num("PE_TTM"),
            "pb": num("PB_MRQ"),
            "ps_ttm": num("PS_TTM"),
            "total_mv": num("TOTAL_MARKET_CAP"),
            "float_mv": num("NOTLIMITED_MARKETCAP_A"),
            "total_mv_basis": constant(MV_VENDOR_REPORTED),
            "float_mv_basis": constant(MV_VENDOR_REPORTED),
            "source": constant(VALUATION_SOURCE),
        },
        key=("symbol", "trade_date"),
        dates={CHANGE_DATE: "TRADE_DATE"},
        tiebreak="TRADE_DATE",
        page_size=5000,
        finish=lambda rows: apply_value_rules(rows, "valuation_metrics"),
    ),
    # Quarter-ends only since the CSRC's 2024-08 change, and the report serves
    # just the latest one or two (measured 2026-11-28). See docs/zh/datasets/catalog.md.
    "northbound_holdings": Report(
        "RPT_MUTUAL_HOLDSTOCKNORTH_STA",
        "SECUCODE,TRADE_DATE,MUTUAL_TYPE,HOLD_SHARES,HOLD_MARKET_CAP,HOLD_SHARES_RATIO",
        {
            "symbol": SYMBOL,
            "trade_date": day("TRADE_DATE"),
            "channel": of(pl.Utf8, northbound_channel),
            "holding_shares": num("HOLD_SHARES"),
            "holding_mv": num("HOLD_MARKET_CAP"),
            "holding_ratio": num("HOLD_SHARES_RATIO"),
        },
        key=("symbol", "trade_date", "channel"),
        dates={"": "TRADE_DATE"},
        first_year=2016,
        recent=_latest_two,
    ),
    # No notice date, so it is read by report date. Real rows at 2001-12-31.
    "institutional_holdings": Report(
        "RPT_MAIN_ORGHOLD",
        "SECURITY_CODE,SECUCODE,REPORT_DATE,ORG_TYPE_NAME,HOULD_NUM,HOLD_VALUE,TOTALSHARES_RATIO",
        {
            "symbol": SYMBOL,
            "holder_type": of(pl.Utf8, _holder_type),
            "report_period": of(pl.Utf8, lambda row: report_period_from_date(row["REPORT_DATE"])),  # type: ignore[arg-type]
            "holding_shares": num("HOULD_NUM"),
            "holding_ratio": num("TOTALSHARES_RATIO"),
            "holding_mv": num("HOLD_VALUE"),
        },
        key=("symbol", "holder_type", "report_period"),
        dates={"": "REPORT_DATE"},
        tiebreak="ORG_TYPE_NAME",
        first_year=2001,
        recent=_latest_two,
    ),
    # Current state, not point in time: a revision overwrites the scheduled date
    # and only FIRST_APPOINT_DATE keeps the original. Empty at 2005-12-31.
    "earnings_disclosure_schedule": Report(
        "RPT_PUBLIC_BS_APPOIN",
        "SECUCODE,SECURITY_CODE,REPORT_DATE,APPOINT_PUBLISH_DATE,FIRST_APPOINT_DATE,"
        "ACTUAL_PUBLISH_DATE",
        {
            "symbol": SYMBOL,
            "report_period": of(pl.Utf8, lambda row: report_period_from_date(row["REPORT_DATE"])),  # type: ignore[arg-type]
            "scheduled_date": _first_date("APPOINT_PUBLISH_DATE", "FIRST_APPOINT_DATE"),
            "first_scheduled_date": _first_date("FIRST_APPOINT_DATE", "APPOINT_PUBLISH_DATE"),
            "actual_date": day("ACTUAL_PUBLISH_DATE"),
        },
        key=("symbol", "report_period"),
        need=("symbol", "report_period", "scheduled_date"),
        dates={"": "REPORT_DATE"},
        first_year=2006,
        recent=_open_timetables,
    ),
    # One row per notice and forecast metric; 004 is the parent's net profit, in
    # CNY. Types, amounts and texts equal Tushare's on 1,885 shared notices
    # (2026-12-26); percentages come with two decimals instead of four.
    "earnings_forecasts": Report(
        "RPT_PUBLIC_OP_NEWPREDICT",
        "SECUCODE,NOTICE_DATE,REPORT_DATE,PREDICT_FINANCE_CODE,PREDICT_TYPE,ADD_AMP_LOWER,"
        "ADD_AMP_UPPER,PREDICT_AMT_LOWER,PREDICT_AMT_UPPER,PREYEAR_SAME_PERIOD,"
        "PREDICT_CONTENT,CHANGE_REASON_EXPLAIN",
        {
            "symbol": SYMBOL,
            "ann_date": day("NOTICE_DATE"),
            "period_end": day("REPORT_DATE"),
            "forecast_type": of(pl.Utf8, _forecast_type),
            "change_min_pct": num("ADD_AMP_LOWER"),
            "change_max_pct": num("ADD_AMP_UPPER"),
            "net_profit_min": num("PREDICT_AMT_LOWER"),
            "net_profit_max": num("PREDICT_AMT_UPPER"),
            "prior_net_profit": num("PREYEAR_SAME_PERIOD"),
            "first_ann_date": of(pl.Date, lambda _: None),
            "summary": text("PREDICT_CONTENT"),
            "change_reason": text("CHANGE_REASON_EXPLAIN"),
        },
        key=("symbol", "ann_date", "period_end"),
        dates={CHANGE_DATE: "NOTICE_DATE"},
        where='(PREDICT_FINANCE_CODE="004")',
        tiebreak="NOTICE_DATE,REPORT_DATE",
    ),
    # ChinaClear's weekly totals, dated to the week's last session, in 10k shares.
    # 2,214 of 2,214 rows equal Tushare's for 2026-10-30. No total share count.
    "pledge_stats": Report(
        "RPT_CSDC_LIST",
        "SECUCODE,TRADE_DATE,PLEDGE_DEAL_NUM,REPURCHASE_UNLIMITED_BALANCE,"
        "REPURCHASE_LIMITED_BALANCE,PLEDGE_RATIO",
        {
            "symbol": SYMBOL,
            "end_date": day("TRADE_DATE"),
            "pledge_count": of(
                pl.Int64, lambda row: _to_int(row.get("PLEDGE_DEAL_NUM"), minimum=0)
            ),
            "unrestricted_pledged_shares": _times("REPURCHASE_UNLIMITED_BALANCE", _WAN),
            "restricted_pledged_shares": _times("REPURCHASE_LIMITED_BALANCE", _WAN),
            "total_shares": of(pl.Float64, lambda _: None),
            "pledge_ratio": num("PLEDGE_RATIO"),
        },
        key=("symbol", "end_date"),
        dates={CHANGE_DATE: "TRADE_DATE"},
        tiebreak="TRADE_DATE",
    ),
    # One row per plan with its latest state (6,100 plans on 2026-12-26).
    "share_repurchases": Report(
        "RPTA_WEB_GETHGLIST_NEW",
        "SECUCODE,REPURCODE,REPURPROGRESS,DIM_DATE,SHMRSLTNOTICEDATE,NOTICEDATE,"
        "REPURAMOUNTLIMIT,REPURPRICECAP,REPURPRICELOWER,REPURNUM,REPURAMOUNT,"
        "REPURPRICECAP1,REPURPRICELOWER1",
        {
            "symbol": SYMBOL,
            "plan": text("REPURCODE"),
            "progress": text("REPURPROGRESS"),
            "proposed": day("DIM_DATE"),
            "approved": day("SHMRSLTNOTICEDATE"),
            "noticed": day("NOTICEDATE"),
            "amount_cap": num("REPURAMOUNTLIMIT"),
            "price_cap": num("REPURPRICECAP"),
            "price_floor": num("REPURPRICELOWER"),
            "bought_shares": num("REPURNUM"),
            "bought_amount": num("REPURAMOUNT"),
            "bought_high": num("REPURPRICECAP1"),
            "bought_low": num("REPURPRICELOWER1"),
        },
        key=("symbol", "plan"),
        tiebreak="REPURCODE",
        finish=_repurchase_events,
    ),
    # Current terms of every bond. The conversion price is a quote column, given
    # only for bonds still trading; no outstanding amount, no exchangeable bonds.
    "convertible_bonds": Report(
        "RPT_BOND_CB_LIST",
        "SECUCODE,SECURITY_CODE,SECURITY_NAME_ABBR,CONVERT_STOCK_CODE,PAR_VALUE,ISSUE_PRICE,"
        "ACTUAL_ISSUE_SCALE,COUPON_IR,INTEREST_RATE_EXPLAIN,VALUE_DATE,LISTING_DATE,"
        "DELIST_DATE,TRANSFER_START_DATE,TRANSFER_END_DATE,INITIAL_TRANSFER_PRICE,"
        "TRANSFER_PRICE,PUBLIC_START_DATE,SECURITY_START_DATE",
        {
            "symbol": of(pl.Utf8, _bond_symbol),
            "name": text("SECURITY_NAME_ABBR"),
            "full_name": of(pl.Utf8, lambda _: None),
            "bond_type": constant("convertible"),
            "stock_symbol": of(pl.Utf8, _bond_stock),
            "exchange": of(pl.Utf8, _bond_exchange),
            "par_value": num("PAR_VALUE"),
            "issue_price": num("ISSUE_PRICE"),
            "issue_size": _times("ACTUAL_ISSUE_SCALE", 1e8),
            "remaining_size": of(pl.Float64, lambda _: None),
            "term_years": of(pl.Float64, lambda row: float(len(_coupons(row))) or None),
            "coupon_rate": num("COUPON_IR"),
            "coupon_schedule": of(pl.Utf8, _coupon_schedule),
            "value_date": day("VALUE_DATE"),
            "maturity_date": of(pl.Date, _maturity),
            "list_date": day("LISTING_DATE"),
            "delist_date": day("DELIST_DATE"),
            "conversion_start_date": day("TRANSFER_START_DATE"),
            "conversion_end_date": of(pl.Date, _conversion_end),
            "conversion_stop_date": of(pl.Date, lambda _: None),
            "first_conversion_price": num("INITIAL_TRANSFER_PRICE"),
            "conversion_price": num("TRANSFER_PRICE"),
            "issue_announce_date": of(pl.Date, lambda _: None),
            "issue_method": of(pl.Utf8, lambda _: None),
            "subscription_date": day("PUBLIC_START_DATE"),
            "holder_allotment_record_date": day("SECURITY_START_DATE"),
        },
        key=("symbol",),
        quotes="f235~10~SECURITY_CODE~TRANSFER_PRICE",
    ),
    # A live snapshot: the dated consensus report was retired. It has no forward
    # P/E, which stays unknown rather than zero.
    "analyst_consensus": Report(
        "RPT_WEB_RESPREDICT",
        "SECUCODE,SECURITY_CODE,RATING_ORG_NUM,RATING_BUY_NUM,RATING_ADD_NUM,"
        "RATING_NEUTRAL_NUM,RATING_REDUCE_NUM,RATING_SALE_NUM,YEAR1,EPS1,"
        "DEC_AIMPRICEMAX,DEC_AIMPRICEMIN",
        {
            "symbol": SYMBOL,
            "forecast_date": ASKED,
            "forecast_year": of(
                pl.Int64, lambda row: _to_int(row.get("YEAR1"), minimum=1900, maximum=3000)
            ),
            "eps_forecast": num("EPS1"),
            "pe_forecast": of(pl.Float64, lambda _: None),
            "target_price": of(pl.Float64, _target_price),
            "rating": of(pl.Utf8, _dominant_rating),
            "analyst_count": of(
                pl.Int64, lambda row: _to_int(row.get("RATING_ORG_NUM"), minimum=0)
            ),
        },
        key=("symbol", "forecast_date"),
    ),
    # A security sits on many boards. Sorted by code alone the order inside its
    # rows is the server's, and a read repeated 101 rows and missed as many
    # (2026-11-28). ~107k rows; this report honours 5000-row pages.
    "sector_members": Report(
        "RPT_BOARD_CONSTITUENT",
        _BOARD_FIELDS,
        {
            "symbol": SYMBOL,
            "sector_code": of(pl.Utf8, _sector_code),
            "sector_name": text("BOARD_NAME"),
            "as_of_date": ASKED,
        },
        key=("symbol", "sector_code", "as_of_date"),
        need=("symbol", "sector_code", "sector_name"),
        tiebreak="BOARD_CODE",
        page_size=5000,
    ),
    "industry_members": Report(
        "RPT_BOARD_CONSTITUENT",
        _BOARD_FIELDS,
        {
            "symbol": SYMBOL,
            "board_code": text("BOARD_CODE"),
            "board_name": text("BOARD_NAME"),
            "as_of_date": ASKED,
        },
        key=("symbol", "board_code"),
        need=("symbol", "board_code", "board_name"),
        where='(BOARD_TYPE_NEW="2")',
        tiebreak="BOARD_CODE",
        page_size=5000,
        finish=_industry_chain,
    ),
}


# --- reading ------------------------------------------------------------------------


def parse(name: str, raw: list[Row], asked: date) -> pl.DataFrame:
    """*name*'s rows from the report's raw rows; *asked* dates a snapshot."""
    spec = REPORTS[name]
    schema = {column: how.dtype for column, how in spec.columns.items()}
    read = [(column, how.read) for column, how in spec.columns.items()]
    rows = pl.DataFrame(
        [{column: value(item, asked) for column, value in read} for item in raw], schema=schema
    ).drop_nulls(list(spec.need or spec.key))
    if rows.height < len(raw):
        logger.info("%s: %d row(s) without a usable key", name, len(raw) - rows.height)
    rows = rows.unique(subset=list(spec.key), keep="last", maintain_order=True)
    return spec.finish(rows) if spec.finish is not None and not rows.is_empty() else rows


@dataclass(frozen=True)
class _Query:
    where: str
    key: str
    column: str  # the vendor date every row must carry


def _query(name: str, start: date, end: date, by: str, symbols: Iterable[str]) -> _Query:
    spec = REPORTS[name]
    if not spec.dates:
        kind = "daily" if spec.stamped else "snapshot"
        return _Query(spec.where, f"{name}:{kind}:{start.isoformat()}", spec.stamped)
    if "" in spec.dates:
        column = spec.dates[""]
        return _Query(f"({column}='{start.isoformat()}')", f"{name}:{start.isoformat()}", column)
    column = spec.dates[by]
    label = f"{column.lower()}:{start.isoformat()}..{end.isoformat()}"
    where = _range_filter(column, start, end) + spec.where
    if named := sorted(set(symbols)):  # a refresh after the audit names a stale row
        quoted = ",".join(f'"{symbol}"' for symbol in named)
        where += f"(SECUCODE in ({quoted}))"
        label += ":symbols=" + ",".join(named)
    return _Query(where, f"{name}:{label}", column)


def _rows(raw: list[Row], column: str, start: date, end: date) -> list[Row]:
    return _rows_in_date_window(raw, column, start, end) if column else raw


def open_capture(config, name: str, run_id: str | None, scope: str) -> ShareholderCapture | None:
    """The run's capture of *name*'s answers, or ``None`` when they are not archived.

    Opened once per run and scope: every read given it lands in the same
    capture, which the run's publish seals (``verify_raw_archive``).
    """
    if config is None or run_id is None or not config.should_archive_raw(name):
        return None
    from cnequity.storage.raw_archive import begin_capture

    nonce = begin_capture(config, name, run_id, source=SOURCE, request_scope=scope)
    return ShareholderCapture(name, run_id, SOURCE, scope, nonce)


def fetch(
    name: str,
    start: date,
    end: date | None = None,
    *,
    by: str = CHANGE_DATE,
    symbols: list[str] | None = None,
    client: EastMoneyClient | None = None,
    config=None,
    run_id: str | None = None,
    archive_context: ShareholderCapture | None = None,
    progress: ShareholderProgress | None = None,
) -> pl.DataFrame:
    """*name*'s rows for one day, or for the window ``[start, end]`` of a swept report.

    A read without a usable answer raises; with *progress*, the pages before the
    failure are returned and the failure is recorded there.
    """
    spec, end = REPORTS[name], end or start
    if spec.ready is not None:
        spec.ready(start)
    query = _query(name, start, end, by, symbols or ())
    if archive_context is None and not spec.dates:
        archive_context = open_capture(config, name, run_id, query.key.split(":", 1)[1])
    owned = client is None
    client = client or EastMoneyClient(config=config)
    try:
        raw = read_window(
            spec.report,
            spec.fields,
            query.where,
            key=query.key,
            client=client,
            config=config,
            archive_context=archive_context,
            progress=progress,
            tiebreak=spec.tiebreak,
            page_size=spec.page_size,
            quote_columns=spec.quotes,
        )
        return parse(name, _rows(raw, query.column, start, end), start)
    finally:
        if owned:
            client.close()


def replay(name: str, asked: date, answers) -> pl.DataFrame:
    """*asked*'s rows from saved answers (request key → bodies), offline."""
    spec, query = REPORTS[name], _query(name, asked, asked, CHANGE_DATE, ())
    raw = replay_window(
        answers,
        spec.report,
        spec.fields,
        query.where,
        key=query.key,
        tiebreak=spec.tiebreak,
        page_size=spec.page_size,
        quote_columns=spec.quotes,
    )
    return parse(name, _rows(raw, query.column, asked, asked), asked)


def quarters(name: str, trade_date: date, *, backfill: bool, config=None) -> list[date]:
    """The quarter-ends a run reads: every one of the backfill window, or the moving ones."""
    spec = REPORTS[name]
    if not backfill:
        assert spec.recent is not None
        return spec.recent(trade_date)
    window = backfill_of(config)
    start = max(date(spec.first_year, 1, 1), window.start or date.min)
    return quarter_ends(start, min(trade_date, window.end or trade_date))[::-1]


def fetch_quarters(
    name: str,
    trade_date: date,
    *,
    backfill: bool = False,
    owed: Iterable[date] = (),
    client: EastMoneyClient | None = None,
    config=None,
) -> pl.DataFrame:
    """A quarter-keyed report for :func:`quarters`, and for *owed*, which the lake is missing."""
    asked = quarters(name, trade_date, backfill=backfill, config=config)
    asked += sorted(set(owed) - set(asked), reverse=True)
    owned = client is None
    client = client or EastMoneyClient(config=config)
    try:
        frames = [fetch(name, at, client=client, config=config) for at in asked]
    finally:
        if owned:
            client.close()
    return pl.concat(frames) if frames else parse(name, [], trade_date)


def reader(name: str) -> Callable[..., pl.DataFrame]:
    """*name*'s fetch function: by quarter where the report is quarterly, else by date."""
    return functools.partial(fetch_quarters if REPORTS[name].recent else fetch, name)
