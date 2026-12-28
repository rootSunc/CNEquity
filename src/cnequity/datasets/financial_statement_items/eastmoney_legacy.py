"""EastMoney financial statement items (batch, PIT via announce_date).

EastMoney datacenter reports feed one long-format dataset:

* ``RPT_LICO_FN_CPD`` (业绩报表) — headline per-share and ratio items, and the
  only report carrying the **original** announcement date.
* ``RPT_DMSK_FN_BALANCE`` / ``_INCOME`` / ``_CASHFLOW`` (财务报表) — the
  statement levels a factor library actually needs: book equity, total assets,
  operating cost, operating cash flow, capex.
* ``RPT_F10_FINANCE_{G,B,I,S}CASHFLOW`` (F10 现金流量表) — the closing cash
  balance, which DMSK leaves empty.

**Why announce_date comes from LICO.** The DMSK reports' ``NOTICE_DATE`` is not
the original announcement — it is the date the figure was last *republished*,
typically as a prior-period comparative in a later filing. EastMoney dates the
FY2016 balance sheet 2018-03-15 and the FY2024 cash flow 2026-03-21, one to two
years after the fact. Taking those at face value would push every statement item
1-2 years into the future and leave a PIT query with almost no fundamentals in
its usable window. LICO's ``NOTICE_DATE`` is the real first-disclosure date
(FY2024 → 2025-03-15), so backfill resolves announce_date from LICO and falls
back to the report's own NOTICE_DATE only when LICO has no matching row — a
fallback that can only make data arrive *late*, never early.

**Backfill PIT boundary.** A backfill fetch returns whichever version of a figure
EastMoney serves at collection time, which for older periods may be restated.
The step marks those rows as ``eastmoney_backfill``. Best-effort reads expose
them from the original disclosure with ``pit_is_exact=False``; strict reads
exclude them. Daily runs preserve the actual NOTICE_DATE vintage and add the
same explicitly inexact reconstruction when an original-date item is absent.
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import date, timedelta

import polars as pl

from cnequity.config import Config
from cnequity.datasets.eastmoney_windows import ShareholderCapture, read_window
from cnequity.domain.financial_statements import (
    original_disclosures,
    reconstruct_comparatives,
    reconstruct_disclosures,
    unchanged_republications,
)
from cnequity.domain.numeric import leading_date
from cnequity.domain.quarters import quarter_ends
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.run_scope import backfill_of
from cnequity.sources.eastmoney_client import EastMoneyClient
from cnequity.sources.eastmoney_common import (
    _to_float,
    symbol_from_secucode,
)
from cnequity.sources.eastmoney_common import (
    report_period_from_date as _report_period,
)
from cnequity.storage.raw_archive import begin_capture
from cnequity.storage.read_context import ReadContext

logger = logging.getLogger(__name__)

DATASET = "financial_statement_items"

# Align with daily_bars research window; CLI --start/--end can clip further.
_BACKFILL_START_YEAR = 2001
_MIN_ANNOUNCE_DATE = date(_BACKFILL_START_YEAR, 1, 1)

# Mirrors PRIMARY_KEYS["financial_statement_items"]: announce_date is part of the
# key so a restatement adds a vintage instead of erasing the original.
_PK = ["symbol", "report_period", "statement_type", "item_code", "announce_date"]


@dataclass(frozen=True)
class _Report:
    """One EastMoney datacenter report contributing items to the dataset.

    ``report_date_field`` differs between the two families (``REPORTDATE`` on
    LICO, ``REPORT_DATE`` on DMSK) and is used for both the column list and the
    backfill filter, so a wrong name fails loudly at fetch instead of silently
    returning everything.
    """

    name: str
    report_date_field: str
    items: dict[tuple[str, str], str]
    # True for the report whose NOTICE_DATE is the original announcement.
    authoritative_announce_date: bool = False

    @property
    def statement_types(self) -> frozenset[str]:
        return frozenset(statement_type for statement_type, _item in self.items)

    @property
    def columns(self) -> str:
        fields = dict.fromkeys(self.items.values())
        return f"SECURITY_CODE,SECUCODE,{self.report_date_field},NOTICE_DATE," + ",".join(fields)


# Amount items are yuan; *_yoy, roe and gross_margin are percent; eps/bps/
# ocf_per_share are per-share yuan. Units follow EastMoney as served.
_REPORTS: tuple[_Report, ...] = (
    _Report(
        "RPT_LICO_FN_CPD",
        "REPORTDATE",
        {
            ("income", "revenue"): "TOTAL_OPERATE_INCOME",
            ("income", "net_profit"): "PARENT_NETPROFIT",
            ("indicator", "roe"): "WEIGHTAVG_ROE",
            ("indicator", "eps"): "BASIC_EPS",
            ("indicator", "eps_deducted"): "DEDUCT_BASIC_EPS",
            # Book value per share — the cheapest route to a B/P factor, and a
            # cross-check on balance/total_equity divided by share count.
            ("indicator", "bps"): "BPS",
            ("indicator", "gross_margin"): "XSMLL",
            ("indicator", "ocf_per_share"): "MGJYXJJE",
            ("indicator", "revenue_yoy"): "YSTZ",
            ("indicator", "net_profit_yoy"): "SJLTZ",
        },
        authoritative_announce_date=True,
    ),
    _Report(
        "RPT_DMSK_FN_BALANCE",
        "REPORT_DATE",
        {
            ("balance", "total_assets"): "TOTAL_ASSETS",
            # Total equity including minority interest (股东权益合计), not the
            # parent-only figure; divide with that in mind when forming B/P.
            ("balance", "total_equity"): "TOTAL_EQUITY",
            ("balance", "total_liabilities"): "TOTAL_LIABILITIES",
            ("balance", "inventory"): "INVENTORY",
            ("balance", "accounts_receivable"): "ACCOUNTS_RECE",
            ("balance", "monetary_funds"): "MONETARYFUNDS",
            ("balance", "fixed_assets"): "FIXED_ASSET",
        },
    ),
    _Report(
        "RPT_DMSK_FN_INCOME",
        "REPORT_DATE",
        {
            # LICO keeps the first-announced figure forever; a correction or a
            # retrospective restatement reaches the lake only through this
            # report, as a later NOTICE_DATE vintage (300152.SZ, 688121.SH
            # FY2024). On a shared key LICO's row wins, see the final unique.
            ("income", "revenue"): "TOTAL_OPERATE_INCOME",
            ("income", "net_profit"): "PARENT_NETPROFIT",
            ("income", "operating_cost"): "OPERATE_COST",
            ("income", "operating_profit"): "OPERATE_PROFIT",
            ("income", "total_profit"): "TOTAL_PROFIT",
            ("income", "net_profit_deducted"): "DEDUCT_PARENT_NETPROFIT",
            ("income", "income_tax"): "INCOME_TAX",
            ("income", "sale_expense"): "SALE_EXPENSE",
            ("income", "manage_expense"): "MANAGE_EXPENSE",
            ("income", "finance_expense"): "FINANCE_EXPENSE",
        },
    ),
    _Report(
        "RPT_DMSK_FN_CASHFLOW",
        "REPORT_DATE",
        {
            ("cashflow", "net_cash_operate"): "NETCASH_OPERATE",
            ("cashflow", "net_cash_invest"): "NETCASH_INVEST",
            ("cashflow", "net_cash_finance"): "NETCASH_FINANCE",
            # 购建固定资产/无形资产等支付的现金 — the standard capex proxy.
            ("cashflow", "capex"): "CONSTRUCT_LONG_ASSET",
        },
    ),
    # DMSK's END_CCE is null for nearly every row (600519.SH: all periods), so
    # the closing cash balance comes from the F10 cash-flow reports, one per
    # statement family: general (G), bank (B), insurer (I), broker (S). Their
    # NOTICE_DATE is the first disclosure, like LICO's (2,887 of 2,888 FY2018
    # rows agree with the CNINFO originals); the value is EastMoney's latest.
    *(
        _Report(
            f"RPT_F10_FINANCE_{family}CASHFLOW",
            "REPORT_DATE",
            {("cashflow", "end_cash"): "END_CCE"},
        )
        for family in "GBIS"
    ),
)

_ANNOUNCE_SOURCE = next(r for r in _REPORTS if r.authoritative_announce_date)
# The results report without the two statement items it repeats, for a daily
# run whose statements come from F10.
_INDICATORS_ONLY = replace(
    _ANNOUNCE_SOURCE,
    items={key: field for key, field in _ANNOUNCE_SOURCE.items.items() if key[0] == "indicator"},
)
_REPORTS_BY_NAME = {report.name: report for report in _REPORTS}
# Every statement type a complete period carries across all reports.
STATEMENT_TYPES = frozenset().union(*(report.statement_types for report in _REPORTS))


def valid_backfill_unit(frame: pl.DataFrame, period: str, report_name: str) -> bool:
    """Whether *frame* is one complete ``period|report_name`` backfill unit.

    The allowed statement types come from the report's own item map, so adding
    a report to ``_REPORTS`` cannot leave this check behind. An unknown report
    is a programming error and raises instead of reading as a bad payload.
    """
    report = _REPORTS_BY_NAME.get(report_name)
    if report is None:
        raise ValueError(f"financial_statement_items: unknown report {report_name!r}")
    quarter = _report_period(period)
    if (
        quarter is None
        or frame.is_empty()
        or not {"report_period", "statement_type", "symbol"}.issubset(frame.columns)
    ):
        return False
    return bool(
        set(frame.get_column("report_period").to_list()) == {quarter}
        and set(frame.get_column("statement_type").to_list()) <= report.statement_types
        and frame.get_column("symbol").null_count() == 0
    )


def _report_period_dates(
    trade_date: date,
    *,
    start: date | None = None,
    end: date | None = None,
) -> list[str]:
    """Quarter-end report dates from the backfill floor through *trade_date*.

    Optional *start* / *end* clip the walk (CLI ``cne backfill … --start/--end``)
    so ops can chunk multi-year sweeps. Bounds are inclusive on the period date.
    """
    lower = max(date(_BACKFILL_START_YEAR, 1, 1), start or date.min)
    upper = min(trade_date, end or trade_date)
    return [period.isoformat() for period in reversed(quarter_ends(lower, upper))]


def _parse_rows(
    raw: list[dict],
    report: _Report,
    *,
    default_notice: str,
    announce_dates: dict[tuple[str, str], date] | None = None,
) -> tuple[list[dict], int]:
    """Long-format rows for one report page-set, plus a fallback-date count."""
    rows: list[dict] = []
    fallbacks = 0
    for item in raw:
        # SECUCODE (e.g. 600519.SH) filters to A-share and drops NEEQ (.NQ),
        # which dominate same-day announcements and would otherwise be empty.
        sym = symbol_from_secucode(item.get("SECUCODE"))
        if not sym:
            continue
        report_period = _report_period(item.get(report.report_date_field))
        if not report_period:
            continue

        announce_date = (announce_dates or {}).get((sym, report_period))
        used_fallback = False
        if announce_date is None:
            if announce_dates is not None:
                used_fallback = True
            notice_raw = item.get("NOTICE_DATE") or default_notice
            announce_date = leading_date(notice_raw)
            if announce_date is None or announce_date < _MIN_ANNOUNCE_DATE:
                logger.warning(
                    "financial_statement_items: skipping row with invalid announce date %r",
                    notice_raw,
                )
                continue
        if used_fallback:
            fallbacks += 1

        for (statement_type, item_code), field in report.items.items():
            val = item.get(field)
            if val is None:
                continue
            item_value = _to_float(val)
            if item_value is None:
                continue
            rows.append(
                {
                    "symbol": sym,
                    "report_period": report_period,
                    "statement_type": statement_type,
                    "item_code": item_code,
                    "item_value": item_value,
                    "announce_date": announce_date,
                }
            )
    return rows, fallbacks


def _request_label(filter_expr: str) -> str:
    """The filter as a request key: verbatim while short, else its digest."""
    if len(filter_expr) <= 120:
        return filter_expr
    return "sha256=" + hashlib.sha256(filter_expr.encode()).hexdigest()[:16]


def _fetch_report(
    client: EastMoneyClient,
    report: _Report,
    filter_expr: str,
    *,
    config: Config | None,
    run_id: str | None = None,
    request_scope: str | None = None,
    archive_source: str = "eastmoney",
    capture_nonce: str | None = None,
) -> list[dict]:
    """Every row of *report* under *filter_expr*, on the core source protocol.

    One query sorted by ``SECUCODE`` and re-anchored on it past 100 pages
    (``datasets/eastmoney_windows.read_window``). Its answers go into the run
    capture *capture_nonce* names, when the dataset is archived. Financial
    announcements can be inserted while a peak day's report is paged, so a
    count that grows is accepted (``allow_count_overrun``); a short page is
    still refused.
    """
    capture = None
    if (
        config is not None
        and capture_nonce
        and run_id
        and request_scope
        and getattr(config, "raw_archive_enabled", False)
        and config.should_archive_raw(DATASET)
    ):
        capture = ShareholderCapture(
            dataset=DATASET,
            run_id=run_id,
            source=archive_source,
            request_scope=request_scope,
            nonce=capture_nonce,
        )
    return read_window(
        report.name,
        report.columns,
        filter_expr,
        key=f"{DATASET}:{report.name}:{_request_label(filter_expr)}",
        client=client,
        config=config,
        archive_context=capture,
        label=report.name,
        allow_count_overrun=True,
    )


def _rows_for_notice_window(raw: list[dict], start: date, end: date) -> list[dict]:
    """Keep only rows disclosed in the requested rolling reconciliation window."""
    rows = [
        item
        for item in raw
        if (notice := leading_date(item.get("NOTICE_DATE"))) is not None and start <= notice <= end
    ]
    if raw and not rows:
        raise RuntimeError(
            "EastMoney financial statement response contains no NOTICE_DATE row for "
            f"{end.isoformat()} within {start.isoformat()}..{end.isoformat()}"
        )
    dropped = len(raw) - len(rows)
    if dropped:
        logger.warning(
            "EastMoney financial statements dropped %d row(s) outside NOTICE_DATE window %s..%s",
            dropped,
            start.isoformat(),
            end.isoformat(),
        )
    return rows


def _rows_for_report_period(raw: list[dict], report: _Report, expected_period: str) -> list[dict]:
    rows = [
        item
        for item in raw
        if _report_period(item.get(report.report_date_field)) == _report_period(expected_period)
    ]
    dropped = len(raw) - len(rows)
    if dropped:
        logger.warning(
            "%s dropped %d row(s) with invalid or unexpected %s for %s",
            report.name,
            dropped,
            report.report_date_field,
            expected_period,
        )
    if raw and not rows:
        raise RuntimeError(
            f"EastMoney {report.name} response contains no "
            f"{report.report_date_field} row for {expected_period}"
        )
    return rows


def _announce_date_map(raw: list[dict]) -> dict[tuple[str, str], date]:
    """(symbol, report_period) -> original announcement date, from LICO rows."""
    out: dict[tuple[str, str], date] = {}
    for item in raw:
        sym = symbol_from_secucode(item.get("SECUCODE"))
        period = _report_period(item.get(_ANNOUNCE_SOURCE.report_date_field))
        notice = item.get("NOTICE_DATE")
        if not sym or not period or not notice:
            continue
        notice_date = leading_date(notice)
        if notice_date is None or notice_date < _MIN_ANNOUNCE_DATE:
            continue
        key = (sym, period)
        # LICO can return more than one row for a period after a restatement.
        # Keep the first disclosure date regardless of source row ordering;
        # using the last row would make PIT results depend on pagination order.
        previous = out.get(key)
        if previous is None or notice_date < previous:
            out[key] = notice_date
    return out


def _date_by_filing(
    rows: list[dict], first: dict[tuple[str, str], date], filings: dict[tuple[str, str], date]
) -> None:
    """Move *rows* on a period's *first* date back to the day its report was published.

    LICO, too, dates most periods before 2010 by the next year's report. A row
    on any other date is a later disclosure of its own and stays.
    """
    for row in rows:
        key = (row["symbol"], row["report_period"])
        filed = filings.get(key)
        if filed is not None and row["announce_date"] == first.get(key) and filed < first[key]:
            row["announce_date"] = filed


def fetch_financial_statement_items(
    trade_date: date,
    *,
    backfill: bool = False,
    client: EastMoneyClient | None = None,
    config: Config | None = None,
    run_id: str | None = None,
    on_unit: Callable[[str, str, list[dict]], None] | None = None,
    skip_units: set[str] | None = None,
    failures: list[tuple[str, str]] | None = None,
    statements: bool = True,
    filings: dict[tuple[str, str], date] | None = None,
) -> pl.DataFrame:
    """Fetch financial statement items with PIT ``announce_date``.

    ``statements=False`` (``[financial_statement_items] statements = "f10"``)
    reads only the results report's per-share and ratio indicators, daily or
    backfill; the statement items come from the F10 statements.

    ``backfill=False``: observed NOTICE_DATE vintages in the reconciliation
    window, plus explicitly reconstructed original-disclosure rows. A current
    restatement is never backdated as an exact observation.

    ``backfill=True``: every A-share report for each quarter-end period from
    2001 (or ``backfill_of(config).start``) through *trade_date* (or
    ``backfill_of(config).end``). announce_date is resolved from ``RPT_LICO_FN_CPD``
    (see module docstring — the statement reports' own NOTICE_DATE is a
    republication timestamp and lands 1-2 years late). LICO republishes most
    periods before 2010 as well; *filings* (``statement_dates.known_filings``, by
    symbol and report period) then gives the day the report itself appeared.
    """
    owns = client is None
    if client is None:
        client = EastMoneyClient(config=config)

    ds = trade_date.isoformat()
    request_scope = f"{'backfill' if backfill else 'daily'}:{trade_date.isoformat()}"
    archive_source = "eastmoney_backfill" if backfill else "eastmoney"
    capture_nonce: str | None = None
    if on_unit is None and config is not None and hasattr(config, "meta_root"):
        should_archive = getattr(config, "should_archive_raw", None)
        if should_archive is None or should_archive("financial_statement_items"):
            if bool(getattr(config, "raw_archive_enabled", False)):
                capture_nonce = begin_capture(
                    config,
                    "financial_statement_items",
                    run_id,
                    source=archive_source,
                    request_scope=request_scope,
                )
    rows: list[dict] = []
    daily_raw: list[tuple[_Report, list[dict]]] = []
    try:
        if not backfill:
            from cnequity.domain.datasets import DATASETS

            # A configured pipeline run opts into the registry's rolling
            # reconciliation window.  Keep the lightweight adapter API's
            # historical exact-date behaviour when callers omit ``config``;
            # this is useful for one-off probes and preserves its fail-loud
            # date validation contract.
            lookback = (
                int(
                    DATASETS["financial_statement_items"].reconcile.reconciliation_lookback_days
                    or 0
                )
                if config is not None
                else 0
            )
            notice_start = trade_date - timedelta(days=max(lookback - 1, 0))
            for report in _REPORTS if statements else (_INDICATORS_ONLY,):
                raw = _rows_for_notice_window(
                    _fetch_report(
                        client,
                        report,
                        # Adjacent predicates: the datacenter silently drops
                        # what follows an ``AND``, so the upper bound never
                        # reached it and later notices were filtered here.
                        f"(NOTICE_DATE>='{notice_start.isoformat()}')(NOTICE_DATE<='{ds}')",
                        config=config,
                        run_id=run_id,
                        request_scope=request_scope,
                        archive_source=archive_source,
                        capture_nonce=capture_nonce,
                    ),
                    notice_start,
                    trade_date,
                )
                parsed, _ = _parse_rows(raw, report, default_notice=ds)
                rows.extend({**row, "source": "eastmoney"} for row in parsed)
                daily_raw.append((report, raw))
            if rows:
                dates = {}
                existing = None
                held = None
                if config is not None:
                    fsi = "financial_statement_items"
                    context = ReadContext.capture(config, (fsi,), {})
                    if has_dataset(config, fsi, context=context):
                        known = original_disclosures(
                            scan_dataset(config, fsi, context=context)
                        ).collect()
                        dates.update({(sym, period): day for sym, period, day in known.iter_rows()})
                        # The lake's rows for the periods this window touched:
                        # what a republished comparative is compared against.
                        touched = pl.DataFrame(rows).select("symbol", "report_period").unique()
                        # Narrowed first so the scan skips other symbols and
                        # periods; the bare join read the whole dataset (+1.4 GB).
                        held = (
                            scan_dataset(config, fsi, context=context)
                            .filter(
                                pl.col("symbol").is_in(touched["symbol"].unique().to_list())
                                & pl.col("report_period").is_in(
                                    touched["report_period"].unique().to_list()
                                )
                            )
                            .join(touched.lazy(), on=["symbol", "report_period"])
                            .collect()
                        )
                        # Reconstructions only carry this window's periods, so
                        # the stored keys they must not repeat are all in
                        # ``held``; reading every key held ~4 GB for 42M rows.
                        existing = held.select(_PK).unique()
                for report, raw in daily_raw:
                    if report.authoritative_announce_date:
                        for key, day in _announce_date_map(raw).items():
                            dates[key] = min(dates.get(key, day), day)
                missing: dict[str, set[str]] = {}
                for report, raw in daily_raw:
                    if report.authoritative_announce_date:
                        continue
                    for item in raw:
                        symbol = symbol_from_secucode(item.get("SECUCODE"))
                        period_date = leading_date(item.get(report.report_date_field))
                        if symbol and period_date:
                            key = (symbol, _report_period(period_date.isoformat()))
                            if key not in dates:
                                missing.setdefault(period_date.isoformat(), set()).add(symbol)
                for period_date, symbols in sorted(missing.items()):
                    ordered = sorted(symbols)
                    for offset in range(0, len(ordered), 100):
                        scope = ",".join(f'"{symbol}"' for symbol in ordered[offset : offset + 100])
                        raw = _rows_for_report_period(
                            _fetch_report(
                                client,
                                _ANNOUNCE_SOURCE,
                                f"(REPORTDATE='{period_date}')(SECUCODE in ({scope}))",
                                config=config,
                                run_id=run_id,
                                request_scope=request_scope,
                                archive_source=archive_source,
                                capture_nonce=capture_nonce,
                            ),
                            _ANNOUNCE_SOURCE,
                            period_date,
                        )
                        dates.update(_announce_date_map(raw))
                date_frame = pl.DataFrame(
                    [(sym, period, day) for (sym, period), day in dates.items()],
                    schema={
                        "symbol": pl.String,
                        "report_period": pl.String,
                        "original_date": pl.Date,
                    },
                    orient="row",
                )
                observed = pl.DataFrame(rows)
                reconstruction = reconstruct_disclosures(observed, date_frame)
                if held is not None and not held.is_empty():
                    # An item first seen as a later filing's comparative, in a
                    # period the results table does not date.
                    with_held = pl.concat([held, observed], how="diagonal_relaxed")
                    comparatives = reconstruct_comparatives(with_held, date_frame).join(
                        reconstruction.select(_PK), on=_PK, how="anti"
                    )
                    reconstruction = pl.concat(
                        [reconstruction, comparatives], how="diagonal_relaxed"
                    ).select(reconstruction.columns or comparatives.columns)
                    # A comparative that repeats the figure the lake holds adds
                    # a vintage with nothing new and a date a year late; a
                    # changed one is a restatement and is kept.
                    repeats = unchanged_republications(observed, held)
                    if not repeats.is_empty():
                        observed = observed.join(repeats.select(_PK), on=_PK, how="anti")
                        rows[:] = observed.to_dicts()
                if existing is not None:
                    reconstruction = reconstruction.join(existing, on=_PK, how="anti")
                rows.extend(reconstruction.to_dicts())
        else:
            known_dates = {}
            filings = filings or {}
            if isinstance(config, Config):
                fsi = "financial_statement_items"
                context = ReadContext.capture(config, (fsi,), {})
                if has_dataset(config, fsi, context=context):
                    known = original_disclosures(
                        scan_dataset(config, fsi, context=context)
                    ).collect()
                    known_dates = {(sym, period): day for sym, period, day in known.iter_rows()}
            range_start = backfill_of(config).start if config else None
            range_end = backfill_of(config).end if config else None
            # A scoped repair asks for a handful of securities, not the market.
            # Four delisted names and one BSE listing owed 149 (symbol, period)
            # balance rows that the licensed peer refuses by code; without this
            # the only way to reach them was 36 whole-market period sweeps.
            scope = list(backfill_of(config).symbol_list() or []) if config else []
            scope_expr = (
                "(SECUCODE in (" + ",".join(f'"{sym}"' for sym in sorted(scope)) + "))"
                if scope
                else ""
            )
            announce_report = _ANNOUNCE_SOURCE if statements else _INDICATORS_ONLY
            period_reports = _REPORTS if statements else (_ANNOUNCE_SOURCE,)
            for period in _report_period_dates(trade_date, start=range_start, end=range_end):
                period_units = {f"{period}|{report.name}" for report in period_reports}
                if on_unit is not None and period_units <= (skip_units or set()):
                    continue
                announce_unit = f"{period}|{_ANNOUNCE_SOURCE.name}"
                unit_scope = (
                    f"backfill:{period}:{_ANNOUNCE_SOURCE.name}" if on_unit else request_scope
                )
                unit_nonce = (
                    begin_capture(
                        config,
                        "financial_statement_items",
                        run_id,
                        source=archive_source,
                        request_scope=unit_scope,
                    )
                    if on_unit is not None
                    and config is not None
                    and config.should_archive_raw("financial_statement_items")
                    else capture_nonce
                )
                try:
                    announce_raw = _fetch_report(
                        client,
                        _ANNOUNCE_SOURCE,
                        f"({_ANNOUNCE_SOURCE.report_date_field}='{period}'){scope_expr}",
                        config=config,
                        run_id=run_id,
                        request_scope=unit_scope,
                        archive_source=archive_source,
                        capture_nonce=unit_nonce,
                    )
                    announce_raw = _rows_for_report_period(announce_raw, _ANNOUNCE_SOURCE, period)
                    first_dates = _announce_date_map(announce_raw)
                    announce_dates = dict(first_dates)
                    quarter = _report_period(period)
                    for known_days in (known_dates, filings):
                        for key, day in known_days.items():
                            if key[1] == quarter:
                                announce_dates[key] = min(announce_dates.get(key, day), day)
                    parsed, _ = _parse_rows(announce_raw, announce_report, default_notice=ds)
                    _date_by_filing(parsed, first_dates, filings)
                except Exception as exc:
                    if failures is None:
                        raise
                    failures.append((announce_unit, str(exc)))
                    continue  # Other reports require LICO's PIT announcement dates.
                if on_unit is not None and announce_unit not in (skip_units or set()):
                    on_unit(announce_unit, unit_scope, parsed)
                rows.extend(parsed)

                for report in period_reports:
                    if report is _ANNOUNCE_SOURCE:
                        continue
                    unit = f"{period}|{report.name}"
                    if unit in (skip_units or set()):
                        continue
                    unit_scope = f"backfill:{period}:{report.name}" if on_unit else request_scope
                    unit_nonce = (
                        begin_capture(
                            config,
                            "financial_statement_items",
                            run_id,
                            source=archive_source,
                            request_scope=unit_scope,
                        )
                        if on_unit is not None
                        and config is not None
                        and config.should_archive_raw("financial_statement_items")
                        else capture_nonce
                    )
                    try:
                        raw = _fetch_report(
                            client,
                            report,
                            f"({report.report_date_field}='{period}'){scope_expr}",
                            config=config,
                            run_id=run_id,
                            request_scope=unit_scope,
                            archive_source=archive_source,
                            capture_nonce=unit_nonce,
                        )
                        raw = _rows_for_report_period(raw, report, period)
                        parsed, fallbacks = _parse_rows(
                            raw,
                            report,
                            default_notice=ds,
                            announce_dates=announce_dates,
                        )
                    except Exception as exc:
                        if failures is None:
                            raise
                        failures.append((unit, str(exc)))
                        continue
                    if fallbacks:
                        logger.info(
                            "%s %s: %d row(s) had no LICO announcement date; "
                            "using the report's own (later) NOTICE_DATE",
                            report.name,
                            period,
                            fallbacks,
                        )
                    rows.extend(parsed)
                    if on_unit is not None:
                        on_unit(unit, unit_scope, parsed)
    finally:
        if owns:
            client.close()

    if not rows:
        return pl.DataFrame()
    # LICO rows come first: where a statement report repeats one of its items
    # under the same key (a backfill dates both from LICO), the first-announced
    # figure must not be replaced by a restated one.
    return _rows_frame(rows).unique(subset=_PK, keep="first", maintain_order=True)


def _rows_frame(rows: list[dict]) -> pl.DataFrame:
    """*rows* as one frame over every key any of them has.

    Reconstructed disclosures carry PIT columns (``available_at``, ``source``…)
    the parsed rows lack; inferring from the first rows alone rejected the
    later ones ("extra key in dict") and failed the whole daily step.
    """
    return pl.DataFrame(rows, infer_schema_length=None)
