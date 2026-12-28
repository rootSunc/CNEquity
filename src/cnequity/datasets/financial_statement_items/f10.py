"""EastMoney's F10 statements on the core source protocol, and the vintages they reveal.

The twelve datacenter reports ``RPT_F10_FINANCE_{G,B,I,S}{BALANCE,INCOME,CASHFLOW}``
serve one row per security and report period: every item of that statement,
as EastMoney holds it *today*, with ``NOTICE_DATE`` (the first disclosure:
14,621 of 14,622 values agreed with the lake's in P0) and ``UPDATE_DATE`` (when
EastMoney last touched the row). Which fields become which items is
``domain/financial_items``.

**What a daily run reads.** Every row whose ``UPDATE_DATE`` falls in the
window, market-wide, one paged query per report. A new filing is updated on
the day it is noticed, so the same window carries both the new filings and the
rows EastMoney re-served since. Measured 2026-11-20..26: 107 general-company
income rows for A shares, against 37 by ``NOTICE_DATE``. An update is only a
reason to look: of 8,364 values P0 saw updated after their first disclosure,
27 had changed. So every fact is compared with what the lake holds
(:func:`discover`) and only a new or changed one is written.

**Which rows count.** The reports also carry NEEQ companies (type code
058001005), B shares (058001002) and IPO applicants (codes like
``A17348.SH``); :data:`A_SHARES` keeps them out on the server, which halves a
general-company period (14,044 rows to 5,760). The general income report also
repeats the banks, brokers and insurers under their own ``ORG_TYPE``; a row is
read only from the report of its own family.
"""

from __future__ import annotations

import logging
from datetime import date

import polars as pl

from cnequity.datasets.eastmoney_windows import (
    ShareholderCapture,
    ShareholderProgress,
    _range_filter,
    read_window,
)
from cnequity.domain import financial_items as fi
from cnequity.domain.financial_statements import (
    EVIDENCE_OBSERVED,
    EVIDENCE_VENDOR_BACKFILL,
    FACT_KEYS,
    VINTAGE_DATA_VERSION,
    period_end,
)
from cnequity.domain.numeric import finite_float, leading_date
from cnequity.sources.eastmoney_common import report_period_from_date, symbol_from_secucode

logger = logging.getLogger(__name__)

DATASET = "financial_statement_items"
SOURCE = "eastmoney_f10"
DATA_VERSION = VINTAGE_DATA_VERSION
UPDATE_DATE = "UPDATE_DATE"
NOTICE_DATE = "NOTICE_DATE"
REPORT_DATE = "REPORT_DATE"
#: Listed A shares (and the one CDR, 058001008), without the IPO applicants:
#: their letter-led codes sort after every digit.
A_SHARES = '(SECURITY_TYPE_CODE in ("058001001","058001008"))(SECUCODE<"A")'
ORG_TYPES = {"G": "通用", "B": "银行", "I": "保险", "S": "证券"}  # i18n-ignore
_META = ("SECUCODE", REPORT_DATE, NOTICE_DATE, UPDATE_DATE, "ORG_TYPE")

FACT_SCHEMA = {
    "symbol": pl.Utf8,
    "report_period": pl.Utf8,
    "statement_type": pl.Utf8,
    "item_code": pl.Utf8,
    "item_value": pl.Float64,
    "notice_date": pl.Date,
    "update_date": pl.Date,
}


def reports() -> list[tuple[str, str]]:
    """Every (family, statement_type) the F10 statements are read as."""
    return [(family, st) for family in fi.FAMILIES for st in fi.F10_REPORTS]


def columns(family: str, statement_type: str) -> str:
    """The fields one report is asked for: its row identity and every dictionary item."""
    return ",".join([*_META, *fi.f10_fields(family, statement_type)])


def parse(family: str, statement_type: str, raw: list[dict]) -> pl.DataFrame:
    """One fact per filled dictionary field, from the rows of *family*'s own report."""
    fields = fi.f10_fields(family, statement_type)
    org_type = ORG_TYPES[family]
    out: list[dict] = []
    foreign = 0
    for row in raw:
        if row.get("ORG_TYPE") != org_type:
            foreign += 1
            continue
        symbol = symbol_from_secucode(row.get("SECUCODE"))
        period = report_period_from_date(row.get(REPORT_DATE))
        notice = leading_date(row.get(NOTICE_DATE))
        if not symbol or not period or notice is None:
            continue
        update = leading_date(row.get(UPDATE_DATE))
        for field, code in fields.items():
            value = finite_float(row.get(field))
            if value is None:
                continue
            out.append(
                {
                    "symbol": symbol,
                    "report_period": period,
                    "statement_type": statement_type,
                    "item_code": code,
                    "item_value": value,
                    "notice_date": notice,
                    "update_date": update,
                }
            )
    if foreign:
        logger.debug(
            "%s: %d row(s) of another family skipped",
            fi.f10_report(family, statement_type),
            foreign,
        )
    return pl.DataFrame(out, schema=FACT_SCHEMA)


def read_reports(
    filter_expr: str,
    label: str,
    *,
    client,
    config=None,
    capture: ShareholderCapture | None = None,
    progress: ShareholderProgress | None = None,
) -> pl.DataFrame:
    """Every fact of the A-share rows under *filter_expr*, over the twelve reports.

    *label* names the query in each request key. A report that fails ends the
    read: without *progress* it raises; with it, the facts read so far are
    returned and the failure is on *progress*.
    """
    frames: list[pl.DataFrame] = []
    for family, statement_type in reports():
        report = fi.f10_report(family, statement_type)
        raw = read_window(
            report,
            columns(family, statement_type),
            filter_expr + A_SHARES,
            key=f"{DATASET}:f10:{report}:{label}",
            client=client,
            config=config,
            archive_context=capture,
            progress=progress,
            label=report,
        )
        frames.append(parse(family, statement_type, raw))
        if progress is not None and progress.failed_report is not None:
            break
    return pl.concat(frames) if frames else pl.DataFrame(schema=FACT_SCHEMA)


def read_updated(start: date, end: date, **kwargs) -> pl.DataFrame:
    """Every fact of a row EastMoney updated in [*start*, *end*]: the daily window."""
    label = f"{UPDATE_DATE.lower()}:{start.isoformat()}..{end.isoformat()}"
    return read_reports(_range_filter(UPDATE_DATE, start, end), label, **kwargs)


def read_period(period_end: date, symbols: list[str] | None = None, **kwargs) -> pl.DataFrame:
    """Every fact of one report period, market-wide or for *symbols*: a backfill unit."""
    filter_expr = f"({REPORT_DATE}='{period_end.isoformat()}')"
    label = f"{REPORT_DATE.lower()}:{period_end.isoformat()}"
    if symbols:
        named = sorted(set(symbols))
        filter_expr += "(SECUCODE in (" + ",".join(f'"{s}"' for s in named) + "))"
        label += ":symbols=" + ",".join(named)
    return read_reports(filter_expr, label, **kwargs)


def _close(a: pl.Expr, b: pl.Expr) -> pl.Expr:
    """The tolerance ``unchanged_republications`` uses: float noise, not a restatement."""
    return (a - b).abs() <= 1e-6 * b.abs() + 1e-9


def _held_latest(held: pl.DataFrame) -> pl.DataFrame:
    """Per fact, the values the lake holds on its latest ``announce_date``."""
    if held.is_empty():
        return pl.DataFrame(
            schema={
                **{key: pl.Utf8 for key in FACT_KEYS},
                "held_date": pl.Date,
                "held_values": pl.List(pl.Float64),
            }
        )
    latest = held.group_by(FACT_KEYS).agg(pl.col("announce_date").max().alias("held_date"))
    return (
        held.join(latest, on=FACT_KEYS)
        .filter(pl.col("announce_date") == pl.col("held_date"))
        .group_by([*FACT_KEYS, "held_date"])
        .agg(pl.col("item_value").alias("held_values"))
    )


def _matching(joined: pl.DataFrame) -> pl.DataFrame:
    """The fact keys of *joined* whose value equals one the lake holds on its latest date."""
    return (
        joined.explode("held_values", empty_as_null=True)
        .filter(pl.col("held_values").is_not_null())
        .filter(_close(pl.col("item_value"), pl.col("held_values")))
        .select(FACT_KEYS)
        .unique()
    )


def changed(facts: pl.DataFrame, held: pl.DataFrame) -> int:
    """How many of *facts* differ from the value the lake holds on its latest date."""
    if facts.is_empty() or held.is_empty():
        return 0
    joined = facts.unique(subset=FACT_KEYS, keep="first").join(_held_latest(held), on=FACT_KEYS)
    return joined.height - _matching(joined).height


def discover(
    facts: pl.DataFrame,
    held: pl.DataFrame,
    *,
    observed_on: date,
    fresh_from: date | None,
    listed: pl.DataFrame | None = None,
    changes: bool = True,
    filings: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """The lake rows *facts* add, given the lake's rows *held* for the same facts.

    * A fact the lake does not hold is dated by its first disclosure, but never
      before the security's ``list_date`` (*listed*: ``symbol, list_date``).
      F10's ``NOTICE_DATE`` for a period before listing can precede every
      public document: 300314.SZ's FY2010 figures are dated 2011-12-29, its
      prospectus appeared 2012-04-13 and it listed 2012-05-08; 601825.SH
      carries FY2010 figures dated 2011, nine years before it listed. For an
      ordinary report the date is the filing's (15 of 15 sampled FY2005
      interims matched CNINFO). Noticed on or after *fresh_from* (inside the
      daily window) the fact is an ``original`` observed close to publication;
      otherwise (and always when *fresh_from* is ``None``, a backfill) it is
      EastMoney's current value for an old period, ``reconstructed``. F10
      dates many old statements by the next year's report; *filings*
      (``financial_statements.filing_dates``) then says when its own appeared.
    * A fact whose value equals one the lake holds on its latest date adds
      nothing.
    * A changed fact is an ``observed_change`` dated *observed_on*: F10 says
      neither when nor why it changed, and dating it any earlier would let a
      backtest see it before anyone could. ``changes=False`` (a backfill)
      writes none: a backfill fills what the lake lacks and leaves the
      changes to the daily runs, which see them as they happen.
    """
    if facts.is_empty():
        return pl.DataFrame()
    facts = facts.unique(subset=FACT_KEYS, keep="first")
    joined = facts.join(_held_latest(held), on=FACT_KEYS, how="left")
    same = _matching(joined)
    joined = joined.join(same, on=FACT_KEYS, how="anti")
    new = joined.filter(pl.col("held_date").is_null())
    changed = joined.filter(pl.col("held_date").is_not_null())
    if not changes:
        changed = changed.clear()
    visible = pl.col("notice_date")
    if listed is not None and not listed.is_empty():
        new = new.join(
            listed.select("symbol", pl.col("list_date").cast(pl.Date)), on="symbol", how="left"
        )
        visible = pl.max_horizontal("notice_date", "list_date")
    # A NOTICE_DATE on or before the period's own end is no disclosure date
    # (six FY2003-2005 cash-flow rows carried one before 1997); such a fact is
    # undatable and is dated when it was first seen.
    visible = (
        pl.when(pl.col("notice_date") <= period_end(pl.col("report_period")))
        .then(pl.lit(observed_on))
        .otherwise(visible)
    )
    fresh = pl.col("notice_date") >= pl.lit(fresh_from) if fresh_from is not None else pl.lit(False)
    if filings is not None and not filings.is_empty():
        new = new.join(filings, on=["symbol", "report_period"], how="left")
        visible = (
            pl.when(~fresh & (pl.col("filing_date") < visible))
            .then(pl.col("filing_date"))
            .otherwise(visible)
        )
    new_rows = new.with_columns(
        visible.alias("announce_date"),
        pl.when(fresh)
        .then(pl.lit("original"))
        .otherwise(pl.lit("reconstructed"))
        .alias("vintage_kind"),
        pl.when(fresh)
        .then(pl.lit(EVIDENCE_OBSERVED, dtype=pl.Int8))
        .otherwise(pl.lit(EVIDENCE_VENDOR_BACKFILL, dtype=pl.Int8))
        .alias("evidence"),
    )
    changed_rows = changed.with_columns(
        pl.max_horizontal(pl.lit(observed_on), pl.col("held_date")).alias("announce_date"),
        pl.lit("observed_change").alias("vintage_kind"),
        pl.lit(EVIDENCE_OBSERVED, dtype=pl.Int8).alias("evidence"),
    )
    out = pl.concat([new_rows, changed_rows], how="diagonal_relaxed")
    return out.select(
        *FACT_KEYS,
        "item_value",
        "announce_date",
        pl.lit("consolidated").alias("consolidation"),
        "vintage_kind",
        "evidence",
        pl.lit(SOURCE).alias("source"),
    )


def compare_legacy(facts: pl.DataFrame, held: pl.DataFrame, *, sample: int = 20) -> dict:
    """How F10 agrees with the old path on the 30 legacy items, for the parallel period.

    *held* is the old path's rows for the same facts (the lake's and this
    run's). A fact is ``same`` when F10's value equals one held on the latest
    date, ``different`` when it does not, ``f10_only`` when nothing is held.
    """
    legacy = pl.DataFrame(
        sorted(fi.LEGACY_KEYS), schema=["statement_type", "item_code"], orient="row"
    )
    facts = facts.join(legacy, on=["statement_type", "item_code"]).unique(
        subset=FACT_KEYS, keep="first"
    )
    if facts.is_empty():
        return {"facts": 0, "same": 0, "different": 0, "f10_only": 0, "examples": []}
    held = held.join(legacy, on=["statement_type", "item_code"]) if not held.is_empty() else held
    joined = facts.join(_held_latest(held), on=FACT_KEYS, how="left")
    same = _matching(joined)
    rest = joined.join(same, on=FACT_KEYS, how="anti")
    different = rest.filter(pl.col("held_date").is_not_null())
    examples = (
        different.sort(FACT_KEYS)
        .head(sample)
        .select(
            *FACT_KEYS,
            pl.col("item_value").alias("f10_value"),
            pl.col("held_values").list.first().alias("held_value"),
            pl.col("held_date").cast(pl.Utf8),
        )
        .to_dicts()
    )
    return {
        "facts": facts.height,
        "same": same.height,
        "different": different.height,
        "f10_only": rest.height - different.height,
        "examples": examples,
    }
