"""Financial statement vintages: the schema v2 columns and the original-disclosure reconstructions.

Schema v2 adds three nullable columns to ``financial_statement_items``:

* ``consolidation`` — ``consolidated`` or ``parent``. Only consolidated
  statements are collected; a row written before v2 is consolidated.
* ``vintage_kind`` — what made this a vintage (:data:`VINTAGE_KINDS`).
* ``evidence`` — how far the row can be trusted as of its ``announce_date``
  (:data:`EVIDENCE_LEVELS`), so choosing a row and strict PIT no longer have
  to read it off the ``source`` name.

A row written before v2 has all three null. For strict PIT its evidence
still follows from its source (``cninfo_original`` 3, a
backfill/reconstruct/snapshot source 1, else 2); choosing among one version's
copies goes by when each was observed
(``domain/evidence_rules.contemporaneous_evidence``).
"""

import polars as pl

from cnequity.domain.evidence_rules import CONTEMPORANEOUS_DAYS
from cnequity.domain.market_time import SHANGHAI_ZONE
from cnequity.domain.pit import normalize_pit_storage_columns
from cnequity.domain.schemas import PRIMARY_KEYS, SchemaValidationError

DATASET = "financial_statement_items"
# Writers supplying the v2 scope, vintage and evidence fields share a data
# version. Canonical reads compare the data shape before the evidence level.
VINTAGE_DATA_VERSION = "v2"
PERIOD_KEYS = ["symbol", "report_period"]
FACT_KEYS = [*PERIOD_KEYS, "statement_type", "item_code"]

CONSOLIDATIONS = frozenset({"consolidated", "parent"})
VINTAGE_KINDS = frozenset(
    {
        # The figure as first disclosed.
        "original",
        # A correction announcement (更正公告) replaced it.
        "correction",
        # A later report restated it as a prior-period comparative.
        "restated_comparative",
        # Our own observation found the figure changed, with no announcement to date it.
        "observed_change",
        # A vendor's current value, dated by the first disclosure.
        "reconstructed",
    }
)
#: Parsed from the original filing (CNINFO).
EVIDENCE_ORIGINAL_FILING = 3
#: Collected by the daily run, so the observation time is exact.
EVIDENCE_OBSERVED = 2
#: A vendor backfill: the date is the first disclosure, the value may be restated.
EVIDENCE_VENDOR_BACKFILL = 1
#: Computed from other figures.
EVIDENCE_DERIVED = 0
EVIDENCE_LEVELS = frozenset(
    {EVIDENCE_ORIGINAL_FILING, EVIDENCE_OBSERVED, EVIDENCE_VENDOR_BACKFILL, EVIDENCE_DERIVED}
)
#: The highest evidence strict PIT does not accept.
INEXACT_EVIDENCE = EVIDENCE_VENDOR_BACKFILL


def validate_items(frame: pl.DataFrame) -> None:
    """Refuse a v2 column value outside its domain.

    Items are held to the dictionary by the writers' own tests
    (``tests/unit/test_financial_items.py``), not here: validation also runs on
    reads, and one stray item must not make the dataset unreadable.
    """
    for column, allowed in (
        ("consolidation", CONSOLIDATIONS),
        ("vintage_kind", VINTAGE_KINDS),
        ("evidence", EVIDENCE_LEVELS),
    ):
        if column in frame.columns:
            bad = set(frame.get_column(column).drop_nulls().unique().to_list()) - allowed
            if bad:
                raise SchemaValidationError(f"dataset '{DATASET}': unknown {column} {sorted(bad)}")


def original_disclosures(frame: pl.DataFrame | pl.LazyFrame) -> pl.DataFrame | pl.LazyFrame:
    """LICO summary items supply dates, never the publication time of a restatement."""
    return (
        frame.filter(
            (
                (pl.col("statement_type") == "indicator")
                | (
                    (pl.col("statement_type") == "income")
                    & pl.col("item_code").is_in(["revenue", "net_profit"])
                )
            )
            & pl.col("source").is_in(["eastmoney", "eastmoney_backfill"])
        )
        .group_by(PERIOD_KEYS)
        .agg(pl.col("announce_date").min().alias("original_date"))
    )


def reconstruct_disclosures(frame: pl.DataFrame, dates: pl.DataFrame) -> pl.DataFrame:
    """Fill absent original-date keys with explicitly inexact, first observed values.

    Never overwrite an existing original-date vintage, even from another source.
    Source publication and availability of the original *value* are unknown;
    observation time stays honest and strict PIT excludes these reconstructions.
    """
    if frame.is_empty() or dates.is_empty():
        return frame.clear()
    matched = frame.join(dates, on=PERIOD_KEYS)
    existing = (
        matched.filter(pl.col("announce_date") == pl.col("original_date"))
        .select(FACT_KEYS)
        .unique()
    )
    candidates = (
        matched.filter(
            pl.col("source").is_in(["eastmoney", "eastmoney_backfill"])
            & (pl.col("announce_date") > pl.col("original_date"))
        )
        .join(existing, on=FACT_KEYS, how="anti")
        .sort("fetched_at" if "fetched_at" in frame.columns else "announce_date")
        .unique(subset=FACT_KEYS, keep="first", maintain_order=True)
        .with_columns(
            pl.col("original_date").alias("announce_date"),
            pl.lit("eastmoney_backfill").alias("source"),
            pl.lit(None, dtype=pl.Datetime("us", "UTC")).alias("available_at"),
            pl.lit(None, dtype=pl.Datetime("us", "UTC")).alias("source_published_at"),
        )
        .drop("original_date", "revision_id", strict=False)
    )
    if "fetched_at" in candidates.columns:
        candidates = normalize_pit_storage_columns(candidates, DATASET)
    return candidates.unique(subset=PRIMARY_KEYS[DATASET], keep="first")


#: Sources whose rows for an old period carry the vendor's date, not one we observed.
_VENDOR_DATED = ("eastmoney", "eastmoney_backfill", "eastmoney_f10", "ths_official")


def period_end(period: pl.Expr) -> pl.Expr:
    """The last day of a ``YYYYQn`` report period."""
    year = period.str.slice(0, 4).cast(pl.Int32, strict=False)
    quarter = period.str.slice(5, 1).cast(pl.Int32, strict=False)
    return pl.date(year, quarter * 3, 1).dt.month_end()


def filing_deadline(period: pl.Expr) -> pl.Expr:
    """The statutory last day to publish a ``YYYYQn`` report.

    Annual and first-quarter reports are due by April 30, interim reports by
    August 31, third-quarter reports by October 31.
    """
    year = period.str.slice(0, 4).cast(pl.Int32, strict=False)
    quarter = period.str.slice(5, 1).cast(pl.Int32, strict=False)
    return (
        pl.when(quarter == 4)
        .then(pl.date(year + 1, 4, 30))
        .when(quarter == 1)
        .then(pl.date(year, 4, 30))
        .when(quarter == 2)
        .then(pl.date(year, 8, 31))
        .otherwise(pl.date(year, 10, 31))
    )


def filing_dates(
    schedule: pl.DataFrame | None, statements: pl.DataFrame | None, listed: pl.DataFrame | None
) -> pl.DataFrame:
    """``symbol, report_period, filing_date``: when each periodic report was really published.

    EastMoney dates a statement by its latest republication, which for most of
    the reports before 2010 is the next year's: 600519.SH's FY2008 revenue is
    dated 2010-04-02, the day of the FY2009 report, not 2009-03-25. Two
    records carry the real day, in this order:

    * *schedule*, ``earnings_disclosure_schedule``'s ``actual_date`` (from
      FY2006);
    * *statements* (``symbol, report_period, notice_date`` of the F10 balance,
      income and cash-flow statements, never a results flash): one filing
      publishes all three, and the vendor often misdates only some of them.
      The earliest date counts only between the period's end and its statutory
      deadline. Where the schedule also speaks, the two agree on 75,152 of
      75,210 reports (FY2006 to FY2016).

    A report neither dates is absent: a deadline is no evidence of a filing.
    No date precedes the security's ``list_date`` (*listed*).
    """
    parts = []
    if schedule is not None and not schedule.is_empty():
        parts.append(
            schedule.select(*PERIOD_KEYS, pl.col("actual_date").alias("filing_date"))
            .drop_nulls()
            .filter(pl.col("filing_date") > period_end(pl.col("report_period")))
        )
    if statements is not None and not statements.is_empty():
        parts.append(
            statements.filter(
                (pl.col("notice_date") > period_end(pl.col("report_period")))
                & (pl.col("notice_date") <= filing_deadline(pl.col("report_period")))
            )
            .group_by(PERIOD_KEYS)
            .agg(pl.col("notice_date").min().alias("filing_date"))
        )
    schema = {"symbol": pl.String, "report_period": pl.String, "filing_date": pl.Date}
    if not parts:
        return pl.DataFrame(schema=schema)
    dates = pl.concat([part.cast(schema) for part in parts]).unique(
        PERIOD_KEYS, keep="first", maintain_order=True
    )
    if listed is None or listed.is_empty():
        return dates
    return dates.join(
        listed.select("symbol", pl.col("list_date").cast(pl.Date)).unique("symbol"),
        on="symbol",
        how="left",
    ).select(*PERIOD_KEYS, pl.max_horizontal("filing_date", "list_date").alias("filing_date"))


def dated_after_filing(rows: pl.LazyFrame, filings: pl.DataFrame) -> pl.LazyFrame:
    """The facts of *rows* first dated after their own report was published.

    Returns ``FACT_KEYS``, the fact's earliest ``announce_date`` and the
    ``filing_date`` it should carry. A fact with any row on or before the
    filing keeps every later one: those are restatements. So does a fact whose
    earliest row was observed near its date, as an issuer's correction is.
    """
    late = rows.join(filings.lazy(), on=PERIOD_KEYS).filter(
        pl.col("announce_date") > pl.col("filing_date")
    )
    on_time = (
        rows.join(filings.lazy(), on=PERIOD_KEYS)
        .filter(pl.col("announce_date") <= pl.col("filing_date"))
        .select(FACT_KEYS)
        .unique()
    )
    return (
        late.join(on_time, on=FACT_KEYS, how="anti")
        .with_columns(vendor_dated().alias("_vendor"))
        .group_by(FACT_KEYS)
        .agg(
            pl.col("filing_date").first(),
            pl.col("_vendor")
            .filter(pl.col("announce_date") == pl.col("announce_date").min())
            .all(),
            pl.col("announce_date").min(),
        )
        .filter("_vendor")
        .drop("_vendor")
    )


def redate_to_filing(rows: pl.DataFrame, filings: pl.DataFrame) -> pl.DataFrame:
    """*rows* with every vendor row :func:`dated_after_filing` names moved to its filing date.

    The value, source and observation time stay. The row becomes what
    ``reconstructed`` means, a vendor's current value under the first
    disclosure's date, so strict PIT leaves it out. Its ``revision_id`` is
    derived again, as a re-fetch dated right would derive it. Returns *rows*
    itself when nothing moves.
    """
    late = dated_after_filing(rows.lazy(), filings).collect()
    if late.is_empty():
        return rows
    marked = rows.join(late, on=[*FACT_KEYS, "announce_date"], how="left", maintain_order="left")
    moves = pl.col("filing_date").is_not_null()
    moved = (
        marked.filter(moves)
        .with_columns(
            pl.col("filing_date").alias("announce_date"),
            pl.lit("reconstructed").alias("vintage_kind"),
            pl.lit(EVIDENCE_VENDOR_BACKFILL, dtype=pl.Int8).alias("evidence"),
        )
        .drop("filing_date", "revision_id")
    )
    moved = normalize_pit_storage_columns(moved, DATASET).select(rows.columns).cast(rows.schema)
    return pl.concat([marked.filter(~moves).select(rows.columns), moved])


def vendor_dated() -> pl.Expr:
    """Whether a row's ``announce_date`` is a vendor's claim about an old period."""
    return (
        pl.col("source").is_in(_VENDOR_DATED)
        & (pl.col("evidence").is_null() | (pl.col("evidence") == EVIDENCE_VENDOR_BACKFILL))
        & (
            pl.col("fetched_at").dt.convert_time_zone(SHANGHAI_ZONE).dt.date()
            > pl.col("announce_date") + pl.duration(days=CONTEMPORANEOUS_DAYS)
        )
    ).fill_null(False)


def _quarter_index(column: str) -> pl.Expr:
    return pl.col(column).str.slice(0, 4).cast(pl.Int32) * 4 + pl.col(column).str.slice(5, 1).cast(
        pl.Int32
    )


def reconstruct_comparatives(frame: pl.DataFrame, dates: pl.DataFrame) -> pl.DataFrame:
    """Original-date rows for items first seen only as a later filing's comparative.

    ``reconstruct_disclosures`` dates a period from EastMoney's results table
    (*dates*, from ``original_disclosures``), which has no row for some
    periods: 9,463 statement items across 893 symbol-periods (2013-2024) had no
    row on their own filing's date, only one a year later, when the next
    report republished them as prior-year figures. For a period *dates* does
    not cover, the earliest date anything in *frame* carries for it is the
    filing date; an item is reconstructed there only when its own earliest row
    is dated on the first disclosure of the same symbol's period one to four
    quarters later, which is what a comparative looks like. Labelled
    ``eastmoney_backfill``, so strict PIT still excludes it.
    """
    if frame.is_empty():
        return frame.clear()
    period_first = frame.group_by(PERIOD_KEYS).agg(pl.col("announce_date").min().alias("pdate"))
    undated = period_first.join(dates.select(PERIOD_KEYS), on=PERIOD_KEYS, how="anti")
    first_rows = (
        frame.filter(pl.col("source").is_in(["eastmoney", "eastmoney_backfill"]))
        .sort("announce_date", "fetched_at" if "fetched_at" in frame.columns else "announce_date")
        .unique(subset=FACT_KEYS, keep="first", maintain_order=True)
    )
    earliest = frame.group_by(FACT_KEYS).agg(pl.col("announce_date").min().alias("earliest"))
    later_periods = period_first.rename({"report_period": "later", "pdate": "earliest"})
    comparatives = (
        first_rows.join(earliest, on=FACT_KEYS)
        .filter(pl.col("announce_date") == pl.col("earliest"))
        .join(undated, on=PERIOD_KEYS)
        .filter(pl.col("earliest") > pl.col("pdate"))
        .join(later_periods, on=["symbol", "earliest"])
        .filter((_quarter_index("later") - _quarter_index("report_period")).is_between(1, 4))
        .unique(subset=FACT_KEYS, keep="first", maintain_order=True)
        .with_columns(
            pl.col("pdate").alias("announce_date"),
            pl.lit("eastmoney_backfill").alias("source"),
            pl.lit(None, dtype=pl.Datetime("us", "UTC")).alias("available_at"),
            pl.lit(None, dtype=pl.Datetime("us", "UTC")).alias("source_published_at"),
        )
        .drop("pdate", "earliest", "later", "revision_id", strict=False)
    )
    if "fetched_at" in comparatives.columns:
        comparatives = normalize_pit_storage_columns(comparatives, DATASET)
    return comparatives.unique(subset=PRIMARY_KEYS[DATASET], keep="first")


def unchanged_republications(frame: pl.DataFrame, held: pl.DataFrame) -> pl.DataFrame:
    """Rows of *frame* that only repeat, at a later date, the value *held* has.

    *held* carries the lake's rows for the same facts. A later filing repeats
    earlier periods as comparatives: of 117,381 such rows in the lake on
    2026-10-26, 188 changed the figure. The other 117,193 added a vintage that
    says nothing new and moves the fact's apparent date a year later.
    """
    if frame.is_empty() or held.is_empty():
        return frame.clear()
    latest = (
        held.sort("announce_date")
        .group_by(FACT_KEYS)
        .agg(
            pl.col("item_value").last().alias("held_value"),
            pl.col("announce_date").last().alias("held_date"),
        )
    )
    return (
        frame.join(latest, on=FACT_KEYS)
        .filter(
            (pl.col("announce_date") > pl.col("held_date"))
            & (
                (pl.col("item_value") - pl.col("held_value")).abs()
                <= 1e-6 * pl.col("held_value").abs() + 1e-9
            )
        )
        .drop("held_value", "held_date")
    )
