"""Close the ``corporate_actions`` gaps the lake's own evidence shows.

A gap is an ex-rights session the lake records no action for. Two things show one:

* factor arbitration, where Sina's and Baostock's factors both step;
* the exchange, whose previous close for a recent session is not the last
  traded close. The lake's factor cannot show this one: it is fetched again
  only once an action is recorded, so an event no dividend feed carries (a
  restructuring conversion) would hide itself.

Two causes, repaired differently:

* **Misdated rows.** The lake holds the same event a few days off (TDX dates
  on a Saturday, or a day early), on a date where neither factor steps. When
  that row's own terms explain the step, it is moved to the step date and its
  source becomes ``<vendor>_redated``; the revision lists every move.
* **Missing rows.** Nothing nearby: Baostock's dividend endpoint is asked for
  that symbol and year only, and a row is added only when its ex-date is the
  step date and its terms explain the step.

Everything else stays open: a nearby row whose terms do not fit (share-reform
consideration, typically) is not moved, and nothing is invented. The result is
published as one revision; the previous generation stays readable.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl

from cnequity.config import Config
from cnequity.domain.action_sessions import effective_session
from cnequity.domain.canonical import dedupe_by_primary_key
from cnequity.domain.schemas import (
    PRIMARY_KEYS,
    sanitize_dataset_rows,
    validate_dataframe,
    with_provenance,
)
from cnequity.domain.symbols import is_baostock_stock
from cnequity.query.parquet_scan import scan_dataset
from cnequity.storage.lake_write import planned_on
from cnequity.storage.repairs.publish import PartitionRewrite, scan_published
from cnequity.storage.revisions import RevisionStore

logger = logging.getLogger(__name__)

_DATASET = "corporate_actions"
# A misdated row is looked for this many calendar days either side.
_MAX_OFFSET_DAYS = 10
# Terms explain a step within this relative error, or this absolute floor.
_FIT_RELATIVE = 0.1
_FIT_ABSOLUTE = 5e-4
# A stock's previous close is stated to the cent: less than one is no ex-rights step.
_CENT = 0.0099
# How far back the close before a halt is looked for.
_LONGEST_HALT = timedelta(days=400)

Fetch = Callable[..., tuple[pl.DataFrame, list[str]]]

#: Suffix on the source of a row this repair moved to another ex-date. It keeps
#: the vendor's name, so the vendor's terms still apply (``<vendor>_<detail>``),
#: and lets a reader exclude moved rows.
REDATED_SUFFIX = "_redated"


def redated_source(source: pl.Expr) -> pl.Expr:
    """*source* marked as moved by this repair; a label already marked stays as it is."""
    return (
        pl.when(source.str.ends_with(REDATED_SUFFIX))
        .then(source)
        .otherwise(source + pl.lit(REDATED_SUFFIX))
    )


def latest_arbitration_evidence(config: Config) -> Path | None:
    """What ``cne derive adj_factor_source`` last wrote, or None on a lake that never ran it."""
    folder = config.meta_root / "quality" / "evidence"
    return max(folder.glob("adj_factor_source_arbitration-*.json"), default=None)


def _arbitrated_steps(evidence: Path | None) -> pl.DataFrame:
    """``(symbol, step_date, step)`` where both factor vendors step and no action is recorded."""
    rows = []
    if evidence is not None:
        rows = json.loads(evidence.read_text(encoding="utf-8")).get("verdict_rows") or []
    frame = pl.DataFrame(
        rows, schema_overrides={"ex_date": pl.Utf8, "bao_step": pl.Float64}, strict=False
    )
    if frame.is_empty():
        return pl.DataFrame(schema={"symbol": pl.Utf8, "step_date": pl.Date, "step": pl.Float64})
    return frame.filter(pl.col("verdict") == "action_missing").select(
        "symbol",
        pl.col("ex_date").str.to_date().alias("step_date"),
        pl.col("bao_step").abs().alias("step"),
    )


def _exchange_steps(config: Config, actions: pl.DataFrame, today: date) -> pl.DataFrame:
    """The same for recent sessions whose stated previous close is not the last traded close.

    Stocks only: a fund's previous close also drops by a cash distribution,
    which its own feed records.
    """
    from cnequity.quality.planned_coverage import SYNC_DAYS

    start = today - timedelta(days=SYNC_DAYS)
    empty = pl.DataFrame(schema={"symbol": pl.Utf8, "step_date": pl.Date, "step": pl.Float64})
    try:
        scan = scan_dataset(
            config,
            "daily_bars",
            partition_col="trade_date",
            start=start - _LONGEST_HALT,
            end=today,
            traded_only=True,
            canonical="daily_bars",
        )
        if "pre_close" not in scan.collect_schema().names():
            return empty
        bars = scan.select("symbol", "trade_date", "close", "pre_close").collect()
    except FileNotFoundError:
        return empty
    stepped = (
        bars.sort("symbol", "trade_date")
        .with_columns(pl.col("close").shift(1).over("symbol").alias("prev"))
        .filter(
            (pl.col("trade_date") >= start)
            & (pl.col("pre_close") > 0)
            & ((pl.col("prev") - pl.col("pre_close")).abs() > _CENT)
        )
    )
    names = [s for s in stepped["symbol"].unique().to_list() if is_baostock_stock(s)]
    stepped = stepped.filter(pl.col("symbol").is_in(names))
    if stepped.is_empty():
        return empty
    recorded = _effective(actions.filter(pl.col("symbol").is_in(names)), bars)
    return stepped.join(
        recorded, left_on=["symbol", "trade_date"], right_on=["symbol", "effective"], how="anti"
    ).select(
        "symbol",
        pl.col("trade_date").alias("step_date"),
        (pl.col("prev") / pl.col("pre_close") - 1).alias("step"),
    )


def _implied_step(cash: pl.Expr, shares: pl.Expr, prev_close: pl.Expr) -> pl.Expr:
    """Back-adjusted factor step one day's cash and share terms imply."""
    return prev_close * (1 + shares) / (prev_close - cash) - 1


def _fits(implied: pl.Expr, step: pl.Expr) -> pl.Expr:
    tolerance = pl.max_horizontal(pl.lit(_FIT_ABSOLUTE), _FIT_RELATIVE * step)
    return ((implied - step).abs() <= tolerance).fill_null(False)


def _terms(actions: pl.DataFrame) -> pl.DataFrame:
    return actions.group_by("symbol", "ex_date").agg(
        pl.col("cash_dividend").fill_null(0).sum().alias("cash"),
        (pl.col("bonus_ratio").fill_null(0) + pl.col("transfer_ratio").fill_null(0))
        .sum()
        .alias("shares"),
        # Terms the share formula cannot price: an allotment's cash leg, and a
        # restructuring conversion priced at its published reference price.
        pl.col("action_type").is_in(["allotment", "reorg_transfer"]).any().alias("allotment"),
    )


def _prev_closes(config: Config, symbols: list[str]) -> pl.DataFrame:
    return (
        scan_dataset(
            config,
            "daily_bars",
            partition_col="trade_date",
            traded_only=True,
            canonical="daily_bars",
        )
        .filter(pl.col("symbol").is_in(symbols))
        .select("symbol", "trade_date", "close")
        .collect()
        .sort("symbol", "trade_date")
        .select(
            "symbol",
            pl.col("trade_date").alias("step_date"),
            pl.col("close").shift(1).over("symbol").alias("prev_close"),
        )
    )


def _factor_sessions(config: Config, symbols: list[str]) -> pl.DataFrame:
    """Sina hfq factor per traded session: the sessions a factor can step on."""
    return (
        scan_dataset(config, "adj_factors", partition_col="trade_date", canonical="adj_factors")
        .filter((pl.col("adjust_type") == "hfq") & pl.col("symbol").is_in(symbols))
        .select("symbol", "trade_date", "factor")
        .collect()
        .sort("symbol", "trade_date")
    )


def _effective(frame: pl.DataFrame, factors: pl.DataFrame) -> pl.DataFrame:
    """Add ``effective``: the first traded session on or after each ``ex_date``.

    An ex-date in a trading halt, or on a day the market was shut, takes
    effect when the security next trades; that is where its factor steps.
    """
    return effective_session(frame, factors).rename({"effective_session": "effective"})


def plan_moves(
    missing: pl.DataFrame, actions: pl.DataFrame, closes: pl.DataFrame, factors: pl.DataFrame
) -> pl.DataFrame:
    """``(symbol, d0, step_date)``: recorded dates to move onto a missing step.

    The recorded date must be a session the security traded without a Sina
    factor step: a date in a halt is a genuine ex-date whose step lands on
    resumption, not a misdated row. It must carry no allotment (whose terms
    this check cannot price), and its terms must explain the step. The
    nearest fitting date wins, and a date is moved at most once.
    """
    empty = pl.DataFrame(schema={"symbol": pl.Utf8, "d0": pl.Date, "step_date": pl.Date})
    if missing.is_empty() or actions.is_empty():
        return empty
    quiet = factors.filter(
        (pl.col("factor") / pl.col("factor").shift(1).over("symbol") - 1).abs().fill_null(0) <= 1e-6
    ).select("symbol", pl.col("trade_date").alias("d0"))
    near = (
        missing.join(
            _terms(actions).rename({"ex_date": "d0"}),
            on="symbol",
        )
        .with_columns((pl.col("d0") - pl.col("step_date")).dt.total_days().alias("offset"))
        .filter(pl.col("offset").abs().is_between(1, _MAX_OFFSET_DAYS) & ~pl.col("allotment"))
        .join(quiet, on=["symbol", "d0"], how="semi")
        .join(closes, on=["symbol", "step_date"], how="left")
        .filter(
            _fits(
                _implied_step(pl.col("cash"), pl.col("shares"), pl.col("prev_close")),
                pl.col("step"),
            )
        )
    )
    best = near.sort(pl.col("offset").abs(), "d0").unique(
        ["symbol", "step_date"], keep="first", maintain_order=True
    )
    return (
        best.filter(pl.len().over("symbol", "d0") == 1)
        .select("symbol", "d0", "step_date")
        .sort("symbol", "step_date")
    )


def pick_added(
    fetched: pl.DataFrame, unpaired: pl.DataFrame, closes: pl.DataFrame, factors: pl.DataFrame
) -> pl.DataFrame:
    """Baostock rows that take effect on a missing step and explain it.

    Rows keep Baostock's own ex-date; they are matched to the step through
    the first traded session on or after it.
    """
    if fetched.is_empty() or unpaired.is_empty():
        return fetched.clear()
    steps = unpaired.rename({"step_date": "effective"})
    on_step = _effective(fetched, factors).join(
        steps.select("symbol", "effective"), on=["symbol", "effective"], how="semi"
    )
    fitting = (
        on_step.group_by("symbol", "effective")
        .agg(
            pl.col("cash_dividend").fill_null(0).sum().alias("cash"),
            (pl.col("bonus_ratio").fill_null(0) + pl.col("transfer_ratio").fill_null(0))
            .sum()
            .alias("shares"),
        )
        .join(steps, on=["symbol", "effective"])
        .join(closes.rename({"step_date": "effective"}), on=["symbol", "effective"], how="left")
        .filter(
            _fits(
                _implied_step(pl.col("cash"), pl.col("shares"), pl.col("prev_close")),
                pl.col("step"),
            )
        )
        .select("symbol", "effective")
    )
    return on_step.join(fitting, on=["symbol", "effective"], how="semi").drop("effective")


def pick_reorg(
    notices: dict[tuple[str, date], list[dict]],
    unpaired: pl.DataFrame,
    closes: pl.DataFrame,
    factors: pl.DataFrame,
) -> pl.DataFrame:
    """``reorg_transfer`` rows whose notices explain a missing step.

    The notices must agree on one ratio and one ex-date that takes effect on
    the step's session, and exactly one stated reference price must give the
    step as ``previous close / reference price``.
    """
    from cnequity.datasets.corporate_actions.cninfo_reorg import combine_notices

    steps = {
        (row["symbol"], row["step_date"]): row["step"] for row in unpaired.iter_rows(named=True)
    }
    prev = {
        (row["symbol"], row["step_date"]): row["prev_close"] for row in closes.iter_rows(named=True)
    }
    rows = []
    for (symbol, step_date), found in notices.items():
        event = combine_notices(found)
        step, close = steps.get((symbol, step_date)), prev.get((symbol, step_date))
        if event is None or step is None or not close:
            continue
        lands = _effective(
            pl.DataFrame({"symbol": [symbol], "ex_date": [event["ex_date"]]}), factors
        ).get_column("effective")[0]
        if lands != step_date:
            continue
        # A stated price is rounded to the cent; that alone moves the implied
        # step by about (1 + step) * 0.005 / price. A second candidate further
        # off than that (an early estimate) does not fit.
        fitting = [
            p
            for p in event["reference_prices"]
            if abs(close / p - 1 - step) <= max(_FIT_ABSOLUTE, (1 + step) * 0.006 / p)
        ]
        if len(fitting) != 1:
            continue
        rows.append(
            {
                "symbol": symbol,
                "ex_date": event["ex_date"],
                "action_type": "reorg_transfer",
                "cash_dividend": 0.0,
                "bonus_ratio": 0.0,
                "transfer_ratio": event["transfer_ratio"],
                "allotment_ratio": None,
                "allotment_price": None,
                "reference_price": fitting[0],
                "payment_date": None,
                "payment_source": None,
            }
        )
    return pl.DataFrame(
        rows,
        schema={
            "symbol": pl.Utf8,
            "ex_date": pl.Date,
            "action_type": pl.Utf8,
            "cash_dividend": pl.Float64,
            "bonus_ratio": pl.Float64,
            "transfer_ratio": pl.Float64,
            "allotment_ratio": pl.Float64,
            "allotment_price": pl.Float64,
            "reference_price": pl.Float64,
            "payment_date": pl.Date,
            "payment_source": pl.Utf8,
        },
    )


def _default_fetch(config: Config, run_id: str) -> Fetch:
    from cnequity.datasets.corporate_actions.baostock import fetch_corporate_actions_baostock

    def fetch(symbols: list[str], start: date, end: date) -> tuple[pl.DataFrame, list[str]]:
        return fetch_corporate_actions_baostock(
            symbols,
            start,
            end,
            config=config,
            run_id=run_id,
            request_scope=f"repair:gaps:{start.year}",
        )

    return fetch


def repair_corporate_action_gaps(
    config: Config,
    today: date,
    *,
    apply: bool = False,
    evidence: Path | None = None,
    fetch: Fetch | None = None,
    reorg_fetch: Callable[..., tuple[dict, list[dict]]] | None = None,
) -> dict:
    """Plan (default, offline) or fetch and publish the gap repair.

    The exchange's previous closes are read for the ``SYNC_DAYS`` before *today*.
    The Baostock sweep runs outside the lake mutation lock, so a scheduled
    run can still publish during it; the plan is recomputed under the lock
    before anything is written.
    """
    evidence = evidence or latest_arbitration_evidence(config)
    plan = _plan(config, evidence, today)
    if not apply or plan["missing"].is_empty():
        return plan["report"]
    run_id = f"corporate-action-gaps-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    fetched, failed = _fetch_gaps(plan["unpaired"], fetch or _default_fetch(config, run_id))
    # What Baostock's dividends do not explain goes to the issuer's own notices.
    picked = pick_added(fetched, plan["unpaired"], plan["closes"], plan["factors"])
    remaining = plan["unpaired"]
    if picked.height:
        explained = _effective(picked, plan["factors"]).select(
            "symbol", pl.col("effective").alias("step_date")
        )
        remaining = remaining.join(explained, on=["symbol", "step_date"], how="anti")
    if reorg_fetch is None:
        from cnequity.datasets.corporate_actions.cninfo_reorg import (
            fetch_reorg_notices as reorg_fetch,
        )
    notices, notice_diagnostics = reorg_fetch(
        config, run_id, list(remaining.select("symbol", "step_date").iter_rows())
    )
    with planned_on(config):
        fresh = _plan(config, evidence, today)
        fresh["report"]["notice_diagnostics"] = notice_diagnostics[:50]
        return _publish(config, fresh, fetched, failed, notices, run_id=run_id, evidence=evidence)


def _plan(config: Config, evidence: Path | None, today: date) -> dict:
    store = RevisionStore(config.meta_root, config.curated_root, config.derived_root)
    scan = scan_published(config, _DATASET) if store.revision_id(_DATASET) else None
    if scan is None:
        # Nothing to compare with: every ex-rights session would look like a gap.
        missing = _arbitrated_steps(None)
        return {"missing": missing, "report": {"missing": 0, "applied": False}}
    original = scan.collect()
    current = dedupe_by_primary_key(
        sanitize_dataset_rows(
            validate_dataframe(original, _DATASET),
            _DATASET,
        ),
        _DATASET,
    )
    # The arbitrated step first: the exchange's is rounded to the cent.
    missing = pl.concat(
        [_arbitrated_steps(evidence), _exchange_steps(config, current, today)]
    ).unique(["symbol", "step_date"], keep="first", maintain_order=True)
    report: dict = {
        "evidence": str(evidence) if evidence else None,
        "missing": missing.height,
        "applied": False,
    }
    plan = {"store": store, "missing": missing, "report": report}
    if missing.is_empty():
        return plan
    symbols = sorted(missing.get_column("symbol").unique().to_list())
    closes = _prev_closes(config, symbols)
    factors = _factor_sessions(config, symbols)
    moves = plan_moves(
        missing,
        current.filter(pl.col("symbol").is_in(symbols)),
        closes,
        factors,
    )
    unpaired = missing.join(
        moves.select("symbol", "step_date"), on=["symbol", "step_date"], how="anti"
    )
    report.update(
        moves=moves.height,
        unpaired=unpaired.height,
        unpaired_symbol_years=unpaired.select("symbol", pl.col("step_date").dt.year())
        .unique()
        .height,
    )
    plan.update(
        original=original,
        current=current,
        closes=closes,
        factors=factors,
        moves=moves,
        unpaired=unpaired,
    )
    return plan


def _fetch_gaps(unpaired: pl.DataFrame, fetch: Fetch) -> tuple[pl.DataFrame, list[str]]:
    """One Baostock request per symbol-year that nothing nearby explains."""
    fetched: list[pl.DataFrame] = []
    failed: list[str] = []
    by_year = unpaired.group_by(pl.col("step_date").dt.year().alias("year")).agg(
        pl.col("symbol").unique().sort()
    )
    for year, names in sorted(by_year.iter_rows()):
        frame, year_failed = fetch(list(names), date(year, 1, 1), date(year, 12, 31))
        logger.info(
            "corporate action gaps %d: %d symbol(s), %d row(s), %d failed",
            year,
            len(names),
            frame.height,
            len(year_failed),
        )
        if not frame.is_empty():
            fetched.append(frame)
        failed.extend(f"{name}:{year}" for name in year_failed)
    return (pl.concat(fetched, how="diagonal_relaxed") if fetched else pl.DataFrame()), failed


def _publish(
    config: Config,
    plan: dict,
    fetched: pl.DataFrame,
    failed: list[str],
    notices: dict[tuple[str, date], list[dict]],
    *,
    run_id: str,
    evidence: Path | None,
) -> dict:
    report, store = plan["report"], plan["store"]
    current, moves = plan["current"], plan["moves"]
    added = pick_added(fetched, plan["unpaired"], plan["closes"], plan["factors"])
    report.update(
        added_events=added.select("symbol", "ex_date").unique().height if added.height else 0,
        added_rows=added.height,
        baostock_failed=len(failed),
        baostock_failed_sample=failed[:20],
    )
    moved_keys = moves.rename({"d0": "ex_date"})
    moved = current.join(moved_keys, on=["symbol", "ex_date"], how="inner")
    # The vendor's row is not stored under its own label at a date the vendor
    # never gave: the label says it was redated, and the revision lists each move.
    report["moved_rows"] = [
        {
            "symbol": row["symbol"],
            "action_type": row["action_type"],
            "from": str(row["ex_date"]),
            "to": str(row["step_date"]),
            "source": row["source"],
        }
        for row in moved.sort("symbol", "ex_date", "action_type").iter_rows(named=True)
    ]
    keys = PRIMARY_KEYS[_DATASET]
    removed = moved.select(keys)
    moved = moved.with_columns(
        pl.col("step_date").alias("ex_date"), redated_source(pl.col("source")).alias("source")
    ).drop("step_date")
    if not added.is_empty():
        added = with_provenance(added, source="baostock", data_version="v1")
    reorg = pick_reorg(notices, plan["unpaired"], plan["closes"], plan["factors"])
    report["reorg_transfers"] = reorg.height
    if not reorg.is_empty():
        reorg = with_provenance(reorg, source="cninfo", data_version="v1")
        added = reorg if added.is_empty() else pl.concat([added, reorg], how="diagonal_relaxed")
    touched = sorted(
        {d.year for d in moves.get_column("d0").to_list()}
        | {d.year for d in moves.get_column("step_date").to_list()}
        | ({d.year for d in added.get_column("ex_date").to_list()} if added.height else set())
    )
    if not touched:
        return report
    # Validation supplies defaults for legacy rows (for example split_factor).
    # Use those defaults for planning, but preserve all unrelated observations.
    parts = [moved] + ([added] if not added.is_empty() else [])
    changes = validate_dataframe(pl.concat(parts, how="diagonal_relaxed"), _DATASET)
    original = plan["original"]
    kept = original.join(removed, on=keys, how="anti")
    if original.height - kept.height != removed.height:
        raise RuntimeError("corporate action move has ambiguous original keys")
    if (
        changes.n_unique(keys) != changes.height
        or not kept.join(changes, on=keys, how="semi").is_empty()
    ):
        raise RuntimeError("corporate action repair would overwrite an existing event")
    repaired = pl.concat([kept, changes], how="diagonal_relaxed")
    affected_symbols = frozenset(
        moves.get_column("symbol").to_list()
        + (added.get_column("symbol").to_list() if not added.is_empty() else [])
    )
    with PartitionRewrite(config, store, _DATASET, run_id=run_id, apply=True) as rewrite:
        for year in touched:
            rewrite.replace(
                f"ex_date={year}",
                repaired.filter(pl.col("ex_date").dt.year() == year),
            )
        published = rewrite.publish(
            {
                "reason": "corporate_action_gap_repair",
                "evidence": report["evidence"],
                "moves": moves.height,
                "moved_rows": report["moved_rows"],
                "added_rows": report["added_rows"],
            },
            symbols=affected_symbols,
        )
    if published is None:
        raise RuntimeError(f"{_DATASET}: gap repair produced no revision")
    report.update(
        applied=True,
        run_id=run_id,
        partitions_changed=len(touched),
        revision=published["revision"],
        publication_audit=published["publication_audit"],
    )
    return report
