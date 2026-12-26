"""L5 structure steps: sector members, index constituents, industry members."""

from __future__ import annotations

import logging
from calendar import monthrange
from datetime import date

import polars as pl

from cnequity.config import Config
from cnequity.datasets import eastmoney_reports
from cnequity.datasets.index_constituents.cni_history import (
    CNI_BACKFILL_INDICES,
    expand_cni_constituents_as_of,
    fetch_cni_index_adjustments,
)
from cnequity.datasets.index_constituents.eastmoney import fetch_index_constituents
from cnequity.datasets.industry_members.sw import (
    expand_sw_industry_as_of,
    fetch_sw_industry_intervals,
)
from cnequity.domain.canonical import dedupe_lazy_by_primary_key
from cnequity.domain.market_time import last_closed_session
from cnequity.orchestrator.outcomes import SourceUnavailableError
from cnequity.orchestrator.registry import register_step
from cnequity.orchestrator.source_gaps import record_source_gap
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.run_scope import backfill_of
from cnequity.steps.common import BACKFILL_START, list_trading_dates
from cnequity.steps.http_common import (
    call_with_run_id,
    run_incremental_fetched,
    verify_raw_archive,
    write_fetched,
)

logger = logging.getLogger(__name__)

fetch_industry_members = eastmoney_reports.reader("industry_members")
fetch_sector_members = eastmoney_reports.reader("sector_members")

_INDUSTRY_HISTORY_START = date(2020, 1, 1)
_MIN_CNI_MEMBERS_PER_INDEX = 50
_MIN_DAILY_INDEX_MEMBERS_PER_INDEX = 50
_MIN_DAILY_INDUSTRY_MEMBER_SYMBOLS = 1000
_MIN_DAILY_SECTOR_MEMBER_ROWS = 10_000
_MIN_DAILY_SECTOR_CODES = 50
_MIN_DAILY_INDUSTRY_CODES = 50


def _month_end_trading_days(config: Config, start: date, end: date) -> list[date]:
    """Last trading day of each calendar month in [start, end] that has closed.

    The calendar is read to the end of ``end``'s month, so an unfinished month
    contributes nothing: reading only to ``end`` made its last session so far
    a "month end", and a backfill run on a Sunday wrote a snapshot dated the
    next (unopened) session. Nothing after the last closed session counts.
    """
    closed = last_closed_session()
    cap = min(end, closed) if closed else end
    if cap < start:
        return []
    month_last = date(cap.year, cap.month, monthrange(cap.year, cap.month)[1])
    days = list_trading_dates(config, start, month_last)
    by_month: dict[tuple[int, int], date] = {}
    for d in days:
        by_month[(d.year, d.month)] = d
    return [by_month[k] for k in sorted(by_month) if by_month[k] <= cap]


def _existing_as_of_dates(
    config: Config,
    dataset: str,
    *,
    required_index_symbols: tuple[str, ...] | None = None,
    min_members_per_index: int | None = None,
) -> set[date]:
    from cnequity.query.parquet_scan import has_dataset, scan_dataset

    if not has_dataset(config, dataset):
        return set()
    scan = scan_dataset(config, dataset)
    if required_index_symbols is not None:
        grouped = (
            scan.filter(pl.col("index_symbol").is_in(list(required_index_symbols)))
            .group_by("as_of_date", "index_symbol")
            .agg(pl.col("symbol").n_unique().alias("_member_count"))
            .group_by("as_of_date")
            .agg(
                pl.col("index_symbol").n_unique().alias("_index_count"),
                pl.col("_member_count").min().alias("_min_member_count"),
            )
            .filter(pl.col("_index_count") >= len(required_index_symbols))
        )
        if min_members_per_index is not None:
            grouped = grouped.filter(pl.col("_min_member_count") >= min_members_per_index)
        return set(grouped.select("as_of_date").collect().get_column("as_of_date").to_list())
    return set(scan.select("as_of_date").unique().collect()["as_of_date"].to_list())


def _validate_daily_membership_snapshot(
    frame: pl.DataFrame,
    dataset: str,
    *,
    min_count: int,
    count_columns: list[str],
    min_unique_counts: dict[str, int] | None = None,
) -> pl.DataFrame:
    """Reject a non-empty but obviously truncated live membership snapshot.

    Both EastMoney membership endpoints are point-in-time snapshots.  A
    successful HTTP response is not evidence that pagination returned the full
    report, so letting any non-empty frame advance the snapshot watermark can
    permanently hide a partial universe.  The floors are deliberately applied
    after adapter de-duplication and count the dataset's natural membership
    key, not raw HTTP rows.
    """
    if frame.is_empty():
        return frame
    min_unique_counts = min_unique_counts or {}
    required_columns = {*count_columns, *min_unique_counts}
    missing = sorted(required_columns - set(frame.columns))
    if missing:
        raise RuntimeError(
            f"{dataset}: membership snapshot is missing required column(s): " + ", ".join(missing)
        )
    member_count = frame.unique(subset=count_columns).height
    thin_dimensions = {
        column: int(frame.get_column(column).drop_nulls().n_unique())
        for column in min_unique_counts
        if frame.get_column(column).drop_nulls().n_unique() < min_unique_counts[column]
    }
    if member_count < min_count or thin_dimensions:
        details = [f"{member_count} unique membership row(s)"]
        details.extend(
            f"{column}={count} (minimum {min_unique_counts[column]})"
            for column, count in sorted(thin_dimensions.items())
        )
        record_source_gap(
            dataset,
            f"{dataset}: incomplete daily snapshot; expected at least {min_count} "
            + ", ".join(details),
            frame=frame,
        )
    return frame


@register_step("sector_members", group="capital", depends_on=["instruments"])
def step_sector_members(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    if not config.sources.get("eastmoney", True):
        raise SourceUnavailableError("sector_members: eastmoney source disabled in config")

    def _fetch(d: date) -> pl.DataFrame:
        return _validate_daily_membership_snapshot(
            call_with_run_id(
                fetch_sector_members,
                d,
                pipeline_config=config,
                dataset="sector_members",
                run_id=run_id,
                config=config,
            ),
            "sector_members",
            min_count=_MIN_DAILY_SECTOR_MEMBER_ROWS,
            count_columns=["symbol", "sector_code", "as_of_date"],
            min_unique_counts={"sector_code": _MIN_DAILY_SECTOR_CODES},
        )

    return run_incremental_fetched(
        config,
        trade_date,
        run_id,
        "sector_members",
        _fetch,
        source="eastmoney",
        date_col="as_of_date",
        raw_archive_evidence_factory=lambda: verify_raw_archive(
            config,
            "sector_members",
            run_id,
            source="eastmoney",
            request_scope=f"snapshot:{trade_date.isoformat()}",
        ),
    )


@register_step("index_constituents", group="fundamentals", depends_on=["instruments"])
def step_index_constituents(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    """Each tracked index's membership for the session, from its publisher.

    CSI's constituent and close-weight files for the CSI indices, CNI's
    adjustment spells and weight book for the CNI ones
    (``datasets/index_constituents/index_snapshots.fetch_official_books``). Measured
    2026-10-27: the official books matched EastMoney exactly for four of the
    five indices; for the SSE Composite, EastMoney omitted the 40 B shares and
    two year-old listings and still carried three ST stocks the index had
    dropped. EastMoney is fetched once: as the backup for an index whose
    publisher cannot be read, and as a peer snapshot the audit compares against
    the official book (``index_constituents_peer``). One index-date is written
    from one source only.
    """
    if backfill_of(config).active:
        return _backfill_index_constituents(config, trade_date, run_id)

    import httpx

    from cnequity.datasets.index_constituents.index_snapshots import (
        INDEX_COUNTS,
        fetch_official_books,
    )
    from cnequity.domain.schemas import data_version_for, with_provenance
    from cnequity.storage.source_snapshots import SnapshotStore

    weight_books: list[pl.DataFrame] = []
    findings: list[dict] = []

    def _fetch(d: date) -> pl.DataFrame:
        earlier = list_trading_dates(config, date.fromordinal(d.toordinal() - 20), d)
        previous = next((day for day in reversed(earlier) if day < d), None)
        official: list[pl.DataFrame] = []
        failed: dict[str, str] = {}
        with httpx.Client(timeout=60, follow_redirects=True) as client:
            for index_symbol in INDEX_COUNTS:
                lane = "cni" if index_symbol.endswith(".SZ") else "exchange"
                if not config.sources.get(lane, True):
                    failed[index_symbol] = f"{lane} source disabled"
                    continue
                try:
                    members, weights = fetch_official_books(
                        index_symbol, d, previous, client=client, config=config
                    )
                except (httpx.HTTPError, OSError, ValueError, RuntimeError) as exc:
                    failed[index_symbol] = str(exc)[:200]
                    continue
                official.append(members)
                weight_books.extend(weights)

        vendor = pl.DataFrame()
        if config.sources.get("eastmoney", True):
            try:
                vendor = fetch_index_constituents(d, config=config)
            except (httpx.HTTPError, OSError, RuntimeError) as exc:
                logger.warning("index_constituents: EastMoney peer unavailable: %s", exc)
        if not vendor.is_empty():
            vendor = vendor.with_columns(pl.lit("eastmoney").alias("source"))
            SnapshotStore(config.meta_root).write(
                "index_constituents",
                with_provenance(
                    vendor, source="eastmoney", data_version=data_version_for("index_constituents")
                ),
                source="eastmoney",
                data_version=data_version_for("index_constituents"),
                run_id=run_id,
                batch_id="peer",
                trade_date=d,
            )
        backup = (
            vendor.filter(pl.col("index_symbol").is_in(list(failed)))
            if failed and not vendor.is_empty()
            else pl.DataFrame()
        )
        for index_symbol, reason in sorted(failed.items()):
            covered = not backup.is_empty() and index_symbol in set(backup["index_symbol"])
            findings.append(
                {
                    "dataset": "index_constituents",
                    "severity": "warning",
                    "check": "index_constituents_official_unavailable",
                    "index_symbol": index_symbol,
                    "message": (
                        f"{index_symbol}: publisher book unavailable ({reason}); "
                        + ("EastMoney used for this session" if covered else "no backup either")
                    ),
                }
            )
        frames = [*official, *([backup] if not backup.is_empty() else [])]
        if not frames:
            raise SourceUnavailableError(
                "index_constituents: no publisher book and no EastMoney backup for any index"
                + "".join(f"; {name}: {why}" for name, why in sorted(failed.items())[:1])
            )
        frame = pl.concat(frames, how="diagonal_relaxed")
        short = (
            frame.group_by("index_symbol")
            .agg(pl.col("symbol").n_unique().alias("_member_count"))
            .filter(pl.col("_member_count") < _MIN_DAILY_INDEX_MEMBERS_PER_INDEX)
        )
        if not short.is_empty():
            record_source_gap(
                "index_constituents",
                "index_constituents: incomplete daily snapshot ("
                + ", ".join(
                    f"{r['index_symbol']}={r['_member_count']}" for r in short.iter_rows(named=True)
                )
                + ")",
                frame=frame,
            )
        return frame

    result = run_incremental_fetched(
        config,
        trade_date,
        run_id,
        "index_constituents",
        _fetch,
        source="exchange",
        date_col="as_of_date",
    )
    # Weight books carry their own month-end date and are re-served every day
    # until the next one; stage a book only when the lake does not hold it.
    held = _held_weight_books(config)
    for book in weight_books:
        day = book["as_of_date"][0]
        if (book["index_symbol"][0], day) in held:
            continue
        write_fetched(
            config,
            run_id,
            "index_constituents",
            book,
            source=str(book["source"][0]),
            batch_id=f"weights-{book['index_symbol'][0]}-{day.isoformat()}",
        )
    if findings:
        context_updates = result.setdefault("context_updates", {})
        context_updates.setdefault("audit_findings", []).extend(findings)
        if result.get("status") in (None, "success"):
            result["status"] = "degraded"
    return result


def _held_weight_books(config: Config) -> set[tuple[str, date]]:
    """(index, date) pairs for which the lake already holds a weighted book."""

    if not has_dataset(config, "index_constituents"):
        return set()
    held = (
        scan_dataset(config, "index_constituents", partition_col="as_of_date")
        .filter(pl.col("weight").is_not_null())
        .select("index_symbol", "as_of_date")
        .unique()
        .collect()
    )
    return set(held.iter_rows())


def _backfill_index_constituents(config: Config, trade_date: date, run_id: str) -> dict:
    """CNI adjustment history → as_of snapshots for 399001/399006 (C2)."""
    start = backfill_of(config).start or date(2021, 12, 1)
    end = backfill_of(config).end or trade_date
    have = _existing_as_of_dates(
        config,
        "index_constituents",
        required_index_symbols=CNI_BACKFILL_INDICES,
        min_members_per_index=_MIN_CNI_MEMBERS_PER_INDEX,
    )
    # Prefer rebalance-month ends so as_of aligns with CNI spell boundaries.
    todo = [
        d for d in _month_end_trading_days(config, start, min(end, trade_date)) if d not in have
    ]
    if not todo:
        return {"rows_read": 0, "rows_written": 0, "note": "all CNI as_of months already present"}

    frames: list[pl.DataFrame] = []
    failed_indices: list[str] = []
    for index_symbol in CNI_BACKFILL_INDICES:
        try:
            adj = fetch_cni_index_adjustments(index_symbol, config=config)
        except TypeError as exc:
            # Keep narrow test/integration doubles written before the optional
            # config argument working without swallowing parser TypeErrors.
            if "unexpected keyword argument 'config'" not in str(exc):
                raise
            adj = fetch_cni_index_adjustments(index_symbol)
        if adj.is_empty():
            failed_indices.append(index_symbol)
            continue
        frames.append(expand_cni_constituents_as_of(adj, todo))

    if not frames:
        # Empty CNI workbooks are an unavailable-source/unsupported-coverage
        # condition, not a malformed dataframe. Keep the run retryable and
        # explain the scope without turning a source gap into a traceback.
        return {
            "rows_read": 0,
            "rows_written": 0,
            "status": "warning",
            "as_of_dates": 0,
            "note": "CNI returned no adjustment history",
            "context_updates": {
                "audit_findings": [
                    {
                        "dataset": "index_constituents",
                        "severity": "warning",
                        "check": "cni_index_backfill_incomplete",
                        "message": (
                            "CNI returned empty adjustment history for: "
                            + ", ".join(failed_indices)
                            + ". (CSI 000300/000905 still EM-daily only)"
                        ),
                        "failed_indices": failed_indices,
                        "thin_snapshots": [],
                    }
                ]
            },
        }
    df = pl.concat([f for f in frames if not f.is_empty()])
    if df.is_empty():
        raise SourceUnavailableError("index_constituents backfill: expansion produced 0 rows")

    # An adjustment workbook can parse successfully yet cover only a thin
    # slice of an index.  Writing that slice as a complete as-of snapshot is
    # worse than an explicit retry: ``_existing_as_of_dates`` would otherwise
    # see the date on disk and a later backfill could treat the partial index
    # as historical coverage.  Remove only incomplete index/date pairs so a
    # healthy index can still make progress while the manifest records the
    # affected scope for retry.
    unique = df.unique(subset=["index_symbol", "symbol", "as_of_date"])
    counts = unique.group_by("as_of_date", "index_symbol").len().rename({"len": "_member_count"})
    thin = counts.filter(pl.col("_member_count") < _MIN_CNI_MEMBERS_PER_INDEX)
    if not thin.is_empty():
        record_source_gap(
            "index_constituents", "CNI as-of snapshots below the minimum member count", frame=df
        )
    thin_details = [
        f"{row['index_symbol']}@{row['as_of_date']}={row['_member_count']}"
        for row in thin.sort(["as_of_date", "index_symbol"]).iter_rows(named=True)
    ]
    if df.is_empty():
        raise SourceUnavailableError(
            "index_constituents backfill: all CNI as-of snapshots were below the "
            f"minimum {_MIN_CNI_MEMBERS_PER_INDEX} unique members"
        )

    result = write_fetched(config, run_id, "index_constituents", df, source="cni")
    if failed_indices or thin_details:
        result["status"] = "warning"
        result.setdefault("context_updates", {})["audit_findings"] = [
            {
                "dataset": "index_constituents",
                "severity": "warning",
                "check": "cni_index_backfill_incomplete",
                "message": (
                    (
                        "CNI returned empty adjustment history for: "
                        + ", ".join(failed_indices)
                        + ". "
                        if failed_indices
                        else ""
                    )
                    + (
                        "CNI returned thin as-of snapshots: "
                        + ", ".join(thin_details[:8])
                        + (" (more omitted)" if len(thin_details) > 8 else "")
                        + ". "
                        if thin_details
                        else ""
                    )
                    + " (CSI 000300/000905 still EM-daily only)"
                ),
                "failed_indices": failed_indices,
                "thin_snapshots": thin_details,
            }
        ]
    result["as_of_dates"] = len(todo)
    return result


@register_step("industry_members", group="fundamentals", depends_on=["instruments"])
def step_industry_members(config: Config, trade_date: date, run_id: str, context: dict) -> dict:
    if backfill_of(config).active:
        return _backfill_industry_members(config, trade_date, run_id)
    if not config.sources.get("eastmoney", True):
        raise SourceUnavailableError("industry_members: eastmoney source disabled in config")

    def _fetch(d: date) -> pl.DataFrame:
        return _validate_daily_membership_snapshot(
            call_with_run_id(
                fetch_industry_members,
                d,
                pipeline_config=config,
                dataset="industry_members",
                run_id=run_id,
                config=config,
            ),
            "industry_members",
            min_count=_MIN_DAILY_INDUSTRY_MEMBER_SYMBOLS,
            count_columns=["symbol", "classification_system", "as_of_date"],
            min_unique_counts={"industry_code": _MIN_DAILY_INDUSTRY_CODES},
        )

    return run_incremental_fetched(
        config,
        trade_date,
        run_id,
        "industry_members",
        _fetch,
        source="eastmoney",
        date_col="as_of_date",
        raw_archive_evidence_factory=lambda: verify_raw_archive(
            config,
            "industry_members",
            run_id,
            source="eastmoney",
            request_scope=f"snapshot:{trade_date.isoformat()}",
        ),
    )


def _backfill_industry_members(config: Config, trade_date: date, run_id: str) -> dict:
    """Shenwan classification intervals → monthly as_of snapshots from 2020 (C2)."""
    start = backfill_of(config).start or max(BACKFILL_START, _INDUSTRY_HISTORY_START)
    end = backfill_of(config).end or trade_date
    have = _existing_as_of_dates(config, "industry_members")
    # Skip eastmoney daily snapshots already in lake when choosing SW months —
    # SW rows use classification_system=sw and share as_of_date partitions, so
    # only skip dates that already contain sw rows.
    # A thin snapshot is not safe to expose as a complete as-of universe. Drop
    # it before staging so a query between retries cannot silently consume a
    # partial month; the next backfill will retry it because it is absent from
    # ``_existing_sw_as_of_dates(min_rows=1000)``.
    sw_have = _existing_sw_as_of_dates(config, min_rows=1000)
    todo = [
        d for d in _month_end_trading_days(config, start, min(end, trade_date)) if d not in sw_have
    ]
    if not todo:
        return {
            "rows_read": 0,
            "rows_written": 0,
            "note": "all Shenwan monthly as_of dates already present",
            "eastmoney_as_of_dates": len(have),
        }

    try:
        intervals = fetch_sw_industry_intervals(config=config)
    except TypeError as exc:
        # Backwards-compatible with small injected fetchers that predate the
        # optional config argument; real adapter calls remain rate-limited.
        if "unexpected keyword argument 'config'" not in str(exc):
            raise
        intervals = fetch_sw_industry_intervals()
    df = expand_sw_industry_as_of(intervals, todo, _delist_dates(config))
    df = _drop_never_listed(config, df)
    if df.is_empty():
        raise SourceUnavailableError("industry_members backfill: Shenwan expansion produced 0 rows")
    # A month with far fewer names than typical means the XLS window does not
    # reach that as_of. Treat both that case and a completely missing requested
    # month as incomplete rather than letting a non-empty response look like a
    # successful full history sweep.
    unique = df.unique(subset=["symbol", "classification_system", "as_of_date"], keep="last")
    counts = unique.group_by("as_of_date").len().sort("as_of_date")
    thin = counts.filter(pl.col("len") < 1000)
    observed_dates = set(counts["as_of_date"].to_list())
    missing_dates = sorted(set(todo) - observed_dates)
    thin_dates = set(thin["as_of_date"].to_list())
    incomplete_dates = set(missing_dates) | thin_dates
    if incomplete_dates:
        record_source_gap(
            "industry_members",
            "Shenwan as-of snapshots missing or below the minimum member count",
            dates=incomplete_dates,
        )
    if df.is_empty():
        raise SourceUnavailableError(
            "industry_members backfill: all requested Shenwan as-of snapshots were "
            f"missing or below the minimum {_MIN_DAILY_INDUSTRY_MEMBER_SYMBOLS} "
            "unique members"
        )
    result = write_fetched(config, run_id, "industry_members", df, source="sw")
    result["as_of_dates"] = df["as_of_date"].n_unique()
    if missing_dates or thin.height:
        result["status"] = "warning"
        result.setdefault("context_updates", {})["audit_findings"] = [
            {
                "dataset": "industry_members",
                "severity": "warning",
                "check": "sw_industry_thin_months",
                "message": (
                    (
                        f"{len(missing_dates)} requested month(s) returned no Shenwan members "
                        f"(sample {missing_dates[:3]})"
                        if missing_dates
                        else ""
                    )
                    + (
                        ("; " if missing_dates else "")
                        + f"{thin.height} month(s) have <{_MIN_DAILY_INDUSTRY_MEMBER_SYMBOLS} "
                        f"Shenwan members (sample {thin['as_of_date'].head(3).to_list()})"
                        if thin.height
                        else ""
                    )
                ),
                "missing_as_of_dates": [d.isoformat() for d in missing_dates],
                "thin_as_of_dates": [d.isoformat() for d in sorted(thin_dates)],
            }
        ]
    return result


def _drop_never_listed(config: Config, df: pl.DataFrame) -> pl.DataFrame:
    """Drop Shenwan classes of securities the lake has no record of ever listing."""
    from cnequity.storage.never_listed import never_listed, record_never_listed

    # Without a security master there is no evidence either way.
    if df.is_empty() or not has_dataset(config, "instruments"):
        return df
    gone = never_listed(config, df["symbol"].unique().to_list())
    if not gone:
        return df
    hits = df.filter(pl.col("symbol").is_in(sorted(gone)))
    record_never_listed(
        config,
        hits.group_by("symbol").agg(
            pl.col("as_of_date").min().alias("first_class_date"),
            pl.col("industry_code").sort_by("as_of_date").last(),
        ),
    )
    return df.filter(~pl.col("symbol").is_in(sorted(gone)))


def _delist_dates(config: Config) -> pl.DataFrame | None:
    from cnequity.query.reader import ReaderError, load

    try:
        inst = load("instruments", config=config)
    except ReaderError:
        return None
    return inst.filter(pl.col("delist_date").is_not_null()).select("symbol", "delist_date")


def _existing_sw_as_of_dates(config: Config, *, min_rows: int | None = None) -> set[date]:

    if not has_dataset(config, "industry_members"):
        return set()
    scan = dedupe_lazy_by_primary_key(
        scan_dataset(config, "industry_members").filter(pl.col("classification_system") == "sw"),
        "industry_members",
    )
    if min_rows is not None:
        return set(
            scan.group_by("as_of_date")
            .len()
            .filter(pl.col("len") >= min_rows)
            .select("as_of_date")
            .collect()
            .get_column("as_of_date")
            .to_list()
        )
    return set(scan.select("as_of_date").unique().collect().get_column("as_of_date").to_list())
