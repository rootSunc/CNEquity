"""The tools an agent gets, and what they return.

Six tools rather than one per dataset. An agent picks from a flat list on every
turn, so 39 dataset tools would spend most of the context window on names it
will not call and still leave it guessing which one answers the question. These
are cut by *question shape* instead — describe, resolve, read bars, read
fundamentals, read anything else, aggregate — and the dataset becomes an
argument.

Everything here is a plain function over a ``Config``: no protocol types, no
stdio. ``protocol.py`` is what turns them into JSON-RPC, and the tests exercise
this module directly.

**Row payloads are columnar** (``columns`` + ``rows``) rather than a list of
objects. The same 200 rows cost roughly a third as many tokens, which is the
difference between an agent reading a quarter of results and reading all of it.

**Provenance is summarised, not repeated.** Every curated row carries
``source`` / ``data_version`` / ``fetched_at``; emitting them per row would
roughly triple a bar payload to restate the same three values 200 times. The
response reports the distinct sources instead, so "where did this come from"
stays answerable without paying for it on every row.
"""

from __future__ import annotations

import math
import os
from datetime import date, datetime
from typing import Any

import polars as pl

from cnequity.config import Config
from cnequity.config.resources import resources_for
from cnequity.domain.datasets import DATASETS, RESAMPLED_MINUTE_DATASETS, TIER_LABELS
from cnequity.domain.universe_profiles import profile_for_legacy_universe
from cnequity.mcp_server import live
from cnequity.query.read_budget import SYMBOL_SCAN_EXEMPT, oversized_read
from cnequity.query.reader import ReaderError, load
from cnequity.query.universe import UniverseCoverageError

# What a tool returns before the caller says otherwise. Low enough that a
# careless call cannot blow the context window, and every truncated response
# says so explicitly (see `_frame_payload`) rather than looking complete.
DEFAULT_LIMIT = 200
MAX_LIMIT = 2000

# Per-row provenance, folded into a summary instead of repeated. Kept as a tuple
# rather than read from the schema because these three are the contract every
# curated dataset shares (docs/zh/datasets/catalog.md), not an accident of one.
PROVENANCE_COLS = ("source", "data_version", "fetched_at")

# The 15m/30m/60m datasets exist only after a user runs `cne derive` for them.
#: Minute datasets ``include_now`` extends, and the frequency of their bars.
MINUTE_NOW = {"minute_bars": "1m", "minute_bars_5m": "5m"}
NOW_DATASETS = ("daily_bars", "index_bars", *MINUTE_NOW)
BAR_DATASETS = (
    "daily_bars",
    "index_bars",
    "minute_bars",
    "minute_bars_5m",
    *RESAMPLED_MINUTE_DATASETS,
)


class ToolError(ValueError):
    """A bad call, phrased for the agent that made it.

    Raised instead of letting a ``ReaderError`` or a polars exception through:
    the agent's next move depends on being told *which argument* to change, and
    a stack trace tells it to give up instead.
    """


def _scalar(value: Any) -> Any:
    # Strict JSON has no NaN or Infinity; json.dumps would emit bare tokens.
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return value


def _frame_payload(
    df: pl.DataFrame,
    *,
    limit: int,
    offset: int = 0,
    include_provenance: bool = False,
    total: int | None = None,
) -> dict:
    """Columnar page over *df*, with the honest total beside it.

    ``truncated`` is not decoration. An agent that receives 200 of 4,300 rows
    and is told only about the 200 will average them and report the number as
    the market's. The total and the flag are what let it choose ``run_sql``
    instead.

    *total*, when given, says *df* is already the page — the producer applied
    the offset and limit itself so the full result never had to be held in
    memory — and *total* is the full result's row count. ``sources`` then
    describes the returned page, not the whole result.
    """
    if total is None:
        total = df.height
        start = offset
    else:
        start = 0
    sources = sorted(set(df["source"].to_list())) if "source" in df.columns else []
    if not include_provenance:
        df = df.drop([c for c in PROVENANCE_COLS if c in df.columns])

    page = df.slice(start, limit)
    payload: dict[str, Any] = {
        "columns": page.columns,
        "rows": [[_scalar(v) for v in row] for row in page.iter_rows()],
        "returned": page.height,
        "total": total,
        "offset": offset,
        "truncated": offset + page.height < total,
    }
    if sources:
        payload["sources"] = sources
    if payload["truncated"]:
        payload["note"] = (
            f"{total} rows matched, {page.height} returned. Raise `limit`, page with "
            "`offset`, or use `run_sql` — do not treat this page as the full result."
        )
    return payload


def _clamp_limit(limit: int | None) -> int:
    if limit is None:
        return DEFAULT_LIMIT
    try:
        value = int(limit)
    except (TypeError, ValueError) as exc:
        raise ToolError(f"limit must be an integer, got {limit!r}") from exc
    return max(1, min(value, MAX_LIMIT))


def _symbols(value: Any) -> list[str] | None:
    if value in (None, [], ""):
        return None
    if isinstance(value, str):
        # Agents hand back a comma string about as often as a list, and failing
        # on it teaches nothing — the intent is unambiguous either way.
        value = [part.strip() for part in value.split(",")]
    if not isinstance(value, list):
        raise ToolError(f"symbols must be a list of strings, got {type(value).__name__}")
    return [str(s).strip() for s in value if str(s).strip()]


class LakeEmpty(ToolError):
    """The lake holds nothing for this dataset — distinct from a bad argument.

    Only this case may fall through to a live fetch. A malformed `as_of` or an
    unknown symbol must keep failing, or live mode would turn every mistake into
    a plausible answer from a different source.
    """


def _read(
    config: Config, dataset: str, *, receipt_sink: dict | None = None, **kwargs: Any
) -> pl.DataFrame:
    # config is threaded through explicitly rather than left to load()'s
    # auto-detection: the server already resolved its lake once at start-up,
    # and re-resolving per call could pick a different one if the working
    # directory or CNE_CONFIG differs. Getting that wrong reads a different
    # lake and answers confidently from it.
    try:
        if receipt_sink is not None:
            from cnequity.query import load_with_receipt

            result = load_with_receipt(dataset, config=config, **kwargs)
            receipt_sink.update(result.receipt)
            return result.frame
        return load(dataset, config=config, **kwargs)
    except (ReaderError, UniverseCoverageError) as exc:
        if "no parquet data" in str(exc):
            raise LakeEmpty(str(exc)) from exc
        raise ToolError(str(exc)) from exc


def _lake_has_data(config: Config) -> bool:
    """Whether any dataset has published rows."""
    from cnequity.query.parquet_scan import has_dataset

    return any(has_dataset(config, name) for name in DATASETS)


def _live_only(config: Config, tool: str, reason: str) -> None:
    """Refuse a tool that live mode cannot serve honestly, and say why.

    Silence or an empty result would read as "this did not happen"; the agent
    has to know the difference between no data and no lake.
    """
    raise ToolError(
        f"{tool} needs a lake — {reason} "
        f"Live mode serves only {' and '.join(live.SUPPORTED)}. "
        "Build one with `cne init` (or `cne init --profile demo` for a 5-stock demo lake)."
    )


# ---------------------------------------------------------------------------
# describe_lake


# The rules a correct answer depends on, stated once per session rather than
# hoped for. An agent that has not been told prices are stored unadjusted will
# read `close` across a 10-for-1 split and report a 90% crash; one that has not
# been told which datasets are snapshot-only will read three days of `fund_flow`
# as a trend. Both are confident, both are wrong, and neither is visible in the
# column names — so they go in the one tool every session starts with.
_CONTRACT = [
    "Prices in `daily_bars` / `minute_bars*` are UNADJUSTED as stored. Pass "
    "adjust='hfq' (or 'qfq') to any bar query that compares prices across time, "
    "or a split will read as a crash. Returned adj_* columns carry "
    "`adj_is_exact` — false means no factor was found and 1.0 was used.",
    "`financial_statement_items` is point-in-time: `as_of` is required and "
    "filters on announce_date, so a backtest sees only what was public then. "
    "Restatements are kept as separate vintages, not overwritten.",
    "history_mode='snapshot_only' means the source serves today's page and "
    "nothing else. Rows accumulate one day at a time from when this lake "
    "started collecting; there is no honest deeper history and no backfill for "
    "it. Do not present such a series as if it reached back further.",
    "history_horizon_days, when set, is the vendor's retention, not this "
    "lake's backlog: an earlier window returns nothing and cannot be filled.",
    "universe='all_a' drops unlisted/delisted names per day and ST/suspended "
    "ones where trading_status covers that day. `all_a_sh_sz` is the explicit "
    "SH/SZ-only subset for research that excludes BJ. Without a universe, a "
    "cross-sectional screen includes names that were not tradable.",
    "coverage_start is where THIS lake's data begins, which is usually later "
    "than the source's history. An empty result inside coverage is a real gap; "
    "outside it just means nothing was backfilled that far.",
]


def describe_lake(config: Config, *, include_empty: bool = False) -> dict:
    """The map an agent needs before its first query: what is here, how far back, and the口径."""
    from cnequity.query.reader import list_datasets

    catalog = list_datasets(config=config)
    rows = []
    for row in catalog.iter_rows(named=True):
        if not include_empty and not row["has_data"]:
            continue
        spec = DATASETS.get(row["dataset"])
        entry = {
            "dataset": row["dataset"],
            "tier": spec.tier if spec else None,
            "tier_label": TIER_LABELS.get(spec.tier) if spec else None,
            "date_col": row["date_col"],
            "history_mode": row["history_mode"],
            "history_horizon_days": row["history_horizon_days"],
            "pit": row["pit"],
            "coverage_start": _scalar(row["coverage_start"]),
            "coverage_end": _scalar(row["coverage_end"]),
            "watermark": _scalar(row["watermark"]),
            "has_data": row["has_data"],
        }
        if row["state_error"]:
            # The watermark above is unknown, not absent.
            entry["state_error"] = row["state_error"]
        rows.append(entry)

    populated = [r for r in rows if r["has_data"]]
    contract = list(_CONTRACT)
    if live.enabled(config):
        # Stated first, because it changes how every other line should be read.
        contract.insert(
            0,
            "LIVE MODE IS ON. Where this lake holds nothing, resolve_symbol and "
            "unadjusted daily_bars are fetched from the vendor on demand and NOT "
            "stored; those responses carry origin='live' and a warning. Every "
            "other tool refuses rather than answering from a source that cannot "
            "honour adjustment, universe or point-in-time. A lake is what makes "
            "the rest of this contract true.",
        )
    from cnequity.services.readiness import latest

    return {
        "data_root": str(config.data_root),
        "live_mode": live.enabled(config),
        # The last `cne status --gate` / `cne check` verdict and when it was
        # judged: usable, failing (a repair) or unproven (a setup problem).
        "readiness": latest(config),
        "contract": contract,
        "datasets": rows,
        "summary": {
            "with_data": len(populated),
            "registered": len(DATASETS),
            "snapshot_only": sorted(
                r["dataset"] for r in populated if r["history_mode"] == "snapshot_only"
            ),
            "point_in_time": sorted(r["dataset"] for r in populated if r["pit"]),
        },
    }


# ---------------------------------------------------------------------------
# resolve_symbol


def resolve_symbol(config: Config, *, query: str, limit: int | None = None) -> dict:
    """Name or partial code to a lake symbol.

    An agent is asked about 茅台, not about 600519.SH, and a guessed suffix is
    a silently empty result rather than an error. Delisted names are returned
    too, flagged — they are exactly what a survivorship-aware question is
    about, and dropping them here would quietly reintroduce the bias the lake
    exists to remove.
    """
    text = str(query or "").strip()
    if not text:
        raise ToolError("query must be a non-empty name fragment or code")
    limit = _clamp_limit(limit)

    origin = "lake"
    try:
        df = _read(config, "instruments")
    except LakeEmpty:
        if not live.enabled(config):
            raise
        origin = "live"
        df = live.instruments(config)
    code = text.split(".")[0].upper()
    matched = df.filter(
        pl.col("symbol").str.to_uppercase().str.starts_with(code)
        | pl.col("name").fill_null("").str.contains(text, literal=True)
    )
    # Live names first: a query matching both a listed stock and its delisted
    # predecessor should lead with the one that trades today. Guarded like the
    # projection below, because a live security master is a current roster and
    # a vendor that omits the column should degrade to plain code order rather
    # than fail the lookup.
    order = [pl.col("symbol")]
    if "delist_date" in matched.columns:
        order.insert(0, pl.col("delist_date").is_not_null())
    matched = matched.sort(order)
    out = matched.select(
        [
            c
            for c in ("symbol", "name", "exchange", "asset_type", "list_date", "delist_date")
            if c in matched.columns
        ]
    )
    payload = _frame_payload(out, limit=limit)
    payload["query"] = text
    payload["origin"] = origin
    if origin == "live":
        payload["warning"] = (
            live.LIVE_WARNING + " The current security master has no delisted "
            "names in it at all, so a delisted code will simply not be found."
        )
    if payload["total"] == 0:
        payload["note"] = (
            f"No instrument matches {text!r}. Symbols are '<code>.<EX>' "
            "(600519.SH, 000001.SZ, 920982.BJ). Beijing exchange codes were "
            "renumbered to 920xxx — an old 43x/83x/87x code will not match."
        )
    return payload


# ---------------------------------------------------------------------------
# query_bars


def query_bars(
    config: Config,
    *,
    dataset: str = "daily_bars",
    symbols: Any = None,
    start: str | None = None,
    end: str | None = None,
    adjust: str | None = None,
    universe: str | None = None,
    limit: int | None = None,
    offset: int = 0,
    include_provenance: bool = False,
    include_now: bool = False,
) -> dict:
    """Price bars with the adjustment and universe contract applied.

    Separate from ``query_dataset`` because ``adjust`` and ``universe`` are the
    whole point: they are the two arguments whose absence produces a plausible
    wrong answer rather than an error.
    """
    if dataset not in BAR_DATASETS:
        raise ToolError(
            f"query_bars handles {', '.join(BAR_DATASETS)}; for {dataset!r} use query_dataset"
        )
    if adjust not in (None, "qfq", "hfq", "total_return"):
        raise ToolError(f"adjust must be 'qfq', 'hfq', 'total_return' or omitted, got {adjust!r}")
    if universe not in (None, "all_a", "all_a_sh_sz"):
        raise ToolError(f"universe must be 'all_a', 'all_a_sh_sz' or omitted, got {universe!r}")
    if include_now:
        if dataset not in NOW_DATASETS:
            raise ToolError(f"include_now adds today's session to {', '.join(NOW_DATASETS)} only")
        if universe:
            raise ToolError(
                "include_now cannot honour universe: today's trading_status is not "
                "known until the lake updates. Drop one of the two."
            )
        if not _symbols(symbols):
            raise ToolError("include_now needs symbols: it fetches one quote per symbol")

    origin = "lake"
    read_receipt = {}
    try:
        df = _read(
            config,
            dataset,
            receipt_sink=read_receipt if adjust else None,
            start=start,
            end=end,
            symbols=_symbols(symbols),
            adjust=adjust,
            profile=profile_for_legacy_universe(universe).name if universe else None,
            # MCP is an agent-facing research surface: opting into all-A must
            # fail closed when the lake cannot prove historical ST coverage.
            # The Python API keeps its permissive default for exploratory use.
            strict_universe=universe is not None,
        )
    except LakeEmpty:
        if not live.enabled(config):
            raise
        if dataset != "daily_bars":
            _live_only(config, dataset, "the quote protocol serves daily bars here.")
        if adjust or universe:
            raise ToolError(
                f"live mode cannot honour {'adjust' if adjust else 'universe'}: "
                "adjustment factors and trading_status are datasets this lake "
                "derives, not fields on a vendor's bar. Drop the argument to get "
                "raw prices, or build a lake — an unadjusted series across a "
                "split is wrong in a way the numbers do not show."
            ) from None
        origin = "live"
        try:
            df = live.daily_bars(
                config, symbols=_live_symbols(_symbols(symbols)), start=start, end=end
            )
        except live.LiveUnavailable as exc:
            raise ToolError(str(exc)) from exc
    now_rows = 0
    if include_now and origin == "lake":
        df, now_rows = _with_now(config, df, symbols, adjust=adjust, end=end, dataset=dataset)
    payload = _frame_payload(
        df, limit=_clamp_limit(limit), offset=offset, include_provenance=include_provenance
    )
    payload["dataset"] = dataset
    payload["adjust"] = adjust
    payload["universe"] = universe
    payload["origin"] = origin
    if "adjustment" in read_receipt:
        payload["adjustment"] = read_receipt["adjustment"]
    if origin == "live":
        payload["warning"] = live.LIVE_WARNING
        return payload
    if now_rows:
        payload["realtime_rows"] = now_rows
        payload["realtime_note"] = (
            f"{now_rows} row(s) with origin='realtime' are today's session so far. "
            + (
                "Built from the live quote: close is the latest price, volume and "
                "amount are running totals."
                if dataset in ("daily_bars", "index_bars")
                else "TDX's minute bars, the source the lake's are written from; the "
                "last may still be forming."
            )
            + " The lake replaces them after the close."
        )
    if adjust is None and not df.is_empty():
        payload["warning"] = (
            "Unadjusted prices. Any comparison across an ex-dividend or split "
            "date is wrong without adjust='hfq' or 'qfq'."
        )
    elif adjust and "adj_is_exact" in df.columns:
        inexact = int(df.filter(~pl.col("adj_is_exact")).height)
        if inexact:
            payload["warning"] = (
                f"{inexact} of {df.height} rows had no adjustment factor and use "
                "1.0 (adj_is_exact=false). Treat those prices as unadjusted."
            )
    return payload


def _live_symbols(symbols: list[str] | None) -> list[str] | None:
    from cnequity.domain.symbols import lake_symbols

    try:
        return lake_symbols(symbols) if symbols else symbols
    except ValueError as exc:
        raise ToolError(str(exc)) from None


def _with_now(
    config: Config, df, symbols: Any, *, adjust: str | None, end: str | None, dataset: str
):
    """*df* plus each symbol's live session bars (``origin`` marks which is which)."""
    from cnequity.mcp_server.realtime import _client
    from cnequity.realtime.bars import _day, with_minutes_now
    from cnequity.realtime.bars import _with_now as with_daily_now
    from equitylake_core.realtime import RealtimeUnavailable, UnknownSymbol

    client = _client(config)
    try:
        resolved = list(dict.fromkeys(client._market.resolve(_symbols(symbols) or [])))
        marked = df.with_columns(origin=pl.lit("lake"))
        if dataset in MINUTE_NOW:
            out = with_minutes_now(
                client, marked, resolved, MINUTE_NOW[dataset], adjust=adjust, end=_day(end)
            )
        else:
            out = with_daily_now(client, marked, resolved, adjust=adjust, end=_day(end))
    except (RealtimeUnavailable, UnknownSymbol) as exc:
        raise ToolError(f"include_now: no live quote ({exc})") from exc
    if out.height:
        order = "bar_time" if dataset in MINUTE_NOW else "trade_date"
        out = out.sort("symbol", order, maintain_order=True)
    return out, out.height - marked.height


# ---------------------------------------------------------------------------
# query_fundamentals


def query_fundamentals(
    config: Config,
    *,
    as_of: str | None = None,
    symbols: Any = None,
    items: Any = None,
    all_vintages: bool = False,
    pit_mode: str = "best_effort",
    limit: int | None = None,
    offset: int = 0,
) -> dict:
    """Point-in-time financial statement items as known on *as_of*.

    ``as_of`` has no default on purpose. Defaulting it to today would answer
    every historical question with today's knowledge — the exact look-ahead this
    dataset is stored to prevent — and the agent would have no way to notice.

    ``pit_mode`` defaults to best-effort: a lake backfilled after the date being
    studied learned every figure later than its announcement, and strict mode
    returns none of them. Each row says which kind it is in ``pit_is_exact``.
    """
    if not as_of:
        raise ToolError(
            "as_of is required (YYYY-MM-DD): this dataset is point-in-time, and "
            "without a cutoff the answer would include figures announced after "
            "the date being studied. Use today's date for a current view."
        )
    if pit_mode not in ("strict", "best_effort"):
        raise ToolError(f"pit_mode must be 'strict' or 'best_effort', got {pit_mode!r}")
    query = {
        "as_of": as_of,
        "symbols": _symbols(symbols),
        "items": _symbols(items),
        "all_vintages": all_vintages,
    }
    try:
        df = _read(config, "financial_statement_items", pit_mode=pit_mode, **query)
    except LakeEmpty:
        if live.enabled(config):
            _live_only(
                config,
                "query_fundamentals",
                "a vendor returns today's view of a restated figure, so there is "
                "no honest as_of. Answering a 2018 question with 2026 knowledge "
                "is the exact look-ahead this dataset is stored to prevent.",
            )
        raise
    payload = _frame_payload(df, limit=_clamp_limit(limit), offset=offset)
    payload["origin"] = "lake"
    payload["as_of"] = as_of
    payload["pit_mode"] = pit_mode
    if "pit_is_exact" in df.columns:
        payload["exact_rows"] = int(df["pit_is_exact"].sum())
    payload["semantics"] = (
        "Every row was publicly announced on or before as_of; for a restated "
        "fact only the vintage current on that date is returned "
        "(all_vintages=true returns them all). pit_is_exact=false means the "
        "lake recorded the row after as_of, so a revision made between the "
        "announcement and the fetch may be folded into it."
    )
    if pit_mode == "strict" and df.is_empty():
        reconstructed = _read(
            config, "financial_statement_items", pit_mode="best_effort", **query
        ).height
        if reconstructed:
            payload["note"] = (
                f"strict mode returned nothing, but {reconstructed} row(s) were "
                "announced by as_of and recorded later by a backfill. Retry with "
                "pit_mode='best_effort' to see them, flagged pit_is_exact=false."
            )
    return payload


# ---------------------------------------------------------------------------
# query_dataset


def query_dataset(
    config: Config,
    *,
    dataset: str,
    start: str | None = None,
    end: str | None = None,
    symbols: Any = None,
    limit: int | None = None,
    offset: int = 0,
    include_provenance: bool = False,
) -> dict:
    """Read any registered dataset by date window and symbol.

    The escape hatch that keeps the tool list at six: fund flows, margin
    balances, dragon-tiger records, unlock schedules and everything else share
    one shape — filter by date, filter by symbol, page.
    """
    if dataset not in DATASETS:
        raise ToolError(
            f"unknown dataset {dataset!r} — call describe_lake for the list this lake holds"
        )
    spec = DATASETS[dataset]
    if spec.pit:
        raise ToolError(
            f"{dataset} is point-in-time; use query_fundamentals so an as_of cutoff is applied"
        )
    if dataset in BAR_DATASETS:
        raise ToolError(f"{dataset} is a bar dataset; use query_bars so adjustment is applied")

    symbol_list = _symbols(symbols)
    _refuse_oversized_read(config, dataset, start=start, end=end, symbols=symbol_list)
    try:
        df = _read(config, dataset, start=start, end=end, symbols=symbol_list)
    except LakeEmpty:
        if live.enabled(config):
            _live_only(
                config,
                dataset,
                "each of these comes from its own adapter with its own pagination "
                "and quality checks, and a live one-shot would be a different "
                "series wearing the same column names.",
            )
        raise
    payload = _frame_payload(
        df, limit=_clamp_limit(limit), offset=offset, include_provenance=include_provenance
    )
    payload["dataset"] = dataset
    payload["origin"] = "lake"
    payload["history_mode"] = _history_mode(dataset)
    if payload["history_mode"] == "snapshot_only":
        payload["warning"] = (
            f"{dataset} is snapshot-only: rows exist only for days this lake "
            "was running. Gaps are not missing data and the series does not "
            "reach back before collection started."
        )
    return payload


_SYMBOL_SCAN_EXEMPT = SYMBOL_SCAN_EXEMPT


def _parse_window_date(value: str | None) -> date | None:
    if value is None or value == "":
        return None
    return date.fromisoformat(str(value))


def _refuse_oversized_read(
    config: Config,
    dataset: str,
    *,
    start: str | None,
    end: str | None,
    symbols: list[str] | None,
) -> None:
    """Refuse, before reading, a selection too large to hold for one page.

    The refusal names the dataset's coverage and the newest window that fits,
    so the agent's next call can succeed instead of guessing.
    """
    try:
        start_d, end_d = _parse_window_date(start), _parse_window_date(end)
    except ValueError:
        return  # load() reports the bad date in its own words
    over = oversized_read(config, dataset, start=start_d, end=end_d, symbols=symbols)
    if over is None:
        return
    size = f"{over.selected_rows:,} rows"
    budget = f"{over.budget_rows:,} rows"
    hint = ""
    if over.covers:
        covers = f"{over.covers[0]}..{over.covers[1]}"
        if over.newest_over:
            hint = (
                f" It covers {covers}, and even its newest period ({over.newest_over}) "
                "is over the budget."
            )
        elif over.fits:
            hint = f" It covers {covers}; start={over.fits[0]} end={over.fits[1]} fits."
    raise ToolError(
        f"{dataset} would read {size} for this call (budget {budget}), and "
        "every row is held in memory before the page is cut." + hint + " Narrow it with "
        f"start/end, pass up to {_SYMBOL_SCAN_EXEMPT} symbols, or use run_sql, which "
        "pages inside DuckDB."
    )


def _history_mode(dataset: str) -> str:
    from cnequity.domain.datasets import history_mode_for

    return history_mode_for(DATASETS[dataset])


# ---------------------------------------------------------------------------
# run_sql


def _guard_sql(sql: str) -> str:
    """Accept exactly one read-only statement, using DuckDB's own parser.

    A regex on the string is not enough. This lake holds `news_headlines` and
    `flash_news_wire` — vendor text that an agent reads and that nobody here
    wrote — so the SQL reaching this function can be shaped by content the
    lake ingested. Parsing is what tells `SELECT ... -- ; DROP` apart from two
    statements, and it is the parser that will run the query anyway.

    The connection is opened read-only as well; this catches what read-only does
    not, notably `COPY ... TO`, which writes outside the database file.
    """
    from cnequity.query.views import single_select

    try:
        return single_select(sql)
    except ReaderError as exc:
        raise ToolError(str(exc)) from exc


def _configure_sql_connection(con: Any, config: Config) -> None:
    """Restrict the DuckDB connection used for agent-controlled SQL.

    ``read_only=True`` protects the DuckDB catalog, not the host filesystem:
    DuckDB SELECT table functions can still read local files or fetch remote
    resources.  The views created by :func:`views_connection` read only the
    directories :func:`view_read_roots` names — a lake's catalog data
    directory, or each dataset's folder when there is no catalog — so make
    those the sole allowed directories and disable all other external access
    before locking the settings. Nothing under ``meta`` is reachable, and on a
    lake neither are its ``curated/`` and ``derived/`` folders.
    """
    from cnequity.query.views import view_read_roots

    # A trailing separator keeps the prefix match from also admitting a
    # sibling such as ``daily_bars_adj`` beside ``daily_bars``.
    allowed = [os.path.join(str(path), "") for path in view_read_roots(config)]
    # This must be configured before enable_external_access is disabled.  Use
    # a bound list parameter so paths containing quotes cannot alter SQL.
    con.execute("SET allowed_directories = ?", [allowed])
    resources_for(config, "read").apply(con)
    con.execute("SET enable_external_access = false")
    con.execute("SET autoinstall_known_extensions = false")
    con.execute("SET autoload_known_extensions = false")
    con.execute("SET allow_community_extensions = false")

    # Prevent a query from re-enabling filesystem, extension, or network
    # capabilities after this function returns.
    con.execute("SET lock_configuration = true")


def run_sql(config: Config, *, sql: str, limit: int | None = None) -> dict:
    """One read-only DuckDB SELECT across every dataset in the lake.

    The tool the other five cannot replace: ranking, aggregation, and joins
    across datasets happen here rather than by paging rows into the agent's
    context and having it add them up. ``daily_bars_adj`` is a view with hfq_*
    and open-lake qfq_* columns already computed; for a bounded window use the
    ``daily_bars_qfq(start_date, end_date)`` or ``daily_bars_hfq(start_date,
    end_date)`` table macro, with ``symbols := [...]`` to read only those symbols;
    minute bars and trade_ticks have ``<dataset>_hfq``/``_qfq`` macros alike.
    """
    from cnequity.query.views import require_published_sql, views_connection

    text = _guard_sql(sql)
    limit = _clamp_limit(limit)
    if live.enabled(config) and not _lake_has_data(config):
        _live_only(
            config,
            "run_sql",
            "it queries the parquet on disk, and in live mode nothing is written there.",
        )

    from contextlib import closing

    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.lock import lake_read

    try:
        with lake_read(lake_root(config)), closing(views_connection(config)) as con:
            try:
                require_published_sql(config, text)
            except ReaderError as exc:
                raise ToolError(str(exc)) from exc
            _configure_sql_connection(con, config)
            relation = con.sql(text)
            # Only the page is materialised. Fetching the whole result and slicing
            # it afterwards let one `SELECT * FROM minute_bars` claim the entire
            # DuckDB memory limit and then copy it again into Polars, to return
            # 200 rows. The count runs as its own aggregate, which DuckDB can
            # answer with projection pushdown instead of carrying every column.
            df = pl.from_arrow(relation.limit(limit).to_arrow_table())
            # DuckDB 2 removed Relation.fetchone(): a relation keeps no result
            # between calls. limit(1).fetchall() is the replacement and still
            # works on 1.5, which is what Python 3.10 resolves.
            counted = relation.aggregate("count(*)").limit(1).fetchall()
            total = int(counted[0][0])
    except ToolError:
        raise
    except Exception as exc:  # noqa: BLE001 — surfaced as a fixable tool error
        raise ToolError(f"query failed: {exc}") from exc

    payload = _frame_payload(df, limit=limit, include_provenance=True, total=total)
    payload["sql"] = text
    return payload
