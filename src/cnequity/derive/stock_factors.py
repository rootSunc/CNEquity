"""Rebuild independently supported event corrections from original factors."""

from __future__ import annotations

import math
from datetime import date, timedelta

import polars as pl

from cnequity.derive.factor_cache import load_caches
from cnequity.domain.action_sessions import effective_session
from cnequity.query.parquet_scan import has_dataset, scan_dataset

SOURCE = "derived_stock_actions"
_SHARE_REFORM = (date(2005, 4, 29), date(2007, 12, 31))
# Share counts are exact, but per-holder rounding of consideration shares and
# terms quoted to a few decimals leave a small gap (000048.SZ: 1.332 vs 1.33).
_SHARE_RATIO_TOLERANCE = 0.005
_SHARE_CHANGE_BEFORE = timedelta(days=7)
_SHARE_CHANGE_AFTER = timedelta(days=3)
# A reference equal to the previous close says no ex-right happened. Early
# Tushare rows say so on sessions whose opening gap matches the terms (000419.SZ
# 1996-12-30, 10送10: 29.99 -> 14.90). There the open proves the step if it lands
# within this share of the step's log size.
_OPENING_GAP_SHARE = 0.4
_NO_TERMS = (0.0, 0.0, 0.0, 1.0)

#: Source of corporate_actions ``exchange_reference`` rows, the only rows it writes there.
EXCHANGE_REFERENCE_SOURCE = "tushare"


def preserve_pending_steps(series, published, events, source):
    """A partial rebuild must not retract previously published pending steps."""
    if series.is_empty() or published.is_empty() or "source" not in published.columns:
        return series
    pending = {
        date.fromisoformat(e["trade_date"]) for e in events if "reason" in e and e.get("trade_date")
    }
    if not pending:
        # Nothing pending, nothing to carry: skip the full-history join that
        # every symbol used to pay for on every daily derive.
        return series
    aligned = (
        series.sort("trade_date")
        .join_asof(
            published.select("trade_date", pl.col("factor").alias("_published"), "source").sort(
                "trade_date"
            ),
            on="trade_date",
            strategy="backward",
        )
        .with_columns(
            (pl.col("_published") / pl.col("_published").shift(1)).alias("_old_step"),
            (pl.col("factor") / pl.col("factor").shift(1)).alias("_new_step"),
        )
    )
    for row in aligned.filter(
        pl.col("trade_date").is_in(sorted(pending)) & (pl.col("source") == source)
    ).iter_rows(named=True):
        old, new = row["_old_step"], row["_new_step"]
        if old and new and math.isfinite(old / new) and old / new > 0:
            series = series.with_columns(
                pl.when(pl.col("trade_date") >= row["trade_date"])
                .then(pl.col("factor") * old / new)
                .otherwise(pl.col("factor"))
                .alias("factor")
            )
    return series


def _float_share_ratio(counts: dict[date, float], prior: date, day: date) -> float | None:
    """Float A-share growth across the share changes dated around *day*.

    A share-reform holder ends with exactly this many shares per share held,
    so it settles consideration terms that the two vendors read differently.
    The change is dated the registration day, usually the session before the
    shares list, but sometimes the day after the vendor's ex session
    (600213.SH: 2007-07-06 against 07-05). A long reform halt must not reach
    back to an unrelated change (its 2006-12-07 share transfer).
    """
    start = max(prior, day - _SHARE_CHANGE_BEFORE)
    end = day + _SHARE_CHANGE_AFTER
    before = [d for d in counts if d < start]
    inside = [d for d in counts if start <= d <= end]
    if not before or not inside:
        return None
    return counts[max(inside)] / counts[max(before)]


def _zero(value):
    return 0 if value is None else value


def _agrees(
    name: str, value: float, expected: float, tolerance: float, *, size: float | None = None
) -> bool:
    """Whether one piece of evidence fits the expected step.

    An opening gap is a market price, so it only has to land within a share of
    the step's size: *expected*'s own, or *size* when *expected* is no step.
    """
    if name.endswith("opening_gap"):
        span = abs(math.log(expected if size is None else size))
        return value > 0 and abs(math.log(value) - math.log(expected)) <= _OPENING_GAP_SHARE * span
    return abs(value / expected - 1.0) <= tolerance


def _read_references(group: dict, prices: dict, previous: dict, tolerance_bps: float) -> dict:
    """The terms' reference for a session, and its references that still count.

    Tushare's exchange reference and pre_close are dropped, and named, when
    they repeat the previous close although the terms imply a step and the open
    shows it. The share-reform window is left alone: there a flat price is real.
    """
    day = group["effective_session"]
    before = prices[previous[day]]["close"]
    cash = sum(_zero(v) for v in group["_dividend"])
    shares = sum(
        _zero(b) + _zero(t) + _zero(a)
        for b, t, a in zip(group["_bonus"], group["_transfer"], group["_allotment"], strict=True)
    )
    allot_cash = sum(_zero(v) for v in group["_allot_cash"])
    split = math.prod(1.0 if v is None else v for v in group["_split"])
    denominator = (1.0 + shares) * split
    by_terms = (before - cash + allot_cash) / denominator if denominator > 0 else 0
    refs, quote, flat_reference = group["refs"], prices[day].get("pre_close"), None
    opening = prices[day].get("open")
    if (
        before > 0
        and by_terms > 0
        and math.isfinite(by_terms)
        and abs(before / by_terms - 1.0) > tolerance_bps / 10_000 + 0.005 / by_terms
        and not any(_SHARE_REFORM[0] <= d <= _SHARE_REFORM[1] for d in [day, *group["ex_date"]])
        and opening
        and _agrees("opening_gap", before / opening, before / by_terms, 0.0)
    ):
        # Equal to the previous close within half a tick: the price quoted as is.
        def flat(price):
            return price is not None and abs(price - before) <= 0.005 + 1e-9

        if len(refs) == 1 and EXCHANGE_REFERENCE_SOURCE in group["sources"] and flat(refs[0]):
            flat_reference, refs = refs[0], []
        if prices[day].get("source") == EXCHANGE_REFERENCE_SOURCE and flat(quote):
            flat_reference, quote = quote, None
    return {
        "refs": refs,
        "quote": quote,
        "flat_reference": flat_reference,
        "denominator": denominator,
        "by_terms": by_terms,
        "step": before / by_terms if by_terms > 0 else 0.0,
        "terms": (cash, shares, allot_cash, split),
    }


def _event_groups(events: pl.DataFrame) -> list[dict]:
    """Each effective session's actions as plain lists, in first-seen order.

    One aggregation per symbol rather than several tiny Polars operations per
    event: a full history has dozens of events and the daily derive walks
    ~5,000 symbols. Values stay unsummed so the caller's arithmetic, and so
    every finding, is exactly what it was.
    """
    if events.is_empty():
        return []
    columns = ["ex_date", "_dividend", "_bonus", "_transfer", "_allotment", "_allot_cash", "_split"]
    aggregations = [pl.col(name) for name in columns] + [pl.len().alias("height")]
    if "_reference" in events.columns:
        aggregations.append(pl.col("_reference").drop_nulls().unique().alias("refs"))
    if "_term_sources" in events.columns:
        aggregations.append(
            pl.col("_term_sources").explode(empty_as_null=True).drop_nulls().alias("sources")
        )
    groups = events.group_by("effective_session", maintain_order=True).agg(aggregations)
    out = []
    for row in groups.iter_rows(named=True):
        row["refs"] = list(row.get("refs") or [])
        row["sources"] = set(row.get("sources") or [])
        out.append(row)
    return out


def stock_event_series(
    bars: pl.DataFrame,
    vendor: pl.DataFrame,
    terms: pl.DataFrame,
    peer: pl.DataFrame,
    *,
    tolerance_bps: float = 20.0,
    proofs: dict | None = None,
    share_counts: pl.DataFrame | None = None,
) -> tuple[pl.DataFrame, list[dict]]:
    """Correct an event only when terms and independent reference evidence fit.

    Market closes do not prove a step. Missing/ambiguous events remain visible
    and leave other events repairable. Always pass the unmodified vendor series.
    """
    if (
        vendor.is_empty()
        or vendor.filter(
            pl.col("factor").is_null() | ~pl.col("factor").is_finite() | (pl.col("factor") <= 0)
        ).height
    ):
        return vendor.clear(), [{"reason": "original vendor factors missing or invalid"}]
    series = (
        bars.select("trade_date")
        .sort("trade_date")
        .join_asof(
            vendor.select("trade_date", "factor").sort("trade_date"),
            on="trade_date",
            strategy="backward",
        )
        .drop_nulls("factor")
    )
    if series.is_empty() or terms.is_empty():
        return series, []
    dates = series["trade_date"].to_list()
    date_index = {d: i for i, d in enumerate(dates)}
    previous = dict(zip(dates[1:], dates[:-1], strict=True))
    levels = dict(series.iter_rows())
    events = effective_session(
        terms.with_columns(pl.lit("_").alias("symbol")),
        series.with_columns(pl.lit("_").alias("symbol")),
    )
    # Only event sessions and the session before each are ever looked up.
    # Materialising every bar of a full history as a dict cost ~11ms per
    # symbol, on every symbol with any action, on every daily derive.
    wanted = set()
    for day in events["effective_session"].drop_nulls().to_list():
        if day in previous:
            wanted.update((day, previous[day]))
    prices = {
        r["trade_date"]: r
        for r in bars.filter(pl.col("trade_date").is_in(sorted(wanted))).iter_rows(named=True)
    }
    peer_levels = {}
    if (
        not peer.is_empty()
        and not peer.filter(
            pl.col("factor").is_null() | ~pl.col("factor").is_finite() | (pl.col("factor") <= 0)
        ).height
    ):
        peer = peer.filter(
            pl.col("factor").is_not_null() & pl.col("factor").is_finite() & (pl.col("factor") > 0)
        ).sort("trade_date")
        aligned = series.select("trade_date").join_asof(peer, on="trade_date", strategy="backward")
        peer_levels = dict(aligned.iter_rows())
    event_days = set(events["effective_session"].drop_nulls().to_list())
    counts = (
        dict(share_counts.select("change_date", "float_a_shares").iter_rows())
        if share_counts is not None
        else {}
    )
    adjustments: dict[date, float] = {}
    findings = []
    groups = [
        g
        for g in _event_groups(events)
        if g["effective_session"] is not None and g["effective_session"] in previous
    ]
    read = {
        g["effective_session"]: _read_references(g, prices, previous, tolerance_bps) for g in groups
    }
    # Sessions whose terms imply a step their own references deny, while the
    # open shows it: there the terms stand.
    flat_days = {day for day, r in read.items() if r["flat_reference"] is not None}
    following = {p: d for d, p in previous.items()}
    for group in groups:
        day = group["effective_session"]
        prior = previous[day]
        before = prices[prior]["close"]
        ex_dates = group["ex_date"]
        detail = {"trade_date": str(day), "ex_dates": [str(d) for d in ex_dates]}
        refs = group["refs"]
        if refs and (len(refs) != 1 or group["height"] != 1):
            findings.append({**detail, "reason": "ambiguous event reference"})
            continue
        r = read[day]
        refs, quote, flat_reference = r["refs"], r["quote"], r["flat_reference"]
        denominator, by_terms = r["denominator"], r["by_terms"]
        opening = prices[day].get("open")
        beside = [n for n in (prior, following.get(day)) if n in flat_days]
        if beside and (
            # Early Tushare rows can date the exchange's reference one session
            # off: 000419.SZ quotes 14.63 on 1996-12-27, which opened at 29.20.
            (
                refs
                and r["terms"] == _NO_TERMS
                and opening
                and _agrees("opening_gap", before / opening, 1.0, 0.0, size=before / refs[0])
            )
            # TDX can list one event on two sessions (000793.SZ 2000-03-13/14).
            or any(r["terms"] == read[n]["terms"] for n in beside)
        ):
            findings.append({**detail, "confirmed": "the adjacent session holds this event"})
            continue
        reference = refs[0] if refs else by_terms
        if not (before > 0 and reference > 0 and math.isfinite(reference)):
            findings.append({**detail, "reason": "event terms imply an invalid reference"})
            continue
        expected = before / reference
        actual = levels[day] / levels[prior]
        tolerance = tolerance_bps / 10_000 + 0.005 / reference
        if abs(actual / expected - 1.0) <= tolerance:
            continue
        evidence = []
        # Only a disagreeing step needs the guard: most 2005-2007 actions are
        # ordinary dividends the vendor already steps on correctly. Prices
        # cannot settle the rest (exchanges often skipped the ex-right for
        # consideration paid by non-tradable holders); the float share count can.
        if any(_SHARE_REFORM[0] <= d <= _SHARE_REFORM[1] for d in [day, *ex_dates]):
            ratio = _float_share_ratio(counts, prior, day) if denominator > 0 else None
            cash_part = expected / denominator
            detail.update(vendor_step=actual, expected_step=expected, share_ratio=ratio)
            if ratio and abs(denominator / ratio - 1.0) <= _SHARE_RATIO_TOLERANCE:
                evidence.append(("share_count_ratio", expected))
            elif ratio and abs(actual / (ratio * cash_part) - 1.0) <= _SHARE_RATIO_TOLERANCE:
                findings.append({**detail, "confirmed": "vendor step matches float share count"})
                continue
            else:
                findings.append(
                    {**detail, "reason": "share reform requires exceptional event evidence"}
                )
                continue
        by_shares = bool(evidence)
        if not by_shares and refs and EXCHANGE_REFERENCE_SOURCE in group["sources"]:
            # An exchange_reference row is the exchange's own published previous
            # close for the session (relayed by Tushare, wire archived): the same
            # evidence as a native pre_close on the bar, which history lacks.
            # The share-reform window never reaches here without share counts.
            evidence.append(("exchange_reference", before / refs[0]))
        quote = None if by_shares else quote
        quote_source = prices[day].get("source") or ""
        if quote is not None and quote > 0 and not quote_source.startswith("derived"):
            evidence.append(("native_pre_close", before / quote))
        if flat_reference is not None and not by_shares and opening and opening > 0:
            detail.update(flat_reference=flat_reference)
            evidence.append(("opening_gap", before / opening))
        action_sources = group["sources"]
        if (
            not by_shares
            and "baostock" not in action_sources
            and peer_levels.get(prior)
            and peer_levels.get(day)
        ):
            # Across a long halt, the peer can contain several intervening
            # events. Use the exchange reference instead of that aggregate.
            if (day - prior).days <= 10:
                evidence.append(("baostock_event", peer_levels[day] / peer_levels[prior]))
        retained = (proofs or {}).get(str(day), {})
        if (
            not evidence
            and retained.get("evidence")
            and abs(retained.get("expected_step", 0) / expected - 1) <= tolerance
        ):
            evidence.extend(
                (f"retained:{name}", value) for name, value in retained["evidence"].items()
            )
        detail.update(
            vendor_step=actual,
            expected_step=expected,
            reference_price=reference,
            evidence={name: value for name, value in evidence},
        )
        if not evidence or not all(
            _agrees(name, value, expected, tolerance) for name, value in evidence
        ):
            findings.append({**detail, "reason": "independent reference missing or disagrees"})
            continue
        # A nearby matching vendor step can be a date offset. Without stronger
        # date evidence, adding a second step would count the event twice.
        index = date_index[day]
        neighbors = dates[max(1, index - 2) : min(len(dates), index + 3)]
        if any(
            neighbor != day
            and neighbor not in event_days
            and abs((levels[neighbor] / levels[previous[neighbor]]) / expected - 1.0) <= tolerance
            and abs(levels[neighbor] / levels[previous[neighbor]] - 1.0) > tolerance
            for neighbor in neighbors
        ):
            findings.append({**detail, "reason": "nearby vendor step requires date evidence"})
            continue
        adjustments[day] = expected / actual
        findings.append({**detail, "correction": adjustments[day]})
    if not adjustments:
        return series, findings
    adj_df = pl.DataFrame(
        {"trade_date": list(adjustments.keys()), "_adj": list(adjustments.values())},
        schema={"trade_date": pl.Date, "_adj": pl.Float64},
    )
    rebuilt = (
        series.join(adj_df, on="trade_date", how="left")
        .with_columns((pl.col("factor") * pl.col("_adj").fill_null(1.0).cum_prod()).alias("factor"))
        .drop("_adj")
    )
    return rebuilt, findings


def _by_symbol(frame: pl.DataFrame) -> dict[str, pl.DataFrame]:
    """Split *frame* by symbol once, keeping each group's row order."""
    if frame.is_empty() or "symbol" not in frame.columns:
        return {}
    return {
        key[0]: group
        for key, group in frame.partition_by("symbol", as_dict=True, maintain_order=True).items()
    }


def _continue_published(symbol, rebuilt, published, rows, findings):
    """Keep a slice that extends stored history continuous with it.

    A correction dated before the slice changes every later level. Writing it
    into only the new sessions would put a false step at the slice start
    (600981.SH: x1.35 on 2026-11-02), so it waits for a full repair instead.
    """
    if rows.is_empty() or published.is_empty():
        return rebuilt
    stored = published.filter(pl.col("trade_date") < rows["trade_date"].min())
    if stored.is_empty():
        return rebuilt
    tip_day, tip_factor = stored.sort("trade_date").select("trade_date", "factor").row(-1)
    level = rebuilt.sort("trade_date").filter(pl.col("trade_date") <= tip_day)
    if level.is_empty() or not tip_factor or tip_factor <= 0:
        return rebuilt
    ratio = tip_factor / level["factor"][-1]
    if not math.isfinite(ratio) or ratio <= 0 or abs(ratio - 1.0) <= 1e-12:
        return rebuilt
    findings.append(
        {
            "symbol": symbol,
            "trade_date": str(tip_day),
            "pending_scale": 1.0 / ratio,
            "reason": "correction predates stored history; run `cne repair adj_factors`",
        }
    )
    return rebuilt.with_columns(pl.col("factor") * ratio)


def _reform_share_counts(config, symbols, read_context=None) -> pl.DataFrame:
    """Float A-share counts by change date, through the share-reform window."""

    empty = pl.DataFrame(
        schema={"symbol": pl.String, "change_date": pl.Date, "float_a_shares": pl.Float64}
    )
    if not has_dataset(config, "share_structure", context=read_context):
        return empty
    scan = scan_dataset(
        config,
        "share_structure",
        context=read_context,
        partition_col="change_date",
        symbols=symbols,
        end=_SHARE_REFORM[1],
    )
    # Each change appears once per announcement revision, some without the
    # float A count; the last positive count on a date is that date's level.
    order = [c for c in ("announce_date", "observed_at") if c in scan.collect_schema().names()]
    return (
        scan.filter(pl.col("float_a_shares") > 0)
        .select("symbol", pl.col("change_date").cast(pl.Date), "float_a_shares", *order)
        .collect()
        .sort(["symbol", "change_date", *order])
        .group_by("symbol", "change_date", maintain_order=True)
        .last()
        .select(empty.columns)
    )


def apply_stock_event_factors(
    config,
    out: pl.DataFrame,
    *,
    read_context=None,
    peer=None,
    start: date | None = None,
    end: date | None = None,
):
    """Rebuild full raw histories, then select the requested output slice."""
    from cnequity.derive.adj_factors import _action_terms
    from cnequity.derive.factor_arbitration import _cached_batches, baostock_factor_symbol
    from cnequity.storage.revisions import RevisionStore

    if out.is_empty():
        return out, []
    eligible = [s for s in out["symbol"].unique().to_list() if baostock_factor_symbol(s)]
    if not eligible:
        return out, []
    scope = out.filter((pl.col("adjust_type") == "hfq") & pl.col("symbol").is_in(eligible))
    if scope.is_empty():
        return out, []
    symbols = scope["symbol"].unique().sort().to_list()
    terms = _action_terms(config, symbols, date.min, date.max, read_context=read_context)
    if start:
        terms = terms.filter(pl.col("ex_date") >= start)
    if end:
        terms = terms.filter(pl.col("ex_date") <= end)
    if terms.is_empty():
        return out, []
    symbols = sorted(set(symbols) & set(terms["symbol"].to_list()))
    continued: list[pl.DataFrame] = []
    if start is None and end is None:
        symbols, continued = _continue_unchanged(config, scope, terms, symbols, read_context)
        if not symbols:
            return _with_replacements(out, continued), []
    bars_scan = scan_dataset(
        config,
        "daily_bars",
        context=read_context,
        partition_col="trade_date",
        symbols=symbols,
        traded_only=True,
        canonical="daily_bars",
    )
    if "pre_close" not in bars_scan.collect_schema().names():
        bars_scan = bars_scan.with_columns(pl.lit(None, dtype=pl.Float64).alias("pre_close"))
    bar_columns = ["symbol", "trade_date", "close", "pre_close"]
    bar_columns += [c for c in ("open", "source") if c in bars_scan.collect_schema().names()]
    bars = bars_scan.select(bar_columns).collect()
    if bars.is_empty():
        return _with_replacements(out, continued), []
    share_counts = _reform_share_counts(config, symbols, read_context)
    if peer is None:
        batches, _ = _cached_batches(config, bars["trade_date"].max())
        peer = pl.concat(batches) if batches else pl.DataFrame()
    stored = (
        scan_dataset(
            config,
            "adj_factors",
            context=read_context,
            partition_col="trade_date",
            symbols=symbols,
            canonical="adj_factors",
        )
        .filter(pl.col("adjust_type") == "hfq")
        .collect()
        if has_dataset(config, "adj_factors", context=read_context)
        else scope
    )
    revision = RevisionStore(
        config.meta_root, config.curated_root, config.derived_root, create=False
    ).latest("adj_factors")
    proofs = revision.metadata.get("factor_event_proofs", {}) if revision is not None else {}
    replacements, findings = [], []
    # One pass per frame instead of one full-frame filter per symbol: with
    # ~5,000 symbols the filters alone rescanned the whole history ~20,000
    # times a day.
    scope_by = _by_symbol(scope)
    stored_by = _by_symbol(stored)
    bars_by = _by_symbol(bars)
    terms_by = _by_symbol(terms)
    counts_by = _by_symbol(share_counts)
    originals = _by_symbol(load_caches(config, symbols))
    peer_by = (
        _by_symbol(peer.select("symbol", "trade_date", "factor")) if not peer.is_empty() else {}
    )
    for symbol in symbols:
        rows = scope_by.get(symbol, scope.clear())
        published = stored_by.get(symbol, stored.clear())
        sources = set(published["source"].drop_nulls()) if "source" in published.columns else set()
        if sources and not sources.issubset({"sina", SOURCE}):
            continue
        if symbol in originals:
            raw = originals[symbol].select("trade_date", "factor")
        elif sources == {"sina"}:
            raw = published.select("trade_date", "factor")
        else:
            findings.append({"symbol": symbol, "reason": "original vendor factors unavailable"})
            continue
        if (start or end) and SOURCE in sources:
            # Scoped repairs preserve already published corrections outside
            # the event window; daily/full rebuilding still uses raw factors.
            raw = published.select("trade_date", "factor")
        symbol_peer = peer_by.get(symbol)
        rebuilt, events = stock_event_series(
            bars_by.get(symbol, bars.clear()),
            raw,
            terms_by.get(symbol, terms.clear()),
            symbol_peer.select("trade_date", "factor")
            if symbol_peer is not None
            else (
                peer.clear().select("trade_date", "factor")
                if not peer.is_empty()
                else pl.DataFrame()
            ),
            tolerance_bps=config.adj_factors_crosscheck_tolerance_bps,
            proofs={
                key.split("|", 1)[1]: value
                for key, value in proofs.items()
                if key.startswith(f"{symbol}|")
            },
            share_counts=counts_by.get(symbol),
        )
        findings.extend({"symbol": symbol, **event} for event in events)
        rebuilt = preserve_pending_steps(rebuilt, published, events, SOURCE)
        starts = [date.fromisoformat(e["trade_date"]) for e in events if "correction" in e]
        if SOURCE in sources:
            # A stored correction the rebuild no longer makes must come out too,
            # even with nothing new to correct or only later corrections.
            starts.append(published.filter(pl.col("source") == SOURCE)["trade_date"].min())
        if not starts:
            continue
        rebuilt = _continue_published(symbol, rebuilt, published, rows, findings)
        first = min(starts)
        selected = (
            rows.select("symbol", "trade_date", "adjust_type", pl.col("factor").alias("_original"))
            .sort("trade_date")
            .join_asof(rebuilt.sort("trade_date"), on="trade_date", strategy="backward")
            .filter(
                (pl.col("trade_date") >= first)
                & ((pl.col("factor") / pl.col("_original") - 1.0).abs() > 1e-12)
            )
            .drop("_original")
            .rename({"factor": "_stock_factor"})
        )
        replacements.append(selected)
    return _with_replacements(out, [*continued, *replacements]), findings


def _with_replacements(out: pl.DataFrame, replacements: list[pl.DataFrame]) -> pl.DataFrame:
    """*out* with each replaced row's factor, its vendor now this module's source."""
    if not replacements:
        return out
    return (
        out.join(pl.concat(replacements), on=["symbol", "trade_date", "adjust_type"], how="left")
        .with_columns(
            pl.coalesce("_stock_factor", "factor").alias("factor"),
            pl.when(pl.col("_stock_factor").is_not_null())
            .then(pl.lit(SOURCE))
            .otherwise(pl.col("_vendor") if "_vendor" in out.columns else pl.col("source"))
            .alias("_vendor"),
        )
        .drop("_stock_factor")
    )


#: How far back a symbol's stored tip may lie. A symbol whose last stored
#: session is older (a long halt, a new listing) is rebuilt in full.
_TIP_LOOKBACK = timedelta(days=45)


def _continue_unchanged(config, scope, terms, symbols, read_context):
    """Split *symbols* into those to rebuild and the rows that follow from stored history.

    A daily derive used to rebuild every symbol that ever had an action from
    its whole bar and factor history: ~5,000 symbols, ~30 s and 4 GB a day,
    to learn the same corrections again. A symbol's new sessions can only
    differ from its stored series through an event they contain. Without one,
    the rebuild changes no stored level, and :func:`_continue_published` keeps
    the new rows on the stored level, so each new factor is the stored tip
    times the vendor's own step since it:
    ``tip * vendor(day) / vendor(tip)``.

    That holds when the tip is a traded session in the same week (an ex-date inside a halt
    takes effect on the session trading resumes, which may lie past the
    tip), the stored series comes only from the vendor and this module, and
    the vendor's original series is cached. Every other symbol is returned
    for the full rebuild, as is every symbol of a scoped repair. Only a tip
    this module wrote carries a correction forward; on a vendor tip the
    rebuild would leave the new rows as they are.

    Returns ``(symbols to rebuild, replacement frames)``.
    """

    if not symbols or not has_dataset(config, "adj_factors", context=read_context):
        return symbols, []
    new = (
        scope.filter(pl.col("symbol").is_in(symbols))
        .group_by("symbol")
        .agg(pl.col("trade_date").min().alias("_first"), pl.col("trade_date").max().alias("_last"))
    )
    stored = scan_dataset(
        config,
        "adj_factors",
        context=read_context,
        partition_col="trade_date",
        symbols=symbols,
        canonical="adj_factors",
    ).filter(pl.col("adjust_type") == "hfq")
    # Every source the symbol's series has ever had, not just its recent ones.
    clean = set(
        stored.group_by("symbol")
        .agg(pl.col("source").is_in(["sina", SOURCE]).all().alias("_clean"))
        .filter("_clean")
        .collect()["symbol"]
        .to_list()
    )
    first = new["_first"].min()
    tips = (
        stored.filter(pl.col("trade_date").is_between(first - _TIP_LOOKBACK, new["_last"].max()))
        .select("symbol", "trade_date", "factor", "source")
        .collect()
        .join(new, on="symbol")
        .filter(pl.col("trade_date") < pl.col("_first"))
        .sort("trade_date")
        .group_by("symbol", maintain_order=True)
        .last()
        .filter(pl.col("symbol").is_in(sorted(clean)))
    )
    if tips.is_empty():
        return symbols, []
    traded = set(
        scan_dataset(
            config,
            "daily_bars",
            context=read_context,
            partition_col="trade_date",
            symbols=tips["symbol"].to_list(),
            start=tips["trade_date"].min(),
            end=tips["trade_date"].max(),
            canonical="daily_bars",
        )
        .filter(pl.col("volume") > 0)
        .select("symbol", "trade_date")
        .collect()
        .join(tips.select("symbol", "trade_date"), on=["symbol", "trade_date"])["symbol"]
        .to_list()
    )
    eventful = set(
        terms.join(tips.select("symbol", "trade_date", "_last"), on="symbol")
        .filter(
            (pl.col("ex_date") > pl.col("trade_date")) & (pl.col("ex_date") <= pl.col("_last"))
        )["symbol"]
        .to_list()
    )
    # The first derive of each week rebuilds everything: a correction that new
    # evidence now proves for an older event cannot change a continued row
    # (see :func:`_continue_published`), but it is reported so it gets repaired.
    same_week = set(
        tips.filter(pl.col("trade_date").dt.truncate("1w") == pl.col("_last").dt.truncate("1w"))[
            "symbol"
        ].to_list()
    )
    rebuild = set(symbols) - ((traded & same_week) - eventful)
    # Only a tip this module wrote carries a correction forward.
    tips = tips.filter(
        pl.col("symbol").is_in((traded & same_week) - eventful) & (pl.col("source") == SOURCE)
    )
    vendor = (
        load_caches(config, tips["symbol"].to_list())
        .rename({"factor": "_vendor_level"})
        .sort("symbol", "trade_date")
    )

    def vendor_level(rows: pl.DataFrame) -> pl.DataFrame:
        return rows.sort("symbol", "trade_date").join_asof(
            vendor, on="trade_date", by="symbol", strategy="backward", check_sortedness=False
        )

    bases = vendor_level(tips.select("symbol", "trade_date", pl.col("factor").alias("_tip")))
    rows = vendor_level(
        scope.select("symbol", "trade_date", "adjust_type", pl.col("factor").alias("_original"))
    ).join(
        bases.select("symbol", "_tip", pl.col("_vendor_level").alias("_base")),
        on="symbol",
    )
    # Without the vendor's own level at the tip and on every new session there
    # is nothing to continue from.
    unknown = rows.filter(
        ~(pl.col("_base") > 0).fill_null(False) | pl.col("_vendor_level").is_null()
    )["symbol"]
    rebuild |= set(unknown)
    replacements = [
        rows.filter(~pl.col("symbol").is_in(unknown.unique().to_list()))
        .select(
            "symbol",
            "trade_date",
            "adjust_type",
            # The vendor's own unchanged level keeps the stored one exactly:
            # ``tip * x / x`` can land one ulp away and would read as a step.
            pl.when(pl.col("_vendor_level") == pl.col("_base"))
            .then(pl.col("_tip"))
            .otherwise(pl.col("_tip") * (pl.col("_vendor_level") / pl.col("_base")))
            .alias("_stock_factor"),
            "_original",
        )
        .filter((pl.col("_stock_factor") / pl.col("_original") - 1.0).abs() > 1e-12)
        .drop("_original")
    ]
    return sorted(rebuild), replacements
