"""Implied volatility and Greeks for every option settlement in the lake.

Inputs, per option row of ``option_bars``:

- **Price** — the settlement. Every listed strike has one, traded or not,
  where a close only exists when something traded.
- **Underlying** — for commodity options, the same session's settlement of
  the futures contract they are written on. CFFEX index options are written
  on the spot index, whose forward carries dividends nobody publishes, so the
  forward is read off the options themselves: at each expiry,
  ``F = K + e^{rT}(C − P)`` at the three strikes where calls and puts are
  closest in price, and the median taken (``forward_source = parity``).
- **Expiry** — ``option_contracts.expiry_date``; time to expiry is calendar
  days / 365, with the expiry session itself counted as one day. On that
  session the settlement is the exercise value (zero out of the money), so it
  gets ``status = expiry_day`` and no IV.
- **Rate** — ``macro_indicators`` ``shibor_3m`` on or before the session.
  Where the lake has none (its history is short) a flat 2% is used and
  ``rate_source`` says so; futures options discount only the premium, so the
  rate moves their Greeks little.
- **Model** — Black-76 for European options, Barone-Adesi–Whaley for
  American ones (``domain.futures_products`` says which is which).

The exchanges publish their own delta, and some an IV, in ``option_bars``.
Those are kept untouched; this table is the lake's own, one method across
every exchange, so values can be compared.
"""

from __future__ import annotations

from datetime import date

import polars as pl

from cnequity.domain.datasets import DATASETS
from cnequity.domain.option_greeks import RATE_INDICATOR, compute_option_greeks
from cnequity.storage.read_cache import MISS, ReadCache

__all__ = ["compute_option_greeks", "derive_option_greeks"]


#: The inputs a derive reads, pinned once so its receipts name exactly the
#: generations the Greeks were computed from.
INPUTS = ("option_bars", "futures_bars", "option_contracts", "macro_indicators")
_TERM_COLUMNS = ("expiry_date", "exercise_style", "expiry_month", "dates_basis")


def _pin_inputs(config):
    from cnequity.storage.read_context import ReadContext

    return ReadContext.capture(config, INPUTS, {})


def _curated(config, dataset: str, context=None, **filters) -> pl.DataFrame | None:
    from cnequity.domain.canonical import dedupe_by_primary_key
    from cnequity.storage.published import published

    scan = published(config, dataset, context).scan()
    if scan is None:
        return None
    for column, (lo, hi) in filters.items():
        scan = scan.filter(pl.col(column).is_between(lo, hi))
    return dedupe_by_primary_key(scan.collect(), dataset)


#: Bump when the Greeks written for the same inputs change (which bars,
#: contracts or rates a session uses, or how they combine). Every session
#: records it, so a bump recomputes the full history (~50 minutes). A
#: refactor that writes the same rows must leave it alone: hashing this file
#: instead made every edit cost a full recompute.
DERIVATION_VERSION = 1


def _dependency_identity(config) -> dict:
    """The versions of the code every session's Greeks come from."""
    from cnequity.domain.option_pricing import MODEL_VERSION

    return {"model": MODEL_VERSION, "derivation": DERIVATION_VERSION}


#: Session dependencies keyed by the revisions they were read from.
_DEPENDENCIES: dict[tuple, dict[date, dict]] = {}
_DEPENDENCIES_KEPT = ReadCache("greeks_dependencies")


def _session_dependencies(config, context) -> dict[date, dict]:
    """Per session: the contract terms it trades and the rate it applies.

    Fingerprinting the whole contract and rate tables made every session
    stale whenever a contract was listed or a rate observed — every day — so
    the full history (12.8M rows, ~50 min) was recomputed daily. A session's
    Greeks read only its own contracts' terms and the last rate on or before
    it, so those are what its receipt records.
    """
    from cnequity.storage.catalog_bridge import lake_root
    from cnequity.storage.published import published
    from cnequity.storage.read_context import revision_store

    cache_key = None
    if context is None:
        store = revision_store(config)
        cache_key = (
            str(config.data_root),
            store.revision_id("option_bars"),
            store.revision_id("option_contracts"),
            store.revision_id("macro_indicators"),
            tuple(sorted(_dependency_identity(config).items())),
        )
        hit = _DEPENDENCIES.get(cache_key)
        if hit is not None:
            return hit
        stored = _DEPENDENCIES_KEPT.get(lake_root(config), "sessions", cache_key)
        if stored is not MISS:
            _DEPENDENCIES[cache_key] = stored
            return stored

    options = published(config, "option_bars", context).scan()
    if options is None:
        return {}
    traded = options.select("symbol", "trade_date").unique().collect()
    contracts = _curated(config, "option_contracts", context)
    columns = [c for c in _TERM_COLUMNS if contracts is not None and c in contracts.columns]
    if contracts is not None and columns:
        traded = traded.join(
            contracts.select("symbol", *columns).unique(subset=["symbol"], keep="last"),
            on="symbol",
            how="left",
        )
    term_hash = pl.struct("symbol", *columns).hash(seed=0) % 1_000_000_007
    terms = traded.group_by("trade_date").agg(term_hash.sum().alias("terms"), pl.len().alias("n"))
    rates = _curated(config, "macro_indicators", context)
    if rates is not None and not rates.is_empty() and "indicator_id" in rates.columns:
        observed = (
            rates.filter(pl.col("indicator_id") == RATE_INDICATOR)
            .select(pl.col("obs_date").alias("trade_date"), "value")
            .with_columns(pl.col("trade_date").alias("rate_date"))
            .sort("trade_date")
        )
        terms = terms.sort("trade_date").join_asof(observed, on="trade_date", strategy="backward")
    else:
        terms = terms.with_columns(
            pl.lit(None, dtype=pl.Date).alias("rate_date"),
            pl.lit(None, dtype=pl.Float64).alias("value"),
        )
    shared = _dependency_identity(config)
    found = {
        row["trade_date"]: {
            **shared,
            "terms": [int(row["terms"]), int(row["n"])],
            "rate": None
            if row["rate_date"] is None
            else [row["rate_date"].isoformat(), float(row["value"])],
        }
        for row in terms.iter_rows(named=True)
    }
    if cache_key is not None:
        if len(_DEPENDENCIES) > 8:
            _DEPENDENCIES.clear()
        _DEPENDENCIES[cache_key] = found
        _DEPENDENCIES_KEPT.put(lake_root(config), "sessions", cache_key, found)
    return found


def _receipt(config, day):
    return config.meta_root / "derivatives" / "greeks_dependencies" / f"{day}.json"


#: A session's receipt names the futures bars of that session. Format 2 named
#: the month's, so each new session put its whole month out of date; it still
#: counts where it matches (``_matches``), so no history is recomputed for it.
RECEIPT_FORMAT = 3


def _input_digests(config, context=None) -> dict:
    """Per-day content digests of the inputs and the output (``storage.published``)."""
    from cnequity.storage.published import day_digests

    return {
        "options": day_digests(config, "option_bars", context),
        "futures": day_digests(config, "futures_bars", context),
        "output": day_digests(config, "option_greeks"),
    }


def _futures_months(digests: dict) -> dict[str, str | None]:
    """Per futures-bar month, the digest a format 2 receipt recorded for its sessions."""
    from cnequity.storage.published import period_digest

    spec = DATASETS["futures_bars"]
    by_month: dict[str, list[date]] = {}
    for day in digests["futures"]:
        by_month.setdefault(spec.partition_for(day), []).append(day)
    return {month: period_digest(digests["futures"], days) for month, days in by_month.items()}


def _matches(receipt, expected: dict, day: date, futures_months: dict[str, str | None]) -> bool:
    """Whether *receipt* records the inputs and output in *expected*."""
    if isinstance(receipt, dict) and receipt.get("format") == 2:
        month = futures_months.get(DATASETS["futures_bars"].partition_for(day))
        expected = {**expected, "format": 2, "futures": month}
    return receipt == expected


def _receipt_for(dependencies: dict, digests: dict, day: date, output: str | None) -> dict:
    return {
        "format": RECEIPT_FORMAT,
        "dependencies": dependencies.get(day),
        "options": digests["options"].get(day),
        "futures": digests["futures"].get(day),
        "output": output,
    }


def stale_sessions(config, context=None) -> list[date]:
    """Sessions whose Greeks are missing or were built from other rows than the lake holds.

    An option session reads its own day of ``option_bars`` and of
    ``futures_bars``. Either changing after
    the Greeks were built — a backfill of an earlier window, a refilled
    exchange day — makes the session stale, and so does a model change. A
    watermark alone misses exactly those: it only ever moves forward.
    """
    from cnequity.storage.derivative_evidence import read_json

    cache_key = None
    if context is None:
        cache_key = _stale_key(config)
        stored = _load_stale(config, cache_key)
        if stored is not None:
            return stored

    digests = _input_digests(config, context)
    dependencies = _session_dependencies(config, context)
    futures_months = _futures_months(digests)
    stale: list[date] = []
    for day in digests["options"]:
        receipt = read_json(_receipt(config, day))
        output = digests["output"].get(day)
        expected = _receipt_for(dependencies, digests, day, output)
        if output is None or not _matches(receipt, expected, day, futures_months):
            stale.append(day)
    found = sorted(stale)
    if cache_key is not None:
        _save_stale(config, cache_key, found)
    return found


def _stale_key(config) -> tuple:
    from cnequity.storage.derivative_evidence import receipt_stamp
    from cnequity.storage.read_context import revision_store

    store = revision_store(config)
    return (
        str(config.data_root),
        store.revision_id("option_bars"),
        store.revision_id("futures_bars"),
        store.revision_id("option_greeks"),
        store.revision_id("option_contracts"),
        store.revision_id("macro_indicators"),
        tuple(sorted(_dependency_identity(config).items())),
        receipt_stamp(config.meta_root / "derivatives" / "greeks_dependencies"),
    )


def _load_stale(config, cache_key: tuple) -> list[date] | None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    stored = snapshot_store.load_any(lake_root(config), "greeks_stale")
    if (
        snapshot_store.is_miss(stored)
        or not isinstance(stored, dict)
        or stored.get("version") != 2
        or stored.get("key") != cache_key
    ):
        return None
    days = stored.get("days")
    if not isinstance(days, list):
        return None
    return [date.fromisoformat(day) if isinstance(day, str) else day for day in days]


def _save_stale(config, cache_key: tuple, days: list[date]) -> None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    snapshot_store.save_any(
        lake_root(config),
        "greeks_stale",
        {"version": 2, "key": cache_key, "days": [day.isoformat() for day in days]},
    )


def derive_option_greeks(
    config,
    *,
    start: date | None = None,
    end: date | None = None,
    full: bool = False,
    output,
) -> dict:
    # Not under the lake lock: the inputs are pinned generations, and only the
    # write section mutates the lake. Holding the lock for the whole compute
    # stalled every other job's compact for ~50 minutes a day.
    return _derive_option_greeks(config, start=start, end=end, full=full, output=output)


def _derive_option_greeks(
    config,
    *,
    start: date | None = None,
    end: date | None = None,
    full: bool = False,
    output,
) -> dict:
    """Compute and write ``option_greeks``.

    Rows do not depend on one another across sessions, so recomputing only
    the :func:`stale_sessions` is exact; ``start``/``end`` pick a window
    instead, and ``full`` recomputes everything (for a model or input change,
    such as a longer rate history).
    """
    from cnequity.domain.market_time import shanghai_today
    from cnequity.domain.schemas import validate_dataframe, with_provenance

    context = _pin_inputs(config)
    sessions: list[date] | None = None
    if start is None and not full:
        sessions = [d for d in stale_sessions(config, context) if end is None or d <= end]
        if not sessions:
            return {
                "rows": 0,
                "note": "option_greeks is current: input, model and output fingerprints match",
            }
        start, end = sessions[0], sessions[-1]
    start = start or date(2017, 1, 1)
    end = end or shanghai_today()
    if start > end:
        return {"rows": 0, "note": f"empty window {start}..{end}"}
    options = _curated(config, "option_bars", context, trade_date=(start, end))
    if options is not None and sessions is not None:
        options = options.filter(pl.col("trade_date").is_in(sessions))
    contracts = _curated(config, "option_contracts", context)
    if options is None or options.is_empty() or contracts is None:
        return {"rows": 0, "note": f"no option_bars/option_contracts in {start}..{end}"}
    futures = _curated(config, "futures_bars", context, trade_date=(start, end))
    rates = _curated(config, "macro_indicators", context)
    if rates is not None:
        rates = rates.filter(pl.col("indicator_id") == RATE_INDICATOR)
    dependencies = _session_dependencies(config, context)
    digests = _input_digests(config, context)
    frame = compute_option_greeks(
        options,
        contracts=contracts,
        futures=futures
        if futures is not None
        else pl.DataFrame(schema={"symbol": pl.Utf8, "trade_date": pl.Date, "settle": pl.Float64}),
        rates=rates,
    )
    frame = validate_dataframe(
        with_provenance(frame, source="derived", data_version="v1"), "option_greeks"
    )
    from cnequity.storage.published import frame_day_digests
    from equitylake_core.files import write_json_atomic

    for (day,), group in frame.partition_by("trade_date", as_dict=True).items():
        label = f"trade_date={day.isoformat()}"
        # An unchanged partition keeps its published rows and their fetched_at;
        # a receipt of the new frame then never matched the lake, so every
        # session read as stale and the whole history was recomputed daily.
        applied = output.write(label, group, "part-000.parquet")
        stored = group if applied else output.rows(label)
        write_json_atomic(
            _receipt(config, day),
            _receipt_for(
                dependencies,
                digests,
                day,
                frame_day_digests(stored, "option_greeks").get(day),
            ),
        )
    counts = frame["status"].value_counts().sort("status")
    return {
        "rows": frame.height,
        "sessions": frame["trade_date"].n_unique(),
        "status": dict(counts.iter_rows()),
        "first": str(frame["trade_date"].min()),
        "last": str(frame["trade_date"].max()),
    }
