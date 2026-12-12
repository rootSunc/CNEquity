"""Versioned completion evidence for historical ST backfills.

Rows in ``trading_status`` answer a market question (ST, normal, suspended).
They cannot, by themselves, prove that every symbol in a requested scope was
checked.  This module keeps that operational proof separate from the facts:
an exact, versioned checkpoint while work is in progress and an immutable
coverage receipt once the whole scope is resolved.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import tempfile
from collections.abc import Iterable
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import polars as pl

from cnequity.config import Config
from cnequity.domain.canonical import dedupe_by_primary_key, dedupe_lazy_by_primary_key
from cnequity.domain.market_profile import unserved_exchanges
from cnequity.domain.symbols import is_all_a_symbol, is_cdr_symbol, parse_symbol
from cnequity.meta_layout import SOURCE_CACHE
from cnequity.query.parquet_scan import (
    has_dataset,
    scan_dataset,
    scan_parquet_files,
)
from cnequity.storage.read_context import ReadContext
from equitylake_core.files import replace_with_retry

ST_EVIDENCE_VERSION = 2
ST_COVERAGE_CLAIM = "historical_st_evidence"
# Baostock's k-data ``isST`` history does not contain North Exchange (BJ)
# securities. Keep this explicit instead of retrying 580 symbols forever and
# then presenting a partial receipt as if it covered the full all-A universe.
ST_EVIDENCE_UNSUPPORTED_EXCHANGES = frozenset(unserved_exchanges("baostock"))
#: The exchange board reads BJ status every session. It cannot answer for a
#: date it did not observe, so it is evidence for a trailing window only —
#: never for the deep history Baostock and Tushare serve.
BSE_ST_SOURCE = "bse"
ST_EVIDENCE_SOURCES = ("baostock", "tushare", BSE_ST_SOURCE)
ST_EVIDENCE_COMPATIBLE_UNIVERSES = frozenset({"all_a", "all_a_sz", "all_a_sh_sz"})
#: First-hand readings of a session's SH/SZ ST designation: the exchanges' own
#: daily lists and the historical sweep's per-symbol rows. Carried and derived
#: rows (``trading_status.NOT_FIRST_HAND_SOURCES``) are not readings.
SH_SZ_FIRST_HAND_SOURCES = ("exchange", "baostock")
_RECEIPT_INTEGRITY_CACHE_LIMIT = 64
_receipt_integrity_cache: dict[tuple[str, str, str, str], bool] = {}

logger = logging.getLogger(__name__)


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.stem}-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, sort_keys=True)
        replace_with_retry(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _canonical_hash(value: Any) -> str:
    raw = json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def symbol_scope_hash(symbols: list[str]) -> str:
    return _canonical_hash(sorted(set(symbols)))


def _trading_status_fingerprint(config: Config, read_context: ReadContext | None = None) -> str:
    """Identity of the published trading_status files, for receipt-cache invalidation."""
    from cnequity.storage.published import published

    store = published(config, "trading_status", read_context)
    return store.identity() if store.groups else "missing"


def current_st_universe(
    config: Config,
    *,
    start: date | None = None,
    end: date | None = None,
    symbols: list[str] | None = None,
    universe: str = "all_a",
    read_context: ReadContext | None = None,
) -> list[str]:
    """All-A instruments whose price history makes ST evidence relevant.

    This is deliberately disk-only.  A coverage check must never make a
    provider call merely to decide whether an existing receipt is trustworthy.
    """
    if universe not in ST_EVIDENCE_COMPATIBLE_UNIVERSES:
        raise ValueError(
            f"unsupported ST evidence universe: {universe!r} "
            f"(supported: {', '.join(sorted(ST_EVIDENCE_COMPATIBLE_UNIVERSES))})"
        )
    requested_symbols = set(symbols) if symbols is not None else None
    if not has_dataset(config, "instruments", context=read_context):
        return []
    try:
        frame = dedupe_by_primary_key(
            scan_dataset(config, "instruments", context=read_context, hive=False).collect(),
            "instruments",
        )
    except (FileNotFoundError, OSError, pl.exceptions.PolarsError, ValueError) as exc:
        # A partial universe is unsafe here: it can make an old receipt appear
        # to cover every currently visible name. Keep the claim unverified
        # until the structural audit repairs the unreadable input.
        logger.warning("ST coverage: instruments are not readable: %s", exc)
        return []
    if "symbol" not in frame.columns:
        return []
    resolved_symbols: list[str] = []
    for raw in frame["symbol"].to_list():
        try:
            parsed = parse_symbol(str(raw))
        except ValueError:
            continue
        # ``is_all_a_symbol`` is intentionally a broad code-space predicate
        # used by source discovery and therefore still admits SH 689xxx CDRs.
        # The research ``all_a`` universe excludes CDRs; ST evidence must use
        # the same universe or it creates an unnecessary scope member that can
        # never contribute to stock-universe queries.
        if is_all_a_symbol(parsed.code, parsed.exchange) and not is_cdr_symbol(
            parsed.code, parsed.exchange
        ):
            resolved_symbols.append(str(raw))
    if requested_symbols is not None:
        resolved_symbols = [symbol for symbol in resolved_symbols if symbol in requested_symbols]
    if universe in {"all_a_sh_sz", "all_a_sz"}:
        resolved_symbols = [
            symbol for symbol in resolved_symbols if parse_symbol(symbol).exchange in {"SH", "SZ"}
        ]

    if has_dataset(config, "daily_bars", context=read_context):
        try:
            # Let the partition-aware scanner prune the requested bar window
            # and build one schema-aware lazy plan. The previous per-file
            # concat constructed thousands of independent scans for a
            # multi-decade daily lake before collecting only unique symbols.
            bar_scan = scan_dataset(
                config,
                "daily_bars",
                context=read_context,
                partition_col="trade_date",
                start=start,
                end=end,
                traded_only=True,
            )
            bars = set(
                bar_scan.select("symbol")
                .unique()
                # Let Polars choose the executor. Forcing streaming on this
                # canonical multi-file scan can spend minutes scheduling tiny
                # scans before returning only a few thousand unique symbols.
                .collect()
                .get_column("symbol")
                .to_list()
            )
        except (FileNotFoundError, OSError, pl.exceptions.PolarsError, ValueError) as exc:
            logger.warning("ST coverage: daily_bars scan is not readable: %s", exc)
            return []
        resolved_symbols = [symbol for symbol in resolved_symbols if symbol in bars]
    return sorted(set(resolved_symbols))


def _tushare_st_enabled(config: Config | None) -> bool:
    if config is not None:
        from cnequity.storage.research_inputs import CONTEXT_PATH, load_research_context

        if (config.meta_root / CONTEXT_PATH).exists():
            return load_research_context(config)["tushare_st_enabled"]
    return bool(
        config is not None and config.sources.get("tushare", False) and config.tushare_token
    )


def _tushare_floor_symbols(
    config: Config | None,
    symbols: list[str],
    start: date | None,
    end: date | None,
    read_context: ReadContext | None = None,
) -> set[str]:
    if not _tushare_st_enabled(config) or start is None or end is None:
        return set()
    from cnequity.datasets.tushare.st_history import TUSHARE_ST_HISTORY_FLOOR

    if start >= TUSHARE_ST_HISTORY_FLOOR:
        return set()
    first_dates = _first_traded_dates(config, set(symbols), start, end, read_context)
    return {
        symbol
        for symbol, first_date in first_dates.items()
        if first_date < TUSHARE_ST_HISTORY_FLOOR
    }


def _bj_symbols(symbols: Iterable[str]) -> list[str]:
    out = []
    for symbol in symbols:
        try:
            if parse_symbol(symbol).exchange in ST_EVIDENCE_UNSUPPORTED_EXCHANGES:
                out.append(symbol)
        except ValueError:
            continue
    return sorted(set(out))


def bse_st_observed_window(
    config: Config | None,
    symbols: Iterable[str],
    read_context: ReadContext | None = None,
) -> tuple[date, date] | None:
    """The trailing run of sessions the exchange board answered completely.

    The board is a live snapshot: it cannot say what a name was two years ago,
    but it says what every listed name is today, and the daily job has been
    recording that since the board was wired in. Those observations are the
    same kind of evidence the historical sweep produces — one row per symbol
    per session, from the exchange itself — so a window built from them can
    back a research claim without a vendor that sells the past. It grows by a
    session a day; nothing fills it backwards.

    A session that was answered for only some names ends the run instead of
    being interpolated: 2026-09-16 came back 343 of 344, and a window drawn
    straight through it would be claiming something about a name nobody
    observed. The run is therefore taken from the newest session backwards,
    stopping at the first incomplete one.
    """
    if config is None:
        return None
    bj = set(_bj_symbols(symbols))
    if not bj:
        return None
    if not has_dataset(config, "daily_bars", context=read_context) or not has_dataset(
        config, "trading_status", context=read_context
    ):
        return None

    scanned = scan_dataset(
        config,
        "trading_status",
        context=read_context,
        partition_col="trade_date",
        symbols=sorted(bj),
    )
    if "source" not in scanned.collect_schema().names():
        # Rows that do not say where they came from cannot be attributed to the
        # board, and an unattributed row is not an observation.
        return None
    observed = (
        scanned.filter(pl.col("source") == BSE_ST_SOURCE)
        .select("symbol", "trade_date")
        .unique()
        .collect(engine="streaming")
    )
    if observed.is_empty():
        return None
    first_observed = observed.get_column("trade_date").min()
    traded = (
        scan_dataset(
            config,
            "daily_bars",
            context=read_context,
            partition_col="trade_date",
            start=first_observed,
            symbols=sorted(bj),
        )
        .filter(pl.col("volume") > 0)
        .select("symbol", "trade_date")
        .unique()
        .collect(engine="streaming")
    )
    if traded.is_empty():
        return None

    by_session: dict[date, set[str]] = {}
    for row in traded.iter_rows(named=True):
        by_session.setdefault(row["trade_date"], set()).add(row["symbol"])
    answered: dict[date, set[str]] = {}
    for row in observed.iter_rows(named=True):
        answered.setdefault(row["trade_date"], set()).add(row["symbol"])

    sessions = sorted(by_session, reverse=True)
    window: list[date] = []
    for session in sessions:
        if by_session[session] <= answered.get(session, set()):
            window.append(session)
            continue
        break
    if not window:
        return None
    return min(window), max(window)


def _bse_covers(
    config: Config | None,
    symbols: Iterable[str],
    start: date | None,
    end: date | None,
    read_context: ReadContext | None = None,
) -> bool:
    """Whether the board's observed window contains the requested one."""
    if start is None or end is None:
        return False
    window = bse_st_observed_window(config, symbols, read_context)
    if window is None:
        return False
    observed_start, observed_end = window
    return observed_start <= start and observed_end >= end


def st_evidence_unsupported_symbols(
    symbols: list[str],
    *,
    config: Config | None = None,
    start: date | None = None,
    end: date | None = None,
    read_context: ReadContext | None = None,
) -> list[str]:
    """Symbols the configured historical ST source cannot query.

    This is intentionally source-specific.  The symbols remain valid all-A
    securities and must not be deleted from instruments or daily bars; they
    are reported as an explicit research limitation until an independent BJ
    historical ST source is configured.  Tushare, when explicitly enabled with
    a token, covers BJ from its documented 2016 floor (``bak_basic`` name
    evidence for 2016 and ``stock_st`` from 2017); older persisted BJ bars
    remain unsupported instead of being silently certified.
    """
    unsupported: list[str] = []
    tushare_enabled = _tushare_st_enabled(config)
    floor_symbols = _tushare_floor_symbols(config, symbols, start, end, read_context)
    # The board covers BJ for the window it actually observed. Asked for an
    # earlier one it stays unsupported, which keeps the deep-history answer
    # ("no source serves this") distinct from the recent one ("observed").
    board_covers = _bse_covers(config, symbols, start, end, read_context)
    for symbol in symbols:
        try:
            parsed = parse_symbol(symbol)
            if parsed.exchange in ST_EVIDENCE_UNSUPPORTED_EXCHANGES and (
                not tushare_enabled or symbol in floor_symbols
            ):
                if not board_covers:
                    unsupported.append(symbol)
        except ValueError:
            continue
    return sorted(set(unsupported))


def st_evidence_supported_symbols(
    symbols: list[str],
    *,
    config: Config | None = None,
    start: date | None = None,
    end: date | None = None,
) -> list[str]:
    """Symbols that Baostock can serve for the historical ST sweep."""
    unsupported = set(st_evidence_unsupported_symbols(symbols, config=config, start=start, end=end))
    return sorted(set(symbols) - unsupported)


def st_evidence_source_symbols(
    symbols: list[str],
    source: str,
    *,
    config: Config | None = None,
    start: date | None = None,
    end: date | None = None,
    read_context: ReadContext | None = None,
) -> list[str]:
    """Return the portion of a scope owned by one historical ST source."""
    if source == "baostock":
        return sorted(
            symbol
            for symbol in symbols
            if parse_symbol(symbol).exchange not in ST_EVIDENCE_UNSUPPORTED_EXCHANGES
        )
    if source == "tushare":
        if not _tushare_st_enabled(config):
            return []
        unsupported = set(
            st_evidence_unsupported_symbols(
                symbols, config=config, start=start, end=end, read_context=read_context
            )
        )
        return sorted(
            symbol
            for symbol in symbols
            if parse_symbol(symbol).exchange in ST_EVIDENCE_UNSUPPORTED_EXCHANGES
            and symbol not in unsupported
        )
    if source == BSE_ST_SOURCE:
        # Tushare owns BJ whenever it is configured: it reaches back to 2016,
        # and two sources claiming the same symbols would demand two receipts
        # for one fact. The board is what answers when nothing was bought.
        if _tushare_st_enabled(config) or not _bse_covers(
            config, symbols, start, end, read_context
        ):
            return []
        return _bj_symbols(symbols)
    raise ValueError(f"unknown historical ST evidence source: {source}")


def build_st_scope(
    symbols: list[str],
    start: date,
    end: date,
    *,
    universe: str,
    source: str = "baostock",
) -> dict[str, Any]:
    if start > end:
        raise ValueError(f"ST evidence window is inverted: {start} > {end}")
    resolved = sorted(set(symbols))
    identity = {
        "evidence_version": ST_EVIDENCE_VERSION,
        "source": source,
        "universe": universe,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "symbols_sha256": symbol_scope_hash(resolved),
    }
    return {
        **identity,
        "scope_id": _canonical_hash(identity),
        "expected_symbols": resolved,
        "expected_symbols_count": len(resolved),
    }


def st_checkpoint_path(config: Config, scope_id: str) -> Path:
    return (
        config.meta_root
        / SOURCE_CACHE
        / ST_COVERAGE_CLAIM
        / f"v{ST_EVIDENCE_VERSION}"
        / f"{scope_id}.json"
    )


def load_st_checkpoint(config: Config, scope: dict[str, Any]) -> dict[str, Any]:
    """Load only an exact v2 scope; legacy sparse-ST markers are invalid.

    Version 1 marked never-ST symbols complete without persisting their normal
    rows. Reusing it would claim evidence that does not exist, so migration is
    intentionally a clean resweep rather than a metadata rewrite.
    """
    path = st_checkpoint_path(config, str(scope["scope_id"]))
    if not path.exists():
        # The all-A universe can grow after a delisted/instrument recovery.
        # In that case the exact scope hash changes even though the requested
        # date window and evidence contract are unchanged. Reuse the most
        # advanced compatible checkpoint as a seed; reusable_st_checkpoint_symbols
        # will still verify that its positive facts survived compaction before
        # the caller skips any symbol.
        root = path.parent
        current_symbols = set(scope.get("expected_symbols", []))
        candidates: list[tuple[int, float, dict[str, Any]]] = []
        for candidate_path in root.glob("*.json"):
            if candidate_path == path:
                continue
            try:
                candidate = json.loads(candidate_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            previous_scope = candidate.get("scope") or {}
            previous_symbols = set(previous_scope.get("expected_symbols", []))
            if not previous_symbols or not previous_symbols <= current_symbols:
                continue
            if any(
                previous_scope.get(key) != scope.get(key)
                for key in ("evidence_version", "source", "start", "end")
            ):
                continue
            completed = set(candidate.get("completed_symbols", [])) & current_symbols
            candidates.append((len(completed), candidate_path.stat().st_mtime, candidate))
        if candidates:
            _, _, previous = max(candidates, key=lambda item: (item[0], item[1]))
            completed = sorted(set(previous.get("completed_symbols", [])) & current_symbols)
            evidence_rows = {
                symbol: int(count)
                for symbol, count in (previous.get("evidence_rows_by_symbol") or {}).items()
                if symbol in completed
            }
            unresolved = sorted(set(previous.get("unresolved_symbols", [])) & current_symbols)
            logger.info(
                "ST checkpoint scope grew from %d to %d symbols; inheriting %d completed symbols",
                len(previous.get("scope", {}).get("expected_symbols", [])),
                len(current_symbols),
                len(completed),
            )
            return {
                "schema_version": 1,
                "claim": ST_COVERAGE_CLAIM,
                "scope": scope,
                "status": "incomplete" if unresolved else "pending",
                "completed_symbols": completed,
                "evidence_rows_by_symbol": evidence_rows,
                "unresolved_symbols": unresolved,
                "inherited_from_scope_id": previous.get("scope", {}).get("scope_id"),
            }
        return {
            "schema_version": 1,
            "claim": ST_COVERAGE_CLAIM,
            "scope": scope,
            "status": "pending",
            "completed_symbols": [],
            "unresolved_symbols": [],
        }
    payload = json.loads(path.read_text(encoding="utf-8"))
    if payload.get("scope") != scope or payload.get("claim") != ST_COVERAGE_CLAIM:
        raise RuntimeError(f"ST checkpoint identity mismatch: {path}")
    return payload


def write_st_checkpoint(config: Config, payload: dict[str, Any]) -> Path:
    payload = dict(payload)
    payload["updated_at"] = datetime.now(timezone.utc).isoformat()
    path = st_checkpoint_path(config, str(payload["scope"]["scope_id"]))
    _atomic_json(path, payload)
    return path


def _st_row_counts(
    config: Config,
    scope: dict[str, Any],
    symbols: set[str],
    *,
    staging_run_id: str | None = None,
    read_context: ReadContext | None = None,
) -> dict[str, int]:
    """Count persisted Baostock facts in curated plus one resumable run."""
    if not symbols:
        return {}
    from cnequity.storage.published import published

    scans = [published(config, "trading_status", read_context).scan()]
    if staging_run_id:
        from cnequity.storage import StagingWriter

        staged = StagingWriter(config.staging_root).list_run_files("trading_status", staging_run_id)
        if staged:
            scans.append(
                scan_parquet_files(staged, missing_columns="insert", extra_columns="ignore")
            )
    scans = [scan for scan in scans if scan is not None]
    if not scans:
        return {}
    frame = scans[0] if len(scans) == 1 else pl.concat(scans, how="diagonal_relaxed")
    schema = frame.collect_schema().names()
    frame = frame.filter(
        pl.col("symbol").is_in(sorted(symbols)),
        pl.col("trade_date").is_between(
            date.fromisoformat(scope["start"]),
            date.fromisoformat(scope["end"]),
        ),
    )
    if "source" in schema:
        source = str(scope.get("source") or "baostock")
        frame = frame.filter(pl.col("source") == source)
    # Count only distinct facts from the evidence owner. Filter the source
    # first: a same-PK daily snapshot must not erase the historical source row
    # before canonicalization.
    frame = dedupe_lazy_by_primary_key(frame, "trading_status")
    counts = frame.group_by("symbol").len().collect(engine="streaming")
    return {row["symbol"]: int(row["len"]) for row in counts.iter_rows(named=True)}


def reusable_st_checkpoint_symbols(
    config: Config,
    checkpoint: dict[str, Any],
    run_id: str,
) -> set[str]:
    """Symbols whose checkpoint facts still exist after a crash/restart.

    Zero-row source responses are durable operational evidence on their own.
    Positive row counts must still be visible either in curated storage or in
    staging for the same run being resumed.
    """
    completed = set(checkpoint.get("completed_symbols", []))
    expected_counts = checkpoint.get("evidence_rows_by_symbol") or {}
    persisted = _st_row_counts(
        config,
        checkpoint["scope"],
        completed,
        staging_run_id=run_id,
    )
    return {
        symbol
        for symbol in completed
        if symbol in expected_counts
        and (
            int(expected_counts[symbol]) == 0
            or persisted.get(symbol, 0) >= int(expected_counts[symbol])
        )
    }


def _receipt_path(config: Config, scope_id: str) -> Path:
    return config.meta_root / "quality" / "coverage" / ST_COVERAGE_CLAIM / f"{scope_id}.json"


def publish_st_coverage_receipt(config: Config, checkpoint: dict[str, Any]) -> Path:
    scope = checkpoint["scope"]
    expected = set(scope["expected_symbols"])
    completed = set(checkpoint.get("completed_symbols", []))
    unresolved = set(checkpoint.get("unresolved_symbols", []))
    if completed != expected or unresolved:
        raise ValueError("cannot publish incomplete ST coverage evidence")
    expected_counts = checkpoint.get("evidence_rows_by_symbol") or {}
    if set(expected_counts) != expected:
        raise ValueError("cannot publish ST coverage without per-symbol row evidence")
    persisted = _st_row_counts(config, scope, expected)
    missing = [
        symbol
        for symbol in expected
        if int(expected_counts[symbol]) > 0
        and persisted.get(symbol, 0) < int(expected_counts[symbol])
    ]
    if missing:
        raise ValueError(
            f"cannot publish ST coverage before {len(missing)} symbol(s) are published"
        )
    receipt = {
        "schema_version": 1,
        "claim": ST_COVERAGE_CLAIM,
        "status": "complete",
        "scope": {key: value for key, value in scope.items() if key != "expected_symbols"},
        "completed_symbols": sorted(completed),
        "completed_symbols_count": len(completed),
        "completed_symbols_sha256": symbol_scope_hash(sorted(completed)),
        "evidence_rows": sum(int(value) for value in expected_counts.values()),
        "evidence_rows_by_symbol": {
            symbol: int(expected_counts[symbol]) for symbol in sorted(expected)
        },
        "published_at": datetime.now(timezone.utc).isoformat(),
    }
    path = _receipt_path(config, str(scope["scope_id"]))
    _atomic_json(path, receipt)
    return path


def publish_bse_st_observation_receipt(config: Config) -> Path | None:
    """Turn the board's completed sessions into a receipt the gate can read.

    The rows were already in `trading_status`; what was missing was the proof
    that every BJ name was asked on every session, which is the only thing a
    research claim can rest on. Without it the daily observation was invisible
    to `cne audit`: a lake could watch the exchange for a year and still be
    told its BJ history was unverifiable.

    Republished rather than extended: the window's start, end and symbol set
    all move, so each day is a new immutable scope rather than an edit to
    yesterday's. Composition is left to the historical sweeps, whose windows
    overlap; consecutive days do not.
    """
    universe = getattr(config, "ingest_universe", "all_a")
    if universe not in ST_EVIDENCE_COMPATIBLE_UNIVERSES:
        universe = "all_a"
    # Everything below reads only these three datasets. Every compact used to
    # rebuild the receipt from them (~5 s), and almost every compact leaves
    # them where they were; a lake without revision pointers always rebuilds.
    inputs = _bse_observation_inputs(config, universe)
    marker = config.meta_root / SOURCE_CACHE / ST_COVERAGE_CLAIM / "bse_observation_inputs.json"
    if inputs is not None:
        try:
            previous = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            previous = {}
        if previous.get("inputs") == inputs:
            receipt = previous.get("receipt")
            if receipt is None:
                return None
            # Kept relative to meta/, so a lake that was copied or restored finds
            # its own receipt. An absolute path from before names another lake's
            # file once the lake has moved; then the receipt is built again.
            path = Path(receipt)
            path = path if path.is_absolute() else config.meta_root / path
            if path.is_file() and path.is_relative_to(config.meta_root):
                return path
    published = _publish_bse_st_observation_receipt(config, universe)
    if inputs is not None:
        _atomic_json(
            marker,
            {
                "inputs": inputs,
                "receipt": None
                if published is None
                else Path(published).relative_to(config.meta_root).as_posix(),
            },
        )
    return published


def _bse_observation_inputs(config: Config, universe: str) -> dict | None:
    """Revision identity of what the BJ observation receipt is built from."""
    from cnequity.storage.revisions import RevisionStore

    store = RevisionStore(config.meta_root, config.curated_root, config.derived_root, create=False)
    identity: dict = {"universe": universe, "evidence_version": ST_EVIDENCE_VERSION}
    for dataset in ("instruments", "daily_bars", "trading_status"):
        try:
            pointer = store.current_pointer(dataset)
        except Exception:  # noqa: BLE001 — an unreadable pointer means "rebuild"
            return None
        if not pointer or not pointer.get("revision_id"):
            return None
        identity[dataset] = pointer["revision_id"]
    return identity


def _publish_bse_st_observation_receipt(config: Config, universe: str) -> Path | None:
    symbols = current_st_universe(config, universe=universe)
    window = bse_st_observed_window(config, symbols)
    if window is None:
        return None
    start, end = window
    bj = _bj_symbols(symbols)
    if not bj:
        return None
    scope = build_st_scope(bj, start, end, universe=universe, source=BSE_ST_SOURCE)
    counts = _st_row_counts(config, scope, set(bj))
    checkpoint = {
        "scope": scope,
        "completed_symbols": sorted(bj),
        "unresolved_symbols": [],
        "evidence_rows_by_symbol": {symbol: int(counts.get(symbol, 0)) for symbol in bj},
        "status": "complete",
    }
    try:
        return publish_st_coverage_receipt(config, checkpoint)
    except ValueError:
        # The publisher re-reads the rows it is asked to certify. If they are
        # not all there, no receipt is better than one nobody checked.
        logger.warning("BJ board observation did not certify; no receipt published")
        return None


def publish_st_receipts_for_compacted_run(config: Config, run_id: str) -> list[Path]:
    """Publish completed scopes only after this run's staging was compacted."""
    root = config.meta_root / SOURCE_CACHE / ST_COVERAGE_CLAIM / f"v{ST_EVIDENCE_VERSION}"
    if not root.exists():
        return []
    published: list[Path] = []
    for path in root.glob("*.json"):
        try:
            checkpoint = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if checkpoint.get("status") != "complete":
            continue
        if checkpoint.get("completion_run_id") != run_id:
            continue
        published.append(publish_st_coverage_receipt(config, checkpoint))
    # A newer scoped sweep may overlap an older, wider receipt.  Compose them
    # only after both source facts are in curated storage so a short tail sweep
    # can safely extend a deep-history receipt without re-querying every name
    # from the beginning of time.
    for path in list(published):
        try:
            receipt = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        composed = compose_st_coverage_receipt(config, receipt)
        if composed is not None and composed not in published:
            published.append(composed)
    # The board's own observation is published on the same rule as the sweeps:
    # only once this run's rows are in curated storage.
    observed = publish_bse_st_observation_receipt(config)
    if observed is not None and observed not in published:
        published.append(observed)
    return published


def _receipts(config: Config) -> list[dict[str, Any]]:
    root = config.meta_root / "quality" / "coverage" / ST_COVERAGE_CLAIM
    if not root.exists():
        return []
    out: list[dict[str, Any]] = []
    for path in sorted(root.glob("*.json")):
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(payload, dict) and payload.get("claim") == ST_COVERAGE_CLAIM:
            out.append(payload)
    return out


def _pending_checkpoint_progress(
    config: Config,
    start: date | None,
    end: date | None,
    supported_symbols: list[str],
) -> dict[str, Any]:
    """Expose an exact in-progress sweep without treating it as evidence.

    A checkpoint is operational state, not a coverage receipt.  Still, hiding
    it behind the generic ``no_matching_complete_receipt`` finding makes a
    multi-hour backfill look identical to a job that was never started.  Only
    report a checkpoint when its supported-symbol scope matches the current
    universe and its end date reaches the requested end; this keeps progress
    useful without making a partial or stale sweep look research-ready.
    """
    if start is None or end is None or not supported_symbols:
        return {}
    root = config.meta_root / SOURCE_CACHE / ST_COVERAGE_CLAIM / f"v{ST_EVIDENCE_VERSION}"
    if not root.exists():
        return {}
    expected = set(supported_symbols)
    candidates: list[tuple[int, float, dict[str, Any]]] = []
    for path in root.glob("*.json"):
        try:
            checkpoint = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if checkpoint.get("claim") != ST_COVERAGE_CLAIM:
            continue
        if checkpoint.get("status") not in {"pending", "incomplete"}:
            continue
        scope = checkpoint.get("scope") or {}
        if scope.get("source") != "baostock":
            continue
        if scope.get("end") != end.isoformat():
            continue
        checkpoint_symbols = set(scope.get("expected_symbols") or [])
        if checkpoint_symbols != expected:
            continue
        completed = set(checkpoint.get("completed_symbols") or []) & expected
        candidates.append((len(completed), path.stat().st_mtime, checkpoint))
    if not candidates:
        return {}
    _, _, checkpoint = max(candidates, key=lambda item: (item[0], item[1]))
    scope = checkpoint["scope"]
    completed = set(checkpoint.get("completed_symbols") or []) & expected
    unresolved = set(checkpoint.get("unresolved_symbols") or []) & expected
    return {
        "checkpoint_status": checkpoint.get("status"),
        "checkpoint_scope_start": scope.get("start"),
        "checkpoint_scope_end": scope.get("end"),
        "checkpoint_completed_symbols": len(completed),
        "checkpoint_expected_symbols": len(expected),
        "checkpoint_unresolved_symbols": len(unresolved),
    }


def _valid_receipt_scope(receipt: dict[str, Any]) -> tuple[dict[str, Any], date, date] | None:
    """Return a receipt scope only when its integrity fields are consistent."""
    scope = receipt.get("scope")
    completed = receipt.get("completed_symbols")
    if not isinstance(scope, dict) or not isinstance(completed, list):
        return None
    if receipt.get("schema_version") != 1 or receipt.get("status") != "complete":
        return None
    if not all(isinstance(symbol, str) for symbol in completed):
        return None
    # The scope hash intentionally ignores ordering. Check uniqueness
    # separately so a duplicated symbol cannot preserve the same hash while
    # inflating the receipt count and weakening the scope integrity check.
    if len(set(completed)) != len(completed):
        return None
    if receipt.get("completed_symbols_count") != len(completed):
        return None
    evidence_rows = receipt.get("evidence_rows")
    if not isinstance(evidence_rows, int) or isinstance(evidence_rows, bool) or evidence_rows < 0:
        return None
    row_counts = receipt.get("evidence_rows_by_symbol")
    if row_counts is not None:
        if not isinstance(row_counts, dict) or set(row_counts) != set(completed):
            return None
        if any(
            not isinstance(value, int) or isinstance(value, bool) or value < 0
            for value in row_counts.values()
        ):
            return None
        if sum(row_counts.values()) != evidence_rows:
            return None
    if scope.get("expected_symbols_count") != len(completed):
        return None
    if receipt.get("completed_symbols_sha256") != symbol_scope_hash(completed):
        return None
    if scope.get("symbols_sha256") != symbol_scope_hash(completed):
        return None
    scope_id = scope.get("scope_id")
    identity = {
        key: value
        for key, value in scope.items()
        if key not in {"scope_id", "expected_symbols_count"}
    }
    if not isinstance(scope_id, str) or scope_id != _canonical_hash(identity):
        return None
    try:
        scope_start = date.fromisoformat(str(scope["start"]))
        scope_end = date.fromisoformat(str(scope["end"]))
    except (KeyError, TypeError, ValueError):
        return None
    if scope_start > scope_end:
        return None
    return scope, scope_start, scope_end


def _receipt_rows_intact(
    config: Config,
    receipt: dict[str, Any],
    scope: dict[str, Any],
    symbols: set[str],
    read_context: ReadContext | None = None,
) -> bool:
    """Check that persisted source facts still back a valid receipt.

    Receipts are immutable metadata, but curated Parquet can be compacted,
    repaired, or damaged after publication. New receipts carry per-symbol
    counts; legacy receipts carry only an aggregate, which is still checked so
    deletion of material evidence cannot silently leave research certified.
    """
    status_fingerprint = _trading_status_fingerprint(config, read_context)
    receipt_fingerprint = _canonical_hash(
        {
            "completed_symbols_sha256": receipt.get("completed_symbols_sha256"),
            "evidence_rows": receipt.get("evidence_rows"),
            "evidence_rows_by_symbol": receipt.get("evidence_rows_by_symbol"),
        }
    )
    cache_key = (
        str(config.data_root),
        str(scope.get("scope_id")),
        symbol_scope_hash(sorted(symbols)),
        f"{status_fingerprint}:{receipt_fingerprint}",
    )
    cached = _receipt_integrity_cache.get(cache_key)
    if cached is not None:
        return cached
    try:
        expected_by_symbol = receipt.get("evidence_rows_by_symbol")
        # An old aggregate receipt describes every completed symbol. A
        # requested subset cannot be compared against that whole-scope total;
        # verify the entire legacy receipt, without inventing per-name counts.
        verification_symbols = (
            symbols if isinstance(expected_by_symbol, dict) else set(receipt["completed_symbols"])
        )
        persisted = _st_row_counts(config, scope, verification_symbols, read_context=read_context)
        if isinstance(expected_by_symbol, dict):
            intact = all(
                persisted.get(symbol, 0) >= int(expected_by_symbol[symbol]) for symbol in symbols
            )
        else:
            intact = sum(persisted.values()) >= int(receipt["evidence_rows"])
    except (KeyError, OSError, ValueError, pl.exceptions.PolarsError) as exc:
        logger.warning(
            "ST coverage: could not revalidate receipt %s: %s",
            scope.get("scope_id"),
            exc,
        )
        intact = False
    if len(_receipt_integrity_cache) >= _RECEIPT_INTEGRITY_CACHE_LIMIT:
        _receipt_integrity_cache.pop(next(iter(_receipt_integrity_cache)))
    _receipt_integrity_cache[cache_key] = intact
    return intact


def _first_traded_dates(
    config: Config,
    symbols: set[str],
    start: date,
    end: date,
    read_context: ReadContext | None = None,
) -> dict[str, date]:
    """Return first persisted traded bar for each symbol in a set."""
    if not symbols:
        return {}
    if not has_dataset(config, "daily_bars", context=read_context):
        return {}
    try:
        frame = (
            scan_dataset(
                config,
                "daily_bars",
                context=read_context,
                partition_col="trade_date",
                start=start,
                end=end,
                traded_only=True,
            )
            .filter(pl.col("symbol").is_in(sorted(symbols)))
            .select("symbol", "trade_date")
            .group_by("symbol")
            .agg(pl.col("trade_date").min().alias("first_trade_date"))
            .collect(engine="streaming")
        )
    except (FileNotFoundError, OSError, pl.exceptions.PolarsError, ValueError) as exc:
        logger.warning("ST coverage: cannot inspect symbol inception bars: %s", exc)
        return {}
    return {
        row["symbol"]: row["first_trade_date"]
        for row in frame.iter_rows(named=True)
        if row["first_trade_date"] is not None
    }


def compose_st_coverage_receipt(
    config: Config,
    extension_receipt: dict[str, Any],
) -> Path | None:
    """Compose an overlapping deep-history receipt with a newer tail receipt.

    The extension must cover every symbol in the base receipt and overlap its
    end date. Symbols added since the base receipt are accepted only when
    their first persisted traded bar is on or after the extension start; this
    proves that the shorter extension window does not omit a pre-listing
    interval. The base receipt's row total is rechecked before composition.
    """
    parsed_extension = _valid_receipt_scope(extension_receipt)
    if parsed_extension is None:
        return None
    extension_scope, extension_start, extension_end = parsed_extension
    extension_source = extension_scope.get("source")
    if extension_source not in {"baostock", "tushare"}:
        return None
    extension_symbols = set(extension_receipt["completed_symbols"])

    candidates: list[tuple[date, date, dict[str, Any], dict[str, Any]]] = []
    for candidate in _receipts(config):
        parsed_base = _valid_receipt_scope(candidate)
        if parsed_base is None:
            continue
        base_scope, base_start, base_end = parsed_base
        if base_scope.get("scope_id") == extension_scope.get("scope_id"):
            continue
        if base_scope.get("source") != extension_source:
            continue
        base_symbols = set(candidate["completed_symbols"])
        if not base_symbols <= extension_symbols:
            continue
        # The two receipts must overlap; otherwise a calendar interval would
        # be left unproven between the deep receipt and the tail sweep.
        if base_start >= extension_start or base_end < extension_start:
            continue
        candidates.append((base_start, base_end, candidate, base_scope))
    if not candidates:
        return None

    _, _, base_receipt, base_scope = min(
        candidates, key=lambda item: (item[0], -item[1].toordinal())
    )
    base_symbols = set(base_receipt["completed_symbols"])

    # The old receipt schema predates per-symbol counts. Its aggregate count
    # is still a useful tamper check and is sufficient because the receipt is
    # immutable evidence for the zero-row symbols as well.
    base_counts = _st_row_counts(
        config,
        base_scope,
        base_symbols,
    )
    if sum(base_counts.values()) != int(base_receipt.get("evidence_rows", -1)):
        logger.warning(
            "ST coverage: refusing receipt composition; base row total changed (%d != %s)",
            sum(base_counts.values()),
            base_receipt.get("evidence_rows"),
        )
        return None

    added_symbols = extension_symbols - base_symbols
    first_dates = _first_traded_dates(
        config,
        added_symbols,
        base_start,
        extension_end,
    )
    if any(
        first_dates.get(symbol) is None or first_dates[symbol] < extension_start
        for symbol in added_symbols
    ):
        logger.info(
            "ST coverage: cannot compose %s; added symbols lack post-extension inception evidence",
            extension_scope.get("scope_id"),
        )
        return None

    merged_scope = build_st_scope(
        sorted(extension_symbols),
        base_start,
        extension_end,
        universe=str(extension_scope.get("universe", "all_a")),
        source=str(extension_source),
    )
    merged_counts = _st_row_counts(config, merged_scope, extension_symbols)
    receipt = {
        "schema_version": 1,
        "claim": ST_COVERAGE_CLAIM,
        "status": "complete",
        "scope": {key: value for key, value in merged_scope.items() if key != "expected_symbols"},
        "completed_symbols": sorted(extension_symbols),
        "completed_symbols_count": len(extension_symbols),
        "completed_symbols_sha256": symbol_scope_hash(sorted(extension_symbols)),
        "evidence_rows": sum(merged_counts.values()),
        "evidence_rows_by_symbol": dict(sorted(merged_counts.items())),
        "composition": {
            "type": "overlapping_receipts",
            "base_scope_id": base_scope["scope_id"],
            "extension_scope_id": extension_scope["scope_id"],
            "added_symbols_since_base": sorted(added_symbols),
        },
        "published_at": datetime.now(timezone.utc).isoformat(),
    }
    path = _receipt_path(config, str(merged_scope["scope_id"]))
    _atomic_json(path, receipt)
    return path


def _sessions_proven(
    config: Config,
    symbols: list[str],
    start: date,
    end: date,
    read_context: ReadContext | None = None,
) -> bool:
    """Whether every session in the window is backed, one session at a time.

    A session is backed when every name that traded in it has a first-hand ST
    reading for it (:data:`SH_SZ_FIRST_HAND_SOURCES`), or when the names that
    lack one are in an intact historical receipt spanning that session. The
    exchange lists every listed name each day, which is the same claim a sweep
    receipt makes, and the BJ board's window already rests on it. Without
    this the receipt was the only proof, and it ends where the last manual
    sweep stopped: 2026-12-12, every month after 2026-10-09 refused.
    """
    from cnequity.storage.published import published

    if not symbols or start > end or not has_dataset(config, "daily_bars", context=read_context):
        return False
    traded = (
        scan_dataset(
            config,
            "daily_bars",
            context=read_context,
            partition_col="trade_date",
            start=start,
            end=end,
            symbols=symbols,
        )
        .filter(pl.col("volume") > 0)
        .select("symbol", "trade_date")
        .unique()
        .collect(engine="streaming")
    )
    if traded.is_empty():
        return False
    scan = published(config, "trading_status", read_context).scan()
    if scan is None or "source" not in scan.collect_schema().names():
        return False
    read = (
        scan.filter(
            pl.col("symbol").is_in(symbols),
            pl.col("trade_date").is_between(start, end),
            pl.col("source").is_in(SH_SZ_FIRST_HAND_SOURCES),
        )
        .select("symbol", "trade_date")
        .unique()
        .collect(engine="streaming")
    )
    unread = traded.join(read, on=["symbol", "trade_date"], how="anti")
    if unread.is_empty():
        return True
    receipts = []
    for receipt in _receipts(config):
        parsed = _valid_receipt_scope(receipt)
        if parsed is None:
            continue
        scope, scope_start, scope_end = parsed
        if (
            scope.get("evidence_version") == ST_EVIDENCE_VERSION
            and scope.get("source") == "baostock"
            and scope.get("universe") in ST_EVIDENCE_COMPATIBLE_UNIVERSES
        ):
            receipts.append((scope_start, scope_end, set(receipt["completed_symbols"]), receipt))
    # The deepest-reaching receipts first, so one receipt answers for as many
    # sessions as it can and is revalidated once.
    receipts.sort(key=lambda item: (-item[1].toordinal(), item[0]))
    needed: dict[str, tuple[dict[str, Any], set[str]]] = {}
    for session, group in unread.group_by("trade_date"):
        names = set(group["symbol"].to_list())
        day = session[0]
        for scope_start, scope_end, completed, receipt in receipts:
            if scope_start <= day <= scope_end and names <= completed:
                key = receipt["scope"]["scope_id"]
                needed.setdefault(key, (receipt, set()))[1].update(names)
                break
        else:
            return False
    return all(
        _receipt_rows_intact(config, receipt, receipt["scope"], names, read_context)
        for receipt, names in needed.values()
    )


def st_evidence_supported_window(
    config: Config,
    *,
    universe: str = "all_a",
) -> dict[str, Any]:
    """What window this lake can actually back, and what each source offers.

    The gate used to answer one question — "is the whole bar history
    research-ready?" — whose answer is no for every lake that keeps BJ and has
    not bought a vendor, forever. True, and useless: it never says what the
    lake *can* support, so a fresh install reads a permanently red light on
    day one instead of "you can research from here, and it grows by a session
    a day".

    Each source offers its most current intact receipt covering the symbols it
    owns; the lake's window is their intersection. An empty intersection is
    reported as such, with the per-source intervals, because "BJ was observed
    last week and SH/SZ evidence stops a month ago" is a schedule problem the
    operator can fix, and "no window" alone is not.
    """
    symbols = current_st_universe(config, universe=universe)
    by_source: dict[str, dict[str, str]] = {}
    intervals: list[tuple[date, date]] = []
    # Finish the loop even after a source comes up empty. Returning at the
    # first gap threw away the intervals already in hand, and `bse` sorts
    # last: a lake holding a complete 349/349 BJ receipt was told
    # "可背书窗口：无" with nothing said about BJ at all. The verdict is the
    # same either way — every source has to back its own symbols — but
    # "bse covers 09-17..09-18, baostock is ten names short" is a sentence an
    # operator can act on.
    missing: dict | None = None
    for source in ST_EVIDENCE_SOURCES:
        if source == BSE_ST_SOURCE:
            group = [] if _tushare_st_enabled(config) else _bj_symbols(symbols)
            if not group:
                continue
            window = bse_st_observed_window(config, group)
            if window is None:
                missing = missing or {"missing_source": source}
                continue
            best = window
        else:
            group = st_evidence_source_symbols(symbols, source, config=config)
            if not group:
                continue
            best = None
            # How near the best receipt came, for the case where none covers
            # the current universe: "ten newly listed names short" is a
            # schedule fact the operator can act on; "no receipt" is not.
            nearest_short: int | None = None
            for receipt in _receipts(config):
                parsed = _valid_receipt_scope(receipt)
                if parsed is None:
                    continue
                scope, scope_start, scope_end = parsed
                if scope.get("evidence_version") != ST_EVIDENCE_VERSION:
                    continue
                if (
                    scope.get("source") != source
                    or scope.get("universe") not in ST_EVIDENCE_COMPATIBLE_UNIVERSES
                ):
                    continue
                short = len(set(group) - set(receipt.get("completed_symbols", [])))
                if short and (nearest_short is None or short < nearest_short):
                    nearest_short = short
                if short:
                    continue
                # Most current first, then deepest: a lake that ran the sweep
                # twice should be judged on the evidence it has now.
                if best is not None and (scope_end, -scope_start.toordinal()) <= (
                    best[1],
                    -best[0].toordinal(),
                ):
                    continue
                if _receipt_rows_intact(config, receipt, scope, set(group)):
                    best = (scope_start, scope_end)
            if best is None:
                missing = missing or {
                    "missing_source": source,
                    "missing_symbols": nearest_short,
                    "current_symbols": len(group),
                }
                continue
        by_source[source] = {"start": best[0].isoformat(), "end": best[1].isoformat()}
        intervals.append(best)
    if missing is not None:
        return {"window": None, "by_source": by_source, **missing}
    if not intervals:
        return {"window": None, "by_source": by_source, "missing_source": None}
    window_start = max(item[0] for item in intervals)
    window_end = min(item[1] for item in intervals)
    if window_start > window_end:
        return {"window": None, "by_source": by_source, "disjoint": True}
    return {
        "window": {"start": window_start.isoformat(), "end": window_end.isoformat()},
        "by_source": by_source,
    }


def st_evidence_coverage_report(
    config: Config,
    start: date | None = None,
    end: date | None = None,
    *,
    symbols: list[str] | None = None,
    universe: str = "all_a",
    read_context: ReadContext | None = None,
) -> dict[str, Any]:
    """Return whether a complete, current all-A receipt covers the window.

    ``symbols`` narrows the evidence scope for a strict query that explicitly
    selected a subset of all-A names. The default remains the complete current
    all-A scope used by the lake-level research gate.
    """
    symbols = current_st_universe(
        config,
        start=start,
        end=end,
        symbols=symbols,
        universe=universe,
        read_context=read_context,
    )
    unsupported_symbols = st_evidence_unsupported_symbols(
        symbols,
        config=config,
        start=start,
        end=end,
        read_context=read_context,
    )
    supported_symbols = sorted(set(symbols) - set(unsupported_symbols))
    source_groups = {
        source: st_evidence_source_symbols(
            symbols,
            source,
            config=config,
            start=start,
            end=end,
            read_context=read_context,
        )
        for source in ST_EVIDENCE_SOURCES
    }

    best_by_source: dict[str, dict[str, Any]] = {}
    receipt_integrity_failures: set[str] = set()
    for source, source_symbols in source_groups.items():
        if not source_symbols:
            continue
        candidates: list[dict[str, Any]] = []
        for receipt in _receipts(config):
            parsed = _valid_receipt_scope(receipt)
            if parsed is None:
                continue
            scope, scope_start, scope_end = parsed
            if scope.get("evidence_version") != ST_EVIDENCE_VERSION:
                continue
            if (
                scope.get("source") != source
                or scope.get("universe") not in ST_EVIDENCE_COMPATIBLE_UNIVERSES
            ):
                continue
            covered_symbols = set(receipt.get("completed_symbols", []))
            if not set(source_symbols) <= covered_symbols:
                continue
            if start is not None and scope_start > start:
                continue
            if end is not None and scope_end < end:
                continue
            candidates.append(receipt)
        best = None
        for candidate in sorted(
            candidates,
            key=lambda item: (
                date.fromisoformat(item["scope"]["start"]),
                -date.fromisoformat(item["scope"]["end"]).toordinal(),
            ),
        ):
            if _receipt_rows_intact(
                config, candidate, candidate["scope"], set(source_symbols), read_context
            ):
                best = candidate
                break
            receipt_integrity_failures.add(source)
        if (
            best is None
            and source == "baostock"
            and start is not None
            and end is not None
            and _sessions_proven(config, source_symbols, start, end, read_context)
        ):
            scope = {
                "source": "baostock+exchange",
                "start": start.isoformat(),
                "end": end.isoformat(),
                "basis": "session_readings",
            }
            best = {"scope": {**scope, "scope_id": _canonical_hash(scope)}}
            receipt_integrity_failures.discard(source)
        if best is not None:
            best_by_source[source] = best

    required_sources = {source for source, group in source_groups.items() if group}
    missing_sources = required_sources - set(best_by_source)
    receipts_complete = not missing_sources and bool(required_sources)
    if not receipts_complete:
        report = {
            "verified": False,
            "claim": ST_COVERAGE_CLAIM,
            "evidence_version": ST_EVIDENCE_VERSION,
            "requested_start": start.isoformat() if start else None,
            "requested_end": end.isoformat() if end else None,
            "requested_universe": universe,
            "current_symbols": len(symbols),
            "supported_symbols": len(supported_symbols),
            "unsupported_symbols": len(unsupported_symbols),
            "unsupported_exchange_counts": {
                exchange: sum(
                    1 for symbol in unsupported_symbols if parse_symbol(symbol).exchange == exchange
                )
                for exchange in sorted(ST_EVIDENCE_UNSUPPORTED_EXCHANGES)
                if any(parse_symbol(symbol).exchange == exchange for symbol in unsupported_symbols)
            },
            # Unsupported exchanges are a source-capability blocker even when
            # there is no compatible receipt at all. Preserve that fact in the
            # reason so strict readers and the historical validity contract do
            # not reduce BJ to a generic missing-cache message.
            "reason": (
                "unsupported_exchange_symbols"
                if unsupported_symbols
                else (
                    "receipt_data_drift"
                    if receipt_integrity_failures
                    else ("no_current_universe" if not symbols else "no_matching_complete_receipt")
                )
            ),
            "source_coverage": {
                source: {
                    "required_symbols": len(source_groups[source]),
                    "verified": source in best_by_source,
                    "scope_id": (
                        best_by_source[source].get("scope", {}).get("scope_id")
                        if source in best_by_source
                        else None
                    ),
                    "reason": (
                        "receipt_data_drift" if source in receipt_integrity_failures else None
                    ),
                }
                for source in source_groups
                if source_groups[source]
            },
        }
        report.update(_pending_checkpoint_progress(config, start, end, source_groups["baostock"]))
        return report
    unsupported = bool(unsupported_symbols)
    scopes = {source: receipt["scope"] for source, receipt in best_by_source.items()}
    coverage_start = min(scope["start"] for scope in scopes.values())
    coverage_end = max(scope["end"] for scope in scopes.values())
    scope_id = (
        next(iter(scopes.values()))["scope_id"]
        if len(scopes) == 1
        else _canonical_hash({source: scope["scope_id"] for source, scope in scopes.items()})
    )
    return {
        "verified": not unsupported and receipts_complete,
        "claim": ST_COVERAGE_CLAIM,
        "evidence_version": ST_EVIDENCE_VERSION,
        "requested_start": start.isoformat() if start else None,
        "requested_end": end.isoformat() if end else None,
        "requested_universe": universe,
        "coverage_start": coverage_start,
        "coverage_end": coverage_end,
        "current_symbols": len(symbols),
        "supported_symbols": len(supported_symbols),
        "unsupported_symbols": len(unsupported_symbols),
        "unsupported_exchange_counts": {
            exchange: sum(
                1 for symbol in unsupported_symbols if parse_symbol(symbol).exchange == exchange
            )
            for exchange in sorted(ST_EVIDENCE_UNSUPPORTED_EXCHANGES)
            if any(parse_symbol(symbol).exchange == exchange for symbol in unsupported_symbols)
        },
        "supported_coverage_verified": receipts_complete,
        "reason": "unsupported_exchange_symbols" if unsupported else None,
        "scope_id": scope_id,
        "source_coverage": {
            source: {
                "required_symbols": len(source_groups[source]),
                "verified": True,
                "scope_id": receipt["scope"]["scope_id"],
                "coverage_start": receipt["scope"]["start"],
                "coverage_end": receipt["scope"]["end"],
            }
            for source, receipt in best_by_source.items()
        },
    }
