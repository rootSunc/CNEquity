"""Local evidence for derivative ingestion and derived dependency invalidation.

Receipts describe the downloaded, validated rows, not the entire live market.
They are usable only while their content matches committed rows. Unknown or
rejected sessions are durable debt, including outside the reconciliation tail.
"""

from __future__ import annotations

import hashlib
import json
import time
from datetime import date
from pathlib import Path

import polars as pl

from equitylake_core.files import write_json_atomic

VERSION = 1
#: What the readers' parse produces. Bump it, or one reader's entry in
#: ``PARSER_VERSIONS``, only when the rows parsed from the same file change;
#: a refactor that moves or reformats code leaves receipts valid.
PARSER_VERSION = 1
#: Per (dataset, exchange) overrides, so one reader's change reparses only it.
PARSER_VERSIONS: dict[tuple[str, str], int] = {
    # Sina's DCE history: a session repeating the last trade reads as no trade.
    ("futures_bars", "DCE"): 3,
}
# Before 2026-12 the receipt named a hash of the parser source files, which
# moved with every refactor. These two were taken after the last change to
# parsed output (blank cells kept null, 2026-11-09) and parse as version 1.
V1_SOURCE_HASHES = frozenset(
    {
        "93769323ce13ddb74ceb3b4c61a2b975bcd31ac261cf6e04bee167a4d83262a4",
        "bc3870bd7e8634cf5182907208acc0262c112384a6b46f76cc842ea2a10c820a",
    }
)
# Recorded immediately before the 2026 CZCE expiry-row / HTTP 567 repair.
# The only bar parser changed in that repair is CZCE options. Existing row
# identities still have to match before a receipt can be reused.
PRE_CZCE_EXPIRY_REPAIR_PARSER = "021303a3be1773e5c80ee8b03bc8d4f9e813cf1b43251d4f0af26409c14f1590"
# Extending the offline SHFE annual-workbook year allowlist does not alter
# any daily-file parser; daily receipts from immediately before that change
# remain valid if their canonical row identities still match.
PRE_2004_ARCHIVE_PARSER = "6eed06d3a7c36058315c435e3d7d43f08a42b4b356e31f9fb894ba8a36d9663c"
# Last daily parser identity before excluding the offline annual reader from
# the daily-file fingerprint. Its rows still need an exact content match.
PRE_ARCHIVE_DECOUPLING_PARSER = "6defea465c530310b260c6c0d42cb9919a3c3610016a0ba201fc1e1c5b65e9c1"
# Adding INE's separate 2018 futures file changes only the SHF route for
# those sessions. Other previously captured rows remain valid on exact match.
PRE_INE_2018_ROUTE_PARSER = "9dd704704f99b99f9e5539b0ef1103cbb7714d2e83611ce06fb89dd73b8e2e30"
# Historical receipts preceded later reader refactoring. Reuse this hash
# only for the validated dates and routes below, with exact row matching.
PRE_HISTORICAL_READER_REFACTOR_PARSER = (
    "7ecb159fb455912cb82a2a7bc7b14885dbe82c6f1f2443d09f6b506a87442115"
)


#: Parsed receipts keyed by path, kept while the file's bytes are unchanged.
#: A readiness pass reads tens of thousands of these; the files themselves
#: change only when a session is fetched or settled. Size and mtime are not
#: enough: Windows can rewrite a same-size receipt without moving mtime.
_JSON: dict[Path, tuple[bytes, dict]] = {}


def read_json(path: Path) -> dict:
    try:
        raw = path.read_bytes()
    except OSError:
        _JSON.pop(path, None)
        return {}
    digest = hashlib.sha256(raw).digest()
    hit = _JSON.get(path)
    if hit is not None and hit[0] == digest:
        return dict(hit[1])
    try:
        value = json.loads(raw)
        parsed = value if isinstance(value, dict) else {}
    except ValueError:
        parsed = {}
    if len(_JSON) > 65_536:
        _JSON.clear()
    _JSON[path] = (digest, parsed)
    return dict(parsed)


def parser_version(dataset: str, exchange: str) -> str:
    """The receipt label of the parser that reads *dataset* from *exchange*."""
    return f"v{PARSER_VERSIONS.get((dataset, exchange), PARSER_VERSION)}"


def _parser_current(dataset: str, exchange: str, parser: object) -> bool:
    current = parser_version(dataset, exchange)
    return parser == current or (current == "v1" and parser in V1_SOURCE_HASHES)


def row_identity(frame: pl.DataFrame) -> str:
    columns = sorted(set(frame.columns) - {"fetched_at", "data_version", "source"})
    content = frame.select(columns).sort("symbol").write_json()
    return hashlib.sha256(content.encode()).hexdigest()


def receipt_path(config, dataset: str, day: date, exchange: str) -> Path:
    return config.meta_root / "derivatives" / dataset / day.isoformat() / f"{exchange}.json"


def record_session(
    config,
    dataset: str,
    day: date,
    exchange: str,
    frame: pl.DataFrame | None,
    *,
    error: str | None = None,
    original_rows: int | None = None,
) -> None:
    receipt = {
        "version": VERSION,
        "parser": parser_version(dataset, exchange),
        "captured_at": time.time(),
        "date": day.isoformat(),
        "exchange": exchange,
        "route": getattr(config, "futures_dce_route", "sina") if exchange == "DCE" else "official",
        "state": "owed" if error or frame is None or frame.is_empty() else "captured",
        "error": error,
    }
    if frame is not None and not frame.is_empty():
        receipt.update(
            rows=frame.height,
            original_rows=original_rows or frame.height,
            rejected_rows=(original_rows or frame.height) - frame.height,
            symbols=sorted(frame["symbol"].unique().to_list()),
            identity=row_identity(frame),
        )
    write_json_atomic(receipt_path(config, dataset, day, exchange), receipt)


def session_matches(config, dataset: str, day: date, exchange: str, frame: pl.DataFrame) -> bool:
    receipt = read_json(receipt_path(config, dataset, day, exchange))
    route = getattr(config, "futures_dce_route", "sina") if exchange == "DCE" else "official"
    needs_ine_2018_route = (
        dataset == "futures_bars"
        and exchange == "SHF"
        and date(2018, 3, 26) <= day <= date(2018, 12, 31)
    )
    return (
        receipt.get("version") == VERSION
        and receipt.get("state") in {"captured", "committed"}
        and (
            _parser_current(dataset, exchange, receipt.get("parser"))
            or (
                not needs_ine_2018_route
                and (
                    receipt.get("parser") == PRE_INE_2018_ROUTE_PARSER
                    or (
                        receipt.get("parser") == PRE_HISTORICAL_READER_REFACTOR_PARSER
                        and date(2026, 7, 1) <= day <= date(2026, 8, 24)
                        and (dataset, exchange)
                        in {
                            ("futures_bars", "CZC"),
                            ("futures_bars", "CFE"),
                            ("futures_bars", "GFE"),
                            ("futures_bars", "SHF"),
                            ("option_bars", "CFE"),
                            ("option_bars", "GFE"),
                            ("option_bars", "SHF"),
                        }
                    )
                    or receipt.get("parser") == PRE_ARCHIVE_DECOUPLING_PARSER
                    or receipt.get("parser") == PRE_2004_ARCHIVE_PARSER
                    or (
                        receipt.get("parser") == PRE_CZCE_EXPIRY_REPAIR_PARSER
                        and (dataset, exchange) != ("option_bars", "CZC")
                    )
                )
            )
        )
        and receipt.get("route") == route
        and not frame.is_empty()
        and receipt.get("identity") == row_identity(frame)
    )


def _pending(config, dataset: str, through: date):
    import os

    root = config.meta_root / "derivatives" / dataset
    stamps = []
    paths = []
    if root.is_dir():
        with os.scandir(root) as days:
            for day in days:
                if not day.is_dir():
                    continue
                try:
                    if date.fromisoformat(day.name) > through:
                        continue
                except ValueError:
                    continue
                with os.scandir(day.path) as entries:
                    for entry in entries:
                        if not entry.name.endswith(".json"):
                            continue
                        try:
                            info = entry.stat()
                        except OSError:
                            continue
                        paths.append(Path(entry.path))
                        stamps.append((day.name, entry.name, info.st_mtime_ns, info.st_size))
    order = sorted(range(len(paths)), key=lambda i: (stamps[i][0], stamps[i][1]))
    paths = [paths[i] for i in order]
    stamps = [stamps[i] for i in order]
    cache_name = f"pending-{dataset}-{through.isoformat()}"
    cached = _load_pending(config, cache_name, tuple(stamps))
    if cached is not None:
        return cached
    found = []
    for path in paths:
        receipt = read_json(path)
        if receipt.get("state") in {"owed", "captured"}:
            found.append((path, receipt))
    _save_pending(config, cache_name, tuple(stamps), found)
    return found


def _load_pending(config, name: str, stamps: tuple):
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    stored = snapshot_store.load_any(lake_root(config), name)
    if snapshot_store.is_miss(stored) or not isinstance(stored, dict) or stored.get("version") != 1:
        return None
    if stored.get("stamps") != stamps:
        return None
    rows = stored.get("rows")
    if not isinstance(rows, list):
        return None
    return [(Path(path), dict(receipt)) for path, receipt in rows]


def _save_pending(config, name: str, stamps: tuple, found: list) -> None:
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core import snapshot_store

    snapshot_store.save_any(
        lake_root(config),
        name,
        {
            "version": 1,
            "stamps": stamps,
            "rows": [(str(path), dict(receipt)) for path, receipt in found],
        },
    )


def _committed_frames(config, dataset: str, dates: list[date]) -> dict:
    from cnequity.domain.canonical import dedupe_lazy_by_primary_key
    from cnequity.storage.published import published

    scan = published(config, dataset).scan()
    if scan is None or not dates:
        return {}
    frame = dedupe_lazy_by_primary_key(
        scan.filter(pl.col("trade_date").is_in(dates)), dataset
    ).collect()
    # The SHF route publishes both SHF and INE, so its existing receipt
    # describes the combined rows. An INE-only historical import can also
    # carry its own receipt without replacing that SHF evidence.
    published = frame.with_columns(pl.col("exchange").replace({"INE": "SHF"}).alias("_publisher"))
    frames = {
        key: part.drop("_publisher")
        for key, part in published.partition_by(["trade_date", "_publisher"], as_dict=True).items()
    }
    frames.update(
        {
            key: part
            for key, part in frame.filter(pl.col("exchange") == "INE")
            .partition_by(["trade_date", "exchange"], as_dict=True)
            .items()
        }
    )
    return frames


def quarantine_path(config, dataset: str, day: date, exchange: str) -> Path:
    """Where the rows of a session that broke the bar invariants are kept."""
    return (
        config.meta_root
        / "derivatives"
        / "quarantine"
        / dataset
        / day.isoformat()
        / f"{exchange}.parquet"
    )


def _only_known_anomalies(config, dataset: str, day: date, exchange: str) -> bool:
    """The session's quarantined rows are all ones the exchange itself published so.

    Judged against today's list, so a receipt written before a row was listed
    stops being owed without a refetch, which would serve the same bytes.
    """
    from cnequity.domain.derivatives import PUBLISHED_FUTURES_ANOMALIES

    known = PUBLISHED_FUTURES_ANOMALIES.get(day)
    path = quarantine_path(config, dataset, day, exchange)
    if not known or not path.is_file():
        return False
    try:
        rejected = set(pl.read_parquet(path, columns=["symbol"])["symbol"].to_list())
    except (OSError, pl.exceptions.PolarsError):
        return False
    return bool(rejected) and rejected <= known


#: Days a Sina DCE session can still change: the daily batch quote serves the
#: latest one, the per-contract history the rest.
SINA_SETTLED_AFTER_DAYS = 7


def _vendor_limit(exchange: str, receipt: dict, day: date, through: date) -> bool:
    """Quarantined rows of an older Sina DCE session: a limit of the source, not debt.

    Sina's per-contract history is a fixed record, so asking again serves the
    same rows. Some it serves cannot be true (fields of different days on one
    row, a close outside the candle); they stay quarantined, and the session
    keeps the rest without staying owed. Decided 2026-12-19 for the 27
    sessions of 2018-2021 left after copies of the last trade were read as
    no trade.
    """
    return (
        exchange == "DCE"
        and receipt.get("route") == "sina"
        and (through - day).days > SINA_SETTLED_AFTER_DAYS
    )


#: Datasets whose sessions are owed by per-exchange receipts, not by the planner.
RECEIPT_DATASETS = ("futures_bars", "option_bars")


def owed_receipts(config, dataset: str, start: date, end: date) -> list[tuple[date, str]]:
    """The (session, exchange) receipts in [*start*, *end*] still owed for want of rows.

    Only ``owed`` receipts: one ``captured`` but not matching what is
    published is a refetch away, not unanswerable.
    """
    return sorted(
        (date.fromisoformat(path.parent.name), path.stem)
        for path, receipt in _counted(config, dataset, end)
        if receipt.get("state") == "owed" and date.fromisoformat(path.parent.name) >= start
    )


def mark_receipts(
    config, dataset: str, keys: list[tuple[date, str]], *, lost: bool, note: str | None, run: str
) -> None:
    """Record receipts *keys* ``lost`` with *note*, or (not *lost*) owed again.

    A lost receipt is no debt; a later fetch that returns rows replaces it
    like any other receipt.
    """
    for day, exchange in keys:
        path = receipt_path(config, dataset, day, exchange)
        receipt = read_json(path)
        if lost:
            receipt.update(state="lost", note=note, lost_by=run)
        else:
            receipt.update(state="owed", withdrawn_by=run)
        write_json_atomic(path, receipt)


def lost_receipts(config, dataset: str, start: date, end: date) -> list[tuple[date, str]]:
    """The receipts in [*start*, *end*] recorded ``lost``."""
    root = config.meta_root / "derivatives" / dataset
    return sorted(
        (date.fromisoformat(p.parent.name), p.stem)
        for p in root.glob("*/*.json")
        if start <= date.fromisoformat(p.parent.name) <= end and read_json(p).get("state") == "lost"
    )


def _counted(config, dataset: str, through: date) -> list[tuple[Path, dict]]:
    """Pending receipts through *through* that a fetch could still settle."""
    from cnequity.datasets.derivatives.shfe import INE_DIRECT_LAST_SESSION
    from cnequity.domain.derivatives import UNPUBLISHED_FUTURES_SESSIONS

    # A day the exchange never published is not a debt any fetch can pay, and
    # neither is an INE receipt after INE's own route ended: from 2019 its
    # contracts arrive in the SHFE file, whose SHF receipt covers them. One such
    # receipt, left on 2021-07-28 by an older routing, stayed owed forever.
    unpublished = UNPUBLISHED_FUTURES_SESSIONS if dataset == "futures_bars" else {}

    def owes(path: Path) -> bool:
        day = date.fromisoformat(path.parent.name)
        if path.stem == "INE" and day > INE_DIRECT_LAST_SESSION:
            return False
        return day not in unpublished.get(path.stem, ())

    def settled(path: Path, receipt: dict) -> bool:
        if receipt.get("error") != "rows quarantined":
            return False
        day = date.fromisoformat(path.parent.name)
        return _only_known_anomalies(config, dataset, day, path.stem) or _vendor_limit(
            path.stem, receipt, day, through
        )

    return [(p, r) for p, r in _pending(config, dataset, through) if owes(p) and not settled(p, r)]


def owed_sessions(config, dataset: str, through: date) -> list[date]:
    pending = _counted(config, dataset, through)
    dates = [date.fromisoformat(p.parent.name) for p, r in pending if r.get("state") == "captured"]
    frames = _committed_frames(config, dataset, dates)
    return sorted(
        {
            date.fromisoformat(p.parent.name)
            for p, r in pending
            if r.get("state") == "owed"
            or not session_matches(
                config,
                dataset,
                date.fromisoformat(p.parent.name),
                p.stem,
                frames.get((date.fromisoformat(p.parent.name), p.stem), pl.DataFrame()),
            )
        }
    )


def receipt_stamp(root: Path) -> tuple:
    """File stamps of JSON receipts under *root*, for cache keys that follow those files."""
    import os

    stamps = []
    if not root.is_dir():
        return ()
    with os.scandir(root) as entries:
        children = list(entries)
    files = [entry for entry in children if entry.is_file() and entry.name.endswith(".json")]
    dirs = [entry for entry in children if entry.is_dir()]
    for entry in files:
        try:
            info = entry.stat()
        except OSError:
            continue
        stamps.append((entry.name, info.st_mtime_ns, info.st_size))
    for day in dirs:
        with os.scandir(day.path) as entries:
            for entry in entries:
                if not entry.name.endswith(".json"):
                    continue
                try:
                    info = entry.stat()
                except OSError:
                    continue
                stamps.append((f"{day.name}/{entry.name}", info.st_mtime_ns, info.st_size))
    stamps.sort()
    return tuple(stamps)


def confirm_receipts(config, dataset: str) -> None:
    """Called after revision publication; a download alone cannot settle debt."""
    pending = _pending(config, dataset, date.max)
    dates = [date.fromisoformat(p.parent.name) for p, r in pending if r.get("state") == "captured"]
    frames = _committed_frames(config, dataset, dates)
    for path, receipt in pending:
        day = date.fromisoformat(path.parent.name)
        if session_matches(
            config, dataset, day, path.stem, frames.get((day, path.stem), pl.DataFrame())
        ):
            write_json_atomic(path, {**receipt, "state": "committed"})
