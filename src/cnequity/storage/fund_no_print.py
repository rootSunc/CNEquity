"""Replay approved publisher evidence, independently of suspension status."""

import json
import logging
from datetime import date

import polars as pl

from cnequity.datasets.daily_bars.fund_quotes import report_no_print_symbols
from cnequity.query.parquet_scan import has_dataset, scan_dataset
from cnequity.storage.instrument_catalog import load_curated_instruments
from cnequity.storage.raw_archive import RawArchiveError, RawPayloadArchive

logger = logging.getLogger(__name__)


# Only the cross-check of explicit flat zero prints on both feeds writes
# this ledger tag. An ordinary empty response retains its settlement delay.
DUAL_ZERO_RUN = "step:fund_zero_print"


def _confirmed_zeros(catalog) -> set[tuple[str, date]]:
    from cnequity.domain.market_time import A_SHARE_FINAL_AT, SHANGHAI_TZ
    from equitylake_core import coverage

    attempts = coverage.attempted(catalog).filter(
        (pl.col("dataset") == "daily_bars")
        & (pl.col("run") == DUAL_ZERO_RUN)
        & (pl.col("outcome") == "empty")
    )
    keys = set()
    for symbol, period, at in attempts.select("entity", "period", "at").iter_rows():
        if not symbol or not period or not at:
            continue
        try:
            day = date.fromisoformat(period)
        except ValueError:
            continue
        local = at.astimezone(SHANGHAI_TZ)
        if day < local.date() or (day == local.date() and local.time() >= A_SHARE_FINAL_AT):
            keys.add((symbol, day))
    return keys


def _report_keys(config, start, end) -> set:
    """Replay the existing archived publisher reports independently."""
    directory = config.meta_root / "repairs" / "fund_no_print"
    if not directory.is_dir():
        return set()
    archive = RawPayloadArchive(config.meta_root, enabled=True)
    cache_path = config.meta_root / "stats" / "partition_cache" / "fund_no_print_served.json"
    try:
        cache = json.loads(cache_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        cache = {}
    fresh_cache: dict = {}
    keys = set()
    for path in sorted(directory.glob("*.json")):
        try:
            day = date.fromisoformat(path.stem[:10])
            if (start and day < start) or (end and day > end):
                continue
            proof = json.loads(path.read_text())
            record = proof["archive"]
            if (
                proof.get("schema_version") != 1
                or proof.get("trade_date") != str(day)
                or not isinstance(proof.get("symbols"), list)
            ):
                raise ValueError("invalid fund no-print proof")
            # Every compact decompressed, hashed and parsed all of these
            # publisher reports again (~2.5 s for 232). The answer moves only
            # if the proof or its archived bytes do; a payload outside the
            # lake's meta tree is always re-read.
            stamp = proof_stamp(config.meta_root, path, record)
            entry = cache.get(path.name)
            if stamp is not None and entry is not None and entry.get("stamp") == stamp:
                served = set(entry["served"])
            else:
                served = set(report_no_print_symbols(archive.read(record), record, day))
            if stamp is not None:
                fresh_cache[path.name] = {"stamp": stamp, "served": sorted(served)}
            keys.update((symbol, day) for symbol in proof["symbols"] if symbol in served)
        except (OSError, ValueError, KeyError, TypeError, RawArchiveError) as exc:
            logger.warning("Ignoring unusable fund no-print proof %s: %s", path.name, exc)
    if fresh_cache != cache:
        from equitylake_core.files import write_json_atomic

        try:
            write_json_atomic(cache_path, fresh_cache)
        except OSError as exc:
            logger.debug("fund no-print cache not written: %s", exc)
    return keys


def approved_no_print_keys(config, *, start=None, end=None, read_context=None) -> set:
    """A verified publisher report or two explicit zero prints, within listing bounds."""
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.catalog import CATALOG_FILE
    from equitylake_core.catalog_cache import per_snapshot

    keys = _report_keys(config, start, end)
    root = lake_root(config)
    if read_context is None and (root / CATALOG_FILE).is_file():
        confirmed = per_snapshot(root, "fund_zero_prints", _confirmed_zeros)
        keys.update(
            (symbol, day)
            for symbol, day in confirmed
            if (not start or day >= start) and (not end or day <= end)
        )
    if not keys:
        return set()
    instruments = load_curated_instruments(config, read_context)
    if instruments is None or not {"asset_type", "list_date", "delist_date"} <= set(
        instruments.columns
    ):
        return set()
    wanted = pl.DataFrame(
        sorted(keys), schema={"symbol": pl.String, "trade_date": pl.Date}, orient="row"
    )
    valid = (
        wanted.join(
            instruments.select("symbol", "asset_type", "list_date", "delist_date"), on="symbol"
        )
        .filter(
            pl.col("asset_type").is_in(["etf", "lof"])
            & pl.col("list_date").is_not_null()
            & (pl.col("trade_date") >= pl.col("list_date"))
            & (pl.col("delist_date").is_null() | (pl.col("trade_date") < pl.col("delist_date")))
        )
        .select("symbol", "trade_date")
    )
    if has_dataset(config, "daily_bars", context=read_context) and not valid.is_empty():
        actual = scan_dataset(
            config,
            "daily_bars",
            context=read_context,
            partition_col="trade_date",
            start=valid["trade_date"].min(),
            end=valid["trade_date"].max(),
            symbols=valid["symbol"].unique().to_list(),
        )
        columns = actual.collect_schema().names()
        printed = pl.col("volume") > 0 if "volume" in columns else pl.lit(True)
        if "amount" in columns:
            printed = printed | (pl.col("amount") > 0)
        actual = actual.filter(printed).select("symbol", "trade_date").unique().collect()
        valid = valid.join(actual, on=["symbol", "trade_date"], how="anti")
    return set(valid.iter_rows())


def quiet_fund_keys(config, *, start=None, end=None, read_context=None) -> set:
    """Fund sessions the lake holds as a zero-volume row: listed, and nothing traded.

    TDX files a row for a fund session with no trade (volume and turnover 0,
    the previous close carried). For a fund that row is taken as the answer
    for its session, so it is not owed a bar; a stock's is not, since a stock
    that does not trade is suspended and trading status says so.
    """
    instruments = load_curated_instruments(config, read_context)
    if instruments is None or not {"asset_type", "list_date", "delist_date"} <= set(
        instruments.columns
    ):
        return set()
    funds = instruments.filter(
        pl.col("asset_type").is_in(["etf", "lof"]) & pl.col("list_date").is_not_null()
    ).select("symbol", "list_date", "delist_date")
    if funds.is_empty() or not has_dataset(config, "daily_bars", context=read_context):
        return set()
    try:
        rows = scan_dataset(
            config,
            "daily_bars",
            context=read_context,
            partition_col="trade_date",
            start=start,
            end=end,
            symbols=funds["symbol"].unique().to_list(),
        )
        columns = rows.collect_schema().names()
    except FileNotFoundError:  # no bars in the window: nothing quiet to excuse
        return set()
    if "volume" not in columns:
        return set()
    quiet = pl.col("volume").fill_null(0) == 0
    if "amount" in columns:
        quiet = quiet & (pl.col("amount").fill_null(0) == 0)
    keys = (
        rows.select("symbol", "trade_date", "volume", *(["amount"] if "amount" in columns else []))
        .group_by("symbol", "trade_date")
        # Every source's row for the session says nothing traded.
        .agg(quiet.all().alias("_quiet"))
        .filter(pl.col("_quiet"))
        .select("symbol", "trade_date")
        .collect()
        .join(funds, on="symbol")
        .filter(
            (pl.col("trade_date") >= pl.col("list_date"))
            & (pl.col("delist_date").is_null() | (pl.col("trade_date") < pl.col("delist_date")))
        )
        .select("symbol", "trade_date")
    )
    return set(keys.iter_rows())


def proof_stamp(meta_root, proof_path, record) -> list | None:
    """Identity of a proof and the archived bytes it names, or None if unknowable."""
    from pathlib import Path

    from cnequity.storage.raw_archive import RawArchiveError, RawPayloadArchive

    if not isinstance(record, dict) or not record.get("payload_path"):
        return None
    payload = (Path(meta_root) / str(record["payload_path"])).resolve()
    try:
        payload.relative_to(Path(meta_root).resolve())
        proof_info = proof_path.stat()
        # The loose payload, or the day's pack once the day is packed.
        payload_info = RawPayloadArchive(meta_root).stored_stat(str(record["payload_path"]))
    except (OSError, ValueError, RawArchiveError):
        return None
    if payload_info is None:
        return None
    return [
        proof_info.st_size,
        proof_info.st_mtime_ns,
        proof_info.st_ctime_ns,
        str(record.get("payload_sha256", "")),
        payload_info.st_size,
        payload_info.st_mtime_ns,
        payload_info.st_ctime_ns,
    ]
