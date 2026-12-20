"""Daily bars fetched on the spot when there is no lake.

``cne.bars()`` reads the lake when one is configured. With no lake it comes
here: TDX first, Sina for a name TDX does not serve, cached under
``~/.cache/cnequity/bars`` so a second call the same day does not ask again.
Nothing is written to a lake.

The rows are unadjusted vendor bars. Adjustment, the historical universe and
point-in-time fundamentals stay lake work: ``adjust=`` without a lake is
refused rather than guessed.
"""

from __future__ import annotations

import logging
import os
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl

from cnequity.domain.market_time import SHANGHAI_TZ, shanghai_today
from cnequity.realtime._symbols import asset

logger = logging.getLogger(__name__)

MAX_SYMBOLS = 50
DEFAULT_DAYS = 60
CACHE_ENV = "CNE_BARS_CACHE"


class LiveBarsUnavailable(RuntimeError):
    """The live path cannot answer this bars request."""


def cache_root() -> Path:
    override = os.environ.get(CACHE_ENV)
    return Path(override).expanduser() if override else Path.home() / ".cache" / "cnequity" / "bars"


def _config():
    from cnequity.config import Config

    root = cache_root() / "_limits"
    root.mkdir(parents=True, exist_ok=True)
    return Config(data_root=root)


def _day(value) -> date | None:
    if value is None or isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def window(start, end) -> tuple[date, date]:
    end_d = _day(end) or shanghai_today()
    start_d = _day(start) or (end_d - timedelta(days=DEFAULT_DAYS))
    if start_d > end_d:
        raise LiveBarsUnavailable(f"start {start_d} is after end {end_d}")
    return start_d, end_d


def _guard(symbols: list[str], adjust: str | None) -> None:
    if adjust is not None:
        raise LiveBarsUnavailable(
            "adjust= needs a lake: adjustment factors are derived there. "
            "Build one with `cne init`, or call bars() without adjust for unadjusted prices."
        )
    if not symbols:
        raise LiveBarsUnavailable("bars() needs at least one symbol")
    if len(symbols) > MAX_SYMBOLS:
        raise LiveBarsUnavailable(
            f"without a lake, bars() fetches at most {MAX_SYMBOLS} symbols, got {len(symbols)}. "
            "Build a lake for a cross-section."
        )


def _cache_path(symbol: str, start: date, end: date) -> Path:
    safe = symbol.replace(".", "_")
    return cache_root() / f"{safe}_{start.isoformat()}_{end.isoformat()}.parquet"


def _read_cache(symbol: str, start: date, end: date) -> pl.DataFrame | None:
    path = _cache_path(symbol, start, end)
    if not path.is_file():
        return None
    # Same Shanghai calendar day: the vendor's history for completed sessions does not move.
    written = datetime.fromtimestamp(path.stat().st_mtime, SHANGHAI_TZ).date()
    if written != shanghai_today():
        return None
    return pl.read_parquet(path)


def _write_cache(symbol: str, start: date, end: date, frame: pl.DataFrame) -> None:
    path = _cache_path(symbol, start, end)
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(path)


def _stamp(frame: pl.DataFrame) -> pl.DataFrame:
    if frame.is_empty():
        return frame
    cols = [pl.lit("live").alias("origin")]
    if "source" not in frame.columns:
        cols.append(pl.lit("tdx_protocol").alias("source"))
    return frame.with_columns(cols)


def _fetch_stocks(symbols: list[str], start: date, end: date, config) -> pl.DataFrame:
    from cnequity.datasets.daily_bars.sina import fetch_daily_bars_sina
    from cnequity.datasets.daily_bars.tdx import fetch_daily_bars

    frames: list[pl.DataFrame] = []
    missing = list(symbols)
    try:
        tdx = fetch_daily_bars(
            symbols,
            start,
            end,
            rate_limit=config.tdx_rate_limit_spec(),
            allow_mock=config.tdx_allow_mock,
            config=config,
        )
        if tdx.height:
            frames.append(tdx)
            have = set(tdx["symbol"].unique().to_list())
            missing = [symbol for symbol in symbols if symbol not in have]
    except Exception as exc:  # noqa: BLE001 — Sina is the fallback, not a silent empty
        logger.info("live bars: TDX missed %s (%s); trying Sina", symbols, exc)

    for symbol in missing:
        try:
            sina = fetch_daily_bars_sina(symbol, start=start, end=end, config=config)
        except Exception as exc:  # noqa: BLE001
            logger.info("live bars: Sina missed %s (%s)", symbol, exc)
            continue
        if sina.height:
            if "source" not in sina.columns:
                sina = sina.with_columns(pl.lit("sina").alias("source"))
            frames.append(sina)
    if not frames:
        return pl.DataFrame()
    return pl.concat(frames, how="diagonal_relaxed")


def _fetch_indices(symbols: list[str], start: date, end: date, config) -> pl.DataFrame:
    from cnequity.datasets.index_bars.source import fetch_index_bars

    frame = fetch_index_bars(
        start,
        end,
        config=config,
        allow_mock=config.tdx_allow_mock,
        rate_limit=config.tdx_rate_limit_spec(),
    )
    if frame.is_empty():
        return frame
    return frame.filter(pl.col("symbol").is_in(symbols))


def live_bars(
    client,
    symbols: str | list[str],
    *,
    start=None,
    end=None,
    adjust: str | None = None,
    include_now: bool = False,
) -> pl.DataFrame:
    """Unadjusted daily bars for *symbols*, fetched now and cached for the day."""
    queries = [symbols] if isinstance(symbols, str) else list(symbols)
    resolved = list(dict.fromkeys(client._market.resolve(queries)))
    _guard(resolved, adjust)
    start_d, end_d = window(start, end)
    config = _config()

    parts: list[pl.DataFrame] = []
    need_fetch_stocks: list[str] = []
    need_fetch_indices: list[str] = []
    for symbol in resolved:
        cached = _read_cache(symbol, start_d, end_d)
        if cached is not None:
            parts.append(cached)
        elif asset(symbol) == "index":
            need_fetch_indices.append(symbol)
        else:
            need_fetch_stocks.append(symbol)

    if need_fetch_stocks:
        fetched = _stamp(_fetch_stocks(need_fetch_stocks, start_d, end_d, config))
        for symbol in need_fetch_stocks:
            piece = fetched.filter(pl.col("symbol") == symbol) if fetched.height else fetched
            if piece.height:
                _write_cache(symbol, start_d, end_d, piece)
                parts.append(piece)
    if need_fetch_indices:
        fetched = _stamp(_fetch_indices(need_fetch_indices, start_d, end_d, config))
        for symbol in need_fetch_indices:
            piece = fetched.filter(pl.col("symbol") == symbol) if fetched.height else fetched
            if piece.height:
                _write_cache(symbol, start_d, end_d, piece)
                parts.append(piece)

    history = pl.concat(parts, how="diagonal_relaxed") if parts else pl.DataFrame()
    if include_now:
        from cnequity.realtime.bars import _with_now

        history = _with_now(client, history, resolved, adjust=None, end=end_d)
        if history.height and "origin" in history.columns:
            history = history.with_columns(
                pl.when(pl.col("origin") == "lake")
                .then(pl.lit("live"))
                .otherwise(pl.col("origin"))
                .alias("origin")
            )
    if not history.height:
        raise LiveBarsUnavailable(
            f"no daily bars for {resolved} in {start_d}..{end_d}; "
            "the vendors returned nothing. Build a lake for delisted history."
        )
    return history.sort("symbol", "trade_date", maintain_order=True)
