"""The A-share market as the realtime client asks it: symbols, boards, the session, the lake.

**Symbols.** A user types ``600519``, ``600519.SH``, ``sh600519``,
``600519.SS``, ``贵州茅台``, ``茅台`` or ``gzmt``; all resolve to
``600519.SH``. A bare code takes its exchange from its number (6 and 5 are
Shanghai, 92/43/83/87 Beijing, the rest Shenzhen). ``000001`` is 平安银行:
an index is asked for with its suffix (``000001.SH``) or ``kind="index"``.
A name is looked up in the lake's ``instruments`` first, then on Tencent's
search box (full names and pinyin, :mod:`.search`), then by a partial match in
the lake; one that matches several securities is refused with the candidates.

**The session.** From the bundled exchange calendar and the Beijing clock:
9:15 opening auction, 9:25 a pause, 9:30-11:30 and 13:00-14:57 continuous,
14:57 closing auction, closed from 15:00. The fixed-price trading after the
close on STAR and ChiNext does not move a price, so it is not a live state.
Before 9:15, and on a day with no session, quotes describe the last session,
and that is the session's date.

**The lake.** When a lake is there, it fills what a source left out: the
name, the day's price limits (``limit_prices``), and from the latest share
counts on or before the session (``share_structure``) the float and total
market caps and the turnover rate. With no lake every source column still
comes through; only these stay null where the source had none.
"""

from __future__ import annotations

import logging
import os
import re
import threading
from collections.abc import Callable, Sequence
from datetime import date, datetime, time, timedelta
from pathlib import Path

import polars as pl

from cnequity.domain.holidays_cn import exchange_may_open
from cnequity.domain.market_time import SHANGHAI_ZONE, shanghai_now
from cnequity.domain.symbols import PREFIX_WHITELIST
from cnequity.realtime.search import Hit
from equitylake_core.realtime import RealtimeUnavailable, Session, UnknownSymbol
from equitylake_core.source import FetchError

logger = logging.getLogger(__name__)

#: Vendor prefixes on a short name: ex-dividend / ex-rights / both, and a new
#: listing's first day (N) and following days without limits (C).
_FLAG = re.compile(r"^(XD|XR|DR|N|C)(?=[^\x00-\x7f])")
_CODE = re.compile(r"^(?P<code>\d{6})(?:\.(?P<suffix>SH|SZ|BJ|SS))?$", re.IGNORECASE)
_PREFIXED = re.compile(r"^(?P<prefix>SH|SZ|BJ)(?P<code>\d{6})$", re.IGNORECASE)

#: Boards :meth:`AShareMarket.universe` knows: which listed securities each takes.
_STOCK = pl.col("asset_type") == "stock"
BOARDS: dict[str, pl.Expr] = {
    "all": _STOCK,
    "sh": _STOCK & pl.col("symbol").str.ends_with(".SH"),
    "sz": _STOCK & pl.col("symbol").str.ends_with(".SZ"),
    "bj": _STOCK & pl.col("symbol").str.ends_with(".BJ"),
    "main": _STOCK & pl.col("symbol").str.contains(r"^(60|00)\d{4}\.(SH|SZ)$"),
    "chinext": _STOCK & pl.col("symbol").str.contains(r"^30\d{4}\.SZ$"),
    "star": _STOCK & pl.col("symbol").str.contains(r"^68\d{4}\.SH$"),
    "etf": pl.col("asset_type") == "etf",
}

_OPEN_AUCTION = time(9, 15)
_PAUSE = time(9, 25)
_MORNING = (time(9, 30), time(11, 30))
_AFTERNOON = (time(13, 0), time(14, 57))
_CLOSE = time(15, 0)


def infer_symbol(code: str, *, kind: str | None = None) -> str:
    """The lake symbol of a bare six-digit *code*."""
    if kind == "index":
        if code.startswith("399"):
            return f"{code}.SZ"
        if code.startswith("899"):
            return f"{code}.BJ"
        return f"{code}.SH"
    if code.startswith(PREFIX_WHITELIST["BJ"]):
        return f"{code}.BJ"
    if code.startswith(("6", "5", "900", "11")):
        return f"{code}.SH"
    return f"{code}.SZ"


def _uncut(name: str | None, flag: str | None, listed: str | None) -> str | None:
    """The lake's name where the vendor's lost its end to a flag.

    Tencent's names hold four characters, prefix included: ``XD贵州茅`` is
    贵州茅台 on its ex-dividend day. The vendor's name wins otherwise, as it
    follows a rename (an ST added or removed) before the lake does.
    """
    if flag and name and listed and len(listed) > len(name) and listed.startswith(name):
        return listed
    return name


def strip_flag(name: str | None) -> tuple[str | None, str | None]:
    """``("贵州茅", "XD")`` from ``"XD贵州茅"``: the name and its vendor flag."""
    if not name:
        return None, None
    match = _FLAG.match(name)
    if match is None:
        return name, None
    return name[match.end() :], match.group(1)


def previous_session(day: date) -> date:
    """The last session before *day* on the bundled calendar."""
    candidate = day - timedelta(days=1)
    for _ in range(40):
        if exchange_may_open(candidate):
            return candidate
        candidate -= timedelta(days=1)
    return day - timedelta(days=1)


def session_at(now: datetime) -> Session:
    """The A-share session at *now*."""
    local = shanghai_now(now)
    day, clock = local.date(), local.time()
    if not exchange_may_open(day):
        return Session(previous_session(day), "non_trading_day")
    if clock < _OPEN_AUCTION:
        return Session(previous_session(day), "pre_open")
    if clock < _PAUSE:
        return Session(day, "opening_auction")
    if _MORNING[0] <= clock < _MORNING[1] or _AFTERNOON[0] <= clock < _AFTERNOON[1]:
        return Session(day, "continuous")
    if _AFTERNOON[1] <= clock < _CLOSE:
        return Session(day, "closing_auction")
    if clock >= _CLOSE:
        return Session(day, "closed")
    return Session(day, "break")


def user_cache_dir() -> Path:
    base = os.environ.get("XDG_CACHE_HOME") or str(Path.home() / ".cache")
    return Path(base) / "cnequity" / "realtime"


class AShareMarket:
    """:class:`equitylake_core.realtime.RealtimeMarket` for SH, SZ and BJ.

    *config* is the lake's (``None``: no lake). *search* looks a name up
    (``None``: lake only). *listing* fetches the current listing when the lake
    has none, for :meth:`universe` and partial names; it is kept for the day
    in *cache_dir*.
    """

    timezone = SHANGHAI_ZONE

    def __init__(
        self,
        config=None,
        *,
        search: Callable[[str], list[Hit]] | None = None,
        listing: Callable[[], pl.DataFrame] | None = None,
        cache_dir: Path | None = None,
        clock: Callable[[], datetime] = shanghai_now,
    ):
        self.config = config
        self._search = search
        self._listing = listing
        self._cache_dir = cache_dir or user_cache_dir()
        self._clock = clock
        self._lock = threading.Lock()
        self._directory: tuple[date, pl.DataFrame] | None = None
        self._extras: dict[date, tuple[pl.DataFrame | None, pl.DataFrame | None]] = {}

    # --- symbols ----------------------------------------------------------

    def resolve(self, queries: Sequence[str], *, kind: str | None = None) -> list[str]:
        return [self._resolve_one(query.strip(), kind) for query in queries]

    def _resolve_one(self, query: str, kind: str | None) -> str:
        match = _CODE.match(query)
        if match:
            suffix = (match.group("suffix") or "").upper()
            if suffix:
                return f"{match.group('code')}.{'SH' if suffix == 'SS' else suffix}"
            return infer_symbol(match.group("code"), kind=kind)
        match = _PREFIXED.match(query)
        if match:
            return f"{match.group('code')}.{match.group('prefix').upper()}"
        return self._by_name(query, kind)

    def _by_name(self, query: str, kind: str | None) -> str:
        listing = self.directory(fetch=False)
        listed = None
        if listing is not None and kind != "index":
            listed = listing.filter(pl.col("delist_date").is_null())
            exact = listed.filter(pl.col("short_name") == query)["symbol"].to_list()
            if len(exact) == 1:
                return exact[0]
        hits: list[Hit] = []
        if self._search is not None:
            try:
                hits = self._search(query)
            except (FetchError, OSError) as exc:
                logger.info("name search for %r failed: %s", query, exc)
        if kind == "index":
            hits = [hit for hit in hits if hit.kind == "index"]
        lowered = query.lower()
        exact_hits = [hit for hit in hits if lowered in (hit.name.lower(), hit.pinyin)]
        if exact_hits:
            return exact_hits[0].symbol
        if len(hits) == 1:
            return hits[0].symbol
        partial: list[str] = []
        if listed is not None and len(query) >= 2:
            names = pl.col("short_name").fill_null("")
            inside = pl.lit(query).str.contains(names.str.escape_regex())
            partial = listed.filter(
                names.str.contains(query, literal=True) | (inside & (names.str.len_chars() >= 2))
            )["symbol"].to_list()
            if len(partial) == 1 and not hits:
                return partial[0]
        candidates = [f"{hit.symbol} {hit.name}" for hit in hits[:5]]
        if not candidates and listing is not None:
            names = dict(zip(listing["symbol"], listing["short_name"], strict=True))
            candidates = [f"{symbol} {names.get(symbol) or ''}".strip() for symbol in partial[:5]]
        raise UnknownSymbol(query, candidates)

    # --- the listing ------------------------------------------------------

    def directory(self, *, fetch: bool = True) -> pl.DataFrame | None:
        """``symbol, name, short_name, asset_type, list_date, delist_date``: the lake's
        listing, else today's cached one, else (with *fetch*) a fresh one."""
        today = self._clock().date()
        with self._lock:
            if self._directory is not None and self._directory[0] == today:
                return self._directory[1]
        frame = self._lake_listing()
        if frame is None:
            frame = self._cached_listing(today, fetch=fetch)
        if frame is None:
            return None
        frame = _with_short_names(frame)
        with self._lock:
            self._directory = (today, frame)
        return frame

    def _lake_listing(self) -> pl.DataFrame | None:
        frame = self._read("instruments")
        if frame is None or not frame.height:
            return None
        return frame.select("symbol", "name", "asset_type", "list_date", "delist_date")

    def _cached_listing(self, today: date, *, fetch: bool) -> pl.DataFrame | None:
        path = self._cache_dir / f"instruments-{today.isoformat()}.parquet"
        if path.is_file():
            try:
                return pl.read_parquet(path)
            except (OSError, pl.exceptions.ComputeError):
                path.unlink(missing_ok=True)
        if not fetch or self._listing is None:
            return None
        frame = self._listing()
        for column in ("list_date", "delist_date"):
            if column not in frame.columns:
                frame = frame.with_columns(pl.lit(None, dtype=pl.Date).alias(column))
        frame = frame.select("symbol", "name", "asset_type", "list_date", "delist_date")
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        frame.write_parquet(tmp)
        tmp.replace(path)
        for old in path.parent.glob("instruments-*.parquet"):
            if old != path:
                old.unlink(missing_ok=True)
        return frame

    def universe(self, board: str | None = None) -> list[str]:
        key = board or "all"
        if key not in BOARDS:
            raise ValueError(f"unknown board {board!r}; known: {', '.join(BOARDS)}")
        listing = self.directory(fetch=True)
        if listing is None:
            raise RealtimeUnavailable(f"no listing to take the {key!r} board from: build a lake")
        today = self._clock().date()
        live = listing.filter(
            pl.col("delist_date").is_null()
            & (pl.col("list_date").is_null() | (pl.col("list_date") <= today))
        )
        symbols = live.filter(BOARDS[key]).sort("symbol")["symbol"].to_list()
        if not symbols:
            # With no lake, Beijing comes from the exchange's own board, which
            # can refuse (HTTP 403 seen on 2026-12-19); say so rather than ask
            # the sources for nothing.
            raise RealtimeUnavailable(
                f"the listing holds no {key!r} securities"
                + ("" if self.config is not None else "; a lake (`cne init`) carries every board")
            )
        return symbols

    # --- the session ------------------------------------------------------

    def session(self, now: datetime) -> Session:
        return session_at(now)

    # --- the lake ---------------------------------------------------------

    def enrich(self, frame: pl.DataFrame, session: Session) -> pl.DataFrame:
        listing = self.directory(fetch=False)
        sample = getattr(self.config, "lake_profile", None) == "sample"
        if listing is not None:
            frame = frame.join(
                listing.select("symbol", pl.col("name").alias("_listed_name")),
                on="symbol",
                how="left",
            )
            # A sample lake's mock names stay on the dataset page. Live quotes
            # keep the vendor name; the lake name is carried beside it.
            if sample:
                frame = frame.with_columns(lake_name=pl.col("_listed_name"))
            else:
                frame = frame.with_columns(
                    name=pl.coalesce("name", "_listed_name"),
                    lake_name=pl.col("_listed_name"),
                )
        else:
            frame = frame.with_columns(
                _listed_name=pl.lit(None, dtype=pl.Utf8),
                lake_name=pl.lit(None, dtype=pl.Utf8),
            )
        flags = [strip_flag(name) for name in frame["name"].to_list()]
        listed_for_uncut = [None] * len(flags) if sample else frame["_listed_name"].to_list()
        frame = frame.with_columns(
            name=pl.Series(
                [
                    _uncut(name, flag, listed)
                    for (name, flag), listed in zip(flags, listed_for_uncut, strict=True)
                ],
                dtype=pl.Utf8,
            ),
            name_flag=pl.Series([flag for _, flag in flags], dtype=pl.Utf8),
            origin=pl.lit("realtime"),
        ).drop("_listed_name")
        limits, counts = self._lake_extras(session.date)
        if limits is not None and limits.height:
            frame = frame.join(limits, on="symbol", how="left").with_columns(
                limit_up=pl.col("limit_up").fill_null(pl.col("_up")),
                limit_down=pl.col("limit_down").fill_null(pl.col("_down")),
            )
            frame = frame.drop("_up", "_down")
        if counts is not None and counts.height:
            frame = frame.join(counts, on="symbol", how="left").with_columns(
                float_mcap=pl.col("float_mcap").fill_null(pl.col("last") * pl.col("_float")),
                total_mcap=pl.col("total_mcap").fill_null(pl.col("last") * pl.col("_total")),
                turnover_rate=pl.col("turnover_rate").fill_null(
                    pl.when(pl.col("_float") > 0).then(pl.col("volume") / pl.col("_float") * 100)
                ),
            )
            frame = frame.drop("_float", "_total")
        return frame

    def _lake_extras(self, day: date) -> tuple[pl.DataFrame | None, pl.DataFrame | None]:
        with self._lock:
            kept = self._extras.get(day)
        if kept is not None:
            return kept
        limits = self._read("limit_prices", start=day, end=day)
        if limits is not None:
            limits = limits.select(
                "symbol", pl.col("up_limit").alias("_up"), pl.col("down_limit").alias("_down")
            ).unique("symbol", keep="last")
        counts = self._read("share_structure", as_of=day)
        if counts is not None and counts.height:
            counts = (
                counts.sort("change_date")
                .group_by("symbol", maintain_order=True)
                .last()
                .select(
                    "symbol",
                    pl.coalesce("float_a_shares", "float_shares").alias("_float"),
                    pl.col("total_shares").alias("_total"),
                )
            )
        with self._lock:
            self._extras = {day: (limits, counts)}
        return limits, counts

    def _read(self, dataset: str, **kwargs) -> pl.DataFrame | None:
        """*dataset* from the lake, or ``None`` when there is no lake or nothing in it."""
        if self.config is None:
            return None
        from cnequity.query import load
        from cnequity.query.parquet_scan import has_dataset

        try:
            if not has_dataset(self.config, dataset):
                return None
            return load(dataset, config=self.config, **kwargs)
        except Exception as exc:  # noqa: BLE001 — a lake that cannot answer only loses enrichment
            logger.info("realtime: the lake did not answer %s: %s", dataset, exc)
            return None


def _with_short_names(frame: pl.DataFrame) -> pl.DataFrame:
    names = [strip_flag(name)[0] for name in frame["name"].to_list()]
    return frame.with_columns(short_name=pl.Series(names, dtype=pl.Utf8))


def live_listing(config) -> pl.DataFrame:
    """Today's listing from the vendors, for a user with no lake: TDX (SH, SZ) and the BSE board."""
    from cnequity.datasets.instruments.bse import fetch_bse_instruments
    from cnequity.datasets.instruments.tdx import fetch_instruments

    frames = [fetch_instruments(config=config)]
    try:
        frames.append(fetch_bse_instruments(shanghai_now().date(), config=config))
    except Exception as exc:  # noqa: BLE001 — Beijing is optional here
        logger.warning("realtime: the Beijing listing is unavailable: %s", exc)
    return pl.concat(frames, how="diagonal_relaxed").unique("symbol", keep="first")
