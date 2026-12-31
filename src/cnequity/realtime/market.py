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
import threading
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timedelta
from pathlib import Path

import polars as pl

from cnequity.config.trial import is_trial_lake
from cnequity.domain.holidays_cn import exchange_may_open
from cnequity.domain.market_time import SHANGHAI_ZONE, shanghai_now
from cnequity.domain.symbols import name_may_be_cut, spell_symbol, split_name_flag, uncut_name
from cnequity.realtime.search import Hit
from equitylake_core.files import replace_with_retry
from equitylake_core.realtime import RealtimeUnavailable, Session, UnknownSymbol
from equitylake_core.source import FetchError

logger = logging.getLogger(__name__)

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
    "cb": pl.col("asset_type") == "convertible_bond",
}

#: Cut names one :meth:`AShareMarket.enrich` asks the search box for, at most.
CUT_NAME_LOOKUPS = 20

_OPEN_AUCTION = time(9, 15)
_PAUSE = time(9, 25)
_MORNING = (time(9, 30), time(11, 30))
_AFTERNOON = (time(13, 0), time(14, 57))
_CLOSE = time(15, 0)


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


def _listing_path(cache_dir: Path, day: date, kind: str = "instruments") -> Path:
    return cache_dir / f"{kind}-{day.isoformat()}.parquet"


def store_listing(
    frame: pl.DataFrame, day: date, cache_dir: Path | None = None, kind: str = "instruments"
) -> pl.DataFrame:
    """Keep *frame* as the market listing of session *day* and drop the older ones; returns what was kept."""
    for column in ("list_date", "delist_date"):
        if column not in frame.columns:
            frame = frame.with_columns(pl.lit(None, dtype=pl.Date).alias(column))
    frame = frame.select("symbol", "name", "asset_type", "list_date", "delist_date")
    path = _listing_path(cache_dir or user_cache_dir(), day, kind)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    frame.write_parquet(tmp)
    replace_with_retry(tmp, path)
    for old in path.parent.glob(f"{kind}-*.parquet"):
        if old != path:
            old.unlink(missing_ok=True)
    return frame


class AShareMarket:
    """:class:`equitylake_core.realtime.RealtimeMarket` for SH, SZ and BJ.

    *config* is the lake's (``None``: no lake). *search* looks a name up
    (``None``: lake only). *listing* fetches the current listing when the lake
    has none, for :meth:`universe` and partial names, given the names the last
    cached listing knew (to complete the ones a day marker cut); it is kept
    for the session in *cache_dir*. Without a lake that listing carries the
    convertible bonds too; with one (whose ``instruments`` has none)
    *bond_listing* fetches them, for the ``cb`` board and bond names.
    """

    timezone = SHANGHAI_ZONE

    def __init__(
        self,
        config=None,
        *,
        search: Callable[[str], list[Hit]] | None = None,
        listing: Callable[[Mapping[str, str]], pl.DataFrame] | None = None,
        bond_listing: Callable[[], pl.DataFrame] | None = None,
        cache_dir: Path | None = None,
        clock: Callable[[], datetime] = shanghai_now,
    ):
        self.config = config
        self._search = search
        self._listing = listing
        self._bond_listing = bond_listing
        self._cache_dir = cache_dir or user_cache_dir()
        self._clock = clock
        self._lock = threading.Lock()
        self._directory: tuple[date, pl.DataFrame] | None = None
        self._extras: dict[date, tuple[pl.DataFrame | None, pl.DataFrame | None]] = {}

    # --- symbols ----------------------------------------------------------

    def resolve(self, queries: Sequence[str], *, kind: str | None = None) -> list[str]:
        return [self._resolve_one(query.strip(), kind) for query in queries]

    def _resolve_one(self, query: str, kind: str | None) -> str:
        spelled = spell_symbol(query, kind=kind)
        if spelled is not None:
            return spelled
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
        if not hits and not partial and kind != "index":
            # The search box knows no bond (福新转债 is ``v_hint="N"``), and a
            # lake's instruments hold none: ask the bond listing.
            found = self._bond_by_name(query)
            if found is not None:
                return found
        candidates = [f"{hit.symbol} {hit.name}" for hit in hits[:5]]
        if not candidates and listing is not None:
            names = dict(zip(listing["symbol"], listing["short_name"], strict=True))
            candidates = [f"{symbol} {names.get(symbol) or ''}".strip() for symbol in partial[:5]]
        raise UnknownSymbol(query, candidates)

    # --- the listing ------------------------------------------------------

    def directory(self, *, fetch: bool = True) -> pl.DataFrame | None:
        """``symbol, name, short_name, asset_type, list_date, delist_date``: the lake's
        listing, else the session's cached one, else (with *fetch*) a fresh one."""
        today = self._clock().date()
        with self._lock:
            if self._directory is not None and self._directory[0] == today:
                return self._directory[1]
        frame = self._lake_listing()
        if frame is None:
            frame = self._cached_listing(fetch=fetch)
        if frame is None:
            return None
        frame = _with_short_names(frame)
        with self._lock:
            self._directory = (today, frame)
        return frame

    def _market_listing(self, *, fetch: bool = True) -> pl.DataFrame | None:
        """Every listed security. A demo or sample lake lists the few symbols it
        holds, so its board is the exchanges' listing, as with no lake."""
        if not is_trial_lake(self.config):
            return self.directory(fetch=fetch)
        listing = self._cached_listing(fetch=fetch)
        return None if listing is None else _with_short_names(listing)

    def _lake_listing(self) -> pl.DataFrame | None:
        frame = self._read("instruments")
        if frame is None or not frame.height:
            return None
        return frame.select("symbol", "name", "asset_type", "list_date", "delist_date")

    def _cached_listing(self, *, fetch: bool) -> pl.DataFrame | None:
        if self._listing is None:
            return self._cached("instruments", None, fetch=False)
        listing = self._listing
        return self._cached(
            "instruments", lambda path: listing(self._last_cached_names(path)), fetch=fetch
        )

    def _cached(
        self, kind: str, produce: Callable[[Path], pl.DataFrame] | None, *, fetch: bool
    ) -> pl.DataFrame | None:
        """The session's ``<kind>-<date>.parquet`` in the cache, else (with *fetch*) a fresh one."""
        # Kept per session, not per calendar day: a weekend or a holiday lists
        # what the last session did, so it reuses that session's copy.
        session = session_at(self._clock()).date
        path = _listing_path(self._cache_dir, session, kind)
        if path.is_file():
            try:
                return pl.read_parquet(path)
            except (OSError, pl.exceptions.ComputeError):
                path.unlink(missing_ok=True)
        if not fetch or produce is None:
            return None
        return store_listing(produce(path), session, self._cache_dir, kind)

    def bonds(self, *, fetch: bool = True) -> pl.DataFrame | None:
        """The convertible bonds listed now: the no-lake listing's, else the bond listing's."""
        if is_trial_lake(self.config) or self._lake_listing() is None:
            listing = self._market_listing(fetch=fetch)
            if listing is None:
                return None
            return listing.filter(pl.col("asset_type") == "convertible_bond")
        bond_listing = self._bond_listing
        frame = self._cached(
            "bonds", (lambda _path: bond_listing()) if bond_listing else None, fetch=fetch
        )
        return _with_short_names(frame) if frame is not None else None

    def _bond_by_name(self, query: str) -> str | None:
        try:
            bonds = self.bonds(fetch=True)
        except Exception as exc:  # noqa: BLE001 — a bond listing that fails only loses bond names
            logger.info("realtime: the bond listing is unavailable: %s", exc)
            return None
        if bonds is None or not bonds.height:
            return None
        exact = bonds.filter(pl.col("short_name") == query)["symbol"].to_list()
        if len(exact) == 1:
            return exact[0]
        partial = bonds.filter(pl.col("short_name").str.contains(query, literal=True))
        return partial["symbol"].item() if partial.height == 1 else None

    def _last_cached_names(self, path: Path) -> dict[str, str]:
        """Symbol to name in the last day's cached listing, if one is left."""
        for old in sorted(path.parent.glob("instruments-*.parquet"), reverse=True):
            if old == path:
                continue
            try:
                known = pl.read_parquet(old, columns=["symbol", "name"]).drop_nulls()
            except (OSError, pl.exceptions.ComputeError):
                continue
            return dict(zip(known["symbol"].to_list(), known["name"].to_list(), strict=True))
        return {}

    def universe(self, board: str | None = None) -> list[str]:
        key = board or "all"
        if key not in BOARDS:
            raise ValueError(f"unknown board {board!r}; known: {', '.join(BOARDS)}")
        try:
            listing = self.bonds(fetch=True) if key == "cb" else self._market_listing()
        except (RuntimeError, OSError) as exc:
            # The vendors' listing failed or its source is disabled: no source
            # answered, which callers handle, rather than an unexpected error.
            raise RealtimeUnavailable(f"no listing for the {key!r} board: {exc}") from exc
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
        if "speed" not in frame.columns:  # only Tencent sends it
            frame = frame.with_columns(speed=pl.lit(None, dtype=pl.Float64))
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
        flags = [split_name_flag(name) for name in frame["name"].to_list()]
        listed_names = [None] * len(flags) if sample else frame["_listed_name"].to_list()
        names = [
            uncut_name(name, flag, split_name_flag(listed)[0])
            for (name, flag), listed in zip(flags, listed_names, strict=True)
        ]
        names = self._complete_cut_names(frame["symbol"].to_list(), names, flags)
        frame = frame.with_columns(
            name=pl.Series(names, dtype=pl.Utf8),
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

    def _complete_cut_names(
        self, symbols: list[str], names: list[str | None], flags: list[tuple]
    ) -> list[str | None]:
        """Ask the search box for the full names a day marker cut and the listing could not.

        Only a few at a time (:data:`CUT_NAME_LOOKUPS`), so a board on a busy
        ex-dividend day does not turn into hundreds of requests; the search
        box keeps its answers for the process.
        """
        if self._search is None:
            return names
        out = list(names)
        asked = 0
        for i, (symbol, name, (bare, flag)) in enumerate(zip(symbols, names, flags, strict=True)):
            if name != bare or not name_may_be_cut(bare, flag) or symbol.endswith(".BJ"):
                continue
            if asked == CUT_NAME_LOOKUPS:
                break
            asked += 1
            try:
                hits = self._search(symbol.split(".")[0])
            except (FetchError, OSError) as exc:
                logger.info("name search for %s failed: %s", symbol, exc)
                continue
            full = next((hit.name for hit in hits if hit.symbol == symbol), None)
            out[i] = uncut_name(bare, flag, full)
        return out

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
    names = [split_name_flag(name)[0] for name in frame["name"].to_list()]
    return frame.with_columns(short_name=pl.Series(names, dtype=pl.Utf8))


def live_listing(
    config,
    known_names: Mapping[str, str] | None = None,
    *,
    lists: Mapping[str, pl.DataFrame] | None = None,
) -> pl.DataFrame:
    """Today's listing from the vendors, for a user with no lake: TDX (SH, SZ, with the
    convertible bonds) and the BSE board.

    *known_names* completes the names a day marker cut (see ``fetch_instruments``).
    *lists* is a ``security_lists`` the caller already read.
    """
    from cnequity.datasets.instruments.tdx import fetch_instruments, security_lists
    from cnequity.datasets.trading_status.bse import latest_board_names

    # Two hosts, two lanes: read them side by side (TDX ~10 s, the BSE board ~16 s).
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="listing") as pool:
        beijing_read = pool.submit(latest_board_names, config=config)
        if lists is None:
            lists = security_lists(config=config)
        frames = [
            fetch_instruments(config=config, known_names=known_names, lists=lists),
            bond_listing(lists),
        ]
        try:
            beijing = beijing_read.result()
        except Exception as exc:  # noqa: BLE001 — Beijing is optional here
            logger.warning("realtime: the Beijing listing is unavailable: %s", exc)
            beijing = None
    if beijing is not None:
        frames.append(
            pl.DataFrame(
                {
                    "symbol": list(beijing),
                    "name": [name or None for name in beijing.values()],
                    "asset_type": ["stock"] * len(beijing),
                },
                schema={"symbol": pl.Utf8, "name": pl.Utf8, "asset_type": pl.Utf8},
            )
        )
    return pl.concat(frames, how="diagonal_relaxed").unique("symbol", keep="first")


def bond_listing(lists: Mapping[str, pl.DataFrame]) -> pl.DataFrame:
    """The convertible bonds in TDX security *lists* (``security_lists``), names unflagged."""
    from cnequity.realtime._symbols import CONVERTIBLE_PREFIXES

    frames = []
    for exchange, raw in lists.items():
        prefixes = CONVERTIBLE_PREFIXES.get(exchange)
        if not prefixes or raw.is_empty():
            continue
        frame = raw.select(
            pl.col("code").cast(pl.Utf8).str.strip_chars().str.zfill(6).alias("code"),
            pl.col("name").cast(pl.Utf8).str.replace_all("\x00", "").str.strip_chars(),
            *(
                [pl.col("pre_close").cast(pl.Float64, strict=False)]
                if "pre_close" in raw.columns
                else []
            ),
        ).filter(pl.col("code").str.contains(f"^({'|'.join(prefixes)})\\d{{3}}$"))
        if "pre_close" in frame.columns:
            # A code advertised before it lists carries a sub-tick placeholder close.
            frame = frame.filter(pl.col("pre_close").is_null() | (pl.col("pre_close") > 1))
        frames.append(
            frame.select(
                (pl.col("code") + f".{exchange}").alias("symbol"),
                pl.col("name").map_elements(lambda n: split_name_flag(n)[0], return_dtype=pl.Utf8),
                pl.lit("convertible_bond").alias("asset_type"),
            )
        )
    if not frames:
        return pl.DataFrame(schema={"symbol": pl.Utf8, "name": pl.Utf8, "asset_type": pl.Utf8})
    return pl.concat(frames).unique("symbol", keep="first").sort("symbol")


def live_bond_listing(config) -> pl.DataFrame:
    """The convertible bonds TDX lists now, for a lake (whose ``instruments`` has none)."""
    from cnequity.datasets.instruments.tdx import security_lists

    return bond_listing(security_lists(config=config))
