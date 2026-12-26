"""Realtime quotes of China's futures: Sina's ``nf_`` lines, one market of six exchanges.

**Symbols** are the lake's (``futures_bars``): product, four-digit year and
month, exchange — ``RB2705.SHF``, ``SA2705.CZC``, ``IF2701.CFE``. A user may
type ``rb2705``, ``RB2705.SHFE``, ``SA705`` (CZCE's own three digits) or
``螺纹钢2705``; product codes are unique across the exchanges, so the
exchange is found from the product.

**Columns.** The quote columns of :func:`equitylake_core.realtime.quote_schema`,
plus ``open_interest`` (lots), ``settle`` (null until the exchange settles),
``pre_settle``, ``product`` and ``exchange``. ``prev_close`` is the previous
**settlement**, as the exchanges quote a change, so ``change`` and
``pct_change`` match their screens. ``volume`` is lots counted one side, as
the lake's (12-18 volumes of AP2705, IF2701, LC2701, LH2701 and T2703 matched
``futures_bars`` exactly). ``amount`` is exact on CFFEX (Sina sends points ×
lots, times the multiplier); elsewhere Sina sends none, and it is the VWAP ×
volume × multiplier (AP2705 on 12-18: 1.9495e10 against 1.9497e10).

**Sessions** differ by product. The day: 9:00-10:15, 10:30-11:30, 13:30-15:00
for commodities, 9:30-11:30 and 13:00-15:00 for CFFEX index futures, to 15:15
for treasury futures, with a five-minute opening auction before. The night
(from 21:00, auction from 20:55) ends at 23:00, 1:00 or 2:30 by product, as
measured on Sina's stamps of 2026-12-18/19 (:data:`NIGHT_ENDS`); a product
not listed has none. A night belongs to the next trading day, and is held
only when no holiday lies before it (Friday's night, ahead of Monday, is).
Each row carries its own product's ``session_state``; ``session_date`` is the
trading day its quote belongs to, and ``is_stale`` says it is behind its
product's session, or silent too long while that trades.
"""

from __future__ import annotations

import re
import threading
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from cnequity.domain.derivatives import parse_future_code
from cnequity.domain.futures_products import PRODUCTS, ProductSpec
from cnequity.domain.holidays_cn import exchange_may_open
from cnequity.domain.market_time import SHANGHAI_ZONE, shanghai_now
from cnequity.realtime import futures_minutes
from cnequity.realtime._symbols import number, positive
from cnequity.realtime.market import previous_session, user_cache_dir
from cnequity.sources import sina
from equitylake_core.files import replace_with_retry
from equitylake_core.realtime import (
    DEPTH_LEVELS,
    RealtimeReceipt,
    RealtimeUnavailable,
    Session,
    UnknownSymbol,
)
from equitylake_core.source import Fetcher, FetchError, Request

QUOTE_URL = "https://hq.sinajs.cn/list="
#: Codes per request, as for stocks.
BATCH_SIZE = 800
#: Months ahead :func:`candidates` tries for each product; SC lists 36 out.
MONTHS_AHEAD = 36

#: The exchange codes, and the names users know them by.
EXCHANGES = ("SHF", "INE", "DCE", "CZC", "CFE", "GFE")
EXCHANGE_ALIASES = {"SHFE": "SHF", "CZCE": "CZC", "CFFEX": "CFE", "GFEX": "GFE"}

#: The latest spec of each futures product, by product code.
FUTURES: dict[str, ProductSpec] = {}
for _spec in PRODUCTS:
    if _spec.kind == "future":
        FUTURES[_spec.product] = _spec  # versions are in delivery order: the last wins
_BY_NAME = {spec.name: product for product, spec in FUTURES.items()}

_EVENING = time(23, 0)
_ONE = time(1, 0)
_TWO_THIRTY = time(2, 30)
#: When each product's night session ends (Sina's stamps, 2026-12-18/19).
NIGHT_ENDS: dict[str, time] = {
    **dict.fromkeys(
        # CZCE
        "CF CY FG MA OI PF PL PR PX RM SA SH SO SR TA "
        # DCE
        "A B BZ C CS EB EG I J JM L M P PG PP RR V Y "
        # INE, SHFE
        "LU NR BR BU CM FU HC OP RB RU SP".split(),
        _EVENING,
    ),
    **dict.fromkeys("BC AD AL AO CU NI PB SN SS ZN".split(), _ONE),
    **dict.fromkeys("SC AG AU".split(), _TWO_THIRTY),
}
_NIGHT_AUCTION = time(20, 55)
_NIGHT_OPEN = time(21, 0)
#: The latest a night runs past midnight; a stamp before it is last night's.
_NIGHT_LATEST = time(3, 0)

_COMMODITY_DAY = (
    (time(9, 0), time(10, 15)),
    (time(10, 30), time(11, 30)),
    (time(13, 30), time(15, 0)),
)
_INDEX_DAY = ((time(9, 30), time(11, 30)), (time(13, 0), time(15, 0)))
_BOND_DAY = ((time(9, 30), time(11, 30)), (time(13, 0), time(15, 15)))
_BONDS = frozenset({"TS", "TF", "T", "TL"})
_AUCTION = timedelta(minutes=5)

#: How a state ranks when one session stands for every product: the most live first.
_RANK = ("continuous", "opening_auction", "break", "closed", "pre_open", "non_trading_day")

_CODE = re.compile(r"^(?P<product>[A-Za-z]{1,2})(?P<digits>\d{3,4})(?:\.(?P<exchange>[A-Za-z]+))?$")
_NAMED = re.compile(r"^(?P<name>[^\x00-\x7f]+?)(?P<digits>\d{4})$")
_LINE = re.compile(r'^var hq_str_nf_(?P<code>[A-Z]{1,2}\d{4})="(?P<body>[^"]*)";?\s*$')
_SYMBOL = re.compile(r"^(?P<product>[A-Z]{1,2})(?P<yymm>\d{4})\.(?P<exchange>[A-Z]{3})$")


# --- the timetable ---------------------------------------------------------


def next_session(day: date) -> date:
    """The first session after *day* on the bundled calendar."""
    candidate = day + timedelta(days=1)
    for _ in range(40):
        if exchange_may_open(candidate):
            return candidate
        candidate += timedelta(days=1)
    return day + timedelta(days=1)


def has_night(day: date) -> bool:
    """Whether a night session follows *day*'s: it trades, and only a weekend lies before the next."""
    if not exchange_may_open(day):
        return False
    following = next_session(day)
    between = (day + timedelta(days=n) for n in range(1, (following - day).days))
    return all(gap.weekday() >= 5 for gap in between)


def trading_day(stamp: datetime) -> date:
    """The trading day a quote stamped *stamp* (local, naive) belongs to: a night's is the next."""
    day, clock = stamp.date(), stamp.time()
    if clock >= _NIGHT_AUCTION:
        return next_session(day)
    if clock < _NIGHT_LATEST:
        return next_session(day - timedelta(days=1))
    return day


def _day_segments(product: str) -> tuple[tuple[time, time], ...]:
    spec = FUTURES.get(product)
    if spec is not None and spec.exchange == "CFE":
        return _BOND_DAY if product in _BONDS else _INDEX_DAY
    return _COMMODITY_DAY


def stretches(product: str, day: date) -> list[futures_minutes.Segment]:
    """When *product* trades continuously in trading day *day*, its night first."""
    night = NIGHT_ENDS.get(product) if has_night(previous_session(day)) else None
    return futures_minutes.segments(day, _day_segments(product), night)


def _minus(at: time, delta: timedelta) -> time:
    return (datetime.combine(date.min, at) - delta).time()


def product_session(product: str, now: datetime) -> Session:
    """The session *product* is in at *now*."""
    local = shanghai_now(now)
    day, clock = local.date(), local.time()
    end = NIGHT_ENDS.get(product)
    if end is not None:
        past_midnight = end < _NIGHT_LATEST
        if past_midnight and clock < end and has_night(day - timedelta(days=1)):
            return Session(next_session(day - timedelta(days=1)), "continuous")
        if clock >= _NIGHT_AUCTION and has_night(day):
            if clock < _NIGHT_OPEN:
                state = "opening_auction"
            elif past_midnight or clock < end:
                state = "continuous"
            else:
                state = "break"
            return Session(next_session(day), state)
    if exchange_may_open(day):
        segments = _day_segments(product)
        traded_night = end is not None and has_night(previous_session(day))
        if clock >= segments[-1][1]:
            return Session(day, "closed")
        if any(start <= clock < stop for start, stop in segments):
            return Session(day, "continuous")
        if clock >= segments[0][0]:
            return Session(day, "break")
        if traded_night:
            return Session(day, "break")
        if clock >= _minus(segments[0][0], _AUCTION):
            return Session(day, "opening_auction")
        return Session(previous_session(day), "pre_open")
    last = previous_session(day)
    if end is not None and has_night(last):
        # Friday's night has opened Monday's trading day: the weekend is a pause in it.
        return Session(next_session(last), "break")
    return Session(last, "non_trading_day")


# --- the source ------------------------------------------------------------


def sina_code(symbol: str) -> str:
    """``RB2705.SHF`` as Sina asks for it: ``nf_RB2705``."""
    return "nf_" + symbol.split(".", 1)[0]


def quote_lines(text: str) -> list[tuple[str, list[str]]]:
    """``(code, fields)`` of each non-empty ``nf_`` line; an unknown code answers empty."""
    out: list[tuple[str, list[str]]] = []
    seen = 0
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        match = _LINE.match(line)
        if match is None:
            raise ValueError(f"unexpected Sina futures line: {line[:80]!r}")
        seen += 1
        fields = match.group("body").split(",")
        if len(fields) >= 30:
            out.append((match.group("code"), fields))
    if text.strip() and not seen:
        raise ValueError("Sina futures response has no quote lines")
    return out


def symbol_of(code: str) -> str | None:
    """``RB2705`` as the lake spells it (``RB2705.SHF``); ``None`` for an unknown product."""
    product = code.rstrip("0123456789")
    spec = FUTURES.get(product)
    return f"{code}.{spec.exchange}" if spec else None


class SinaFuturesSource:
    """Sina's futures lines; sent under Sina's pacing, as its stock quotes are."""

    name = sina.SOURCE
    capabilities = frozenset({"quote", "depth", "intraday"})
    precision: Mapping[str, str] = {
        "amount": "VWAP × volume × multiplier outside CFFEX (Sina sends no turnover)"
    }

    def covers(self, kind: str, symbol: str) -> bool:
        return kind in ("quote", "intraday") and _SYMBOL.match(symbol) is not None

    def requests(
        self, kind: str, symbols: Sequence[str], options: Mapping[str, Any]
    ) -> list[Request]:
        if kind == "intraday":
            return [futures_minutes.minute_request(sina.SOURCE, symbol, kind) for symbol in symbols]
        out = []
        for start in range(0, len(symbols), BATCH_SIZE):
            batch = symbols[start : start + BATCH_SIZE]
            codes = [sina_code(symbol) for symbol in batch]
            out.append(
                Request(
                    sina.SOURCE,
                    f"futures_quotes:{codes[0]}+{len(codes)}",
                    QUOTE_URL + ",".join(codes),
                    archive=False,
                    cells=tuple((kind, symbol) for symbol in batch),
                )
            )
        return out

    def parse(self, kind: str, request: Request, body: bytes, session: Session) -> pl.DataFrame:
        if kind == "intraday":
            ((_kind, symbol),) = request.cells
            base = _base(symbol)
            rows = futures_minutes.parse_minutes(
                request, body, lambda day: stretches(base["product"], day)
            )
            rows = [{**base, **row} for row in rows]
            return pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()
        try:
            rows = quote_rows(body.decode("gb18030", errors="replace"))
        except ValueError as exc:
            raise FetchError(request, str(exc)) from None
        return pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()


def quote_rows(text: str) -> list[dict[str, Any]]:
    """The rows of a Sina futures answer; raises :class:`ValueError` when it is not one."""
    rows = []
    for code, fields in quote_lines(text):
        symbol = symbol_of(code)
        if symbol is None:
            continue
        exchange = symbol.rsplit(".", 1)[1]
        reader = cffex_row if exchange == "CFE" else commodity_row
        rows.append(reader(symbol, fields))
    return rows


def _base(symbol: str) -> dict[str, Any]:
    product, exchange = _SYMBOL.match(symbol).group("product", "exchange")  # type: ignore[union-attr]
    return {"symbol": symbol, "product": product, "exchange": exchange}


def _count(text: str) -> int | None:
    value = number(text)
    return int(value) if value is not None else None


def _depth(row: dict[str, Any], side: str, pairs: Iterable[tuple[str, str]]) -> None:
    for level, (price, quantity) in enumerate(pairs, start=1):
        volume = _count(quantity)
        row[f"{side}{level}"] = positive(number(price)) if volume else None
        row[f"{side}_vol{level}"] = volume or None


def _stamped(row: dict[str, Any], day: str, clock: str) -> None:
    try:
        on = date.fromisoformat(day)
        digits = clock.replace(":", "").rjust(6, "0")
        at = time(int(digits[:2]), int(digits[2:4]), int(digits[4:6]))
    except ValueError:
        row["quote_time"] = row["session_date"] = None
        return
    stamp = datetime.combine(on, at)
    row["quote_time"] = stamp
    row["session_date"] = trading_day(stamp)


def commodity_row(symbol: str, fields: list[str]) -> dict[str, Any]:
    """A commodity exchange's line (SHFE, INE, DCE, CZCE, GFEX) in the quote columns."""
    row = _base(symbol)
    open_ = positive(number(fields[2]))
    volume = _count(fields[14])
    vwap = positive(number(fields[27]))
    spec = FUTURES[row["product"]]
    row.update(
        name=fields[0] or None,
        last=positive(number(fields[8])) if open_ else None,
        prev_close=positive(number(fields[10])),
        open=open_,
        high=positive(number(fields[3])),
        low=positive(number(fields[4])),
        volume=volume,
        avg_price=vwap if open_ else None,
        amount=vwap * volume * spec.multiplier if open_ and vwap and volume else None,
        open_interest=_count(fields[13]),
        settle=positive(number(fields[9])),
        pre_settle=positive(number(fields[10])),
    )
    _stamped(row, fields[17], fields[1])
    pairs = [(fields[6], fields[11]), *zip(fields[28:36:2], fields[29:36:2], strict=True)]
    _depth(row, "bid", pairs[:DEPTH_LEVELS])
    pairs = [(fields[7], fields[12]), *zip(fields[36:44:2], fields[37:44:2], strict=True)]
    _depth(row, "ask", pairs[:DEPTH_LEVELS])
    return row


def cffex_row(symbol: str, fields: list[str]) -> dict[str, Any]:
    """A CFFEX line in the quote columns; its turnover is in points × lots."""
    row = _base(symbol)
    open_ = positive(number(fields[0]))
    volume = _count(fields[4])
    points = number(fields[5])
    spec = FUTURES[row["product"]]
    row.update(
        name=fields[-1] or None,
        last=positive(number(fields[3])) if open_ else None,
        prev_close=positive(number(fields[14])),
        open=open_,
        high=positive(number(fields[1])),
        low=positive(number(fields[2])),
        volume=volume,
        amount=points * spec.multiplier if open_ and points else None,
        avg_price=positive(number(fields[-2])) if open_ else None,
        limit_up=positive(number(fields[9])),
        limit_down=positive(number(fields[10])),
        open_interest=_count(fields[6]),
        settle=positive(number(fields[8])),
        pre_settle=positive(number(fields[14])),
    )
    _stamped(row, fields[36], fields[37])
    _depth(
        row, "bid", [(fields[16], fields[17]), *zip(fields[18:26:2], fields[19:26:2], strict=True)]
    )
    _depth(
        row, "ask", [(fields[26], fields[27]), *zip(fields[28:36:2], fields[29:36:2], strict=True)]
    )
    return row


# --- the market ------------------------------------------------------------


def candidates(today: date, products: Iterable[str] | None = None) -> list[str]:
    """Every contract that could be listed on *today*: this month and :data:`MONTHS_AHEAD` on."""
    out = []
    for product in products or FUTURES:
        exchange = FUTURES[product].exchange
        for ahead in range(MONTHS_AHEAD + 1):
            year, month = divmod(today.year * 12 + today.month - 1 + ahead, 12)
            out.append(f"{product}{year % 100:02d}{month + 1:02d}.{exchange}")
    return out


def listed_contracts(fetcher: Fetcher, symbols: Sequence[str]) -> list[tuple[str, datetime | None]]:
    """``(symbol, quote stamp)`` of those of *symbols* Sina quotes; raises when none is answered.

    :func:`still_trading` keeps the ones not expired: Sina keeps answering for an expired contract with its last line (the
    2612 contracts on 2026-12-20), and does not answer for one that never
    traded (54 such were listed on 2026-12-18). A contract of a month gone by
    is dropped, and one of this month is kept only if it traded in its
    product's latest session, which an expired one cannot have.
    """
    source = SinaFuturesSource()
    requests = source.requests("quote", symbols, {})
    rows: list[tuple[str, datetime | None]] = []
    answered = False
    errors: list[str] = []
    for request, body in zip(requests, fetcher.fetch_all(requests), strict=True):
        if isinstance(body, FetchError):
            errors.append(str(body))
            continue
        try:
            frame = source.parse("quote", request, body, Session(date.today(), "closed"))
        except FetchError as exc:
            errors.append(str(exc))
            continue
        answered = True
        asked = {symbol for _kind, symbol in request.cells}
        if frame.height:
            frame = frame.filter(pl.col("symbol").is_in(asked)).unique(
                "symbol", keep="first", maintain_order=True
            )
            rows.extend(zip(frame["symbol"].to_list(), frame["quote_time"].to_list(), strict=True))
    if not answered:
        raise RealtimeUnavailable(
            "cannot list the futures contracts: " + "; ".join(errors[:3] or ["no answer"])
        )
    return rows


def still_trading(rows: Sequence[tuple[str, datetime | None]], today: date) -> list[str]:
    """The symbols of *rows* (symbol, its quote's stamp) whose contract has not expired."""
    evenings = [(symbol, _evening(stamp)) for symbol, stamp in rows]
    latest: dict[str, date] = {}
    for symbol, day in evenings:
        product = _SYMBOL.match(symbol).group("product")  # type: ignore[union-attr]
        if day is not None and day > latest.get(product, date.min):
            latest[product] = day
    this_month = (today.year % 100) * 100 + today.month
    out = []
    for symbol, day in evenings:
        product, yymm = _SYMBOL.match(symbol).group("product", "yymm")  # type: ignore[union-attr]
        month = int(yymm)
        if month < this_month:
            continue
        if month == this_month and (day is None or day < latest[product]):
            continue
        out.append(symbol)
    return out


def _evening(stamp: datetime | None) -> date | None:
    """The calendar day a stamp's session began on: 2:30 after midnight is the evening before."""
    return (stamp - timedelta(hours=3)).date() if stamp is not None else None


@dataclass(frozen=True)
class _Kept:
    on: date
    symbols: tuple[str, ...]


class FuturesMarket:
    """:class:`equitylake_core.realtime.RealtimeMarket` for the six futures exchanges.

    *listing* returns, of the candidate contracts it is given, the ones
    quoted now with their quotes' stamps (:func:`listed_contracts`); those
    not expired (:func:`still_trading`) are kept for the day in *cache_dir*. *stale_after* is the client's: a row of a trading product
    stamped longer ago than that is stale.
    """

    timezone = SHANGHAI_ZONE

    def __init__(
        self,
        *,
        listing: Callable[[Sequence[str]], list[tuple[str, datetime | None]]] | None = None,
        cache_dir: Path | None = None,
        clock: Callable[[], datetime] = shanghai_now,
        stale_after: float = 60.0,
    ):
        self._listing = listing
        self._cache_dir = cache_dir or user_cache_dir()
        self._clock = clock
        self._stale_after = stale_after
        self._lock = threading.Lock()
        self._kept: _Kept | None = None
        self._now: datetime | None = None

    # --- symbols ----------------------------------------------------------

    def resolve(self, queries: Sequence[str], *, kind: str | None = None) -> list[str]:
        return [self._resolve_one(query.strip()) for query in queries]

    def _resolve_one(self, query: str) -> str:
        named = _NAMED.match(query)
        if named:
            product = _BY_NAME.get(named.group("name"))
            if product is None:
                raise UnknownSymbol(query, _near_names(named.group("name")))
            return f"{product}{named.group('digits')}.{FUTURES[product].exchange}"
        match = _CODE.match(query)
        if match is None:
            raise UnknownSymbol(query)
        product = match.group("product").upper()
        spec = FUTURES.get(product)
        if spec is None:
            raise UnknownSymbol(query)
        suffix = match.group("exchange")
        if suffix:
            exchange = EXCHANGE_ALIASES.get(suffix.upper(), suffix.upper())
            if exchange != spec.exchange:
                raise UnknownSymbol(query, [f"{product}{match.group('digits')}.{spec.exchange}"])
        digits = match.group("digits")
        if len(digits) == 3:
            if spec.exchange != "CZC":
                raise UnknownSymbol(query)
            try:
                contract = parse_future_code(query.split(".")[0], "CZC", self._clock().date())
            except ValueError:
                raise UnknownSymbol(query) from None
            digits = f"{contract.year % 100:02d}{contract.month:02d}"
        if not 1 <= int(digits[2:]) <= 12:
            raise UnknownSymbol(query)
        return f"{product}{digits}.{spec.exchange}"

    def universe(self, board: str | None = None) -> list[str]:
        """Every contract quoted now on *board*: ``all``, an exchange, or a product."""
        key = (board or "all").strip().upper()
        key = EXCHANGE_ALIASES.get(key, key)
        if key == "ALL":
            products = list(FUTURES)
        elif key in EXCHANGES:
            products = [code for code, spec in FUTURES.items() if spec.exchange == key]
        elif key in FUTURES:
            products = [key]
        else:
            known = ", ".join(["all", *(code.lower() for code in EXCHANGES)])
            raise ValueError(f"unknown futures board {board!r}: one of {known}, or a product (rb)")
        wanted = set(products)
        return [s for s in self.contracts() if _SYMBOL.match(s).group("product") in wanted]  # type: ignore[union-attr]

    def contracts(self) -> list[str]:
        """Every futures contract quoted now, kept for the day."""
        today = shanghai_now(self._clock()).date()
        with self._lock:
            kept = self._kept
        if kept is not None and kept.on == today:
            return list(kept.symbols)
        path = self._cache_dir / f"futures-{today.isoformat()}.parquet"
        symbols: list[str] | None = None
        if path.is_file():
            try:
                symbols = pl.read_parquet(path)["symbol"].to_list()
            except (OSError, pl.exceptions.ComputeError, pl.exceptions.ColumnNotFoundError):
                path.unlink(missing_ok=True)
        if symbols is None:
            if self._listing is None:
                raise RealtimeUnavailable("no way to list the futures contracts")
            symbols = still_trading(self._listing(candidates(today)), today)
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            pl.DataFrame({"symbol": symbols}, schema={"symbol": pl.Utf8}).write_parquet(tmp)
            replace_with_retry(tmp, path)
            for old in path.parent.glob("futures-*.parquet"):
                if old != path:
                    old.unlink(missing_ok=True)
        with self._lock:
            self._kept = _Kept(today, tuple(symbols))
        return symbols

    # --- the session ------------------------------------------------------

    def session(self, now: datetime) -> Session:
        """The most live of the products' sessions: what "the futures market" is doing."""
        self._now = now
        seen = {product_session(product, now) for product in _REPRESENTATIVES}
        return min(seen, key=lambda s: (_RANK.index(s.state), -s.date.toordinal()))

    def enrich(self, frame: pl.DataFrame, session: Session) -> pl.DataFrame:
        """Each row's own product session and staleness."""
        now = self._now or self._clock()
        product = frame.get_column("symbol").str.extract(r"^([A-Z]{1,2})\d")
        return with_own_sessions(
            frame, product, product_session, now, stale_after=self._stale_after
        )


def with_own_sessions(
    frame: pl.DataFrame,
    product: pl.Series,
    session_of: Callable[[str, datetime], Session],
    now: datetime,
    *,
    stale_after: float | None,
) -> pl.DataFrame:
    """*frame* with each row's ``session_state`` and ``is_stale`` by its own product's session.

    A row is stale when it is from an earlier trading day and, with
    *stale_after*, when it is that many seconds old while its product trades.
    """
    sessions = {str(p): session_of(str(p), now) for p in product.unique().drop_nulls()}
    state = product.replace_strict(
        {p: s.state for p, s in sessions.items()}, default=None, return_dtype=pl.Utf8
    )
    due = product.replace_strict(
        {p: s.date for p, s in sessions.items()}, default=None, return_dtype=pl.Date
    )
    stale = pl.col("session_date").cast(pl.Date) < due
    if stale_after is not None:
        cutoff = shanghai_now(now).replace(tzinfo=None) - timedelta(seconds=stale_after)
        stamp = pl.col("quote_time").cast(pl.Datetime("us"))
        stale = stale | ((state == "continuous") & (stamp < cutoff))
    return frame.with_columns(
        session_state=pl.col("session_state").fill_null(state),
        is_stale=pl.col("is_stale").fill_null(stale.fill_null(False)),
    )


def under(receipt: RealtimeReceipt, session: Session) -> RealtimeReceipt:
    """*receipt* told by *session*, its products' own, rather than by the whole market's."""
    others = tuple(note for note in receipt.warnings if not note.startswith("the session of "))
    note = (
        f"the session of {session.date.isoformat()} is {session.state}: "
        "these prices are not moving now"
    )
    return replace(receipt, session=session, warnings=others if session.live else (note, *others))


#: One product of each timetable: what :meth:`FuturesMarket.session` asks about.
_REPRESENTATIVES = ("RB", "CU", "AU", "AP", "IF", "T")


def is_future(text: str) -> bool:
    """Whether *text* reads as a futures contract (``rb2705``, ``SA705``, ``螺纹钢2705``)."""
    text = text.strip()
    named = _NAMED.match(text)
    if named:
        return named.group("name") in _BY_NAME
    match = _CODE.match(text)
    return bool(match) and match.group("product").upper() in FUTURES


def _near_names(text: str) -> list[str]:
    return [name for name in _BY_NAME if text in name or name in text][:5]
