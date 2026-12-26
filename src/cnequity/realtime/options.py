"""Realtime quotes of China's exchange-traded options, from Sina's option lines.

**Symbols** are the lake's (``option_bars``): ``IO2701C3900.CFE``,
``CU2702P98000.SHF``, ``SR2705C5400.CZC``; an ETF option is its exchange code,
``10012880.SH`` or ``90008589.SZ``. A user may type ``io2701c3900``,
``m2705-C-3000`` or ``SR705C5400``. CZCE's second series (``MS``) and GFEX's
lithium hydroxide are not on Sina (2026-12-26).

**Columns.** The quote columns of :func:`equitylake_core.realtime.quote_schema`
plus :data:`COLUMNS`. As for futures, ``prev_close`` is the previous
settlement, so ``pct_change`` is the one the exchanges and Sina show; volume
and open interest are lots, one side.

Checked against ``option_bars`` of 2026-12-24/25 on CU2702, IO2701, MA2703 and
SI2702: the previous settlement, high, volume and open interest agree on
every row read after the close. Turnover arrives as points × lots (CZCE: that
over the multiplier once more, rounded) and is multiplied out; ETF options'
is in yuan already.

**A line keeps the day of its last trade.** A strike that has not traded for
weeks still shows that day's prices, volume and previous settlement, so
``session_date`` is the line's own and ``is_stale`` says it is not of the
current trading day. A quiet strike is not stale by the clock alone, as a
futures contract is.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from typing import Any

import polars as pl

from cnequity.domain.derivatives import (
    CFFEX_INDEX_UNDERLYINGS,
    OptionContract,
    parse_option_code,
)
from cnequity.domain.futures_products import PRODUCTS, ProductSpec, product_spec
from cnequity.domain.market_time import SHANGHAI_ZONE, shanghai_now
from cnequity.domain.option_expiry import option_expiry
from cnequity.realtime._symbols import number, positive
from cnequity.realtime.futures import (
    EXCHANGE_ALIASES,
    product_session,
    trading_day,
    with_own_sessions,
)
from cnequity.realtime.market import session_at
from cnequity.sources import sina
from equitylake_core.realtime import DEPTH_LEVELS, Session, UnknownSymbol
from equitylake_core.source import FetchError, Request

QUOTE_URL = "https://hq.sinajs.cn/list="
#: Codes per request: an option code is three times a stock's.
BATCH_SIZE = 250

#: The ETFs options are written on, SSE's then SZSE's.
ETF_UNDERLYINGS = (
    "510050.SH", "510300.SH", "510500.SH", "588000.SH", "588080.SH",
    "159901.SZ", "159915.SZ", "159919.SZ", "159922.SZ",
)  # fmt: skip
#: Shares in one ETF option; a contract adjusted for a dividend holds another number.
ETF_UNIT = 10_000.0

#: What an option quote adds to the quote columns.
COLUMNS: dict[str, Any] = {
    "exchange": pl.Utf8,
    "product": pl.Utf8,
    "underlying_symbol": pl.Utf8,
    "option_type": pl.Utf8,
    "strike": pl.Float64,
    "expiry_date": pl.Date,
    "multiplier": pl.Float64,
    "open_interest": pl.Int64,
    "pre_settle": pl.Float64,
}

#: The latest spec of each option product, by product code.
OPTIONS: dict[str, ProductSpec] = {
    spec.product: spec for spec in PRODUCTS if spec.kind == "option"
}  # versions are in delivery order: the last wins
#: The index futures whose hours a CFFEX index option keeps.
_HOURS_OF = {"IO": "IF", "HO": "IH", "MO": "IM"}
_ETF = "ETF"

_CODE = re.compile(
    r"^(?P<product>[A-Z]{1,2})(?P<digits>\d{3,4})(?P<tag>MS)?-?(?P<side>[CP])-?"
    r"(?P<strike>\d+(?:\.\d+)?)(?:\.(?P<exchange>[A-Z]+))?$"
)
_ETF_CODE = re.compile(r"^(?P<code>[19]\d{7})(?:\.(?P<exchange>SH|SZ))?$")
_LINE = re.compile(r'^var hq_str_(?P<kind>P_OP_|CON_OP_)(?P<code>\w+)="(?P<body>[^"]*)";?\s*$')


def is_option(text: str) -> bool:
    """Whether *text* reads as an option contract (``io2701C3900``, ``10012880``)."""
    code = text.strip().upper()
    match = _CODE.match(code)
    return bool(_ETF_CODE.match(code)) or (match is not None and match["product"] in OPTIONS)


def contract_of(symbol: str) -> OptionContract:
    """The contract a lake symbol names (not an ETF option's, whose code says nothing)."""
    code, exchange = symbol.rsplit(".", 1)
    # The lake's codes carry two-digit years: the day only resolves one-digit ones.
    return parse_option_code(code, exchange, date.min)


def option_session(product: str, now: datetime) -> Session:
    """The session options of *product* (or ``ETF``) are in at *now*."""
    return (
        session_at(now)
        if product == _ETF
        else product_session(_HOURS_OF.get(product, product), now)
    )


# --- the source ------------------------------------------------------------


def sina_code(symbol: str) -> str:
    """``CU2702C98000.SHF`` as Sina asks for it: ``P_OP_cu2702C98000``."""
    code, exchange = symbol.rsplit(".", 1)
    if exchange in ("SH", "SZ"):
        return "CON_OP_" + code
    product = re.match(r"[A-Z]+", code).group()  # type: ignore[union-attr]
    return "P_OP_" + product.lower() + code[len(product) :]


class SinaOptionSource:
    """Sina's option lines; sent under Sina's pacing, as its stock quotes are."""

    name = sina.SOURCE
    capabilities = frozenset({"quote", "depth"})
    precision: Mapping[str, str] = {
        "amount": "points × lots × multiplier; CZCE's arrives rounded to a few hundred yuan"
    }

    def covers(self, kind: str, symbol: str) -> bool:
        return kind == "quote" and is_option(symbol)

    def requests(
        self, kind: str, symbols: Sequence[str], options: Mapping[str, Any]
    ) -> list[Request]:
        out = []
        for start in range(0, len(symbols), BATCH_SIZE):
            batch = symbols[start : start + BATCH_SIZE]
            codes = [sina_code(symbol) for symbol in batch]
            out.append(
                Request(
                    sina.SOURCE,
                    f"option_quotes:{codes[0]}+{len(codes)}",
                    QUOTE_URL + ",".join(codes),
                    archive=False,
                    cells=tuple((kind, symbol) for symbol in batch),
                )
            )
        return out

    def parse(self, kind: str, request: Request, body: bytes, session: Session) -> pl.DataFrame:
        asked = {sina_code(symbol): symbol for _kind, symbol in request.cells}
        try:
            rows = quote_rows(body.decode("gb18030", errors="replace"), asked)
        except ValueError as exc:
            raise FetchError(request, str(exc)) from None
        return pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()


def quote_rows(text: str, asked: Mapping[str, str]) -> list[dict[str, Any]]:
    """The rows of a Sina option answer; *asked* maps Sina's codes to the lake's symbols."""
    rows = []
    seen = 0
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        match = _LINE.match(line)
        if match is None:
            raise ValueError(f"unexpected Sina option line: {line[:80]!r}")
        seen += 1
        fields = match["body"].split(",")
        symbol = asked.get(match["kind"] + match["code"])
        # An ETF option's line ends with its side and expiry.
        if symbol is None or len(fields) < (47 if match["kind"] == "CON_OP_" else 45):
            continue
        rows.append(_row(symbol, fields))
    if text.strip() and not seen:
        raise ValueError("Sina option response has no quote lines")
    return rows


def _count(text: str) -> int | None:
    value = number(text)
    return None if value is None else int(value)


def _row(symbol: str, fields: list[str]) -> dict[str, Any]:
    etf = symbol.endswith((".SH", ".SZ"))
    terms = _etf_terms(symbol, fields) if etf else _terms(symbol)
    open_ = positive(number(fields[9]))
    turnover = number(fields[42])
    scale = 1.0 if etf else terms["multiplier"]
    if scale is not None and terms["exchange"] == "CZC":
        scale *= terms["multiplier"]
    try:
        stamp = datetime.fromisoformat(fields[32])
    except ValueError:
        stamp = None
    row: dict[str, Any] = {
        "symbol": symbol,
        "name": fields[37] or None,
        "last": positive(number(fields[2])) if open_ else None,
        "prev_close": positive(number(fields[44])),
        "open": open_,
        "high": positive(number(fields[39])),
        "low": positive(number(fields[40])),
        "volume": _count(fields[41]),
        "amount": None if turnover is None or scale is None else round(turnover * scale, 2),
        "limit_up": positive(number(fields[10])),
        "limit_down": positive(number(fields[11])),
        "quote_time": stamp,
        "session_date": None if stamp is None else trading_day(stamp),
        "open_interest": _count(fields[5]),
        "pre_settle": positive(number(fields[44])),
        **terms,
    }
    # Asks are listed from the fifth level down to the first, bids from the first up.
    asks = [*zip(fields[12:22:2], fields[13:22:2], strict=True)][::-1]
    bids = [*zip(fields[22:32:2], fields[23:32:2], strict=True)]
    for side, pairs in (("ask", asks), ("bid", bids)):
        for level, (price, quantity) in enumerate(pairs[:DEPTH_LEVELS], start=1):
            volume = _count(quantity) or None
            row[f"{side}{level}"] = positive(number(price)) if volume else None
            row[f"{side}_vol{level}"] = volume
    return row


def _terms(symbol: str) -> dict[str, Any]:
    contract = contract_of(symbol)
    series = contract.series
    spec = product_spec(
        contract.exchange, contract.product, "option", delivery=series.delivery_month
    )
    return {
        "exchange": contract.exchange,
        "product": contract.product,
        "underlying_symbol": contract.underlying_symbol,
        "option_type": contract.option_type,
        "strike": contract.strike,
        "expiry_date": None
        if contract.series_tag
        else option_expiry(contract.exchange, contract.product, series.year, series.month),
        "multiplier": None if spec is None else spec.multiplier,
    }


def _etf_terms(symbol: str, fields: list[str]) -> dict[str, Any]:
    exchange = symbol[-2:]
    try:
        expiry = date.fromisoformat(fields[46])
    except (IndexError, ValueError):
        expiry = None
    return {
        "exchange": exchange,
        "product": None,
        "underlying_symbol": f"{fields[36]}.{exchange}",
        "option_type": fields[45] if fields[45] in ("C", "P") else None,
        "strike": positive(number(fields[7])),
        "expiry_date": expiry,
        "multiplier": ETF_UNIT if fields[43] == "M" else None,
    }


# --- the market ------------------------------------------------------------


class OptionMarket:
    """:class:`equitylake_core.realtime.RealtimeMarket` for exchange-traded options.

    *listing* answers the contracts of one series (:mod:`.chains`): a "board"
    here is a series, as there is no use in quoting all ten thousand at once.
    """

    timezone = SHANGHAI_ZONE

    def __init__(
        self,
        listing: Callable[[str], list[str]],
        *,
        clock: Callable[[], datetime] = shanghai_now,
    ):
        self._listing = listing
        self._clock = clock
        self._now: datetime | None = None

    def resolve(self, queries: Sequence[str], *, kind: str | None = None) -> list[str]:
        return [self._resolve_one(query) for query in queries]

    def _resolve_one(self, query: str) -> str:
        code = query.strip().upper()
        if etf := _ETF_CODE.match(code):
            exchange = "SH" if code.startswith("1") else "SZ"
            if etf["exchange"] not in (None, exchange):
                raise UnknownSymbol(query, [f"{etf['code']}.{exchange}"])
            return f"{etf['code']}.{exchange}"
        match = _CODE.match(code)
        spec = OPTIONS.get(match["product"]) if match else None
        if match is None or spec is None:
            raise UnknownSymbol(query)
        suffix = match["exchange"]
        bare = code.split(".")[0] if "." not in match["strike"] else code.removesuffix(f".{suffix}")
        try:
            symbol = parse_option_code(bare, spec.exchange, self._clock().date()).symbol
        except ValueError:
            raise UnknownSymbol(query) from None
        if suffix and EXCHANGE_ALIASES.get(suffix, suffix) != spec.exchange:
            raise UnknownSymbol(query, [symbol])
        return symbol

    def universe(self, board: str | None = None) -> list[str]:
        if board is None:
            raise ValueError("name a series of options, not the whole market")
        return self._listing(board)

    def session(self, now: datetime) -> Session:
        """The A-share session; each row carries its own product's (:func:`own_session`)."""
        self._now = now
        return session_at(now)

    def enrich(self, frame: pl.DataFrame, session: Session) -> pl.DataFrame:
        frame = with_own_sessions(
            frame,
            frame["product"].fill_null(_ETF),
            option_session,
            self._now or self._clock(),
            stale_after=None,
        )
        return frame.with_columns(pl.col(name).cast(dtype) for name, dtype in COLUMNS.items())


#: How a state ranks when one session stands for several products: the most live first.
_RANK = (
    "continuous",
    "closing_auction",
    "opening_auction",
    "break",
    "closed",
    "pre_open",
    "non_trading_day",
)


def own_session(frame: pl.DataFrame, now: datetime) -> Session:
    """The most live session among the products *frame* quotes."""
    products = frame["product"].fill_null(_ETF).unique().to_list()
    seen = [option_session(product, now) for product in products]
    return min(seen, key=lambda s: (_RANK.index(s.state), -s.date.toordinal()))


#: The index a CFFEX option product is written on, by the index's symbol.
INDEX_PRODUCTS = {index: product for product, index in CFFEX_INDEX_UNDERLYINGS.items()}
