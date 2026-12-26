"""``cne.option_chain``: every strike of a series now, with implied volatility and Greeks.

**What a series is.** A commodity option's is its futures contract
(``cu2702``). An index's or an ETF's is an expiry month: ``510300`` with
``expiry="2701"``; without one, the nearest. Sina lists the strikes
(``OptionService.getOptionData``; ``OP_UP_`` / ``OP_DOWN_`` lines for ETFs),
:mod:`.options` quotes them. Against ``option_bars`` of 2026-12-25 its lists
were whole for the busiest series of 47 of 54 products, short of two to eight
strikes for six (AD, AL, BU, LI, PL, ZN), and empty for ZC.

**Greeks** are worked out here as the lake's ``option_greeks`` are
(:mod:`cnequity.domain.option_greeks`), in the same units, from the prices now:

* ``mark`` is the middle of the best bid and ask when both are there and
  close (:data:`WIDEST`), else the last trade (``mark_basis``); null when the
  line is of an earlier trading day than its series;
* ``forward`` is the futures contract's last price, or for an index or ETF
  what put-call parity gives at the three strikes nearest the money;
* the rate is the lake's latest three-month Shibor, or 2% without a lake.

``greeks_status`` says why a row has none, as the lake's ``status`` does.
"""

from __future__ import annotations

import json
import logging
import re
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from typing import Any

import polars as pl

from cnequity.domain.derivatives import CFFEX_INDEX_UNDERLYINGS, parse_option_code
from cnequity.domain.futures_products import product_spec
from cnequity.domain.market_time import SHANGHAI_ZONE, shanghai_now
from cnequity.domain.option_expiry import option_expiry
from cnequity.domain.option_greeks import RATE_INDICATOR, compute_option_greeks
from cnequity.realtime.futures import FuturesMarket, under
from cnequity.realtime.options import (
    ETF_UNDERLYINGS,
    INDEX_PRODUCTS,
    OPTIONS,
    QUOTE_URL,
    OptionMarket,
    SinaOptionSource,
    own_session,
)
from cnequity.sources import sina
from equitylake_core.realtime import (
    Limits,
    RealtimeClient,
    RealtimeReceipt,
    RealtimeResult,
    RealtimeUnavailable,
    UnknownSymbol,
)
from equitylake_core.source import Fetcher, FetchError, Request

logger = logging.getLogger(__name__)

LIST_URL = (
    "https://stock.finance.sina.com.cn/futures/api/openapi.php/OptionService.getOptionData"
    "?type=futures&product={product}&exchange={exchange}&pinzhong={series}"
)
_SINA_EXCHANGE = {
    "SHF": "shfe", "INE": "ine", "DCE": "dce", "CZC": "czce", "GFE": "gfex", "CFE": "cffex",
}  # fmt: skip
#: Exchanges whose products Sina lists without the ``_o`` it adds elsewhere.
_PLAIN = ("CZC", "CFE")
#: Seconds a series' list of strikes is reused; exchanges add strikes overnight.
LIST_TTL = 600.0
#: Months ahead an ETF option may be listed.
_ETF_MONTHS = 9
#: The widest bid-ask spread whose middle is a price: this share of it, or four ticks.
WIDEST = 0.2
_ETF_TICK = 0.0001

_GREEKS = ("iv", "delta", "gamma", "vega", "theta", "rho")
_STAMPED = pl.Datetime("us", SHANGHAI_ZONE)
SCHEMA: dict[str, Any] = {
    "symbol": pl.Utf8,
    "name": pl.Utf8,
    "underlying_symbol": pl.Utf8,
    "expiry_date": pl.Date,
    "strike": pl.Float64,
    "option_type": pl.Utf8,
    "last": pl.Float64,
    "change": pl.Float64,
    "pct_change": pl.Float64,
    "prev_close": pl.Float64,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "bid1": pl.Float64,
    "bid_vol1": pl.Int64,
    "ask1": pl.Float64,
    "ask_vol1": pl.Int64,
    "volume": pl.Int64,
    "amount": pl.Float64,
    "open_interest": pl.Int64,
    "underlying_last": pl.Float64,
    "forward": pl.Float64,
    "forward_source": pl.Utf8,
    "mark": pl.Float64,
    "mark_basis": pl.Utf8,
    **dict.fromkeys(_GREEKS, pl.Float64),
    "greeks_status": pl.Utf8,
    "time_to_expiry": pl.Float64,
    "rate": pl.Float64,
    "rate_source": pl.Utf8,
    "model": pl.Utf8,
    "limit_up": pl.Float64,
    "limit_down": pl.Float64,
    "multiplier": pl.Float64,
    "exchange": pl.Utf8,
    "session_date": pl.Date,
    "session_state": pl.Utf8,
    "quote_time": _STAMPED,
    "is_stale": pl.Boolean,
    "fetched_at": _STAMPED,
    "source": pl.Utf8,
    "origin": pl.Utf8,
}

_INDEX_SERIES = re.compile(r"^(?P<product>IO|HO|MO)(?P<yymm>\d{4})?(?:\.(?:CFE|CFFEX))?$")
_SIX_DIGITS = re.compile(r"^(?P<code>\d{6})(?:\.(?P<exchange>SH|SZ))?$")
_MONTH = re.compile(r"^(?:20)?(?P<yy>\d{2})-?(?P<mm>0[1-9]|1[0-2])(?:-?\d{2})?$")
_ETF_LIST = re.compile(
    r'^var hq_str_OP_(?P<side>UP|DOWN)_(?P<code>\d{6})(?P<yymm>\d{4})="(?P<body>[^"]*)"'
)


@dataclass(frozen=True)
class Series:
    """The options of one underlying that expire together."""

    underlying: str
    exchange: str
    yymm: str
    product: str | None = None

    @property
    def key(self) -> str:
        return f"{self.product or self.underlying[:6]}{self.yymm}.{self.exchange}"

    @property
    def expiry(self) -> date | None:
        year, month = 2000 + int(self.yymm[:2]), int(self.yymm[2:])
        return option_expiry(self.exchange, self.product or "", year, month)


def expiry_month(expiry: str | date) -> str:
    """``2701`` for that, ``2027-01``, ``202701``, ``2027-01-15`` or a date."""
    if isinstance(expiry, date):
        return expiry.strftime("%y%m")
    match = _MONTH.match(str(expiry).strip())
    if match is None:
        raise ValueError(f"expiry must be a month such as 2701 or 2027-01, or all; got {expiry!r}")
    return match["yy"] + match["mm"]


class OptionChains:
    """Option quotes and chains over one fetcher.

    *futures* and *stocks* quote the underlyings; *config* is the lake's, for
    the rate and the expiries the rules do not give.
    """

    def __init__(
        self,
        fetcher: Fetcher,
        config,
        *,
        futures: Callable[[], RealtimeClient],
        stocks: RealtimeClient,
        limits: Limits | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self._fetcher, self._config = fetcher, config
        self._futures, self._stocks = futures, stocks
        self._clock, self._monotonic = clock, monotonic
        self._lock = threading.Lock()
        #: Series by the key the quoting client asks for it with.
        self._series: dict[str, Series] = {}
        #: What was listed: a series' symbols, or an ETF's months; with when.
        self._listed: dict[str, tuple[float, dict[str, list[str]]]] = {}
        self._rate: tuple[date, pl.DataFrame | None] | None = None
        self.client = RealtimeClient(
            OptionMarket(self._symbols_of, clock=lambda: shanghai_now(clock())),
            [SinaOptionSource()],
            fetcher,
            limits=limits,
            clock=clock,
        )

    # --- quotes -----------------------------------------------------------

    def quote(self, symbols, *, depth: bool = False) -> RealtimeResult:
        result = self.client.quote(symbols, depth=depth)
        return RealtimeResult(result.frame, self._receipt([result]))

    # --- which series -----------------------------------------------------

    def series(self, underlying: str, expiry: str | date | None = None) -> list[Series]:
        """The series *underlying* and *expiry* name, nearest first."""
        text = underlying.strip().upper()
        if match := _INDEX_SERIES.match(text):
            return self._index_series(match["product"], match["yymm"], expiry)
        if match := _SIX_DIGITS.match(text):
            code = match["code"]
            if (index := f"{code}.SH") in INDEX_PRODUCTS and match["exchange"] != "SZ":
                return self._index_series(INDEX_PRODUCTS[index], None, expiry)
            for etf in ETF_UNDERLYINGS:
                if etf[:6] == code and match["exchange"] in (None, etf[-2:]):
                    return self._etf_series(etf, expiry)
            raise ValueError(
                f"no options are listed on {underlying}: the ETFs are "
                f"{', '.join(ETF_UNDERLYINGS)}, the indices {', '.join(INDEX_PRODUCTS)}"
            )
        if text in OPTIONS:
            raise ValueError(f"name the futures contract, such as {text.lower()}2705")
        (symbol,) = FuturesMarket().resolve([underlying])
        code, exchange = symbol.split(".")
        product, yymm = code[:-4], code[-4:]
        if product not in OPTIONS:
            raise ValueError(f"no options are listed on {symbol}")
        if expiry is not None:
            raise ValueError(f"{symbol} is one series already: expiry= goes with an index or ETF")
        return [Series(symbol, exchange, yymm, product)]

    def _picked(self, series: list[Series], expiry: str | date | None, what: str) -> list[Series]:
        if expiry == "all":
            return series
        if expiry is not None:
            wanted = expiry_month(expiry)
            series = [one for one in series if one.yymm == wanted]
            if not series:
                raise ValueError(f"no options on {what} expire in {wanted}")
        return series[:1]

    def _index_series(
        self, product: str, yymm: str | None, expiry: str | date | None
    ) -> list[Series]:
        if yymm and expiry is not None:
            raise ValueError(f"{product}{yymm} names its expiry already")
        today = shanghai_now(self._clock()).date()
        index = CFFEX_INDEX_UNDERLYINGS[product]
        ahead = [
            Series(index, "CFE", f"{at // 12 % 100:02d}{at % 12 + 1:02d}", product)
            for at in range(today.year * 12 + today.month - 1, today.year * 12 + today.month + 14)
        ]
        ahead = [one for one in ahead if one.expiry is not None and one.expiry >= today]
        # This month and the next two, then the three quarter ends after them.
        quarters = [one for one in ahead[3:] if int(one.yymm[2:]) % 3 == 0]
        return self._picked(ahead[:3] + quarters[:3], yymm or expiry, index)

    def _etf_series(self, etf: str, expiry: str | date | None) -> list[Series]:
        today = shanghai_now(self._clock()).date()
        series = [Series(etf, etf[-2:], month) for month in sorted(self._etf_months(etf))]
        series = [one for one in series if one.expiry is None or one.expiry >= today]
        if not series:
            raise RealtimeUnavailable(f"Sina lists no options on {etf}")
        return self._picked(series, expiry, etf)

    # --- which strikes ----------------------------------------------------

    def _kept(self, key: str, fetch: Callable[[], dict[str, list[str]]]) -> dict[str, list[str]]:
        now = self._monotonic()
        with self._lock:
            kept = self._listed.get(key)
        if kept is not None and now - kept[0] < LIST_TTL:
            return kept[1]
        found = fetch()
        if found:
            with self._lock:
                self._listed[key] = (now, found)
        return found

    def _ask(self, request: Request) -> bytes:
        (body,) = self._fetcher.fetch_all([request])
        if isinstance(body, FetchError):
            raise RealtimeUnavailable(f"Sina did not list the options: {body}")
        return body

    def _etf_months(self, etf: str) -> dict[str, list[str]]:
        """Each listed month's contracts."""

        def fetch() -> dict[str, list[str]]:
            today = shanghai_now(self._clock()).date()
            first = today.year * 12 + today.month - 1
            months = [
                f"{at // 12 % 100:02d}{at % 12 + 1:02d}"
                for at in range(first, first + 1 + _ETF_MONTHS)
            ]
            codes = [f"OP_{side}_{etf[:6]}{month}" for month in months for side in ("UP", "DOWN")]
            request = Request(
                sina.SOURCE, f"option_list:{etf}", QUOTE_URL + ",".join(codes), archive=False
            )
            found: dict[str, list[str]] = {}
            for line in self._ask(request).decode("gb18030", errors="replace").splitlines():
                match = _ETF_LIST.match(line.strip())
                if match is None:
                    continue
                for code in filter(None, match["body"].split(",")):
                    contract = f"{code.removeprefix('CON_OP_')}.{etf[-2:]}"
                    found.setdefault(match["yymm"], []).append(contract)
            return found

        return self._kept(etf, fetch)

    def _symbols_of(self, key: str) -> list[str]:
        series = self._series[key]
        if series.product is None:
            return self._etf_months(series.underlying).get(series.yymm, [])
        return self._kept(key, lambda: self._strikes(series)).get(key, [])

    def _strikes(self, series: Series) -> dict[str, list[str]]:
        product = str(series.product).lower()
        url = LIST_URL.format(
            product=product if series.exchange in _PLAIN else f"{product}_o",
            exchange=_SINA_EXCHANGE[series.exchange],
            series=product + series.yymm,
        )
        request = Request(sina.SOURCE, f"option_list:{series.key}", url, archive=False)
        body = self._ask(request)
        today = shanghai_now(self._clock()).date()
        try:
            data = json.loads(body)["result"]["data"]
            codes = [str(row[-1]) for side in ("up", "down") for row in data.get(side) or []]
            symbols = [parse_option_code(c, series.exchange, today).symbol for c in codes]
        except (ValueError, KeyError, TypeError, AttributeError, IndexError) as exc:
            raise RealtimeUnavailable(f"unreadable option list from Sina: {exc!r}") from None
        return {series.key: symbols} if symbols else {}

    # --- the chain --------------------------------------------------------

    def chain(self, underlying: str, expiry: str | date | None = None) -> RealtimeResult:
        """Every strike of the series, calls before puts, in strike order."""
        wanted = self.series(underlying, expiry)
        results = []
        for series in wanted:
            self._series[series.key] = series
            if not self._symbols_of(series.key):
                raise ValueError(f"no options are listed on {series.key}")
            results.append(self.client.market(board=series.key, depth=True))
        quotes = pl.concat([result.frame for result in results], how="vertical_relaxed")
        receipt = self._receipt(results)
        missing, untraded = receipt.missing, []
        if missing and not any(attempt.errors or attempt.skipped for attempt in receipt.attempts):
            # Sina answers an empty line for a strike with no trade in months, or ever.
            listed = len(missing) + quotes.height
            untraded = [
                f"{len(missing)} of {listed} strikes have no quote at Sina, as is usual without a recent trade"
            ]
            missing = {}
        frame, notes = self._with_greeks(self._with_lake_expiries(quotes))
        frame = frame.sort("expiry_date", "strike", "option_type", nulls_last=True)
        return RealtimeResult(
            frame.select(pl.col(name).cast(dtype) for name, dtype in SCHEMA.items()),
            replace(
                receipt,
                kind="option_chain",
                missing=missing,
                warnings=(*receipt.warnings, *notes, *untraded),
            ),
        )

    def _receipt(self, results: list[RealtimeResult]) -> RealtimeReceipt:
        """One receipt for *results*, whose session is their own products', not the stocks'."""
        receipts = [result.receipt for result in results]
        products = pl.concat([result.frame.select("product") for result in results])
        merged = RealtimeReceipt(
            kind="quote",
            session=receipts[0].session,
            asked_at=min(r.asked_at for r in receipts),
            attempts=tuple(attempt for r in receipts for attempt in r.attempts),
            missing={symbol: why for r in receipts for symbol, why in r.missing.items()},
            precision={column: how for r in receipts for column, how in r.precision.items()},
            age=max(r.age for r in receipts),
        )
        return under(merged, own_session(products, self._clock()))

    def _underlying(self, symbol: str, day: date) -> tuple[float | None, date, list[str]]:
        """The underlying's last price, the trading day to price on, and what to say.

        *day* is the options' latest. An underlying that has moved on to a later
        one takes the chain with it: strikes not traded since then have no
        price. One that is behind has no price to give.
        """
        future = symbol not in ETF_UNDERLYINGS and symbol not in INDEX_PRODUCTS
        try:
            client = self._futures() if future else self._stocks
            row = client.quote(symbol).frame.row(0, named=True)
        except (RealtimeUnavailable, UnknownSymbol) as exc:
            return None, day, [f"no quote for the underlying {symbol}: {exc}"]
        own = row["session_date"]
        if own is None or own < day:
            return (
                None,
                day,
                [f"the underlying {symbol} was last quoted on {own}, its options on {day}"],
            )
        if own > day:
            note = (
                f"no strike has traded on {own}, the underlying's trading day; the latest is {day}"
            )
            return row["last"], own, [note]
        return row["last"], day, []

    def _with_greeks(self, quotes: pl.DataFrame) -> tuple[pl.DataFrame, list[str]]:
        latest = quotes["session_date"].max()
        assert isinstance(latest, date)
        underlying = str(quotes["underlying_symbol"][0])
        exchange, product = quotes.select("exchange", "product").row(0)
        last, day, notes = self._underlying(underlying, latest)
        spec = OPTIONS.get(product) if product else None
        tick = spec.tick_size if spec else _ETF_TICK
        spread, middle = pl.col("ask1") - pl.col("bid1"), (pl.col("ask1") + pl.col("bid1")) / 2
        now = pl.col("session_date") == day
        close = (spread >= 0) & (spread <= pl.max_horizontal(middle * WIDEST, pl.lit(4 * tick)))
        basis = (
            pl.when(now & close)
            .then(pl.lit("mid"))
            .when(now & (pl.col("volume") > 0) & pl.col("last").is_not_null())
            .then(pl.lit("last"))
        )
        quotes = quotes.with_columns(mark_basis=basis).with_columns(
            mark=pl.when(pl.col("mark_basis") == "mid")
            .then(middle)
            .when(pl.col("mark_basis") == "last")
            .then(pl.col("last"))
            .round(6),
            underlying_last=pl.lit(last, dtype=pl.Float64),
        )
        contracts = quotes.select(
            "symbol",
            "expiry_date",
            exercise_style=pl.lit(self._style(exchange, product, quotes["symbol"][0]), pl.Utf8),
            expiry_month=pl.lit(None, dtype=pl.Date),
        )
        solved = compute_option_greeks(
            quotes.select(
                "symbol",
                "exchange",
                "underlying_symbol",
                "option_type",
                "strike",
                trade_date=pl.lit(day),
                settle=pl.col("mark"),
            ),
            contracts=contracts,
            futures=pl.DataFrame(
                {"symbol": [underlying], "trade_date": [day], "settle": [last]},
                schema={"symbol": pl.Utf8, "trade_date": pl.Date, "settle": pl.Float64},
            ),
            rates=self._rates(day),
        )
        solved = solved.select(
            "symbol",
            pl.col("underlying_price").alias("forward"),
            pl.col("forward_source").replace("future_settle", "future_last"),
            "time_to_expiry",
            "rate",
            "rate_source",
            "model",
            *_GREEKS,
            pl.col("status").alias("greeks_status"),
        )
        return quotes.join(solved, on="symbol", how="left"), notes

    @staticmethod
    def _style(exchange: str, product: str | None, symbol: str) -> str | None:
        if product is None:
            return "european"
        code = symbol.split(".")[0]
        yymm = code[len(product) : len(product) + 4]
        delivery = date(2000 + int(yymm[:2]), int(yymm[2:]), 1)
        spec = product_spec(exchange, product, "option", delivery=delivery)
        return None if spec is None else spec.exercise_style

    # --- the lake ---------------------------------------------------------

    def _load(self, dataset: str, **options) -> pl.DataFrame | None:
        from cnequity.config.trial import is_trial_lake
        from cnequity.query import load

        if self._config is None or is_trial_lake(self._config):
            return None
        try:
            return load(dataset, config=self._config, **options)
        except Exception as exc:  # noqa: BLE001 — without the lake the chain still stands
            logger.info("realtime: the lake gave no %s: %s", dataset, exc)
            return None

    def _rates(self, day: date) -> pl.DataFrame | None:
        """The lake's Shibor up to *day*, read once a day."""
        if self._rate is None or self._rate[0] != day:
            found = self._load("macro_indicators", start=day - timedelta(days=30), end=day)
            if found is not None:
                found = found.filter(pl.col("indicator_id") == RATE_INDICATOR)
            self._rate = (day, found)
        return self._rate[1]

    def _with_lake_expiries(self, quotes: pl.DataFrame) -> pl.DataFrame:
        """*quotes* with the lake's expiry where the exchanges' rules give none."""
        if not quotes["expiry_date"].has_nulls():
            return quotes
        contracts = self._load("option_contracts", symbols=quotes["symbol"].to_list())
        if contracts is None or contracts.is_empty():
            return quotes
        known = contracts.filter(pl.col("dates_basis") == "exchange").select(
            "symbol", pl.col("expiry_date").alias("_lake")
        )
        return (
            quotes.join(known, on="symbol", how="left")
            .with_columns(pl.col("expiry_date").fill_null(pl.col("_lake")))
            .drop("_lake")
        )
