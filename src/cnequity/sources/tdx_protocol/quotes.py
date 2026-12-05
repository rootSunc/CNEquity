"""Quotes facade over the vendored TDX wire client.

Keeps the call shape the lake already used (``bars`` / ``xdxr`` / ``stocks``
returning row dicts). Index bars, minute bars, batch quotes and xdxr are read
on the core source protocol instead (``datasets/``, ``sources/tdx_quotes``).

What mootdx contributed on top of the wire protocol was small and is
reimplemented here: derive the market, cap the page at 800, page the security
list, and alias ``vol`` to ``volume``. Everything else it added (tenacity
retries, a tqdm progress bar on stderr, pandas conversion) the lake either does
itself or does not want.
"""

from __future__ import annotations

from datetime import date

from cnequity.sources.tdx_protocol._wire import (
    CATEGORY_DAILY,
    MAX_PAGE,
    MAX_TICK_PAGE,
    TdxWireClient,
)

# TDX market ids: 0 = Shenzhen, 1 = Shanghai.
MARKET_SZ = 0
MARKET_SH = 1

# Prefix rules lifted from mootdx's get_stock_market, kept so a caller that does
# not pass an explicit market keeps its previous behaviour.
_SH_PREFIXES = ("50", "51", "60", "68", "90", "110", "113", "132", "204")

_SECURITY_LIST_PAGE = 1000


def market_for_stock(symbol: str) -> int:
    return MARKET_SH if symbol.startswith(_SH_PREFIXES) else MARKET_SZ


def _with_volume(rows: list[dict] | None) -> list[dict]:
    """Alias ``vol`` to ``volume``; downstream schemas read the latter."""
    if not rows:
        return []
    for row in rows:
        if "vol" in row and "volume" not in row:
            row["volume"] = row["vol"]
    return rows


class Quotes:
    """Thin, connection-owning wrapper. Construct via :func:`factory`."""

    def __init__(self, client: TdxWireClient, server: tuple[str, int]):
        self._client = client
        self.server = server

    # --- lifecycle ---------------------------------------------------------

    @classmethod
    def factory(
        cls,
        *,
        server: tuple[str, int],
        timeout: int = 10,
        multithread: bool = False,
        heartbeat: bool = False,
    ) -> Quotes:
        host, port = server
        client = TdxWireClient(multithread=multithread, heartbeat=heartbeat)
        # The wire client reports a failed connect by returning False, not by
        # raising. Ignored, a dead cached server looked connected: every
        # request on it then timed out, and nothing ever chose another server.
        if not client.connect(host, int(port), time_out=timeout):
            raise ConnectionError(f"TDX server {host}:{port} did not accept a connection")
        return cls(client, (host, int(port)))

    def close(self) -> None:
        try:
            self._client.close()
        except Exception:  # noqa: BLE001 — close must never mask the real error
            pass

    @property
    def last_response_wire(self) -> bytes | None:
        """Exact bytes received by the most recent protocol request.

        ``TdxWireClient`` parsers operate on its socket object, so the
        response capture is exposed through that object rather than the
        normalized row-returning facade.  Test doubles may provide the same
        property directly on themselves.
        """
        wire = getattr(self._client, "last_response_wire", None)
        if wire is None:
            wire = getattr(getattr(self._client, "client", None), "last_response_wire", None)
        return wire

    def __enter__(self) -> Quotes:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    # --- data --------------------------------------------------------------

    def bars(
        self,
        symbol: str,
        frequency: int = CATEGORY_DAILY,
        market: int | None = None,
        start: int = 0,
        offset: int = MAX_PAGE,
    ) -> list[dict]:
        """Daily bars for a stock.

        Unlike mootdx — whose ``bars()`` had no ``market`` parameter and silently
        dropped one passed as a kwarg — an explicit market is honoured here. The
        caller derives it from the exchange suffix, which is authoritative;
        the prefix heuristic is only a fallback.
        """
        mkt = market_for_stock(symbol) if market is None else int(market)
        rows = self._client.get_security_bars(
            int(frequency), mkt, str(symbol), int(start), min(int(offset), MAX_PAGE)
        )
        return _with_volume(rows)

    def ticks(
        self,
        symbol: str,
        market: int | None = None,
        start: int = 0,
        offset: int = MAX_TICK_PAGE,
    ) -> list[dict]:
        """Same-session transaction records. ``start=0`` is the newest block."""
        mkt = market_for_stock(symbol) if market is None else int(market)
        rows = self._client.get_transaction_data(
            mkt, str(symbol), int(start), min(int(offset), MAX_TICK_PAGE)
        )
        return _with_volume(rows or [])

    def ticks_history(
        self,
        symbol: str,
        on_date: date | int,
        market: int | None = None,
        start: int = 0,
        offset: int = MAX_TICK_PAGE,
    ) -> list[dict]:
        """Transaction records for a past session.

        ``price_raw`` is left as the protocol's integer: the 1/100 scale that
        turns it into yuan holds for A-share stocks and not for funds or bonds
        (``_wire.constants.SECURITY_COEFFICIENT``), and this facade does not
        know which it was handed.
        """
        mkt = market_for_stock(symbol) if market is None else int(market)
        stamp = int(on_date.strftime("%Y%m%d")) if isinstance(on_date, date) else int(on_date)
        rows = self._client.get_history_transaction_data(
            mkt, str(symbol), int(start), min(int(offset), MAX_TICK_PAGE), stamp
        )
        return _with_volume(rows or [])

    def xdxr(self, symbol: str, market: int | None = None) -> list[dict]:
        mkt = market_for_stock(symbol) if market is None else int(market)
        return self._client.get_xdxr_info(mkt, str(symbol)) or []

    def stocks(self, market: int) -> list[dict]:
        """Full security list for one market, paged."""
        if market not in (MARKET_SZ, MARKET_SH):
            raise ValueError(f"unsupported TDX market id: {market!r}")
        count = self._client.get_security_count(market) or 0
        out: list[dict] = []
        for start in range(0, int(count), _SECURITY_LIST_PAGE):
            page = self._client.get_security_list(market, start)
            if not page:
                raise RuntimeError(
                    f"TDX security list for market={market} ended at offset={start} "
                    f"before declared count={count}"
                )
            out.extend(page)
        return out
