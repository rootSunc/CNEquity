"""The ``daily_bars`` tip from TDX batch quotes (``sources.tdx_quotes``), 80 codes a packet.

Only for the session the quotes describe (see
``domain.market_time.last_closed_session``; the caller checks). A symbol that
did not trade (volume 0), lacks a price coefficient, or does not come back is
simply absent: the per-symbol path owns it.

Measured 2026-09-26 against the 2026-09-24 TDX daily bars, 5,222 SH/SZ
symbols in 66 requests (11.8 s): OHLC and amount identical for every traded
symbol; volume identical for 99.3%, and one lot lower for 38 names — the quote
truncates odd lots where the K-line rounds them.
"""

from __future__ import annotations

from datetime import date

from cnequity.sources import tdx_quotes

_MARKETS = {"SH": 1, "SZ": 0}


def pairs_for(symbols: list[str]) -> list[tuple[int, str]]:
    """``(market, code)`` of the SH and SZ *symbols*; TDX quotes carry no BJ market."""
    out = []
    for symbol in symbols:
        code, _, exchange = symbol.partition(".")
        if exchange in _MARKETS:
            out.append((_MARKETS[exchange], code))
    return out


def bar_rows(quotes: list[dict], trade_date: date) -> dict[str, dict]:
    """``daily_bars`` rows for *trade_date* from raw *quotes*, by symbol."""
    from cnequity.adapters.tdx_protocol._wire.helper import get_security_coefficient

    out: dict[str, dict] = {}
    for row in quotes:
        if int(row.get("vol") or 0) <= 0:
            continue
        try:
            coefficient = get_security_coefficient(row["market"], row["code"])
        except NotImplementedError:
            continue
        prices = [
            round(row[key] * coefficient, 4)
            for key in ("open_raw", "high_raw", "low_raw", "price_raw")
        ]
        if min(prices) <= 0:
            continue
        symbol = f"{row['code']}.{'SH' if row['market'] == 1 else 'SZ'}"
        last_close = row.get("last_close_raw")
        pre_close = round(last_close * coefficient, 4) if last_close else None
        out[symbol] = {
            "symbol": symbol,
            "trade_date": trade_date,
            "open": prices[0],
            "high": prices[1],
            "low": prices[2],
            "close": prices[3],
            "pre_close": pre_close if pre_close and pre_close > 0 else None,
            "volume": int(row["vol"]) * 100,
            "amount": float(row["amount"]),
        }
    return out


def quote_bars(
    symbols: list[str], trade_date: date, *, config=None, session=None
) -> dict[str, dict]:
    """The *trade_date* bars TDX quotes give for *symbols*; raises ``FetchError`` on a failed packet."""
    return bar_rows(tdx_quotes.ask(pairs_for(symbols), config=config, session=session), trade_date)
