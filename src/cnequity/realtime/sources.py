"""The realtime sources of this market, built on one fetcher and closed together."""

from __future__ import annotations

import httpx

from cnequity.domain.source_defaults import DEFAULT_SOURCE_CONCURRENCY
from cnequity.realtime.sina import HEADERS as SINA_HEADERS
from cnequity.realtime.sina import SinaQuoteSource
from cnequity.realtime.sina_stream import SinaStream
from cnequity.realtime.tdx import TdxQuoteSource
from cnequity.realtime.tencent import TencentQuoteSource
from cnequity.sources import sina, tdx, tencent
from equitylake_core.realtime import QuoteSource
from equitylake_core.realtime_stream import QuoteHub
from equitylake_core.source import Fetcher, Policy

#: Every source, in the order a client prefers them. Tencent first: of the
#: three it alone fills every column (names, limits, turnover, market caps), is
#: dated, covers Beijing and turns over exact amounts. Sina next: exact volume,
#: dated, Beijing. TDX last: no names, no time, lots and float32 amounts.
ORDER = (tencent.SOURCE, sina.SOURCE, tdx.SOURCE)


def in_flight(config, source: str) -> int:
    """How many requests to *source* may overlap: the lake's cap, or the default with no lake."""
    default = DEFAULT_SOURCE_CONCURRENCY[source]
    return default if config is None else config.source_concurrency_for(source, default)


class QuoteSources:
    """The sources and the fetcher they share; holds one TDX session and two HTTP clients.

    Use as a context manager, or call :meth:`close`: the TDX connection and
    the HTTP connections stay open between calls, which is what makes a
    watch loop cheap.
    """

    def __init__(self, config, *, names: tuple[str, ...] = ORDER):
        unknown = sorted(set(names) - set(ORDER))
        if unknown:
            raise ValueError(f"unknown realtime sources {unknown}; known: {list(ORDER)}")
        self._tdx = tdx.Session(config)
        self._sina_http = httpx.Client(timeout=10.0, headers=SINA_HEADERS)
        self._tencent_http = httpx.Client(timeout=tencent.TIMEOUT_SECONDS, headers=tencent.HEADERS)
        #: TDX's policy, also what the live session's minute bars are asked under.
        self.tdx_policy = self._tdx.policy(concurrency=in_flight(config, tdx.SOURCE))
        #: Sina's policy, also what futures quotes are sent under (one pacing lane).
        self.sina_policy = sina.policy(
            config,
            self._sina_http,
            headers=SINA_HEADERS,
            concurrency=in_flight(config, sina.SOURCE),
        )
        #: Tencent's policy, also what the sector ranking is asked under.
        self.tencent_policy = tencent.policy(
            config, self._tencent_http, concurrency=in_flight(config, tencent.SOURCE)
        )
        built: dict[str, tuple[QuoteSource, Policy]] = {
            tdx.SOURCE: (TdxQuoteSource(), self.tdx_policy),
            sina.SOURCE: (SinaQuoteSource(), self.sina_policy),
            tencent.SOURCE: (TencentQuoteSource(), self.tencent_policy),
        }
        self.sources: list[QuoteSource] = [built[name][0] for name in names]
        self.fetcher = Fetcher({name: built[name][1] for name in names})

        #: Pushed quotes; no connection is opened until someone watches by push.
        self.stream = QuoteHub(SinaStream.stocks(config))
        self.futures_stream = QuoteHub(SinaStream.futures(config))

    def close(self) -> None:
        self.stream.close()
        self.futures_stream.close()
        self._tdx.close()
        self._sina_http.close()
        self._tencent_http.close()

    def __enter__(self) -> QuoteSources:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()
