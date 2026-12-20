"""The realtime sources of this market, built on one fetcher and closed together."""

from __future__ import annotations

import httpx

from cnequity.realtime.sina import HEADERS as SINA_HEADERS
from cnequity.realtime.sina import SinaQuoteSource
from cnequity.realtime.tdx import TdxQuoteSource
from cnequity.realtime.tencent import TencentQuoteSource
from cnequity.sources import sina, tdx, tencent
from equitylake_core.realtime import QuoteSource
from equitylake_core.source import Fetcher, Policy

#: Every source, in the order a client prefers them.
ORDER = (tdx.SOURCE, sina.SOURCE, tencent.SOURCE)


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
        built: dict[str, tuple[QuoteSource, Policy]] = {
            tdx.SOURCE: (TdxQuoteSource(), self._tdx.policy()),
            sina.SOURCE: (
                SinaQuoteSource(),
                sina.policy(config, self._sina_http, headers=SINA_HEADERS),
            ),
            tencent.SOURCE: (TencentQuoteSource(), tencent.policy(config, self._tencent_http)),
        }
        self.sources: list[QuoteSource] = [built[name][0] for name in names]
        self.fetcher = Fetcher({name: built[name][1] for name in names})

    def close(self) -> None:
        self._tdx.close()
        self._sina_http.close()
        self._tencent_http.close()

    def __enter__(self) -> QuoteSources:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()
