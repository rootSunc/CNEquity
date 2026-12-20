"""Name and pinyin lookup on Tencent's search box (``smartbox.gtimg.cn``).

The lake's ``instruments`` names are the vendors' eight-byte short names
(``XD贵州茅``), and Beijing names are often missing, so "茅台" finds nothing
in them. The search box answers with full names, pinyin initials and a type:

    v_hint="sh~600519~\\u8d35\\u5dde\\u8305\\u53f0~gzmt~GP-A^sz~..."

``GP-A`` is an A share, ``ZS`` an index, ``ETF`` / ``LOF`` / ``FJ`` funds;
Hong Kong and US entries come back too and are dropped. No match is
``v_hint="N"``. It does not know Beijing names (checked 2026-12-18), so
those resolve from the lake or by code.
"""

from __future__ import annotations

import json
import re
import urllib.parse
from dataclasses import dataclass

from cnequity.sources import tencent
from equitylake_core.source import Fetcher, FetchError, Request

SEARCH_URL = "https://smartbox.gtimg.cn/s3/"
_HINT = re.compile(r'v_hint="(?P<body>[^"]*)"')
_MARKETS = {"sh": "SH", "sz": "SZ", "bj": "BJ"}
_FUND_TYPES = ("ETF", "LOF", "FJ")


@dataclass(frozen=True)
class Hit:
    symbol: str
    name: str
    pinyin: str
    #: ``stock``, ``index`` or ``fund``.
    kind: str


def request(query: str) -> Request:
    params = (("v", "2"), ("q", query), ("t", "all"))
    return Request(
        tencent.SOURCE,
        f"search:{query}",
        SEARCH_URL + "?" + urllib.parse.urlencode(params),
        archive=False,
    )


def parse(req: Request, body: bytes) -> list[Hit]:
    """The A-share hits in an answer, in the vendor's order."""
    text = body.decode("utf-8", errors="replace")
    match = _HINT.search(text)
    if match is None:
        raise FetchError(req, f"not a search answer: {text[:80]!r}")
    raw = match.group("body")
    if raw in ("", "N"):
        return []
    try:
        raw = json.loads(f'"{raw}"')
    except ValueError:
        raise FetchError(req, "the search answer does not decode") from None
    hits = []
    for entry in raw.split("^"):
        fields = entry.split("~")
        if len(fields) < 5 or fields[0] not in _MARKETS:
            continue
        market, code, name, pinyin, kind = fields[:5]
        if kind.startswith("GP-A"):
            what = "stock"
        elif kind == "ZS":
            what = "index"
        elif kind in _FUND_TYPES:
            what = "fund"
        else:
            continue
        hits.append(Hit(f"{code}.{_MARKETS[market]}", name, pinyin.lower(), what))
    return hits


class Search:
    """Asks the search box under the ``tencent`` lane; answers are kept for the process."""

    def __init__(self, fetcher: Fetcher):
        self.fetcher = fetcher
        self._kept: dict[str, list[Hit]] = {}

    def __call__(self, query: str) -> list[Hit]:
        if query not in self._kept:
            req = request(query)
            self._kept[query] = parse(req, self.fetcher.fetch(req))
        return self._kept[query]
