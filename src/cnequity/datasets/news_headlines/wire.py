"""Fast-news (7×24) lists from Sina and 同花顺, walked newest-first since a moment.

EastMoney's list refused this market's requests from 2026-11 (its rows, up to
2026-11-04, keep bare ids); Sina's 7×24 feed is the daily source now and 同花顺's is the backfill
one (it pages back about 25 days, Sina about six). Both are shaped into
``news_headlines`` rows: ``news_id`` carries the source as a prefix
(``sina:5268610``) so ids from different feeds never collide, and
``channel`` stays ``fast_news``.

A walk stops at the first page older than *since* (``reached``), or when the
feed stops paging: Sina repeats its last page past its window, 同花顺 answers
an empty list. ``reached=False`` tells the caller items older than what was
served are missing.
"""

from __future__ import annotations

import base64
import json
import logging
import re
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from urllib.parse import urlencode

import polars as pl

from cnequity.domain.market_time import SHANGHAI_TZ as CST
from cnequity.domain.symbols import format_symbol, infer_exchange_from_code, is_all_a_symbol
from equitylake_core.source import Fetcher, Request

logger = logging.getLogger(__name__)

NEWS_COLUMNS = {
    "news_id": pl.Utf8,
    "publish_date": pl.Date,
    "publish_time": pl.Utf8,
    "title": pl.Utf8,
    "summary": pl.Utf8,
    "related_symbols": pl.Utf8,
    "channel": pl.Utf8,
}

SINA_URL = "https://zhibo.sina.com.cn/api/zhibo/feed"
THS_URL = "https://news.10jqka.com.cn/tapp/news/push/stock/"
PAGE_SIZE = 100
#: Sina pages back about six days (~20 pages a day); 同花顺 about 25 (~5 a day).
MAX_PAGES = {"sina": 150, "ths": 150}
_HEADLINE = re.compile(r"^\s*【([^】]{1,120})】\s*(.*)$", re.S)
_TAGS = re.compile(r"<[^>]+>")


def _a_share(codes: Iterable[str]) -> str | None:
    out = set()
    for raw in codes:
        code = str(raw).strip().lower()
        if code[:2] in {"sh", "sz", "bj"}:
            code = code[2:]
        if len(code) != 6 or not code.isdigit():
            continue
        exchange = infer_exchange_from_code(code)
        if is_all_a_symbol(code, exchange):
            out.add(format_symbol(code, exchange))
    return ",".join(sorted(out)) if out else None


def _text(value: object) -> str:
    return _TAGS.sub("", str(value or "")).replace("　", " ").strip()


def sina_row(item: dict) -> tuple[dict | None, datetime | None]:
    try:
        published = datetime.strptime(str(item.get("create_time")), "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None, None
    published = published.replace(tzinfo=CST)
    text = _text(item.get("rich_text"))
    news_id = str(item.get("id") or "").strip()
    if not text or not news_id:
        return None, published
    headline = _HEADLINE.match(text)
    title, summary = (
        (headline.group(1).strip(), headline.group(2).strip() or None) if headline else (text, None)
    )
    try:
        stocks = json.loads(item.get("ext") or "{}").get("stocks") or []
    except (TypeError, ValueError):
        stocks = []
    symbols = _a_share(s.get("symbol", "") for s in stocks if s.get("market") == "cn")
    return _row(f"sina:{news_id}", published, title, summary, symbols), published


def ths_row(item: dict) -> tuple[dict | None, datetime | None]:
    try:
        published = datetime.fromtimestamp(int(item.get("ctime")), CST)
    except (TypeError, ValueError):
        return None, None
    title = _text(item.get("title"))
    news_id = str(item.get("id") or "").strip()
    if not title or not news_id:
        return None, published
    summary = _text(item.get("digest")) or None
    symbols = _a_share(s.get("stockCode", "") for s in item.get("stock") or [])
    return _row(f"ths:{news_id}", published, title, summary, symbols), published


def _row(news_id, published, title, summary, symbols) -> dict:
    return {
        "news_id": news_id,
        "publish_date": published.date(),
        "publish_time": published.strftime("%H:%M:%S"),
        "title": title,
        "summary": summary,
        "related_symbols": symbols,
        "channel": "fast_news",
    }


def _sina_items(payload: dict) -> list[dict]:
    feed = (((payload.get("result") or {}).get("data") or {}).get("feed")) or {}
    items = feed.get("list")
    if not isinstance(items, list):
        raise RuntimeError("Sina 7x24 response result.data.feed.list is not a list")
    return items


def _ths_items(payload: dict) -> list[dict]:
    if str(payload.get("code")) != "200":
        raise RuntimeError(f"THS 7x24 answered code {payload.get('code')!r}: {payload.get('msg')}")
    items = (payload.get("data") or {}).get("list")
    if not isinstance(items, list):
        raise RuntimeError("THS 7x24 response data.list is not a list")
    return items


def _source(name: str, config) -> tuple[Fetcher, str, Callable, Callable, Callable[[int], dict]]:
    if name == "sina":
        from cnequity.sources import sina

        return (
            Fetcher({sina.SOURCE: sina.policy(config)}),
            sina.SOURCE,
            _sina_items,
            sina_row,
            lambda page: {
                "zhibo_id": 152,
                "page": page,
                "page_size": PAGE_SIZE,
                "tag_id": 0,
                "dire": "f",
                "dpc": 1,
            },
        )
    if name == "ths":
        from cnequity.sources import ths

        return (
            Fetcher({ths.SOURCE: ths.policy(config, ths.SOURCE)}),
            ths.SOURCE,
            _ths_items,
            ths_row,
            lambda page: {"page": page, "tag": "", "track": "website", "pagesize": PAGE_SIZE},
        )
    raise ValueError(f"unknown fast-news source {name!r}")


def fetch_news_since(
    source: str,
    since: datetime,
    *,
    until: datetime | None = None,
    config=None,
    recorder: list[dict] | None = None,
    max_pages: int | None = None,
) -> tuple[pl.DataFrame, bool]:
    """*source*'s items published in [*since*, *until*); and whether the walk reached *since*."""
    fetcher, lane, items_of, row_of, params_of = _source(source, config)
    base = SINA_URL if source == "sina" else THS_URL
    rows: list[dict] = []
    reached = False
    first_ids: set[str] = set()
    for page in range(1, (max_pages or MAX_PAGES[source]) + 1):
        params = params_of(page)
        url = f"{base}?{urlencode(params)}"
        body = fetcher.fetch(Request(lane, f"fast_news:{source}:p{page}", url))
        try:
            payload = json.loads(body)
        except ValueError as exc:
            raise RuntimeError(f"{source} 7x24 page {page} is not JSON") from exc
        items = items_of(payload)
        if recorder is not None:
            recorder.append(
                {
                    "page": page,
                    "url": url,
                    "params": params,
                    "status": 200,
                    "content_type": "application/json",
                    "content_b64": base64.b64encode(body).decode("ascii"),
                    "captured_at": datetime.now(timezone.utc).isoformat(),
                    "sort_end": str(page + 1),
                }
            )
        if not items:
            break
        first = str(items[0].get("id"))
        if first in first_ids:
            break  # Sina repeats its last page past the window it serves
        first_ids.add(first)
        oldest: datetime | None = None
        for item in items:
            row, published = row_of(item)
            if published is None:
                continue
            oldest = published if oldest is None else min(oldest, published)
            if row is not None and published >= since and (until is None or published < until):
                rows.append(row)
        if oldest is not None and oldest < since:
            reached = True
            break
    if not rows:
        return pl.DataFrame(schema=NEWS_COLUMNS), reached
    frame = pl.DataFrame(rows, schema=NEWS_COLUMNS).unique(
        subset=["news_id"], keep="first", maintain_order=True
    )
    return frame, reached
