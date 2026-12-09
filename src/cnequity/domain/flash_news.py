"""How ``flash_news_wire`` is read: its own legacy rows plus ``news_headlines``.

Every new flash item (EastMoney's until 2026-11, Sina's or 同花顺's since) is
stored only in ``news_headlines``; existing
flash revisions remain readable. ``FLASH_FROM_NEWS`` is attached to the
dataset in ``domain/datasets``.
"""

from __future__ import annotations

import hashlib
from datetime import date

import polars as pl

from equitylake_core.spec import ReadAlso


def _item_hash(title: str, wire_source: str, published_at: str) -> str:
    raw = f"{wire_source}|{published_at}|{title}".encode()
    return hashlib.sha256(raw).hexdigest()[:16]


def flash_rows_from_news(base: pl.DataFrame, trade_date: date | None = None) -> pl.DataFrame:
    """``flash_news_wire`` rows from ``news_headlines``-shaped rows.

    The shared incremental news feed (``steps/news_feed.py``) builds both
    datasets from one request.
    """
    # domain.schemas reads the registry this module is attached to.
    from cnequity.domain.schemas import frame_from_rows

    if base.is_empty():
        return base

    rows: list[dict] = []
    for row in base.iter_rows(named=True):
        title = str(row.get("title") or "").strip()
        news_id = str(row.get("news_id") or "").strip()
        if not title or not news_id:
            continue
        # Rows before 2026-12 are EastMoney's and carry its bare id; later ones
        # carry their source as the id's prefix (``sina:5268610``).
        wire_source = str(row.get("source") or "eastmoney")
        if news_id.startswith(f"{wire_source}:"):
            news_id = news_id[len(wire_source) + 1 :]
        pub_date = row.get("publish_date") or trade_date
        pub_time = str(row.get("publish_time") or "00:00:00")
        published_at = f"{pub_date}T{pub_time}"
        item = {
            "wire_id": f"{wire_source}:{news_id}",
            "wire_source": wire_source,
            "item_hash": _item_hash(title, wire_source, published_at),
            "publish_date": pub_date,
            "publish_time": pub_time,
            "title": title,
            "summary": row.get("summary"),
            "related_symbols": row.get("related_symbols"),
            "importance": None,
            "channel": row.get("channel") or "fast_news",
        }
        for column in ("source", "data_version", "fetched_at"):
            if column in row:
                item[column] = row[column]
        rows.append(item)
    if not rows:
        return pl.DataFrame()
    return frame_from_rows(rows, "flash_news_wire").unique(
        subset=["wire_id", "wire_source"], keep="last"
    )


# The wire's public columns and hash contract in SQL, including the
# compatibility key's de-duplication.
_FLASH_VIEW_SQL = """
SELECT * FROM (
    SELECT wire_id, wire_source, item_hash, publish_date, publish_time,
           title, summary, related_symbols, importance, channel,
           source, data_version, fetched_at
    FROM flash_news_wire_legacy
    UNION ALL
    SELECT coalesce(source, 'eastmoney') || ':'
               || CASE WHEN starts_with(news_id, coalesce(source, 'eastmoney') || ':')
                       THEN substr(news_id, length(coalesce(source, 'eastmoney')) + 2)
                       ELSE news_id END AS wire_id,
           coalesce(source, 'eastmoney') AS wire_source,
           substr(sha256(coalesce(source, 'eastmoney') || '|' || CAST(publish_date AS VARCHAR)
               || 'T' || coalesce(publish_time, '00:00:00') || '|'
               || trim(title)), 1, 16) AS item_hash,
           publish_date, publish_time, trim(title) AS title, summary,
           related_symbols, CAST(NULL AS TINYINT) AS importance,
           coalesce(channel, 'fast_news') AS channel,
           source, data_version, fetched_at
    FROM news_headlines
    WHERE news_id IS NOT NULL AND trim(title) <> ''
)
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY wire_id, wire_source
    ORDER BY fetched_at DESC NULLS LAST
) = 1
"""

FLASH_FROM_NEWS = ReadAlso("news_headlines", flash_rows_from_news, _FLASH_VIEW_SQL)
