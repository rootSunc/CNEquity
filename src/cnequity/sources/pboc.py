"""中国人民银行 调查统计司 statistical tables on the core protocol.

The PBOC publishes each statistic as an Excel attachment under a per-year
section. Numeric section ids change every year, so every hop keys on a stable
Chinese label instead:

1. the statistics index lists ``<YYYY>年统计数据`` → that year's section
2. the year section links a topic (``社会融资规模``)
3. the topic page links the workbook next to its table title

A year is one logical request walking those three pages (:func:`following`);
the index is asked once before them. The pages change slowly and the site sits
behind a WAF, so requests say how long an archived answer may stand in for a
new one (``reuse_within``): the index an hour, a year's pages a day for the two
newest years (they may be revised) and thirty days before that. Measured
2026-11-25, that keeps a run to a handful of requests instead of about fifty.

Requests go through curl_cffi impersonating Chrome (a plain handshake is
dropped on the attachment paths), under the shared ``pboc`` pacing lease, and
every answer is recorded in the source health ledger.
"""

from __future__ import annotations

import calendar
import hashlib
import io
import math
import re
from collections.abc import Mapping
from dataclasses import replace
from datetime import date

from cnequity.sources.network import resending
from equitylake_core.source import FetchError, Policy, Request, Response

#: The core policy name and pacing lane of PBOC requests.
SOURCE = "pboc"
BASE = "https://www.pbc.gov.cn"
STATS_INDEX = f"{BASE}/diaochatongjisi/116219/116319/index.html"
TIMEOUT_SECONDS = 60.0
INDEX_REUSE_SECONDS = 3600.0
RECENT_YEAR_REUSE_SECONDS = 86400.0
OLD_YEAR_REUSE_SECONDS = 30 * 86400.0

# The site mixes single- and double-quoted attributes within one page, so every
# href pattern here accepts either.
_YEAR_SECTION_RE = re.compile(r"""href=["']([^"']+)["'][^>]*>\s*(\d{4})年统计数据\s*</a>""")
_WORKBOOK_RE = re.compile(r"""href=["']([^"']+\.xlsx?)["']""")
# The workbook link sits within the same layout block as its table title; bound
# the search so a later table's attachment cannot be picked up by mistake.
_LABEL_WINDOW = 1200
# Month cells arrive as "2026.01" (str) in the legacy .xls and as the float
# 2026.01 in .xlsx — where October becomes 2026.1, which formats back to
# "2026.10" only at two decimals. Anything else is a note or a blank row.
_MONTH_RE = re.compile(r"^(\d{4})\.(\d{1,2})$")


def absolute(href: str) -> str:
    return href if href.startswith("http") else f"{BASE}{href}"


def _text(body: bytes) -> str:
    return body.decode("utf-8", "replace")


def _url_tag(url: str) -> str:
    """A short digest of *url* in each key: a page whose address changed is a
    different request, and its old answer must not stand in for it."""
    return hashlib.sha256(url.encode()).hexdigest()[:10]


def index_request() -> Request:
    return Request(
        SOURCE,
        f"pboc:index:{_url_tag(STATS_INDEX)}",
        STATS_INDEX,
        reuse_within=INDEX_REUSE_SECONDS,
    )


def year_sections(body: bytes) -> dict[int, str]:
    """Year → that year's statistics section URL, from the index page."""
    return {int(year): absolute(href) for href, year in _YEAR_SECTION_RE.findall(_text(body))}


def table_request(series: str, year: int, section_url: str, *, today: date) -> Request:
    """Page 1 of *year*'s walk to the workbook of *series*: the year section."""
    reuse = RECENT_YEAR_REUSE_SECONDS if year >= today.year - 1 else OLD_YEAR_REUSE_SECONDS
    return Request(
        SOURCE,
        f"pboc:{series}:{year}:p1:{_url_tag(section_url)}",
        section_url,
        reuse_within=reuse,
    )


def page_of(request: Request) -> int:
    return int(request.key.split(":")[3][1:])


def year_of(request: Request) -> int:
    return int(request.key.split(":")[2])


def following(request: Request, body: bytes, *, topic: str, table_label: str) -> Request | None:
    """Year section → topic page → workbook; ``None`` after the workbook."""
    page = page_of(request)
    if page >= 3:
        return None
    html = _text(body)
    if page == 1:
        pattern = re.compile(
            r"""href=["']([^"']+)["'][^>]*>\s*""" + re.escape(topic) + r"""\s*</a>"""
        )
        match = pattern.search(html)
        if not match:
            raise FetchError(request, f"no {table_label} workbook link found")
        url = absolute(match.group(1))
    else:
        label_at = html.find(table_label)
        link = (
            _WORKBOOK_RE.search(html[label_at : label_at + _LABEL_WINDOW])
            if label_at >= 0
            else None
        )
        if not link:
            raise FetchError(request, f"no {table_label} workbook link found")
        url = absolute(link.group(1))
    parts = request.key.split(":")
    key = ":".join([*parts[:3], f"p{page + 1}", _url_tag(url)])
    return replace(request, key=key, url=url)


def month_end(value: object) -> date | None:
    if value is None:
        return None
    if isinstance(value, float):
        # 2026.1 is October, not January — two decimals disambiguate.
        text = f"{value:.2f}"
    else:
        text = str(value).strip()
    match = _MONTH_RE.match(text)
    if not match:
        return None
    year, month = int(match.group(1)), int(match.group(2))
    if not 1 <= month <= 12:
        return None
    return date(year, month, calendar.monthrange(year, month)[1])


def parse_month_column(content: bytes, value_column: int, *, unit: str = "亿元") -> list[dict]:
    """Rows from a workbook as ``[{"obs_date", "value"}, ...]``.

    Column 0 is the month; ``value_column`` selects the series. Header, note and
    not-yet-published rows fail the month parse and drop out.

    Some sheets stack more than one table — the 2019 社融 workbook carries
    ``表1 …增量数据`` in 亿元 followed by ``表2 …增量占比数据`` in %, and both have
    a month column, so reading every month-shaped row pulled a column of literal
    ``100``s into the series. Each table declares its own ``单位`` line, so
    collection follows that declaration and stops as soon as the unit changes.
    """
    import pandas as pd

    pdf = pd.read_excel(io.BytesIO(content), header=None)
    rows: list[dict] = []
    in_wanted_table = False
    for record in pdf.itertuples(index=False):
        if len(record) <= value_column:
            continue
        header = "" if record[0] is None or pd.isna(record[0]) else str(record[0])
        if "单位" in header:
            in_wanted_table = unit in header
            continue
        if not in_wanted_table:
            continue
        obs = month_end(record[0])
        if obs is None:
            continue
        raw = record[value_column]
        if raw is None or pd.isna(raw):
            # A month the PBOC has not published yet — the row exists, blank.
            continue
        try:
            value = float(raw)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(value):
            continue
        rows.append({"obs_date": obs, "value": value})
    return rows


def parse_item_row(content: bytes, item_label: str, *, unit: str = "亿元") -> list[dict]:
    """One item of a transposed workbook as ``[{"obs_date", "value"}, ...]``.

    The 信贷收支表 sheets put items down column 0 and months across a header
    row (``2026.01`` … or the float ``2026.1`` for October). The item is the
    first row whose label, spaces removed, contains *item_label*; the sheet
    must declare *unit*, so a table in another unit is refused rather than
    read. A blank month cell is a month not yet published.
    """
    import pandas as pd

    pdf = pd.read_excel(io.BytesIO(content), header=None)
    cells = pdf.astype(object).where(pdf.notna(), None).values.tolist()
    if not any(unit in str(cell) for row in cells[:10] for cell in row if "单位" in str(cell)):
        return []
    months: dict[int, date] = {}
    for row in cells:
        found = {i: month_end(cell) for i, cell in enumerate(row) if i > 0}
        found = {i: obs for i, obs in found.items() if obs is not None}
        if found:
            months = found
            break
    if not months:
        return []
    for row in cells:
        label = re.sub(r"\s+", "", str(row[0] or ""))
        if item_label not in label:
            continue
        rows: list[dict] = []
        for i, obs in months.items():
            raw = row[i] if i < len(row) else None
            try:
                value = float(raw)  # type: ignore[arg-type]
            except (TypeError, ValueError):
                continue
            if math.isfinite(value):
                rows.append({"obs_date": obs, "value": value})
        return rows
    return []


def policy(config) -> Policy:
    """PBOC requests: one attempt each, as before; a failed year is asked on the next run."""
    from curl_cffi import requests as cr

    from equitylake_core.http_policy import record_http_response
    from equitylake_core.rate_limit import source_request

    def transport(url: str, headers: Mapping[str, str], timeout: float) -> Response:
        try:
            with source_request(config, SOURCE):
                reply = cr.get(url, impersonate="chrome", timeout=TIMEOUT_SECONDS)
                record_http_response(config, SOURCE, reply)
        except Exception as exc:  # curl_cffi's errors are not OSErrors
            raise OSError(f"{type(exc).__name__}: {exc}") from exc
        return Response(reply.status_code, bytes(reply.content))

    return Policy(SOURCE, attempts=1, transport=resending(transport))
