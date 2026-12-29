"""Dated Guosheng Futures notices. The last column is the exchange settlement margin."""

from __future__ import annotations

import re
from collections.abc import Iterator
from datetime import date
from decimal import Decimal
from io import BytesIO

from cnequity.domain.derivatives import parse_future_code
from cnequity.domain.futures_products import PRODUCTS
from cnequity.sources.futures_exchange import (
    FuturesDayUnavailable,
    FuturesPayloadError,
    fetch_bytes,
)

SOURCE = "guosheng_futures"
HOME = "https://www.guoshengqh.com"
INDEX = HOME + "/jiaoyitishi.html"
EXCHANGES = {"大商所": "DCE", "广期所": "GFE"}
_FUTURES = {(p.exchange, p.product) for p in PRODUCTS if p.kind == "future"}
_KNOWN_PRODUCTS = {product for _, product in _FUTURES}
_NOTICE = re.compile(
    r'<a href="(/(?:jiaoyitishi|jiaoyisuotongzhi)/\d+\.html)" class="notice-item-link">'
    r'.*?class="notice-item-title[^"]*">([^<]+)</div>\s*'
    r'<div class="notice-item-date">\s*(\d{4}-\d\d-\d\d)\s*</div>',
    re.S,
)
_ATTACHMENT = re.compile(
    r'href="(?:https?://www\.guoshengqh\.com)?'
    r'(/(?:storage/file/\d{8}|u/cms/gsqh/(?:\d{6}|attached/file/\d{8}))/[a-zA-Z0-9_-]+\.pdf)"[^>]*>([^<]*)</a>'
)
_COLUMNS = "交易所 品种名称 合约代码 公司保证金率 交易所保证金率"
_LINE = re.compile(r"(大商所|广期所) .+? ([a-zA-Z]+\d{4}[fF]?) \d+(?:\.\d+)?% (\d+(?:\.\d+)?)%")


def _report_link(day: date, config) -> str:
    """Search the dated index, including older entries under the former category."""
    low = page = 1
    high = None
    while high is None or low <= high:
        url = INDEX if page == 1 else f"{INDEX}?page={page}"
        html = fetch_bytes(
            url, source=SOURCE, config=config, page_marker=b"notice-item-link"
        ).decode()
        if high is None:
            high = max(
                (int(n) for n in re.findall(r"jiaoyitishi\.html\?page=(\d+)", html)), default=1
            )
        entries = [(date.fromisoformat(d), title, path) for path, title, d in _NOTICE.findall(html)]
        if not entries:
            raise FuturesPayloadError("Guosheng: missing dated notice list")
        matches = [path for d, title, path in entries if d == day and _is_report(title, day)]
        if len(matches) == 1:
            return HOME + matches[0]
        if len(matches) > 1:
            raise FuturesPayloadError(f"Guosheng: ambiguous settlement report for {day}")
        # A day with several notices can straddle two index pages.
        newest, oldest = max(t[0] for t in entries), min(t[0] for t in entries)
        if day <= oldest:
            low = page + 1
        elif day >= newest:
            high = page - 1
        else:
            break
        page = (low + high) // 2
    raise FuturesDayUnavailable(f"Guosheng: no dated settlement report for {day}")


def _is_report(title: str, day: date) -> bool:
    return title.strip().startswith(day.isoformat()) and "结算保证金参数表" in title


def _attachment(html: str, day: date) -> str:
    titles = re.findall(r'<h2 class="detail-tit">([^<]+)</h2>', html)
    links = [path for path, label in _ATTACHMENT.findall(html) if _is_report(label, day)]
    if len(titles) != 1 or not _is_report(titles[0], day) or len(links) != 1:
        raise FuturesPayloadError(f"Guosheng: missing or mismatched attachment for {day}")
    return HOME + links[0]


def _pages(body: bytes) -> tuple[date | None, list[str]]:
    from pypdf import PdfReader

    if not body.startswith(b"%PDF-") or len(body) > 8 * 1024 * 1024:
        raise FuturesPayloadError("Guosheng: invalid settlement PDF")
    try:
        reader = PdfReader(BytesIO(body))
        if not 1 <= len(reader.pages) <= 100:
            raise ValueError("unexpected page count")
        created = reader.metadata.creation_date if reader.metadata else None
        pages = [page.extract_text() for page in reader.pages]
        if len(pages) == 1 and _GRID.search(pages[0]):
            pages = [reader.pages[0].extract_text(extraction_mode="layout")]
        return created.date() if created else None, pages
    except Exception as exc:
        raise FuturesPayloadError("Guosheng: unreadable settlement PDF") from exc


_GRID = re.compile(r"大连(?:商品|期货)交易所各品种|广州期货交易所")
_PRODUCTS = {(p.exchange, p.name): p.product.lower() for p in PRODUCTS if p.kind == "future"}
_PRODUCTS.update({("DCE", "黄大豆"): "a", ("DCE", "豆二"): "b"})


def _grid_rows(page: str) -> Iterator[tuple[str, str, str]]:
    """One-page reports have paired columns per product and blank delivery months."""
    lines = [line for line in page.splitlines() if line.strip()]
    for i, line in enumerate(lines):
        section = _GRID.match(line.lstrip())
        if not section:
            continue
        name = "大商所" if section[0].startswith("大连") else "广期所"
        labels, header = lines[i + 1 : i + 3]
        # Each pair must have a product above it. The right of the GFEX
        # table also contains unrelated trading reminders.
        columns = list(re.finditer("公司保证金|交易所保证金", header))
        if not columns or [c[0] for c in columns] != ["公司保证金", "交易所保证金"] * (
            len(columns) // 2
        ):
            raise FuturesPayloadError("Guosheng: unexpected margin grid")
        products = []
        for left, right in zip(columns[::2], columns[1::2], strict=True):
            label = labels[left.start() : right.end()].strip()
            product = _PRODUCTS.get((EXCHANGES[name], label))
            if not product:
                raise FuturesPayloadError(f"Guosheng: unknown margin column {label}")
            products.append(product)
        # Match both percentages by horizontal position. Removing blanks
        # would shift every remaining rate into a different product.
        for row in lines[i + 3 :]:
            month = re.match(r"\s*(\d{4})\s", row)
            if not month:
                break
            cells: dict[int, str] = {}
            # A centered percentage starts up to four text positions after
            # its heading. Reject values that could belong to two headings.
            for value in re.finditer(r"(\d+(?:\.\d+)?)%", row):
                matches = [j for j, c in enumerate(columns) if abs(value.start() - c.start()) <= 4]
                if len(matches) != 1 or matches[0] in cells:
                    raise FuturesPayloadError("Guosheng: ambiguous grid position")
                cells[matches[0]] = value[1]
            if not cells or any(
                (j in cells) != (j + 1 in cells) for j in range(0, len(columns), 2)
            ):
                raise FuturesPayloadError("Guosheng: unpaired grid margin")
            for j, product in enumerate(products):
                if (rate := cells.get(2 * j + 1)) is not None:
                    yield name, product + month[1], rate


def _rows(pages: list[str]) -> Iterator[tuple[str, str, str]]:
    if len(pages) == 1 and _GRID.search(pages[0]):
        yield from _grid_rows(pages[0])
        return
    for page in pages:
        if "保证金参数表" not in page:
            continue
        lines = [" ".join(s.split()) for s in page.split("保证金参数表", 1)[1].splitlines()]
        if _COLUMNS not in lines:
            raise FuturesPayloadError("Guosheng: unexpected margin columns")
        for line in lines[lines.index(_COLUMNS) + 1 :]:
            if not line.startswith(("大商所 ", "广期所 ")):
                continue
            match = _LINE.fullmatch(line)
            if not match:
                raise FuturesPayloadError("Guosheng: unrecognized margin row")
            yield match[1], match[2], match[3]


def parse_report(body: bytes, day: date) -> list[tuple[str, str, float]]:
    created, pages = _pages(body)
    # Older reports have no printed date. Never assume a link points to the
    # right file: an archived notice can link to a different day's attachment.
    printed = re.findall(r"报告日期[：:]\s*(\d{4}-\d\d-\d\d)", pages[0])
    dates = {date.fromisoformat(d) for d in printed}
    if created:
        dates.add(created)
    if dates != {day}:
        raise FuturesPayloadError(f"Guosheng: settlement file does not match {day}")
    result = []
    for name, code, percent in _rows(pages):
        if code.endswith(("F", "f")):
            continue  # DCE monthly averages have a separate contract identity.
        exchange = EXCHANGES[name]
        contract = parse_future_code(code, exchange, day)
        if contract.product in _KNOWN_PRODUCTS and (exchange, contract.product) not in _FUTURES:
            raise FuturesPayloadError(f"Guosheng: unexpected {exchange} contract {code}")
        if (contract.year, contract.month) < (day.year, day.month):
            raise FuturesPayloadError(f"Guosheng: expired contract {code}")
        rate = float(Decimal(percent) / 100)
        if not 0 < rate <= 1:
            raise FuturesPayloadError(f"Guosheng: invalid exchange margin for {code}")
        result.append((exchange, code, rate))
    # A page break can repeat an identical contract. Conflicts invalidate the file.
    result = list(dict.fromkeys(result))
    if not result or len({(e, c.upper()) for e, c, _ in result}) != len(result):
        raise FuturesPayloadError("Guosheng: empty or duplicate margin rows")
    return result


def margins(day: date, config) -> list[tuple[str, str, float]]:
    html = fetch_bytes(
        _report_link(day, config),
        source=SOURCE,
        config=config,
        as_of=day,
        page_marker=b"detail-tit",
    )
    url = _attachment(html.decode(), day)
    return parse_report(fetch_bytes(url, source=SOURCE, config=config, as_of=day), day)
