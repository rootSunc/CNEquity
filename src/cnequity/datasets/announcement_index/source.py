"""``announcement_index`` from CNINFO's ``hisAnnouncement/query``, one day per request.

A day is one query (``seDate`` = that day), 30 rows a page. CNINFO answers at
most 100 pages of any query (page 101 silently replays page 1), so a day
reporting more than 3,000 rows cannot be paged through: it is split by a
filter that partitions it, and a split counts only when the distinct ids of
its buckets add up to the total the unfiltered query reported and still hold
every id that query returned. The axes are tried in turn (market, then board,
then CSRC industry, then disclosure category); a cell no filter narrows is
completed by walks of the same query in other orders, and last by groups of
stocks. Which of these a day needs is only known from its answers, so the
source drives the requests itself (``answer``); every one still goes through
the core fetcher, which paces, retries, counts and archives it.

CNINFO also answers the same query from servers whose views differ by a few
rows. Every page of a walk is asked until it reports the walk's own total, and
when a wider view was seen the day is read again pinned to it.

A day either reads completely or fails: a split that cannot be proven, or a
page that never answers, fails the day's request and the day stays a gap for
the next run. The pages are archived as they arrive, so a day is replayed
offline (:func:`replay`) by running the same walk over its saved answers.
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlencode

import httpx
import polars as pl

from cnequity.datasets.announcement_index.cninfo_query import (
    _CNINFO_URL,
    _PAGE_SIZE,
    _announcement_batch,
    _announcement_id,
    _pagination_has_more,
    _pagination_page_signature,
    _pagination_total_pages,
    _pagination_total_record_num,
    _pagination_total_records,
    _source_date,
    _source_timestamp,
    _symbol_from_cninfo,
    _validate_source_date,
)
from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.sources import cninfo
from equitylake_core.source import (
    Fetcher,
    FetchError,
    ReplayFetcher,
    Request,
    Retry,
    gather,
)

logger = logging.getLogger(__name__)

DATASET = "announcement_index"
#: The site section the endpoint is read through, not a market: ``szse``,
#: ``sse`` and ``bj`` answer the identical all-market rows.
COLUMN = "szse"
#: Pages CNINFO answers for any one query.
MAX_PAGES = 100
_DIRECTORY_URL = "https://www.cninfo.com.cn/new/data/szse_stock.json"
#: The directory of stocks changes slowly; one copy a day serves every cover.
_DIRECTORY_REUSE = 86_400.0

#: Markets. Measured to sum exactly to the unfiltered total on every day
#: probed (2010, 2015, 2018, 2026), so this is the first and cheapest split.
MARKET_PLATES: tuple[str, ...] = ("sz", "sh", "bj")
#: Boards, for a market that is itself too dense. ``szzx`` (中小板) merged
#: into ``szmb`` in 2021 and answers 0 for later days; it stays for history.
PLATE_BOARDS: dict[str, tuple[str, ...]] = {
    "sz": ("szmb", "szzx", "szcy"),
    "sh": ("shmb", "shkcp"),
}
#: CSRC 行业门类 A–S: sums to the parent total and cuts the dominant board
#: differently from the disclosure categories.
TRADES: tuple[str, ...] = (
    "农、林、牧、渔业",
    "采矿业",
    "制造业",
    "电力、热力、燃气及水生产和供应业",
    "建筑业",
    "批发和零售业",
    "交通运输、仓储和邮政业",
    "住宿和餐饮业",
    "信息传输、软件和信息技术服务业",
    "金融业",
    "房地产业",
    "租赁和商务服务业",
    "科学研究和技术服务业",
    "水利、环境和公共设施管理业",
    "居民服务、修理和其他服务业",
    "教育",
    "卫生和社会工作",
    "文化、体育和娱乐业",
    "综合",
)
#: Disclosure categories, the last filter: an announcement can carry more
#: than one and a few carry none, so this cover adds up less often.
CATEGORIES: tuple[str, ...] = (
    "category_ndbg_szsh",
    "category_bndbg_szsh",
    "category_yjdbg_szsh",
    "category_sjdbg_szsh",
    "category_yjygjxz_szsh",
    "category_qyfpxzcs_szsh",
    "category_dshgg_szsh",
    "category_jshgg_szsh",
    "category_gddh_szsh",
    "category_rcjy_szsh",
    "category_gszl_szsh",
    "category_zj_szsh",
    "category_sf_szsh",
    "category_zf_szsh",
    "category_gqjl_szsh",
    "category_pg_szsh",
    "category_jj_szsh",
    "category_gszq_szsh",
    "category_kzzq_szsh",
    "category_qtrz_szsh",
    "category_gqbd_szsh",
    "category_bcgz_szsh",
    "category_cqdq_szsh",
    "category_fxts_szsh",
    "category_tbclts_szsh",
    "category_tszlq_szsh",
)
#: A cover can miss rows that carry none of its values (2020-04-28: sse main
#: board x manufacturing held 4,273 rows, its categories 4,270). Capped walks
#: in these orders reach both ends of the result; no one order is exact,
#: because ties on a busy code reshuffle between pages, but together they
#: complete the cover.
RESIDUAL_ORDERS: tuple[str, ...] = ("code:asc", "code:desc", "time:asc", "time:desc")
#: Past 50 stocks (60 already) CNINFO drops a ``stock`` filter and answers the
#: whole query, so groups stay well under that.
STOCK_GROUP_SIZE = 40
#: Times one page is asked before a walk gives up on reaching its view.
VIEW_RETRIES = 8
#: The unfiltered total can undercount by a row the filtered queries return
#: (szse 2022-08-31: 5,854 unique rows against 5,853, four tries hours apart).
#: A surplus this small that still holds every id of the unfiltered query
#: loses nothing; a shortfall never passes.
_SURPLUS_ROWS = 5

_ROW_SCHEMA = {
    "announcement_id": pl.Utf8,
    "symbol": pl.Utf8,
    "title": pl.Utf8,
    "announce_date": pl.Date,
    "category": pl.Utf8,
    "url": pl.Utf8,
    "source_published_at": pl.Datetime("us", "UTC"),
    "available_at": pl.Datetime("us", "UTC"),
}


class _Uncovered(Exception):
    """A split did not prove it read the query it replaced; another may."""


class ViewUnavailable(FetchError):
    """A walk pinned to one reported total never reached a server with that view."""


@dataclass
class _Read:
    """Pages kept for an answer, and the rows they hold in order."""

    pages: list[tuple[Request, bytes]] = field(default_factory=list)
    items: list[dict] = field(default_factory=list)

    def __iadd__(self, other: _Read) -> _Read:
        self.pages.extend(other.pages)
        self.items.extend(other.items)
        return self


def _ids(items: list[dict]) -> set[str]:
    return {str(identity) for item in items if (identity := _announcement_id(item)) is not None}


def _bucket(filters: dict[str, str], side: dict[str, str]) -> str:
    merged = {**filters, **side}
    return "".join(
        f"|{axis}={merged[axis]}"
        for axis in ("plate", "trade", "category", "order", "view", "stock")
        if merged.get(axis)
    )


def query_request(
    day: date,
    filters: dict[str, str] | None = None,
    page: int = 1,
    *,
    order: str | None = None,
    view: int | None = None,
    stocks: tuple[tuple[str, str], ...] = (),
) -> Request:
    """One page of *day*'s query under *filters*, in *order* or for *stocks*.

    The key names everything the form says (the archive keeps the key, not
    the form), and *view*, so a walk pinned to another server's total is
    replayed apart from the walk that saw it.
    """
    filters = dict(filters or {})
    label = day.isoformat()
    form = {
        "pageNum": page,
        "pageSize": _PAGE_SIZE,
        "column": COLUMN,
        "tabName": "fulltext",
        "plate": filters.get("plate", ""),
        "stock": ";".join(f"{code},{org}" for code, org in stocks),
        "searchkey": "",
        "secid": "",
        "category": filters.get("category", ""),
        "trade": filters.get("trade", ""),
        "seDate": f"{label}~{label}",
    }
    side: dict[str, str] = {}
    if order:
        name, _, kind = order.partition(":")
        form["sortName"], form["sortType"] = name, kind
        side["order"] = order
    if view is not None:
        side["view"] = str(view)
    if stocks:
        codes = ",".join(code for code, _ in stocks)
        side["stock"] = hashlib.sha256(codes.encode()).hexdigest()[:12]
    return Request(
        cninfo.SOURCE,
        f"{DATASET}:{label}{_bucket(filters, side)}:p{page}",
        _CNINFO_URL,
        body=urlencode(form).encode(),
        cells=((label, ""),),
    )


def _json_object(body: bytes) -> None:
    """A page that is not JSON is asked again, as a transient failure."""
    try:
        json.loads(body)
    except ValueError as exc:
        raise Retry(f"not JSON: {exc}") from None


def _candidates(filters: dict[str, str]) -> list[tuple[str, tuple[str, ...]]]:
    """The splits still open to a query, cheapest and most reliable first."""
    out: list[tuple[str, tuple[str, ...]]] = []
    plate = filters.get("plate")
    if plate is None:
        out.append(("plate", MARKET_PLATES))
    elif plate in PLATE_BOARDS:
        out.append(("plate", PLATE_BOARDS[plate]))
    if "trade" not in filters:
        out.append(("trade", TRADES))
    if "category" not in filters:
        out.append(("category", CATEGORIES))
    return out


def _plate_codes(plate: str | None, codes) -> list[str]:
    """Directory codes that can belong to *plate*; a superset is harmless."""
    prefixes = {"sz": ("0", "2", "3"), "sh": ("6", "9"), "bj": ("4", "8", "920")}.get(
        (plate or "")[:2]
    )
    selected = sorted(code for code in codes if prefixes is None or code.startswith(prefixes))
    if (plate or "").startswith("sh"):
        selected = [code for code in selected if not code.startswith("920")]
    return selected


class _Day:
    """The walk of one day's query through one fetcher."""

    def __init__(self, fetcher: Fetcher, day: date):
        self.fetcher, self.day = fetcher, day
        self._directory: dict[str, str] | None = None

    def _check_dates(self, request: Request, batch: list[dict]) -> None:
        try:
            for item in batch:
                _validate_source_date(item, self.day, column=COLUMN)
        except RuntimeError as exc:
            raise FetchError(request, str(exc)) from None

    def _ask(self, request: Request, pin: int | None, others: set[int]) -> tuple[dict, bytes]:
        """*request*'s answer, asked again until it reports *pin*; other totals go to *others*."""
        for _ in range(VIEW_RETRIES):
            body = self.fetcher.fetch(request, check=_json_object)
            data = json.loads(body)
            if not isinstance(data, dict) or pin is None:
                return data, body
            try:
                observed = _pagination_total_record_num(data, column=COLUMN, page=0)
                if observed is None:
                    observed = _pagination_total_records(data, column=COLUMN, page=0)
            except RuntimeError as exc:
                raise FetchError(request, str(exc)) from None
            if observed is None or observed == pin:
                return data, body
            others.add(observed)
        return data, body

    def query(self, filters: dict[str, str]) -> _Read:
        """Every row of the day under *filters*, split when one walk cannot reach them."""
        read = _Read()
        signatures: set[str] = set()
        expected: int | None = None
        authoritative: int | None = None
        reported: int | None = None
        others: set[int] = set()
        page = 1
        while True:
            request = query_request(self.day, filters, page)
            pin = authoritative if authoritative is not None else expected
            data, body = self._ask(request, pin, others)
            try:
                batch = _announcement_batch(data, column=COLUMN, page=page)
                total_pages = _pagination_total_pages(data, column=COLUMN, page=page)
                has_more = _pagination_has_more(data, column=COLUMN, page=page)
                page_total = _pagination_total_records(data, column=COLUMN, page=page)
                page_authoritative = _pagination_total_record_num(data, column=COLUMN, page=page)
            except RuntimeError as exc:
                raise FetchError(request, str(exc)) from None
            has_more_present = data.get("hasMore") is not None
            if expected is None:
                expected = page_total
            elif page_total is not None and page_total != expected:
                raise FetchError(request, "the total record count changed during the walk")
            if authoritative is None:
                authoritative = page_authoritative
            elif page_authoritative is not None and page_authoritative != authoritative:
                raise FetchError(request, "totalRecordNum changed during the walk")
            if batch and total_pages == 0 and (page_authoritative or 0) > _PAGE_SIZE:
                # totalpages is floor(total / 30): 0 is the ordinary answer
                # for a small bucket, a contradiction only past one full page.
                raise FetchError(request, f"totalpages=0 but {page_authoritative} records reported")
            if isinstance(total_pages, int):
                if reported is None:
                    reported = total_pages
                elif reported != total_pages:
                    raise FetchError(request, "totalpages changed during the walk")
                if total_pages > MAX_PAGES:
                    return self._split(
                        filters,
                        authoritative,
                        read,
                        (request, body, batch),
                        f"reported {total_pages} pages, past the {MAX_PAGES}-page cap",
                    )
            if batch:
                signature = _pagination_page_signature(batch)
                if signature in signatures:
                    return self._split(
                        filters, authoritative, read, (request, body, batch), "a page repeated"
                    )
                signatures.add(signature)
                self._check_dates(request, batch)
                read.items.extend(batch)
                read.pages.append((request, body))
            else:
                if (isinstance(total_pages, int) and total_pages > 0 and page <= total_pages) or (
                    total_pages is None and has_more
                ):
                    raise FetchError(request, "an empty page before the reported end")
                break
            # The record total decides when the walk is done. totalpages leaves
            # out the last partial page (2026-01-01: 1,375 rows, totalpages=45,
            # the last 25 on page 46), so it ends only a walk with no total.
            if expected is not None and len(read.items) >= expected:
                break
            if expected is None and isinstance(total_pages, int) and page >= total_pages:
                break
            if page >= MAX_PAGES:
                return self._split(
                    filters, authoritative, read, None, f"walked the {MAX_PAGES}-page cap"
                )
            if not isinstance(total_pages, int) and not has_more:
                if has_more_present or len(batch) < _PAGE_SIZE:
                    break
            page += 1
        if expected is not None and len(read.items) != expected:
            return self._split(
                filters,
                authoritative,
                read,
                None,
                f"read {len(read.items)} rows of a reported {expected}",
            )
        wider = sorted(view for view in others if expected and view > expected)
        if not wider:
            return read
        try:
            wide = self._ordered(filters, view=wider[-1])
        except ViewUnavailable as exc:
            # The narrower view is complete by itself; keep it when the wider
            # server is too rarely reached to walk every page.
            logger.warning("CNINFO keeping the narrower view: %s", exc)
            return read
        own, ids = _ids(read.items), _ids(wide.items)
        if len(ids) != wider[-1] or not own <= ids:
            raise FetchError(
                query_request(self.day, filters),
                f"the views of the day are not nested ({len(own)} vs {len(ids)} rows)",
            )
        return wide

    def _split(
        self,
        filters: dict[str, str],
        total: int | None,
        read: _Read,
        current: tuple[Request, bytes, list[dict]] | None,
        reason: str,
    ) -> _Read:
        """The query's rows from narrower queries that provably add up to *total*.

        *current* is the page that stopped the walk when it is not yet in
        *read*: its rows count among those the split must keep.
        """
        first = query_request(self.day, filters)
        if total is None:
            raise FetchError(first, f"{reason}, and no total to split against")
        control = _Read(list(read.pages), list(read.items))
        if current is not None:
            request, body, batch = current
            self._check_dates(request, batch)
            control += _Read([(request, body)], batch)
        if any(_announcement_id(item) is None for item in control.items):
            raise FetchError(first, "the unfiltered walk holds a row without an id")
        must_hold = _ids(control.items)
        failure: _Uncovered | None = None
        for axis, values in _candidates(filters):
            try:
                merged = _Read()
                for value in values:
                    merged += self.query({**filters, axis: value})
                try:
                    self._reconcile(merged, total, must_hold, axis, filters)
                except _Uncovered:
                    # Rows outside every value of this axis: complete the cover
                    # from other orders of the same query. Only a shortfall
                    # can be such a gap.
                    if len(_ids(merged.items)) >= total:
                        raise
                    merged = self._complete(merged, total, filters)
                    self._reconcile(merged, total, must_hold, axis, filters)
            except _Uncovered as exc:
                failure = exc
                continue
            return merged
        # No filter narrows the query further, or none proved its cover.
        try:
            done = self._complete(control, total, filters)
            self._reconcile(done, total, must_hold, "order", filters)
        except _Uncovered as exc:
            raise failure or _Uncovered(f"{reason}; {exc}") from None
        return done

    def _reconcile(
        self, read: _Read, total: int, must_hold: set[str], axis: str, filters: dict[str, str]
    ) -> None:
        where = f"{self.day}{_bucket(filters, {})} by {axis}"
        if any(_announcement_id(item) is None for item in read.items):
            raise _Uncovered(f"{where}: a row without an id")
        ids = _ids(read.items)
        surplus = len(ids) - total
        if 0 < surplus <= max(1, min(_SURPLUS_ROWS, total // 1000)):
            logger.warning(
                "CNINFO %s: %d row(s) beyond the unfiltered total %d", where, surplus, total
            )
        elif surplus:
            raise _Uncovered(f"{where}: {len(ids)} distinct rows against a total of {total}")
        if must_hold - ids:
            raise _Uncovered(
                f"{where}: lost {len(must_hold - ids)} row(s) the unfiltered walk returned"
            )

    def _complete(self, base: _Read, total: int, filters: dict[str, str]) -> _Read:
        """*base* and the rows other orders of the query, then groups of stocks, add.

        Measured 2026-04-29 (sz main board x manufacturing x daily operations,
        3,024 rows): the 24 the default walk missed sat mid-result in ties on
        one timestamp. Every page is pinned to *total*, so all rows come from
        one view; the caller still reconciles the result.
        """
        known = _ids(base.items)
        out = _Read(list(base.pages), list(base.items))
        # Two opposite orders each reach only their own capped end, so a
        # denser query goes straight to the stock groups.
        orders = RESIDUAL_ORDERS if total <= 2 * MAX_PAGES * _PAGE_SIZE else ()
        for order in orders:
            if len(known) >= total:
                break
            out += self._ordered(filters, order=order, view=total, known=known)
        if len(known) < total:
            out += self._stock_cover(filters)
        return out

    def _ordered(
        self,
        filters: dict[str, str],
        *,
        order: str | None = None,
        view: int | None = None,
        known: set[str] | None = None,
        stocks: tuple[tuple[str, str], ...] = (),
    ) -> _Read:
        """One walk of the query in *order*, pinned to the total *view*, or for *stocks*.

        Evidence, never a complete answer by itself. With *known* (updated in
        place) and *view*, it stops once *known* reaches *view*.
        """
        read = _Read()
        signatures: set[str] = set()
        total: int | None = None
        for page in range(1, MAX_PAGES + 1):
            request = query_request(
                self.day, filters, page, order=order, view=None if order else view, stocks=stocks
            )
            for _ in range(VIEW_RETRIES if view is not None else 1):
                body = self.fetcher.fetch(request, check=_json_object)
                data = json.loads(body)
                try:
                    page_total = (
                        _pagination_total_record_num(data, column=COLUMN, page=page)
                        if isinstance(data, dict)
                        else None
                    )
                except RuntimeError as exc:
                    raise FetchError(request, str(exc)) from None
                if view is None or page_total == view:
                    break
            else:
                raise ViewUnavailable(request, f"no answer reported the total {view}")
            try:
                batch = _announcement_batch(data, column=COLUMN, page=page)
            except RuntimeError as exc:
                raise FetchError(request, str(exc)) from None
            if total is None:
                total = page_total
            signature = _pagination_page_signature(batch)
            if not batch or signature in signatures:
                break
            signatures.add(signature)
            self._check_dates(request, batch)
            read.items.extend(batch)
            read.pages.append((request, body))
            if known is not None:
                known.update(_ids(batch))
                if view is not None and len(known) >= view:
                    break
            if total is not None and len(read.items) >= total:
                break
        return read

    def _stock_cover(self, filters: dict[str, str]) -> _Read:
        """Every row of the query, read in groups of stocks from CNINFO's directory.

        Measured 2026-04-29: the rows the default walk missed belonged to
        stocks it never returned at all, so the groups come from the
        directory, not from the rows already read.
        """
        directory = self._stock_directory()
        codes = _plate_codes(filters.get("plate"), directory)
        pending = [
            tuple((code, directory[code]) for code in codes[at : at + STOCK_GROUP_SIZE])
            for at in range(0, len(codes), STOCK_GROUP_SIZE)
        ]
        out = _Read()
        while pending:
            group = pending.pop()
            got = self._ordered(filters, stocks=group)
            members = {code for code, _ in group}
            strays = {str(item.get("secCode") or "") for item in got.items} - members - {""}
            if strays:
                raise FetchError(
                    query_request(self.day, filters, stocks=group),
                    f"the stock filter was ignored: rows of {sorted(strays)[:3]} came back",
                )
            if len(got.items) >= MAX_PAGES * _PAGE_SIZE and len(group) > 1:
                middle = len(group) // 2
                pending.extend((group[:middle], group[middle:]))
                continue
            out += got
        return out

    def _stock_directory(self) -> dict[str, str]:
        if self._directory is None:
            request = Request(
                cninfo.SOURCE,
                f"{DATASET}:stock_directory",
                _DIRECTORY_URL,
                reuse_within=_DIRECTORY_REUSE,
            )
            body = self.fetcher.fetch(request, check=_json_object)
            rows = json.loads(body).get("stockList") or []
            self._directory = {
                str(row.get("code") or "").zfill(6): str(row.get("orgId") or "")
                for row in rows
                if str(row.get("code") or "").isdigit() and str(row.get("orgId") or "")
            }
        return self._directory


def request_for(day: date) -> Request:
    """Page 1 of *day*'s unfiltered query: the request a gap is planned as."""
    return query_request(day)


class AnnouncementIndex:
    """The core ``Source`` for this dataset: one request per day, split as needed."""

    def plan(self, gaps: pl.DataFrame) -> list[Request]:
        days = sorted({date.fromisoformat(p) for p in gaps["period"].to_list()})
        return [request_for(day) for day in days]

    def answer(self, fetcher: Fetcher, request: Request) -> list[tuple[Request, bytes]]:
        day = date.fromisoformat(request.cells[0][0])
        try:
            return _Day(fetcher, day).query({}).pages
        except _Uncovered as exc:
            raise FetchError(request, f"no split of the day adds up: {exc}") from None

    def parse(self, request: Request, body: bytes) -> pl.DataFrame:
        day = date.fromisoformat(request.cells[0][0])
        try:
            batch = _announcement_batch(json.loads(body), column=COLUMN, page=0)
        except (ValueError, RuntimeError) as exc:
            raise FetchError(request, str(exc)) from None
        rows = []
        for item in batch:
            try:
                _validate_source_date(item, day, column=COLUMN)
                source_date = _source_date(item)
            except (RuntimeError, ValueError) as exc:
                raise FetchError(request, str(exc)) from None
            symbol = _symbol_from_cninfo(str(item.get("secCode", "")))
            identity = _announcement_id(item)
            if not symbol or identity is None:
                continue
            rows.append(
                {
                    "announcement_id": identity,
                    "symbol": symbol,
                    "title": str(item.get("announcementTitle") or ""),
                    "announce_date": source_date or day,
                    "category": str(item.get("announcementType") or ""),
                    "url": str(item.get("adjunctUrl") or ""),
                    # CNINFO's epoch field is a calendar-date marker, not a
                    # trustworthy publication time: kept as the source said,
                    # and the row is available from the next Shanghai day.
                    "source_published_at": _source_timestamp(item),
                    "available_at": (
                        datetime.combine(
                            source_date + timedelta(days=1), datetime.min.time(), SHANGHAI_TZ
                        ).astimezone(timezone.utc)
                        if source_date is not None
                        else None
                    ),
                }
            )
        return pl.DataFrame(rows, schema=_ROW_SCHEMA)


def _finish(rows: pl.DataFrame) -> pl.DataFrame:
    if rows.is_empty():
        return pl.DataFrame()
    return rows.cast(_ROW_SCHEMA).unique(
        subset=["announcement_id"], keep="last", maintain_order=True
    )


def archive_for(config, run_id: str, request_scope: str):
    """The run's raw-archive capture for this dataset, or ``None`` when not archived.

    Every day fetched under *request_scope* lands in the same capture, which
    the publish seals (``verify_raw_archive`` on that scope).
    """
    from cnequity.sources.raw_capture import configured_archive

    kept = configured_archive(
        config, DATASET, run_id=run_id, request_scope=request_scope, source=cninfo.SOURCE
    )
    if kept is None:
        return None
    from cnequity.sources.archive import PayloadArchive

    return PayloadArchive(
        kept, DATASET, source=cninfo.SOURCE, run_id=run_id, request_scope=request_scope
    )


def fetch_days(
    days: list[date],
    *,
    config,
    archive=None,
    client: httpx.Client | None = None,
) -> tuple[pl.DataFrame, list[FetchError], Fetcher]:
    """The rows of *days*, the days that could not be read, and the fetcher's counts."""
    owns = client is None
    if client is None:
        client = httpx.Client(timeout=30.0, headers=cninfo.HEADERS)
    try:
        fetcher = Fetcher({cninfo.SOURCE: cninfo.policy(config, client)}, archive=archive)
        gaps = pl.DataFrame(
            {"period": [day.isoformat() for day in days], "entity": [""] * len(days)}
        )
        got = gather(fetcher, AnnouncementIndex(), gaps)
    finally:
        if owns:
            client.close()
    return _finish(got.rows), got.failed, fetcher


def fetch_announcement_index(
    day: date, *, config, archive=None, client: httpx.Client | None = None
) -> pl.DataFrame:
    """One day's announcements; raises when the day could not be read completely."""
    from cnequity.orchestrator.outcomes import SourceUnavailableError

    rows, failed, _ = fetch_days([day], config=config, archive=archive, client=client)
    if failed:
        raise SourceUnavailableError(f"announcement_index: {failed[0]}")
    return rows


def replay(day: date, answers) -> pl.DataFrame:
    """*day*'s rows from saved answers (request key → bodies in capture order), offline."""
    fetcher = ReplayFetcher(answers)
    gaps = pl.DataFrame({"period": [day.isoformat()], "entity": [""]})
    got = gather(fetcher, AnnouncementIndex(), gaps)
    if got.failed:
        raise got.failed[0]
    return _finish(got.rows)
