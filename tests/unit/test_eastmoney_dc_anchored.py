"""``eastmoney_dc.walk_anchored``: past the 100-page cap by re-anchoring on an ascending key."""

from __future__ import annotations

import json
import re
from dataclasses import replace
from types import SimpleNamespace
from urllib.parse import unquote

import pytest

from cnequity.sources import eastmoney_dc
from equitylake_core.source import Fetcher, FetchError

SIZE = eastmoney_dc.MAX_PAGE_SIZE


class Datacenter:
    """Answers a report from *rows* by filter (``SECUCODE>"x"`` / ``SECUCODE="x"``) and page."""

    def __init__(self, rows, *, unsorted_after=None, fail_page=None):
        self.rows = sorted(rows, key=lambda r: r["SECUCODE"])
        self.unsorted_after = unsorted_after
        self.fail_page = fail_page
        self.asked: list[tuple[str, int]] = []
        self.config = None

    def get(self, url):
        flt = unquote(re.search(r"filter=([^&]*)", url).group(1)) if "filter=" in url else ""
        page = int(re.search(r"pageNumber=(\d+)", url).group(1))
        self.asked.append((flt, page))
        rows = self.rows
        if m := re.search(r'SECUCODE>"([^"]+)"', flt):
            rows = [r for r in rows if r["SECUCODE"] > m.group(1)]
            if self.unsorted_after:
                rows = list(reversed(rows))
        if m := re.search(r'SECUCODE="([^"]+)"', flt):
            rows = [r for r in rows if r["SECUCODE"] == m.group(1)]
        if self.fail_page == (bool(re.search("SECUCODE>", flt)), page):
            body = {"success": False, "message": "服务器繁忙", "code": 9999}
        elif not rows:
            body = {"success": False, "message": "返回数据为空", "code": 9201}
        else:
            pages = -(-len(rows) // SIZE)
            body = {
                "success": True,
                "result": {
                    "pages": pages,
                    "count": len(rows),
                    "data": rows[(page - 1) * SIZE : page * SIZE],
                },
            }
        return SimpleNamespace(status_code=200, content=json.dumps(body).encode())


def _rows(codes):
    return [{"SECUCODE": code, "N": i} for i, code in enumerate(codes)]


def _walk(dc):
    fetcher = Fetcher({eastmoney_dc.SOURCE: eastmoney_dc.policy(dc, attempts=1)})
    return eastmoney_dc.walk_anchored(
        fetcher, "RPT_X", "SECUCODE,N", key="x", base_filter="(D>='1')", keyset_column="SECUCODE"
    )


@pytest.fixture(autouse=True)
def _small_cap(monkeypatch):
    monkeypatch.setattr(eastmoney_dc, "MAX_PAGE_NUMBER", 2)
    monkeypatch.setattr("equitylake_core.source.time.sleep", lambda _s: None)


def test_a_short_report_is_one_stretch():
    dc = Datacenter(_rows([f"{i:06d}.SH" for i in range(700)]))
    rows, pages, failure = _walk(dc)
    assert failure is None and pages == 2 and len(rows) == 700
    assert [flt for flt, _ in dc.asked] == ["(D>='1')", "(D>='1')"]


def test_a_long_report_is_re_anchored_and_the_cut_group_read_whole():
    # 1,000 rows fill the two capped pages; the last key's group straddles the cap.
    codes = [f"{i:06d}.SH" for i in range(998)] + ["000998.SH"] * 4
    codes += [f"{i:06d}.SH" for i in range(999, 1300)]
    dc = Datacenter(_rows(codes))
    rows, pages, failure = _walk(dc)
    assert failure is None
    assert sorted(r["N"] for r in rows) == list(range(len(codes)))
    filters = [flt for flt, _ in dc.asked]
    assert "(D>='1')(SECUCODE=\"000998.SH\")" in filters
    assert "(D>='1')(SECUCODE>\"000998.SH\")" in filters
    assert all(" AND " not in flt for flt in filters)


def test_a_stretch_that_does_not_ascend_fails_and_keeps_the_rows_before():
    codes = [f"{i:06d}.SH" for i in range(1000)] + [f"{i:06d}.SZ" for i in range(600)]
    dc = Datacenter(_rows(codes), unsorted_after=True)
    rows, _pages, failure = _walk(dc)
    assert failure is not None and "anchored walk" in str(failure)
    assert len(rows) >= 1000


def test_a_failure_in_a_later_stretch_keeps_the_earlier_ones():
    codes = [f"{i:06d}.SH" for i in range(1000)] + [f"{i:06d}.SZ" for i in range(600)]
    dc = Datacenter(_rows(codes), fail_page=(True, 2))
    rows, pages, failure = _walk(dc)
    assert failure is not None
    assert len(rows) == 1000 + SIZE


def test_a_count_that_drifts_with_repeated_rows_is_accepted():
    rows = _rows([f"{i:06d}.SH" for i in range(3)])

    class Drifting(Datacenter):
        def get(self, url):
            reply = super().get(url)
            body = json.loads(reply.content)
            body["result"]["data"] = body["result"]["data"] + body["result"]["data"][-1:]
            return SimpleNamespace(status_code=200, content=json.dumps(body).encode())

    got, _pages, failure = _walk(Drifting(rows))
    assert failure is None and len(got) == 4


def test_new_rows_beyond_the_declared_count_need_the_opt_in():
    # A report that gained a distinct row while it was paged (a peak disclosure day).
    rows = _rows([f"{i:06d}.SH" for i in range(3)])

    class Growing(Datacenter):
        def get(self, url):
            reply = super().get(url)
            body = json.loads(reply.content)
            body["result"]["data"] = [*body["result"]["data"], {"SECUCODE": "000009.SH", "N": 9}]
            return SimpleNamespace(status_code=200, content=json.dumps(body).encode())

    _rows_read, _pages, failure = _walk(Growing(rows))
    assert failure is not None and "more than the declared 3" in str(failure)

    fetcher = Fetcher({eastmoney_dc.SOURCE: eastmoney_dc.policy(Growing(rows), attempts=1)})
    got, _pages, failure = eastmoney_dc.walk_anchored(
        fetcher,
        "RPT_X",
        "SECUCODE,N",
        key="x",
        base_filter="(D>='1')",
        keyset_column="SECUCODE",
        allow_count_overrun=True,
    )
    assert failure is None and len(got) == 4


def test_a_tiebreak_orders_every_request_of_the_walk():
    """Several rows per key need a second sort column, or a page boundary can repeat one and drop
    another (``RPT_F10_EH_FREEHOLDERS`` lost 108 of 54,644 rows in twelve days that way)."""
    codes = [f"{i:06d}.SH" for i in range(998)] + ["000998.SH"] * 4
    codes += [f"{i:06d}.SH" for i in range(999, 1300)]
    dc = Datacenter(_rows(codes))
    urls: list[str] = []
    real = dc.get

    def get(url):
        urls.append(url)
        return real(url)

    dc.get = get
    fetcher = Fetcher({eastmoney_dc.SOURCE: eastmoney_dc.policy(dc, attempts=1)})
    rows, _pages, failure = eastmoney_dc.walk_anchored(
        fetcher,
        "RPT_X",
        "SECUCODE,N",
        key="x",
        base_filter="(D>='1')",
        keyset_column="SECUCODE",
        tiebreak="END_DATE,HOLDER_RANK",
    )
    assert failure is None and len(rows) == len(codes)
    assert any('SECUCODE="000998.SH"' in unquote(u) for u in urls), "the cut group is read whole"
    assert all("sortColumns=SECUCODE,END_DATE,HOLDER_RANK&sortTypes=1,1,1" in u for u in urls)


def _page(number, rows, *, pages=None, count=None):
    request = eastmoney_dc.report_request("RPT_X", "SECUCODE", key="x", page_size=2)
    request = replace(
        request,
        key=f"x:p{number}",
        url=request.url.replace("pageNumber=1", f"pageNumber={number}"),
    )
    result = {"pages": pages, "count": count, "data": [{"N": n} for n in rows]}
    return request, json.dumps({"success": True, "result": result}).encode()


def test_a_walk_does_not_read_its_earlier_pages_again(monkeypatch):
    monkeypatch.setattr(eastmoney_dc, "MAX_PAGE_NUMBER", 100)
    parsed: list[bytes] = []
    real = eastmoney_dc._payload
    monkeypatch.setattr(
        eastmoney_dc, "_payload", lambda request, body: parsed.append(body) or real(request, body)
    )
    paging, earlier = eastmoney_dc.Paging(), []
    for number in range(1, 21):
        request, body = _page(number, [2 * number, 2 * number + 1], pages=20, count=40)
        following = paging(request, body, earlier)
        earlier.append(body)
    assert following is None
    assert parsed == earlier


def test_paging_counts_the_page_that_was_kept_not_the_one_refused(monkeypatch):
    monkeypatch.setattr(eastmoney_dc, "MAX_PAGE_NUMBER", 100)
    paging = eastmoney_dc.Paging()
    first, one = _page(1, [1, 2], pages=3, count=5)
    second, two = _page(2, [3, 4], pages=3, count=5)
    paging(first, one, [])
    # Page 2 is judged, thrown away and asked again; then page 3 follows it.
    _, refused = _page(2, [3, 4, 9], pages=3, count=5)
    paging(second, refused, [one])
    paging(second, two, [one])
    third, three = _page(3, [5], pages=3, count=5)
    assert paging(third, three, [one, two]) is None
    _, long = _page(3, [5, 6], pages=3, count=5)
    with pytest.raises(FetchError, match="returned 6 rows"):
        paging(third, long, [one, two])


def test_paging_reused_for_another_walk_starts_afresh():
    paging = eastmoney_dc.Paging()
    request, body = _page(1, [1, 2], pages=2, count=4)
    paging(request, body, [])
    other, head = _page(1, [7, 8], pages=2, count=3)
    second, tail = _page(2, [9], pages=2, count=3)
    # Judged without this walk's first page ever having been shown to it.
    assert paging(second, tail, [head]) is None
    assert paging(other, head, []).key == "x:p2"
