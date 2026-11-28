"""announcement_index on the core source protocol: CNINFO days split until they add up."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import date, datetime, timedelta
from urllib.parse import parse_qs

import httpx
import polars as pl
import pytest

from cnequity.datasets.announcement_index import source as ann
from cnequity.domain.market_time import SHANGHAI_TZ
from equitylake_core.source import FetchError, Policy, Response

DAY = date(2024, 4, 29)
BOARD_CODES = {"szmb": "000", "szzx": "002", "szcy": "300", "shmb": "600", "shkcp": "688"}
MARKET_OF = {"szmb": "sz", "szzx": "sz", "szcy": "sz", "shmb": "sh", "shkcp": "sh"}


def _ms(day: date) -> int:
    return int(datetime.combine(day, datetime.min.time(), SHANGHAI_TZ).timestamp() * 1000)


def _rows(n, board="szmb", trade="制造业", category="category_rcjy_szsh", start=0, day=DAY):
    prefix = BOARD_CODES[board]
    return [
        {
            "announcementId": f"{board}-{start + i}",
            "secCode": f"{prefix}{(start + i) % 1000:03d}",
            "announcementTitle": f"公告 {start + i}",
            "announcementTime": _ms(day),
            "announcementType": "01010503",
            "adjunctUrl": f"finalpage/{board}-{start + i}.PDF",
            "_board": board,
            "_trade": trade,
            "_category": category,
        }
        for i in range(n)
    ]


class Cninfo:
    """A CNINFO that answers at most 100 pages a query and filters like the real one."""

    def __init__(self):
        self.rows: list[dict] = []
        #: Rows the unfiltered query of a day reports but nobody returns.
        self.inflate: dict[str, int] = {}
        self.views: list[int] = []
        self.asked: list[dict] = []

    def _match(self, row, form) -> bool:
        plate = form.get("plate", "")
        if plate and plate not in (row["_board"], MARKET_OF[row["_board"]]):
            return False
        if form.get("trade") and form["trade"] != row["_trade"]:
            return False
        if form.get("category") and form["category"] != row["_category"]:
            return False
        if form.get("stock"):
            codes = {pair.split(",")[0] for pair in form["stock"].split(";")}
            return row["secCode"] in codes
        return True

    def transport(self, url, headers, timeout, body=None):
        if url.endswith("szse_stock.json"):
            codes = sorted({row["secCode"] for row in self.rows})
            listing = [{"code": code, "orgId": f"org{code}"} for code in codes]
            return Response(200, json.dumps({"stockList": listing}).encode())
        form = {
            key: values[0]
            for key, values in parse_qs(body.decode(), keep_blank_values=True).items()
        }
        self.asked.append(form)
        day = form["seDate"][:10]
        rows = [r for r in self.rows if r["announcementTime"] == _ms(date.fromisoformat(day))]
        rows = [r for r in rows if self._match(r, form)]
        if form.get("sortName"):
            rows.sort(key=lambda r: (r["secCode"], r["announcementId"]))
            if form.get("sortType") == "desc":
                rows.reverse()
        total = len(rows)
        unfiltered = not any(form.get(k) for k in ("plate", "trade", "category", "stock"))
        if unfiltered:
            total += self.inflate.get(day, 0)
        if unfiltered and self.views and not form.get("sortName"):
            total = self.views.pop(0) if len(self.views) > 1 else self.views[0]
        page = int(form["pageNum"])
        shown = page if page <= ann.MAX_PAGES else 1
        batch = rows[(shown - 1) * 30 : shown * 30]
        answer = {
            "announcements": batch or None,
            "totalRecordNum": total,
            "totalpages": total // 30,
            "hasMore": shown * 30 < len(rows),
        }
        return Response(200, json.dumps(answer, ensure_ascii=False).encode())


@pytest.fixture
def cninfo(monkeypatch):
    from cnequity.sources import cninfo as cninfo_source

    server = Cninfo()
    monkeypatch.setattr(
        cninfo_source,
        "policy",
        lambda config, client=None: Policy(
            cninfo_source.SOURCE, attempts=1, transport=server.transport
        ),
    )
    return server


def _fetch(days):
    rows, failed, fetcher = ann.fetch_days(days, config=None, client=httpx.Client())
    return rows, failed, fetcher


def test_a_quiet_day_is_one_walk(cninfo):
    cninfo.rows = _rows(75)
    rows, failed, fetcher = _fetch([DAY])
    assert not failed
    assert rows.height == 75 and rows["announce_date"].unique().to_list() == [DAY]
    assert fetcher.requests == {"cninfo": 3}
    row = rows.filter(pl.col("announcement_id") == "szmb-0").row(0, named=True)
    assert row["symbol"] == "000000.SZ" and row["url"] == "finalpage/szmb-0.PDF"
    assert row["available_at"] == datetime.combine(
        DAY + timedelta(days=1), datetime.min.time(), SHANGHAI_TZ
    )


def test_a_day_past_the_page_cap_is_split_by_market(cninfo):
    cninfo.rows = _rows(2000, "szmb") + _rows(1500, "shmb")
    rows, failed, fetcher = _fetch([DAY])
    assert not failed and rows.height == 3500
    plates = [form["plate"] for form in cninfo.asked]
    # One page of the whole day, then each market (bj answers one empty page).
    assert plates.count("") == 1 and plates.count("bj") == 1
    assert fetcher.requests == {"cninfo": 1 + 67 + 50 + 1}


def test_a_market_past_the_cap_is_split_again_by_board(cninfo):
    cninfo.rows = _rows(2500, "szmb") + _rows(900, "szcy") + _rows(10, "shmb")
    rows, failed, _ = _fetch([DAY])
    assert not failed and rows.height == 3410
    assert {"szmb", "szzx", "szcy"} <= {form["plate"] for form in cninfo.asked}


def test_rows_no_category_holds_are_found_by_walks_in_other_orders(cninfo):
    # 3,100 rows on one board in one industry: the categories miss three, and
    # walks of that cell by code from both ends complete it.
    rows = _rows(1600, start=0) + _rows(3, category="", start=1600)
    rows += _rows(1497, category="category_ndbg_szsh", start=1603)
    cninfo.rows = rows
    got, failed, _ = _fetch([DAY])
    assert not failed and got.height == 3100
    assert any(form.get("sortName") == "code" for form in cninfo.asked)


def test_a_day_no_split_adds_up_fails_alone(cninfo):
    other = DAY + timedelta(days=1)
    # The unfiltered query reports ten rows nobody returns, filtered or not.
    cninfo.rows = _rows(40, "szmb") + _rows(40, "shmb", day=other)
    cninfo.inflate = {DAY.isoformat(): 10}
    rows, failed, _ = _fetch([DAY, other])
    assert [f.request.cells for f in failed] == [((DAY.isoformat(), ""),)]
    assert "no split of the day adds up" in str(failed[0])
    assert rows.height == 40 and rows["announce_date"].unique().to_list() == [other]


def test_every_page_of_a_walk_comes_from_one_view(cninfo):
    # The first answer reports 60 rows; a later page comes back once from a
    # server that reports 61 and is asked again until it says 60.
    cninfo.rows = _rows(60)
    cninfo.views = [60, 61, 60]
    rows, failed, fetcher = _fetch([DAY])
    assert not failed and rows.height == 60
    assert fetcher.requests["cninfo"] >= 3


def test_a_row_dated_another_day_fails_the_day(cninfo):
    cninfo.rows = _rows(5)
    stray = _rows(1, start=99, day=DAY)[0]
    stray["announcementTime"] = _ms(DAY + timedelta(days=3))

    original = cninfo.transport

    def with_stray(url, headers, timeout, body=None):
        answer = original(url, headers, timeout, body)
        data = json.loads(answer.body)
        data["announcements"] = [*(data["announcements"] or []), stray]
        return Response(200, json.dumps(data).encode())

    cninfo.transport = with_stray
    _, failed, _ = _fetch([DAY])
    assert failed and "does not match requested" in str(failed[0])


def test_an_empty_day_is_answered_empty(cninfo):
    rows, failed, fetcher = _fetch([DAY])
    assert rows.is_empty() and not failed and fetcher.requests == {"cninfo": 1}


def test_a_split_day_replays_from_its_saved_answers(cninfo):
    cninfo.rows = _rows(2000, "szmb") + _rows(1500, "shmb")

    class Keep:
        def __init__(self):
            self.answers = defaultdict(list)

        def put(self, source, key, url, params, status, body):
            self.answers[key].append(body)

    kept = Keep()
    fetched, failed, _ = ann.fetch_days([DAY], config=None, archive=kept, client=httpx.Client())
    assert not failed
    replayed = ann.replay(DAY, kept.answers)
    assert replayed.sort("announcement_id").equals(fetched.sort("announcement_id"))
    with pytest.raises(FetchError, match="no saved answer"):
        ann.replay(DAY + timedelta(days=1), kept.answers)


def test_request_keys_name_every_filter_and_view():
    key = ann.query_request(DAY, {"plate": "sz", "trade": "制造业"}, 3, order="code:asc").key
    assert key == "announcement_index:2024-04-29|plate=sz|trade=制造业|order=code:asc:p3"
    assert ann.query_request(DAY, {}, 1, view=61).key == "announcement_index:2024-04-29|view=61:p1"
    form = parse_qs(ann.query_request(DAY, {"category": "category_ndbg_szsh"}).body.decode())
    assert form["seDate"] == ["2024-04-29~2024-04-29"] and form["column"] == ["szse"]


def test_the_policy_posts_the_form_under_the_shared_lease_and_retries_a_504(tmp_path):
    from cnequity.config import Config
    from cnequity.sources import cninfo as cninfo_source
    from equitylake_core.source import Fetcher

    seen = []

    def handler(request):
        seen.append(request)
        if len(seen) == 1:
            return httpx.Response(504)
        return httpx.Response(200, json={"announcements": None, "totalRecordNum": 0})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    cfg = Config(data_root=tmp_path / "data")
    fetcher = Fetcher({"cninfo": cninfo_source.policy(cfg, client)}, sleep=lambda seconds: None)
    body = fetcher.fetch(ann.request_for(DAY))
    assert json.loads(body)["totalRecordNum"] == 0
    assert [r.method for r in seen] == ["POST", "POST"]
    assert b"seDate=2024-04-29" in seen[-1].content
    assert seen[-1].headers["content-type"].startswith("application/x-www-form-urlencoded")


def test_the_policy_does_not_retry_a_refusal(tmp_path):
    from cnequity.config import Config
    from cnequity.sources import cninfo as cninfo_source
    from equitylake_core.source import Fetcher

    client = httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(403)))
    cfg = Config(data_root=tmp_path / "data")
    fetcher = Fetcher({"cninfo": cninfo_source.policy(cfg, client)}, sleep=lambda s: None)
    with pytest.raises(FetchError, match="HTTP 403"):
        fetcher.fetch(ann.request_for(DAY))
    assert fetcher.requests == {"cninfo": 1}


def test_the_daily_step_archives_every_page_and_publishes_under_its_capture(
    tmp_path, monkeypatch, cninfo
):
    from tests.coverage_fakes import covered

    import cnequity.steps  # noqa: F401
    from cnequity.config import Config
    from cnequity.steps import events
    from cnequity.storage.raw_archive import RawPayloadArchive

    covered(monkeypatch, "announcement_index", DAY - timedelta(days=1))
    cfg = Config(data_root=tmp_path / "data")
    cfg.staging_root.mkdir(parents=True)
    cninfo.rows = _rows(45)
    result = events.step_announcement_index(cfg, DAY, "run-ann", {})

    assert result["rows_written"] == 45
    assert result["metrics"]["requests"] >= 2
    kept = RawPayloadArchive(cfg.meta_root, enabled=True).records("announcement_index")
    keys = {r.request_params["key"] for r in kept}
    assert {"announcement_index:2024-04-29:p1", "announcement_index:2024-04-29:p2"} <= keys
    assert {r.request_scope for r in kept} == {"daily:2024-04-29"}


def test_the_step_refuses_when_cninfo_is_disabled(tmp_path):
    from cnequity.config import Config
    from cnequity.orchestrator.outcomes import SourceUnavailableError
    from cnequity.steps import events

    cfg = Config(data_root=tmp_path / "data")
    cfg.sources["cninfo"] = False
    with pytest.raises(SourceUnavailableError, match="cninfo source disabled"):
        events.step_announcement_index(cfg, DAY, "run", {})


def test_a_backfill_publishes_each_day_under_its_own_capture(tmp_path, monkeypatch, cninfo):
    import cnequity.steps  # noqa: F401
    from cnequity.config import Config
    from cnequity.run_scope import set_backfill
    from cnequity.steps import events
    from cnequity.storage.raw_archive import RawPayloadArchive

    second = DAY + timedelta(days=1)
    cninfo.rows = _rows(31) + _rows(2, "shmb", day=second)
    cfg = Config(data_root=tmp_path / "data")
    cfg.staging_root.mkdir(parents=True)
    monkeypatch.setattr(events, "_record_cninfo_metrics", lambda *a, **k: None)
    set_backfill(cfg, active=True, start=DAY, end=second)
    result = events.step_announcement_index(cfg, second, "run-bf", {})

    assert result["rows_written"] == 33, result
    kept = RawPayloadArchive(cfg.meta_root, enabled=True).records("announcement_index")
    assert {r.request_scope for r in kept} == {"backfill:2024-04-29", "backfill:2024-04-30"}


# --- one walk, page by page -------------------------------------------------


def _item(n: int, day: date = DAY, **over) -> dict:
    return {
        "announcementId": f"A{n}",
        "secCode": f"{n:06d}",
        "announcementTitle": f"t{n}",
        "announcementType": "01",
        "announcementTime": _ms(day),
        "adjunctUrl": f"/a{n}.pdf",
        **over,
    }


@pytest.fixture
def scripted(monkeypatch):
    """Answer the unfiltered query page by page from ``state["pages"]`` (dicts)."""
    from cnequity.sources import cninfo as cninfo_source

    state = {"pages": [], "asked": []}

    def transport(url, headers, timeout, body=None):
        page = int(parse_qs(body.decode())["pageNum"][0])
        state["asked"].append(page)
        pages = state["pages"]
        answer = pages[page - 1] if page <= len(pages) else {"announcements": None}
        if isinstance(answer, bytes):
            return Response(200, answer)
        return Response(200, json.dumps(answer, ensure_ascii=False).encode())

    monkeypatch.setattr(
        cninfo_source,
        "policy",
        lambda config, client=None: Policy(cninfo_source.SOURCE, attempts=2, transport=transport),
    )
    return state


def _page(items, **meta) -> dict:
    return {"announcements": items, **meta}


def test_the_record_total_ends_a_walk_and_reads_the_partial_last_page(scripted):
    # totalpages leaves out the last partial page: 35 rows, totalpages=1.
    first = [_item(n) for n in range(1, 31)]
    scripted["pages"] = [
        _page(first, totalRecordNum=35, totalpages=1, hasMore=True),
        _page([_item(n) for n in range(31, 36)], totalRecordNum=35, totalpages=1, hasMore=False),
    ]
    rows, failed, _ = _fetch([DAY])
    assert not failed and rows.height == 35 and scripted["asked"] == [1, 2]


def test_a_full_page_without_paging_metadata_is_followed(scripted):
    scripted["pages"] = [
        _page([_item(n) for n in range(1, 31)]),
        _page([_item(n) for n in range(31, 33)]),
    ]
    rows, failed, _ = _fetch([DAY])
    assert not failed and rows.height == 32 and scripted["asked"] == [1, 2]


def test_totalpages_alone_ends_a_walk_whatever_hasmore_says(scripted):
    scripted["pages"] = [
        _page([_item(n) for n in range(1, 31)], totalpages="2", hasMore="true"),
        _page([_item(n) for n in range(31, 61)], totalpages="2", hasMore="true"),
        _page([_item(99)], totalpages="2"),
    ]
    rows, failed, _ = _fetch([DAY])
    assert not failed and rows.height == 60 and scripted["asked"] == [1, 2]


def test_totalpages_zero_is_a_short_page_not_a_contradiction(scripted):
    scripted["pages"] = [_page([_item(1), _item(2)], totalRecordNum=2, totalpages=0)]
    rows, failed, _ = _fetch([DAY])
    assert not failed and rows.height == 2


@pytest.mark.parametrize(
    ("meta", "message"),
    [
        ({"totalpages": -1}, "totalpages"),
        ({"totalpages": "x"}, "totalpages"),
        ({"hasMore": "maybe"}, "hasMore"),
        ({"totalRecordNum": 3, "totalCount": 4}, "disagree"),
        ({"totalRecordNum": 40, "totalpages": 0}, "totalpages=0"),
    ],
)
def test_malformed_paging_metadata_fails_the_day(scripted, meta, message):
    scripted["pages"] = [_page([_item(n) for n in range(1, 31)], **meta)]
    _, failed, _ = _fetch([DAY])
    assert failed and message in str(failed[0])


def test_an_empty_page_before_the_reported_end_fails_the_day(scripted):
    scripted["pages"] = [
        _page([_item(n) for n in range(1, 31)], totalpages=3, hasMore=True),
        _page([], totalpages=3, hasMore=True),
    ]
    _, failed, _ = _fetch([DAY])
    assert failed and "empty page before the reported end" in str(failed[0])


def test_a_repeated_page_with_no_total_to_split_against_fails(scripted):
    same = [_item(n) for n in range(1, 31)]
    scripted["pages"] = [_page(same, hasMore=True), _page(same, hasMore=True)]
    _, failed, _ = _fetch([DAY])
    assert failed and "a page repeated" in str(failed[0])


def test_a_page_that_is_not_json_is_asked_again():
    from equitylake_core.source import Fetcher

    good = json.dumps(_page([_item(1)], totalRecordNum=1)).encode()
    bodies = [b"<html>busy</html>", good]
    fetcher = Fetcher(
        {"cninfo": Policy("cninfo", attempts=2, transport=lambda *a: Response(200, bodies.pop(0)))},
        sleep=lambda seconds: None,
    )
    read = ann._Day(fetcher, DAY).query({})
    assert _ids_of(read) == {"A1"} and fetcher.requests == {"cninfo": 2}


def test_rows_outside_the_all_a_universe_or_without_an_id_are_skipped(scripted):
    scripted["pages"] = [
        _page(
            [
                _item(1),
                _item(2, secCode="900901"),  # B share
                _item(3, secCode="bad"),
                _item(4, announcementId=None, adjunctUrl=None),
                "not an object",
            ],
            totalRecordNum=4,
        )
    ]
    rows, failed, _ = _fetch([DAY])
    assert not failed and rows["announcement_id"].to_list() == ["A1"]


def test_a_batch_that_is_not_a_list_fails_the_day(scripted):
    scripted["pages"] = [{"announcements": {"x": 1}}]
    _, failed, _ = _fetch([DAY])
    assert failed and "not a list" in str(failed[0])


def test_a_date_only_row_keeps_the_day_and_has_no_availability(scripted):
    scripted["pages"] = [_page([_item(1, announcementTime="2024-04-29")], totalRecordNum=1)]
    rows, failed, _ = _fetch([DAY])
    row = rows.row(0, named=True)
    assert not failed and row["announce_date"] == DAY and row["source_published_at"] is None


def test_the_golden_cninfo_payload_still_parses(scripted):
    from pathlib import Path

    fixture = json.loads(
        (
            Path(__file__).parents[1] / "fixtures/source_contracts/cninfo_announcements.json"
        ).read_text(encoding="utf-8")
    )
    scripted["pages"] = [_page(fixture["pages"]["szse"][0])]
    rows, failed, _ = _fetch([date.fromisoformat(fixture["trade_date"])])
    expected = fixture["expected"]
    assert not failed and rows.height == expected["rows"]
    assert rows.row(0, named=True)["symbol"] == expected["symbol"]
    assert rows.row(0, named=True)["title"] == expected["title"]


# --- splits and views -------------------------------------------------------


def test_a_split_that_loses_a_row_the_unfiltered_walk_saw_is_not_believed(cninfo):
    # Every filtered page 1 of the sz market answers a replacement for the
    # first row, so no filter keeps that row; walks of the whole day by code
    # from both ends still find it, and the day is read without trusting a
    # split that lost it.
    cninfo.rows = _rows(2000, "szmb") + _rows(1500, "shmb")
    original = cninfo.transport

    def swapping(url, headers, timeout, body=None):
        answer = original(url, headers, timeout, body)
        form = parse_qs(body.decode(), keep_blank_values=True) if body else {}
        if form.get("plate", [""])[0] in ("sz", "szmb") and form.get("pageNum") == ["1"]:
            data = json.loads(answer.body)
            if data["announcements"] and not form.get("sortName", [""])[0]:
                data["announcements"][0]["announcementId"] = "replacement"
            return Response(200, json.dumps(data, ensure_ascii=False).encode())
        return answer

    cninfo.transport = swapping
    rows, failed, _ = _fetch([DAY])
    assert not failed
    assert "szmb-0" in rows["announcement_id"].to_list()
    assert any(form.get("sortName") == "code" for form in cninfo.asked)


def test_a_split_one_row_over_the_unfiltered_total_is_accepted(cninfo):
    cninfo.rows = _rows(2000, "szmb") + _rows(1500, "shmb")
    cninfo.inflate = {DAY.isoformat(): -1}
    rows, failed, _ = _fetch([DAY])
    assert not failed and rows.height == 3500


def _view_page(items, total):
    body = {"announcements": items, "totalRecordNum": total, "totalpages": total // 30}
    return json.dumps(body).encode()


#: 31 rows: page 2 first comes back from a server reporting 32, then from one
#: reporting the walk's own 31.
_NARROW = [_item(n) for n in range(1, 32)]
_FLIPPING = {
    "announcement_index:2024-04-29:p1": [_view_page(_NARROW[:30], 31)],
    "announcement_index:2024-04-29:p2": [_view_page([], 32), _view_page(_NARROW[30:], 31)],
}


def test_a_wider_view_seen_mid_walk_is_read_and_kept():
    from equitylake_core.source import ReplayFetcher

    wide = [*_NARROW, _item(99, announcementTitle="（已取消）")]
    answers = {
        **_FLIPPING,
        "announcement_index:2024-04-29|view=32:p1": [_view_page(wide[:30], 32)],
        "announcement_index:2024-04-29|view=32:p2": [_view_page(wide[30:], 32)],
    }
    read = ann._Day(ReplayFetcher(answers), DAY).query({})
    assert _ids_of(read) == {item["announcementId"] for item in wide}
    assert all("view=32" in request.key for request, _ in read.pages)


def test_views_that_are_not_nested_fail_the_day():
    from equitylake_core.source import ReplayFetcher

    other = [_item(n) for n in range(100, 132)]
    answers = {
        **_FLIPPING,
        "announcement_index:2024-04-29|view=32:p1": [_view_page(other[:30], 32)],
        "announcement_index:2024-04-29|view=32:p2": [_view_page(other[30:], 32)],
    }
    with pytest.raises(FetchError, match="not nested"):
        ann._Day(ReplayFetcher(answers), DAY).query({})


def test_an_unreachable_wider_view_keeps_the_narrower_complete_one():
    from equitylake_core.source import ReplayFetcher

    answers = {
        **_FLIPPING,
        "announcement_index:2024-04-29|view=32:p1": [_view_page(_NARROW[:30], 31)],
    }
    read = ann._Day(ReplayFetcher(answers), DAY).query({})
    assert _ids_of(read) == {item["announcementId"] for item in _NARROW}


def _ids_of(read) -> set[str]:
    return {item["announcementId"] for item in read.items}


def _stock_fetcher(server):
    from equitylake_core.source import Fetcher

    return Fetcher({"cninfo": Policy("cninfo", attempts=1, transport=server.transport)})


def test_stock_groups_read_every_row_of_a_query_no_filter_narrows():
    server = Cninfo()
    server.rows = _rows(130)  # 130 stocks, one row each: four groups of 40
    read = ann._Day(_stock_fetcher(server), DAY)._stock_cover({"plate": "szmb"})
    assert len(_ids_of(read)) == 130
    assert len({form["stock"] for form in server.asked if form["stock"]}) == 4


def test_a_stock_group_answered_with_other_stocks_fails_the_day():
    server = Cninfo()
    server.rows = _rows(50)
    original = server._match
    server._match = lambda row, form: original(row, {**form, "stock": ""})
    with pytest.raises(FetchError, match="stock filter was ignored"):
        ann._Day(_stock_fetcher(server), DAY)._stock_cover({})


# --- backfill ---------------------------------------------------------------


def test_a_failed_backfill_day_keeps_the_days_already_published(tmp_path, monkeypatch, cninfo):
    import cnequity.steps  # noqa: F401
    from cnequity.config import Config
    from cnequity.run_scope import set_backfill
    from cnequity.steps import events

    second = DAY + timedelta(days=1)
    cninfo.rows = _rows(5) + _rows(40, "shmb", day=second)
    cninfo.inflate = {second.isoformat(): 10}
    cfg = Config(data_root=tmp_path / "data")
    cfg.staging_root.mkdir(parents=True)
    monkeypatch.setattr(events, "_record_cninfo_metrics", lambda *a, **k: None)
    set_backfill(cfg, active=True, start=DAY, end=second)
    result = events.step_announcement_index(cfg, second, "run-bf", {})
    assert result["rows_written"] == 5
    staged = pl.read_parquet(list(cfg.staging_root.glob("announcement_index/**/*.parquet")))
    assert staged["announce_date"].unique().to_list() == [DAY]
