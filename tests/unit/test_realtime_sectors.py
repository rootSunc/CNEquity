"""Tencent's sector ranking, read on rows recorded after the 2026-12-25 close."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import polars as pl
import pytest

import cnequity as cne
from cnequity.realtime import api, sector_ranking
from cnequity.sources import tencent
from equitylake_core.realtime import RealtimeUnavailable, Session
from equitylake_core.source import Fetcher, Policy, Response

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "realtime"
PAGES = json.loads((FIXTURE / "tencent_sectors_2026-12-25_closed.json").read_text("utf-8"))
FRIDAY = date(2026, 12, 25)
NOW = datetime(2026, 12, 25, 8, 0, tzinfo=UTC)
ANCHOR = 'v_pt01801780="2~银行~01801780~4492.52~~20261225150300~33.55~";'.encode("gb18030")


def body(rows: list[dict], total: int) -> bytes:
    return json.dumps(
        {"code": 0, "msg": "ok", "data": {"rank_list": rows, "total": total}}
    ).encode()


def fetcher(page, sent: list[str] | None = None, anchor: bytes = ANCHOR) -> Fetcher:
    """Answers the index quote with *anchor* and a ranking request with ``page(query)``."""

    def transport(url, headers, timeout, payload=None):
        if sent is not None:
            sent.append(url)
        if url.startswith(tencent.QUOTE_URL):
            return Response(200, anchor)
        query = {name: value[0] for name, value in parse_qs(urlsplit(url).query).items()}
        return Response(200, page(query))

    return Fetcher({tencent.SOURCE: Policy(tencent.SOURCE, attempts=1, transport=transport)})


def recorded(kind: str) -> Fetcher:
    return fetcher(lambda query: json.dumps(PAGES[kind]).encode())


def fetch(source: Fetcher, kind: str = "industry", session: Session | None = None):
    return sector_ranking.fetch(source, kind, session or Session(FRIDAY, "closed"), lambda: NOW)


def test_a_recorded_industry_page_in_the_lake_s_units():
    result = fetch(recorded("industry"))
    assert list(result.frame.columns) == list(sector_ranking.SCHEMA)
    bank = result.frame.row(by_predicate=pl.col("code") == "801780", named=True)
    assert (bank["name"], bank["kind"], bank["last"]) == ("银行", "industry", 4492.52)
    # As the lake sums the day's bars over the industry: 27.43 billion yuan, 32 of 42 up.
    assert bank["amount"] == 27_432_090_000
    assert (bank["up_count"], bank["member_count"]) == (32, 42)
    assert bank["volume"] == 3_270_192_700
    assert bank["est_main_net_inflow"] == -731_185_500
    assert (bank["leader_symbol"], bank["leader_name"]) == ("601288.SH", "农业银行")
    assert bank["session_date"] == FRIDAY and bank["is_stale"] is False
    assert sector_ranking.notes(result.receipt) == []
    assert "not moving now" in result.receipt.warnings[0]


def test_styles_are_told_from_concepts():
    kinds = dict(fetch(recorded("concept"), "concept").frame.select("name", "kind").rows())
    assert kinds == {"后量子密码": "concept", "昨日连板": "style"}


def rows(count: int) -> list[dict]:
    sample = PAGES["concept"]["data"]["rank_list"][0]
    return [{**sample, "code": f"pt02GN{i:04d}", "name": f"b{i}"} for i in range(count)]


def test_every_page_is_read():
    everything, sent = rows(450), []

    def page(query):
        at = int(query["offset"])
        return body(everything[at : at + int(query["count"])], 450)

    result = fetch(fetcher(page, sent), "concept")
    assert result.frame.height == result.frame["code"].n_unique() == 450
    assert len(sent) == 4  # three pages and the index quote


def test_a_board_that_moved_between_pages_is_found_from_the_other_end():
    everything = rows(300)

    def page(query):
        at, count = int(query["offset"]), int(query["count"])
        if query["direct"] == "up":
            return body(everything[::-1][at : at + count], 300)
        # The board at 200 rose into the first page after that page was read.
        return body(
            everything[at : at + count] if at == 0 else everything[199:200] + everything[201:], 300
        )

    result = fetch(fetcher(page), "concept")
    assert result.frame.height == 300 and sector_ranking.notes(result.receipt) == []


def test_a_board_still_missing_is_said():
    result = fetch(fetcher(lambda query: body(rows(2), 3)), "concept")
    assert result.frame.height == 2
    (note,) = sector_ranking.notes(result.receipt)
    assert note.startswith("1 of 3 boards")


def test_an_undated_ranking_says_so_and_an_old_one_is_stale():
    page = lambda query: json.dumps(PAGES["industry"]).encode()  # noqa: E731
    undated = fetch(fetcher(page, anchor=b'v_pv_none_match="1";'))
    assert undated.frame["session_date"].null_count() == undated.frame["is_stale"].null_count() == 3
    assert "did not answer" in sector_ranking.notes(undated.receipt)[0]
    monday = fetch(fetcher(page), session=Session(date(2026, 12, 28), "opening_auction"))
    assert monday.frame["is_stale"].all()


@pytest.mark.parametrize(
    "answer",
    [
        b"<html>",
        b'{"code": 1619377101, "msg": "sort_type error"}',
        b'{"code": 0, "msg": "ok", "data": {"rank_list": [{"code": "x"}], "total": 1}}',
        b'{"code": 0, "msg": "ok", "data": {"rank_list": [], "total": 0}}',
    ],
)
def test_a_bad_answer_is_unavailable_not_an_empty_ranking(answer):
    with pytest.raises(RealtimeUnavailable, match="sectors"):
        fetch(fetcher(lambda query: answer))


def test_the_client_sorts_cuts_and_reuses_a_ranking():
    sent: list[str] = []
    with api.Client(False) as client:
        client._sector_fetcher = fetcher(lambda q: json.dumps(PAGES["industry"]).encode(), sent)
        first = client.sectors(top=1)
        assert first["name"].to_list() == ["非银金融"]
        worst = client.sectors_with_receipt(sort="pct_change", descending=False)
        assert worst.frame["name"][0] == "电子" and len(sent) == 2
        rising = client.sectors(where=pl.col("pct_change") > 0)
        assert set(rising["name"]) == {"非银金融", "银行"}
        for bad in ({"kind": "moon"}, {"sort": "nope"}, {"top": 0}):
            with pytest.raises(ValueError):
                client.sectors(**bad)


def test_the_package_exports_the_functions():
    assert cne.sectors is api.sectors and cne.limit_pool is api.limit_pool
    assert callable(cne.asectors) and callable(cne.alimit_pool)
