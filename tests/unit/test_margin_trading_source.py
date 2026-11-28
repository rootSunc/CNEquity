"""margin_trading on the core source protocol: datacenter paging, retries, replay."""

from __future__ import annotations

import json
from datetime import date
from types import SimpleNamespace

import pytest

from cnequity.datasets.margin_trading import source as margin
from cnequity.domain.http_policy import SourceCoolingDown
from cnequity.orchestrator.outcomes import SourceUnavailableError
from cnequity.sources import eastmoney_dc
from equitylake_core.source import Request, Retry

DAY = date(2025, 1, 2)


def _row(code="000001.SZ", day="2025-01-02 00:00:00", **values):
    return {"SECUCODE": code, "DATE": day, **values}


def _page(rows, *, pages=1, count=None):
    result = {"pages": pages, "count": len(rows) if count is None else count, "data": rows}
    return json.dumps({"success": True, "result": result}).encode()


def _message(text):
    return json.dumps({"success": False, "message": text, "code": 9201}).encode()


class _Client:
    """Answers by page number; records the URLs asked."""

    def __init__(self, *bodies):
        self.bodies = list(bodies)
        self.urls: list[str] = []
        self.config = None
        self.closed = False

    def get(self, url):
        self.urls.append(url)
        body = self.bodies.pop(0)
        if isinstance(body, Exception):
            raise body
        return SimpleNamespace(status_code=200, content=body)

    def close(self):
        self.closed = True


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch):
    monkeypatch.setattr("equitylake_core.source.time.sleep", lambda s: None)


def test_symbols_follow_secucode_then_market_then_code():
    assert margin._symbol({"SECUCODE": "600519.SH"}) == "600519.SH"
    assert margin._symbol({"SCODE": "000001", "TRADE_MARKET": "深交所"}) == "000001.SZ"
    assert margin._symbol({"SCODE": "600000", "TRADE_MARKET": "沪市"}) == "600000.SH"
    assert margin._symbol({"SCODE": "430047", "TRADE_MARKET": "北交所"}) == "430047.BJ"
    assert margin._symbol({"SCODE": "600000"}) == "600000.SH"
    assert margin._symbol({"SCODE": "688001"}) == "688001.SH"


def test_one_request_per_day_with_the_old_query():
    request = margin.request_for(DAY)
    assert request.cells == (("2025-01-02", ""),)
    assert request.key == "margin_trading:2025-01-02:p1"
    assert "reportName=RPTA_WEB_RZRQ_GGMX" in request.url
    assert "columns=DATE,SCODE,SECUCODE,RZYE,RZMRE,RQYE,RQMCL" in request.url
    assert "&pageSize=500&pageNumber=1&filter=(DATE=%272025-01-02%27)" in request.url


def test_a_day_is_parsed_with_missing_numbers_kept_null_and_duplicates_dropped():
    client = _Client(
        _page(
            [
                _row(RZYE="", RZMRE="bad", RQYE=None, RQMCL="0"),
                _row(RZYE="", RZMRE="bad", RQYE=None, RQMCL="0"),
            ]
        )
    )
    frame = margin.fetch_margin_trading(DAY, client=client)
    assert frame.to_dicts() == [
        {
            "symbol": "000001.SZ",
            "trade_date": DAY,
            "margin_balance": None,
            "margin_buy": None,
            "short_balance": None,
            "short_sell_volume": 0.0,
        }
    ]


def test_rows_of_another_day_are_refused():
    client = _Client(_page([_row(day="2025-01-01 00:00:00", RZYE=10)]))
    with pytest.raises(SourceUnavailableError, match="no DATE row"):
        margin.fetch_margin_trading(DAY, client=client)


def test_an_empty_report_is_an_empty_day():
    assert margin.fetch_margin_trading(DAY, client=_Client(_message("返回数据为空"))).is_empty()


def test_every_page_is_read_and_a_promised_page_that_comes_back_empty_is_asked_again():
    first = [_row(f"{n:06d}.SZ", RZYE=n) for n in range(500)]
    client = _Client(
        _page(first, pages=2, count=501),
        _message("返回数据为空"),
        _message("服务器繁忙"),
        _page([_row("600000.SH", RZYE=1)], pages=2, count=501),
    )
    frame = margin.fetch_margin_trading(DAY, client=client)
    assert frame.height == 501
    assert [eastmoney_dc.page_number(Request("x", "k", u)) for u in client.urls] == [1, 2, 2, 2]


def test_a_short_middle_page_or_too_many_rows_fails_the_day():
    short = _Client(_page([_row()], pages=3, count=1001))
    with pytest.raises(SourceUnavailableError, match="page 1/3 returned 1 rows"):
        margin.fetch_margin_trading(DAY, client=short)
    over = _Client(_page([_row("1.SZ"), _row("2.SZ")], count=1))
    with pytest.raises(SourceUnavailableError, match="more than the declared 1"):
        margin.fetch_margin_trading(DAY, client=over)


def test_busy_through_every_attempt_trips_the_datacenter_breaker(monkeypatch):
    tripped = []
    monkeypatch.setattr(
        "cnequity.adapters.eastmoney.host_guard.trip",
        lambda config, url, reason: tripped.append(reason),
    )
    client = _Client(*(_message("服务器繁忙") for _ in range(3)))
    with pytest.raises(SourceUnavailableError, match="retry: busy"):
        margin.fetch_margin_trading(DAY, client=client)
    assert len(client.urls) == 3 and len(tripped) == 1


def test_throttling_opens_the_shared_cooldown_at_once(monkeypatch):
    refused = []
    monkeypatch.setattr(
        eastmoney_dc,
        "record_business_refusal",
        lambda config, source, kind: refused.append((source, kind)),
    )
    client = _Client(_message("请求过于频繁，请稍后再试"))
    with pytest.raises(SourceCoolingDown):
        margin.fetch_margin_trading(DAY, client=client)
    assert refused == [("eastmoney_dc", "rate_limited")] and len(client.urls) == 1


def test_a_dead_route_is_not_asked_again():
    import httpx

    client = _Client(httpx.ConnectError("refused"))
    with pytest.raises(eastmoney_dc.RouteDown):
        margin.fetch_margin_trading(DAY, client=client)
    assert len(client.urls) == 1


def test_the_following_rule_is_pure_on_saved_bodies():
    request = margin.request_for(DAY)
    assert eastmoney_dc.following(request, _page([_row()]), []) is None
    with pytest.raises(Retry):
        eastmoney_dc.following(request, _message("系统繁忙"), [])


def test_archived_pages_replay_to_the_same_rows(tmp_path):
    from cnequity.config import Config
    from cnequity.storage.raw_archive import verify_raw_archive

    assert not Config(data_root=tmp_path / "data").should_archive_raw("margin_trading")
    cfg = Config(data_root=tmp_path / "data", margin_trading_source="eastmoney")
    assert cfg.should_archive_raw("margin_trading")
    archive = margin.archive_for(cfg, "run-1", "daily:2025-01-02")
    first = [_row(f"{n:06d}.SZ", RZYE=n) for n in range(500)]
    client = _Client(_page(first, pages=2, count=501), _page([_row("600000.SH")], pages=2))
    fetched = margin.fetch_margin_trading(DAY, client=client, archive=archive)

    evidence = verify_raw_archive(
        cfg, "margin_trading", "run-1", source="eastmoney", request_scope="daily:2025-01-02"
    )
    assert len(evidence.observation_ids) == 2
    kept = archive.archive.records("margin_trading")
    cells = (("2025-01-02", ""),)
    pages = sorted(
        (
            (
                Request(eastmoney_dc.SOURCE, r.request_params["key"], r.url, cells=cells),
                archive.archive.read(r),
            )
            for r in kept
        ),
        key=lambda page: page[0].key,
    )
    replayed = margin.replay(pages)
    assert replayed.sort("symbol").equals(fetched.sort("symbol"))


def test_the_daily_step_archives_every_page_and_publishes_under_its_capture(tmp_path, monkeypatch):
    from tests.coverage_fakes import covered

    import cnequity.steps  # noqa: F401
    from cnequity.config import Config
    from cnequity.steps import capital as cap
    from cnequity.storage.raw_archive import RawPayloadArchive

    day = date(2024, 6, 28)
    covered(monkeypatch, "margin_trading", date(2024, 6, 27))
    cfg = Config(data_root=tmp_path / "data", margin_trading_source="eastmoney")
    cfg.staging_root.mkdir(parents=True)
    rows = [_row(f"{600000 + n}.SH", day="2024-06-28 00:00:00", RZYE=n) for n in range(300)]
    rows += [_row(f"{n:06d}.SZ", day="2024-06-28 00:00:00", RZYE=n) for n in range(1, 301)]
    bodies = [_page(rows[:500], pages=2, count=600), _page(rows[500:], pages=2, count=600)]

    class Client(_Client):
        def __init__(self, *args, **kwargs):
            super().__init__(*bodies)

    monkeypatch.setattr("cnequity.adapters.eastmoney.em_auth.EastMoneyClient", Client)
    result = cap.step_margin_trading(cfg, day, "run-archive", {})

    assert result["rows_written"] == 600
    assert len(list(cfg.staging_root.glob("margin_trading/**/*.parquet"))) == 1
    kept = RawPayloadArchive(cfg.meta_root, enabled=True).records("margin_trading")
    assert sorted(r.request_params["key"] for r in kept) == [
        "margin_trading:2024-06-28:p1",
        "margin_trading:2024-06-28:p2",
    ]
