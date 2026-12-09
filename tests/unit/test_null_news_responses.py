"""A broken later page cannot certify a complete news window."""

from datetime import date, datetime

import httpx
import pytest

from cnequity.datasets.news_headlines import wire
from cnequity.datasets.stock_news import eastmoney as stock_news


def _client(payloads):
    class Client:
        def __init__(self, **kwargs):
            self.pages = iter(payloads)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def close(self):
            pass

        def get(self, url, **kwargs):
            return httpx.Response(200, json=next(self.pages), request=httpx.Request("GET", url))

    return Client


def _sina(monkeypatch, payloads):
    import json

    pages = iter(payloads)
    real = wire._source

    class Fetch:
        def fetch(self, request):
            return json.dumps(next(pages)).encode()

    monkeypatch.setattr(wire, "_source", lambda name, config: (Fetch(), *real(name, config)[1:]))


@pytest.mark.parametrize("feed", [None, {}, {"list": None}])
def test_null_later_page_fails_the_news_walk(monkeypatch, feed):
    first = {
        "result": {
            "data": {
                "feed": {
                    "list": [{"id": 1, "rich_text": "n", "create_time": "2026-10-09 16:00:00"}]
                }
            }
        }
    }
    _sina(monkeypatch, [first, {"result": {"data": {"feed": feed}}}])
    with pytest.raises(RuntimeError, match="feed.list is not a list"):
        wire.fetch_news_since("sina", datetime(2026, 10, 9, tzinfo=wire.CST))


@pytest.mark.parametrize("data", [None, {}, {"list": None}])
def test_stock_news_null_later_page_reports_error(data):
    first = {
        "data": {"list": [{"art_code": "n1", "title": "news", "showtime": "2026-10-09 16:00:00"}]}
    }
    result = stock_news.fetch_stock_news(
        "600519.SH",
        on_date=date(2026, 10, 9),
        limit=1,
        use_snownlp=False,
        client=_client([first, {"data": data}])(),
    )
    assert "response data" in result["error"]
    assert result["items"] == []


def test_valid_empty_news_list_is_not_a_source_error(monkeypatch):
    _sina(monkeypatch, [{"result": {"data": {"feed": {"list": []}}}}])
    frame, reached = wire.fetch_news_since("sina", datetime(2026, 10, 9, tzinfo=wire.CST))
    assert frame.is_empty()
    assert not reached
