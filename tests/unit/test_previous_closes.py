"""The previous closes SSE and SZSE published for a past session, from the kept boards."""

import io
import json
from datetime import date, datetime, timezone

import pandas as pd
import pytest

from cnequity.config import Config
from cnequity.datasets.daily_bars import exchange as quotes
from cnequity.sources import exchange_boards

DAY = date(2026, 12, 7)
EVENING = datetime(2026, 12, 7, 9, 30, tzinfo=timezone.utc)
TWO_DAYS_ON = datetime(2026, 12, 9, 10, 15, tzinfo=timezone.utc)


@pytest.fixture
def cfg(tmp_path):
    return Config(data_root=tmp_path / "lake", source_intervals={"exchange": 0.0})


def _sse(day, *rows):
    return json.dumps({"date": int(f"{day:%Y%m%d}"), "time": 161500, "list": rows}).encode()


def _szse(day, code, **columns):
    row = {"交易日期": day.isoformat(), "证券代码": code, "证券简称": "x", **columns}
    out = io.BytesIO()
    pd.DataFrame([row]).to_excel(out, index=False)
    return out.getvalue()


STOCK = {"前收": "9.80", "开盘": "10.00", "最高": "11.00", "最低": "9.00", "今收": "10.50"}
STOCK |= {"成交量(万股)": "1,234.00", "成交金额(万元)": "12,000.00"}
FUND = {"前收": "1.056", "今收": "1.064", "成交金额(元)": "5,000.00"}


def _keep(cfg, monkeypatch, name, body, at):
    """File *body* as board *name* of DAY, captured *at*."""

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return at.astimezone(tz)

    with monkeypatch.context() as patch:
        patch.setattr("equitylake_core.raw_store.datetime", Clock)
        archive = exchange_boards.archive_for(cfg)
        archive.put("exchange", f"{name}-{DAY}", "https://example.test/board", (), 200, body)


@pytest.fixture
def network(monkeypatch):
    """Answers by URL fragment; returns the URLs asked."""
    asked, answers = [], {}

    class Client:
        def get(self, url, **_kwargs):
            asked.append(url)
            body = next((b for part, b in answers.items() if part in url), None)
            if body is None:
                raise ConnectionError("reset")
            return type("R", (), {"status_code": 200, "content": body, "headers": {}})()

    monkeypatch.setattr(quotes, "_client", Client)
    return asked, answers


def _closes(cfg, wanted):
    frame = quotes.fetch_previous_closes(wanted, config=cfg)
    assert tuple(frame.columns) == quotes.PREVIOUS_CLOSE_COLUMNS
    return {row[0]: row[2:] for row in frame.iter_rows()}


def test_every_kept_board_is_read_and_nothing_is_asked(cfg, monkeypatch, network):
    traded = ["600519", "x", 10.0, 11.0, 9.0, 10.5, 1234, 1.0, 9.7]
    halted = ["603400", "x", 0.0, 0.0, 0.0, 54.67, 0, 0.0, 54.67]
    _keep(cfg, monkeypatch, "sse", _sse(DAY, traded, halted, traded[:8]), EVENING)
    fund = ["588000", "x", 1.0, 1.1, 0.9, 1.064, 5, 5.0, 1.056]
    _keep(cfg, monkeypatch, "sse_fund", _sse(DAY, fund), EVENING)
    _keep(cfg, monkeypatch, "szse", _szse(DAY, "000001", **STOCK), EVENING)
    _keep(cfg, monkeypatch, "szse_fund", _szse(DAY, "159915", **FUND), EVENING)

    assert _closes(cfg, {DAY: {"SH", "SZ"}}) == {
        "600519.SH": (10.0, 11.0, 9.0, 10.5, 9.7),
        "588000.SH": (1.0, 1.1, 0.9, 1.064, 1.056),
        "000001.SZ": (10.0, 11.0, 9.0, 10.5, 9.8),
        "159915.SZ": (None, None, None, 1.064, 1.056),
    }
    assert network[0] == []


def test_a_later_shanghai_session_kept_under_the_day_is_passed_over(cfg, monkeypatch, network):
    """A later run asks for the past day and SSE answers with its current one."""
    row = ["600519", "x", 10.0, 11.0, 9.0, 10.5, 1234, 1.0, 9.7]
    _keep(cfg, monkeypatch, "sse", _sse(DAY, row), EVENING)
    later = [*row[:8], 99.0]
    _keep(cfg, monkeypatch, "sse", _sse(date(2026, 12, 9), later), TWO_DAYS_ON)
    assert _closes(cfg, {DAY: {"SH"}}) == {"600519.SH": (10.0, 11.0, 9.0, 10.5, 9.7)}


def test_only_shenzhen_is_asked_for_a_day_nobody_kept(cfg, network):
    asked, answers = network
    answers["1815_stock_snapshot"] = _szse(DAY, "000001", **STOCK)
    answers["1815_stock_lf_snapshot"] = _szse(DAY, "159915", **FUND)
    found = _closes(cfg, {DAY: {"SH", "SZ"}})
    assert sorted(found) == ["000001.SZ", "159915.SZ"]
    assert len(asked) == 2 and all("szse.cn" in url for url in asked)
    # What it answered is kept, so the next day's run asks nothing.
    assert _closes(cfg, {DAY: {"SZ"}}) == found
    assert len(asked) == 2


def test_no_answer_stops_the_asking_but_not_the_kept_boards(cfg, monkeypatch, network):
    asked, _answers = network
    _keep(cfg, monkeypatch, "szse", _szse(DAY, "000001", **STOCK), EVENING)
    earlier = date(2026, 11, 23)
    assert sorted(_closes(cfg, {earlier: {"SZ"}, DAY: {"SZ"}})) == ["000001.SZ"]
    assert {url.split("txtBeginDate=")[1][:10] for url in asked} == {"2026-11-23"}
    assert len({url.split("CATALOGID=")[1].split("&")[0] for url in asked}) == 1


def test_a_disabled_exchange_source_is_not_asked(cfg, network):
    cfg.sources = {**cfg.sources, "exchange": False}
    assert _closes(cfg, {DAY: {"SZ"}}) == {}
    assert network[0] == []
