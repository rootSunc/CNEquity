"""EastMoney corporate actions: row parsing, and the report read on the core protocol."""

from __future__ import annotations

from datetime import date

import pytest

from cnequity.adapters.eastmoney.datacenter import EastMoneyDatacenterError
from cnequity.datasets.corporate_actions.eastmoney import (
    _map_action_type,
    _num,
    _parse_row,
    _parse_rows,
    fetch_corporate_actions_eastmoney,
)


def test_num_handles_bad_values():
    assert _num("1.5") == 1.5
    assert _num(None) == 0.0
    assert _num("not-a-number") == 0.0
    assert _num("nan") == 0.0
    assert _num("inf") == 0.0


def test_map_action_type_all_branches():
    assert _map_action_type({"IMPL_PLAN_PROFILE": "10配3"}) == "allotment"
    assert _map_action_type({"IMPL_PLAN_PROFILE": "10转3"}) == "transfer"
    assert _map_action_type({"IMPL_PLAN_PROFILE": "10送3"}) == "bonus"
    assert _map_action_type({"IMPL_PLAN_PROFILE": "10派1.5元(现金)"}) == "cash_dividend"
    assert _map_action_type({"IMPL_PLAN_PROFILE": "", "PRETAX_BONUS_RMB": "1.0"}) == "cash_dividend"
    assert _map_action_type({"IMPL_PLAN_PROFILE": "", "IT_RATIO": "3"}) == "transfer"
    assert _map_action_type({"IMPL_PLAN_PROFILE": "", "BONUS_RATIO": "3"}) == "bonus"
    assert _map_action_type({"IMPL_PLAN_PROFILE": ""}) is None


def test_parse_row_returns_none_when_no_ex_date():
    assert _parse_row({}) is None


def test_parse_row_returns_none_when_no_action_type():
    row = {
        "SECUCODE": "600519.SH",
        "SECURITY_CODE": "600519",
        "EX_DIVIDEND_DATE": "2024-06-28",
        "IMPL_PLAN_PROFILE": "",
    }
    assert _parse_row(row) is None


def test_parse_row_does_not_date_an_event_by_its_record_date():
    """The record date is the session before the ex-date, not a stand-in for it."""
    row = {
        "SECURITY_CODE": "000001",
        "EQUITY_RECORD_DATE": "2024-06-27 00:00:00",
        "IMPL_PLAN_PROFILE": "10送3",
        "BONUS_RATIO": "3",
    }
    assert _parse_row(row) is None

    parsed = _parse_row({**row, "EX_DIVIDEND_DATE": "2024-06-28 00:00:00"})
    assert parsed is not None
    assert parsed["ex_date"] == date(2024, 6, 28)
    assert parsed["symbol"] == "000001.SZ"
    assert parsed["bonus_ratio"] == 0.3


def test_parse_row_exchange_from_suffix_and_prefix_bands():
    bj_row = {
        "SECUCODE": "430047.BJ",
        "SECURITY_CODE": "430047",
        "EX_DIVIDEND_DATE": "2024-06-28",
        "IMPL_PLAN_PROFILE": "10派1元",
        "PRETAX_BONUS_RMB": "1",
    }
    parsed = _parse_row(bj_row)
    assert parsed["symbol"] == "430047.BJ"

    sh_by_prefix = {
        "SECURITY_CODE": "601988",
        "EX_DIVIDEND_DATE": "2024-06-28",
        "IMPL_PLAN_PROFILE": "10派1元",
        "PRETAX_BONUS_RMB": "1",
    }
    assert _parse_row(sh_by_prefix)["symbol"] == "601988.SH"


def test_parse_row_cash_dividend_divides_per_10_shares():
    row = {
        "SECURITY_CODE": "600519",
        "EX_DIVIDEND_DATE": "2024-06-28",
        "IMPL_PLAN_PROFILE": "10派245.66元",
        "PRETAX_BONUS_RMB": "245.66",
    }
    parsed = _parse_row(row)
    assert parsed["action_type"] == "cash_dividend"
    assert parsed["cash_dividend"] == pytest.approx(24.566)
    assert parsed["bonus_ratio"] == 0.0
    assert parsed["transfer_ratio"] == 0.0
    assert parsed["allotment_ratio"] is None
    assert parsed["allotment_price"] is None


def test_parse_rows_preserves_combined_cash_and_bonus_plan():
    rows = _parse_rows(
        {
            "SECUCODE": "002010.SZ",
            "SECURITY_CODE": "002010",
            "EX_DIVIDEND_DATE": "2007-06-06",
            "PRETAX_BONUS_RMB": "0.5",
            "BONUS_RATIO": "3",
            "IT_RATIO": "0",
            "BONUS_IT_RATIO": "3",
            "IMPL_PLAN_PROFILE": "10送3.00派0.50元(含税)",
        }
    )

    by_type = {row["action_type"]: row for row in rows}
    assert set(by_type) == {"cash_dividend", "bonus"}
    assert by_type["cash_dividend"]["cash_dividend"] == pytest.approx(0.05)
    assert by_type["bonus"]["bonus_ratio"] == pytest.approx(0.3)


def test_parse_rows_preserves_combined_bonus_and_transfer_plan():
    rows = _parse_rows(
        {
            "SECUCODE": "000001.SZ",
            "SECURITY_CODE": "000001",
            "EX_DIVIDEND_DATE": "2024-06-28",
            "BONUS_RATIO": "3",
            "IT_RATIO": "7",
            "BONUS_IT_RATIO": "10",
            "IMPL_PLAN_PROFILE": "10送3转7",
        }
    )

    by_type = {row["action_type"]: row for row in rows}
    assert set(by_type) == {"bonus", "transfer"}
    assert by_type["bonus"]["bonus_ratio"] == pytest.approx(0.3)
    assert by_type["transfer"]["transfer_ratio"] == pytest.approx(0.7)


def test_parse_rows_combined_ratio_does_not_emit_phantom_sibling_row():
    """Combined-field fallback must not also fire the other type's text OR.

    ``BONUS_RATIO``/``IT_RATIO`` both 0 with only ``BONUS_IT_RATIO`` populated
    resolves the whole ratio onto exactly one of bonus/transfer via the plan
    text. When that text mentions both "转" and "送" (a real combined-plan
    wording), the type that lost the split must not still emit a zero-ratio
    row just because its own keyword also appears in the same text.
    """
    rows = _parse_rows(
        {
            "SECUCODE": "000002.SZ",
            "SECURITY_CODE": "000002",
            "EX_DIVIDEND_DATE": "2024-06-28",
            "BONUS_RATIO": "0",
            "IT_RATIO": "0",
            "BONUS_IT_RATIO": "10",
            "IMPL_PLAN_PROFILE": "10送5转5",
        }
    )

    by_type = {row["action_type"]: row for row in rows}
    assert set(by_type) == {"bonus"}
    assert by_type["bonus"]["bonus_ratio"] == pytest.approx(1.0)


def test_parse_row_rejects_nonfinite_amounts():
    row = {
        "SECURITY_CODE": "600519",
        "EX_DIVIDEND_DATE": "2024-06-28",
        "IMPL_PLAN_PROFILE": "10派1元",
        "PRETAX_BONUS_RMB": "nan",
    }
    with pytest.raises(ValueError, match="PRETAX_BONUS_RMB"):
        _parse_row(row)


def test_parse_row_rejects_missing_amount_for_cash_plan():
    row = {
        "SECURITY_CODE": "600519",
        "EX_DIVIDEND_DATE": "2024-06-28",
        "IMPL_PLAN_PROFILE": "10派1元",
    }
    with pytest.raises(ValueError, match="no numeric amount"):
        _parse_row(row)


def test_parse_row_rejects_malformed_ratio():
    row = {
        "SECURITY_CODE": "600519",
        "EX_DIVIDEND_DATE": "2024-06-28",
        "IMPL_PLAN_PROFILE": "10送1",
        "BONUS_RATIO": "not-a-number",
    }
    with pytest.raises(ValueError, match="BONUS_RATIO"):
        _parse_row(row)


def test_parse_row_skips_invalid_equity_codes():
    row = {
        "SECURITY_CODE": "810001",
        "EX_DIVIDEND_DATE": "2024-06-28",
        "PRETAX_BONUS_RMB": "1",
    }
    assert _parse_row(row) is None


class _Client:
    """A datacenter answering ``pages`` (row lists) by ``pageNumber``; records URLs."""

    def __init__(self, *pages: list[dict], count: int | None = None):
        self.pages = list(pages)
        lists = [p for p in pages if isinstance(p, list)]
        self.count = count if count is not None else sum(len(p) for p in lists)
        self.urls: list[str] = []
        self.closed = False
        self.config = None

    def get(self, url):
        import json
        import re
        from types import SimpleNamespace

        self.urls.append(url)
        if self.pages and isinstance(self.pages[0], Exception):
            raise self.pages[0]
        if self.pages and self.pages[0] == "busy":
            body = {"success": False, "message": "服务器繁忙", "code": 9999}
            return SimpleNamespace(status_code=200, content=json.dumps(body).encode())
        page = int(re.search(r"pageNumber=(\d+)", url).group(1))
        if not self.pages or not self.count:
            body = {"success": False, "message": "返回数据为空", "code": 9201}
        else:
            body = {
                "success": True,
                "result": {
                    "pages": len(self.pages),
                    "count": self.count,
                    "data": self.pages[page - 1],
                },
            }
        return SimpleNamespace(status_code=200, content=json.dumps(body).encode())

    def close(self):
        self.closed = True


def _filter(url: str) -> str:
    from urllib.parse import parse_qs, urlsplit

    return parse_qs(urlsplit(url).query).get("filter", [""])[0]


def _row(code: str, ex: str, profile: str, **fields) -> dict:
    return {"SECURITY_CODE": code, "EX_DIVIDEND_DATE": ex, "IMPL_PLAN_PROFILE": profile, **fields}


def _window(start, end):
    return type(
        "Cfg",
        (),
        {"_backfill_start": start, "_backfill_end": end, "rate_limit": lambda self, s: None},
    )()


def test_a_backfill_has_no_date_predicate_and_a_page_repeat_keeps_the_last_row():
    client = _Client(
        [
            _row("600519", "2024-06-28", "10送3", BONUS_RATIO="3"),
            _row("600519", "2024-06-28", "10送5", BONUS_RATIO="5"),
            {"SECURITY_CODE": "000001", "IMPL_PLAN_PROFILE": ""},  # no ex-date, dropped
        ]
    )
    df = fetch_corporate_actions_eastmoney(date(2024, 6, 28), backfill=True, client=client)
    # No range predicate: EastMoney rejects those on date columns (code=9501);
    # the walk is bounded by stopping the newest-first paging instead.
    assert _filter(client.urls[0]) == ""
    assert "sortColumns=EX_DIVIDEND_DATE&sortTypes=-1" in client.urls[0]
    assert client.closed is False
    assert df.height == 1 and df.row(0, named=True)["bonus_ratio"] == 0.5


def test_plans_sharing_an_ex_date_add_up():
    # 301039.SZ: the 2025 annual and 2026 Q1 dividends both went ex on
    # 2026-07-06; the exchange's previous close fell by their 0.35 total.
    plans = [
        _row(
            "301039",
            "2026-07-06 00:00:00",
            profile,
            SECUCODE="301039.SZ",
            REPORT_DATE=report_date,
            PRETAX_BONUS_RMB=cash,
        )
        for report_date, cash, profile in [
            ("2025-12-31 00:00:00", 2.1, "10派2.10元(含税,扣税后1.89元)"),
            ("2026-03-31 00:00:00", 1.4, "10派1.40元(含税,扣税后1.26元)"),
        ]
    ]
    df = fetch_corporate_actions_eastmoney(date(2026, 7, 6), client=_Client([*plans, plans[0]]))
    assert df.height == 1
    assert df.row(0, named=True)["cash_dividend"] == pytest.approx(0.35)


def test_a_backfill_keeps_only_its_window():
    client = _Client(
        [
            _row("600519", "2024-07-01", "10派1", PRETAX_BONUS_RMB="1"),
            _row("600519", "2024-06-30", "10派1", PRETAX_BONUS_RMB="1"),
        ]
    )
    df = fetch_corporate_actions_eastmoney(
        date(2024, 6, 30),
        backfill=True,
        client=client,
        config=_window(date(2024, 1, 1), date(2024, 6, 30)),
    )
    assert df["ex_date"].to_list() == [date(2024, 6, 30)]


def test_a_day_is_one_equality_filter_and_an_empty_report_is_no_rows():
    client = _Client()
    df = fetch_corporate_actions_eastmoney(date(2024, 6, 28), client=client)
    assert _filter(client.urls[0]) == "(EX_DIVIDEND_DATE='2024-06-28')"
    assert df.is_empty()


def test_a_window_is_one_in_list_and_keeps_only_its_days():
    client = _Client(
        [
            _row("600000", "2026-09-22 00:00:00", "10派1", PRETAX_BONUS_RMB="1"),
            _row("600001", "2026-09-20 00:00:00", "10派1", PRETAX_BONUS_RMB="1"),
        ]
    )
    days = [date(2026, 9, 22), date(2026, 9, 23), date(2026, 9, 24)]
    out = fetch_corporate_actions_eastmoney(date(2026, 9, 24), client=client, dates=days)
    assert _filter(client.urls[0]) == (
        "(EX_DIVIDEND_DATE in ('2026-09-22','2026-09-23','2026-09-24'))"
    )
    assert out["symbol"].to_list() == ["600000.SH"] and len(client.urls) == 1


def test_a_daily_answer_with_no_row_on_the_day_is_refused():
    client = _Client([_row("600519", "2024-06-27", "10派1", PRETAX_BONUS_RMB="1")])
    with pytest.raises(EastMoneyDatacenterError, match="EX_DIVIDEND_DATE row for 2024-06-28"):
        fetch_corporate_actions_eastmoney(date(2024, 6, 28), client=client)


def test_an_owned_client_is_closed_whatever_happens(monkeypatch):
    created: list[_Client] = []

    def factory(**kwargs):
        created.append(_Client([{"SECURITY_CODE": "600519", "EX_DIVIDEND_DATE": "2024-06-28"}]))
        return created[-1]

    monkeypatch.setattr("cnequity.adapters.eastmoney.em_auth.EastMoneyClient", factory)
    fetch_corporate_actions_eastmoney(date(2024, 6, 28))
    assert created[0].closed is True
    monkeypatch.setattr(
        "cnequity.datasets.corporate_actions.eastmoney._parse_rows",
        lambda row: (_ for _ in ()).throw(RuntimeError("bad corporate action row")),
    )
    with pytest.raises(RuntimeError, match="bad corporate action row"):
        fetch_corporate_actions_eastmoney(date(2024, 6, 28))
    assert created[1].closed is True


def test_a_dead_route_fails_at_once_and_a_busy_page_after_three_tries(monkeypatch):
    import httpx

    from cnequity.sources.eastmoney_dc import RouteDown

    monkeypatch.setattr("time.sleep", lambda s: None)
    dead = _Client(httpx.ReadTimeout("timeout"))
    with pytest.raises(RouteDown):
        fetch_corporate_actions_eastmoney(date(2024, 6, 28), client=dead)
    assert len(dead.urls) == 1
    busy = _Client("busy")
    monkeypatch.setattr("cnequity.adapters.eastmoney.host_guard.trip", lambda *a, **k: None)
    with pytest.raises(EastMoneyDatacenterError, match="failed for filter"):
        fetch_corporate_actions_eastmoney(date(2024, 6, 28), client=busy)
    assert len(busy.urls) == 3


def test_a_caller_owned_client_without_config_is_paced_by_the_config():
    paced = []
    config = type("Cfg", (), {"rate_limit": lambda self, source: paced.append(source)})()
    fetch_corporate_actions_eastmoney(date(2024, 6, 28), client=_Client(), config=config)
    assert paced == ["eastmoney"]


def test_a_backfill_stops_paging_once_a_page_ends_before_the_floor():
    full = [_row("600519", "2024-06-28", "10派1", PRETAX_BONUS_RMB="1")] * 500
    old = [_row("600519", "2015-01-05", "10派1", PRETAX_BONUS_RMB="1")] * 500
    client = _Client(full, old, full, full, count=2000)
    fetch_corporate_actions_eastmoney(
        date(2024, 6, 30),
        backfill=True,
        client=client,
        config=_window(date(2016, 1, 1), date(2024, 6, 30)),
    )
    assert len(client.urls) == 2


def test_the_default_backfill_floor_is_the_first_documented_date():
    client = _Client(
        [
            _row("600519", "2015-09-29", "10派1", PRETAX_BONUS_RMB="1"),
            _row("600519", "2015-09-28", "10派1", PRETAX_BONUS_RMB="1"),
        ]
    )
    df = fetch_corporate_actions_eastmoney(
        date(2024, 6, 30), backfill=True, client=client, config=_window(None, date(2024, 6, 30))
    )
    assert df["ex_date"].to_list() == [date(2015, 9, 29)]


def test_every_page_is_archived_under_the_run(tmp_path):
    from cnequity.config import Config
    from cnequity.storage.raw_archive import RawPayloadArchive

    cfg = Config(data_root=tmp_path / "data")
    client = _Client([_row("600519", "2024-06-28", "10派1", PRETAX_BONUS_RMB="1")])
    fetch_corporate_actions_eastmoney(
        date(2024, 6, 28), client=client, config=cfg, run_id="run-em", request_scope="daily:x"
    )
    kept = RawPayloadArchive(cfg.meta_root, enabled=True).records("corporate_actions")
    assert [r.request_params["key"] for r in kept] == ["corporate_actions:2024-06-28:p1"]
    assert {r.source for r in kept} == {"eastmoney"} and {r.request_scope for r in kept} == {
        "daily:x"
    }
