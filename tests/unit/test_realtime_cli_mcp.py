"""`cne quote` and the MCP get_quote / get_market_snapshot tools, on a fake client."""

from __future__ import annotations

import json
from datetime import date, datetime

import polars as pl
import pytest
from click.testing import CliRunner

import cnequity.realtime as realtime_pkg
from cnequity.cli import realtime_cmds
from cnequity.cli.main import cli
from cnequity.domain.market_time import SHANGHAI_TZ
from cnequity.mcp_server import realtime as mcp_realtime
from cnequity.mcp_server.tools import ToolError
from equitylake_core.realtime import (
    RealtimeReceipt,
    RealtimeResult,
    RealtimeUnavailable,
    Session,
    UnknownSymbol,
    quote_schema,
)

FRIDAY = date(2026, 12, 18)
ASKED = datetime(2026, 12, 18, 10, 0, tzinfo=SHANGHAI_TZ)


def frame(symbols: list[str], pct: list[float]) -> pl.DataFrame:
    schema = quote_schema("Asia/Shanghai")
    rows = {name: [None] * len(symbols) for name in schema}
    rows.update(
        symbol=symbols,
        name=[f"name{i}" for i in range(len(symbols))],
        last=[10.0 + i for i in range(len(symbols))],
        pct_change=pct,
        amount=[123456789.37] * len(symbols),
        volume=[1000] * len(symbols),
        bid1=[9.99] * len(symbols),
        bid_vol1=[300] * len(symbols),
        ask1=[10.01] * len(symbols),
        ask_vol1=[200] * len(symbols),
        source=["tencent"] * len(symbols),
        is_stale=[False] * len(symbols),
    )
    return pl.DataFrame(rows, schema=schema)


def result(symbols, pct, *, state="continuous", missing=None) -> RealtimeResult:
    receipt = RealtimeReceipt(
        kind="quote",
        session=Session(FRIDAY, state),
        asked_at=ASKED,
        attempts=(),
        missing=missing or {},
        precision={"amount": {"tdx_protocol": "float32"}},
    )
    return RealtimeResult(frame(symbols, pct), receipt)


class FakeClient:
    """Answers from a canned result; raises *error* when set."""

    calls: list[tuple[str, dict]] = []
    answer: RealtimeResult | None = None
    error: Exception | None = None

    def __init__(self, config=None, *, limits=None, **_):
        self.config = config
        self.limits = limits

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def _give(self, name, **kwargs):
        FakeClient.calls.append((name, kwargs))
        if FakeClient.error is not None:
            raise FakeClient.error
        assert FakeClient.answer is not None
        return FakeClient.answer

    def quote_with_receipt(self, symbols, **kwargs):
        return self._give("quote", symbols=list(symbols), **kwargs)

    def market_with_receipt(self, **kwargs):
        return self._give("market", **kwargs)


@pytest.fixture
def fake(monkeypatch):
    FakeClient.calls = []
    FakeClient.answer = result(["600519.SH", "000001.SZ"], [2.02, -0.5])
    FakeClient.error = None
    monkeypatch.setattr(realtime_pkg, "Client", FakeClient)
    monkeypatch.setattr(realtime_cmds, "_cfg", lambda path: "lake-config")
    mcp_realtime._clients.clear()
    yield FakeClient
    mcp_realtime._clients.clear()


def run(*args: str):
    return CliRunner().invoke(cli, ["quote", "--config", "cnequity.toml", *args])


def test_cli_table_names_the_session_and_rounds_amount(fake):
    out = run("600519", "茅台")
    assert out.exit_code == 0, out.output
    assert fake.calls == [
        ("quote", {"symbols": ["600519", "茅台"], "depth": False, "source": "auto"})
    ]
    assert "2026-12-18" in out.output
    assert "600519.SH" in out.output
    assert "123,456,789" in out.output
    assert ".37" not in out.output


def test_cli_says_when_the_prices_are_not_live(fake):
    fake.answer = result(
        ["600519.SH"], [2.02], state="non_trading_day", missing={"9.SH": "delisted"}
    )
    out = run("600519")
    assert out.exit_code == 0
    assert "last prices" in out.output
    assert "No quote for 9.SH: delisted" in out.output


def test_cli_sorts_and_cuts_quoted_symbols(fake):
    out = run("600519", "000001", "--sort", "pct_change", "--asc", "--top", "1", "--format", "csv")
    assert out.exit_code == 0, out.output
    lines = [line for line in out.stdout.splitlines() if line]
    assert lines[0].startswith("symbol,")
    assert len(lines) == 2 and lines[1].startswith("000001.SZ")


def test_cli_json_carries_every_column(fake):
    out = run("600519", "--format", "json")
    body = json.loads(out.stdout)
    assert body["origin"] == "realtime"
    assert body["session"]["state"] == "continuous"
    assert "bid_vol1" in body["columns"]


def test_cli_board_defaults_to_pct_change_top_30(fake):
    out = run("--board", "star")
    assert out.exit_code == 0, out.output
    name, kwargs = fake.calls[0]
    assert name == "market"
    assert kwargs["board"] == "star"
    assert kwargs["sort"] == "pct_change" and kwargs["descending"] is True
    assert kwargs["top"] == 30


def test_cli_depth_prints_the_book(fake):
    out = run("600519", "--depth")
    assert out.exit_code == 0, out.output
    assert "9.99" in out.output and "10.01" in out.output


@pytest.mark.parametrize(
    "args",
    [(), ("600519", "--board", "star"), ("--board", "star", "--watch", "3")],
)
def test_cli_refuses_bad_combinations(fake, args):
    out = run(*args)
    assert out.exit_code == 2
    assert fake.calls == []


def test_cli_reads_a_symbol_file(fake, tmp_path):
    path = tmp_path / "list.txt"
    path.write_text("600519, 000001\n300750\n", encoding="utf-8")
    out = run("--file", str(path))
    assert out.exit_code == 0, out.output
    assert fake.calls[0][1]["symbols"] == ["600519", "000001", "300750"]


def test_cli_ambiguous_name_lists_candidates(fake):
    fake.error = UnknownSymbol("平安", ("000001.SZ 平安银行", "001359.SZ 平安电工"))
    out = run("平安")
    assert out.exit_code == 1
    assert "000001.SZ 平安银行" in out.output


def test_cli_no_source_is_an_error(fake):
    fake.error = RealtimeUnavailable("all sources failed")
    out = run("600519")
    assert out.exit_code == 1
    assert "all sources failed" in out.output


def test_mcp_quote_payload(fake):
    fake.answer = result(["600519.SH"], [2.02], missing={"9.SH": "delisted"})
    body = mcp_realtime.get_quote(object(), symbols="600519, 茅台")
    assert fake.calls[0] == ("quote", {"symbols": ["600519", "茅台"], "depth": False})
    assert body["origin"] == "realtime"
    assert body["session"] == {"date": "2026-12-18", "state": "continuous", "live": True}
    assert "warning" not in body
    assert body["missing"] == {"9.SH": "delisted"}
    assert body["precision"] == {"amount": {"tdx_protocol": "float32"}}
    assert body["sources"] == ["tencent"]
    assert "bid1" not in body["columns"]
    row = dict(zip(body["columns"], body["rows"][0], strict=True))
    assert row["symbol"] == "600519.SH" and row["pct_change"] == 2.02


def test_mcp_quote_depth_and_shared_limits(fake):
    config = object()
    body = mcp_realtime.get_quote(config, symbols=["600519"], depth=True)
    mcp_realtime.get_quote(config, symbols=["000001"])
    assert "bid_vol5" in body["columns"]
    (client,) = mcp_realtime._clients.values()
    assert client.limits.max_symbols == mcp_realtime.MAX_SYMBOLS


def test_mcp_warns_when_the_session_is_not_live(fake):
    fake.answer = result(["600519.SH"], [2.02], state="closed")
    body = mcp_realtime.get_quote(object(), symbols=["600519"])
    assert body["session"]["live"] is False
    assert "not live" in body["warning"]


def test_mcp_quote_refusals(fake):
    with pytest.raises(ToolError, match="symbols is required"):
        mcp_realtime.get_quote(object(), symbols=[])
    with pytest.raises(ToolError, match="at most 80"):
        mcp_realtime.get_quote(object(), symbols=[f"{i:06d}" for i in range(81)])
    fake.error = UnknownSymbol("平安", ("000001.SZ 平安银行",))
    with pytest.raises(ToolError, match="suffix"):
        mcp_realtime.get_quote(object(), symbols=["平安"])
    fake.error = RealtimeUnavailable("down")
    with pytest.raises(ToolError, match="no realtime source"):
        mcp_realtime.get_quote(object(), symbols=["600519"])


def test_mcp_market_snapshot(fake):
    body = mcp_realtime.get_market_snapshot(object(), board="chinext", sort="amount", top=999)
    assert fake.calls[0] == (
        "market",
        {"board": "chinext", "sort": "amount", "descending": True, "top": mcp_realtime.MAX_TOP},
    )
    assert body["board"] == "chinext"
    assert body["sort"] == {"column": "amount", "descending": True}
    mcp_realtime.get_market_snapshot(object())
    assert fake.calls[1][1]["board"] == "all" and fake.calls[1][1]["top"] == 20


@pytest.mark.parametrize(
    "kwargs",
    [{"board": "hk"}, {"sort": "name"}, {"sort": "nope"}, {"top": "many"}],
)
def test_mcp_market_snapshot_refusals(fake, kwargs):
    with pytest.raises(ToolError):
        mcp_realtime.get_market_snapshot(object(), **kwargs)
    assert fake.calls == []
