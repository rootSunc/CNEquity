"""`cne quote` and the MCP get_quote / get_market_snapshot / get_intraday / get_ticks tools, on a fake client."""

from __future__ import annotations

import json
from dataclasses import replace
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
from cnequity.realtime.minutes import merge_minutes
from cnequity.realtime.price_moves import WindowNotFilled
from equitylake_core.realtime import (
    RealtimeReceipt,
    RealtimeResult,
    RealtimeUnavailable,
    Session,
    UnknownSymbol,
    intraday_schema,
    quote_schema,
    tick_schema,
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

    def intraday_with_receipt(self, symbol, *, every=1, **kwargs):
        got = self._give("intraday", symbol=symbol, every=every, **kwargs)
        return RealtimeResult(merge_minutes(got.frame, every), got.receipt)

    def ticks_with_receipt(self, symbol, **kwargs):
        return self._give("ticks", symbol=symbol, **kwargs)

    def sectors_with_receipt(self, kind, **kwargs):
        return self._give("sectors", kind=kind, **kwargs)

    def limit_pool_with_receipt(self, state, **kwargs):
        return self._give("limit_pool", state=state, **kwargs)

    def futures_intraday_with_receipt(self, symbol, **kwargs):
        return self._give("futures_intraday", symbol=symbol, **kwargs)

    def options_quote_with_receipt(self, symbols, **kwargs):
        return self._give("options_quote", symbols=list(symbols), **kwargs)

    def option_chain_with_receipt(self, underlying, expiry=None):
        return self._give("option_chain", underlying=underlying, expiry=expiry)

    def movers_with_receipt(self, window, **kwargs):
        given = self._give("movers", window=window, **kwargs)
        if window != 300 and not kwargs.get("wait"):
            raise WindowNotFilled(window, 42)
        return given

    def watch_with_receipt(self, symbols, **kwargs):
        yield self._give("watch", symbols=list(symbols), **kwargs)

    def futures_watch_with_receipt(self, symbols, **kwargs):
        yield self._give("futures_watch", symbols=list(symbols), **kwargs)

    def futures_quote_with_receipt(self, symbols, **kwargs):
        return self._give("futures_quote", symbols=list(symbols), **kwargs)

    def futures_market_with_receipt(self, **kwargs):
        return self._give("futures_market", **kwargs)


def series(kind: str, *, symbol: str = "600519.SH", state: str = "closed") -> RealtimeResult:
    """A minute line of 240 one-lot bars, or four trades, in the contract's columns."""
    zone = "Asia/Shanghai"
    if kind == "intraday":
        stamps = pl.datetime_range(
            datetime(2026, 12, 18, 9, 31), datetime(2026, 12, 18, 11, 30), "1m", eager=True
        ).append(
            pl.datetime_range(
                datetime(2026, 12, 18, 13, 1), datetime(2026, 12, 18, 15, 0), "1m", eager=True
            )
        )
        n = stamps.len()
        rows = {
            "symbol": [symbol] * n,
            "minute": stamps.dt.replace_time_zone(zone),
            "price": [10.0 + i / 100 for i in range(n)],
            "avg_price": [10.0] * n,
            "volume": [100] * n,
            "amount": [None if symbol.endswith(".BJ") else 1000.0] * n,
        }
        schema = intraday_schema(zone)
    else:
        stamps = pl.Series(
            [datetime(2026, 12, 18, 14, 56, s) for s in (50, 53, 56)]
            + [datetime(2026, 12, 18, 15, 0, 2)]
        )
        rows = {
            "symbol": [symbol] * 4,
            "time": stamps.dt.replace_time_zone(zone),
            "price": [1520.06, 1519.5, 1520.98, 1516.44],
            "volume": [1100, 1000, 300, 228300],
            "amount": [1671808.0, 1519895.0, 456115.0, 346177472.0],
            "side": ["buy", "sell", "buy", "neutral"],
        }
        schema = tick_schema(zone)
    frame = pl.DataFrame(rows).with_columns(
        session_date=pl.lit(FRIDAY), source=pl.lit("tencent"), origin=pl.lit("realtime")
    )
    frame = frame.with_columns(
        [pl.lit(None, dtype=t).alias(n) for n, t in schema.items() if n not in frame.columns]
    ).select(list(schema))
    receipt = RealtimeReceipt(
        kind=kind,
        session=Session(FRIDAY, state),
        asked_at=ASKED,
        attempts=(),
        missing={},
        precision={"volume": {"tencent": "lot"}},
    )
    return RealtimeResult(frame, receipt)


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


def test_cli_takes_a_comma_list_like_other_commands(fake):
    out = run("600519,000001", "300750")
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


def test_cli_intraday_prints_the_minute_line(fake):
    fake.answer = series("intraday")
    out = run("600519", "--intraday", "--top", "3")
    assert out.exit_code == 0, out.output
    assert fake.calls == [("intraday", {"symbol": "600519", "every": 1, "source": "auto"})]
    assert "14:58" in out.output and "15:00" in out.output and "14:57" not in out.output
    assert "600519.SH" in out.output.splitlines()[0]


def test_cli_intraday_every(fake):
    fake.answer = series("intraday")
    out = run("600519", "--intraday", "--every", "30", "--format", "csv")
    assert out.exit_code == 0, out.output
    assert fake.calls[-1][1]["every"] == 30
    assert sum(line.startswith("600519.SH,") for line in out.output.splitlines()) == 8
    assert run("600519", "--every", "5").exit_code == 2
    assert run("600519", "--intraday", "--every", "7").exit_code == 2


def test_cli_ticks_asks_for_the_latest_and_prints_seconds(fake):
    fake.answer = series("ticks")
    out = run("600519", "--ticks")
    assert out.exit_code == 0, out.output
    assert fake.calls == [("ticks", {"symbol": "600519", "last": 30, "source": "auto"})]
    assert "15:00:02" in out.output and "neutral" in out.output
    run("600519", "--ticks", "--top", "5", "--format", "csv")
    assert fake.calls[-1][1]["last"] == 5


@pytest.mark.parametrize(
    "args",
    [
        ("600519", "000001", "--ticks"),
        ("--board", "star", "--intraday"),
        ("600519", "--intraday", "--ticks"),
        ("600519", "--ticks", "--watch", "3"),
        ("600519", "--intraday", "--depth"),
    ],
)
def test_cli_series_refuses_bad_combinations(fake, args):
    out = run(*args)
    assert out.exit_code == 2
    assert fake.calls == []


def test_mcp_intraday_payload(fake):
    fake.answer = series("intraday")
    body = mcp_realtime.get_intraday(object(), symbol="茅台")
    assert fake.calls[0] == ("intraday", {"symbol": "茅台", "every": 1})
    assert body["columns"] == list(mcp_realtime.INTRADAY_COLUMNS)
    assert body["returned"] == 240 and body["every"] == 1
    assert body["rows"][0][0] == "2026-12-18T09:31:00+08:00"
    assert "not live" in body["warning"]


def test_mcp_intraday_merges_bars_within_each_half(fake):
    fake.answer = series("intraday")
    body = mcp_realtime.get_intraday(object(), symbol="600519", every=30)
    stamps = [row[0][11:16] for row in body["rows"]]
    assert stamps == ["10:00", "10:30", "11:00", "11:30", "13:30", "14:00", "14:30", "15:00"]
    row = dict(zip(body["columns"], body["rows"][0], strict=True))
    assert row["volume"] == 3000 and row["amount"] == 30000.0
    assert row["price"] == pytest.approx(10.29)


def test_mcp_intraday_keeps_a_missing_amount_missing(fake):
    fake.answer = series("intraday", symbol="920002.BJ")
    body = mcp_realtime.get_intraday(object(), symbol="920002", every=60)
    assert [row[4] for row in body["rows"]] == [None] * 4


@pytest.mark.parametrize(
    "kwargs", [{"symbol": []}, {"symbol": ["a", "b"]}, {"symbol": "a", "every": 7}]
)
def test_mcp_intraday_refusals(fake, kwargs):
    with pytest.raises(ToolError):
        mcp_realtime.get_intraday(object(), **kwargs)
    assert fake.calls == []


# --- MCP get_ticks and the cne serve endpoints ------------------------------


def test_mcp_lists_every_realtime_tool():
    from cnequity.mcp_server.catalog import HANDLERS

    for name in (
        "get_quote",
        "get_market_snapshot",
        "get_intraday",
        "get_ticks",
        "get_futures_quote",
        "get_options",
        "get_sectors",
        "get_limit_pool",
        "get_movers",
    ):
        assert HANDLERS[name] is getattr(mcp_realtime, name)


def test_mcp_ticks_payload(fake):
    fake.answer = series("ticks")
    out = mcp_realtime.get_ticks("lake-config", symbol="茅台", last=5000)
    assert out["columns"] == list(mcp_realtime.TICK_COLUMNS)
    assert out["last"] == mcp_realtime.MAX_TICKS
    assert fake.calls[-1] == ("ticks", {"symbol": "茅台", "last": mcp_realtime.MAX_TICKS})


@pytest.fixture
def served(fake, config):
    from fastapi.testclient import TestClient

    from cnequity.serve.app import create_app

    return TestClient(create_app(config), base_url="http://127.0.0.1:8787")


def test_serve_quote_and_market(served, fake):
    body = served.get("/api/realtime/quote", params={"symbols": "600519，000001"}).json()
    assert body["origin"] == "realtime" and body["returned"] == 2
    assert fake.calls[-1][1]["symbols"] == ["600519", "000001"]
    body = served.get("/api/realtime/market", params={"board": "star", "top": 5}).json()
    assert body["board"] == "star"
    assert served.get("/api/realtime/market", params={"board": "moon"}).status_code == 400


def test_serve_intraday_and_ticks(served, fake):
    fake.answer = series("intraday")
    body = served.get("/api/realtime/intraday/600519.SH", params={"every": 5}).json()
    assert body["returned"] == 48 and body["every"] == 5
    fake.answer = series("ticks")
    body = served.get("/api/realtime/ticks/600519.SH", params={"last": 3}).json()
    assert body["columns"][0] == "time" and body["last"] == 3


def test_serve_says_503_when_no_source_answers_and_400_for_a_bad_question(served, fake):
    fake.error = RealtimeUnavailable("all sources down")
    response = served.get("/api/realtime/quote", params={"symbols": "600519"})
    assert response.status_code == 503
    assert "no realtime source" in response.json()["detail"]
    with served.stream("GET", "/api/stream/realtime", params={"symbols": "600519"}) as stream:
        assert stream.status_code == 503
    fake.error = UnknownSymbol("moon")
    assert served.get("/api/realtime/quote", params={"symbols": "moon"}).status_code == 400


def test_serve_stream_ends_when_the_session_is_closed(served, fake):
    fake.answer = result(["600519.SH"], [1.0], state="closed")
    with served.stream("GET", "/api/stream/realtime", params={"symbols": "600519"}) as response:
        text = "".join(response.iter_text())
    frames = [line[6:] for line in text.splitlines() if line.startswith("data: ")]
    import json

    assert json.loads(frames[0])["returned"] == 1
    assert "event: end" in text


def test_serve_stream_sends_only_changes(served, fake, monkeypatch):
    import cnequity.serve.realtime_routes as routes

    answers = iter(
        [
            result(["600519.SH", "000001.SZ"], [1.0, 2.0]),
            result(["600519.SH", "000001.SZ"], [1.0, 2.5], state="closed"),
        ]
    )
    monkeypatch.setattr(routes, "MIN_STREAM_INTERVAL", 0.0)
    real = mcp_realtime.get_quote

    def quote(config, **kwargs):
        fake.answer = next(answers)
        return real(config, **kwargs)

    monkeypatch.setattr(routes.rt, "get_quote", quote)
    params = {"symbols": "600519,000001", "interval": 0}
    with served.stream("GET", "/api/stream/realtime", params=params) as response:
        text = "".join(response.iter_text())
    import json

    frames = [json.loads(line[6:]) for line in text.splitlines() if line.startswith("data: {")]
    assert [frame["returned"] for frame in frames[:2]] == [2, 1]
    assert frames[1]["rows"][0][0] == "000001.SZ"


# --- futures ------------------------------------------------------------------


def test_cli_sends_futures_codes_to_the_futures_quote(fake):
    fake.answer = result(["RB2705.SHF", "IF2701.CFE"], [-0.54, 0.11])
    out = run("rb2705", "IF2701", "SA705")
    assert out.exit_code == 0, out.output
    assert fake.calls[-1] == (
        "futures_quote",
        {"symbols": ["rb2705", "IF2701", "SA705"], "depth": False},
    )
    assert "turnover_rate" not in out.output  # the futures table drops it for open_interest


def test_cli_exchange_board_is_a_futures_board(fake):
    fake.answer = result(["RB2705.SHF"], [-0.54])
    out = run("--board", "shf", "--sort", "volume", "--top", "5")
    assert out.exit_code == 0, out.output
    assert fake.calls[-1] == (
        "futures_market",
        {"board": "shf", "sort": "volume", "descending": True, "top": 5, "depth": False},
    )
    out = run("--futures", "--board", "all")
    assert fake.calls[-1][0] == "futures_market" and fake.calls[-1][1]["board"] == "all"


@pytest.mark.parametrize("args", [("rb2705", "--ticks"), ("rb2705", "--source", "tencent")])
def test_cli_futures_have_no_trades(fake, args):
    out = run(*args)
    assert out.exit_code != 0 and "futures have no trades" in out.output
    assert fake.calls == []


def test_mcp_futures_quote_symbols_and_board(fake):
    fake.answer = result(["RB2705.SHF"], [-0.54])
    out = mcp_realtime.get_futures_quote("lake-config", symbols=["RB2705"])
    assert out["columns"][:3] == ["symbol", "name", "last"]
    assert "settlement" in out["units"]
    assert fake.calls[-1] == ("futures_quote", {"symbols": ["RB2705"], "depth": False})
    out = mcp_realtime.get_futures_quote("lake-config", board="CFE", top=999)
    assert out["board"] == "cfe"
    assert fake.calls[-1][1] == {"board": "cfe", "sort": "volume", "descending": True, "top": 200}


@pytest.mark.parametrize(
    "kwargs",
    [{}, {"symbols": ["RB2705"], "board": "shf"}, {"board": "shf", "sort": "name"}, {"board": "!"}],
)
def test_mcp_futures_refusals(fake, kwargs):
    with pytest.raises(ToolError):
        mcp_realtime.get_futures_quote(object(), **kwargs)
    assert fake.calls == []


def test_serve_futures(served, fake):
    fake.answer = result(["RB2705.SHF"], [-0.54])
    body = served.get("/api/realtime/futures", params={"symbols": "RB2705,IF2701"}).json()
    assert body["origin"] == "realtime"
    assert fake.calls[-1][1]["symbols"] == ["RB2705", "IF2701"]
    body = served.get("/api/realtime/futures", params={"board": "dce", "top": 3}).json()
    assert body["board"] == "dce"
    assert served.get("/api/realtime/futures").status_code == 400


# --- sectors and the limit pool ------------------------------------------------


def sectors() -> RealtimeResult:
    row = {name: None for name in mcp_realtime.SECTOR_COLUMNS}
    row |= {"code": "801780", "name": "银行", "pct_change": 0.75, "amount": 27432090000.4}
    row["est_main_net_inflow"] = -731185500.0
    receipt = replace(result([], []).receipt, warnings=("1 of 3 boards moved",))
    return RealtimeResult(pl.DataFrame([{**row, "source": "tencent"}]), receipt)


def pool() -> RealtimeResult:
    row = {name: None for name in mcp_realtime.POOL_COLUMNS}
    rows = [
        {**row, "symbol": f"60000{i}.SH", "state": state, "source": "tencent"}
        for i, state in enumerate(("up", "up", "broken"))
    ]
    return RealtimeResult(pl.DataFrame(rows), result([], []).receipt)


def test_cli_ranks_sectors_and_says_what_the_ranking_misses(fake):
    fake.answer = sectors()
    out = run("--sectors", "concept", "--asc", "--top", "5")
    assert out.exit_code == 0, out.output
    assert fake.calls == [
        ("sectors", {"kind": "concept", "sort": "pct_change", "descending": False, "top": 5})
    ]
    assert "27,432,090,000" in out.output and "银行" in out.output
    assert "1 of 3 boards moved" in out.output


def test_cli_lists_the_limit_pool(fake):
    fake.answer = pool()
    out = run("--limit-pool", "all", "--board", "main", "--sort", "symbol", "--format", "csv")
    assert out.exit_code == 0, out.output
    assert fake.calls == [("limit_pool", {"state": "all", "board": "main"})]
    assert out.stdout.splitlines()[1].startswith("600002.SH")
    assert len(run("--limit-pool", "up", "--top", "1", "--format", "csv").stdout.splitlines()) == 2


@pytest.mark.parametrize(
    "args",
    [
        ("600519", "--limit-pool", "up"),
        ("--sectors", "industry", "--limit-pool", "up"),
        ("--sectors", "industry", "--board", "star"),
        ("--limit-pool", "up", "--watch", "3"),
        ("--limit-pool", "up", "--board", "etf"),
        ("--limit-pool", "up", "--source", "sina"),
    ],
)
def test_cli_sectors_and_pool_stand_alone(fake, args):
    assert run(*args).exit_code == 2
    assert fake.calls == []


def test_mcp_sectors_and_limit_pool(fake):
    fake.answer = sectors()
    body = mcp_realtime.get_sectors(object(), kind="industry_l2", sort="amount", top=999)
    assert fake.calls[-1] == (
        "sectors",
        {"kind": "industry_l2", "sort": "amount", "descending": True, "top": 200},
    )
    assert body["kind"] == "industry_l2" and body["notes"] == ["1 of 3 boards moved"]
    fake.answer = pool()
    body = mcp_realtime.get_limit_pool(object(), state="all", top=1)
    assert fake.calls[-1] == ("limit_pool", {"state": "all", "board": "all"})
    # The cut leaves one row; the counts still cover the pool.
    assert body["returned"] == 1 and body["counts"] == {"up": 2, "broken": 1, "down": 0}
    assert mcp_realtime.get_limit_pool(object(), state="up")["counts"] == {"up": 2}


@pytest.mark.parametrize(
    ("tool", "kwargs"),
    [
        ("get_sectors", {"kind": "moon"}),
        ("get_sectors", {"sort": "leader_name"}),
        ("get_sectors", {"top": "many"}),
        ("get_limit_pool", {"state": "sealed"}),
        ("get_limit_pool", {"board": "cb"}),
    ],
)
def test_mcp_sectors_and_limit_pool_refusals(fake, tool, kwargs):
    with pytest.raises(ToolError):
        getattr(mcp_realtime, tool)(object(), **kwargs)
    assert fake.calls == []


def test_the_surfaces_offer_what_the_functions_take():
    from cnequity.realtime import price_limit_pool, sector_ranking

    kinds, states = tuple(sector_ranking.KINDS), (*price_limit_pool.STATES, "all")
    assert mcp_realtime.SECTOR_KINDS == realtime_cmds.SECTOR_CHOICES == kinds
    assert mcp_realtime.POOL_STATES == realtime_cmds.POOL_CHOICES == states
    assert mcp_realtime.POOL_BOARDS == price_limit_pool.BOARDS
    assert set(mcp_realtime.SECTOR_COLUMNS) <= set(sector_ranking.SCHEMA)
    assert set(realtime_cmds.SECTOR_COLUMNS) <= set(sector_ranking.SCHEMA)
    assert set(mcp_realtime.POOL_COLUMNS) <= set(price_limit_pool.COLUMNS)
    assert set(realtime_cmds.POOL_COLUMNS) <= set(price_limit_pool.COLUMNS)


def test_serve_sectors_and_limit_pool(served, fake):
    fake.answer = sectors()
    assert served.get("/api/realtime/sectors", params={"kind": "region"}).json()["kind"] == "region"
    assert served.get("/api/realtime/sectors", params={"kind": "moon"}).status_code == 400
    fake.answer = pool()
    body = served.get("/api/realtime/limit-pool", params={"state": "broken"}).json()
    assert body["state"] == "broken" and body["counts"] == {"broken": 1}


def movers() -> RealtimeResult:
    from cnequity.realtime.price_moves import SCHEMA

    rows = [
        {"symbol": "600001.SH", "name": "甲", "last": 10.5, "speed": 2.5, "basis": "vendor"},
        {"symbol": "600002.SH", "name": "乙", "last": 9.5, "speed": 1.5, "basis": "vendor"},
    ]
    frame = pl.DataFrame([{n: row.get(n) for n in SCHEMA} for row in rows], schema=SCHEMA)
    return RealtimeResult(frame, replace(result([], []).receipt, kind="movers", precision={}))


def test_cli_ranks_movers(fake):
    fake.answer = movers()
    out = run("--movers", "300", "--board", "star", "--asc", "--top", "5")
    assert out.exit_code == 0, out.output
    assert fake.calls == [
        (
            "movers",
            {
                "window": 300.0,
                "board": "star",
                "sort": "speed",
                "descending": False,
                "top": 5,
            },
        )
    ]
    assert "600001.SH" in out.output and "Watching" not in out.output
    waited = run("--movers", "60")
    assert "Watching the board for 42s" in waited.stderr and "600001.SH" in waited.stdout
    assert fake.calls[-1][1]["wait"] is True


@pytest.mark.parametrize(
    "args",
    [
        ("600519", "--movers", "300"),
        ("--movers", "300", "--sectors", "industry"),
        ("--movers", "300", "--board", "shf"),
        ("--movers", "5"),
        ("--board", "star", "--stream"),
        ("600519", "--stream", "--source", "tencent"),
        ("600519", "--stream", "--ticks"),
    ],
)
def test_cli_movers_and_stream_refusals(fake, args):
    assert run(*args).exit_code == 2
    assert fake.calls == []


def test_cli_follows_pushes_and_says_when_it_asks_instead(fake):
    told = result(["600519.SH"], [1.0])
    note = "not pushed (refused): asked every 3s instead"
    fake.answer = RealtimeResult(told.frame, replace(told.receipt, warnings=(note,)))
    out = run("600519", "--stream", "--format", "csv")
    assert out.exit_code == 0, out.output
    assert fake.calls[-1] == (
        "watch",
        {
            "symbols": ["600519"],
            "interval": None,
            "depth": False,
            "via": "stream",
            "source": "auto",
        },
    )
    assert note in out.stderr and "600519.SH" in out.stdout
    assert note not in run("600519", "--watch", "3", "--format", "csv").stderr
    assert fake.calls[-1][1]["via"] == "poll"
    run("rb2705", "--stream")
    assert fake.calls[-1][0] == "futures_watch"


def test_mcp_and_serve_movers(served, fake):
    from cnequity.realtime import price_moves

    fake.answer = movers()
    body = mcp_realtime.get_movers(object(), sort="amount_pace", top=999)
    assert fake.calls[-1] == (
        "movers",
        {"window": 300.0, "board": "all", "sort": "amount_pace", "descending": True, "top": 200},
    )
    assert body["window"] == 300 and body["columns"] == list(mcp_realtime.MOVER_COLUMNS)
    for wrong in ({"window": "soon"}, {"board": "moon"}, {"sort": "name"}):
        with pytest.raises(ToolError):
            mcp_realtime.get_movers(object(), **wrong)
    with pytest.raises(ToolError, match="ask again in 42s"):
        mcp_realtime.get_movers(object(), window=60)
    assert set(realtime_cmds.MOVER_COLUMNS) <= set(price_moves.SCHEMA)
    body = served.get("/api/realtime/movers", params={"board": "star"}).json()
    assert body["board"] == "star" and body["window"] == 300


# --- options and a futures contract's minute line ---------------------------


def chain() -> RealtimeResult:
    from cnequity.realtime.chains import SCHEMA

    rows: dict = {name: [None, None] for name in SCHEMA}
    rows.update(
        symbol=["LC2703C65000.GFE", "LC2703P65000.GFE"],
        expiry_date=[date(2027, 2, 15)] * 2,
        strike=[65000.0] * 2,
        option_type=["C", "P"],
        last=[20350.0, 0.0555],
        volume=[1, 8],
        iv=[0.5226, 0.4015],
        gamma=[8.44e-06, 2.2341],
        greeks_status=["ok", "ok"],
        source=["sina"] * 2,
    )
    return RealtimeResult(
        pl.DataFrame(rows, schema=SCHEMA),
        replace(result([], []).receipt, kind="option_chain", warnings=("2 of 4 strikes",)),
    )


def test_cli_shows_a_chain_with_each_price_as_it_is(fake):
    fake.answer = chain()
    out = run("--chain", "lc2703", "--sort", "volume", "--top", "1")
    assert out.exit_code == 0, out.output
    assert fake.calls[-1] == ("option_chain", {"underlying": "lc2703", "expiry": None})
    assert "LC2703P65000.GFE" in out.stdout and "LC2703C65000.GFE" not in out.stdout
    assert "expiry_date" not in out.stdout  # one series: the column says nothing
    assert "2 of 4 strikes" in out.stderr
    whole = run("--chain", "510300", "--expiry", "2701").stdout
    assert "20,350" in whole and "0.0555" in whole and "8.44e-06" in whole
    assert fake.calls[-1][1] == {"underlying": "510300", "expiry": "2701"}


def test_cli_knows_an_option_by_its_code(fake):
    fake.answer = result(["IO2701C3900.CFE", "10012880.SH"], [-19.5, -13.4])
    out = run("io2701C3900", "10012880")
    assert out.exit_code == 0, out.output
    assert fake.calls[-1] == (
        "options_quote",
        {"symbols": ["io2701C3900", "10012880"], "depth": True},
    )


@pytest.mark.parametrize(
    ("args", "said"),
    [
        (("--chain", "510300", "600519"), "options and --chain take"),
        (("--chain", "510300", "--board", "all"), "options and --chain take"),
        (("--chain", "510300", "--depth"), "best bid and ask"),
        (("io2701C3900", "--watch", "3"), "options and --chain take"),
        (("io2701C3900", "--intraday"), "options and --chain take"),
        (("510300", "--expiry", "2701"), "--expiry goes with --chain"),
    ],
)
def test_cli_refuses_what_options_do_not_have(fake, args, said):
    out = run(*args)
    assert out.exit_code != 0 and said in out.output
    assert fake.calls == []


def test_a_futures_minute_line_shows_open_interest(fake, config):
    line = series("intraday")
    fake.answer = RealtimeResult(
        line.frame.with_columns(open_interest=pl.lit(1823407), amount=None), line.receipt
    )
    out = run("rb2705", "--intraday", "--every", "15")
    assert out.exit_code == 0, out.output
    assert fake.calls[-1] == ("futures_intraday", {"symbol": "rb2705", "every": 15})
    assert "1,823,407" in out.stdout and "amount" not in out.stdout
    body = mcp_realtime.get_intraday(config, symbol="rb2705", every=15)
    assert body["columns"] == list(mcp_realtime.FUTURES_INTRADAY_COLUMNS)


def test_mcp_and_serve_answer_options(served, fake):
    fake.answer = chain()
    body = served.get("/api/realtime/options", params={"underlying": "lc2703", "top": 1}).json()
    assert (body["returned"], body["strikes_quoted"], body["underlying"]) == (1, 2, "lc2703")
    assert body["notes"] == ["2 of 4 strikes"]
    fake.answer = result(["IO2701C3900.CFE"], [-19.5])
    body = served.get("/api/realtime/options", params={"symbols": "IO2701C3900"}).json()
    assert body["returned"] == 1 and fake.calls[-1][0] == "options_quote"
    for bad in ({}, {"symbols": "IO2701C3900", "underlying": "IO"}, {"symbols": "a", "expiry": "1"},
                {"underlying": "IO", "sort": "symbol"}):  # fmt: skip
        assert served.get("/api/realtime/options", params=bad).status_code == 400, bad
