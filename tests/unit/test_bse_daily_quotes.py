"""The BSE adapter must accept only well-formed, correctly dated quote rows."""

import json
from datetime import date

import httpx
import pytest

from cnequity.config import Config
from cnequity.datasets.daily_bars.bse import BseMarketDataError, fetch_daily_quotes
from equitylake_core.source import FetchError


class _Response:
    def __init__(self, text: str, status_code: int = 200):
        self.text = text
        self.status_code = status_code

    def raise_for_status(self):
        return None

    @property
    def content(self):
        return self.text.encode("utf-8")


class _Client:
    def __init__(self, pages: dict[int, str], redirects: int = 0, landing_code: int = 200):
        self.pages = pages
        self.redirects = redirects
        self.landing_code = landing_code
        self.landing_calls = 0
        self.posted: list[int] = []
        self.closed = False

    def get(self, url):
        self.landing_calls += 1
        return httpx.Response(self.landing_code, request=httpx.Request("GET", url))

    def post(self, url, *, data):
        page = int(data["page"])
        self.posted.append(page)
        if self.redirects:
            self.redirects -= 1
            return _Response("", status_code=307)
        return _Response(self.pages[page])

    def close(self):
        self.closed = True


def _jsonp(rows, total: int):
    return "null(" + json.dumps([{"content": rows, "totalElements": total}]) + ")"


def _row(code: str = "920571", trade_date: str = "20260821"):
    return {
        "hqzqdm": code,
        "hqjsrq": trade_date,
        "hqjrkp": "9.09",
        "hqzgcj": "9.66",
        "hqzdcj": "9.06",
        "hqzjcj": "9.60",
        "hqzrsp": "9.10",
        "hqcjsl": "33952730",
        "hqcjje": "322779288.68",
    }


def test_fetches_current_bse_quote_and_paginates(tmp_path):
    first_page = [_row(str(920571 + index)) for index in range(20)]
    client = _Client(
        {
            0: _jsonp(first_page, total=21),
            1: _jsonp([_row("920591")], total=21),
        }
    )
    cfg = Config(
        data_root=tmp_path / "data",
        sources={"bse": True},
        source_intervals={"bse": 0.0},
    )

    out = fetch_daily_quotes(date(2026, 8, 21), client=client, config=cfg)

    assert client.posted == [0, 1]
    assert out.height == 21
    assert {"920571.BJ", "920591.BJ"}.issubset(set(out["symbol"].to_list()))
    assert out.filter(out["symbol"] == "920571.BJ")["amount"].item() == pytest.approx(322779288.68)
    assert out.filter(out["symbol"] == "920571.BJ")["pre_close"].item() == 9.10


def test_rejects_other_sessions_and_malformed_payload(tmp_path):
    client = _Client({0: _jsonp([_row(trade_date="20260820")], total=1)})
    cfg = Config(data_root=tmp_path / "data", source_intervals={"bse": 0.0})
    out = fetch_daily_quotes(date(2026, 8, 21), client=client, config=cfg)

    assert out.is_empty()
    assert out.schema["amount"].is_float()

    broken = _Client({0: "null(not-json)"})
    with pytest.raises(BseMarketDataError, match="not valid JSON"):
        fetch_daily_quotes(date(2026, 8, 21), client=broken, config=cfg)


@pytest.mark.parametrize("volume", [2**53 + 1, 2**63 - 1])
def test_quote_keeps_exact_int64_volume_from_source_text(tmp_path, volume):
    row = {**_row(), "hqcjsl": str(volume)}
    client = _Client({0: _jsonp([row], total=1)})
    cfg = Config(data_root=tmp_path / "data", source_intervals={"bse": 0.0})

    out = fetch_daily_quotes(date(2026, 8, 21), client=client, config=cfg)

    assert out["volume"].to_list() == [volume]


def test_retries_a_same_endpoint_waf_redirect(tmp_path):
    from equitylake_core.rate_limit import read_state

    client = _Client({0: _jsonp([_row()], total=1)}, redirects=1)
    cfg = Config(data_root=tmp_path / "data", source_intervals={"bse": 0.0})

    out = fetch_daily_quotes(date(2026, 8, 21), client=client, config=cfg)

    assert out.height == 1
    assert client.posted == [0, 0]
    assert read_state(cfg.rate_limit_root / "events-bse.json")["retry"] == 1


def test_fails_loud_on_an_empty_page_before_advertised_total(tmp_path):
    client = _Client({0: _jsonp([], total=21)})
    cfg = Config(data_root=tmp_path / "data", source_intervals={"bse": 0.0})

    with pytest.raises(BseMarketDataError, match="advertised total"):
        fetch_daily_quotes(date(2026, 8, 21), client=client, config=cfg)


def test_landing_refusal_stops_before_quotation_api(tmp_path):
    from equitylake_core.http_policy import SourceCoolingDown

    client = _Client({}, landing_code=429)
    cfg = Config(data_root=tmp_path / "data", source_intervals={"bse": 0.0})
    with pytest.raises(FetchError, match="HTTP 429"):
        fetch_daily_quotes(date(2026, 8, 21), client=client, config=cfg)
    with pytest.raises(SourceCoolingDown):
        fetch_daily_quotes(date(2026, 8, 21), client=client, config=cfg)
    assert client.landing_calls == 1
    assert client.posted == []


def test_quotation_challenge_cools_down_before_next_request(tmp_path):
    from equitylake_core.http_policy import SourceCoolingDown

    client = _Client({0: "<html>captcha challenge</html>"})
    cfg = Config(data_root=tmp_path / "data", source_intervals={"bse": 0.0})

    with pytest.raises(BseMarketDataError):
        fetch_daily_quotes(date(2026, 8, 21), client=client, config=cfg)
    with pytest.raises(SourceCoolingDown):
        fetch_daily_quotes(date(2026, 8, 21), client=client, config=cfg)
    assert client.landing_calls == 1
    assert client.posted == [0]


def test_rejects_underfilled_or_inconsistent_board_pages(tmp_path):
    from cnequity.datasets.instruments.bse import fetch_bse_instruments

    cfg = Config(data_root=tmp_path / "data", source_intervals={"bse": 0.0})
    with pytest.raises(BseMarketDataError, match="advertised rows"):
        fetch_daily_quotes(
            date(2026, 8, 21),
            client=_Client({0: _jsonp([_row()], total=21), 1: _jsonp([_row("920572")], total=21)}),
            config=cfg,
        )
    with pytest.raises(BseMarketDataError, match="incomplete"):
        fetch_bse_instruments(
            date(2026, 8, 21),
            client=_Client({0: _jsonp([_row()], total=21), 1: _jsonp([_row("920572")], total=21)}),
            config=cfg,
        )
    with pytest.raises(BseMarketDataError, match="changed during pagination"):
        fetch_daily_quotes(
            date(2026, 8, 21),
            client=_Client({0: _jsonp([_row()], total=21), 1: _jsonp([_row("920572")], total=22)}),
            config=cfg,
        )


def test_complete_board_is_shared_by_quotes_names_and_status(tmp_path, monkeypatch):
    from cnequity.datasets.instruments.bse import fetch_bse_instruments
    from cnequity.datasets.trading_status.bse import fetch_trading_status_bse
    from cnequity.sources import bse as board

    cfg = Config(
        data_root=tmp_path / "data", sources={"cninfo": False}, source_intervals={"bse": 0.0}
    )
    clients = []

    def client():
        fake = _Client({0: _jsonp([{**_row(), "hqzqjc": "中裕科技"}], total=1)})
        clients.append(fake)
        return fake

    monkeypatch.setattr(board, "session", client)
    day = date(2026, 8, 21)
    assert fetch_daily_quotes(day, config=cfg).height == 1
    assert fetch_bse_instruments(day, config=cfg).height == 1
    assert fetch_trading_status_bse(["920571.BJ"], day, config=cfg).complete
    # One walk; the kept pages answer the other two readers.
    assert len(clients) == 1
    assert clients[0].posted == [0]
    from cnequity.diagnostics.source_limits import build_source_limits

    assert build_source_limits(cfg)["sources"]["bse"]["cache_reuse_today"]["caches"] == {
        "board_snapshot": 2
    }

    # A complete old session must not become today's board or absence proof.
    assert fetch_daily_quotes(date(2026, 8, 24), config=cfg).is_empty()
    assert len(clients) == 2


def test_a_past_session_is_replayed_only_from_its_kept_board(tmp_path, monkeypatch):
    """Backfill reads a past Beijing session from the board kept for it, never the live one."""
    from datetime import timedelta

    from cnequity.datasets.trading_status.bse import fetch_trading_status_bse
    from cnequity.sources import bse as board

    cfg = Config(data_root=tmp_path / "data", source_intervals={"bse": 0.0})
    day = date.today() - timedelta(days=2)
    halted = {
        **_row("920023", day.strftime("%Y%m%d")),
        "hqzqjc": "*ST田野",
        **{field: "0" for field in ("hqjrkp", "hqzgcj", "hqzdcj", "hqcjsl")},
    }
    monkeypatch.setattr(board, "session", lambda: _Client({0: _jsonp([halted], total=1)}))
    fetch_trading_status_bse(["920023.BJ"], day, config=cfg)  # the daily run keeps it

    def no_walk():
        raise AssertionError("a replay must not read the live board")

    monkeypatch.setattr(board, "session", no_walk)
    replayed = fetch_trading_status_bse(["920023.BJ"], day, config=cfg, replay=True)
    row = replayed.rows.row(0, named=True)
    assert (row["is_trading"], row["status"], row["risk_warning"]) == (False, "suspended", True)
    with pytest.raises(board.BseBoardNotKept):
        fetch_trading_status_bse(["920023.BJ"], day - timedelta(days=1), config=cfg, replay=True)

    from cnequity.steps.bars.gapfill import _replay_owed_beijing_halts
    from cnequity.storage import StagingWriter

    keys = (
        ("920023.BJ", day.isoformat()),
        ("830000.BJ", day.isoformat()),
        ("920023.BJ", (day - timedelta(days=1)).isoformat()),
    )
    assert _replay_owed_beijing_halts(cfg, "retry", keys) == {("920023.BJ", day)}
    files = StagingWriter(cfg.staging_root).list_run_files("trading_status", "retry")
    import polars as pl

    assert pl.read_parquet(files).select("symbol", "trade_date", "is_trading", "source").rows() == [
        ("920023.BJ", day, False, "bse")
    ]


def test_the_status_backfill_replays_beijing_boards_and_skips_days_without_one(
    tmp_path, monkeypatch
):
    import polars as pl

    from cnequity.datasets.trading_status import bse as status
    from cnequity.sources.bse import BseBoardNotKept
    from cnequity.steps import reference

    kept, missing = date(2026, 12, 7), date(2026, 12, 8)
    cfg = Config(data_root=tmp_path / "data")
    monkeypatch.setattr(reference, "list_trading_dates", lambda *_a: [kept, missing])

    def replay(symbols, day, *, config, replay):
        assert replay
        if day == missing:
            raise BseBoardNotKept(str(day))
        rows = pl.DataFrame(
            [
                {
                    "symbol": "920023.BJ",
                    "trade_date": day,
                    "is_trading": False,
                    "status": "suspended",
                    "risk_warning": True,
                }
            ]
        )
        return status.BseStatusResult(rows=rows, complete=True, listed=frozenset(symbols))

    written = []
    monkeypatch.setattr(status, "fetch_trading_status_bse", replay)
    monkeypatch.setattr(
        reference,
        "write_fetched",
        lambda _cfg, _run, dataset, frame, **kw: (
            written.append((dataset, frame, kw))
            or {"rows_read": frame.height, "rows_written": frame.height}
        ),
    )
    result = reference._replay_bse_boards(cfg, "run", ["920023.BJ"], kept, missing)
    assert result["replayed_sessions"] == 1 and result["rows_written"] == 1
    ((dataset, frame, kw),) = written
    assert dataset == "trading_status" and kw["source"] == "bse"
    assert frame["trade_date"].to_list() == [kept]

    monkeypatch.setattr(reference, "list_trading_dates", lambda *_a: [missing])
    assert reference._replay_bse_boards(cfg, "run", ["920023.BJ"], missing, missing) is None


def test_the_latest_board_lists_beijing_whatever_session_it_shows():
    """No lake on a Sunday: the board still shows Friday, and that is the listing."""
    from cnequity.datasets.trading_status.bse import latest_board_names

    rows = [{**_row("920002", "20261218"), "hqzqjc": "万达轴承"}, _row("920571", "20261217")]
    assert latest_board_names(client=_Client({0: _jsonp(rows, total=2)})) == {
        "920002.BJ": "万达轴承"
    }
    with pytest.raises(BseMarketDataError, match="incomplete"):
        latest_board_names(client=_Client({0: _jsonp(rows, total=3), 1: _jsonp([], total=3)}))
