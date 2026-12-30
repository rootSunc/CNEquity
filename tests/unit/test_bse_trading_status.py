"""Beijing encodes a halt as an absence, so this adapter's job is mostly to
refuse to read one when it has not earned the right to."""

import json
from datetime import date

import polars as pl
import pytest

from cnequity.config import Config
from cnequity.datasets.instruments.bse import fetch_bse_instruments
from cnequity.datasets.trading_status.bse import fetch_trading_status_bse
from cnequity.domain.trading_status import STATUS_NORMAL, STATUS_SUSPENDED


class _Response:
    def __init__(self, text: str, status_code: int = 200):
        self.text = text
        self.content = text.encode("utf-8")
        self.status_code = status_code

    def raise_for_status(self):
        return None


class _Client:
    def __init__(self, pages: dict[int, str]):
        self.pages = pages
        self.posted: list[int] = []

    def get(self, url):
        return _Response("")

    def post(self, url, *, data):
        page = int(data["page"])
        self.posted.append(page)
        return _Response(self.pages[page])

    def close(self):
        return None


def _jsonp(rows, total: int):
    return "null(" + json.dumps([{"content": rows, "totalElements": total}]) + ")"


def _row(code: str, name: str, trade_date: str = "20260915"):
    return {"hqzqdm": code, "hqzqjc": name, "hqjsrq": trade_date}


def _config(tmp_path):
    return Config(
        data_root=tmp_path / "data", sources={"cninfo": False}, source_intervals={"bse": 0.0}
    )


def test_a_complete_board_makes_absence_a_halt_and_reads_st_from_the_name(tmp_path):
    client = _Client({0: _jsonp([_row("920023", "*ST田野"), _row("920571", "中裕科技")], total=2)})

    result = fetch_trading_status_bse(
        ["920023.BJ", "920571.BJ", "920999.BJ"],
        date(2026, 9, 15),
        client=client,
        config=_config(tmp_path),
    )

    assert result.complete is True
    rows = {r["symbol"]: r for r in result.rows.to_dicts()}
    assert rows["920571.BJ"]["is_trading"] is True
    assert rows["920571.BJ"]["status"] == STATUS_NORMAL
    assert rows["920571.BJ"]["risk_warning"] is False
    assert rows["920023.BJ"]["risk_warning"] is True
    # Off the board: halted, and its ST designation is unknown rather than clean.
    assert rows["920999.BJ"]["is_trading"] is False
    assert rows["920999.BJ"]["status"] == STATUS_SUSPENDED
    assert rows["920999.BJ"]["risk_warning"] is None


def test_an_incomplete_walk_judges_nobody_absent(tmp_path):
    """A short read looks exactly like a board full of halts.

    The walk paginates by page offset, so an under-filled page ends it cleanly
    at the right page having collected far too few rows — no error to catch,
    just a board that is quietly missing most of the exchange. Only counting
    the rows against the advertised total sees it.
    """
    client = _Client(
        {
            0: _jsonp([_row("920571", "中裕科技")], total=21),
            1: _jsonp([_row("920572", "国义招标")], total=21),
        }
    )

    result = fetch_trading_status_bse(
        ["920571.BJ", "920999.BJ"], date(2026, 9, 15), client=client, config=_config(tmp_path)
    )

    assert client.posted == [0, 1]
    assert result.complete is False
    assert result.rows["symbol"].to_list() == ["920571.BJ"]


def test_a_board_still_showing_the_previous_session_halts_nobody(tmp_path):
    """The board is a snapshot of the latest session, not of a session we name.

    Run before Beijing publishes and the walk completes perfectly over
    yesterday's rows: every row is dropped as off-session, every name in scope
    becomes "absent", and without this guard the exchange is declared suspended
    in full.
    """
    client = _Client({0: _jsonp([_row("920571", "中裕科技", trade_date="20260914")], total=1)})

    result = fetch_trading_status_bse(
        ["920571.BJ", "920999.BJ"], date(2026, 9, 15), client=client, config=_config(tmp_path)
    )

    assert result.complete is True
    assert result.listed == frozenset()
    assert result.rows.is_empty()


def test_scope_is_what_gets_judged_not_the_whole_board(tmp_path):
    """Retired Beijing codes are absent from the board for good — 241 of them
    after the 2025 renumbering — so a caller that hands this the catalogued
    universe instead of the live one would manufacture permanent halts."""
    client = _Client({0: _jsonp([_row("920571", "中裕科技")], total=1)})

    result = fetch_trading_status_bse(
        ["920571.BJ"], date(2026, 9, 15), client=client, config=_config(tmp_path)
    )

    assert result.rows.height == 1
    assert result.rows["is_trading"].to_list() == [True]


def test_instruments_come_off_the_same_board_read_with_their_names(tmp_path):
    client = _Client({0: _jsonp([_row("920038", "森合高科"), _row("920023", "*ST田野")], total=2)})

    out = fetch_bse_instruments(date(2026, 9, 15), client=client, config=_config(tmp_path))

    assert out["symbol"].to_list() == ["920023.BJ", "920038.BJ"]
    assert out["name"].to_list() == ["*ST田野", "森合高科"]
    assert out["exchange"].unique().to_list() == ["BJ"]
    # Absent from the board payload, and the compact coalesces them from prior.
    assert out["list_date"].null_count() == out.height
    assert out.schema["list_date"] == pl.Date


@pytest.mark.parametrize("payload", [_jsonp([], total=0)])
def test_an_empty_board_yields_no_instruments(tmp_path, payload):
    out = fetch_bse_instruments(
        date(2026, 9, 15), client=_Client({0: payload}), config=_config(tmp_path)
    )

    assert out.is_empty()
    assert out.columns[:3] == ["symbol", "name", "exchange"]


def test_new_listings_get_only_confirmed_same_session_dates(tmp_path, monkeypatch):
    cfg = _config(tmp_path)
    cfg.sources["cninfo"] = True
    day = date(2026, 9, 15)
    calls = []

    def calendar(config, requested):
        calls.append(requested)
        return {"920038.BJ": day, "600519.SH": day}

    monkeypatch.setattr("cnequity.datasets.instruments.bse.fetch_listing_calendar", calendar)
    client = _Client({0: _jsonp([_row("920038", "new"), _row("920023", "old")], total=2)})
    out = fetch_bse_instruments(day, client=client, config=cfg)
    assert calls == [day]
    assert dict(out.select("symbol", "list_date").iter_rows()) == {
        "920023.BJ": None,
        "920038.BJ": day,
    }


def test_unavailable_calendar_preserves_board_without_inventing_dates(tmp_path, monkeypatch):
    cfg = _config(tmp_path)
    cfg.sources["cninfo"] = True

    def unavailable(*args):
        raise ValueError("calendar has no confirmed listed group")

    monkeypatch.setattr("cnequity.datasets.instruments.bse.fetch_listing_calendar", unavailable)
    out = fetch_bse_instruments(
        date(2026, 9, 15),
        client=_Client({0: _jsonp([_row("920038", "new")], total=1)}),
        config=cfg,
    )
    assert out["symbol"].to_list() == ["920038.BJ"]
    assert out["list_date"][0] is None


def test_a_zeroed_row_on_the_board_is_a_halt(tmp_path):
    """*ST田野 was halted on 2026-12-07 and sat on the board with every quote at zero."""
    halted = {
        **_row("920023", "*ST田野", "20261207"),
        "hqjrkp": 0,
        "hqzgcj": 0,
        "hqzdcj": 0,
        "hqcjsl": 0,
        "hqzrsp": 1,
    }
    traded = {
        **_row("920425", "某某科技", "20261207"),
        "hqjrkp": 11.81,
        "hqzgcj": 11.89,
        "hqzdcj": 11.4,
        "hqcjsl": 854603,
        "hqzrsp": 11.85,
    }
    client = _Client({0: _jsonp([halted, traded], total=2)})

    result = fetch_trading_status_bse(
        ["920023.BJ", "920425.BJ"],
        date(2026, 12, 7),
        client=client,
        config=_config(tmp_path),
    )
    rows = {r["symbol"]: r for r in result.rows.iter_rows(named=True)}

    assert rows["920023.BJ"]["status"] == STATUS_SUSPENDED
    assert rows["920023.BJ"]["is_trading"] is False
    assert rows["920023.BJ"]["risk_warning"] is True
    assert rows["920425.BJ"]["status"] == STATUS_NORMAL


@pytest.mark.parametrize("other", ["920571", "", "600001", "BAD"])
def test_invalid_or_duplicate_securities_do_not_prove_a_complete_board(tmp_path, other):
    from cnequity.sources.bse import BseMarketDataError, _complete_session

    rows = [_row("920571", "中裕科技"), _row(other, "另一只")]
    day = date(2026, 9, 15)
    assert not _complete_session(rows, 2, day)
    with pytest.raises(BseMarketDataError):
        fetch_trading_status_bse(
            ["920999.BJ"], day, config=_config(tmp_path), client=_Client({0: _jsonp(rows, 2)})
        )


@pytest.mark.parametrize("other_day", ["20260914", "20260915x", "2026915"])
def test_mixed_session_never_proves_absence(tmp_path, other_day):
    rows = [_row("920571", "中裕科技"), _row("920572", "另一只", other_day)]
    result = fetch_trading_status_bse(
        ["920571.BJ", "920999.BJ"],
        date(2026, 9, 15),
        config=_config(tmp_path),
        client=_Client({0: _jsonp(rows, 2)}),
    )
    assert not result.complete
    assert result.rows["symbol"].to_list() == ["920571.BJ"]


def test_newly_seen_beijing_listing_uses_only_unambiguous_confirmed_dates(tmp_path, monkeypatch):
    from cnequity.datasets.instruments import cninfo_listings
    from cnequity.steps.reference import _fill_recent_beijing_listing_dates

    config = _config(tmp_path)
    config.sources["cninfo"] = True
    listed = date(2026, 9, 11)
    held = date(2024, 2, 1)
    frame = pl.DataFrame(
        {
            "symbol": ["920571.BJ", "920572.BJ", "920573.BJ", "920574.BJ", "600001.SH"],
            "source": ["bse"] * 4 + ["tdx_protocol"],
            "asset_type": ["stock"] * 5,
            "list_date": [None, None, held, None, None],
            "delist_date": [None] * 5,
        }
    )
    calls = []

    def calendar(config, day):
        calls.append(day)
        if day == listed:
            return dict.fromkeys(frame["symbol"], day)
        return {"920572.BJ": day, "920574.BJ": listed}

    monkeypatch.setattr(cninfo_listings, "fetch_listing_calendar", calendar)
    result = _fill_recent_beijing_listing_dates(config, frame, date(2026, 9, 15))
    assert result["list_date"].to_list() == [listed, None, held, None, None]
    assert len(calls) == 5 and calls[0] == date(2026, 9, 14)
    config.sources["cninfo"] = False
    assert _fill_recent_beijing_listing_dates(config, frame, date(2026, 9, 15)).equals(frame)
    assert len(calls) == 5


def test_a_new_lake_dates_its_beijing_stocks_in_one_request(tmp_path, monkeypatch):
    """The board names no listing date; 359 of 360 stocks of a new lake had none."""
    from cnequity.datasets.instruments import eastmoney_beijing
    from cnequity.steps.reference import _fill_beijing_listing_dates

    config = _config(tmp_path)
    config.tdx_allow_mock = False
    config.sources["eastmoney"] = True
    held = date(2024, 2, 1)
    frame = pl.DataFrame(
        {
            "symbol": ["920571.BJ", "920926.BJ", "920573.BJ", "920574.BJ", "600001.SH"],
            "source": ["bse"] * 4 + ["tdx_protocol"],
            "asset_type": ["stock"] * 5,
            "list_date": [None, None, held, None, None],
            "delist_date": [None] * 5,
        },
        schema_overrides={"list_date": pl.Date, "delist_date": pl.Date},
    )
    asked = []

    def window(report, columns, filter_expr, **_kwargs):
        asked.append(report)
        return [
            {"SECURITY_CODE": code, "SELECT_LISTING_DATE": listed}
            for code, listed in (
                ("920571", "2021-12-15 00:00:00"),
                ("870726", "2023-03-01 00:00:00"),  # the old code of 920926
                ("920573", "2020-01-01 00:00:00"),  # the lake's own date stands
                ("920574", "2022-05-05 00:00:00"),  # two dates: neither is taken
                ("920574", "2022-05-06 00:00:00"),
                ("920999", None),  # not listed yet
            )
        ]

    monkeypatch.setattr(eastmoney_beijing, "read_window", window)
    dated = _fill_beijing_listing_dates(config, frame)
    assert dated["list_date"].to_list() == [
        date(2021, 12, 15),
        date(2023, 3, 1),
        held,
        None,
        None,
    ]
    assert len(asked) == 1
    # Nothing left to date: nothing is asked.
    _fill_beijing_listing_dates(config, dated.filter(pl.col("symbol") != "920574.BJ"))
    assert len(asked) == 1

    def down(*_args, **_kwargs):
        raise RuntimeError("route down")

    monkeypatch.setattr(eastmoney_beijing, "read_window", down)
    assert _fill_beijing_listing_dates(config, frame).equals(frame)


def test_a_later_board_still_says_who_is_listed(tmp_path, monkeypatch):
    """An init on the morning of 2026-12-25, for 12-24, published no Beijing stock.

    The board was complete and every row was stamped 12-25, so the dated read
    dropped all of them and the roster came back empty.
    """
    cfg = _config(tmp_path)
    cfg.sources["cninfo"] = True
    asked = []
    monkeypatch.setattr(
        "cnequity.datasets.instruments.bse.fetch_listing_calendar",
        lambda _cfg, day: asked.append(day) or {"920038.BJ": day},
    )
    rows = [_row("920571", "中裕科技", "20261225"), _row("920038", "新股", "20261225")]
    client = _Client({0: _jsonp(rows, total=2)})

    out = fetch_bse_instruments(date(2026, 12, 24), client=client, config=cfg)

    assert client.posted == [0]  # one walk of the board, not two
    assert out["symbol"].to_list() == ["920038.BJ", "920571.BJ"]
    assert out["board_session"].unique().to_list() == [date(2026, 12, 25)]
    # A stock that lists on the board's own day is dated that day, not the run's.
    assert asked == [date(2026, 12, 25)]
    assert out["list_date"].to_list() == [date(2026, 12, 25), None]


def test_a_later_board_never_states_that_sessions_status(tmp_path):
    rows = [_row("920571", "*ST中裕", "20261225")]
    result = fetch_trading_status_bse(
        ["920571.BJ"],
        date(2026, 12, 24),
        client=_Client({0: _jsonp(rows, total=1)}),
        config=_config(tmp_path),
    )
    assert result.rows.is_empty()


def test_an_older_board_is_no_roster(tmp_path):
    """It can still list a stock that has since left."""
    rows = [_row("920571", "中裕科技", "20260914")]
    out = fetch_bse_instruments(
        date(2026, 9, 15), client=_Client({0: _jsonp(rows, total=1)}), config=_config(tmp_path)
    )
    assert out.is_empty()


def test_an_incomplete_later_board_is_not_published_as_the_roster(tmp_path):
    from cnequity.sources.bse import BseMarketDataError

    rows = [_row("920571", "中裕科技", "20261225"), _row("920572", "国义招标", "20261224x")]
    with pytest.raises(BseMarketDataError, match="incomplete"):
        fetch_bse_instruments(
            date(2026, 12, 24),
            client=_Client({0: _jsonp(rows, total=2)}),
            config=_config(tmp_path),
        )
