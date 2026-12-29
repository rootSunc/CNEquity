"""Offline tests for the baostock historical valuation backfill path."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from cnequity.datasets.valuation_metrics.baostock import (
    fetch_valuation_history,
    to_baostock_symbol,
)
from cnequity.domain.datasets import get_dataset
from cnequity.domain.numeric import finite_float
from cnequity.domain.schemas import VALUATION_METRICS_SCHEMA


def test_to_baostock_symbol():
    assert to_baostock_symbol("600519.SH") == "sh.600519"
    assert to_baostock_symbol("000001.SZ") == "sz.000001"
    assert to_baostock_symbol("920819.BJ") == "bj.920819"


def test_valuation_numeric_parser_rejects_nonfinite_values():
    assert finite_float("nan") is None
    assert finite_float("inf") is None


class _FakeResultSet:
    """Mimics baostock's cursor-style result set."""

    def __init__(
        self, rows: list[list[str]], error_code: str = "0", fields: list[str] | None = None
    ):
        self.error_code = error_code
        self.error_msg = "" if error_code == "0" else "boom"
        self._rows = rows
        self._i = -1
        self.fields = fields or []

    def next(self) -> bool:
        self._i += 1
        return self._i < len(self._rows)

    def get_row_data(self) -> list[str]:
        return self._rows[self._i]


class _FakeBaostock:
    def __init__(
        self,
        per_symbol: dict[str, list[list[str]]],
        login_ok: bool = True,
        error_codes: dict[str, str] | None = None,
        profit_q4: dict[tuple[str, int], list[list[str]]] | None = None,
    ):
        self._per_symbol = per_symbol
        self._login_ok = login_ok
        self._error_codes = error_codes or {}
        self._profit_q4 = profit_q4 or {}
        self.logged_out = False
        self.logins = 0

    def login(self):
        self.logins += 1
        return _FakeResultSet([], error_code="0" if self._login_ok else "10001")

    def query_history_k_data_plus(self, code, fields, **kwargs):
        err = self._error_codes.get(code, "0")
        return _FakeResultSet(self._per_symbol.get(code, []), error_code=err)

    def query_profit_data(self, code, year, quarter):
        rows = self._profit_q4.get((code, year), []) if quarter == 4 else []
        fields = [
            "code",
            "pubDate",
            "statDate",
            "roeAvg",
            "npMargin",
            "gpMargin",
            "netProfit",
            "epsTTM",
            "MBRevenue",
            "totalShare",
            "liqaShare",
        ]
        return _FakeResultSet(rows, fields=fields)

    def logout(self):
        self.logged_out = True


def test_fetch_valuation_history_maps_market_cap():
    # fields: date,code,close,volume,turn,peTTM,pbMRQ,psTTM
    # float_mv = close * volume / (turn/100); total_mv = close * totalShare (Q4 asof)
    bs = _FakeBaostock(
        {
            "sh.600519": [
                ["malformed"],
                ["2015-12-31", "sh.600519", "199.0", "900000.0", "1.0", "12.4", "3.0", "7.9"],
                ["2016-01-04", "sh.600519", "200.0", "4000.0", "1.0", "12.5", "3.1", "8.0"],
                ["not-a-date", "sh.600519", "200.0", "4000.0", "1.0", "12.5", "3.1", "8.0"],
                [
                    "2016-01-05",
                    "sh.600519",
                    "210.0",
                    "",
                    "",
                    "12.6",
                    "",
                    "8.1",
                ],  # suspend → null mv
            ],
            "sz.000001": [
                ["2016-01-04", "sz.000001", "10.0", "50000.0", "2.0", "7.0", "0.9", "1.5"],
            ],
        },
        profit_q4={
            ("sh.600519", 2015): [
                [
                    "sh.600519",
                    "2016-03-01",
                    "2015-12-31",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "1000000000",
                    "800000000",
                ]
            ],
            ("sz.000001", 2015): [
                [
                    "sz.000001",
                    "2016-03-01",
                    "2015-12-31",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "500000000",
                    "500000000",
                ]
            ],
        },
    )
    df, failed = fetch_valuation_history(
        ["600519.SH", "000001.SZ"], date(2016, 1, 1), date(2016, 1, 5), bs=bs, sleep=lambda _: None
    )

    assert bs.logged_out is True
    assert failed == []
    assert df.height == 3
    assert set(df.columns) == set(VALUATION_METRICS_SCHEMA) - {
        "source",
        "data_version",
        "fetched_at",
    } | {"close"}

    moutai = df.filter(
        (pl.col("symbol") == "600519.SH") & (pl.col("trade_date") == date(2016, 1, 4))
    )
    assert moutai["float_mv"].item() == pytest.approx(80_000_000.0)  # 200 * 4000 / 0.01
    assert moutai["total_mv_basis"].item() == "close_x_year_end_shares_estimate"
    assert moutai["float_mv_basis"].item() == "close_x_turn_implied_shares"
    assert moutai["shares_as_of"].item() == date(2015, 12, 31)
    assert moutai["total_mv"].item() == pytest.approx(200.0 * 1_000_000_000)
    assert moutai["pe_ttm"].item() == 12.5

    suspended = df.filter(
        (pl.col("symbol") == "600519.SH") & (pl.col("trade_date") == date(2016, 1, 5))
    )
    assert suspended["float_mv"].item() is None
    assert suspended["pb"].item() is None
    # total_mv still from close × shares (close present)
    assert suspended["total_mv"].item() == pytest.approx(210.0 * 1_000_000_000)


def test_fetch_valuation_history_skips_uncovered_symbol():
    bs = _FakeBaostock(
        {"sh.600519": [["2016-01-04", "sh.600519", "200.0", "4000.0", "1.0", "12.5", "3.1", "8.0"]]}
    )
    df, failed = fetch_valuation_history(
        ["600519.SH", "999999.SH"], date(2016, 1, 1), date(2016, 1, 5), bs=bs, sleep=lambda _: None
    )
    assert df.height == 1
    assert df["symbol"].unique().to_list() == ["600519.SH"]
    assert failed == []


def test_fetch_valuation_history_dedupes_source_rows():
    row = ["2016-01-04", "sh.600519", "200.0", "4000.0", "1.0", "12.5", "3.1", "8.0"]
    bs = _FakeBaostock({"sh.600519": [row, row]})
    df, failed = fetch_valuation_history(
        ["600519.SH"], date(2016, 1, 1), date(2016, 1, 5), bs=bs, sleep=lambda _: None
    )
    assert failed == []
    assert df.height == 1


def test_fetch_valuation_history_rejects_rows_for_another_code():
    bs = _FakeBaostock(
        {"sh.600519": [["2016-01-04", "sh.000001", "200.0", "4000.0", "1.0", "12.5", "3.1", "8.0"]]}
    )
    df, failed = fetch_valuation_history(
        ["600519.SH"], date(2016, 1, 1), date(2016, 1, 5), bs=bs, sleep=lambda _: None
    )
    assert df.is_empty()
    assert failed == ["600519.SH"]
    assert bs.logins > 1


def test_fetch_valuation_history_rejects_mixed_source_identities():
    bs = _FakeBaostock(
        {
            "sh.600519": [
                ["2016-01-04", "sh.600519", "200.0", "4000.0", "1.0", "12.5", "3.1", "8.0"],
                ["2016-01-05", "sh.000001", "201.0", "4000.0", "1.0", "12.6", "3.1", "8.1"],
            ]
        }
    )
    df, failed = fetch_valuation_history(
        ["600519.SH"], date(2016, 1, 1), date(2016, 1, 5), bs=bs, sleep=lambda _: None
    )
    assert df.is_empty()
    assert failed == ["600519.SH"]


def test_fetch_valuation_history_rejects_profit_rows_for_another_code():
    bs = _FakeBaostock(
        {
            "sh.600519": [
                ["2016-01-04", "sh.600519", "200.0", "4000.0", "1.0", "12.5", "3.1", "8.0"]
            ]
        },
        profit_q4={
            ("sh.600519", 2015): [
                [
                    "sh.000001",
                    "2016-03-01",
                    "2015-12-31",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "1000000000",
                    "800000000",
                ]
            ]
        },
    )
    df, failed = fetch_valuation_history(
        ["600519.SH"], date(2016, 1, 1), date(2016, 1, 5), bs=bs, sleep=lambda _: None
    )
    assert df.is_empty()
    assert failed == ["600519.SH"]
    assert bs.logins > 1


def test_fetch_valuation_history_reports_failed_symbols_fail_loud():
    bs = _FakeBaostock(
        {
            "sh.600519": [
                ["2016-01-04", "sh.600519", "200.0", "4000.0", "1.0", "12.5", "3.1", "8.0"]
            ]
        },
        error_codes={"sz.000001": "10002"},
    )
    df, failed = fetch_valuation_history(
        ["600519.SH", "000001.SZ"], date(2016, 1, 1), date(2016, 1, 5), bs=bs, sleep=lambda _s: None
    )
    assert df.height == 1
    assert failed == ["000001.SZ"]
    assert bs.logins > 1


def test_fetch_valuation_history_fails_loud_on_login_error():
    bs = _FakeBaostock({}, login_ok=False)
    with pytest.raises(RuntimeError, match="login failed"):
        fetch_valuation_history(
            ["600519.SH"],
            date(2016, 1, 1),
            date(2016, 1, 5),
            bs=bs,
            sleep=lambda _s: None,
        )


def test_valuation_metrics_declares_backfill_source():
    spec = get_dataset("valuation_metrics")
    assert spec.fetch_semantics == "snapshot"
    assert spec.sources.backfill_source == "baostock"


def test_symbols_needing_backfill_includes_null_mv(tmp_path):
    from cnequity.config import Config
    from cnequity.steps.fundamentals import _symbols_needing_backfill

    root = tmp_path / "data"
    part = root / "curated" / "valuation_metrics" / "trade_date=2016-01-04"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["600519.SH", "000001.SZ", "000002.SZ"],
            "trade_date": [date(2016, 1, 4)] * 3,
            "pe_ttm": [12.0, 7.0, 8.0],
            "pb": [3.0, 1.0, 1.2],
            "ps_ttm": [8.0, 1.5, 1.8],
            "total_mv": [None, 1.0e10, None],
            "float_mv": [None, 1.0e10, 1.0e10],
            "source": ["baostock"] * 3,
            "data_version": ["v1"] * 3,
            "fetched_at": ["2016-01-04T00:00:00+00:00"] * 3,
        }
    ).write_parquet(part / "part-0.parquet")

    cfg = Config(data_root=root)
    todo = _symbols_needing_backfill(cfg, ["600519.SH", "000001.SZ", "000002.SZ"])
    assert "600519.SH" in todo  # null float_mv → refill
    assert "000001.SZ" not in todo  # already has float_mv (100% fill)
    assert "000002.SZ" in todo  # total_mv null → refill despite float_mv being filled


def test_symbols_needing_backfill_sparse_fill(tmp_path):
    """A single non-null day must not mark a sparse history as done (<80%)."""
    from cnequity.config import Config
    from cnequity.steps.fundamentals import _symbols_needing_backfill

    root = tmp_path / "data"
    part = root / "curated" / "valuation_metrics" / "trade_date=2016-01-04"
    part.mkdir(parents=True)
    # 1/5 days filled → 20% < 80% done threshold
    pl.DataFrame(
        {
            "symbol": ["600519.SH"] * 5,
            "trade_date": [date(2016, 1, d) for d in (4, 5, 6, 7, 8)],
            "pe_ttm": [12.0] * 5,
            "pb": [3.0] * 5,
            "ps_ttm": [8.0] * 5,
            "total_mv": [1.0e10, None, None, None, None],
            "float_mv": [1.0e10, None, None, None, None],
            "source": ["baostock"] * 5,
            "data_version": ["v1"] * 5,
            "fetched_at": ["2016-01-04T00:00:00+00:00"] * 5,
        }
    ).write_parquet(part / "part-0.parquet")

    cfg = Config(data_root=root)
    todo = _symbols_needing_backfill(cfg, ["600519.SH"])
    assert "600519.SH" in todo


def test_symbols_needing_backfill_does_not_skip_partial_window(tmp_path):
    """Dense rows from an older run must not satisfy a newer history end."""
    from cnequity.config import Config
    from cnequity.steps.fundamentals import _symbols_needing_backfill

    root = tmp_path / "data"
    part = root / "curated" / "valuation_metrics" / "trade_date=2024-06-03"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["600519.SH"] * 5,
            "trade_date": [date(2024, 5, d) for d in (27, 28, 29, 30, 31)],
            "total_mv": [1.0e10] * 5,
            "float_mv": [1.0e10] * 5,
            "source": ["baostock"] * 5,
        }
    ).write_parquet(part / "part-0.parquet")

    cfg = Config(data_root=root)
    assert _symbols_needing_backfill(cfg, ["600519.SH"], end=date(2024, 6, 3)) == ["600519.SH"]


def test_symbols_needing_backfill_accepts_history_through_window_end(tmp_path):
    from cnequity.config import Config
    from cnequity.steps.fundamentals import _symbols_needing_backfill

    root = tmp_path / "data"
    part = root / "curated" / "valuation_metrics" / "trade_date=2024-06-03"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["600519.SH"] * 5,
            "trade_date": [date(2024, 4, d) for d in (25, 26, 27, 28, 29)],
            "total_mv": [1.0e10] * 5,
            "float_mv": [1.0e10] * 5,
            "source": ["baostock"] * 5,
        }
    ).write_parquet(part / "part-0.parquet")

    cfg = Config(data_root=root)
    assert _symbols_needing_backfill(cfg, ["600519.SH"], end=date(2024, 4, 29)) == []


def test_symbols_needing_backfill_uses_delist_date_as_window_end(tmp_path):
    from cnequity.config import Config
    from cnequity.steps.fundamentals import _symbols_needing_backfill

    root = tmp_path / "data"
    instruments = root / "curated" / "instruments"
    instruments.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["600519.SH"],
            "list_date": [date(2001, 8, 27)],
            "delist_date": [date(2018, 1, 1)],
        }
    ).write_parquet(instruments / "part-0.parquet")
    part = root / "curated" / "valuation_metrics" / "trade_date=2018-01-01"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["600519.SH"] * 5,
            "trade_date": [
                date(2017, 12, 26),
                date(2017, 12, 27),
                date(2017, 12, 28),
                date(2017, 12, 29),
                date(2018, 1, 1),
            ],
            "total_mv": [1.0e10] * 5,
            "float_mv": [1.0e10] * 5,
            "source": ["baostock"] * 5,
        }
    ).write_parquet(part / "part-0.parquet")

    cfg = Config(data_root=root)
    assert _symbols_needing_backfill(cfg, ["600519.SH"], end=date(2024, 6, 3)) == []


def _bars_and_valuation(root, bars: dict, valued: dict):
    """A lake whose *bars* and *valued* sessions are given per symbol."""
    for name, sessions, extra in (
        ("daily_bars", bars, {"volume": 100, "close": 10.0}),
        ("valuation_metrics", valued, {"total_mv": 1.0e10, "float_mv": 1.0e10}),
    ):
        rows = [
            {"symbol": symbol, "trade_date": day, "source": "baostock", **extra}
            for symbol, days in sessions.items()
            for day in days
        ]
        for (month,), frame in pl.DataFrame(rows).group_by(
            pl.col("trade_date").dt.strftime("%Y-%m")
        ):
            part = root / "curated" / name / f"trade_date={month}"
            part.mkdir(parents=True)
            frame.write_parquet(part / "part-0.parquet")


def test_a_delisted_name_valued_only_from_2016_is_asked_for_the_years_before(tmp_path):
    """230 delisted names counted as done back to 2001: only the newest day was checked."""
    from cnequity.config import Config
    from cnequity.steps.fundamentals import _spans_to_ask, _symbols_needing_backfill

    early = [date(2003, 5, 6), date(2003, 5, 7)]
    late = [date(2016, 1, 4), date(2016, 1, 5)]
    root = tmp_path / "data"
    _bars_and_valuation(
        root,
        {
            "600087.SH": early + late,  # valued from 2016 only
            "600001.SH": early,  # gone before 2016, never valued
            "600519.SH": early + late,  # complete
            "601398.SH": [date(2020, 1, 2)],  # not trading in the window
        },
        {"600087.SH": late, "600519.SH": early + late},
    )
    cfg = Config(data_root=root)
    window = {"start": date(2001, 1, 1), "end": date(2016, 12, 31)}
    universe = ["600087.SH", "600001.SH", "600519.SH", "601398.SH"]

    todo = _symbols_needing_backfill(cfg, universe, **window)

    assert todo == ["600087.SH", "600001.SH"]
    assert _spans_to_ask(cfg, todo, **window) == {
        "600087.SH": (early[0], early[-1]),
        "600001.SH": (early[0], early[-1]),
    }


def test_a_market_cap_missing_only_on_suspended_days_is_not_a_gap(tmp_path):
    """55 names suspended for years were asked again on every run, whole history each."""
    from cnequity.config import Config
    from cnequity.steps.fundamentals import _spans_to_ask, _symbols_needing_backfill

    root = tmp_path / "data"
    days = [date(2016, 1, day) for day in range(4, 9)]
    _bars_and_valuation(
        root,
        {"600817.SH": days[:1], "600519.SH": days},
        {"600817.SH": days, "600519.SH": days},
    )
    part = root / "curated" / "valuation_metrics" / "trade_date=2016-01" / "part-0.parquet"
    suspended = (pl.col("symbol") == "600817.SH") & (pl.col("trade_date") > days[0])
    unpriced = (pl.col("symbol") == "600519.SH") & (pl.col("trade_date") > days[2])
    pl.read_parquet(part).with_columns(
        pl.when(suspended | unpriced).then(None).otherwise(pl.col("float_mv")).alias("float_mv")
    ).write_parquet(part)
    cfg = Config(data_root=root)
    window = {"start": date(2016, 1, 1), "end": date(2016, 1, 31)}

    # 600519 traded on the two days its market cap is missing: 40% of its sessions.
    assert _symbols_needing_backfill(cfg, ["600817.SH", "600519.SH"], **window) == ["600519.SH"]
    assert _spans_to_ask(cfg, ["600519.SH"], **window) == {"600519.SH": (days[0], days[-1])}


def test_a_span_and_held_shares_spare_the_other_years_and_queries():
    asked: list[tuple] = []

    class _Counting(_FakeBaostock):
        def query_history_k_data_plus(self, code, fields, **kwargs):
            asked.append((code, kwargs["start_date"], kwargs["end_date"]))
            return super().query_history_k_data_plus(code, fields, **kwargs)

        def query_profit_data(self, code, year, quarter):
            asked.append((code, "profit", year))
            return super().query_profit_data(code, year, quarter)

    row = ["2003-05-06", "sh.600001", "4.0", "100", "1.0", "7.0", "0.9", "1.0"]
    df, failed = fetch_valuation_history(
        ["600001.SH"],
        date(2001, 1, 1),
        date(2015, 12, 31),
        bs=_Counting({"sh.600001": [row]}),
        sleep=lambda _s: None,
        spans={"600001.SH": (date(2003, 5, 6), date(2003, 5, 7))},
        shares_held={"600001.SH"},
    )

    assert failed == []
    assert asked == [("sh.600001", "2003-05-06", "2003-05-07")]
    assert df["pb"].to_list() == [0.9]
    assert df["total_mv"].to_list() == [None]  # the caller fills it from share_structure


def test_an_explicit_start_before_2016_is_honoured(tmp_path, monkeypatch):
    from cnequity.config import Config
    from cnequity.run_scope import set_backfill
    from cnequity.steps import fundamentals

    day = date(2003, 5, 6)
    root = tmp_path / "data"
    _bars_and_valuation(root, {"600001.SH": [day]}, {"600519.SH": [date(2016, 1, 4)]})
    cfg = Config(data_root=root)
    set_backfill(cfg, start=date(2001, 1, 1), end=date(2015, 12, 31))
    monkeypatch.setattr(fundamentals, "load_symbols", lambda _cfg: ["600001.SH"])
    monkeypatch.setattr(fundamentals, "_valuation_history_end", lambda _cfg, _day: date(2026, 1, 1))
    monkeypatch.setattr(
        "cnequity.storage.repairs.valuation_orphans.purge_valuation_orphan_symbols", lambda _cfg: {}
    )

    def counts(_cfg, *, all_vintages):
        assert all_vintages
        return pl.DataFrame(
            {"symbol": ["600001.SH"], "change_date": [date(1998, 1, 22)], "total_shares": [2.0e9]}
        )

    monkeypatch.setattr("cnequity.query.share_counts.load_share_counts", counts)
    seen: dict = {}

    def fetch(batch, start, end, **kwargs):
        seen.update(start=start, end=end, **kwargs)
        return (
            pl.DataFrame(
                {
                    "symbol": batch,
                    "trade_date": [day],
                    "pb": [0.9],
                    "total_mv": [None],
                    "total_mv_basis": [None],
                    "shares_as_of": [None],
                    "close": [4.0],
                },
                schema_overrides={
                    "total_mv": pl.Float64,
                    "total_mv_basis": pl.Utf8,
                    "shares_as_of": pl.Date,
                },
            ),
            [],
        )

    monkeypatch.setattr(
        "cnequity.datasets.valuation_metrics.baostock.fetch_valuation_history", fetch
    )
    written: list[pl.DataFrame] = []
    monkeypatch.setattr(
        fundamentals,
        "write_fetched",
        lambda cfg, run, ds, df, **k: written.append(df) or {"rows_written": df.height},
    )

    fundamentals._backfill_valuation_metrics_locked(cfg, date(2026, 1, 2), "run-2001")

    assert (seen["start"], seen["end"]) == (date(2001, 1, 1), date(2015, 12, 31))
    assert seen["spans"] == {"600001.SH": (day, day)}
    assert seen["shares_held"] == {"600001.SH"}
    assert written[0]["total_mv"].to_list() == [8.0e9]
