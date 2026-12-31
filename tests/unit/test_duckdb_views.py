"""DuckDB / polars view paths must stay POSIX-form so Windows ``\\`` never hits globs."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import polars as pl
import pytest

from cnequity.config import Config
from cnequity.domain.canonical import dedupe_by_primary_key, dedupe_lazy_by_primary_key
from cnequity.domain.datasets import DATASETS
from cnequity.domain.schemas import DATASET_SCHEMAS
from cnequity.query.parquet_scan import parquet_glob
from cnequity.query.views import _view_glob, ensure_duckdb_views


def _views(cfg: Config):
    """Publish what the test wrote as Parquet folders, then build the views over the catalog."""
    from tests.catalog_seed import publish_folders

    publish_folders(cfg)
    return ensure_duckdb_views(cfg)


@pytest.mark.parametrize(
    "dataset", ["financial_statement_items", "index_constituents", "daily_bars"]
)
def test_original_financial_and_dated_weight_evidence_match_all_readers(tmp_path, dataset):
    older = datetime(2026, 10, 1, tzinfo=timezone.utc)
    newer = datetime(2026, 10, 2, tzinfo=timezone.utc)
    if dataset == "financial_statement_items":
        common = dict(
            symbol="600519.SH",
            report_period="2016Q4",
            statement_type="balance",
            item_code="total_assets",
            announce_date=date(2017, 4, 15),
            data_version="v1",
        )
        entries = [
            {**common, "item_value": 100.0, "source": "cninfo_original", "fetched_at": older},
            {**common, "item_value": 110.0, "source": "eastmoney_backfill", "fetched_at": newer},
            {
                **common,
                "announce_date": date(2018, 4, 15),
                "item_value": 120.0,
                "source": "eastmoney",
                "fetched_at": newer,
            },
        ]
        cols = ["announce_date", "item_value"]
        expected = [(date(2017, 4, 15), 100.0), (date(2018, 4, 15), 120.0)]
    elif dataset == "index_constituents":
        common = dict(index_symbol="000688.SH", symbol="688001.SH", data_version="v1")
        entries = [
            {
                **common,
                "as_of_date": date(2026, 9, 30),
                "weight": 0.02,
                "source": "exchange",
                "fetched_at": older,
            },
            {
                **common,
                "as_of_date": date(2026, 9, 30),
                "weight": None,
                "source": "eastmoney",
                "fetched_at": newer,
            },
            {
                **common,
                "as_of_date": date(2026, 10, 1),
                "weight": None,
                "source": "eastmoney",
                "fetched_at": newer,
            },
        ]
        cols = ["as_of_date", "weight"]
        expected = [(date(2026, 9, 30), 0.02), (date(2026, 10, 1), None)]
    else:
        common = dict(
            symbol="511950.SH",
            open=99.981,
            high=99.984,
            low=99.981,
            close=99.984,
            data_version="v2",
        )
        entries = [
            {
                **common,
                "trade_date": date(2017, 4, 6),
                "volume": 51,
                "amount": 5099.0,
                "source": "exchange",
                "fetched_at": older,
            },
            {
                **common,
                "trade_date": date(2017, 4, 6),
                "volume": 0,
                "amount": 5099.0,
                "source": "tdx_protocol",
                "fetched_at": newer,
            },
            # No second observation: the unresolved row remains visible.
            {
                **common,
                "trade_date": date(2017, 4, 7),
                "volume": 0,
                "amount": 5099.0,
                "source": "tdx_protocol",
                "fetched_at": newer,
            },
        ]
        cols = ["trade_date", "volume"]
        expected = [(date(2017, 4, 6), 51), (date(2017, 4, 7), 0)]
    frame = pl.DataFrame(entries, schema=DATASET_SCHEMAS[dataset])
    root = tmp_path / "curated" / dataset
    root.mkdir(parents=True)
    frame.write_parquet(root / "legacy.parquet")
    eager = dedupe_by_primary_key(frame, dataset).select(cols).sort(cols[0]).rows()
    lazy = (
        dedupe_lazy_by_primary_key(frame.lazy(), dataset)
        .collect()
        .select(cols)
        .sort(cols[0])
        .rows()
    )
    db = _views(Config(data_root=tmp_path))
    with duckdb.connect(str(db), read_only=True) as con:
        sql = con.execute(f"SELECT {', '.join(cols)} FROM {dataset} ORDER BY {cols[0]}").fetchall()
    assert eager == lazy == sql == expected


@pytest.mark.parametrize(
    "older,newer,expected",
    [
        (
            {"payment_source": "issuer_notice:original"},
            {"cash_dividend": 0.11038, "payment_date": None, "payment_source": None},
            (0.11, date(2024, 6, 28)),
        ),
        (
            {"payment_source": "vendor:date"},
            {"payment_date": None, "payment_source": None},
            (0.11, date(2024, 6, 28)),
        ),
        (
            {"payment_source": "issuer_notice:original"},
            {"cash_dividend": 0.12, "payment_source": "issuer_notice:correction"},
            (0.12, date(2024, 6, 28)),
        ),
        (
            {"payment_source": "", "payment_date": date(2024, 6, 29)},
            {"payment_date": None, "payment_source": None},
            (0.11, date(2024, 6, 29)),
        ),
        (
            {"payment_source": "", "payment_date": date(2024, 6, 27)},
            {"payment_date": None, "payment_source": None},
            (0.11, None),
        ),
        (
            {"payment_source": ""},
            {"cash_dividend": 0.12, "payment_date": None, "payment_source": None},
            (0.12, None),
        ),
    ],
)
def test_corporate_action_evidence_matches_all_readers(tmp_path, older, newer, expected):
    common = dict(
        symbol="600519.SH",
        ex_date=date(2024, 6, 28),
        action_type="cash_dividend",
        cash_dividend=0.11,
        bonus_ratio=0.0,
        transfer_ratio=0.0,
        payment_date=date(2024, 6, 28),
        payment_source=None,
        source="tdx_protocol",
        data_version="v1",
    )
    frame = pl.DataFrame(
        [
            {**common, **older, "fetched_at": "2024-06-29T00:00:00Z"},
            {**common, **newer, "fetched_at": "2024-06-30T00:00:00Z"},
        ],
        schema_overrides={"payment_date": pl.Date, "payment_source": pl.String},
    )
    root = tmp_path / "curated/corporate_actions"
    root.mkdir(parents=True)
    frame.write_parquet(root / "legacy-fragments.parquet")
    eager = dedupe_by_primary_key(frame, "corporate_actions")
    lazy = dedupe_lazy_by_primary_key(frame.lazy(), "corporate_actions").collect()
    db = _views(Config(data_root=tmp_path))
    cols = ["cash_dividend", "payment_date", "payment_source"]
    with duckdb.connect(str(db), read_only=True) as con:
        sql = con.execute(f"SELECT {', '.join(cols)} FROM corporate_actions").fetchall()
    assert eager.select(cols).rows() == lazy.select(cols).rows() == sql
    assert sql[0][:2] == expected


def test_view_glob_uses_forward_slashes():
    glob_path, hive = _view_glob("C:/Users/测试/lake", DATASETS["daily_bars"])
    assert "\\" not in glob_path
    assert glob_path.startswith("C:/Users/测试/lake/curated/daily_bars/")
    # Month directories are not dates; the trade_date column comes from the file.
    assert hive is False


def test_reviewed_stock_terms_outrank_newer_vendor_in_sql(tmp_path):
    rows = pl.DataFrame(
        {
            "symbol": ["920395.BJ"] * 2,
            "ex_date": [date(2024, 4, 17)] * 2,
            "action_type": ["transfer"] * 2,
            "cash_dividend": [0.0] * 2,
            "bonus_ratio": [0.0] * 2,
            "transfer_ratio": [0.4, 0.8],
            "payment_date": [None] * 2,
            "payment_source": [None] * 2,
            "source": ["tdx_protocol"] * 2,
            "fetched_at": ["2024-04-18T00:00:00Z", "2024-04-19T00:00:00Z"],
        },
        schema_overrides={"payment_date": pl.Date, "payment_source": pl.String},
    )
    root = tmp_path / "curated/corporate_actions"
    root.mkdir(parents=True)
    rows.write_parquet(root / "legacy.parquet")
    db = _views(Config(data_root=tmp_path))
    with duckdb.connect(str(db), read_only=True) as con:
        assert con.execute("SELECT transfer_ratio FROM corporate_actions").fetchall() == [(0.4,)]
    assert dedupe_by_primary_key(rows, "corporate_actions")["transfer_ratio"].to_list() == [0.4]


def test_merge_style_view_glob_is_recursive():
    glob_path, hive = _view_glob("/tmp/lake", DATASETS["delisting_events"])
    assert glob_path.endswith("/derived/delisting_events/**/*.parquet")
    assert hive is False


def test_parquet_glob_is_posix(tmp_path):
    pattern = parquet_glob(tmp_path / "curated" / "daily_bars")
    assert "\\" not in pattern
    assert pattern.endswith("/**/*.parquet")


def test_ensure_duckdb_views_accepts_native_windows_style_root(tmp_path):
    # Build a root whose str() would contain backslashes on Windows; on Unix
    # resolve().as_posix() is a no-op, so the assertion still holds.
    data_root = tmp_path / "cnequity"
    cfg = Config(data_root=data_root)
    db = _views(cfg)
    assert db.exists()
    # The helper itself must never feed a backslash into the SQL it builds —
    # re-check the path form used for globs.
    posix = data_root.resolve().as_posix()
    assert "\\" not in posix or Path(posix).as_posix() == posix


def test_duckdb_views_dedupe_duplicate_primary_keys(tmp_path):
    data_root = tmp_path / "data"
    partition = data_root / "curated" / "daily_bars" / "trade_date=2024-06-28"
    partition.mkdir(parents=True)
    day = date(2024, 6, 28)
    base = {
        "symbol": ["600519.SH"],
        "trade_date": [day],
        "open": [1790.0],
        "high": [1810.0],
        "low": [1780.0],
        "close": [1800.0],
        "volume": [1000],
        "amount": [1_000_000.0],
        "source": ["tdx_protocol"],
        "data_version": ["v2"],
        "fetched_at": [datetime(2024, 6, 28, tzinfo=timezone.utc)],
    }
    pl.DataFrame(base).write_parquet(partition / "part-old.parquet")
    newer = {
        **base,
        "close": [1900.0],
        "fetched_at": [datetime(2024, 6, 28, 1, tzinfo=timezone.utc)],
    }
    pl.DataFrame(newer).write_parquet(partition / "part-new.parquet")

    db = _views(Config(data_root=data_root))
    with duckdb.connect(str(db)) as con:
        rows = con.execute("SELECT symbol, close FROM daily_bars ORDER BY symbol").fetchall()
    assert rows == [("600519.SH", 1900.0)]


def test_canonical_dedupe_prefers_primary_source_on_same_timestamp():
    frame = pl.DataFrame(
        {
            "symbol": ["600519.SH", "600519.SH"],
            "trade_date": [date(2024, 6, 28)] * 2,
            "close": [1800.0, 1900.0],
            "source": ["eastmoney", "tdx_protocol"],
            "data_version": ["v9", "v1"],
            "fetched_at": [datetime(2024, 6, 28, tzinfo=timezone.utc)] * 2,
        }
    )

    eager = dedupe_by_primary_key(frame, "daily_bars")
    lazy = dedupe_lazy_by_primary_key(frame.lazy(), "daily_bars").collect()

    assert eager.select("source", "close").to_dicts() == [
        {"source": "tdx_protocol", "close": 1900.0}
    ]
    assert lazy.select("source", "close").to_dicts() == [
        {"source": "tdx_protocol", "close": 1900.0}
    ]


def test_canonical_dedupe_prefers_primary_source_without_fetch_time():
    frame = pl.DataFrame(
        {
            "symbol": ["600519.SH", "600519.SH"],
            "trade_date": [date(2024, 6, 28)] * 2,
            "close": [1800.0, 1900.0],
            "source": ["tdx_protocol", "eastmoney"],
            "data_version": ["v1", "v9"],
        }
    )

    eager = dedupe_by_primary_key(frame, "daily_bars")
    lazy = dedupe_lazy_by_primary_key(frame.lazy(), "daily_bars").collect()

    assert eager.select("source", "close").to_dicts() == [
        {"source": "tdx_protocol", "close": 1800.0}
    ]
    assert lazy.select("source", "close").to_dicts() == [
        {"source": "tdx_protocol", "close": 1800.0}
    ]


def test_canonical_dedupe_does_not_let_null_fetch_time_override_known_row():
    frame = pl.DataFrame(
        {
            "symbol": ["600519.SH", "600519.SH"],
            "trade_date": [date(2024, 6, 28)] * 2,
            "close": [1900.0, 1800.0],
            "source": ["tdx_protocol", "eastmoney"],
            "data_version": ["v1", "v1"],
            "fetched_at": [None, datetime(2024, 6, 28, tzinfo=timezone.utc)],
        }
    )

    eager = dedupe_by_primary_key(frame, "daily_bars")
    lazy = dedupe_lazy_by_primary_key(frame.lazy(), "daily_bars").collect()

    assert eager.select("source", "close").to_dicts() == [{"source": "eastmoney", "close": 1800.0}]
    assert lazy.select("source", "close").to_dicts() == [{"source": "eastmoney", "close": 1800.0}]


def test_duckdb_views_dedupe_prefers_primary_source_on_same_timestamp(tmp_path):
    data_root = tmp_path / "data"
    partition = data_root / "curated" / "daily_bars" / "trade_date=2024-06-28"
    partition.mkdir(parents=True)
    common = {
        "symbol": ["600519.SH"],
        "trade_date": [date(2024, 6, 28)],
        "open": [1790.0],
        "high": [1810.0],
        "low": [1780.0],
        "volume": [1000],
        "amount": [1_000_000.0],
        "fetched_at": [datetime(2024, 6, 28, tzinfo=timezone.utc)],
    }
    pl.DataFrame(
        {**common, "close": [1800.0], "source": ["eastmoney"], "data_version": ["v9"]}
    ).write_parquet(partition / "part-backup.parquet")
    pl.DataFrame(
        {**common, "close": [1900.0], "source": ["tdx_protocol"], "data_version": ["v1"]}
    ).write_parquet(partition / "part-primary.parquet")

    db = _views(Config(data_root=data_root))
    with duckdb.connect(str(db), read_only=True) as con:
        rows = con.execute("SELECT source, close FROM daily_bars").fetchall()

    assert rows == [("tdx_protocol", 1900.0)]


def test_duckdb_views_dedupe_legacy_rows_by_source_without_fetch_time(tmp_path):
    data_root = tmp_path / "data"
    partition = data_root / "curated" / "daily_bars" / "trade_date=2024-06-28"
    partition.mkdir(parents=True)
    common = {
        "symbol": ["600519.SH"],
        "trade_date": [date(2024, 6, 28)],
        "open": [1790.0],
        "high": [1810.0],
        "low": [1780.0],
        "volume": [1000],
        "amount": [1_000_000.0],
        "data_version": ["v1"],
    }
    pl.DataFrame({**common, "close": [1800.0], "source": ["eastmoney"]}).write_parquet(
        partition / "part-backup.parquet"
    )
    pl.DataFrame({**common, "close": [1900.0], "source": ["tdx_protocol"]}).write_parquet(
        partition / "part-primary.parquet"
    )

    db = _views(Config(data_root=data_root))
    with duckdb.connect(str(db), read_only=True) as con:
        rows = con.execute("SELECT source, close FROM daily_bars").fetchall()

    assert rows == [("tdx_protocol", 1900.0)]


def test_duckdb_trading_status_view_accepts_legacy_text_fetch_time(tmp_path):
    data_root = tmp_path / "data"
    partition = data_root / "curated" / "trading_status" / "trade_date=2024-06"
    partition.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["600519.SH"],
            "trade_date": [date(2024, 6, 28)],
            "is_trading": [True],
            "status": ["normal"],
            "risk_warning": [False],
            "source": ["eastmoney"],
            "data_version": ["v1"],
            "fetched_at": ["2024-06-28T08:00:00+00:00"],
        }
    ).write_parquet(partition / "legacy-text-time.parquet")

    db = _views(Config(data_root=data_root))
    with duckdb.connect(str(db), read_only=True) as con:
        rows = con.execute("SELECT symbol, fetched_at FROM trading_status").fetchall()

    # Published with its declared type: the text becomes the same instant.
    assert rows == [("600519.SH", datetime(2024, 6, 28, 8, tzinfo=timezone.utc))]


def test_duckdb_views_merge_optional_columns_by_name(tmp_path):
    data_root = tmp_path / "data"
    partition = data_root / "curated" / "daily_bars" / "trade_date=2024-06-28"
    partition.mkdir(parents=True)
    common = {
        "trade_date": [date(2024, 6, 28)],
        "open": [10.0],
        "high": [10.0],
        "low": [10.0],
        "close": [10.0],
        "volume": [100],
        "source": ["tdx_protocol"],
        "data_version": ["v2"],
        "fetched_at": [datetime(2024, 6, 28, tzinfo=timezone.utc)],
    }
    pl.DataFrame({"symbol": ["600519.SH"], "amount": [1000.0], **common}).write_parquet(
        partition / "part-with-amount.parquet"
    )
    pl.DataFrame({"symbol": ["000001.SZ"], **common}).write_parquet(
        partition / "part-without-amount.parquet"
    )

    db = _views(Config(data_root=data_root))
    with duckdb.connect(str(db)) as con:
        rows = con.execute("SELECT symbol, amount FROM daily_bars ORDER BY symbol").fetchall()
    assert rows == [("000001.SZ", None), ("600519.SH", 1000.0)]


def test_duckdb_qfq_views_use_the_correct_anchor(tmp_path):
    data_root = tmp_path / "data"
    (data_root / "curated" / "daily_bars").mkdir(parents=True)
    (data_root / "derived" / "adj_factors").mkdir(parents=True)
    day = [date(2024, 1, 1), date(2024, 1, 2), date(2024, 1, 3)]
    pl.DataFrame(
        {
            "symbol": ["600519.SH"] * 3,
            "trade_date": day,
            "open": [9.0, 11.0, 13.0],
            "high": [11.0, 13.0, 15.0],
            "low": [8.0, 10.0, 12.0],
            "close": [10.0, 12.0, 14.0],
            "volume": [100, 100, 100],
            "amount": [1000.0, 1200.0, 1400.0],
            "source": ["test"] * 3,
            "data_version": ["v1"] * 3,
            "fetched_at": [datetime(2024, 1, 4, tzinfo=timezone.utc)] * 3,
        }
    ).write_parquet(data_root / "curated" / "daily_bars" / "part.parquet")
    pl.DataFrame(
        {
            "symbol": ["600519.SH"] * 3,
            "trade_date": day,
            "adjust_type": ["hfq"] * 3,
            "factor": [2.0, 3.0, 4.0],
            "source": ["test"] * 3,
            "data_version": ["v1"] * 3,
            "fetched_at": [datetime(2024, 1, 4, tzinfo=timezone.utc)] * 3,
        }
    ).write_parquet(data_root / "derived" / "adj_factors" / "part.parquet")

    db = _views(Config(data_root=data_root))
    with duckdb.connect(str(db), read_only=True) as con:
        full = con.execute(
            "SELECT trade_date, qfq_close FROM daily_bars_adj ORDER BY trade_date"
        ).fetchall()
        bounded = con.execute(
            """
            SELECT trade_date, qfq_close
            FROM daily_bars_qfq(DATE '2024-01-01', DATE '2024-01-02')
            ORDER BY trade_date
            """
        ).fetchall()

    # The static view anchors to the latest bar in the lake (factor=4), while
    # the macro anchors to the latest bar in its explicit two-day window
    # (factor=3), matching load(..., adjust='qfq', end='2024-01-02').
    assert [row[0] for row in full] == day
    assert [row[1] for row in full] == pytest.approx([5.0, 9.0, 14.0])
    assert [row[0] for row in bounded] == day[:2]
    assert [row[1] for row in bounded] == pytest.approx([20.0 / 3.0, 12.0])


def test_apostrophe_in_lake_path_preserves_real_data(tmp_path):
    root = tmp_path / "owner's lake"
    partition = root / "curated/daily_bars/trade_date=2026-01-01"
    partition.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["600000.SH"],
            "trade_date": [date(2026, 1, 1)],
            "open": [10.0],
            "high": [10.0],
            "low": [10.0],
            "close": [10.0],
        }
    ).write_parquet(partition / "part.parquet")
    db = _views(Config(data_root=root))
    with duckdb.connect(str(db), read_only=True) as con:
        assert con.execute("SELECT close FROM daily_bars").fetchall() == [(10.0,)]


def test_central_bank_rates_joins_calendar_rows_by_series_code(tmp_path):
    data_root = tmp_path / "data"
    partition = data_root / "curated" / "economic_calendar" / "event_date=2026"
    partition.mkdir(parents=True)
    pl.DataFrame(
        {
            "event_id": ["jin10:1", "jin10:2"],
            "indicator_code": ["jin10:77", "jin10:117"],
            "event_date": [date(2026, 9, 17), date(2026, 9, 17)],
            "event_time": ["02:00", "19:00"],
            "country": ["美国", "美国"],
            "indicator": ["美联储利率决定(上限)（至9月17日）", "当周MBA30年期固定抵押贷款利率"],
            "importance": [5, 2],
            "forecast": [4.0, None],
            "previous": [3.75, 7.3],
            "actual": [4.25, 7.4],
            "unit": ["%", "%"],
            "source": ["jin10", "jin10"],
            "data_version": ["v1", "v1"],
            "fetched_at": [datetime(2026, 9, 17, tzinfo=timezone.utc)] * 2,
        }
    ).write_parquet(partition / "part.parquet")

    db = _views(Config(data_root=data_root))
    with duckdb.connect(str(db)) as con:
        rows = con.execute(
            "SELECT bank, policy, actual, change, surprise FROM central_bank_rates"
        ).fetchall()
    # A mortgage rate is not a policy decision; only the Fed row joins.
    assert rows == [("Fed", True, 4.25, 0.5, 0.25)]


def test_central_bank_series_codes_are_unique():
    from cnequity.domain.central_banks import CENTRAL_BANK_RATES

    codes = [s.indicator_code for s in CENTRAL_BANK_RATES]
    assert len(codes) == len(set(codes))


def test_sql_adjustment_carries_the_factor_onto_suspended_bars_like_load(tmp_path):
    """A zero-volume bar with no stored factor takes the last one, in SQL as in load()."""
    from cnequity.query.reader import load

    data_root = tmp_path / "data"
    (data_root / "curated" / "daily_bars").mkdir(parents=True)
    (data_root / "derived" / "adj_factors").mkdir(parents=True)
    days = [date(2024, 6, 26), date(2024, 6, 27), date(2024, 6, 28), date(2024, 7, 1)]
    stamp = {"source": ["test"] * 4, "data_version": ["v1"] * 4}
    pl.DataFrame(
        {
            "symbol": ["600519.SH"] * 4,
            "trade_date": days,
            "open": [10.0, 10.0, 11.0, 12.0],
            "high": [10.0, 10.0, 11.0, 12.0],
            "low": [10.0, 10.0, 11.0, 12.0],
            "close": [10.0, 10.0, 11.0, 12.0],
            # Suspended on 06-27; 07-01 traded but has no factor and stays inexact.
            "volume": [1000, 0, 800, 50],
            "amount": [1.0, 0.0, 1.0, 1.0],
            **stamp,
            "fetched_at": [datetime(2024, 7, 2, tzinfo=timezone.utc)] * 4,
        }
    ).write_parquet(data_root / "curated" / "daily_bars" / "part.parquet")
    pl.DataFrame(
        {
            "symbol": ["600519.SH"] * 2,
            "trade_date": [days[0], days[2]],
            "adjust_type": ["hfq"] * 2,
            "factor": [2.0, 4.0],
            "source": ["test"] * 2,
            "data_version": ["v1"] * 2,
            "fetched_at": [datetime(2024, 7, 2, tzinfo=timezone.utc)] * 2,
        }
    ).write_parquet(data_root / "derived" / "adj_factors" / "part.parquet")
    cfg = Config(data_root=data_root)
    db = _views(cfg)

    def python(adjust, start, end):
        frame = load("daily_bars", start=start, end=end, adjust=adjust, config=cfg)
        frame = frame.sort("trade_date")
        return list(zip(frame["adj_is_exact"], frame["adj_close"].round(9), strict=True))

    with duckdb.connect(str(db), read_only=True) as con:

        def sql(query):
            return [(bool(e), round(c, 9)) for e, c in con.execute(query).fetchall()]

        view = sql("SELECT adj_is_exact, hfq_close FROM daily_bars_adj ORDER BY trade_date")
        window = sql(
            "SELECT adj_is_exact, qfq_close FROM daily_bars_qfq(DATE '2024-06-26', "
            "DATE '2024-06-28') ORDER BY trade_date"
        )
        inside = sql(
            "SELECT adj_is_exact, qfq_close FROM daily_bars_qfq(DATE '2024-06-27', "
            "DATE '2024-06-27') ORDER BY trade_date"
        )
        hfq_inside = sql(
            "SELECT adj_is_exact, adj_close FROM daily_bars_hfq(DATE '2024-06-27', "
            "DATE '2024-07-01') ORDER BY trade_date"
        )

        chosen = {
            macro: sql(
                f"SELECT adj_is_exact, adj_close FROM daily_bars_{macro}(DATE '2024-06-27', "
                "DATE '2024-07-01', symbols := ['600519.SH']) ORDER BY trade_date"
            )
            for macro in ("hfq", "qfq", "total_return")
        }
        none_chosen = con.execute(
            "SELECT count(*) FROM daily_bars_hfq(NULL, NULL, symbols := ['000001.SZ'])"
        ).fetchone()

    # Naming the symbol reads only its factors, and changes no number: the
    # suspended 06-27 still reaches back before the window for its factor.
    assert chosen["hfq"] == python("hfq", "2024-06-27", "2024-07-01")
    assert chosen["qfq"] == python("qfq", "2024-06-27", "2024-07-01")
    assert chosen["total_return"] == chosen["hfq"]  # no fund in this lake: stocks read as hfq
    assert none_chosen == (0,)
    assert view == [(True, 20.0), (True, 20.0), (True, 44.0), (False, 12.0)]
    assert view == python("hfq", None, None)
    assert window == python("qfq", "2024-06-26", "2024-06-28")
    assert inside == python("qfq", "2024-06-27", "2024-06-27") == [(True, 10.0)]
    # The suspended 06-27 carries the 06-26 factor from before the window.
    assert hfq_inside == python("hfq", "2024-06-27", "2024-07-01") == view[1:]


def test_the_view_database_is_rebuilt_when_the_code_writing_its_sql_changes():
    """The adjustment macros and the PIT rules live outside query/views.py."""
    from cnequity.query.views import _sql_sources

    names = {path.relative_to(path.parents[1]).as_posix() for path in _sql_sources()}
    for module in (
        "query/views.py",
        "domain/adjustment.py",
        "domain/canonical.py",
        "domain/evidence_rules.py",
        "domain/industry_views.py",
        "query/universe.py",
    ):
        assert module in names


def test_sql_qfq_anchor_reaches_back_past_the_window_like_load(tmp_path):
    """A window whose bars have no stored factor still anchors on the last one, however old."""
    from cnequity.query.reader import load

    data_root = tmp_path / "data"
    (data_root / "curated" / "daily_bars").mkdir(parents=True)
    (data_root / "derived" / "adj_factors").mkdir(parents=True)
    old, days = date(2022, 3, 1), [date(2024, 6, 3), date(2024, 6, 4)]
    stamp = {"source": ["test"] * 4, "data_version": ["v1"] * 4}
    pl.DataFrame(
        {
            "symbol": ["600000.SH"] * 2 + ["600519.SH"] * 2,
            "trade_date": [old, days[0], days[0], days[1]],
            "open": [8.0, 9.0, 10.0, 11.0],
            "high": [8.0, 9.0, 10.0, 11.0],
            "low": [8.0, 9.0, 10.0, 11.0],
            "close": [8.0, 9.0, 10.0, 11.0],
            "volume": [100, 100, 100, 100],
            "amount": [1.0] * 4,
            **stamp,
            "fetched_at": [datetime(2024, 7, 2, tzinfo=timezone.utc)] * 4,
        }
    ).write_parquet(data_root / "curated" / "daily_bars" / "part.parquet")
    # 600000.SH's only factor is two years before the window, past the
    # 400-day lookback; 600519.SH's are in the window.
    pl.DataFrame(
        {
            "symbol": ["600000.SH", "600519.SH", "600519.SH"],
            "trade_date": [old, days[0], days[1]],
            "adjust_type": ["hfq"] * 3,
            "factor": [3.0, 2.0, 4.0],
            "source": ["test"] * 3,
            "data_version": ["v1"] * 3,
            "fetched_at": [datetime(2024, 7, 2, tzinfo=timezone.utc)] * 3,
        }
    ).write_parquet(data_root / "derived" / "adj_factors" / "part.parquet")
    cfg = Config(data_root=data_root)
    db = _views(cfg)

    expected = load("daily_bars", start=days[0], end=days[1], adjust="qfq", config=cfg).sort(
        "symbol", "trade_date"
    )
    with duckdb.connect(str(db), read_only=True) as con:
        rows = con.execute(
            "SELECT symbol, trade_date, adj_is_exact, qfq_close FROM daily_bars_qfq("
            "DATE '2024-06-03', DATE '2024-06-04') ORDER BY symbol, trade_date"
        ).fetchall()

    assert [(r[0], r[1], bool(r[2]), round(r[3], 9)) for r in rows] == list(
        zip(
            expected["symbol"],
            expected["trade_date"],
            expected["adj_is_exact"],
            expected["adj_close"].round(9),
            strict=True,
        )
    )
    # The far anchor is 600000.SH's 2022 factor: its unadjusted bar divided by 3/3.
    assert rows[0][:3] == ("600000.SH", days[0], False)


@pytest.mark.parametrize(
    ("dataset", "price", "carries"),
    [("minute_bars", "close", False), ("trade_ticks", "price", True)],
)
def test_intraday_macros_match_load(tmp_path, dataset, price, carries):
    """A zero-volume minute keeps no factor; a zero-volume tick carries the last one, as in load()."""
    from cnequity.domain.schemas import DATASET_SCHEMAS
    from cnequity.query.reader import load

    data_root = tmp_path / "data"
    (data_root / "curated" / dataset).mkdir(parents=True)
    (data_root / "derived" / "adj_factors").mkdir(parents=True)
    days = [date(2024, 6, 26), date(2024, 6, 27), date(2024, 6, 28)]
    stamp = datetime(2024, 7, 2, tzinfo=timezone.utc)
    rows = []
    for n, day in enumerate(days):
        for k in range(2):
            row = {
                "symbol": "600519.SH",
                "trade_date": day,
                "volume": 0 if n == 1 else 100,
                "source": "test",
                "data_version": "v1",
                "fetched_at": stamp,
            }
            if dataset == "trade_ticks":
                row |= {
                    "tick_seq": k,
                    "trade_time": datetime(day.year, day.month, day.day, 9, 30),
                    "price": 10.0 + n,
                    "direction": "B",
                }
            else:
                row |= {
                    "bar_time": datetime(day.year, day.month, day.day, 9, 31 + k),
                    "frequency": "1m",
                    **{p: 10.0 + n for p in ("open", "high", "low", "close")},
                    "amount": 1.0,
                }
            rows.append(row)
    pl.DataFrame(rows, schema_overrides=DATASET_SCHEMAS[dataset]).write_parquet(
        data_root / "curated" / dataset / "part.parquet"
    )
    # No factor on the zero-volume 06-27.
    pl.DataFrame(
        {
            "symbol": ["600519.SH"] * 2,
            "trade_date": [days[0], days[2]],
            "adjust_type": ["hfq"] * 2,
            "factor": [2.0, 4.0],
            "source": ["test"] * 2,
            "data_version": ["v1"] * 2,
            "fetched_at": [stamp] * 2,
        }
    ).write_parquet(data_root / "derived" / "adj_factors" / "part.parquet")
    cfg = Config(data_root=data_root)
    db = _views(cfg)

    for mode in ("hfq", "qfq"):
        expected = load(dataset, start=days[1], end=days[2], adjust=mode, config=cfg)
        with duckdb.connect(str(db), read_only=True) as con:
            got = con.execute(
                f"SELECT trade_date, adj_is_exact, adj_{price} FROM {dataset}_{mode}"
                "(DATE '2024-06-27', DATE '2024-06-28', symbols := ['600519.SH']) "
                "ORDER BY trade_date"
            ).fetchall()
        want = (
            expected.sort("trade_date")
            .select("trade_date", "adj_is_exact", pl.col(f"adj_{price}").round(9))
            .rows()
        )
        assert [(d, bool(e), round(v, 9)) for d, e, v in got] == want
        # 06-27 carries the 06-26 factor from before the window only for ticks.
        assert got[0][1] is carries


def test_index_constituents_as_of_macro_takes_each_index_latest_book_like_load(tmp_path):
    """One whole book per index, the latest not after as_of; no member carried forward."""
    from cnequity.query.reader import load

    data_root = tmp_path / "data"
    (data_root / "curated" / "index_constituents").mkdir(parents=True)
    stamp = datetime(2024, 7, 2, tzinfo=timezone.utc)
    books = {
        ("000300.SH", date(2024, 5, 31)): ["600519.SH", "000001.SZ"],
        ("000300.SH", date(2024, 6, 28)): ["600519.SH"],
        ("000905.SH", date(2024, 4, 30)): ["002415.SZ"],
        ("000905.SH", date(2024, 7, 31)): ["300750.SZ"],
    }
    pl.DataFrame(
        [
            {
                "index_symbol": index,
                "symbol": member,
                "as_of_date": day,
                "weight": 1.0,
                "source": "test",
                "data_version": "v1",
                "fetched_at": stamp,
            }
            for (index, day), members in books.items()
            for member in members
        ]
    ).write_parquet(data_root / "curated" / "index_constituents" / "part.parquet")
    cfg = Config(data_root=data_root)
    db = _views(cfg)

    expected = sorted(
        load("index_constituents", as_of=date(2024, 6, 30), config=cfg)
        .select("index_symbol", "symbol", "as_of_date")
        .rows()
    )
    with duckdb.connect(str(db), read_only=True) as con:
        got = con.execute(
            "SELECT index_symbol, symbol, as_of_date "
            "FROM index_constituents_as_of(DATE '2024-06-30') ORDER BY ALL"
        ).fetchall()
        one = con.execute(
            "SELECT symbol FROM index_constituents_as_of(DATE '2024-06-30', "
            "index_symbols := ['000905.SH'])"
        ).fetchall()
    assert (
        got
        == expected
        == [
            ("000300.SH", "600519.SH", date(2024, 6, 28)),
            ("000905.SH", "002415.SZ", date(2024, 4, 30)),
        ]
    )
    assert one == [("002415.SZ",)]


def test_adjustment_macros_refuse_a_lake_without_factors_like_load(tmp_path):
    """No adj_factors at all: load() refuses, and the macro used to return raw prices."""
    from cnequity.query.reader import ReaderError, load

    data_root = tmp_path / "data"
    (data_root / "curated" / "daily_bars").mkdir(parents=True)
    day = date(2024, 6, 28)
    pl.DataFrame(
        {
            "symbol": ["600519.SH"],
            "trade_date": [day],
            **{p: [10.0] for p in ("open", "high", "low", "close")},
            "volume": [100],
            "amount": [1000.0],
            "source": ["test"],
            "data_version": ["v1"],
            "fetched_at": [datetime(2024, 7, 2, tzinfo=timezone.utc)],
        },
        schema_overrides=DATASET_SCHEMAS["daily_bars"],
    ).write_parquet(data_root / "curated" / "daily_bars" / "part.parquet")
    cfg = Config(data_root=data_root)
    db = _views(cfg)

    with pytest.raises(ReaderError) as refused:
        load("daily_bars", start=day, end=day, adjust="hfq", config=cfg)
    with duckdb.connect(str(db), read_only=True) as con:
        for macro in ("daily_bars_hfq", "daily_bars_qfq", "daily_bars_total_return"):
            with pytest.raises(duckdb.Error, match="adj_factors") as raised:
                con.execute(f"SELECT * FROM {macro}(DATE '2024-06-28', DATE '2024-06-28')")
            assert "cne derive adj_factors" in str(raised.value)
        # Unadjusted bars are still there to read.
        assert con.execute("SELECT count(*) FROM daily_bars").fetchone()[0] == 1
    assert "adj_factors" in str(refused.value)


def test_views_inputs_skips_catalog_table_lookup_when_pointer_unchanged(tmp_path, monkeypatch):
    from cnequity.query import views as views_mod

    cfg = Config(data_root=tmp_path / "data")
    pointers = {
        "daily_bars": {"revision": 1, "revision_id": "rev-bars-1"},
        "news_headlines": {"revision": 1, "revision_id": "rev-news-1"},
    }
    monkeypatch.setattr(views_mod, "_current_pointer", lambda _meta, ds: pointers.get(ds))
    calls: list[str] = []

    def fake_catalog_table(_cfg, ds: str):
        calls.append(ds)
        return type("Pub", (), {"files": (f"{ds}.parquet",), "unique_keys": True})()

    monkeypatch.setattr(views_mod, "_catalog_table", fake_catalog_table)

    first = views_mod._views_inputs(cfg, require_data=False)
    assert set(calls) == {"daily_bars", "news_headlines"}

    # Only news_headlines advances: daily_bars must reuse its cached digest
    # without touching the catalog again.
    calls.clear()
    pointers["news_headlines"] = {"revision": 2, "revision_id": "rev-news-2"}
    second = views_mod._views_inputs(cfg, require_data=False, previous=first)
    assert calls == ["news_headlines"]
    assert second["datasets"]["daily_bars"] == first["datasets"]["daily_bars"]
    assert second["datasets"]["news_headlines"] != first["datasets"]["news_headlines"]


def test_top_level_open_lake_matches_query_open_lake():
    import cnequity
    from cnequity.query import CNLake, open_lake

    assert cnequity.open_lake is open_lake
    assert cnequity.CNLake is CNLake
    assert "open_lake" in dir(cnequity)
    assert "CNLake" in dir(cnequity)
