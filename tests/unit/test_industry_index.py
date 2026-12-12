"""Industry indices computed from 申万 membership × hfq bars.

The properties worth pinning are the ones whose failure is silent: using the
wrong membership snapshot still produces a plausible number, and so does a
weighted average over turnover that is not money.
"""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl
import pytest
from tests.catalog_seed import derive_into_lake, publish_folders
from tests.coverage_fakes import covered

from cnequity.config import Config
from cnequity.derive.industry_index import (
    LEVELS,
    _hfq_returns,
    _members_as_of,
    _membership,
    compute_industry_index,
    derive_industry_index,
)
from cnequity.quality.verify import covered_through
from cnequity.query.parquet_scan import dataset_files
from cnequity.storage.lake_record import start_on_catalog


def _publish(cfg: Config, *datasets: str) -> None:
    """Put the lake on its catalog and publish the fixture folders of *datasets* into it."""
    cfg.meta_root.mkdir(parents=True, exist_ok=True)
    start_on_catalog(cfg)
    publish_folders(cfg, *datasets)


def _index_files(cfg: Config) -> list:
    """The published industry_index files."""
    return dataset_files(cfg, "industry_index")


def _members(rows: list[tuple[str, str, date]]) -> pl.DataFrame:
    return pl.DataFrame([{"symbol": s, "industry_code": c, "as_of_date": d} for s, c, d in rows])


def test_membership_is_point_in_time():
    """A day takes the snapshot known then, not the newest one.

    600000 moves industry in the June snapshot. May's index must still see it in
    its old industry, or every historical index silently inherits today's
    classification.
    """
    members = _members(
        [
            ("600000.SH", "240301", date(2026, 5, 1)),
            ("600000.SH", "270101", date(2026, 6, 1)),
        ]
    )
    panel = _members_as_of(members, [date(2026, 5, 15), date(2026, 6, 15)])
    may = panel.filter(pl.col("trade_date") == date(2026, 5, 15))
    jun = panel.filter(pl.col("trade_date") == date(2026, 6, 15))
    assert may["industry_code"].to_list() == ["240301"]
    assert jun["industry_code"].to_list() == ["270101"]


def test_membership_uses_latest_row_for_duplicate_primary_key(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    part = cfg.curated_root / "industry_members" / "as_of_date=2026-05"
    part.mkdir(parents=True)
    base = {
        "symbol": ["600000.SH"],
        "classification_system": ["sw"],
        "industry_code": ["240301"],
        "industry_name": ["铝"],
        "as_of_date": [date(2026, 5, 1)],
        "source": ["sw"],
        "data_version": ["v1"],
        "fetched_at": [datetime(2026, 5, 1, tzinfo=timezone.utc)],
    }
    pl.DataFrame(base).write_parquet(part / "part-old.parquet")
    newer = {
        **base,
        "industry_code": ["270101"],
        "fetched_at": [datetime(2026, 5, 2, tzinfo=timezone.utc)],
    }
    pl.DataFrame(newer).write_parquet(part / "part-new.parquet")

    members = _membership(cfg)
    assert members.select("symbol", "industry_code").to_dicts() == [
        {"symbol": "600000.SH", "industry_code": "270101"}
    ]


def test_days_before_the_first_snapshot_are_dropped():
    """No snapshot yet means no membership — not the earliest one applied backwards."""
    members = _members([("600000.SH", "240301", date(2026, 5, 1))])
    panel = _members_as_of(members, [date(2026, 4, 1), date(2026, 5, 15)])
    assert panel["trade_date"].unique().to_list() == [date(2026, 5, 15)]


def test_levels_come_from_the_code_prefix():
    """申万 codes nest: 240301 铝 -> 2403 工业金属 -> 24 有色金属."""
    code = "240301"
    assert code[: LEVELS["L1"]] == "24"
    assert code[: LEVELS["L2"]] == "2403"
    assert code[: LEVELS["L3"]] == "240301"


def test_unrealistic_turnover_is_treated_as_missing(monkeypatch, tmp_path):
    """A feed can report positive turnover that is not money.

    2026-07-22 arrived with amount ~5.9e-39 for the whole universe. Passing that
    into an amount-weighted mean produces a number that looks like a return, so
    the value has to be discarded at the source.
    """
    bars = pl.DataFrame(
        [
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 7, 21),
                "close": 10.0,
                "amount": 5.0e8,
            },
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 7, 22),
                "close": 11.0,
                "amount": 5.9e-39,
            },
        ]
    )
    monkeypatch.setattr("cnequity.query.reader.load", lambda *a, **k: bars)
    out = _hfq_returns(object(), date(2026, 7, 1), date(2026, 7, 22), ["600000.SH"])
    assert out.height == 1  # first bar has no prior close
    row = out.row(0, named=True)
    assert row["ret"] == 0.1
    assert row["amount"] is None, "sub-yuan turnover must not survive as a weight"


def test_hfq_returns_drop_non_finite_pct_changes(monkeypatch):
    """A zero previous close must not write NaN industry returns."""
    bars = pl.DataFrame(
        [
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 7, 21),
                "close": 0.0,
                "amount": 1.0e8,
            },
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 7, 22),
                "close": 10.0,
                "amount": 1.0e8,
            },
        ]
    )
    monkeypatch.setattr("cnequity.query.reader.load", lambda *a, **k: bars)

    out = _hfq_returns(object(), date(2026, 7, 21), date(2026, 7, 22), ["600000.SH"])

    assert out.is_empty()


def test_hfq_returns_exclude_no_trade_placeholders(monkeypatch):
    bars = pl.DataFrame(
        [
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 7, 21),
                "close": 10.0,
                "volume": 100,
                "amount": 5.0e8,
            },
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 7, 22),
                "close": 10.0,
                "volume": 0,
                "amount": 0.0,
            },
        ]
    )
    monkeypatch.setattr("cnequity.query.reader.load", lambda *a, **k: bars)

    out = _hfq_returns(object(), date(2026, 7, 1), date(2026, 7, 22), ["600000.SH"])

    assert out.is_empty(), "a suspended placeholder must not create a zero return"


def test_hfq_returns_do_not_bridge_a_missing_trading_session(monkeypatch, tmp_path):
    """A two-session price move must not masquerade as one day's return."""
    cfg = Config(data_root=tmp_path / "data")
    calendar = cfg.curated_root / "trading_calendar" / "trade_date=2026"
    calendar.mkdir(parents=True)
    pl.DataFrame(
        {
            "trade_date": [date(2026, 8, 3), date(2026, 8, 4), date(2026, 8, 5)],
            "is_trading": [True, True, True],
            "source": ["seed"] * 3,
            "data_version": ["v1"] * 3,
            "fetched_at": ["2026-08-05T00:00:00+00:00"] * 3,
        }
    ).write_parquet(calendar / "part-000.parquet")
    bars = pl.DataFrame(
        [
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 8, 3),
                "close": 10.0,
                "amount": 1.0e8,
            },
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 8, 5),
                "close": 12.0,
                "amount": 1.0e8,
            },
        ]
    )
    monkeypatch.setattr("cnequity.query.reader.load", lambda *a, **k: bars)

    out = _hfq_returns(cfg, date(2026, 8, 3), date(2026, 8, 5), ["600000.SH"])

    assert out.is_empty()


def _seed_sw_membership(cfg: Config, rows: list[dict]) -> None:
    part = cfg.curated_root / "industry_members" / "as_of_date=2026-05"
    part.mkdir(parents=True)
    pl.DataFrame(rows).write_parquet(part / "part-000.parquet")


def _seed_adj_factor(cfg: Config, symbols: list[str]) -> None:
    part = cfg.derived_root / "adj_factors" / "trade_date=2026-05-15"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": symbols,
            "trade_date": [date(2026, 5, 15)] * len(symbols),
            "adjust_type": ["hfq"] * len(symbols),
            "adj_factor": [1.0] * len(symbols),
            "source": ["sina"] * len(symbols),
            "data_version": ["v1"] * len(symbols),
            "fetched_at": ["2026-05-15T00:00:00+00:00"] * len(symbols),
        }
    ).write_parquet(part / "part-000.parquet")


def test_compute_industry_index_aggregates_levels(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "data")
    _seed_sw_membership(
        cfg,
        [
            {
                "symbol": "600000.SH",
                "classification_system": "sw",
                "industry_code": "240301",
                "industry_name": "铝",
                "as_of_date": date(2026, 5, 1),
                "source": "sw",
                "data_version": "v1",
                "fetched_at": "2026-05-01T00:00:00+00:00",
            },
            {
                "symbol": "600001.SH",
                "classification_system": "sw",
                "industry_code": "240301",
                "industry_name": "铝",
                "as_of_date": date(2026, 5, 1),
                "source": "sw",
                "data_version": "v1",
                "fetched_at": "2026-05-01T00:00:00+00:00",
            },
        ],
    )
    _seed_adj_factor(cfg, ["600000.SH", "600001.SH"])

    rets = pl.DataFrame(
        [
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 5, 15),
                "ret": 0.10,
                "amount": 1.0e8,
            },
            {
                "symbol": "600001.SH",
                "trade_date": date(2026, 5, 15),
                "ret": 0.00,
                "amount": 1.0e8,
            },
        ]
    )
    monkeypatch.setattr(
        "cnequity.derive.industry_index._hfq_returns",
        lambda *a, **k: rets,
    )

    frame = compute_industry_index(cfg, date(2026, 5, 15), date(2026, 5, 15), levels=("L3",))
    assert frame.height == 2  # equal + amount
    equal = frame.filter(pl.col("weighting") == "equal").row(0, named=True)
    assert equal["industry_code"] == "240301"
    assert equal["ret"] == pytest.approx(0.05)
    assert equal["n_members"] == 2
    assert equal["n_priced"] == 2
    assert equal["n_excluded"] == 0


def test_compute_industry_index_keeps_groups_with_no_priced_members(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "data")
    _seed_sw_membership(
        cfg,
        [
            {
                "symbol": "600000.SH",
                "classification_system": "sw",
                "industry_code": "240301",
                "industry_name": "铝",
                "as_of_date": date(2026, 5, 1),
                "source": "sw",
                "data_version": "v1",
                "fetched_at": "2026-05-01T00:00:00+00:00",
            },
            {
                "symbol": "600001.SH",
                "classification_system": "sw",
                "industry_code": "240302",
                "industry_name": "铜",
                "as_of_date": date(2026, 5, 1),
                "source": "sw",
                "data_version": "v1",
                "fetched_at": "2026-05-01T00:00:00+00:00",
            },
        ],
    )
    _seed_adj_factor(cfg, ["600000.SH", "600001.SH"])
    rets = pl.DataFrame(
        {
            "symbol": ["600000.SH"],
            "trade_date": [date(2026, 5, 15)],
            "ret": [0.10],
            "amount": [1.0e8],
        }
    )
    monkeypatch.setattr(
        "cnequity.derive.industry_index._hfq_returns",
        lambda *a, **k: rets,
    )

    frame = compute_industry_index(cfg, date(2026, 5, 15), date(2026, 5, 15), levels=("L3",))

    copper = frame.filter(pl.col("industry_code") == "240302")
    assert copper.height == 2  # equal + amount remain observable
    assert copper["n_members"].to_list() == [1, 1]
    assert copper["n_priced"].to_list() == [0, 0]
    assert copper["n_excluded"].to_list() == [1, 1]
    assert copper["ret"].null_count() == 2


def test_compute_industry_index_empty_without_membership(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    (cfg.curated_root / "industry_members").mkdir(parents=True)
    # Empty directory → scan fails or empty; seed an empty-compatible state by
    # writing zero SW rows under a different source only.
    part = cfg.curated_root / "industry_members" / "as_of_date=2026-05"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["600000.SH"],
            "classification_system": ["em"],
            "industry_code": ["白酒"],
            "industry_name": ["白酒"],
            "as_of_date": [date(2026, 5, 1)],
            "source": ["eastmoney"],
            "data_version": ["v1"],
            "fetched_at": ["2026-05-01T00:00:00+00:00"],
        }
    ).write_parquet(part / "part-000.parquet")
    frame = compute_industry_index(cfg, date(2026, 5, 1), date(2026, 5, 15))
    assert frame.is_empty()


def test_derive_industry_index_writes_and_watermarks(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "data")
    frame = pl.DataFrame(
        {
            "trade_date": [date(2026, 5, 15), date(2026, 5, 15)],
            "industry_code": ["240301", "240301"],
            "level": ["L3", "L3"],
            "weighting": ["equal", "amount"],
            "ret": [0.05, 0.05],
            "n_members": [2, 2],
            "n_priced": [2, 2],
            "n_excluded": [0, 0],
            "amount": [2.0e8, 2.0e8],
        }
    )
    monkeypatch.setattr(
        "cnequity.derive.industry_index.compute_industry_index",
        lambda *a, **k: frame,
    )
    summary = derive_into_lake(
        cfg, "industry_index", derive_industry_index, start=date(2026, 5, 15), end=date(2026, 5, 15)
    )
    assert summary["rows"] == 2
    out = _index_files(cfg)
    assert out
    assert pl.concat([pl.read_parquet(path) for path in out]).height == 2
    assert covered_through(cfg, "industry_index") == date(2026, 5, 15)

    # Already current → no-op note.
    again = derive_into_lake(
        cfg, "industry_index", derive_industry_index, start=date(2026, 5, 16), end=date(2026, 5, 15)
    )
    assert again["rows"] == 0
    assert "already current" in again["note"]


def test_derive_industry_index_watermark_stops_before_interior_gap(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "data")
    calendar = cfg.curated_root / "trading_calendar" / "trade_date=2026"
    calendar.mkdir(parents=True)
    pl.DataFrame(
        {
            "trade_date": [date(2026, 8, 3), date(2026, 8, 4), date(2026, 8, 5)],
            "is_trading": [True, True, True],
            "source": ["seed"] * 3,
            "data_version": ["v1"] * 3,
            "fetched_at": ["2026-08-05T00:00:00+00:00"] * 3,
        }
    ).write_parquet(calendar / "part-000.parquet")
    _publish(cfg, "trading_calendar")
    frame = pl.DataFrame(
        {
            "trade_date": [
                date(2026, 8, 3),
                date(2026, 8, 3),
                date(2026, 8, 5),
                date(2026, 8, 5),
            ],
            "industry_code": ["240301"] * 4,
            "level": ["L3"] * 4,
            "weighting": ["equal", "amount", "equal", "amount"],
            "ret": [0.05, 0.05, 0.06, 0.06],
            "n_members": [2] * 4,
            "n_priced": [2] * 4,
            "n_excluded": [0] * 4,
            "amount": [2.0e8] * 4,
        }
    )
    monkeypatch.setattr(
        "cnequity.derive.industry_index.compute_industry_index",
        lambda *a, **k: frame,
    )

    derive_into_lake(
        cfg, "industry_index", derive_industry_index, start=date(2026, 8, 3), end=date(2026, 8, 5)
    )

    assert covered_through(cfg, "industry_index") == date(2026, 8, 3)


def test_derive_industry_index_cleans_duplicate_existing_rows(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "data")
    part = cfg.derived_root / "industry_index" / "trade_date=2026"
    part.mkdir(parents=True)
    duplicate = {
        "trade_date": [date(2026, 5, 14), date(2026, 5, 14)],
        "industry_code": ["240301", "240301"],
        "level": ["L3", "L3"],
        "weighting": ["equal", "equal"],
        "ret": [0.01, 0.02],
        "n_members": [2, 2],
        "n_priced": [2, 2],
        "n_excluded": [0, 0],
        "amount": [1.0e8, 1.0e8],
        "source": ["derived", "derived"],
        "data_version": ["v1", "v1"],
        "fetched_at": [
            datetime(2026, 5, 14, tzinfo=timezone.utc),
            datetime(2026, 5, 14, 1, tzinfo=timezone.utc),
        ],
    }
    pl.DataFrame(duplicate).write_parquet(part / "part-000.parquet")
    pl.DataFrame(
        {
            **{key: [value[0]] for key, value in duplicate.items()},
            "trade_date": [date(2026, 5, 13)],
            "ret": [0.01],
        }
    ).write_parquet(part / "part-001.parquet")
    fragments = part / "fragments"
    fragments.mkdir()
    pl.DataFrame(
        {
            **{key: [value[0]] for key, value in duplicate.items()},
            "trade_date": [date(2026, 5, 12)],
            "ret": [0.005],
        }
    ).write_parquet(fragments / "part-002.parquet")
    new = pl.DataFrame(
        {
            "trade_date": [date(2026, 5, 15)],
            "industry_code": ["240301"],
            "level": ["L3"],
            "weighting": ["equal"],
            "ret": [0.03],
            "n_members": [2],
            "n_priced": [2],
            "n_excluded": [0],
            "amount": [1.0e8],
        }
    )
    monkeypatch.setattr(
        "cnequity.derive.industry_index.compute_industry_index",
        lambda *a, **k: new,
    )

    _publish(cfg, "industry_index")

    derive_into_lake(
        cfg, "industry_index", derive_industry_index, start=date(2026, 5, 15), end=date(2026, 5, 15)
    )
    files = _index_files(cfg)
    assert len(files) == 1
    written = pl.read_parquet(files[0])
    assert written.height == 4
    assert written.filter(pl.col("trade_date") == date(2026, 5, 14))["ret"].to_list() == [0.02]
    assert written.filter(pl.col("trade_date") == date(2026, 5, 13))["ret"].to_list() == [0.01]
    assert written.filter(pl.col("trade_date") == date(2026, 5, 12))["ret"].to_list() == [0.005]


def test_derive_industry_index_aligns_new_schema_with_existing_partition(tmp_path, monkeypatch):
    """A rerun must repair old UInt32 partitions after new-frame type changes."""
    cfg = Config(data_root=tmp_path / "data")
    part = cfg.derived_root / "industry_index" / "trade_date=2026"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "trade_date": [date(2026, 5, 14)],
            "industry_code": ["240301"],
            "level": ["L3"],
            "weighting": ["equal"],
            "ret": [0.01],
            "n_members": pl.Series([2], dtype=pl.UInt32),
            "n_priced": pl.Series([2], dtype=pl.UInt32),
            "n_excluded": pl.Series([0], dtype=pl.UInt32),
            "amount": [1.0e8],
            "source": ["derived"],
            "data_version": ["v1"],
            "fetched_at": [datetime(2026, 5, 14, tzinfo=timezone.utc)],
        }
    ).write_parquet(part / "part-000.parquet")
    _publish(cfg, "industry_index")
    incoming = pl.DataFrame(
        {
            "trade_date": [date(2026, 5, 15), date(2026, 5, 15)],
            "industry_code": ["240301", "240301"],
            "level": ["L3", "L3"],
            "weighting": ["equal", "amount"],
            "ret": [0.02, 0.02],
            "n_members": pl.Series([2, 2], dtype=pl.Int64),
            "n_priced": pl.Series([2, 2], dtype=pl.Int64),
            "n_excluded": pl.Series([0, 0], dtype=pl.Int64),
            "amount": [1.0e8, 1.0e8],
        }
    )
    monkeypatch.setattr(
        "cnequity.derive.industry_index.compute_industry_index",
        lambda *a, **k: incoming,
    )

    derive_into_lake(
        cfg, "industry_index", derive_industry_index, start=date(2026, 5, 15), end=date(2026, 5, 15)
    )

    # Every file has the declared type, the old UInt32 one included: the lake
    # wrote it again with the table's types when it was published.
    files = _index_files(cfg)
    assert all(pl.read_parquet_schema(path)["n_priced"] == pl.Int64 for path in files)
    assert sum(pl.read_parquet(path).height for path in files) == 3


def test_catchup_after_watermark_keeps_first_day(tmp_path, monkeypatch):
    """Incremental catch-up must not drop the first day after the watermark.

    Returns need the prior close. Loading bars from watermark+1 alone makes
    pct_change null on that first day and silently skips it — the 2026-08-03
    gap after a Jul-31 watermark.
    """
    cfg = Config(data_root=tmp_path / "data")
    _seed_sw_membership(
        cfg,
        [
            {
                "symbol": "600000.SH",
                "classification_system": "sw",
                "industry_code": "240301",
                "industry_name": "铝",
                "as_of_date": date(2026, 7, 31),
                "source": "sw",
                "data_version": "v1",
                "fetched_at": "2026-07-31T00:00:00+00:00",
            }
        ],
    )
    for d in (date(2026, 7, 31), date(2026, 8, 3)):
        part = cfg.derived_root / "adj_factors" / f"trade_date={d.isoformat()}"
        part.mkdir(parents=True)
        pl.DataFrame(
            {
                "symbol": ["600000.SH"],
                "trade_date": [d],
                "adjust_type": ["hfq"],
                "adj_factor": [1.0],
                "source": ["sina"],
                "data_version": ["v1"],
                "fetched_at": ["2026-08-03T00:00:00+00:00"],
            }
        ).write_parquet(part / "part-000.parquet")

    cal_part = cfg.curated_root / "trading_calendar" / "trade_date=2026"
    cal_part.mkdir(parents=True)
    pl.DataFrame(
        {
            "trade_date": [date(2026, 7, 31), date(2026, 8, 3), date(2026, 8, 4)],
            "is_trading": [True, True, True],
            "source": ["seed", "seed", "seed"],
            "data_version": ["v1", "v1", "v1"],
            "fetched_at": ["2026-08-03T00:00:00+00:00"] * 3,
        }
    ).write_parquet(cal_part / "part-000.parquet")
    _publish(cfg, "industry_members", "adj_factors", "trading_calendar")

    bars = pl.DataFrame(
        [
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 7, 31),
                "close": 10.0,
                "amount": 1.0e8,
            },
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 8, 3),
                "close": 11.0,
                "amount": 1.0e8,
            },
        ]
    )
    monkeypatch.setattr("cnequity.query.reader.load", lambda *a, **k: bars)
    covered(monkeypatch, "industry_index", date(2026, 7, 31))

    summary = derive_into_lake(cfg, "industry_index", derive_industry_index, end=date(2026, 8, 3))
    assert summary["rows"] > 0
    assert summary["first"] == "2026-08-03"
    assert summary["last"] == "2026-08-03"

    written = pl.concat([pl.read_parquet(path) for path in _index_files(cfg)])
    day = written.filter(
        (pl.col("trade_date") == date(2026, 8, 3)) & (pl.col("weighting") == "equal")
    )
    assert not day.is_empty()
    assert day["ret"][0] == pytest.approx(0.1)
    assert date(2026, 7, 31) not in written["trade_date"].to_list()


def test_rows_without_an_exact_factor_are_dropped_not_aborted(monkeypatch):
    """Regression: the daily `core` group failed here every single run.

    `_priced_universe` filters by symbol — "has a factor at all" — while
    `strict_adj=True` demanded one on every row. `adj_factors` comes from Sina,
    whose series carries no 北交所 names on the run date, so 45 BJ symbols had
    a bar and no factor for exactly the day being derived: past the symbol
    filter, straight into a ReaderError that took the whole derive with it.

    Rows the reader could not adjust are now dropped. Not kept at factor=1.0 —
    a raw price inside an hfq return series is the silent corruption that
    strictness exists to prevent.
    """
    bars = pl.DataFrame(
        [
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 8, 6),
                "close": 10.0,
                "amount": 5.0e8,
                "adj_is_exact": True,
            },
            {
                "symbol": "600000.SH",
                "trade_date": date(2026, 8, 7),
                "close": 11.0,
                "amount": 5.0e8,
                "adj_is_exact": True,
            },
            # A 北交所 name priced through yesterday, unpriced on the run date.
            {
                "symbol": "920055.BJ",
                "trade_date": date(2026, 8, 6),
                "close": 20.0,
                "amount": 1.0e7,
                "adj_is_exact": True,
            },
            {
                "symbol": "920055.BJ",
                "trade_date": date(2026, 8, 7),
                "close": 22.0,
                "amount": 1.0e7,
                "adj_is_exact": False,
            },
        ]
    )
    seen = {}

    def _fake_load(*args, **kwargs):
        seen.update(kwargs)
        return bars

    monkeypatch.setattr("cnequity.query.reader.load", _fake_load)
    out = _hfq_returns(object(), date(2026, 8, 5), date(2026, 8, 7), ["600000.SH", "920055.BJ"])

    assert seen["strict_adj"] is False, "must not abort the derive on a row-level gap"
    kept = set(zip(out["symbol"].to_list(), out["trade_date"].to_list(), strict=True))
    assert ("600000.SH", date(2026, 8, 7)) in kept
    assert ("920055.BJ", date(2026, 8, 7)) not in kept, "unadjusted row must not become a return"
