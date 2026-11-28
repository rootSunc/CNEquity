from datetime import date

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.config import Config
from cnequity.query import catalog_read
from cnequity.query.reader import load, scan
from cnequity.query.universe import coverage_end_date, coverage_start_date
from cnequity.steps.common import load_bar_universe
from cnequity.storage.raw_archive import RawArchiveError, RawPayloadArchive
from cnequity.storage.revisions import RevisionConsistencyError


def _bar_rows(day: date, close: float) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "symbol": ["600000.SH"],
            "trade_date": [day],
            "open": [close],
            "high": [close],
            "low": [close],
            "close": [close],
            "volume": [100.0],
            "amount": [1000.0],
            "source": ["test"],
            "data_version": ["v1"],
            "fetched_at": ["2026-01-01T00:00:00+00:00"],
        }
    )


def _factor_rows(day: date, factor: float) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "symbol": ["600000.SH"],
            "trade_date": [day],
            "adjust_type": ["hfq"],
            "factor": [factor],
            "source": ["derived"],
            "data_version": ["v1"],
            "fetched_at": ["2026-01-01T00:00:00+00:00"],
        }
    )


def _load(dataset: str, cfg: Config, **kwargs) -> pl.DataFrame:
    catalog_read.close_all()
    return load(dataset, config=cfg, **kwargs)


@pytest.mark.parametrize("changed_dataset", ["instruments", "trading_status"])
def test_revision_map_pins_universe_dependencies(tmp_path, changed_dataset):
    cfg = Config(data_root=tmp_path)
    day = date(2026, 1, 1)
    publish_rows(cfg, "daily_bars", _bar_rows(day, 10.0), run_id="bars")
    frames = {
        "instruments": pl.DataFrame(
            {"symbol": ["600000.SH"], "list_date": [date(2000, 1, 1)], "delist_date": [None]},
            schema_overrides={"delist_date": pl.Date},
        ),
        "trading_status": pl.DataFrame(
            {
                "symbol": ["600000.SH"],
                "trade_date": [day],
                "is_trading": [True],
                "status": ["normal"],
                "risk_warning": [False],
            }
        ),
    }
    for dataset, frame in frames.items():
        publish_rows(cfg, dataset, frame, run_id="initial")
    pinned = {"daily_bars": 1, "instruments": 1, "trading_status": 1}
    assert _load("daily_bars", cfg, profile="legacy_all_a", revision_map=pinned).height == 1
    frame = frames[changed_dataset].with_columns(
        pl.lit(date(2025, 12, 31)).alias("delist_date")
        if changed_dataset == "instruments"
        else pl.lit(True).alias("risk_warning")
    )
    publish_rows(cfg, changed_dataset, frame, run_id="correction")
    assert _load("daily_bars", cfg, profile="legacy_all_a").height == 0
    assert _load("daily_bars", cfg, profile="legacy_all_a", revision_map=pinned).height == 1


def test_explicit_revision_cannot_silently_read_unversioned_lake(tmp_path):
    path = tmp_path / "curated/daily_bars/part.parquet"
    path.parent.mkdir(parents=True)
    _bar_rows(date(2026, 1, 1), 10.0).write_parquet(path)
    with pytest.raises(RevisionConsistencyError, match="retained revision 1"):
        load("daily_bars", data_root=tmp_path, revision=1)


def test_catalog_reads_cover_reader_scan_and_universe_paths(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    day = date(2026, 1, 1)
    publish_rows(cfg, "daily_bars", _bar_rows(day, 10.0), run_id="r1")
    publish_rows(
        cfg,
        "instruments",
        pl.DataFrame(
            {
                "symbol": ["600000.SH"],
                "name": ["fixture"],
                "exchange": ["SH"],
                "asset_type": ["stock"],
                "list_date": [date(2020, 1, 1)],
                "delist_date": [None],
                "prev_symbol": [None],
                "source": ["fixture"],
                "data_version": ["v1"],
                "fetched_at": ["2026-01-01T00:00:00+00:00"],
            },
            schema_overrides={"delist_date": pl.Date, "prev_symbol": pl.Utf8},
        ),
        run_id="r1",
    )
    # A lake reads only its catalog: no folder under curated/ is involved.
    assert not (cfg.curated_root / "daily_bars").exists()

    loaded = _load("daily_bars", cfg)
    assert loaded.select("symbol", "close").to_dicts() == [{"symbol": "600000.SH", "close": 10.0}]
    assert scan("daily_bars", config=cfg).collect().height == 1
    assert load_bar_universe(cfg) == {"600000.SH"}
    assert coverage_start_date(cfg, "daily_bars") == day
    assert coverage_end_date(cfg, "daily_bars") == day
    assert _load("daily_bars", cfg, profile="legacy_all_a").height == 1


def test_derived_revision_cow_isolates_fixed_curated_and_derived_reads(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    day = date(2026, 1, 1)
    first_bar = publish_rows(cfg, "daily_bars", _bar_rows(day, 10.0), run_id="r1")
    first_factor = publish_rows(cfg, "adj_factors", _factor_rows(day, 0.5), run_id="r1")
    assert first_bar is not None and first_factor is not None
    second_bar = publish_rows(cfg, "daily_bars", _bar_rows(day, 11.0), run_id="r2")
    second_factor = publish_rows(cfg, "adj_factors", _factor_rows(day, 0.75), run_id="r2")
    assert second_bar is not None and second_factor is not None

    assert _load("daily_bars", cfg, revision=first_bar.revision)["close"].to_list() == [10.0]
    assert _load("daily_bars", cfg, revision=second_bar.revision)["close"].to_list() == [11.0]
    assert _load("adj_factors", cfg, revision=first_factor.revision)["factor"].to_list() == [0.5]
    assert _load("adj_factors", cfg, revision=second_factor.revision)["factor"].to_list() == [0.75]


def test_adjusted_pinned_read_uses_per_dataset_revision_map(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    day = date(2026, 1, 1)
    bar_revision = publish_rows(cfg, "daily_bars", _bar_rows(day, 10.0), run_id="bars")
    factor_one = publish_rows(cfg, "adj_factors", _factor_rows(day, 0.5), run_id="factors-1")
    factor_two = publish_rows(cfg, "adj_factors", _factor_rows(day, 0.75), run_id="factors-2")
    assert bar_revision is not None and factor_one is not None and factor_two is not None

    # The scalar is a daily-bars selection.  The factor read must stay on its
    # current revision (0.75), rather than interpreting daily revision 1 as a
    # factor revision and returning 0.5.
    scalar = _load("daily_bars", cfg, adjust="hfq", revision=bar_revision.revision)
    assert scalar["adj_close"].to_list() == [7.5]
    explicit = _load(
        "daily_bars",
        cfg,
        adjust="hfq",
        revision={"daily_bars": bar_revision.revision, "adj_factors": factor_one.revision},
    )
    assert explicit["adj_close"].to_list() == [5.0]


def test_raw_archive_redacts_secrets_and_replays_without_network(tmp_path):
    archive = RawPayloadArchive(tmp_path / "meta")
    record = archive.archive(
        "financial_statement_items",
        {"value": 1},
        source="eastmoney",
        request_params={"token": "secret", "filter": {"proxy": "http://proxy"}},
        url="https://example.test/data?token=secret&date=2026-01-01",
    )
    assert record is not None
    metadata = (tmp_path / "meta" / record.metadata_path).read_text(encoding="utf-8")
    assert "secret" not in metadata
    assert "http://proxy" not in metadata
    assert archive.replay(record, lambda payload: payload.decode("utf-8")) == '{"value": 1}'


def test_raw_archive_rejects_same_size_payload_tampering(tmp_path):
    archive = RawPayloadArchive(tmp_path / "meta")
    record = archive.archive(
        "financial_statement_items",
        {"value": 1},
        source="eastmoney",
    )
    assert record is not None
    payload_path = tmp_path / "meta" / record.payload_path
    original = bytearray(payload_path.read_bytes())
    original[len(original) // 2] ^= 0x01
    assert len(original) == record.compressed_bytes
    payload_path.write_bytes(original)

    with pytest.raises(RawArchiveError):
        archive.read(record)
    with pytest.raises(RawArchiveError):
        archive.records("financial_statement_items")
    with pytest.raises(RawArchiveError):
        archive.archive("financial_statement_items", {"value": 1}, source="eastmoney")
