"""One Beijing listing can have two codes, but must have evidence for each bar."""

from datetime import date

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.config import Config
from cnequity.derive import adj_factors, lineage
from cnequity.derive.trading_status_history import _suspended_pairs
from cnequity.domain.bse_codes import listing_series, represented_renames
from cnequity.quality import planned_coverage
from cnequity.quality.bar_coverage import KEYS, missing_bar_keys
from cnequity.storage import instrument_catalog

OLD, NEW = "870726.BJ", "920926.BJ"  # not a suffix substitution
DAYS = [date(2023, 5, d) for d in (8, 9, 10)]


def _master():
    return pl.DataFrame(
        {
            "symbol": [OLD, NEW],
            "name": ["prior", "current"],
            "asset_type": ["stock", "stock"],
            "list_date": [DAYS[0], DAYS[0]],
            "delist_date": [date(2025, 9, 30), None],
            "prev_symbol": [None, OLD],
        }
    )


def test_only_collapse_a_retired_code_represented_in_the_master():
    master = _master()
    assert represented_renames(master) == {OLD: NEW}
    assert (
        listing_series(master.drop("prev_symbol")).rows()
        == master.drop("prev_symbol").tail(1).rows()
    )
    for ambiguous in (
        master.head(1),
        master.vstack(master.tail(1)),
        master.vstack(master.tail(1).with_columns(pl.lit("920726.BJ").alias("symbol"))),
        master.with_columns(pl.Series("symbol", [OLD, "920726.BJ"])),
        master.with_columns(pl.lit(None, dtype=pl.Date).alias("delist_date")),
        master.with_columns(pl.lit(None, dtype=pl.Date).alias("list_date")),
        master.with_columns(pl.lit("other").alias("prev_symbol")),
        master.with_columns(pl.lit("etf").alias("asset_type")),
        master.with_columns(pl.Series("delist_date", [DAYS[-1], DAYS[1]])),
    ):
        assert listing_series(ambiguous).equals(ambiguous)


def test_current_gaps_remain_and_old_sparse_bars_do_not_imply_halts(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "lake")
    inst = _master()
    bars = pl.DataFrame(
        {"symbol": [OLD, OLD, NEW, NEW], "trade_date": [DAYS[0], DAYS[2]] * 2, "volume": [100] * 4}
    )
    status = pl.DataFrame(schema={**KEYS, "is_trading": pl.Boolean})
    assert missing_bar_keys(inst, bars, status, DAYS).rows() == [(NEW, DAYS[1])]
    assert missing_bar_keys(inst, bars.filter(pl.col("symbol") == OLD), status, DAYS).height == 3
    for dataset, frame in (
        ("instruments", inst),
        ("daily_bars", bars),
        ("trading_calendar", pl.DataFrame({"trade_date": DAYS, "is_trading": [True] * 3})),
    ):
        publish_rows(cfg, dataset, frame)
    members = planned_coverage.BarUniverse(cfg).members("daily_bars", DAYS[0], DAYS[-1])
    assert members["entity"].to_list() == [NEW]
    monkeypatch.setattr(planned_coverage, "unanswered_keys", lambda *a: pl.DataFrame(schema=KEYS))
    assert _suspended_pairs(cfg).rows() == [(NEW, DAYS[1])]
    monkeypatch.setattr(
        planned_coverage,
        "unanswered_keys",
        lambda *a: pl.DataFrame({"symbol": [NEW], "trade_date": [DAYS[1]]}),
    )
    assert _suspended_pairs(cfg).is_empty()


@pytest.fixture
def lake(monkeypatch):
    old = pl.DataFrame(
        {
            "symbol": [OLD, OLD],
            "trade_date": DAYS[:2],
            "volume": [199, 200],
            "source": ["sina"] * 2,
            **{column: [1.0, 2.0] for column in ("open", "high", "low", "close", "pre_close")},
        }
    )
    new = old.with_columns(
        pl.lit(NEW).alias("symbol"),
        pl.Series("volume", [100, 200]),
        pl.lit("tdx_protocol").alias("source"),
    )
    factors = new.select("symbol", "trade_date").with_columns(
        pl.lit(1.0).alias("factor"), pl.lit("hfq").alias("adjust_type")
    )
    data = {"daily_bars": old.vstack(new), "adj_factors": factors, "instruments": _master()}
    monkeypatch.setattr(
        lineage,
        "_load",
        lambda cfg, dataset, symbols: data[dataset].filter(pl.col("symbol").is_in(symbols)),
    )
    monkeypatch.setattr(
        instrument_catalog, "load_curated_instruments", lambda cfg: data["instruments"]
    )
    monkeypatch.setattr(adj_factors, "_source_unavailable_symbols", lambda cfg: {OLD})
    return data


def _verify(*, failed=None):
    return lineage.verify_factor_sync(None, [OLD], failed=failed or [], rows=0, verify_renames=True)


def test_only_bar_realignment_can_accept_a_verified_rename(lake, monkeypatch):
    direct = lineage.verify_factor_sync(None, [OLD], failed=[], rows=0)
    assert direct.lagging == [OLD] and not direct.synchronized
    sync = _verify()
    assert sync.synchronized and not sync.updated
    assert sync.as_dict()["raw_synchronized"] is False
    assert sync.verified_renames[OLD] == {
        "symbol": NEW,
        "sessions": 2,
        "whole_lot_differences": 1,
        "first": str(DAYS[0]),
        "last": str(DAYS[1]),
    }
    assert _verify(failed=[OLD + ":hfq"]).failed == [OLD]
    assert _verify(failed=[NEW + ":hfq"]).lagging == [OLD]
    monkeypatch.setattr(adj_factors, "_source_unavailable_symbols", lambda cfg: set())
    assert _verify().lagging == [OLD]


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("volume", 99),
        ("volume", 200),
        ("volume", 0),
        ("source", "unknown"),
        ("close", None),
        ("open", float("nan")),
        ("high", 2.0),
        ("low", 0.9),
        ("pre_close", 0.5),
        ("factor", 0.0),
        ("factor", None),
        ("factor", float("inf")),
        ("adjust_type", "qfq"),
    ],
)
def test_bad_first_session_cannot_be_hidden_by_a_matching_latest_session(lake, column, value):
    name = "adj_factors" if column in ("factor", "adjust_type") else "daily_bars"
    lake[name] = lake[name].with_columns(
        pl.when((pl.col("symbol") == NEW) & (pl.col("trade_date") == DAYS[0]))
        .then(pl.lit(value))
        .otherwise(pl.col(column))
        .alias(column)
    )
    assert _verify().lagging == [OLD]


def test_missing_or_ambiguous_evidence_preserves_the_original_gap(lake):
    factors = lake["adj_factors"]
    for incomplete in (
        factors.tail(1),
        factors.vstack(factors.head(1)),
        factors.vstack(factors.head(1).with_columns(pl.lit(OLD).alias("symbol"))),
    ):
        lake["adj_factors"] = incomplete
        assert _verify().lagging == [OLD]
    lake["adj_factors"] = factors
    lake["instruments"] = _master().drop("prev_symbol")
    assert _verify().lagging == [OLD]
    lake["instruments"] = _master().with_columns(pl.lit(DAYS[1]).alias("list_date"))
    assert _verify().lagging == [OLD]
    lake["instruments"] = _master()
    lake["daily_bars"] = lake["daily_bars"].head(3)
    assert _verify().lagging == [OLD]


def test_suspension_receipt_preserves_unanswered_dates_and_bounds_the_sample(tmp_path, monkeypatch):
    from cnequity.steps.reference import step_trading_status_derive
    from cnequity.storage.coverage import GAP_SAMPLE_LIMIT

    monkeypatch.setattr(
        "cnequity.derive.trading_status_history.derive_suspension_history", lambda *a, **kw: 0
    )
    cfg = Config(data_root=tmp_path / "data")
    n = GAP_SAMPLE_LIMIT + 1
    gaps = pl.DataFrame(
        {"symbol": [f"{i:06}.SZ" for i in reversed(range(n))], "trade_date": [DAYS[1]] * n}
    )
    monkeypatch.setattr(planned_coverage, "unanswered_keys", lambda *a: gaps)
    result = step_trading_status_derive(
        cfg, DAYS[-1], "receipt", {"derive_start": DAYS[0], "derive_end": DAYS[-1]}
    )
    assert (result["status"], result["coverage_status"]) == ("success", "partial")
    assert result["reason_code"] == "input_coverage_limited"
    evidence = result["input_gaps"]
    assert evidence["missing_keys"] == n and len(evidence["sample_keys"]) == GAP_SAMPLE_LIMIT
    assert evidence["sample_keys"][0] == {"symbol": "000000.SZ", "trade_date": str(DAYS[1])}
    assert evidence["start"] == str(DAYS[0]) and evidence["end"] == str(DAYS[-1])


def test_verified_renames_do_not_clear_a_degraded_publication(lake, monkeypatch):
    from contextlib import contextmanager
    from types import SimpleNamespace

    from cnequity.cli.backfill_cmds import _sync_adj_factors

    @contextmanager
    def publish(cfg, dataset):
        yield {"status": "degraded"}, None

    monkeypatch.setattr("cnequity.cli.maintain_cmds._published_derive", publish)
    monkeypatch.setattr(
        adj_factors, "compute_adj_factors", lambda *a, **kw: SimpleNamespace(rows=0, failed=[])
    )
    result = _sync_adj_factors(None, [OLD], realign=True, input_label="bars", rerun="rerun")
    assert result["status"] == "degraded" and result["synchronized"]
    assert not result["raw_synchronized"] and result["verified_renames"][OLD]["sessions"] == 2
