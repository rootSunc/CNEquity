from datetime import date

import polars as pl
import pytest

from equitylake_core import adjust

D1, D2, D3 = date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4)


class Fixed:
    """An Adjustment that returns the factor frame it was given."""

    def __init__(self, factors: pl.DataFrame, payout: float = 1.0):
        self._factors = factors
        self._payout = payout

    def inputs(self, mode):
        return ()

    def factors(self, bars, start, end, read):
        return self._factors

    def reinvested(self, joined, start, end, read):
        return joined.with_columns(pl.col("factor") * self._payout)

    def views(self, dataset):
        return ()


def _bars(rows):
    return pl.DataFrame(rows, schema=["symbol", "day", "close", "volume"], orient="row")


def _apply(bars, factors, mode, **options):
    options.setdefault("end", None)
    return adjust.apply(
        bars,
        Fixed(factors, options.pop("payout", 1.0)),
        mode,
        prices=("open", "close"),
        time="day",
        start=None,
        read=lambda *a, **k: pl.DataFrame(),
        **options,
    )


def test_hfq_multiplies_prices_and_flags_gaps():
    bars = _bars([("A", D1, 10.0, 100), ("A", D2, 5.0, 200), ("A", D3, 6.0, 200)])
    factors = pl.DataFrame({"symbol": ["A", "A"], "day": [D1, D2], "factor": [1.0, 2.0]})
    out = _apply(bars, factors, "hfq")
    assert out["adj_close"].to_list() == [10.0, 10.0, 6.0]
    assert out["adj_is_exact"].to_list() == [True, True, False]
    assert "adj_open" not in out.columns and "adj_volume" not in out.columns
    assert out.columns[:4] == bars.columns
    with pytest.raises(adjust.AdjustmentMissing, match="1 bar row"):
        _apply(bars, factors, "hfq", strict=True)


def test_qfq_anchors_on_the_last_bar_not_after_end():
    bars = _bars([("A", D1, 10.0, 100), ("A", D2, 5.0, 200), ("A", D3, 5.0, 200)])
    factors = pl.DataFrame({"symbol": ["A"] * 3, "day": [D1, D2, D3], "factor": [1.0, 2.0, 4.0]})
    assert _apply(bars, factors, "qfq")["adj_close"].to_list() == [2.5, 2.5, 5.0]
    assert _apply(bars, factors, "qfq", end=D2)["adj_close"].to_list() == [5.0, 5.0, 10.0]


def test_qfq_anchors_each_entity_across_its_symbols():
    # One security traded as OLD then NEW; a 2:1 split on D3 restates OLD's bars.
    bars = _bars([("OLD", D1, 10.0, 100), ("OLD", D2, 10.0, 100), ("NEW", D3, 5.0, 200)])
    factors = pl.DataFrame(
        {
            "symbol": ["OLD", "OLD", "NEW"],
            "day": [D1, D2, D3],
            "factor": [1.0, 1.0, 2.0],
            "share_factor": [1.0, 1.0, 2.0],
            "entity": ["S1"] * 3,
        }
    )
    out = _apply(bars, factors, "qfq")
    assert out["adj_close"].to_list() == [5.0, 5.0, 5.0]
    assert out["adj_volume"].to_list() == [200.0, 200.0, 200.0]
    assert "entity" not in out.columns and "share_factor" not in out.columns


def test_total_return_folds_payouts_on_the_hfq_anchor():
    bars = _bars([("A", D1, 10.0, 100)])
    factors = pl.DataFrame({"symbol": ["A"], "day": [D1], "factor": [2.0]})
    assert _apply(bars, factors, "total_return", payout=1.5)["adj_close"].to_list() == [30.0]


def test_no_factors_keeps_stored_prices_inexact_and_bad_modes_fail():
    bars = _bars([("A", D1, 10.0, 100)])
    empty = pl.DataFrame(schema={"symbol": pl.String, "day": pl.Date, "factor": pl.Float64})
    out = _apply(bars, empty, "hfq")
    assert out["adj_close"].to_list() == [10.0] and out["adj_is_exact"].to_list() == [False]
    with pytest.raises(adjust.AdjustmentMissing, match="empty"):
        _apply(bars, empty, "hfq", strict=True)
    with pytest.raises(ValueError, match="unsupported adjust type"):
        _apply(bars, empty, "split")


class StoredFactors:
    """An Adjustment that reads its factors from the lake through ``read``."""

    def inputs(self, mode):
        return ("factors",)

    def factors(self, bars, start, end, read):
        found = read("factors", symbols=bars["symbol"].unique().to_list(), missing_ok=True)
        return found.select("symbol", "day", "factor")

    def reinvested(self, joined, start, end, read):
        return joined

    def views(self, dataset):
        return ()


def _lake(tmp_path, adjustment):
    from equitylake_core.extensions import ExtensionUnavailableError
    from equitylake_core.lake import Lake
    from equitylake_core.spec import DatasetSpec, Registry

    bars = DatasetSpec(
        name="bars",
        columns={"symbol": "VARCHAR", "day": "DATE", "close": "DOUBLE", "volume": "BIGINT"},
        key=("symbol", "day"),
        time="day",
        prices=("close",),
    )
    factors = DatasetSpec(
        name="factors",
        columns={"symbol": "VARCHAR", "day": "DATE", "factor": "DOUBLE"},
        key=("symbol", "day"),
        time="day",
    )
    try:
        return Lake.init(tmp_path / "lake", Registry([bars, factors]), adjustment)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))


def test_lake_load_adjusts_from_the_same_snapshot(tmp_path):
    lake = _lake(tmp_path, StoredFactors())
    with lake.write("t") as write:
        write.put("bars", _bars([("A", D1, 10.0, 100), ("A", D2, 5.0, 200)]))
        write.commit()
    first = lake.snapshot()
    out = lake.load("bars", adjust="qfq", columns=["day", "close"])
    assert out.columns == ["day", "close", "adj_close", "adj_is_exact"]
    assert out["adj_is_exact"].to_list() == [False, False]
    with lake.write("t") as write:
        write.put(
            "factors",
            pl.DataFrame({"symbol": ["A", "A"], "day": [D1, D2], "factor": [1.0, 2.0]}),
        )
        write.commit()
    assert lake.load("bars", adjust="qfq")["adj_close"].to_list() == [5.0, 5.0]
    assert lake.load("bars", adjust="hfq", snapshot=first)["adj_is_exact"].to_list() == [
        False,
        False,
    ]
    with pytest.raises(ValueError, match="no adjustable prices"):
        lake.load("factors", adjust="hfq")


def test_lake_without_a_market_adjustment_refuses_adjusted_reads(tmp_path):
    lake = _lake(tmp_path, None)
    with pytest.raises(ValueError, match="no market adjustment"):
        lake.load("bars", adjust="hfq")
