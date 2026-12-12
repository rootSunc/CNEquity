from datetime import date

import polars as pl
import pytest

from equitylake_core.intervals import Identity, Interval
from equitylake_core.lake import Lake
from equitylake_core.spec import INTERVAL_ORDER, DatasetSpec, Registry, SpecError
from equitylake_core.write import WriteRejected

D1, D2, D3, D4 = date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4), date(2024, 1, 5)

HELD = DatasetSpec(
    name="held",
    columns={
        "symbol": "VARCHAR",
        "start_date": "DATE",
        "end_date": "DATE",
        "security_id": "VARCHAR",
    },
    key=("symbol", "start_date"),
    interval=Interval(over=("symbol",)),
)
BARS = DatasetSpec(
    name="bars",
    columns={"day": "DATE", "symbol": "VARCHAR", "close": "DOUBLE"},
    key=("day", "symbol"),
    time="day",
)
REGISTRY = Registry([HELD, BARS])
IDENTITY = Identity("held")


def _held(rows):
    return pl.DataFrame(
        rows, schema=["symbol", "start_date", "end_date", "security_id"], orient="row"
    )


@pytest.fixture
def lake(tmp_path):
    lake = Lake.init(tmp_path / "lake", REGISTRY, identity=IDENTITY)
    with lake.write() as write:
        # S1 traded as OLD, then as NEW from D3; another security took OLD on D4.
        # S2's start is unknown.
        write.put(
            "held",
            _held(
                [
                    ("OLD", None, D2, "S1"),
                    ("NEW", D3, None, "S1"),
                    ("OLD", D4, None, "S2"),
                ]
            ),
        )
        write.put(
            "bars",
            pl.DataFrame(
                {
                    "day": [D1, D2, D3, D4, D4],
                    "symbol": ["OLD", "OLD", "NEW", "NEW", "OLD"],
                    "close": [1.0, 2.0, 3.0, 4.0, 9.0],
                }
            ),
        )
        write.commit()
    return lake


def test_interval_spec_checks_columns_and_adds_the_order_rule():
    assert INTERVAL_ORDER in [rule.name for rule in HELD.rules]
    with pytest.raises(SpecError, match="not DATE"):
        DatasetSpec(
            name="x",
            columns={"a": "VARCHAR", "start_date": "VARCHAR", "end_date": "DATE"},
            key=("a",),
            interval=Interval(),
        )
    with pytest.raises(SpecError, match="interval column 'b'"):
        DatasetSpec(
            name="x",
            columns={"a": "VARCHAR", "start_date": "DATE", "end_date": "DATE"},
            key=("a",),
            interval=Interval(over=("b",)),
        )


def test_a_write_that_makes_intervals_overlap_is_refused(lake):
    with lake.write() as write:
        write.put("held", _held([("NEW", D1, D3, "S3")]))
        with pytest.raises(WriteRejected, match="1 pair"):
            write.commit()
    with lake.write() as write:
        # Ending before it starts is a row rule: the row is left out, the rest kept.
        write.put("held", _held([("ZZ", D3, D1, "S4"), ("YY", D1, None, "S5")]))
        commit = write.commit()
    assert commit is not None
    assert commit.rejected == {"held": {f"rule:{INTERVAL_ORDER}": 1}}


def test_read_on_a_day_keeps_the_rows_that_hold(lake):
    assert lake.load("held", on=D1)["security_id"].to_list() == ["S1"]
    assert sorted(lake.load("held", on=D4)["security_id"].to_list()) == ["S1", "S2"]
    with pytest.raises(ValueError, match="no interval"):
        lake.load("bars", on=D1)


def test_reads_by_security_through_every_symbol(lake):
    assert lake.load("bars").columns == ["day", "symbol", "close"]
    frame = lake.load("bars", identify=True)
    assert frame.columns == ["day", "symbol", "close", "security_id"]
    assert frame["security_id"].to_list() == ["S1", "S1", "S1", "S1", "S2"]
    # NEW names S1: its bars under OLD too, not S2's.
    assert lake.load("bars", symbols=["NEW"])["close"].to_list() == [1.0, 2.0, 3.0, 4.0]
    # OLD names its holder now; on D1 it named S1.
    assert lake.load("bars", symbols=["OLD"])["close"].to_list() == [9.0]
    assert lake.load("bars", symbols=["OLD"], as_of=D1)["close"].to_list() == [1.0, 2.0, 3.0, 4.0]
    assert lake.load("bars", symbols=["OLD"], columns=["close"]).columns == ["close", "security_id"]
    with pytest.raises(ValueError, match="not read by security"):
        lake.load("held", symbols=["OLD"])
    with pytest.raises(ValueError, match="not read by security"):
        lake.load("held", identify=True)


def test_a_symbol_without_intervals_names_itself(lake):
    with lake.write() as write:
        write.put("bars", pl.DataFrame({"day": [D1], "symbol": ["LONE"], "close": [5.0]}))
        write.commit()
    frame = lake.load("bars", symbols=["LONE"])
    assert frame["close"].to_list() == [5.0]
    assert frame["security_id"].to_list() == [None]


def test_without_identity_symbols_are_refused(tmp_path):
    lake = Lake.init(tmp_path / "plain", REGISTRY)
    with pytest.raises(ValueError, match="not read by security"):
        lake.load("bars", symbols=["OLD"])
    with pytest.raises(ValueError, match="declares no interval"):
        Lake(tmp_path / "plain", REGISTRY, identity=Identity("bars"))


def test_retire_drops_a_dataset_the_market_no_longer_declares(tmp_path):
    lake = Lake.init(tmp_path / "lake", REGISTRY)
    with lake.write() as write:
        write.put("bars", pl.DataFrame({"day": [D1], "symbol": ["A"], "close": [1.0]}))
        write.commit()
    smaller = Lake(lake.root, Registry([HELD]))
    with smaller.write() as write:
        with pytest.raises(ValueError, match="is declared"):
            write.retire("held")
        write.retire("bars")
        assert write.commit() is not None
    with lake.catalog() as catalog:
        assert not catalog.has_table("bars")
    # The files stay for earlier snapshots until retention expires them.
    assert list((lake.root / "data" / "main" / "bars").rglob("*.parquet"))
    with smaller.write() as write:
        write.retire("bars")
        assert write.commit() is None


def test_skipped_intervals_do_not_identify_rows():
    identity = Identity("held", skip=("line", "aside"))
    intervals = pl.DataFrame(
        {
            "symbol": ["A", "Aw"],
            "start_date": [None, None],
            "end_date": [None, None],
            "security_id": ["S1", "S1"],
            "line": ["own", "aside"],
        }
    )
    bars = pl.DataFrame({"day": [D1, D1], "symbol": ["A", "Aw"], "close": [1.0, 2.0]})
    span = HELD.interval
    assert span is not None
    out = identity.attach(bars, intervals, span, "day")
    assert out["security_id"].to_list() == ["S1", None]
    assert identity.named(intervals, span, ["A"], None)["symbol"].to_list() == ["A"]


def test_rebuild_makes_the_table_again_without_a_column_the_spec_dropped(tmp_path):
    wide = DatasetSpec(
        name="bars",
        columns={"day": "DATE", "symbol": "VARCHAR", "close": "DOUBLE", "old": "DOUBLE"},
        key=("day", "symbol"),
        time="day",
        partition="year",
    )
    lake = Lake.init(tmp_path / "lake", Registry([HELD, wide]))
    with lake.write() as write:
        write.put(
            "bars", pl.DataFrame({"day": [D1], "symbol": ["A"], "close": [1.0], "old": [2.0]})
        )
        write.commit()
    narrow = Lake(lake.root, REGISTRY)
    with narrow.write() as write:
        write.rebuild("bars")
        with pytest.raises(ValueError, match="must replace"):
            write.commit()
    with narrow.write() as write:
        write.rebuild("bars")
        write.replace("bars", pl.DataFrame({"day": [D2], "symbol": ["B"], "close": [3.0]}))
        assert write.commit() is not None
    with lake.catalog() as catalog:
        assert set(catalog.column_types("bars")) == {"day", "symbol", "close"}
    assert narrow.load("bars").rows() == [(D2, "B", 3.0)]
