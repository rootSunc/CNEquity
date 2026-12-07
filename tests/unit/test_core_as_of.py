"""Reading a lake as of a moment: what a dataset declares about availability, and what a read keeps."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from equitylake_core.extensions import ExtensionUnavailableError
from equitylake_core.lake import Lake
from equitylake_core.read import as_of_moment, known_by
from equitylake_core.spec import DatasetSpec, Lookup, Registry, SpecError

NEW_YORK = ZoneInfo("America/New_York")
UTC = timezone.utc

FILINGS = DatasetSpec(
    name="filings",
    columns={
        "cik": "VARCHAR",
        "accession": "VARCHAR",
        "filed": "DATE",
        "accepted_at": "TIMESTAMPTZ",
    },
    key=("cik", "accession"),
    time="filed",
    partition="year",
    available="accepted_at",
)
FACTS = DatasetSpec(
    name="facts",
    columns={
        "cik": "VARCHAR",
        "accession": "VARCHAR",
        "concept": "VARCHAR",
        "period_end": "DATE",
        "value": "DOUBLE",
    },
    key=("cik", "concept", "period_end", "accession"),
    time="period_end",
    partition="year",
    available=Lookup("filings", ("cik", "accession"), "accepted_at"),
    fact=("cik", "concept", "period_end"),
)
NOTICES = DatasetSpec(
    name="notices",
    columns={"code": "VARCHAR", "period": "DATE", "announced": "DATE", "value": "DOUBLE"},
    key=("code", "period", "announced"),
    time="period",
    partition="year",
    available="announced",
    fact=("code", "period"),
)
PLAIN = DatasetSpec(name="plain", columns={"code": "VARCHAR"}, key=("code",))
REGISTRY = Registry([FILINGS, FACTS, NOTICES, PLAIN], zone=NEW_YORK)


# --- declarations ---------------------------------------------------------------------


def test_available_must_be_a_moment_column_of_the_dataset():
    with pytest.raises(SpecError, match="not a column"):
        DatasetSpec(name="x", columns={"a": "DATE"}, key=("a",), available="b")
    with pytest.raises(SpecError, match="not a date or timestamp"):
        DatasetSpec(name="x", columns={"a": "VARCHAR"}, key=("a",), available="a")
    with pytest.raises(SpecError, match="column name or a Lookup"):
        DatasetSpec(name="x", columns={"a": "DATE"}, key=("a",), available=3)  # type: ignore[arg-type]


def test_a_fact_is_part_of_the_key_and_needs_availability():
    columns = {"a": "VARCHAR", "b": "DATE"}
    with pytest.raises(SpecError, match="need an available"):
        DatasetSpec(name="x", columns=columns, key=("a", "b"), fact=("a",))
    with pytest.raises(SpecError, match="not a key column"):
        DatasetSpec(name="x", columns=columns, key=("a",), available="b", fact=("b",))
    spec = DatasetSpec(name="x", columns=columns, key=("a", "b"), available="b", fact=("a",))
    assert spec.version == ("b",)
    # A key that is itself the fact: the table keeps versions under one key.
    assert (
        DatasetSpec(name="x", columns=columns, key=("a",), available="b", fact=("a",)).version == ()
    )


def test_a_lookup_must_land_on_one_moment_of_a_declared_dataset():
    def facts(lookup):
        return DatasetSpec(
            name="facts", columns={"id": "VARCHAR", "n": "VARCHAR"}, key=("id",), available=lookup
        )

    with pytest.raises(SpecError, match="not declared"):
        Registry([facts(Lookup("filings", ("id",), "accepted_at"))])
    with pytest.raises(SpecError, match="no column"):
        Registry([FILINGS, facts(Lookup("filings", ("id",), "accepted_at"))])
    filings = DatasetSpec(
        name="filings",
        columns={"id": "VARCHAR", "cik": "VARCHAR", "accepted_at": "TIMESTAMPTZ"},
        key=("id",),
    )
    with pytest.raises(SpecError, match="not a date or timestamp"):
        Registry([filings, facts(Lookup("filings", ("id",), "cik"))])
    many = DatasetSpec(
        name="facts",
        columns={"cik": "VARCHAR", "n": "VARCHAR"},
        key=("n",),
        available=Lookup("filings", ("cik",), "accepted_at"),
    )
    with pytest.raises(SpecError, match="several moments"):
        Registry([FILINGS, many])
    with pytest.raises(SpecError, match="not a column"):
        DatasetSpec(
            name="facts",
            columns={"n": "VARCHAR"},
            key=("n",),
            available=Lookup("filings", ("cik",), "accepted_at"),
        )


def test_a_registry_is_in_utc_unless_told():
    assert Registry([PLAIN]).zone is UTC
    assert REGISTRY.zone is NEW_YORK


# --- known_by -----------------------------------------------------------------------


def _known(values, kind, as_of, zone=NEW_YORK):
    frame = pl.DataFrame({"t": values}, schema={"t": kind})
    return frame.select(known_by(pl.col("t"), kind, as_of, zone))["t"].to_list()


def test_a_day_ends_at_midnight_in_the_market_zone():
    instant = pl.Datetime("us", "UTC")
    # 2024-03-01 23:30 New York is 2024-03-02 04:30 UTC: known on the 1st there.
    late = datetime(2024, 3, 2, 4, 30, tzinfo=UTC)
    after = datetime(2024, 3, 2, 5, 0, tzinfo=UTC)  # midnight New York
    assert _known([late, after, None], instant, date(2024, 3, 1)) == [True, False, None]
    # In UTC the same instant falls on the 2nd.
    assert _known([late], instant, date(2024, 3, 1), UTC) == [False]


def test_a_timestamp_cuts_at_its_instant_whatever_its_offset():
    instant = pl.Datetime("us", "UTC")
    accepted = datetime(2024, 3, 1, 21, 0, tzinfo=UTC)
    same = datetime(2024, 3, 1, 16, 0, tzinfo=NEW_YORK)  # 21:00 UTC
    assert _known([accepted], instant, same) == [True]
    assert _known([accepted], instant, same - timedelta(microseconds=1)) == [False]
    # A column in another zone and one without a zone (UTC) compare the same way.
    assert _known([accepted], pl.Datetime("us", "Asia/Shanghai"), same) == [True]
    naive = accepted.replace(tzinfo=None)
    assert _known([naive], pl.Datetime("us"), same) == [True]
    assert _known([naive], pl.Datetime("ns"), same - timedelta(seconds=1)) == [False]


def test_a_date_is_known_by_a_timestamp_only_once_its_day_is_over():
    noon = datetime(2024, 3, 1, 12, 0, tzinfo=NEW_YORK)
    days = [date(2024, 2, 29), date(2024, 3, 1), None]
    assert _known(days, pl.Date, noon) == [True, False, None]
    assert _known(days, pl.Date, date(2024, 3, 1)) == [True, True, None]
    # 03-01 03:00 UTC is still 02-29 in New York.
    assert _known(days, pl.Date, datetime(2024, 3, 1, 3, tzinfo=UTC)) == [False, False, None]


def test_an_as_of_timestamp_needs_an_offset():
    assert as_of_moment("2024-03-01") == date(2024, 3, 1)
    assert as_of_moment("2024-03-01T10:00:00-05:00") == datetime(
        2024, 3, 1, 15, tzinfo=UTC
    ).astimezone(timezone(timedelta(hours=-5)))
    with pytest.raises(ValueError, match="offset"):
        as_of_moment("2024-03-01T10:00:00")
    with pytest.raises(ValueError, match="offset"):
        as_of_moment(datetime(2024, 3, 1, 10))


# --- reads ----------------------------------------------------------------------------


@pytest.fixture
def lake(tmp_path):
    try:
        lake = Lake.init(tmp_path / "lake", REGISTRY)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    filings = pl.DataFrame(
        {
            "cik": ["1", "1", "2"],
            "accession": ["a1", "a2", "b1"],
            "filed": [date(2024, 2, 1), date(2024, 3, 2), date(2024, 2, 1)],
            # a2: accepted after hours on 03-01, filed the next day.
            "accepted_at": [
                datetime(2024, 2, 1, 15, tzinfo=UTC),
                datetime(2024, 3, 1, 23, tzinfo=UTC),
                datetime(2024, 2, 1, 15, tzinfo=UTC),
            ],
        },
        schema_overrides={"accepted_at": pl.Datetime("us", "UTC")},
    )
    facts = pl.DataFrame(
        {
            "cik": ["1", "1", "2", "3"],
            "accession": ["a1", "a2", "b1", "z9"],
            "concept": ["revenue"] * 4,
            "period_end": [date(2023, 12, 31)] * 4,
            "value": [100.0, 105.0, 7.0, 1.0],
        }
    )
    notices = pl.DataFrame(
        {
            "code": ["X", "X", "Y"],
            "period": [date(2023, 12, 31)] * 3,
            "announced": [date(2024, 1, 10), date(2024, 4, 1), date(2024, 1, 10)],
            "value": [1.0, 2.0, 3.0],
        }
    )
    with lake.write("test") as write:
        write.put("filings", filings)
        write.put("facts", facts)
        write.put("notices", notices)
        write.put("plain", pl.DataFrame({"code": ["X"]}))
        write.commit()
    return lake


def _values(frame):
    return dict(zip(frame["cik"], frame["value"], strict=True))


def test_a_lookup_dates_a_row_by_the_row_it_points_to(lake):
    # The restatement in a2 was accepted 03-01 23:00 UTC (18:00 New York): known on the 1st.
    assert _values(lake.load("facts", as_of="2024-03-01")) == {"1": 105.0, "2": 7.0}
    assert _values(lake.load("facts", as_of="2024-02-29")) == {"1": 100.0, "2": 7.0}
    before = datetime(2024, 3, 1, 17, 59, tzinfo=NEW_YORK)
    assert _values(lake.load("facts", as_of=before)) == {"1": 100.0, "2": 7.0}
    # A row its lookup finds nothing for is never known, but a plain read keeps it.
    assert _values(lake.load("facts", as_of="2030-01-01"))["1"] == 105.0
    assert "3" not in _values(lake.load("facts", as_of="2030-01-01"))
    assert _values(lake.load("facts")) == {"1": 105.0, "2": 7.0, "3": 1.0}


def test_versions_collapse_unless_asked_for(lake):
    every = lake.load("facts", versions=True)
    assert every.height == 4
    assert every.columns == list(FACTS.columns)
    known = lake.load("facts", as_of="2024-03-01", versions=True)
    assert sorted(known["accession"]) == ["a1", "a2", "b1"]


def test_a_dated_availability_without_a_lookup(lake):
    def values(**options):
        frame = lake.load("notices", **options)
        return dict(zip(frame["code"], frame["value"], strict=True))

    assert values(as_of=date(2024, 3, 31)) == {"X": 1.0, "Y": 3.0}
    assert values(as_of=date(2024, 4, 1)) == {"X": 2.0, "Y": 3.0}
    # Announced on 04-01: not yet known at noon that day.
    assert values(as_of=datetime(2024, 4, 1, 12, tzinfo=NEW_YORK)) == {"X": 1.0, "Y": 3.0}
    assert values() == {"X": 2.0, "Y": 3.0}


def test_an_instant_availability_on_its_own_dataset(lake):
    frame = lake.load("filings", as_of="2024-03-01")
    assert sorted(frame["accession"]) == ["a1", "a2", "b1"]
    assert lake.load("filings", as_of="2024-01-31").is_empty()


def test_as_of_is_refused_without_a_declaration(lake):
    with pytest.raises(ValueError, match="declares no availability"):
        lake.load("plain", as_of="2024-01-01")
