"""Partition period arithmetic (`equitylake_core.partitions`)."""

from datetime import date

import pytest

from equitylake_core.partitions import (
    granularity_of,
    parse_partition,
    partition_value,
    previous_partition,
    uses_hive,
)

# --- period arithmetic ------------------------------------------------------


@pytest.mark.parametrize(
    ("granularity", "expected"),
    [("day", "2024-06-03"), ("month", "2024-06"), ("quarter", "2024Q2"), ("year", "2024")],
)
def test_partition_value_per_granularity(granularity, expected):
    assert partition_value(date(2024, 6, 3), granularity) == expected


@pytest.mark.parametrize(
    ("value", "start", "end"),
    [
        ("2024-06-03", date(2024, 6, 3), date(2024, 6, 3)),
        ("2024-06", date(2024, 6, 1), date(2024, 6, 30)),
        ("2024-02", date(2024, 2, 1), date(2024, 2, 29)),  # leap year
        ("2024", date(2024, 1, 1), date(2024, 12, 31)),
        ("2016Q1", date(2016, 1, 1), date(2016, 3, 31)),
        ("2016Q2", date(2016, 4, 1), date(2016, 6, 30)),
        ("2016Q3", date(2016, 7, 1), date(2016, 9, 30)),
        ("2016Q4", date(2016, 10, 1), date(2016, 12, 31)),
        ("2024q1", date(2024, 1, 1), date(2024, 3, 31)),  # case-insensitive Q
    ],
)
def test_parse_partition_infers_period_from_shape(value, start, end):
    """Directories are self-describing so a granularity change needs no migration."""
    part = parse_partition(value)
    assert (part.start, part.end) == (start, end)


@pytest.mark.parametrize(
    "value", ["", "junk", "2024-13", "202", "2024-06-03-01", "bak.2024", "2016Q5", "2016Q"]
)
def test_parse_partition_rejects_non_periods(value):
    assert parse_partition(value) is None


@pytest.mark.parametrize(
    ("value", "granularity"),
    [
        ("2024-06-03", "day"),
        ("2024-06", "month"),
        ("2024", "year"),
        # Q1 starts in January and Q4 ends in December, so both brush against
        # the year test; a quarter read back as "month" would make every
        # report_period dataset disagree with the registry forever.
        ("2016Q1", "quarter"),
        ("2016Q2", "quarter"),
        ("2016Q4", "quarter"),
    ],
)
def test_granularity_of_reads_back_the_written_period(value, granularity):
    assert granularity_of(parse_partition(value)) == granularity


@pytest.mark.parametrize(
    ("value", "previous"),
    [
        ("2024-06-03", "2024-06-02"),
        ("2024-01-01", "2023-12-31"),
        ("2024-06", "2024-05"),
        ("2024-01", "2023-12"),
        ("2024Q2", "2024Q1"),
        ("2024Q1", "2023Q4"),
        ("2024", "2023"),
    ],
)
def test_previous_partition_crosses_period_boundaries(value, previous):
    assert previous_partition(parse_partition(value)) == previous


def test_only_day_values_can_be_hive_parsed():
    assert uses_hive("day") is True
    assert uses_hive("month") is False
    assert uses_hive("year") is False
