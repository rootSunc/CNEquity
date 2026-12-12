"""Membership sources without weights must represent that absence explicitly."""

from datetime import date

import polars as pl


def index_members_as_of(frame: pl.DataFrame, as_of: date) -> pl.DataFrame:
    """Use one retained snapshot per index, never a member-by-member carry forward."""
    eligible = frame.filter(pl.col("as_of_date") <= as_of)
    dates = eligible.group_by("index_symbol").agg(pl.col("as_of_date").max())
    return eligible.join(dates, on=["index_symbol", "as_of_date"], how="inner")


#: The SQL twin of :func:`index_members_as_of`, installed with the views.
INDEX_MEMBERS_AS_OF_SQL = """
CREATE OR REPLACE MACRO index_constituents_as_of(as_of, index_symbols := NULL) AS TABLE (
    SELECT *
    FROM index_constituents
    WHERE as_of_date <= CAST(as_of AS DATE)
      AND (index_symbols IS NULL OR index_symbol IN (SELECT unnest(index_symbols)))
    QUALIFY as_of_date = MAX(as_of_date) OVER (PARTITION BY index_symbol)
)
"""
