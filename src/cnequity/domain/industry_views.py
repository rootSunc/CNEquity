"""Industry identities and Shenwan ↔ EastMoney evidence, as views over ``industry_members``.

An industry code is not an identity on its own. Shenwan reused code strings
when it replaced its 2014 taxonomy on 2021-07-30: of 161 level-3 code strings in
both versions, only 54% of the stocks under them kept the same string, so
``480101`` names a different industry before and after that date. EastMoney
board codes kept one name each over every snapshot seen (2026-07..10), so a
board code is its own identity.

``industry_taxonomy`` gives each industry ``industry_id = "{system}:{version}:{code}"``
— for example ``sw:2021:480101``, ``sw:2014:480101``, ``eastmoney:board:1279`` —
with its level, latest name, parent, and the first and last snapshot it
appeared in. Names are only what the source published: the Shenwan file has none.

``industry_crosswalk`` merges nothing. For each date on which both systems have
a full snapshot, each pair of industries at the same level that share members
gets a row with the member counts, the overlap, the Jaccard index and how much
of each side lies in the other, plus a ``relation`` read from those numbers.
Only same-day evidence counts: comparing snapshots months apart mixes real
reclassification into the mapping. Only stocks present in both snapshots that
day are compared, so a stock one source has not classified yet does not read
as disagreement. An EastMoney snapshot written before schema version 2 kept one
random level per stock and is never used as evidence.

Both are computed when read, so they follow the snapshot a reader pinned and
are never older than the members they come from (about 0.5 s over the whole
history).
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date

from equitylake_core.spec import ExtraView

#: First snapshot under Shenwan 2021 codes; 66% of stocks changed code on it.
SW_2021_FROM = date(2021, 7, 30)
LEFT, RIGHT = "sw", "eastmoney"
#: Members agree this closely: the two are the same industry.
EQUIVALENT = 0.95
#: This share of one side lies in the other: it is contained in it.
CONTAINED = 0.95
#: A partial overlap below this share of both sides is noise, not a relation.
MIN_SHARE = 0.10

_LEVELS = ("l1_code", "l1_name", "l2_code", "l2_name", "l3_code", "l3_name")

TAXONOMY_COLUMNS = {
    "industry_id": "VARCHAR",
    "classification_system": "VARCHAR",
    "version": "VARCHAR",
    "level": "TINYINT",
    "code": "VARCHAR",
    "name": "VARCHAR",
    "parent_id": "VARCHAR",
    "first_seen": "DATE",
    "last_seen": "DATE",
    "snapshots": "UINTEGER",
    "max_members": "UINTEGER",
    "names_seen": "UINTEGER",
}

CROSSWALK_COLUMNS = {
    "evidence_date": "DATE",
    "level": "TINYINT",
    "left_id": "VARCHAR",
    "right_id": "VARCHAR",
    "right_name": "VARCHAR",
    "left_members": "UINTEGER",
    "right_members": "UINTEGER",
    "overlap": "UINTEGER",
    "jaccard": "DOUBLE",
    "left_in_right": "DOUBLE",
    "right_in_left": "DOUBLE",
    "relation": "VARCHAR",
    "best_for_left": "BOOLEAN",
    "best_for_right": "BOOLEAN",
}


def _empty(columns: dict[str, str]) -> str:
    return "SELECT " + ", ".join(f"NULL::{t} AS {c}" for c, t in columns.items()) + " WHERE FALSE"


def _version(day: str) -> str:
    return (
        f"CASE WHEN classification_system = '{LEFT}' THEN "
        f"CASE WHEN {day} >= DATE '{SW_2021_FROM}' THEN '2021' ELSE '2014' END "
        "ELSE 'board' END"
    )


def _levels(source: str) -> str:
    """One row per member, level and industry id, from rows carrying all three levels."""
    return f"""
        SELECT m.classification_system, m.as_of_date, m.symbol, lv.level,
               CASE lv.level WHEN 1 THEN m.l1_code WHEN 2 THEN m.l2_code ELSE m.l3_code END
                   AS code,
               CASE lv.level WHEN 1 THEN m.l1_name WHEN 2 THEN m.l2_name ELSE m.l3_name END
                   AS name,
               CASE lv.level WHEN 2 THEN m.l1_code WHEN 3 THEN m.l2_code END AS parent_code,
               {_version("m.as_of_date")} AS version
        FROM {source} m
        CROSS JOIN (VALUES (1::TINYINT), (2::TINYINT), (3::TINYINT)) lv(level)
        """


def taxonomy_sql(columns: Callable[[str], set[str]]) -> str:
    """One row per industry identity in ``industry_members``."""
    if not set(_LEVELS) <= columns("industry_members"):
        return _empty(TAXONOMY_COLUMNS)
    return f"""
        WITH long AS (
            SELECT *,
                   classification_system || ':' || version || ':' || code AS industry_id,
                   classification_system || ':' || version || ':' || parent_code AS parent_id
            FROM ({_levels("industry_members")})
            WHERE code IS NOT NULL
        ),
        parent AS (
            -- The parent seen for most of the industry's life, not one stray row.
            SELECT industry_id, parent_id
            FROM (SELECT industry_id, parent_id, count(*) AS n FROM long
                  WHERE parent_id IS NOT NULL GROUP BY ALL)
            QUALIFY row_number() OVER (PARTITION BY industry_id ORDER BY n DESC, parent_id) = 1
        ),
        sizes AS (
            SELECT industry_id, max(n)::UINTEGER AS max_members
            FROM (SELECT industry_id, as_of_date, count(DISTINCT symbol) AS n
                  FROM long GROUP BY ALL)
            GROUP BY ALL
        ),
        ids AS (
            SELECT industry_id,
                   any_value(classification_system) AS classification_system,
                   any_value(version) AS version,
                   arg_min(level, as_of_date) AS level,
                   any_value(code) AS code,
                   arg_max(name, as_of_date) FILTER (WHERE name IS NOT NULL) AS name,
                   min(as_of_date) AS first_seen,
                   max(as_of_date) AS last_seen,
                   count(DISTINCT as_of_date)::UINTEGER AS snapshots,
                   count(DISTINCT name)::UINTEGER AS names_seen
            FROM long GROUP BY industry_id
        )
        SELECT {", ".join(f"{c}::{t} AS {c}" for c, t in TAXONOMY_COLUMNS.items())}
        FROM ids LEFT JOIN parent USING (industry_id) JOIN sizes USING (industry_id)
        ORDER BY classification_system, version, level, code
        """


def crosswalk_sql(columns: Callable[[str], set[str]]) -> str:
    """Same-level overlap evidence between Shenwan and EastMoney on every date both are full."""
    present = columns("industry_members")
    if not {*_LEVELS, "data_version"} <= present:
        return _empty(CROSSWALK_COLUMNS)
    return f"""
        WITH full_days AS (
            -- A Shenwan snapshot, and an EastMoney one that holds every level.
            SELECT as_of_date FROM industry_members WHERE classification_system = '{LEFT}'
            INTERSECT
            SELECT as_of_date FROM industry_members
            WHERE classification_system = '{RIGHT}'
            GROUP BY as_of_date HAVING NOT bool_or(data_version = 'v1')
        ),
        both_systems AS (
            SELECT as_of_date, symbol FROM industry_members
            JOIN full_days USING (as_of_date)
            WHERE classification_system IN ('{LEFT}', '{RIGHT}')
            GROUP BY ALL HAVING count(DISTINCT classification_system) = 2
        ),
        members AS (
            SELECT m.* FROM industry_members m JOIN both_systems USING (as_of_date, symbol)
        ),
        ids AS (
            SELECT as_of_date, level, symbol, classification_system, name,
                   classification_system || ':' || version || ':' || code AS id
            FROM ({_levels("members")})
            WHERE code IS NOT NULL
        ),
        left_side AS (SELECT * FROM ids WHERE classification_system = '{LEFT}'),
        right_side AS (SELECT * FROM ids WHERE classification_system = '{RIGHT}'),
        left_sizes AS (
            SELECT as_of_date, level, id AS left_id, count(*)::UINTEGER AS left_members
            FROM left_side GROUP BY ALL
        ),
        right_sizes AS (
            SELECT as_of_date, level, id AS right_id, count(*)::UINTEGER AS right_members,
                   min(name) AS right_name
            FROM right_side GROUP BY ALL
        ),
        pairs AS (
            SELECT l.as_of_date, l.level, l.id AS left_id, r.id AS right_id,
                   count(*)::UINTEGER AS overlap
            FROM left_side l JOIN right_side r USING (as_of_date, level, symbol)
            GROUP BY ALL
        ),
        scored AS (
            SELECT p.*, left_members, right_members, right_name,
                   overlap / (left_members + right_members - overlap) AS jaccard,
                   overlap / left_members AS left_in_right,
                   overlap / right_members AS right_in_left
            FROM pairs p
            JOIN left_sizes USING (as_of_date, level, left_id)
            JOIN right_sizes USING (as_of_date, level, right_id)
        ),
        related AS (
            SELECT *,
                   CASE WHEN jaccard >= {EQUIVALENT} THEN 'equivalent'
                        WHEN left_in_right >= {CONTAINED} THEN 'left_within_right'
                        WHEN right_in_left >= {CONTAINED} THEN 'right_within_left'
                        ELSE 'partial' END AS relation
            FROM scored
        ),
        kept AS (
            SELECT * FROM related
            WHERE relation <> 'partial' OR left_in_right >= {MIN_SHARE}
                  OR right_in_left >= {MIN_SHARE}
        )
        SELECT as_of_date::DATE AS evidence_date, level::TINYINT AS level, left_id, right_id,
               right_name, left_members, right_members, overlap, jaccard, left_in_right,
               right_in_left, relation,
               jaccard = max(jaccard) OVER (PARTITION BY as_of_date, level, left_id)
                   AS best_for_left,
               jaccard = max(jaccard) OVER (PARTITION BY as_of_date, level, right_id)
                   AS best_for_right
        FROM kept
        ORDER BY evidence_date, level, left_id, jaccard DESC
        """


INDUSTRY_TAXONOMY_VIEW = ExtraView("industry_taxonomy", ("industry_members",), taxonomy_sql)
INDUSTRY_CROSSWALK_VIEW = ExtraView("industry_crosswalk", ("industry_members",), crosswalk_sql)
