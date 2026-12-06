"""Shapes of the rules a dataset declares for choosing among rows of one key.

The rules themselves are the market's (``domain/evidence_rules``) and are
attached to each ``DatasetSpec``; ``domain/canonical``, the storage merge and
the DuckDB views apply them without naming a dataset.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass

import polars as pl


@dataclass(frozen=True)
class EvidenceRule:
    """One dataset's authority ordering, written once for both read paths.

    ``polars`` receives the frame schema and ``sql`` the column names (or the
    DuckDB ``DESCRIBE`` mapping); each returns ``None`` when the columns it
    needs are absent, and the caller then falls back to recency. A higher
    value wins in both forms. Keeping the pair side by side is what lets
    ``tests/unit/test_canonical_parity.py`` hold them to the same fixtures —
    the Python reader and the DuckDB views must never pick different rows.
    """

    polars: Callable[[pl.Schema], pl.Expr | None]
    sql: Callable[[Iterable[str] | Mapping[str, str]], str | None]


@dataclass(frozen=True)
class CarriedEvidence:
    """Evidence a later observation of the same terms must not erase.

    Within one primary key and identical ``terms``, the nearest earlier row
    whose evidence is valid lends ``columns`` to a row whose first column is
    empty. A row's own value is never rewritten.
    """

    #: The evidence columns, carried together; the first one says whether a
    #: row has its own.
    columns: tuple[str, ...]
    #: Columns beside the key that must be equal for evidence to carry.
    terms: tuple[str, ...]
    #: Which rows' evidence counts, as a Polars expression and as SQL.
    valid: Callable[[], pl.Expr]
    valid_sql: str
