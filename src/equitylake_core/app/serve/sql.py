"""Sandboxed read-only DuckDB SQL execution for lake web consoles.

Market packages register their own DuckDB views over a lake and pass the
connection to :func:`run_readonly_sql`, which enforces a single ``SELECT``
statement using DuckDB's own SQL parser, locks the connection to the lake's
read-only data directories with external access disabled, caps the returned
rows, and emits JSON-ready results.
"""

from __future__ import annotations

import os
import time
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from equitylake_core.app.serve.views import jsonable

__all__ = [
    "SQL_DEFAULT_LIMIT",
    "SQL_MAX_LIMIT",
    "SqlPreset",
    "guard_select",
    "lock_readonly_connection",
    "run_readonly_sql",
]

#: Default and maximum rows returned by an interactive console SQL query.
SQL_DEFAULT_LIMIT = 100
SQL_MAX_LIMIT = 500


@dataclass(frozen=True)
class SqlPreset:
    """One named read-only SQL example shown in a market console."""

    id: str
    title: str
    sql: str
    description: str = ""

    def as_dict(self) -> dict[str, str]:
        return {
            "id": self.id,
            "title": self.title,
            "sql": self.sql,
            "description": self.description,
        }


def guard_select(sql_text: str) -> str:
    """Enforce a single read-only ``SELECT`` statement using DuckDB's parser."""
    text = str(sql_text or "").strip()
    if not text:
        raise ValueError("SQL query must not be empty")
    try:
        statements = duckdb.extract_statements(text)
    except duckdb.Error as exc:
        raise ValueError(f"Could not parse SQL: {exc}") from exc
    if len(statements) != 1:
        raise ValueError(f"Expected a single SELECT statement, got {len(statements)}")
    if statements[0].type != duckdb.StatementType.SELECT:
        raise ValueError(f"Only SELECT queries are allowed (got {statements[0].type.name})")
    return text


def lock_readonly_connection(
    con: duckdb.DuckDBPyConnection,
    allowed_dirs: Iterable[Path | str],
) -> None:
    """Let SQL on *con* read files under *allowed_dirs* and nothing else, for good.

    A read-only catalog does not stop a table function reading any file the
    process can, or the network. Name the directories that hold the tables'
    data, not the lake's root: what sits beside the data (run records, job
    environments, settings) is not for a query. Memory and thread limits must
    be set on *con* before this call, which also locks its settings.
    """
    # The separator keeps the prefix match from also admitting a sibling
    # directory whose name merely starts the same.
    roots = [os.path.join(str(Path(path)), "") for path in allowed_dirs]
    con.execute("SET allowed_directories = ?", [roots])
    con.execute("SET enable_external_access = false")
    con.execute("SET autoinstall_known_extensions = false")
    con.execute("SET autoload_known_extensions = false")
    con.execute("SET allow_community_extensions = false")
    con.execute("SET lock_configuration = true")


def run_readonly_sql(
    con: duckdb.DuckDBPyConnection,
    sql_text: str,
    *,
    allowed_dirs: Iterable[Path | str],
    snapshot: int | None = None,
    limit: int = SQL_DEFAULT_LIMIT,
) -> dict[str, Any]:
    """Run a sandboxed read-only ``SELECT`` on *con* and return JSON-ready rows."""
    text = guard_select(sql_text)
    capped = max(1, min(int(limit), SQL_MAX_LIMIT))
    started = time.perf_counter()
    try:
        lock_readonly_connection(con, allowed_dirs)
        relation = con.sql(text)
        loaded = pl.from_arrow(relation.limit(capped).to_arrow_table())
        assert isinstance(loaded, pl.DataFrame)
        frame = loaded
        total_rows = relation.aggregate("count(*)").limit(1).fetchall()
        total = int(total_rows[0][0]) if total_rows else 0
    except duckdb.Error as exc:
        raise ValueError(f"Query failed: {exc}") from exc
    elapsed_ms = round((time.perf_counter() - started) * 1000.0, 1)
    return jsonable(
        {
            "sql": text,
            "snapshot": snapshot,
            "elapsed_ms": elapsed_ms,
            "columns": [{"name": col, "type": str(dtype)} for col, dtype in frame.schema.items()],
            "rows": [list(row) for row in frame.iter_rows()],
            "returned": frame.height,
            "total": total,
            "truncated": frame.height < total,
        }
    )
