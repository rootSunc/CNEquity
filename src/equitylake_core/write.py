"""One write to the lake: partition replacements, checks and records, committed as one snapshot.

A writer prepares Parquet files for the partitions it changes, then hands
them to a :class:`Write`. On commit, inside one catalog transaction, each
partition's rows are replaced by the files' rows, every check runs against
the result, and the records (who wrote what, and why) are appended. Readers
see all of it at once, or, if anything fails, none of it.

A partition is named by a SQL predicate over the table's columns, not by a
directory: the catalog lays its files out by its own rules. Files whose rows
fall outside their predicate are refused, so a replacement can never touch a
partition it did not name.

A replacement never leaves a delete file. The data files that hold the
replaced rows are dropped whole, and the rows of those files the predicate
does not select are written again beside the new ones. The snapshot the
commit makes is therefore file-complete as it stands (see
``equitylake_core.catalog``); a catalog transaction cannot both write and
compact, so folding deletions afterwards would take a second snapshot.

A :class:`Swap` is the cheaper form, for a writer that produces the table's
data files itself: files it has placed under the lake's data path are
registered as they are, and the files they replace are dropped whole. Nothing
is rewritten, so a row is written once, by the writer. The catalog checks
only that a file's columns fit the table (:meth:`Catalog.file_fits`); that a
file's rows belong where the writer says is the writer's to check.

A table a write names with :meth:`Write.create` exists, with the declared
column types, before anything else in the write runs. Without it a table is
made from the first files written to it and takes their types.
"""

from __future__ import annotations

import os
import shutil
from collections.abc import Callable, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path

from equitylake_core.catalog import (
    FILENAME,
    Catalog,
    TransactionOutcome,
    file_key,
    files_literal,
    quote_identifier,
    quote_literal,
)

__all__ = [
    "Check",
    "digest_algorithm",
    "files_digest",
    "Record",
    "Replacement",
    "rows_digest",
    "RowsDigest",
    "Swap",
    "Write",
    "WriteRejected",
    "WriteResult",
]


class WriteRejected(RuntimeError):
    """A replacement or a check refused the write; nothing was committed."""


@dataclass(frozen=True)
class Replacement:
    table: str
    files: tuple[str, ...]
    #: Selects the rows being replaced; ``None`` replaces the whole table.
    where: str | None = None
    order_by: tuple[str, ...] = ()
    #: Partition expressions for a table this write creates, e.g. ``year(trade_date)``.
    partitioned_by: tuple[str, ...] = ()


@dataclass(frozen=True)
class Swap:
    table: str
    #: Parquet files under the lake's data path, registered as data files of the table.
    add: tuple[str, ...] = ()
    #: Data files of the table (as ``filename`` reports them), dropped whole.
    remove: tuple[str, ...] = ()
    #: The declared columns (name, SQL type): a table this creates, and a column
    #: it adds, takes the declared type rather than the one a file happens to have.
    columns: tuple[tuple[str, str], ...] = ()


#: A check gets the catalog inside the open transaction and returns a refusal, or ``None``.
Check = Callable[[Catalog], "str | None"]
#: A record is a row, or a function that builds it inside the open transaction.
Record = "dict[str, object] | Callable[[Catalog], dict[str, object]]"


@dataclass(frozen=True)
class WriteResult:
    snapshot: int
    #: Rows each table holds inside the replaced partitions after the write.
    rows: dict[str, int]


@dataclass(frozen=True)
class RowsDigest:
    """What a set of rows holds, whatever files hold them and in whatever order."""

    rows: int
    digest: str
    #: Row hashes are DuckDB's, and a new DuckDB may hash differently: a digest
    #: is comparable only with one computed by the same algorithm.
    algorithm: str


def digest_algorithm() -> str:
    import duckdb

    return "duckdb-" + ".".join(duckdb.__version__.split(".")[:2]) + "/count+xor+sum"


def rows_digest(
    catalog: Catalog, table: str, *, where: str | None = None, snapshot: int | None = None
) -> RowsDigest:
    """The digest of *table*'s rows selected by *where*, now or at *snapshot*.

    One hash per row over every column in name order, combined by XOR and by
    sum with the row count, so file layout and row order do not matter and a
    pair of duplicated rows cannot cancel out. A write records it for the
    partitions it replaces; computing it again at the write's snapshot proves
    the stored rows are still the ones that were published.
    """
    name = quote_identifier(table)
    at = "" if snapshot is None else f" AT (VERSION => {int(snapshot)})"
    columns = sorted(
        row[0] for row in catalog.execute(f"DESCRIBE SELECT * FROM {name}{at}").fetchall()
    )
    row = "hash(" + ", ".join(quote_identifier(column) for column in columns) + ")"
    scope = f" WHERE {where}" if where else ""
    count, xor, total = catalog.execute(
        f"SELECT count(*), bit_xor({row})::VARCHAR, sum({row}::HUGEINT)::VARCHAR "
        f"FROM {name}{at}{scope}"
    ).fetchone()
    return RowsDigest(int(count), f"{count}:{xor or 0}:{total or 0}", digest_algorithm())


def files_digest(catalog: Catalog, table: str, files: Sequence[str | Path]) -> RowsDigest:
    """The digest of the rows the data files *files* give *table*.

    The same value :func:`rows_digest` computes for those rows through the
    catalog: each file is read with the table's columns and types, a column a
    file lacks being NULL. For a writer that registered the files itself and
    knows which hold the rows it published, this reads only them; asking the
    catalog would have it plan a scan over every file of the table.
    """
    if not files:
        return RowsDigest(0, "0:0:0", digest_algorithm())
    name = quote_identifier(table)
    types = [(row[0], row[1]) for row in catalog.execute(f"DESCRIBE {name}").fetchall()]
    listed = ", ".join(quote_literal(Path(path).as_posix()) for path in files)
    scan = f"read_parquet([{listed}], union_by_name => true, hive_partitioning => false)"
    present = {row[0] for row in catalog.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()}
    row = (
        "hash("
        + ", ".join(
            f"CAST({quote_identifier(column) if column in present else 'NULL'} AS {kind})"
            for column, kind in sorted(types)
        )
        + ")"
    )
    count, xor, total = catalog.execute(
        f"SELECT count(*), bit_xor({row})::VARCHAR, sum({row}::HUGEINT)::VARCHAR FROM {scan}"
    ).fetchone()
    return RowsDigest(int(count), f"{count}:{xor or 0}:{total or 0}", digest_algorithm())


@dataclass
class Write:
    catalog: Catalog
    creations: list[tuple[str, tuple[tuple[str, str], ...]]] = field(default_factory=list)
    replacements: list[Replacement] = field(default_factory=list)
    swaps: list[Swap] = field(default_factory=list)
    checks: list[tuple[str, Check]] = field(default_factory=list)
    records: list[tuple[str, Record]] = field(default_factory=list)
    frames: list[tuple[str, object]] = field(default_factory=list)
    drops: list[str] = field(default_factory=list)
    outcome: TransactionOutcome = field(default_factory=TransactionOutcome, init=False)
    placed: list[Path] = field(default_factory=list, init=False)

    def __enter__(self) -> Write:
        return self

    def __exit__(self, *exc: object) -> None:
        if self.outcome.status == "not_committed":
            for path in self.placed:
                path.unlink(missing_ok=True)

    def place(
        self,
        source: Path,
        target: Path,
        *,
        conform_to: str | None = None,
        types: Mapping[str, str] | None = None,
    ) -> None:
        """Place an immutable file for this write, reclaiming it on a confirmed rollback.

        With *conform_to*, the file is written again with that table's column
        types, or with *types* (name to SQL type) for a table not created yet.
        """
        if self.outcome.status != "not_committed":
            raise ValueError("open a new write to place more files")
        self.placed.append(target)
        if conform_to is not None:
            self.catalog.conform_file(
                conform_to, source, target, types=None if types is None else dict(types)
            )
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.link(source, target)
            except OSError:
                shutil.copy2(source, target)
        if os.name != "nt":  # Windows also checks the read-only bit when removing a file.
            target.chmod(0o444)

    def create(self, table: str, columns: Mapping[str, str]) -> None:
        """Make *table* with *columns* (name to SQL type) first in this write, unless it exists."""
        self.creations.append((table, tuple(columns.items())))

    def replace(
        self,
        table: str,
        files: Sequence[str | Path],
        *,
        where: str | None = None,
        order_by: Sequence[str] = (),
        partitioned_by: Sequence[str] = (),
    ) -> None:
        """Make *files* the rows of *table* selected by *where* (no files: delete them)."""
        self.replacements.append(
            Replacement(
                table,
                tuple(Path(path).as_posix() for path in files),
                where,
                tuple(order_by),
                tuple(partitioned_by),
            )
        )

    def swap(
        self,
        table: str,
        *,
        add: Sequence[str | Path] = (),
        remove: Sequence[str | Path] = (),
        columns: Mapping[str, str] | None = None,
    ) -> None:
        """Register the files *add* as data files of *table* and drop the files *remove* whole.

        *columns* are the table's declared columns (name to SQL type): a table
        this creates, or a column it adds, gets the declared type.
        """
        self.swaps.append(
            Swap(
                table,
                tuple(Path(path).as_posix() for path in add),
                tuple(Path(path).as_posix() for path in remove),
                tuple((columns or {}).items()),
            )
        )

    def drop(self, table: str) -> None:
        """Remove *table* in this write; earlier snapshots keep its files until they expire."""
        self.drops.append(table)

    def check(self, name: str, check: Check) -> None:
        self.checks.append((name, check))

    def record(self, table: str, row: Record) -> None:
        """Append *row* to the metadata table *table* in the same snapshot.

        A function is called after the replacements and the checks, inside the
        transaction, so a row can describe the rows that are about to commit.
        """
        self.records.append((table, row if callable(row) else dict(row)))

    def record_frame(self, table: str, frame) -> None:
        """Append a frame of records in the same snapshot, matching columns by name."""
        if not frame.is_empty():
            self.frames.append((table, frame.to_arrow()))

    def commit(self, *, message: str | None = None) -> WriteResult:
        if self.placed and self.outcome.status != "not_committed":
            raise ValueError("open a new write to publish more files")
        if not (self.replacements or self.swaps or self.records or self.frames or self.drops):
            raise ValueError("nothing to write")
        rows: dict[str, int] = {}
        with ExitStack() as inputs:
            frame_inputs = []
            if self.frames:
                self.catalog.con.abort()
            for index, (table, arrow) in enumerate(self.frames):
                name = f"_el_records_{index}"
                self.catalog.con.register(name, arrow)
                inputs.callback(self.catalog.con.unregister, name)
                frame_inputs.append((table, name))
            inputs.enter_context(self.catalog.transaction(message=message, outcome=self.outcome))
            for table in self.drops:
                self.catalog.execute(f"DROP TABLE IF EXISTS {quote_identifier(table)}")
            for table, columns in self.creations:
                if not self.catalog.has_table(table):
                    listed = ", ".join(f"{quote_identifier(name)} {kind}" for name, kind in columns)
                    self.catalog.execute(f"CREATE TABLE {quote_identifier(table)} ({listed})")
            for item in self.replacements:
                rows[item.table] = rows.get(item.table, 0) + _apply(self.catalog, item)
            for swap in self.swaps:
                rows[swap.table] = rows.get(swap.table, 0) + apply_swap(self.catalog, swap)
            for name, check in self.checks:
                refusal = check(self.catalog)
                if refusal:
                    raise WriteRejected(f"{name}: {refusal}")
            for table, row in self.records:
                _append(self.catalog, table, row(self.catalog) if callable(row) else row)
            for table, name in frame_inputs:
                self.catalog.execute(
                    f"INSERT INTO {quote_identifier(table)} BY NAME SELECT * FROM {name}"
                )
        snapshot = self.catalog.snapshot()
        # A replacement leaves no delete file. A table that already carried
        # one (written by something else) is folded here, in a later snapshot.
        for table in dict.fromkeys(item.table for item in self.replacements):
            if self.catalog.has_deletes(table):
                self.catalog.fold_deletes(table)
        return WriteResult(snapshot, rows)


def _scan(files: tuple[str, ...]) -> str:
    listed = ", ".join(quote_literal(path) for path in files)
    return f"read_parquet([{listed}], union_by_name => true, hive_partitioning => false)"


def _apply(catalog: Catalog, item: Replacement) -> int:
    table = quote_identifier(item.table)
    order = (
        " ORDER BY " + ", ".join(quote_identifier(column) for column in item.order_by)
        if item.order_by
        else ""
    )
    if not catalog.has_table(item.table):
        if not item.files:
            return 0
        catalog.execute(f"CREATE TABLE {table} AS SELECT * FROM {_scan(item.files)}{order}")
        if item.partitioned_by:
            catalog.execute(
                f"ALTER TABLE {table} SET PARTITIONED BY ({', '.join(item.partitioned_by)})"
            )
        return catalog.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    incoming = (
        catalog.execute(f"SELECT count(*) FROM {_scan(item.files)}").fetchone()[0]
        if item.files
        else 0
    )
    if item.files:
        _add_missing_columns(catalog, item.table, item.files)
    if item.where is None:
        catalog.execute(f"DELETE FROM {table}")
        if item.files:
            catalog.execute(f"INSERT INTO {table} BY NAME SELECT * FROM {_scan(item.files)}{order}")
        return incoming
    # The files holding rows of this partition, as they were before this write.
    held = [
        row[0]
        for row in catalog.execute(
            f"SELECT DISTINCT {FILENAME} FROM {table} WHERE {item.where}"
        ).fetchall()
    ]
    listed = files_literal(held)
    if held:
        # Rows of those files outside the partition are written again, in the
        # order they already have (sorting them with the new rows would cost a
        # sort of every file touched). A row the predicate cannot decide (NULL)
        # was never selected, so it stays.
        catalog.execute(
            f"INSERT INTO {table} SELECT * FROM {table} "
            f"WHERE {FILENAME} IN ({listed}) AND ({item.where}) IS NOT TRUE"
        )
    if item.files:
        catalog.execute(f"INSERT INTO {table} BY NAME SELECT * FROM {_scan(item.files)}{order}")
    if held:
        # Every row of a file: the catalog drops the file, with no delete file.
        catalog.execute(f"DELETE FROM {table} WHERE {FILENAME} IN ({listed})")
    selected = catalog.execute(f"SELECT count(*) FROM {table} WHERE {item.where}").fetchone()[0]
    if selected != incoming:
        raise WriteRejected(
            f"{item.table}: {incoming - selected} of {incoming} row(s) fall outside "
            f"the partition they replace ({item.where})"
        )
    return incoming


def apply_swap(catalog: Catalog, item: Swap) -> int:
    """Inside an open transaction: drop *item.remove* whole and register *item.add*.

    Returns the rows registered.
    """
    table = quote_identifier(item.table)
    added = (
        catalog.execute(f"SELECT count(*) FROM {_scan(item.add)}").fetchone()[0] if item.add else 0
    )
    if not catalog.has_table(item.table):
        if item.remove:
            raise WriteRejected(f"{item.table}: no such table to drop files from")
        if not item.add:
            return 0
        if item.columns:
            listed = ", ".join(f"{quote_identifier(name)} {kind}" for name, kind in item.columns)
            catalog.execute(f"CREATE TABLE {table} ({listed})")
            _add_missing_columns(catalog, item.table, item.add)
        else:
            catalog.execute(f"CREATE TABLE {table} AS SELECT * FROM {_scan(item.add)} LIMIT 0")
    elif item.add:
        _add_missing_columns(catalog, item.table, item.add, dict(item.columns))
    if item.remove:
        listed = files_literal(item.remove)
        wanted = len({file_key(path) for path in item.remove})
        known = catalog.execute(
            f"SELECT count(DISTINCT {FILENAME}) FROM {table} WHERE {FILENAME} IN ({listed})"
        ).fetchone()[0]
        if known != wanted:
            raise WriteRejected(
                f"{item.table}: {wanted - known} file(s) to drop are not "
                "data files of the table any more"
            )
        # Every row of a file: the catalog drops the file, with no delete file.
        catalog.execute(f"DELETE FROM {table} WHERE {FILENAME} IN ({listed})")
    for path in item.add:
        catalog.register_file(item.table, path)
    return added


def _add_missing_columns(
    catalog: Catalog,
    table: str,
    files: tuple[str, ...],
    declared: Mapping[str, str] | None = None,
) -> None:
    """Add each column the files have and the table lacks: its declared type, else the file's."""
    present = {row[0] for row in catalog.execute(f"DESCRIBE {quote_identifier(table)}").fetchall()}
    for name, kind, *_ in catalog.execute(f"DESCRIBE SELECT * FROM {_scan(files)}").fetchall():
        if name not in present:
            kind = (declared or {}).get(name, kind)
            catalog.execute(
                f"ALTER TABLE {quote_identifier(table)} ADD COLUMN {quote_identifier(name)} {kind}"
            )


def _sql_type(value: object) -> str:
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, int):
        return "BIGINT"
    if isinstance(value, float):
        return "DOUBLE"
    return "VARCHAR"


def _append(catalog: Catalog, table: str, row: dict[str, object]) -> None:
    name = quote_identifier(table)
    if not catalog.has_table(table):
        columns = ", ".join(
            f"{quote_identifier(key)} {_sql_type(value)}" for key, value in row.items()
        )
        catalog.execute(f"CREATE TABLE {name} ({columns})")
    else:
        present = {r[0] for r in catalog.execute(f"DESCRIBE {name}").fetchall()}
        for key, value in row.items():
            if key not in present:
                catalog.execute(
                    f"ALTER TABLE {name} ADD COLUMN {quote_identifier(key)} {_sql_type(value)}"
                )
    keys = list(row)
    columns = ", ".join(quote_identifier(key) for key in keys)
    marks = ", ".join("?" for _ in keys)
    catalog.execute(f"INSERT INTO {name} ({columns}) VALUES ({marks})", [row[key] for key in keys])
