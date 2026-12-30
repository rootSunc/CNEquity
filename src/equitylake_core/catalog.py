"""The lake catalog: immutable Parquet files plus one transactional catalog database.

A lake directory holds ``catalog.sqlite`` (which files belong to which
snapshot) and ``data/`` (the files). Every committed write is one snapshot,
and the snapshot number is the version of the whole lake: a reader pins one
integer and gets a consistent set of tables.

Every table is kept *file-complete*: its rows are exactly the rows of the
data files the catalog lists for it. Small writes are not inlined into the
catalog database, and deletions are folded back into rewritten files right
after the write. A reader can then hand the file list to any Parquet engine
(Polars here) and get the table, with that engine's own predicate pushdown.
``data_files`` checks the property before returning a list.

The catalog database is SQLite in WAL mode. In the default journal mode a
reader that holds a result open blocks the writer's commit; a DuckDB-file
catalog cannot be read by another process while a writer has it attached.
"""

from __future__ import annotations

import os
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import duckdb

from equitylake_core.extensions import ensure_extensions
from equitylake_core.lock import LAKE_LOCK_TIMEOUT, lake_lock, lake_operation, snapshot_lock

__all__ = [
    "ALIAS",
    "backup_sqlite",
    "Catalog",
    "CATALOG_FILE",
    "catalog_needs_initialization",
    "CatalogError",
    "copy_catalog",
    "DATA_DIR",
    "DataFile",
    "FILENAME",
    "files_literal",
    "ImportResult",
    "KNOWN_METADATA_FORMATS",
    "lake_data_root",
    "METADATA",
    "pinned_snapshots",
    "read_snapshot",
    "quote_identifier",
    "quote_literal",
    "REVISIONS_TABLE",
    "TransactionOutcome",
]

CATALOG_FILE = "catalog.sqlite"
REVISIONS_TABLE = "_revisions"
DATA_DIR = "data"
#: In a lake directory that has no data of its own: the data directory it reads.
DATA_LINK = "data.at"
ALIAS = "lake"
METADATA = f"__ducklake_metadata_{ALIAS}"


_INTEGERS = ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT")


def _widens(found: str, wanted: str) -> bool:
    """Whether a file column of type *found* is read exactly as a table column of type *wanted*."""
    if found == wanted:
        return True
    if found in _INTEGERS and wanted in _INTEGERS:
        return _INTEGERS.index(found) < _INTEGERS.index(wanted)
    return found == "FLOAT" and wanted == "DOUBLE"


#: Layouts of the catalog database whose per-file statistics this code reads
#: directly. Anything else is read through the files' footers instead.
KNOWN_METADATA_FORMATS = frozenset({"1.1"})


def lake_data_root(root: str | Path) -> Path:
    """The directory holding the data files of the lake at *root*."""
    link = Path(root) / DATA_LINK
    if link.is_file():
        return Path(link.read_text(encoding="utf-8").strip())
    return Path(root).expanduser().resolve() / DATA_DIR


def copy_catalog(source: str | Path, target: str | Path) -> None:
    """Make *target* a lake whose catalog is a copy of *source*'s and whose files are *source*'s.

    What is written to the copy changes only the copy's catalog: a table
    there can gain and drop files without *source* seeing any of it, and no
    data file is copied. A file registered in the copy is placed in
    *source*'s data directory, where it belongs to no snapshot of *source*;
    the caller removes it when the copy is done with. Never expire snapshots
    or clean up files through the copy: the files are not its own.
    """
    source, target = Path(source), Path(target)
    target.mkdir(parents=True, exist_ok=True)
    (target / CATALOG_FILE).unlink(missing_ok=True)
    backup_sqlite(source / CATALOG_FILE, target / CATALOG_FILE, wal=True)
    (target / DATA_LINK).write_text(lake_data_root(source).as_posix(), encoding="utf-8")


#: Run by :func:`_sqlite_in_child`. ``backup SRC DST WAL`` copies a consistent
#: snapshot of SRC (opened read-only) to DST; ``wal PATH`` switches PATH to WAL.
_SQLITE_CHILD = r"""
import sqlite3, sys
from contextlib import closing
from pathlib import Path
from urllib.parse import quote

op = sys.argv[1]
if op == "backup":
    uri = "file:" + quote(Path(sys.argv[2]).as_posix(), safe="/:") + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as src, closing(sqlite3.connect(sys.argv[3])) as dst:
        src.backup(dst)
        if sys.argv[4] == "1":
            dst.execute("PRAGMA journal_mode=WAL")
elif op == "wal":
    with closing(sqlite3.connect(sys.argv[2])) as con:
        print(con.execute("PRAGMA journal_mode=WAL").fetchone()[0])
"""


def _sqlite_in_child(*args: str) -> str:
    """Run an operation on a catalog database with Python's SQLite, in a child process.

    DuckDB reads the catalog through its own bundled SQLite. POSIX record locks
    belong to the process, and a second SQLite library in the same process
    does not know the first one holds them: closing its connection releases
    every lock this process has on the file, DuckDB's too. Another process then
    opens the catalog believing it is the only user, resets the shared-memory
    file DuckDB has mapped, and this process dies with SIGBUS on its next read
    (the daily runs of 2026-11-24 to 11-27 died this way after compact). The
    child's locks are its own.

    The child does not inherit stdin. A console job's stdin is the pipe from
    its executor, and on Windows a child that inherits that pipe can stall
    before it runs.
    """
    import subprocess
    import sys

    done = subprocess.run(
        [sys.executable, "-I", "-c", _SQLITE_CHILD, *args],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=False,
    )
    if done.returncode != 0:
        detail = (done.stderr.strip().splitlines() or ["no output"])[-1]
        raise CatalogError(f"catalog database {args[0]} of {args[1]} failed: {detail}")
    return done.stdout.strip()


def backup_sqlite(source: str | Path, target: str | Path, *, wal: bool = False) -> None:
    """Copy a consistent snapshot of the SQLite database *source* to *target*.

    The backup API copies a consistent snapshot even while a writer commits;
    a file copy can catch a torn page or miss what is still in the WAL. It
    runs in a child process, so a catalog this process has open through DuckDB
    keeps its locks (:func:`_sqlite_in_child`). *wal* leaves the copy in WAL
    mode, as a catalog must be.
    """
    _sqlite_in_child("backup", str(Path(source)), str(Path(target)), "1" if wal else "0")


#: Where a lake's catalog connection spills, under the lake (not the working directory).
TEMP_DIR = Path("staging") / "duckdb-tmp"


class CatalogError(RuntimeError):
    """The lake directory is missing, or is not a lake."""


@dataclass
class TransactionOutcome:
    """Whether files staged for a transaction can be discarded after an exception."""

    status: Literal["not_committed", "unknown", "committed"] = "not_committed"


@dataclass(frozen=True)
class DataFile:
    """One data file of a file-complete table, with the range of one column in it."""

    path: str
    rows: int
    bytes: int
    # Smallest and largest value of the column asked about, as the catalog
    # records them (text); ``None`` when the file has no statistics for it.
    low: str | None = None
    high: str | None = None


@dataclass(frozen=True)
class ImportResult:
    table: str
    rows: int
    snapshot: int


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


#: A row's data file in the one spelling the lake compares: DuckLake on Windows
#: reports a registered ``C:/lake/x.parquet`` back as ``C:\lake\x.parquet``.
FILENAME = "replace(filename, '\\', '/')"


def file_key(path: str | Path) -> str:
    """*path* spelled as :data:`FILENAME` spells a data file."""
    return str(path).replace("\\", "/")


def files_literal(paths: Sequence[str | Path]) -> str:
    """*paths* as a SQL list to compare with :data:`FILENAME`."""
    return ", ".join(quote_literal(file_key(path)) for path in paths)


def catalog_needs_initialization(path: Path) -> bool:
    """A missing database or an empty SQLite file from an interrupted first open."""
    # Read from the file, never opened with Python's SQLite: a process that
    # has the catalog open through DuckDB would lose its locks on it
    # (:func:`_sqlite_in_child`). A writer opens the lake this way on every
    # publish.
    if not path.exists():
        return True
    try:
        with path.open("rb") as handle:
            head = handle.read(108)
        wal = path.with_name(path.name + "-wal")
        wal_size = wal.stat().st_size if wal.exists() else 0
    except OSError:
        return False
    if not head:
        return True
    # Only a known empty database can be initialized; attach reports any
    # problem opening an existing catalog. Pages still in a WAL may hold the
    # schema, so a database with one is not known to be empty.
    if len(head) < 108 or not head.startswith(b"SQLite format 3\x00") or wal_size:
        return False
    pages = int.from_bytes(head[28:32], "big")
    # Page 1 holds the schema table: a leaf table page (13) with no cells.
    return pages <= 1 and head[100] == 13 and int.from_bytes(head[103:105], "big") == 0


def _enable_wal(path: Path) -> None:
    """Journal mode is stored in the database file; set it before the first table exists."""
    mode = _sqlite_in_child("wal", str(path))
    if str(mode).lower() != "wal":
        raise CatalogError(f"could not switch {path} to WAL journal mode (got {mode})")


#: Read-only catalogs whose latest snapshot is held for the current block; see
#: :func:`pinned_snapshots`.
_PINNED: ContextVar[dict | None] = ContextVar("equitylake_pinned_snapshots", default=None)
_LIST_MISS = object()
_READ_VERSIONS: ContextVar[dict[Path, int] | None] = ContextVar("read_versions", default=None)


@dataclass
class _SnapshotReader:
    catalog: Catalog | None
    pid: int
    thread: int


_READER: ContextVar[_SnapshotReader | None] = ContextVar("snapshot_reader", default=None)


def _snapshot_reader(root: Path) -> Catalog | None:
    """Borrow only the current thread's live, read-only snapshot connection."""
    reader = _READER.get()
    if reader is None or reader.pid != os.getpid() or reader.thread != threading.get_ident():
        return None
    catalog = reader.catalog
    if catalog is None or catalog.root != root:
        return None
    return catalog


@contextmanager
def read_snapshot(root: str | Path, snapshot: int) -> Iterator[None]:
    """Pin all default catalog reads of this root, including newly opened readers."""
    key = Path(root).expanduser().resolve()
    versions = _READ_VERSIONS.get() or {}
    if versions.get(key, snapshot) != snapshot:
        raise ValueError("conflicting snapshot for an already pinned lake")
    with Catalog(key, read_only=True) as catalog, catalog.pin_snapshot(snapshot):
        token = _READ_VERSIONS.set({**versions, key: snapshot})
        reader = _SnapshotReader(catalog, os.getpid(), threading.get_ident())
        binding = _READER.set(reader)
        try:
            yield
        finally:
            # Copied contexts can outlive the pin. Never retain a closed connection.
            reader.catalog = None
            _READER.reset(binding)
            _READ_VERSIONS.reset(token)


@contextmanager
def pinned_snapshots() -> Iterator[None]:
    """Answer :meth:`Catalog.snapshot` once per read-only catalog inside this block.

    A summary that walks every table asks for the latest snapshot hundreds of
    times, each a query on the catalog database, only to confirm nothing moved.
    Inside this block the first answer stands, so the whole walk also reads one
    consistent snapshot. Writers are never pinned. Nested blocks share the
    outer one.
    """
    token = _PINNED.set({}) if _PINNED.get() is None else None
    try:
        yield
    finally:
        if token is not None:
            _PINNED.reset(token)


def _batch_memory() -> str:
    """A connection's default inside a guarded batch: a third of the job's budget."""
    budget = os.environ.get("EQUITYLAKE_BATCH_LIMIT_MIB", "")
    return f"{max(320, int(budget) // 3)}MiB" if budget.isdecimal() else "320MiB"


class Catalog:
    """One open connection to a lake directory.

    ``create=True`` makes the directory and an empty catalog when missing.
    ``read_only=True`` attaches without write access; several read-only
    processes and one writer can use the lake at the same time.
    """

    def __init__(
        self,
        root: str | Path,
        *,
        create: bool = False,
        read_only: bool = False,
        memory_limit: str | None = None,
        temp_directory: str | Path | None = None,
        threads: int | None = None,
        max_temp_directory_size: str | None = None,
        extension_dir: str | Path | None = None,
        extension_mirror: str | None = None,
        lock_timeout: float = LAKE_LOCK_TIMEOUT,
    ):
        if create and read_only:
            raise ValueError("a read-only catalog cannot be created")
        self.root = Path(root).expanduser().resolve()
        self.read_only = read_only
        # A writer holds the lake's one lock for as long as it is open.
        self._lock = None
        if not read_only:
            self._lock = lake_lock(self.root, timeout=lock_timeout)
            self._lock.__enter__()
        try:
            self._open(
                create=create,
                memory_limit=memory_limit,
                temp_directory=temp_directory,
                threads=threads,
                max_temp_directory_size=max_temp_directory_size,
                extension_dir=extension_dir,
                extension_mirror=extension_mirror,
            )
        except BaseException:
            self._release()
            raise

    def _open(
        self,
        *,
        create,
        memory_limit,
        temp_directory,
        threads,
        max_temp_directory_size,
        extension_dir,
        extension_mirror,
    ):
        read_only = self.read_only
        link = self.root / DATA_LINK
        #: True for a copy of another lake's catalog that reads that lake's files.
        self.borrows_data = link.is_file()
        self.data_root = (
            Path(link.read_text(encoding="utf-8").strip())
            if self.borrows_data
            else self.root / DATA_DIR
        )
        self._rows_in_files: bool | None = None
        self._format: str | None = None
        self._records: dict[tuple[str, str], tuple[int, Any]] = {}
        self._current_record_lookup: tuple[int, dict[str, tuple[str, bool | None]]] | None = None
        # Latest-snapshot file lists. ``ducklake_list_files`` rereads the whole
        # lake's file table; a page of small reads otherwise pays that on every
        # dataset. Keyed by the snapshot id, so a new commit misses.
        self._listed_files: dict[tuple[str, int], tuple[str, ...] | None] = {}
        # Read-only: latest snapshot, table list and per-file stats while the
        # catalog database and its WAL are unchanged. Asking SQLite for the
        # snapshot on every small read was a few milliseconds each, thousands
        # of times in one inventory.
        self._snapshot_stamp: tuple[tuple[int, int], tuple[int, int]] | None = None
        self._snapshot_value: int | None = None
        self._tables_at: tuple[int, tuple[str, ...]] | None = None
        self._file_stats: dict[tuple[str, str | None, int], list[DataFile] | None] = {}
        # Latest-snapshot file statistics for every table, read in one catalog
        # query. An inventory otherwise asks SQLite once per dataset.
        self._prefetch_at: int | None = None
        self._prefetched_files: dict[str, list[tuple[str, int, int]]] | None = None
        self._prefetched_columns: (
            dict[tuple[str, str], dict[str, tuple[str | None, str | None]]] | None
        ) = None
        self._stats_tables_seen: tuple[int, set[str]] | None = None
        self._listed_prefetch_at: int | None = None
        self._columns_at: tuple[int, dict[str, dict[str, str]]] | None = None
        catalog_path = self.root / CATALOG_FILE
        if not create and not catalog_path.exists():
            raise CatalogError(f"no lake catalog at {catalog_path}")
        created = create and catalog_needs_initialization(catalog_path)
        # A guarded batch may open several catalogs. Limit each connection
        # at creation, before DuckDB allocates its worker pool and buffers.
        # An application supplying its own settings keeps those settings.
        if os.environ.get("EQUITYLAKE_BATCH_OWNER"):
            self.con = duckdb.connect(
                config={
                    "threads": 2 if threads is None else threads,
                    "memory_limit": memory_limit or _batch_memory(),
                }
            )
        else:
            self.con = duckdb.connect()
        try:
            # Instants read back in UTC whatever zone this machine is in, and a
            # date taken from one (a partition, a filter) is the same everywhere.
            self.con.execute("SET TimeZone = 'UTC'")
            # A library writes nothing to the terminal: a slow query would
            # otherwise draw DuckDB's progress bar into the caller's stdout.
            self.con.execute("SET enable_progress_bar = false")
            # DuckDB spills to ".tmp" under the process's working directory unless
            # told otherwise; a scheduled job runs from "/", which is read-only, and
            # a commit check that spills there fails. A lake spills into itself.
            self.configure(
                memory_limit=memory_limit,
                temp_directory=temp_directory or self.root / TEMP_DIR,
                threads=threads,
                max_temp_directory_size=max_temp_directory_size,
            )
            ensure_extensions(self.con, local_dir=extension_dir, mirror=extension_mirror)
            if created:
                (self.root / DATA_DIR).mkdir(parents=True, exist_ok=True)
                _enable_wal(catalog_path)
            # The catalog stores the absolute data path it was created with.
            # Always resolve files under this catalog's own directory instead,
            # so a lake that was moved, restored or cloned reads its own files
            # and never the original's.
            data_path = f"DATA_PATH {quote_literal(self.data_root.as_posix() + '/')}"
            options = ("READ_ONLY, " if read_only else "") + f"{data_path}, OVERRIDE_DATA_PATH true"
            self.con.execute(
                f"ATTACH {quote_literal('ducklake:sqlite:' + catalog_path.as_posix())} "
                f"AS {ALIAS} ({options})"
            )
            self.con.execute(f"USE {ALIAS}")
            if created:
                self.keep_rows_in_files()
        except Exception:
            self.con.close()
            raise

    #: The settings :meth:`configure` takes, which an open catalog can change.
    SETTINGS = frozenset({"memory_limit", "temp_directory", "threads", "max_temp_directory_size"})

    def configure(
        self,
        *,
        memory_limit: str | None = None,
        temp_directory: str | Path | None = None,
        threads: int | None = None,
        max_temp_directory_size: str | None = None,
    ) -> None:
        """Set the connection's resource limits; a setting left ``None`` stays as it is."""
        if memory_limit:
            self.con.execute(f"SET memory_limit = {quote_literal(memory_limit)}")
        if temp_directory:
            self.con.execute(
                f"SET temp_directory = {quote_literal(Path(temp_directory).as_posix())}"
            )
        if threads is not None:
            self.con.execute("SET threads = ?", [threads])
        if max_temp_directory_size is not None:
            self.con.execute("SET max_temp_directory_size = ?", [max_temp_directory_size])

    def close(self) -> None:
        try:
            self.con.close()
        finally:
            self._release()

    def _release(self) -> None:
        lock, self._lock = self._lock, None
        if lock is not None:
            lock.__exit__(None, None, None)

    def __enter__(self) -> Catalog:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def execute(self, query: str, parameters: Sequence[Any] | None = None):
        return self.con.execute(query, parameters) if parameters else self.con.execute(query)

    def relation(self, query: str, parameters: Sequence[Any] | None = None):
        """A lazy DuckDB relation for *query*, convertible to Arrow, Polars or pandas.

        A row fetched with ``fetchone`` leaves its result open, and DuckDB
        refuses a new relation until that result is finished; drop it first.
        """
        self.con.abort()
        return self.con.sql(query, params=parameters) if parameters else self.con.sql(query)

    def _file_stamp(self, name: str) -> tuple[int, int]:
        path = self.root / name
        try:
            info = path.stat()
        except OSError:
            return (0, 0)
        return (info.st_mtime_ns, info.st_size)

    def _catalog_stamp(self) -> tuple[tuple[int, int], tuple[int, int]]:
        """Identity of the catalog database as it sits on disk.

        A commit writes the SQLite WAL (or the database itself at a checkpoint),
        so the stamp moves if and only if a reader must ask for a new snapshot.
        """
        return (self._file_stamp(CATALOG_FILE), self._file_stamp(f"{CATALOG_FILE}-wal"))

    def snapshot(self) -> int:
        """The number of the latest committed snapshot (held inside :func:`pinned_snapshots`)."""
        versions = _READ_VERSIONS.get()
        if self.read_only and versions and self.root in versions:
            return versions[self.root]
        pinned = _PINNED.get() if self.read_only else None
        if pinned is not None and self in pinned:
            return pinned[self]
        stamp = None
        if self.read_only:
            stamp = self._catalog_stamp()
            if self._snapshot_stamp == stamp and self._snapshot_value is not None:
                value = self._snapshot_value
                if pinned is not None:
                    pinned[self] = value
                return value
        value = self.con.execute(
            f"SELECT max(snapshot_id) FROM ducklake_snapshots({quote_literal(ALIAS)})"
        ).fetchone()[0]
        if self.read_only and stamp is not None and self._catalog_stamp() == stamp:
            # Cache only when the files did not move during the query: a commit
            # in between would otherwise pin the new stamp to the old snapshot.
            self._snapshot_stamp = stamp
            self._snapshot_value = int(value)
            self._tables_at = None
            self._file_stats.clear()
            self._listed_files.clear()
            self._prefetch_at = None
            self._prefetched_files = None
            self._prefetched_columns = None
            self._listed_prefetch_at = None
            self._columns_at = None
        if pinned is not None:
            pinned[self] = value
        return value

    @contextmanager
    def pin_snapshot(self, snapshot: int | None = None) -> Iterator[int]:
        """Keep a snapshot readable until the operation using its files ends."""
        versions = _READ_VERSIONS.get()
        if self.read_only and versions and self.root in versions:
            if snapshot is not None and snapshot != versions[self.root]:
                raise ValueError("conflicting snapshot for an already pinned lake")
        with lake_operation(self.root):
            while True:
                version = self.snapshot() if snapshot is None else snapshot
                with snapshot_lock(self.root, version, shared=True):
                    exists = self.execute(
                        f"SELECT 1 FROM ducklake_snapshots({quote_literal(ALIAS)}) WHERE snapshot_id = ?",
                        [version],
                    ).fetchall()
                    if exists:
                        yield version
                        return
                if snapshot is not None:
                    raise CatalogError(f"snapshot {snapshot} has expired or does not exist")

    def tables(self) -> list[str]:
        snapshot = self.snapshot() if self.read_only else 0
        if self.read_only:
            kept = self._tables_at
            if kept is not None and kept[0] == snapshot:
                return list(kept[1])
        rows = self.con.execute(
            "SELECT table_name FROM information_schema.tables "
            f"WHERE table_catalog = {quote_literal(ALIAS)} ORDER BY 1"
        ).fetchall()
        names = [row[0] for row in rows]
        if self.read_only:
            self._tables_at = (snapshot, tuple(names))
        return names

    def has_table(self, table: str) -> bool:
        return table in self.tables()

    def records(self, table: str, columns: str = "*"):
        """Every row of the small record table *table*, as a Polars frame; filter it in Python.

        A filtered scan of any table makes DuckLake read the whole lake's file
        list and per-file column statistics from SQLite: the backend does not
        narrow that read to the table scanned. On a lake of 34,000 files that
        is 0.13 s per query, while reading a record table whole costs a few
        milliseconds. A read-only connection keeps the frame until the lake's
        snapshot moves; a writer reads afresh, so it sees its own open
        transaction. *columns* may name virtual columns such as ``snapshot_id``.
        """
        if self.read_only:
            snapshot = self.snapshot()
            kept = self._records.get((table, columns))
            if kept is not None and kept[0] == snapshot:
                return kept[1]
        frame = self.relation(f"SELECT {columns} FROM {quote_identifier(table)}").pl()
        if self.read_only:
            self._records[(table, columns)] = (snapshot, frame)
        return frame

    @contextmanager
    def transaction(
        self,
        *,
        message: str | None = None,
        author: str | None = None,
        outcome: TransactionOutcome | None = None,
    ) -> Iterator[Catalog]:
        """Everything written inside becomes one snapshot, or nothing does."""
        if outcome is not None:
            outcome.status = "unknown"
        self.con.execute("BEGIN")
        try:
            if message is not None:
                self.con.execute(
                    f"CALL ducklake_set_commit_message({quote_literal(ALIAS)}, "
                    f"{quote_literal(author or '')}, {quote_literal(message)})"
                )
            yield self
        except BaseException:
            self.con.execute("ROLLBACK")
            if outcome is not None:
                outcome.status = "not_committed"
            raise
        self.con.execute("COMMIT")
        if outcome is not None:
            outcome.status = "committed"

    def keep_rows_in_files(self) -> None:
        """Stop inlining small writes into the catalog database, and move any inlined rows to files."""
        self.con.execute(
            f"CALL ducklake_set_option({quote_literal(ALIAS)}, 'data_inlining_row_limit', 0)"
        )
        self.con.execute(f"CALL ducklake_flush_inlined_data({quote_literal(ALIAS)})")
        self._rows_in_files = None

    def table_dir(self, table: str) -> Path:
        """Where a writer places the data files it will register for *table*."""
        return self.data_root / "main" / table

    def register_file(self, table: str, path: str | Path) -> None:
        """Make the Parquet file *path* a data file of *table*, as it is.

        The file must already be under this lake's data path and fit the
        table (:meth:`file_fits`); from here on the catalog owns it. Columns
        are matched by name, a column the file lacks reads as NULL, and
        directory names are never read as column values.
        """
        target = Path(path).resolve()
        if self.data_root.resolve() not in target.parents:
            raise CatalogError(f"{target} is not under this lake's data path")
        self.con.execute(
            f"CALL ducklake_add_data_files({quote_literal(ALIAS)}, {quote_literal(table)}, "
            f"{quote_literal(target.as_posix())}, hive_partitioning => false, "
            "allow_missing => true)"
        )

    def canonical_type(self, kind: str) -> str:
        """The name the catalog reports for SQL type *kind* (``TIMESTAMPTZ`` is
        ``TIMESTAMP WITH TIME ZONE``), as :meth:`column_types` spells it."""
        row = self.con.execute(f"SELECT typeof(CAST(NULL AS {kind}))").fetchone()
        assert row is not None
        return str(row[0])

    def column_types(self, table: str, snapshot: int | None = None) -> dict[str, str]:
        """*table*'s columns and their types, at the latest snapshot or at *snapshot*."""
        latest = self.snapshot() if self.read_only else None
        if latest is not None and (snapshot is None or int(snapshot) == latest):
            kept = self._columns_at
            if kept is None or kept[0] != latest:
                rows = self.con.execute(
                    "SELECT table_name, column_name, data_type FROM information_schema.columns "
                    f"WHERE table_catalog = {quote_literal(ALIAS)} ORDER BY table_name, ordinal_position"
                ).fetchall()
                by_table: dict[str, dict[str, str]] = {}
                for name, column, kind in rows:
                    by_table.setdefault(name, {})[column] = kind
                self._columns_at = (latest, by_table)
                kept = self._columns_at
            found = kept[1].get(table)
            if found is not None:
                return dict(found)
        at = "" if snapshot is None else f" AT (VERSION => {int(snapshot)})"
        query = f"DESCRIBE SELECT * FROM {ALIAS}.{quote_identifier(table)}{at}"
        return {row[0]: row[1] for row in self.con.execute(query).fetchall()}

    def file_types(self, paths: Sequence[str | Path]) -> dict[str, str]:
        """The column types a table made from the Parquet files *paths* has, read by name."""
        listed = ", ".join(quote_literal(Path(path).as_posix()) for path in paths)
        return {
            row[0]: row[1]
            for row in self.con.execute(
                f"DESCRIBE SELECT * FROM read_parquet([{listed}], union_by_name => true, "
                "hive_partitioning => false)"
            ).fetchall()
        }

    def file_fits(
        self, table: str, path: str | Path, *, types: dict[str, str] | None = None
    ) -> bool:
        """Whether *path* can be registered for *table* as it is.

        Every column the file shares with the table must have the table's
        type or one it widens from without loss (a smaller signed integer, a
        single float for a double): the catalog refuses anything else (a
        wider type, an untyped all-null column, a timestamp without a zone),
        and a refusal inside a transaction aborts it. A column only the file
        has is the caller's to add first. *types* stands for a table that
        does not exist yet.
        """
        if types is None:
            if not self.has_table(table):
                return True
            types = self.column_types(table)
        found = self.file_types([path])
        return all(_widens(kind, types[name]) for name, kind in found.items() if name in types)

    def conform_file(
        self,
        table: str,
        source: str | Path,
        target: str | Path,
        *,
        types: dict[str, str] | None = None,
    ) -> None:
        """Write *source* again at *target* with *table*'s column types, in the same row order."""
        wanted = self.column_types(table) if types is None else types
        columns = ", ".join(
            f"CAST({quote_identifier(name)} AS {wanted[name]}) AS {quote_identifier(name)}"
            if name in wanted
            else quote_identifier(name)
            for name in self.file_types([source])
        )
        Path(target).parent.mkdir(parents=True, exist_ok=True)
        self.con.execute(
            f"COPY (SELECT {columns} FROM read_parquet({quote_literal(Path(source).as_posix())}, "
            f"hive_partitioning => false)) TO {quote_literal(Path(target).as_posix())} "
            "(FORMAT parquet, COMPRESSION zstd)"
        )

    def unpartition(self, table: str) -> None:
        """Stop the catalog from partitioning *table*; its files stay as they are.

        A table whose writer registers files keeps one file set per
        partition of its own, so the catalog's partitioning adds nothing, and
        it refuses a registered file that is not laid out its way. A snapshot
        of its own: the catalog cannot commit this with a registered file.
        """
        self.con.execute(f"ALTER TABLE {ALIAS}.{quote_identifier(table)} RESET PARTITIONED BY")

    def keep_rows_inline(self, table: str, rows: int = 100) -> None:
        """Keep small writes to *table* in the catalog database instead of one file each.

        For a table of records (a row per publish): written a row at a time
        and read by key, it would otherwise grow by a tiny file per write and
        slow down with every one. Data tables stay in files (``keep_rows_in_files``).
        """
        name = f"main.{table}"
        set_already = self.con.execute(
            f"SELECT 1 FROM ducklake_options({quote_literal(ALIAS)}) WHERE option_name = "
            "'data_inlining_row_limit' AND scope = 'TABLE' AND scope_entry = ? AND value = ?",
            [name, str(int(rows))],
        ).fetchone()
        if set_already is None:
            self.con.execute(
                f"CALL ducklake_set_option({quote_literal(ALIAS)}, 'data_inlining_row_limit', "
                f"{int(rows)}, table_name => {quote_literal(table)})"
            )

    def fold_deletes(self, table: str) -> None:
        """Rewrite every data file of *table* that has deletions, so its files hold exactly its rows."""
        self.con.execute(
            f"CALL ducklake_rewrite_data_files({quote_literal(ALIAS)}, {quote_literal(table)}, "
            "delete_threshold => 0)"
        )

    def has_deletes(self, table: str) -> bool:
        """Whether a data file of *table* has deletions not yet folded into it."""
        return (
            self.con.execute(
                f"SELECT 1 FROM ducklake_list_files({quote_literal(ALIAS)}, ?) "
                "WHERE delete_file IS NOT NULL LIMIT 1",
                [table],
            ).fetchone()
            is not None
        )

    def _alive(self, alias: str, snapshot: int | None) -> str:
        """SQL: a metadata row of *alias* is part of the table at *snapshot* (latest if None)."""
        if snapshot is None:
            return f"{alias}.end_snapshot IS NULL"
        return (
            f"{alias}.begin_snapshot <= {int(snapshot)} AND "
            f"({alias}.end_snapshot IS NULL OR {alias}.end_snapshot > {int(snapshot)})"
        )

    def rows_in_files(self) -> bool:
        """Whether small writes go to data files rather than into the catalog database."""
        if self._rows_in_files is None:
            row = self.con.execute(
                f"SELECT value FROM ducklake_options({quote_literal(ALIAS)}) "
                "WHERE option_name = 'data_inlining_row_limit' AND scope = 'GLOBAL'"
            ).fetchone()
            self._rows_in_files = row is not None and str(row[0]) == "0"
        return self._rows_in_files

    def data_files(self, table: str, snapshot: int | None = None) -> list[str] | None:
        """The data files whose rows are exactly *table*'s rows, or ``None``.

        At the latest snapshot, or at *snapshot* (an earlier one stays readable
        until its files are cleaned up). ``None`` means the table is not
        file-complete there (a deletion not yet folded, or a catalog that
        inlines small writes), or an older snapshot's files are gone; read it
        through DuckDB instead.
        """
        if not self.rows_in_files():
            return None
        # A read-only catalog remembers the latest snapshot's file lists: listing
        # rereads the lake's whole file table, and a page of watermark checks
        # asks for every dataset. Only the latest snapshot is kept, because its
        # files cannot have been cleaned up; an older one is listed and its
        # files checked every time.
        latest = self.snapshot() if self.read_only else None
        listed_at = latest if snapshot is None or int(snapshot) == latest else None
        if listed_at is not None:
            hit = self._listed_files.get((table, listed_at), _LIST_MISS)
            if hit is not _LIST_MISS:
                return None if hit is None else list(hit) if isinstance(hit, tuple) else None
            prefetched = self._prefetched_listed_files(table, listed_at)
            if prefetched is not _LIST_MISS:
                if prefetched is None:
                    return None
                return list(prefetched) if isinstance(prefetched, tuple) else None
        # A remembered list names the snapshot it lists, so a commit landing
        # between the two queries cannot file newer files under an older id.
        at = listed_at if listed_at is not None else snapshot
        version = "" if at is None else f", snapshot_version => {int(at)}"
        listed = self.con.execute(
            f"SELECT data_file, delete_file FROM "
            f"ducklake_list_files({quote_literal(ALIAS)}, ?{version})",
            [table],
        ).fetchall()
        if any(delete is not None for _, delete in listed):
            paths = None
        else:
            paths = [file_key(path) for path, _ in listed]
            if listed_at is None and snapshot is not None:
                if not all(Path(path).is_file() for path in paths):
                    return None
        if listed_at is not None:
            if len(self._listed_files) > 256:
                self._listed_files.clear()
            self._listed_files[(table, listed_at)] = None if paths is None else tuple(paths)
        return None if paths is None else paths

    def _prefetched_listed_files(self, table: str, snapshot: int):
        """Latest-snapshot file list from one catalog read of every table."""
        if self.metadata_format() not in KNOWN_METADATA_FORMATS:
            return _LIST_MISS
        if self._listed_prefetch_at != snapshot:
            stamp = self._catalog_stamp()
            try:
                rows = self.con.execute(
                    f"SELECT t.table_name, s.schema_name, f.path, f.path_is_relative "
                    f"FROM {METADATA}.ducklake_data_file f "
                    f"JOIN {METADATA}.ducklake_table t USING (table_id) "
                    f"JOIN {METADATA}.ducklake_schema s ON s.schema_id = t.schema_id "
                    f"AND {self._alive('s', snapshot)} "
                    f"WHERE {self._alive('t', snapshot)} AND {self._alive('f', snapshot)} "
                    f"ORDER BY t.table_name, f.data_file_id"
                ).fetchall()
                deleted = {
                    name
                    for (name,) in self.con.execute(
                        f"SELECT DISTINCT t.table_name "
                        f"FROM {METADATA}.ducklake_delete_file d "
                        f"JOIN {METADATA}.ducklake_table t USING (table_id) "
                        f"WHERE {self._alive('t', snapshot)} AND {self._alive('d', snapshot)}"
                    ).fetchall()
                }
            except duckdb.Error:
                return _LIST_MISS
            if self._catalog_stamp() != stamp or self.snapshot() != snapshot:
                return _LIST_MISS
            listed: dict[str, list[str] | None] = {name: [] for name in self.tables()}
            for name in deleted:
                listed[name] = None
            for name, schema, path, relative in rows:
                bucket = listed.get(name)
                if not isinstance(bucket, list):
                    continue
                full = (
                    file_key(self.data_root / schema / name / path) if relative else file_key(path)
                )
                bucket.append(full)
            if len(self._listed_files) > 256:
                self._listed_files.clear()
            for name, paths in listed.items():
                self._listed_files[(name, snapshot)] = None if paths is None else tuple(paths)
            self._listed_prefetch_at = snapshot
        hit = self._listed_files.get((table, snapshot), _LIST_MISS)
        return hit

    def metadata_format(self) -> str | None:
        """The DuckLake format version of this catalog, or ``None`` if it does not say."""
        if self._format is None:
            row = self.con.execute(
                f"SELECT value FROM ducklake_options({quote_literal(ALIAS)}) "
                "WHERE option_name = 'version' AND scope = 'GLOBAL'"
            ).fetchone()
            self._format = str(row[0]) if row else ""
        return self._format or None

    def table_bytes(self, table: str, snapshot: int | None = None) -> int | None:
        """Total size of *table*'s data files at *snapshot* (latest if ``None``).

        ``None`` when the catalog's own tables have a layout this code does
        not know (see :meth:`file_stats`). Delete files are not counted.
        """
        if self.metadata_format() not in KNOWN_METADATA_FORMATS:
            return None
        alive = f"{self._alive('t', snapshot)} AND {self._alive('f', snapshot)}"
        row = self.con.execute(
            f"SELECT COALESCE(SUM(f.file_size_bytes), 0) "
            f"FROM {METADATA}.ducklake_data_file f "
            f"JOIN {METADATA}.ducklake_table t USING (table_id) "
            f"WHERE t.table_name = ? AND {alive}",
            [table],
        ).fetchone()
        return int(row[0]) if row else 0

    def file_stats(
        self, table: str, column: str | None = None, snapshot: int | None = None
    ) -> list[DataFile] | None:
        """The data files of *table* with their row counts and sizes, or ``None``.

        With *column*, each file also carries that column's smallest and
        largest value, so a caller can tell which files can hold a given
        range without opening them. *snapshot* and ``None`` as for
        ``data_files``.

        The numbers come from the statistics the catalog keeps per file when
        its database has a layout this code knows (``KNOWN_METADATA_FORMATS``).
        Those tables are the catalog's own and not a public interface, so
        under any other layout the same numbers are read from the files'
        footers instead: slower, and never wrong.
        """
        paths = self.data_files(table, snapshot)
        if paths is None:
            return None
        if not paths:
            return []
        latest = self.snapshot() if self.read_only else None
        listed_at = latest if snapshot is None or int(snapshot) == latest else None
        cache_key = (table, column, listed_at) if listed_at is not None else None
        if cache_key is not None:
            hit = self._file_stats.get(cache_key, _LIST_MISS)
            if hit is not _LIST_MISS:
                if hit is None:
                    return None
                return list(hit) if isinstance(hit, list) else None
        stats = None
        if self.metadata_format() in KNOWN_METADATA_FORMATS:
            try:
                if listed_at is not None:
                    seen = self._stats_tables_seen
                    if seen is None or seen[0] != listed_at:
                        seen = (listed_at, set())
                        self._stats_tables_seen = seen
                    seen[1].add(table)
                    # Only prefetch the whole lake's column stats when a caller
                    # walks multiple tables (e.g. an inventory); single-table
                    # queries pay only for that one table.
                    if self._prefetch_at == listed_at or len(seen[1]) >= 3:
                        stats = self._prefetched_stats(table, column, paths)
                if stats is None:
                    stats = self._catalog_stats(table, column, snapshot, paths)
            except duckdb.Error:
                stats = None
        if stats is None:
            stats = self._footer_stats(column, paths)
        ordered = sorted(stats, key=lambda f: (f.low or "", f.path))
        if cache_key is not None:
            if len(self._file_stats) > 1024:
                self._file_stats.clear()
            self._file_stats[cache_key] = ordered
        return list(ordered)

    def _prefetch_latest_stats(self) -> bool:
        """Read every live file's statistics once for the latest snapshot."""
        latest = self.snapshot()
        if self._prefetch_at == latest and self._prefetched_files is not None:
            return True
        stamp = self._catalog_stamp()
        alive_table = self._alive("t", latest)
        alive_file = self._alive("f", latest)
        files = self.con.execute(
            f"SELECT t.table_name, f.path, f.record_count, f.file_size_bytes "
            f"FROM {METADATA}.ducklake_data_file f "
            f"JOIN {METADATA}.ducklake_table t USING (table_id) "
            f"WHERE {alive_table} AND {alive_file}"
        ).fetchall()
        columns = self.con.execute(
            f"SELECT t.table_name, c.column_name, f.path, s.min_value, s.max_value "
            f"FROM {METADATA}.ducklake_data_file f "
            f"JOIN {METADATA}.ducklake_table t USING (table_id) "
            f"JOIN {METADATA}.ducklake_column c ON c.table_id = t.table_id "
            f"AND {self._alive('c', latest)} "
            f"LEFT JOIN {METADATA}.ducklake_file_column_stats s "
            "ON s.data_file_id = f.data_file_id AND s.column_id = c.column_id "
            f"WHERE {alive_table} AND {alive_file}"
        ).fetchall()
        if self._catalog_stamp() != stamp or self.snapshot() != latest:
            return False
        by_table: dict[str, list[tuple[str, int, int]]] = {}
        for table, path, rows, size in files:
            by_table.setdefault(table, []).append((path, int(rows), int(size)))
        by_column: dict[tuple[str, str], dict[str, tuple[str | None, str | None]]] = {}
        for table, column, path, low, high in columns:
            by_column.setdefault((table, column), {})[Path(path).name] = (low, high)
        self._prefetch_at = latest
        self._prefetched_files = by_table
        self._prefetched_columns = by_column
        return True

    def _prefetched_stats(
        self, table: str, column: str | None, paths: list[str]
    ) -> list[DataFile] | None:
        if not self._prefetch_latest_stats() or self._prefetched_files is None:
            return None
        listed = self._prefetched_files.get(table)
        if listed is None:
            return None
        by_name = {Path(path).name: path for path in paths}
        bounds = (
            None
            if column is None or self._prefetched_columns is None
            else self._prefetched_columns.get((table, column))
        )
        if column is not None and bounds is None:
            return None
        files = []
        for path, rows, size in listed:
            name = Path(path).name
            if name not in by_name:
                continue
            low = high = None
            if bounds is not None:
                low, high = bounds.get(name, (None, None))
            files.append(DataFile(by_name[name], rows, size, low, high))
        return files if len(files) == len(paths) else None

    def _catalog_stats(
        self, table: str, column: str | None, snapshot: int | None, paths: list[str]
    ) -> list[DataFile] | None:
        by_name = {Path(path).name: path for path in paths}
        alive = f"{self._alive('t', snapshot)} AND {self._alive('f', snapshot)}"
        if column is None:
            found = self.con.execute(
                f"SELECT f.path, f.record_count, f.file_size_bytes, NULL, NULL "
                f"FROM {METADATA}.ducklake_data_file f "
                f"JOIN {METADATA}.ducklake_table t USING (table_id) "
                f"WHERE t.table_name = ? AND {alive}",
                [table],
            ).fetchall()
        else:
            found = self.con.execute(
                f"SELECT f.path, f.record_count, f.file_size_bytes, s.min_value, s.max_value "
                f"FROM {METADATA}.ducklake_data_file f "
                f"JOIN {METADATA}.ducklake_table t USING (table_id) "
                f"JOIN {METADATA}.ducklake_column c ON c.table_id = t.table_id "
                f"AND c.column_name = ? AND {self._alive('c', snapshot)} "
                f"LEFT JOIN {METADATA}.ducklake_file_column_stats s "
                "ON s.data_file_id = f.data_file_id AND s.column_id = c.column_id "
                f"WHERE t.table_name = ? AND {alive}",
                [column, table],
            ).fetchall()
        files = [
            DataFile(by_name[Path(path).name], int(rows), int(size), low, high)
            for path, rows, size, low, high in found
            if Path(path).name in by_name
        ]
        return files if len(files) == len(paths) else None

    def _footer_stats(self, column: str | None, paths: list[str]) -> list[DataFile]:
        listed = "[" + ", ".join(quote_literal(path) for path in paths) + "]"
        rows = dict(
            self.con.execute(
                f"SELECT file_name, num_rows FROM parquet_file_metadata({listed})"
            ).fetchall()
        )
        bounds: dict[str, tuple[str | None, str | None]] = {}
        if column is not None:
            for name, low, high in self.con.execute(
                f"SELECT file_name, min(stats_min_value), max(stats_max_value) "
                f"FROM parquet_metadata({listed}) WHERE path_in_schema = ? GROUP BY 1",
                [column],
            ).fetchall():
                bounds[name] = (low, high)
        return [
            DataFile(
                path,
                int(rows.get(path, 0)),
                Path(path).stat().st_size,
                *bounds.get(path, (None, None)),
            )
            for path in paths
        ]

    def set_compression(self, codec: str = "zstd") -> None:
        self.con.execute(
            f"CALL ducklake_set_option({quote_literal(ALIAS)}, 'parquet_compression', "
            f"{quote_literal(codec)})"
        )

    def import_parquet(
        self,
        table: str,
        source: str | Path,
        *,
        partition_by: str | None = None,
        sort_by: Sequence[str] = (),
        message: str | None = None,
    ) -> ImportResult:
        """Create *table* from a tree of Parquet files, as one snapshot.

        *source* is a glob. Files whose columns differ are read by column
        name, so a column missing from an older file is NULL there. Directory
        names are never read as column values. *partition_by* names a date or
        timestamp column; the table is then partitioned by its year and
        month. Rows are written in *sort_by* order so that a scan filtered on
        the leading key can skip row groups.
        """
        if self.has_table(table):
            raise CatalogError(f"table {table} already exists in the lake")
        scan = (
            f"read_parquet({quote_literal(Path(source).as_posix())}, "
            "union_by_name = true, hive_partitioning = false)"
        )
        name = quote_identifier(table)
        order = ", ".join(quote_identifier(column) for column in sort_by)
        with self.transaction(message=message or f"import {table}"):
            self.con.execute(f"CREATE TABLE {name} AS SELECT * FROM {scan} LIMIT 0")
            if partition_by:
                column = quote_identifier(partition_by)
                self.con.execute(
                    f"ALTER TABLE {name} SET PARTITIONED BY (year({column}), month({column}))"
                )
            rows = self.con.execute(
                f"INSERT INTO {name} SELECT * FROM {scan}" + (f" ORDER BY {order}" if order else "")
            ).fetchone()[0]
        return ImportResult(table=table, rows=rows, snapshot=self.snapshot())

    def export_parquet(
        self,
        table: str,
        destination: str | Path,
        *,
        partition_by: str | None = None,
        where: str | None = None,
    ) -> int:
        """Write *table*'s rows to plain Parquet under *destination*; returns the row count.

        For tools that read Parquet directly: the lake's own data files belong
        to the catalog, which rewrites and removes them. The export is one
        statement, so it is one snapshot of the table. With *partition_by* (a
        date or timestamp column) the files go into ``year=YYYY/month=M/``
        directories; those names are not columns of the table, so a reader
        that takes directory names as values adds two columns and overwrites
        none. Without it the table is one file, ``<table>.parquet``.
        """
        target = Path(destination)
        name = quote_identifier(table)
        scope = f" WHERE {where}" if where else ""
        rows = self.con.execute(f"SELECT count(*) FROM {name}{scope}").fetchone()[0]
        target.mkdir(parents=True, exist_ok=True)
        if partition_by is None:
            self.con.execute(
                f"COPY (SELECT * FROM {name}{scope}) TO "
                f"{quote_literal((target / f'{table}.parquet').as_posix())} "
                "(FORMAT parquet, COMPRESSION zstd)"
            )
            return rows
        if not rows:
            return 0
        column = quote_identifier(partition_by)
        self.con.execute(
            f'COPY (SELECT *, year({column}) AS "year", month({column}) AS "month" '
            f"FROM {name}{scope}) TO {quote_literal(target.as_posix())} "
            '(FORMAT parquet, COMPRESSION zstd, PARTITION_BY ("year", "month"), '
            "OVERWRITE_OR_IGNORE)"
        )
        return rows

    def merge_small_files(self) -> None:
        self.con.execute(f"CALL ducklake_merge_adjacent_files({quote_literal(ALIAS)})")

    def expire_snapshots(
        self, versions: Sequence[int], *, batch_size: int = 32
    ) -> tuple[int, bool]:
        """Expire *versions* in bounded batches, respecting any active snapshot locks.

        Returns ``(expired_count, any_locked)``. Only touches lock files that
        already exist on disk (created by ``pin_snapshot`` readers), so large
        expiry sets never exhaust open-file limits or leak empty lock files.
        """
        from contextlib import ExitStack

        from equitylake_core.lock import LockTimeout

        if self.borrows_data:
            raise RuntimeError("a copy of a lake's catalog never expires the lake's snapshots")
        targets = sorted({int(v) for v in versions})
        if not targets:
            return 0, False
        lock_dir = self.root / "snapshot-locks"
        expired = 0
        locked_any = False
        for offset in range(0, len(targets), max(1, int(batch_size))):
            batch = targets[offset : offset + max(1, int(batch_size))]
            with ExitStack() as snap_locks:
                can_expire: list[int] = []
                locked_files: list[Path] = []
                for version in batch:
                    lock_file = lock_dir / f"{version}.lock"
                    if lock_file.is_file():
                        try:
                            snap_locks.enter_context(
                                snapshot_lock(self.root, version, shared=False, timeout=0)
                            )
                        except LockTimeout:
                            locked_any = True
                            continue
                        locked_files.append(lock_file)
                    can_expire.append(version)
                if can_expire:
                    listed = "[" + ", ".join(map(str, can_expire)) + "]"
                    self.con.execute(
                        f"CALL ducklake_expire_snapshots({quote_literal(ALIAS)}, "
                        f"versions => {listed})"
                    )
                    self.con.abort()
                    expired += len(can_expire)
                for lock_file in locked_files:
                    try:
                        lock_file.unlink(missing_ok=True)
                    except OSError:
                        pass
        return expired, locked_any

    def cleanup_old_files(self, *, grace_hours: int = 24) -> int:
        """Delete files orphaned by expired snapshots once older than *grace_hours*."""
        if self.borrows_data:
            raise RuntimeError("a copy of a lake's catalog never deletes the lake's files")
        data = self.data_root
        before = sum(1 for _ in data.rglob("*.parquet"))
        self.con.execute(
            f"CALL ducklake_cleanup_old_files({quote_literal(ALIAS)}, "
            f"older_than => now() - INTERVAL ({int(grace_hours)}) HOUR)"
        )
        self.con.abort()
        return before - sum(1 for _ in data.rglob("*.parquet"))

    def delete_orphaned_files(self, *, grace_hours: int = 24) -> int:
        """Delete Parquet files not registered by any snapshot once older than *grace_hours*."""
        if self.borrows_data:
            raise RuntimeError("a copy of a lake's catalog never deletes the lake's files")
        data = self.data_root
        before = sum(1 for _ in data.rglob("*.parquet"))
        self.con.execute(
            f"CALL ducklake_delete_orphaned_files({quote_literal(ALIAS)}, "
            f"older_than => now() - INTERVAL ({int(grace_hours)}) HOUR)"
        )
        self.con.abort()
        return before - sum(1 for _ in data.rglob("*.parquet"))
