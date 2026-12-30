"""The lake catalog: creation, snapshots, transactions, Parquet import, concurrent readers."""

from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import textwrap
from datetime import date

import duckdb
import pytest

from equitylake_core.catalog import CATALOG_FILE, Catalog, CatalogError
from equitylake_core.extensions import ExtensionUnavailableError


@pytest.fixture
def lake(tmp_path):
    try:
        catalog = Catalog(tmp_path / "lake", create=True)
    except ExtensionUnavailableError as exc:  # offline machine without the extensions
        pytest.skip(str(exc))
    yield catalog
    catalog.close()


def _write(path, rows, columns="symbol, trade_date, close"):
    path.parent.mkdir(parents=True, exist_ok=True)
    values = ", ".join("(" + ", ".join(str(cell) for cell in row) + ")" for row in rows)
    duckdb.sql(
        f"COPY (SELECT * FROM (VALUES {values}) t({columns})) TO '{path.as_posix()}' (FORMAT parquet)"
    )


def test_a_missing_lake_is_an_error_unless_created(tmp_path):
    with pytest.raises(CatalogError, match="no lake catalog"):
        Catalog(tmp_path / "nowhere")


def test_the_catalog_database_is_in_wal_mode(lake):
    con = sqlite3.connect(lake.root / CATALOG_FILE)
    assert con.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    con.close()


def test_a_transaction_is_one_snapshot_and_a_failure_leaves_none(lake):
    before = lake.snapshot()
    with lake.transaction(message="two tables"):
        lake.execute("CREATE TABLE a AS SELECT 1 AS x")
        lake.execute("CREATE TABLE b AS SELECT 2 AS y")
    assert lake.snapshot() == before + 1
    assert lake.tables() == ["a", "b"]

    with pytest.raises(RuntimeError, match="gate"), lake.transaction():
        lake.execute("INSERT INTO a VALUES (99)")
        raise RuntimeError("gate")
    assert lake.snapshot() == before + 1
    assert lake.execute("SELECT count(*) FROM a").fetchone()[0] == 1


def test_import_reads_by_column_name_and_ignores_directory_names(lake, tmp_path):
    source = tmp_path / "old"
    # The directory looks like a Hive partition of the real date column.
    _write(
        source / "trade_date=2024-01" / "part.parquet",
        [("'B'", "DATE '2024-01-03'", 2.0), ("'A'", "DATE '2024-01-02'", 1.0)],
    )
    _write(
        source / "trade_date=2024-02" / "part.parquet",
        [("'A'", "DATE '2024-02-01'", 3.0, 7)],
        columns="symbol, trade_date, close, volume",
    )
    result = lake.import_parquet(
        "bars",
        source / "**" / "*.parquet",
        partition_by="trade_date",
        sort_by=("symbol", "trade_date"),
    )
    assert result.rows == 3 and result.snapshot == lake.snapshot()
    rows = lake.execute(
        "SELECT symbol, trade_date, close, volume FROM bars ORDER BY 1, 2"
    ).fetchall()
    assert rows == [
        ("A", date(2024, 1, 2), 1.0, None),
        ("A", date(2024, 2, 1), 3.0, 7),
        ("B", date(2024, 1, 3), 2.0, None),
    ]
    with pytest.raises(CatalogError, match="already exists"):
        lake.import_parquet("bars", source / "**" / "*.parquet")


def test_an_older_snapshot_stays_readable(lake):
    lake.execute("CREATE TABLE t AS SELECT 1 AS x")
    first = lake.snapshot()
    lake.execute("INSERT INTO t VALUES (2)")
    assert lake.execute(f"SELECT count(*) FROM t AT (VERSION => {first})").fetchone()[0] == 1
    assert lake.execute("SELECT count(*) FROM t").fetchone()[0] == 2


def test_another_process_reads_committed_state_during_a_write(lake):
    lake.execute("CREATE TABLE t AS SELECT 1 AS x")
    reader = textwrap.dedent(
        """
        import sys
        from equitylake_core.catalog import Catalog
        with Catalog(sys.argv[1], read_only=True) as lake:
            print(lake.execute("SELECT count(*) FROM t").fetchone()[0])
        """
    )

    def count():
        out = subprocess.run(
            [sys.executable, "-c", reader, str(lake.root)],
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert out.returncode == 0, out.stderr[-400:]
        return int(out.stdout.strip())

    with lake.transaction():
        lake.execute("INSERT INTO t VALUES (2)")
        assert count() == 1
    assert count() == 2


def test_a_job_worker_can_create_a_catalog(tmp_path):
    """Windows console jobs used to stall here: the WAL child inherited the executor pipe."""
    from equitylake_core.app.executor import PARENT_PIPE_ENV, detached
    from equitylake_core.app.jobs import Jobs
    from equitylake_core.extensions import ensure_extensions

    try:
        ensure_extensions(duckdb.connect())
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))

    jobs = Jobs(tmp_path / "jobs.sqlite")
    lock_dir = tmp_path / "locks"
    lock_dir.mkdir()
    job = jobs.submit("k", {})
    jobs.claim(job.job_id)
    worker = textwrap.dedent(
        """
        import sys
        from pathlib import Path
        from equitylake_core.app.executor import job_session
        from equitylake_core.app.jobs import Jobs
        from equitylake_core.catalog import Catalog
        jobs = Jobs(sys.argv[1])
        with job_session(jobs, sys.argv[2], sys.argv[3]):
            with Catalog(Path(sys.argv[4]), create=True) as catalog:
                print(catalog.root)
        """
    )
    out_path, err_path = tmp_path / "out.txt", tmp_path / "err.txt"
    env = dict(os.environ)
    env[PARENT_PIPE_ENV] = "stdin"
    with out_path.open("w", encoding="utf-8") as out, err_path.open("w", encoding="utf-8") as err:
        proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                worker,
                str(jobs.path),
                str(lock_dir),
                job.job_id,
                str(tmp_path / "lake"),
            ],
            stdin=subprocess.PIPE,
            stdout=out,
            stderr=err,
            env=env,
            **detached(),
        )
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
            raise AssertionError(
                "creating a catalog inside a job worker stalled:\n"
                + err_path.read_text(encoding="utf-8", errors="replace")
            ) from None
        finally:
            if proc.stdin is not None:
                proc.stdin.close()
    stderr = err_path.read_text(encoding="utf-8", errors="replace")
    assert proc.returncode == 0, stderr
    assert (tmp_path / "lake" / CATALOG_FILE).is_file()


def test_a_read_only_catalog_refuses_writes(lake):
    lake.execute("CREATE TABLE t AS SELECT 1 AS x")
    with Catalog(lake.root, read_only=True) as reader, pytest.raises(duckdb.Error):
        reader.execute("INSERT INTO t VALUES (2)")


def test_a_moved_lake_reads_its_own_files(lake, tmp_path):
    lake.execute("CREATE TABLE t AS SELECT 1 AS x")
    root = lake.root
    lake.close()
    moved = tmp_path / "moved"
    root.rename(moved)
    for read_only in (True, False):
        with Catalog(moved, read_only=read_only) as again:
            files = again.data_files("t")
            assert files and all(moved.as_posix() in path for path in files)
            assert again.execute("SELECT count(*) FROM t").fetchone()[0] == 1


def test_a_record_table_is_read_whole_and_kept_until_the_snapshot_moves(tmp_path):
    from equitylake_core.catalog import Catalog

    root = tmp_path / "lake"
    try:
        with Catalog(root, create=True) as writer:
            writer.execute("CREATE TABLE _notes (dataset VARCHAR, n BIGINT)")
            writer.execute("INSERT INTO _notes VALUES ('a', 1)")
    except Exception as exc:  # no DuckLake extension on this machine
        pytest.skip(str(exc))
    with Catalog(root, read_only=True) as reader:
        first = reader.records("_notes")
        assert first.rows() == [("a", 1)]
        assert reader.records("_notes") is first  # same snapshot: not read again
        with Catalog(root) as writer:
            with writer.transaction():
                writer.execute("INSERT INTO _notes VALUES ('b', 2)")
                # A writer reads afresh and sees its own open transaction.
                assert sorted(writer.records("_notes").rows()) == [("a", 1), ("b", 2)]
        assert sorted(reader.records("_notes").rows()) == [("a", 1), ("b", 2)]
        assert "snapshot_id" in reader.records("_notes", "dataset, snapshot_id").columns


def test_a_lake_spills_into_itself_not_the_working_directory(lake, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    spill = lake.execute("SELECT current_setting('temp_directory')").fetchone()[0]
    assert spill == (lake.root / "staging" / "duckdb-tmp").as_posix()


def test_a_read_only_snapshot_follows_a_later_commit(lake):
    lake.execute("CREATE TABLE t AS SELECT 1 AS x")
    with Catalog(lake.root, read_only=True) as reader:
        first = reader.snapshot()
        assert reader.snapshot() == first
        lake.execute("INSERT INTO t VALUES (2)")
        later = reader.snapshot()
        assert later > first
        assert reader.snapshot() == later
        assert reader.tables() == reader.tables()


def test_file_lists_are_remembered_only_for_the_latest_snapshot(lake):
    from pathlib import Path

    lake.execute("CREATE TABLE t AS SELECT 1 AS x")
    first = lake.snapshot()
    lake.execute("INSERT INTO t VALUES (2)")
    with Catalog(lake.root, read_only=True) as reader:
        older = reader.data_files("t", first)
        latest = reader.data_files("t")
        assert older and latest and set(older) < set(latest)
        lake.execute("INSERT INTO t VALUES (3)")
        # A commit moves the latest snapshot, so the list is read again.
        assert len(reader.data_files("t")) == len(latest) + 1
        # An older snapshot is not remembered: a cleaned-up file shows at once.
        Path(older[0]).unlink()
        assert reader.data_files("t", first) is None


def test_guarded_batch_bounds_default_catalog_workers_and_memory(lake, monkeypatch):
    monkeypatch.setenv("EQUITYLAKE_BATCH_OWNER", str(os.getpid()))
    with Catalog(lake.root) as bounded:
        assert bounded.con.execute("SELECT current_setting('threads')").fetchone() == (2,)
        cap = bounded.con.execute(
            "SELECT CAST(split_part(current_setting('memory_limit'), ' ', 1) AS DOUBLE)"
        ).fetchone()
        assert 300 < cap[0] <= 320
    # A job that states its budget gets a share of it: whole-table checks need gigabytes.
    monkeypatch.setenv("EQUITYLAKE_BATCH_LIMIT_MIB", "3072")
    with Catalog(lake.root) as shared:
        assert shared.con.execute("SELECT current_setting('memory_limit')").fetchone() == (
            "1.0 GiB",
        )
    with Catalog(lake.root, threads=1, memory_limit="192MiB") as explicit:
        assert explicit.con.execute("SELECT current_setting('threads')").fetchone() == (1,)
        cap = explicit.con.execute(
            "SELECT CAST(split_part(current_setting('memory_limit'), ' ', 1) AS DOUBLE)"
        ).fetchone()
        assert 175 < cap[0] <= 192
