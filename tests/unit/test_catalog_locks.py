"""A process with the catalog open through DuckDB must keep its locks on it.

DuckDB reads the catalog through its own bundled SQLite. Opening and closing
the same file with Python's SQLite in that process releases every POSIX lock
the process holds on it; another process then resets the shared-memory file
DuckDB has mapped, and the first dies with SIGBUS (the daily runs of
2026-11-24 to 11-27). The probe asks, from another process, for the lock that
says "someone is using this database".
"""

from __future__ import annotations

import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from equitylake_core.catalog import (
    CATALOG_FILE,
    Catalog,
    backup_sqlite,
    catalog_needs_initialization,
    copy_catalog,
)

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX record locks")

_PROBE = r"""
import fcntl, os, sys
fd = os.open(sys.argv[1], os.O_RDWR)
try:
    fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB, 1, 128, 0)
    print("free")
except OSError:
    print("held")
"""


def _dms_lock(root: Path) -> str:
    shm = root / f"{CATALOG_FILE}-shm"
    done = subprocess.run(
        [sys.executable, "-c", _PROBE, str(shm)], capture_output=True, text=True, check=True
    )
    return done.stdout.strip()


@pytest.mark.parametrize(
    "touch",
    [
        lambda root, tmp: catalog_needs_initialization(root / CATALOG_FILE),
        lambda root, tmp: copy_catalog(root, tmp / "copy"),
        lambda root, tmp: backup_sqlite(root / CATALOG_FILE, tmp / "backup.sqlite"),
    ],
    ids=["needs_initialization", "copy_catalog", "backup_sqlite"],
)
def test_touching_the_catalog_keeps_duckdbs_locks(tmp_path, touch):
    root = tmp_path / "lake"
    Catalog(root, create=True).close()
    with Catalog(root) as catalog:
        catalog.snapshot()
        assert _dms_lock(root) == "held"
        touch(root, tmp_path)
        assert _dms_lock(root) == "held"
        catalog.snapshot()


def test_backup_is_a_readable_copy(tmp_path):
    root = tmp_path / "lake"
    Catalog(root, create=True).close()
    copy_catalog(root, tmp_path / "copy")
    with Catalog(tmp_path / "copy", read_only=True) as copied:
        assert copied.snapshot() >= 0


def test_needs_initialization_reads_the_file(tmp_path):
    path = tmp_path / CATALOG_FILE
    assert catalog_needs_initialization(path)
    path.write_bytes(b"")
    assert catalog_needs_initialization(path)
    path.unlink()
    # An interrupted first open: WAL switched on, no table yet.
    con = sqlite3.connect(path)
    con.execute("PRAGMA journal_mode=WAL")
    con.close()
    assert catalog_needs_initialization(path)
    path.unlink()
    Catalog(tmp_path, create=True).close()
    assert not catalog_needs_initialization(path)
    other = tmp_path / "not-sqlite"
    other.write_bytes(b"x" * 200)
    assert not catalog_needs_initialization(other)
