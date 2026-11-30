"""Test processes must not inherit DuckDB's machine-sized defaults."""

import os
import subprocess
import sys

import duckdb

from cnequity.diagnostics.memory_check import parse_size


def test_a_connection_opened_in_a_test_is_capped():
    connection = duckdb.connect()
    limit = connection.execute("SELECT current_setting('memory_limit')").fetchone()[0]
    threads = connection.execute("SELECT current_setting('threads')").fetchone()[0]
    assert parse_size(limit) < 3 * 1024**3
    assert threads == 2


def test_a_later_set_cannot_raise_the_cap():
    connection = duckdb.connect()
    connection.execute("SET memory_limit = '8GB'")
    connection.execute("SET threads = ?", [8])
    limit = connection.execute("SELECT current_setting('memory_limit')").fetchone()[0]
    threads = connection.execute("SELECT current_setting('threads')").fetchone()[0]
    assert parse_size(limit) < 3 * 1024**3
    assert threads == 2

    connection.execute("SET memory_limit = ?", ["512MB"])
    connection.execute("SET threads = ?", [1])
    limit = connection.execute("SELECT current_setting('memory_limit')").fetchone()[0]
    threads = connection.execute("SELECT current_setting('threads')").fetchone()[0]
    assert parse_size(limit) < 1024**3
    assert threads == 1


def test_an_explicit_duckdb_limit_is_kept():
    connection = duckdb.connect(config={"memory_limit": "512MB", "threads": 4})
    limit = connection.execute("SELECT current_setting('memory_limit')").fetchone()[0]
    threads = connection.execute("SELECT current_setting('threads')").fetchone()[0]
    assert parse_size(limit) < 1024**3
    assert threads == 4


def test_a_spawned_interpreter_keeps_the_cap():
    out = subprocess.check_output(
        [
            sys.executable,
            "-c",
            "import duckdb; c = duckdb.connect(); "
            "print(c.execute(\"select current_setting('threads')\").fetchone()[0])",
        ],
        env=os.environ.copy(),
        text=True,
    )
    assert out.strip() == "2"
