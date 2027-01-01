"""Tests for CNEquity read-only SQL Studio routes backed by equitylake_core.app.serve.sql."""

from __future__ import annotations

import duckdb
import polars as pl
import pytest
from fastapi.testclient import TestClient

from cnequity.config import Config
from cnequity.domain.schemas import DATASET_SCHEMAS
from cnequity.query.views import sql_referenced_datasets
from cnequity.serve.app import create_app
from cnequity.serve.sql_routes import CNE_SQL_PRESETS


@pytest.fixture
def sql_client(tmp_path):
    cfg = Config(data_root=tmp_path / "data")
    part = cfg.curated_root / "instruments"
    part.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["000001.SZ", "600519.SH"],
            "name": ["平安银行", "贵州茅台"],
            "exchange": ["SZ", "SH"],
            "status": ["listed", "listed"],
        }
    ).write_parquet(part / "part-0.parquet")
    return TestClient(create_app(cfg), base_url="http://127.0.0.1"), tmp_path


def test_sql_presets_and_readonly_select(sql_client):
    client, tmp_path = sql_client
    presets = client.get("/api/sql/presets")
    assert presets.status_code == 200
    ids = [item["id"] for item in presets.json()]
    assert "latest_daily_bars" in ids and "instruments_by_exchange" in ids

    res = client.get(
        "/api/sql",
        params={"q": "SELECT symbol, exchange FROM instruments ORDER BY symbol", "limit": 1},
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["returned"] == 1
    assert body["total"] == 2
    assert body["truncated"] is True
    assert body["rows"] == [["000001.SZ", "SZ"]]

    # Mutating statements and external file reads are rejected.
    assert client.get("/api/sql", params={"q": "DROP VIEW instruments"}).status_code == 400
    secret = tmp_path / "outside.csv"
    secret.write_text("x\n1\n", encoding="utf-8")
    blocked = client.get(
        "/api/sql",
        params={"q": f"SELECT * FROM read_csv_auto('{secret.as_posix()}')"},
    )
    assert blocked.status_code == 400


def test_a_query_reads_the_datasets_and_nothing_beside_them(sql_client):
    client, tmp_path = sql_client
    beside = tmp_path / "data" / "meta" / "locks" / "job.json"
    beside.parent.mkdir(parents=True, exist_ok=True)
    beside.write_text('{"TOKEN": "secret"}', encoding="utf-8")
    for read in ("read_text", "read_json_auto", "read_blob"):
        res = client.get("/api/sql", params={"q": f"SELECT * FROM {read}('{beside.as_posix()}')"})
        assert res.status_code == 400, res.text
        assert "secret" not in res.text


def test_an_unpublished_dataset_is_refused_as_load_refuses_it(sql_client):
    client, _ = sql_client
    res = client.get("/api/sql", params={"q": "SELECT * FROM daily_bars"})
    assert res.status_code == 400
    assert "daily_bars" in res.json()["detail"]


@pytest.mark.parametrize("preset", CNE_SQL_PRESETS, ids=lambda preset: preset.id)
def test_every_preset_runs_on_the_declared_columns(tmp_path, preset):
    with duckdb.connect(":memory:") as con:
        for name in sorted(sql_referenced_datasets(preset.sql)):
            empty = pl.DataFrame(schema=DATASET_SCHEMAS[name]).to_arrow()
            con.register(name, empty)
        assert con.sql(preset.sql).fetchall() == []
