"""Tests for CNEquity read-only SQL Studio routes backed by equitylake_core.app.serve.sql."""

from __future__ import annotations

import polars as pl
import pytest
from fastapi.testclient import TestClient

from cnequity.config import Config
from cnequity.serve.app import create_app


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
