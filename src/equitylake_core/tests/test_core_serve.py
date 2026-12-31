"""The read-only console: what its views compute from a lake, and what its app refuses."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest

from equitylake_core.app.journal import Journal
from equitylake_core.app.serve import views
from equitylake_core.app.serve.views import Check, Console, Report
from equitylake_core.app.steps import Status
from equitylake_core.coverage import Coverage
from equitylake_core.extensions import ExtensionUnavailableError
from equitylake_core.lake import Lake
from equitylake_core.plan import Scope, plan
from equitylake_core.spec import DatasetSpec, Registry

BARS = DatasetSpec(
    name="bars",
    columns={"day": "DATE", "symbol": "VARCHAR", "close": "DOUBLE", "source": "VARCHAR"},
    key=("day", "symbol"),
    time="day",
    partition="month",
    coverage=Coverage("session"),
    description="Daily closes. One row per symbol per session.",
)
CODES = DatasetSpec(
    name="codes",
    columns={"symbol": "VARCHAR", "name": "VARCHAR"},
    key=("symbol",),
    description="Listed codes.",
)
NOTES = DatasetSpec(name="notes", columns={"id": "VARCHAR"}, key=("id",))
REGISTRY = Registry([BARS, CODES, NOTES])


class Weekdays:
    def sessions(self, start, end):
        days = (start + timedelta(days=n) for n in range((end - start).days + 1))
        return [day for day in days if day.weekday() < 5]


def _bars(rows):
    return pl.DataFrame(
        rows,
        schema={"day": pl.Date, "symbol": pl.String, "close": pl.Float64, "source": pl.String},
        orient="row",
    )


@pytest.fixture
def lake(tmp_path):
    try:
        lake = Lake.init(tmp_path / "lake", REGISTRY)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))
    with lake.write("first") as write:
        write.put(
            "bars",
            _bars(
                [
                    (date(2026, 10, 30), "A", 1.0, "x"),
                    (date(2026, 11, 2), "A", 2.0, "x"),
                    (date(2026, 11, 2), "B", 3.0, "y"),
                    (date(2026, 11, 3), "A", 4.0, "x"),
                ]
            ),
        )
        write.put(
            "codes",
            pl.DataFrame({"symbol": ["A", "B"], "name": ["Alpha", "Beta"]}),
        )
        write.commit()
    return lake


@pytest.fixture
def console(lake, tmp_path):
    journal = Journal(tmp_path / "runs.sqlite", lock_root=tmp_path)
    with journal.run("update") as run:
        run.finish(Status.SUCCESS)
    scope = Scope(date(2026, 10, 30), date(2026, 11, 4), datasets=("bars",))
    return Console(
        lake=lake,
        title="Test lake",
        groups={"prices": ["bars"]},
        coverage=lambda: plan(lake, scope, calendar=Weekdays()),
        report=lambda: Report(
            [Check("keys", "ok", "no key twice"), Check("ids", "fail", "1 unknown")],
            at=datetime(2026, 11, 4, tzinfo=UTC),
            snapshot=1,
            command="lake verify",
        ),
        journal=journal,
        example="A",
    )


def test_datasets_go_by_group_then_the_rest_with_size_span_and_state(console):
    found = {row["name"]: row for row in views.datasets(console)}
    assert [row["name"] for row in views.datasets(console)] == ["bars", "codes", "notes"]
    bars = found["bars"]
    assert (bars["group"], bars["rows"], bars["first"], bars["last"]) == (
        "prices",
        4,
        "2026-10-30",
        "2026-11-03",
    )
    assert bars["description"] == "Daily closes."
    # 2026-11-04 is owed and has no rows.
    assert bars["coverage"]["counts"]["gap"] == 1 and bars["state"] == "gap"
    assert (found["codes"]["group"], found["codes"]["state"]) == ("other", "ok")
    assert found["notes"]["state"] == "empty" and found["notes"]["rows"] == 0


def test_health_names_what_needs_attention(console):
    found = views.health(console)
    assert found["verdict"] == "fail"
    assert found["failing_checks"] == ["ids"] and found["gap"] == ["bars"]
    assert found["empty"] == ["notes"] and found["rows"] == 6
    assert found["last_run"]["status"] == "success"


def test_partitions_provenance_and_the_heatmap(console):
    parts = views.partitions(console, "bars")
    assert [(p["partition"], p["rows"], p["first"], p["last"]) for p in parts] == [
        ("2026-11", 3, "2026-11-02", "2026-11-03"),
        ("2026-10", 1, "2026-10-30", "2026-10-30"),
    ]
    assert views.provenance(console, "bars") == [
        {"source": "x", "rows": 3},
        {"source": "y", "rows": 1},
    ]
    assert views.provenance(console, "codes") == []
    heat = views.heatmap(console)
    assert heat["months"] == ["2026-10", "2026-11"]
    (bars,) = heat["datasets"]
    assert (bars["name"], bars["rows"], bars["gaps"]) == ("bars", [1, 3], [0, 1])


def test_a_day_marked_lost_counts_as_lost_not_missing(lake, console):
    from equitylake_core import coverage as cov

    rows = pl.DataFrame(
        {
            "dataset": ["bars"],
            "period": ["2026-11-04"],
            "entity": [""],
            "run": ["mark-lost:1"],
            "asked_at": [datetime.now(UTC)],
            "outcome": ["lost"],
            "note": ["the source dropped this day"],
        }
    )
    with lake.catalog(read_only=False) as catalog:
        cov.record(catalog, rows)
    (bars,) = views.heatmap(console)["datasets"]
    assert (bars["gaps"], bars["lost"]) == ([0, 0], [0, 1])


def test_rows_default_to_the_latest_day_and_filter_by_symbol(console):
    first = views.rows(console, "bars")
    assert (first["start"], first["total"]) == ("2026-11-03", 1)
    picked = views.rows(console, "bars", symbols=["A"], limit=2, offset=1)
    assert picked["total"] == 3 and [r[1] for r in picked["rows"]] == ["A", "A"]
    assert views.rows(console, "codes", symbols=["B"])["rows"] == [["B", "Beta"]]
    with pytest.raises(ValueError, match="no symbol column"):
        views.rows(console, "notes", symbols=["A"])
    with pytest.raises(LookupError):
        views.rows(console, "nope")


def test_a_dataset_page_runs_and_checks(console):
    page = views.dataset(console, "bars")
    assert page["key"] == ["day", "symbol"] and page["has_source"]
    assert page["symbol_filter"] == "symbol"
    assert page["declared_coverage"]["grain"] == "session"
    assert page["revisions"][0]["rows"] == 4
    (latest,) = views.runs(console)
    assert views.run(console, latest["run_id"])["steps"] == []
    with pytest.raises(LookupError):
        views.run(console, "missing")
    report = views.checks(console)
    assert [c["state"] for c in report["checks"]] == ["fail", "ok"]
    assert report["counts"] == {"ok": 1, "info": 0, "warn": 0, "fail": 1}


def test_numbers_are_computed_once_per_snapshot(console, lake):
    calls = []
    console.cached("probe", lambda: calls.append(1))
    console.cached("probe", lambda: calls.append(1))
    assert len(calls) == 1
    with lake.write("second") as write:
        write.put("bars", _bars([(date(2026, 11, 4), "A", 5.0, "x")]))
        write.commit()
    console.cached("probe", lambda: calls.append(1))
    assert len(calls) == 2
    assert views.datasets(console)[0]["state"] == "ok"


def test_a_console_without_market_parts_still_answers(lake):
    bare = Console(lake=lake, title="Bare")
    assert views.health(bare)["verdict"] == "ok"
    assert views.checks(bare) is None and views.runs(bare) == []
    assert views.datasets(bare)[0]["coverage"] is None


def test_the_app_is_read_only_and_answers_loopback_names_only(console):
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    from equitylake_core.app.serve import create_app

    app = create_app(console)
    local = TestClient(app, base_url="http://127.0.0.1:8765")
    assert local.get("/").status_code == 200
    assert local.get("/static/app.js").status_code == 200
    assert local.get("/api/datasets").json()[0]["name"] == "bars"
    assert local.get("/api/datasets/nope").status_code == 404
    assert local.get("/api/datasets/notes/rows?symbols=A").status_code == 400
    assert local.post("/api/datasets").status_code == 405
    assert TestClient(app, base_url="http://localhost").get("/api/health").status_code == 200
    rebound = TestClient(app, base_url="http://lake.example.com")
    assert rebound.get("/api/health").status_code == 403
    remote = TestClient(create_app(console, allow_remote=True), base_url="http://lake.example.com")
    assert remote.get("/api/health").status_code == 200
    assert local.get("/api/sql/presets").json() == []
    assert local.get("/api/sql?q=SELECT%201").status_code == 404


def test_readonly_sql_studio_guards_mutations_and_serves_presets(tmp_path, lake):
    import duckdb

    from equitylake_core.app.serve import (
        SqlPreset,
        create_app,
        guard_select,
        lock_readonly_connection,
        run_readonly_sql,
    )

    for bad in ("", "SELECT 1; SELECT 2", "CREATE TABLE t (x INT)", "PRAGMA version"):
        with pytest.raises(ValueError):
            guard_select(bad)

    secret = tmp_path / "secret.csv"
    secret.write_text("a\n1\n", encoding="utf-8")

    def runner(sql_text: str, limit: int) -> dict:
        with duckdb.connect(":memory:") as con:
            con.execute("CREATE VIEW sample AS SELECT 1 AS n UNION ALL SELECT 2 AS n")
            return run_readonly_sql(
                con,
                sql_text,
                allowed_dirs=[lake.root / "data"],
                snapshot=1,
                limit=limit,
            )

    preset = SqlPreset("sample", "Sample rows", "SELECT n FROM sample ORDER BY n")
    studio = Console(lake=lake, title="SQL Studio", sql_presets=[preset], sql_runner=runner)

    out = views.sql_query(studio, "SELECT n FROM sample ORDER BY n", limit=1)
    assert out["returned"] == 1 and out["total"] == 2 and out["truncated"] is True
    assert out["rows"] == [[1]]
    assert views.sql_presets(studio) == [preset.as_dict()]

    # External files outside allowed_dirs cannot be read.
    with pytest.raises(ValueError, match="Query failed"):
        views.sql_query(studio, f"SELECT * FROM read_csv_auto('{secret.as_posix()}')")

    with duckdb.connect(":memory:") as con:
        lock_readonly_connection(con, [lake.root / "data"])
        kept = "allow_community_extensions", "enable_external_access"
        for name in kept:
            assert con.sql(f"SELECT current_setting('{name}')").fetchall() == [(False,)]
            with pytest.raises(duckdb.Error):
                con.execute(f"SET {name} = true")

    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    client = TestClient(create_app(studio), base_url="http://127.0.0.1:8765")
    assert client.get("/api/sql/presets").json()[0]["id"] == "sample"
    ok = client.get("/api/sql", params={"q": "SELECT n FROM sample ORDER BY n", "limit": 2})
    assert ok.status_code == 200 and ok.json()["rows"] == [[1], [2]]
    assert client.get("/api/sql", params={"q": "DROP VIEW sample"}).status_code == 400
