"""`cne migrate` and meta/state/lake.json: which one-off fixes a lake still owes."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from click.testing import CliRunner

from cnequity.cli.main import cli
from cnequity.diagnostics.report import build_report
from cnequity.storage import migrations
from cnequity.storage.layout import init_data_layout
from cnequity.storage.migrations import MIGRATIONS, affected, lake_path, owed, read_lake


@pytest.fixture
def fake_registry(monkeypatch):
    calls: list[tuple[str, bool]] = []
    counts = {"first": 3, "second": 0}

    def make(name):
        def run(config, *, apply):
            calls.append((name, apply))
            return {"applied": apply, "rows": counts[name]}

        return run

    registry = (
        migrations.Migration("first", "First fix", "0.18.0", make("first")),
        migrations.Migration("second", "Second fix", "0.18.0", make("second")),
    )
    monkeypatch.setattr(migrations, "MIGRATIONS", registry)
    # The mechanism, apart from the 0.25 upgrade a bare test lake would owe.
    monkeypatch.setattr("cnequity.storage.lake_record.BRIDGE_MIGRATIONS", {})
    return calls, counts


def test_a_new_lake_is_stamped_and_owes_nothing(config):
    init_data_layout(config)

    record = read_lake(config)

    assert record["created_with"] == migrations.package_version()
    assert owed(config) == [
        m
        for m in MIGRATIONS
        if not m.optional
        and migrations._parse(m.introduced_in) > migrations._parse(record["created_with"])
    ]


def test_an_old_lake_re_running_init_is_not_stamped(config):
    import polars as pl

    # Any published data marks the lake as old; a name no DuckDB view reads.
    dataset = config.curated_root / "legacy_dataset"
    dataset.mkdir(parents=True)
    pl.DataFrame({"symbol": ["600519.SH"]}).write_parquet(dataset / "part.parquet")

    init_data_layout(config)

    assert not lake_path(config).exists()
    assert owed(config) == [m for m in MIGRATIONS if not m.optional]


def test_preview_changes_nothing_and_apply_records(config, fake_registry):
    calls, _ = fake_registry
    args = ["migrate", "--config", str(config.config_path)]

    preview = CliRunner().invoke(cli, args)
    assert preview.exit_code == 0, preview.output
    assert "would change 3 row(s)" in preview.output
    assert calls == [("first", False), ("second", False)]
    assert not lake_path(config).exists()

    applied = CliRunner().invoke(cli, [*args, "--apply"])
    assert applied.exit_code == 0, applied.output
    done = read_lake(config)["migrations"]
    assert done["first"]["status"] == "applied" and done["first"]["affected"] == 3
    assert done["second"]["status"] == "not_needed"

    again = CliRunner().invoke(cli, args)
    assert "Nothing owed" in again.output


def test_only_reruns_a_recorded_migration_and_rejects_unknown_ids(config, fake_registry):
    calls, _ = fake_registry
    CliRunner().invoke(cli, ["migrate", "--apply", "--config", str(config.config_path)])
    calls.clear()

    rerun = CliRunner().invoke(
        cli, ["migrate", "--only", "first", "--config", str(config.config_path)]
    )
    assert rerun.exit_code == 0, rerun.output
    assert calls == [("first", False)]

    bad = CliRunner().invoke(
        cli, ["migrate", "--only", "nope", "--config", str(config.config_path)]
    )
    assert bad.exit_code != 0
    assert "unknown migration" in bad.output


def test_a_failure_stops_and_records_nothing_after_it(config, monkeypatch):
    monkeypatch.delenv("CNE_LOG_DIR", raising=False)

    def boom(config, *, apply):
        raise RuntimeError("exchange source disabled")

    registry = (
        migrations.Migration("broken", "Broken", "0.18.0", boom),
        migrations.Migration("later", "Later", "0.18.0", lambda c, *, apply: {"rows": 0}),
    )
    monkeypatch.setattr(migrations, "MIGRATIONS", registry)

    result = CliRunner().invoke(
        cli, ["migrate", "--apply", "--json", "--config", str(config.config_path)]
    )

    assert result.exit_code == 1
    payload = json.loads(result.stdout)
    assert "cne-migrate-" in result.stderr
    assert [item["id"] for item in payload["migrations"]] == ["broken"]
    assert read_lake(config).get("migrations", {}) == {}
    (log,) = (config.data_root / "logs").glob("cne-migrate-*.log")
    text = log.read_text(encoding="utf-8")
    assert "migration broken failed" in text and "exchange source disabled" in text


def test_doctor_reports_owed_migrations(config, fake_registry):
    config.meta_root.mkdir(parents=True, exist_ok=True)

    report = build_report(config=config)

    assert any("lake migration" in str(f.title) for f in report.findings)


def test_affected_counts_nested_rows_and_settled_keys():
    assert affected({"datasets": {"a": {"rows": 2}, "b": {"rows": 3}}}) == 5
    assert affected({"resolved_sessions": ["d1"], "resolved_prelisting_keys": ["k1", "k2"]}) == 3
    assert affected({"note": "nothing to repair"}) == 0
    # A report that read 100 rows and rewrites 3 counts 3.
    assert affected({"rows": 100, "rows_changed": 3}) == 3


def test_every_migration_still_resolves_its_repair():
    """The one-off repair commands are gone; `cne migrate` is how an old lake reaches them."""
    import inspect

    for migration in MIGRATIONS:
        closure = inspect.getclosurevars(migration.run)
        module = closure.nonlocals.get("module")
        name = closure.nonlocals.get("name")
        if module is None:  # the missing-values pair calls its repair directly
            continue
        import importlib

        assert callable(
            getattr(importlib.import_module(f"cnequity.storage.repairs.{module}"), name)
        ), migration.id


def _old_lake(config, record: dict | None = None):
    """What only a release before 0.25.0 left: a revision pointer file."""
    pointer = config.meta_root / "revisions" / "daily_bars" / "current.json"
    pointer.parent.mkdir(parents=True, exist_ok=True)
    pointer.write_text("{}", encoding="utf-8")
    if record is not None:
        lake_path(config).parent.mkdir(parents=True, exist_ok=True)
        lake_path(config).write_text(json.dumps(record), encoding="utf-8")


def test_a_lake_from_before_0_25_is_refused_everywhere(config):
    from cnequity.storage.lake_record import LakeMigrationRequired, require_writable_lake

    _old_lake(config)
    with pytest.raises(LakeMigrationRequired, match="Install cnequity 0.25.x"):
        require_writable_lake(config)
    result = CliRunner().invoke(cli, ["migrate", "--config", str(config.config_path)])
    assert result.exit_code != 0 and "0.25.x" in result.output
    report = build_report(config)
    assert any("0.25.0 upgrade" in str(finding.title) for finding in report.findings)


def test_a_lake_that_finished_the_0_25_upgrade_is_used(config):
    from cnequity.storage.lake_record import BRIDGE_MIGRATIONS, bridge_owed

    # Built by 0.22: the migrations introduced up to 0.22 were never owed.
    owed_by_022 = {
        name: {"status": "applied"}
        for name, introduced in BRIDGE_MIGRATIONS.items()
        if migrations._parse(introduced) > migrations._parse("0.22.0")
    }
    _old_lake(config, {"created_with": "0.22.0", "migrations": owed_by_022})
    assert bridge_owed(config) == []
    # One step short is refused.
    del owed_by_022["meta-layout"]
    _old_lake(config, {"created_with": "0.22.0", "migrations": owed_by_022})
    assert bridge_owed(config) == ["meta-layout"]
    # A lake older than lake.json itself had to record every one.
    _old_lake(config, {"migrations": {name: {} for name in BRIDGE_MIGRATIONS}})
    assert bridge_owed(config) == []


def test_a_lake_built_on_this_release_needs_no_bridge(config):
    from cnequity.storage.lake_record import bridge_owed

    init_data_layout(config)
    assert bridge_owed(config) == []


def test_trading_status_moves_from_month_to_year_files(config, monkeypatch):
    """The rows stay; each year's months become one file in that year's folder."""
    import dataclasses
    from datetime import date, datetime, timezone

    import polars as pl
    from tests.catalog_seed import publish_rows

    from cnequity.domain.datasets import DATASETS
    from cnequity.query import load
    from cnequity.storage.catalog_bridge import lake_root
    from equitylake_core.catalog import Catalog

    init_data_layout(config)
    days = [date(2023, 12, 29), date(2024, 1, 2), date(2024, 2, 1), date(2024, 6, 28)]
    rows = pl.DataFrame(
        {
            "symbol": ["600519.SH", "000001.SZ"] * len(days),
            "trade_date": [day for day in days for _ in range(2)],
            "is_trading": [True] * (2 * len(days)),
            "status": ["normal"] * (2 * len(days)),
            "risk_warning": [False] * (2 * len(days)),
            "source": ["exchange"] * (2 * len(days)),
            "data_version": ["v1"] * (2 * len(days)),
            "fetched_at": [datetime(2026, 1, 1, tzinfo=timezone.utc)] * (2 * len(days)),
        }
    )
    month = dataclasses.replace(DATASETS["trading_status"], partition_granularity="month")
    with monkeypatch.context() as patch:
        patch.setitem(DATASETS, "trading_status", month)
        publish_rows(config, "trading_status", rows)

    def folders():
        with Catalog(lake_root(config), read_only=True) as catalog:
            table = catalog.table_dir("trading_status")
            files = catalog.execute(
                "SELECT data_file FROM ducklake_list_files('lake', ?)", ["trading_status"]
            ).fetchall()
        return sorted({Path(path).relative_to(table).parts[0] for (path,) in files})

    assert folders() == [
        "2023-12",
        "2024-01",
        "2024-02",
        "2024-06",
    ]
    migration = next(m for m in MIGRATIONS if m.id == "trading-status-year-partitions")
    preview = migration.run(config, apply=False)
    assert preview["rows_changed"] == 8 and preview["partitions"] == 2
    assert folders() == [
        "2023-12",
        "2024-01",
        "2024-02",
        "2024-06",
    ]

    applied = migration.run(config, apply=True)
    assert applied["rows_changed"] == 8 and applied["revision"]
    assert folders() == ["2023", "2024"]
    key = ["symbol", "trade_date"]
    assert (
        load("trading_status", config=config).sort(key).select(rows.columns).equals(rows.sort(key))
    )
    # Laid out by year now, so a second run has nothing to do.
    assert migration.run(config, apply=True)["rows_changed"] == 0


def test_repartition_of_a_dataset_the_lake_never_wrote_has_nothing_to_do(config):
    """A demo lake, or one whose init stopped early, has no trading_status table at all."""
    from datetime import date, datetime, timezone

    import polars as pl
    from tests.catalog_seed import publish_rows

    init_data_layout(config)
    publish_rows(
        config,
        "trading_calendar",
        pl.DataFrame(
            {
                "exchange": ["SSE"],
                "trade_date": [date(2026, 12, 9)],
                "is_trading": [True],
                "source": ["exchange"],
                "data_version": ["v1"],
                "fetched_at": [datetime(2026, 1, 1, tzinfo=timezone.utc)],
            }
        ),
    )
    migration = next(m for m in MIGRATIONS if m.id == "trading-status-year-partitions")
    assert migration.run(config, apply=False)["rows_changed"] == 0
    assert migration.run(config, apply=True)["rows_changed"] == 0
