"""The lake catalog: reads, views and pinned reads of its revisions, and its retention."""

from __future__ import annotations

from datetime import date, datetime, timezone
from multiprocessing import get_context
from pathlib import Path

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

from cnequity.config.loader import Config
from cnequity.storage.catalog_bridge import lake_root
from equitylake_core.catalog import Catalog
from equitylake_core.extensions import ExtensionUnavailableError

FETCHED = datetime(2026, 7, 23, tzinfo=timezone.utc)


def _rows(day: date, closes: dict[str, float], **extra) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "symbol": symbol,
                "trade_date": day,
                "open": close,
                "high": close,
                "low": close,
                "close": close,
                "volume": 100,
                "amount": close * 100,
                "source": "test",
                "data_version": "v1",
                "fetched_at": FETCHED,
                **extra,
            }
            for symbol, close in closes.items()
        ]
    )


def _publish_month(cfg, frame: pl.DataFrame, run_id: str = "next"):
    try:
        return publish_rows(cfg, "daily_bars", frame, run_id=run_id)
    except ExtensionUnavailableError as exc:
        pytest.skip(str(exc))


@pytest.fixture
def cfg(tmp_path):
    config = Config(data_root=tmp_path)
    # January has no pre_close; February does.
    _publish_month(
        config,
        pl.concat(
            [
                _rows(date(2024, 1, 2), {"600000.SH": 10.0, "000001.SZ": 9.0}),
                _rows(date(2024, 2, 1), {"600000.SH": 11.0}, pre_close=10.0),
            ],
            how="diagonal_relaxed",
        ),
        run_id="seed",
    )
    return config


@pytest.fixture
def lake(cfg):
    catalog = Catalog(lake_root(cfg))
    yield catalog
    catalog.close()


@pytest.fixture
def catalog_reads(monkeypatch):
    from cnequity.query import catalog_read

    yield catalog_read
    catalog_read.close_all()


def test_catalog_reads_filter_like_the_partition_scan(cfg, catalog_reads):
    from cnequity.query.parquet_scan import scan_dataset

    everything = scan_dataset(cfg, "daily_bars", partition_col="trade_date").collect()
    assert everything.height == 3
    assert everything.schema["fetched_at"] == pl.Datetime("us", "UTC")
    ranged = scan_dataset(
        cfg,
        "daily_bars",
        partition_col="trade_date",
        start=date(2024, 1, 2),
        end=date(2024, 1, 31),
        symbols=["600000.SH"],
    ).collect()
    assert ranged.select("symbol", "trade_date").rows() == [("600000.SH", date(2024, 1, 2))]


def test_a_published_table_is_file_complete(cfg):
    # January loses a symbol: a partial delete in a small, unpartitioned table.
    _publish_month(cfg, _rows(date(2024, 1, 2), {"600000.SH": 10.5}, pre_close=None))
    with Catalog(lake_root(cfg)) as lake:
        files = lake.data_files("daily_bars")
        assert files
        scanned = pl.scan_parquet(
            files, hive_partitioning=False, extra_columns="ignore", missing_columns="insert"
        ).collect()
        count = lake.execute('SELECT count(*) FROM "daily_bars"').fetchone()[0]
    assert scanned.height == count == 2


def test_sql_views_read_the_catalog_files_and_stay_inside_the_sandbox(cfg, catalog_reads):
    from cnequity.mcp_server.tools import _configure_sql_connection
    from cnequity.query.views import views_connection

    con = views_connection(cfg)
    try:
        sql = con.execute(
            "SELECT sql FROM duckdb_views() WHERE view_name = 'daily_bars_including_otc'"
        ).fetchone()[0]
        # Catalog file paths keep the platform's separator (backslashes on Windows).
        assert (lake_root(cfg) / "data").as_posix() in sql.replace("\\", "/")
        _configure_sql_connection(con, cfg)
        rows = con.execute(
            "SELECT symbol, trade_date, pre_close FROM daily_bars ORDER BY trade_date, symbol"
        ).fetchall()
    finally:
        con.close()
    assert rows == [
        ("000001.SZ", date(2024, 1, 2), None),
        ("600000.SH", date(2024, 1, 2), None),
        ("600000.SH", date(2024, 2, 1), 10.0),
    ]


def test_a_read_pinned_to_an_earlier_revision_uses_that_snapshot(tmp_path, catalog_reads):
    config = Config(data_root=tmp_path)
    first = _publish_month(config, _rows(date(2024, 1, 2), {"600000.SH": 10.0}), "first")
    _publish_month(config, _rows(date(2024, 3, 1), {"600000.SH": 12.0}, pre_close=11.5))

    earlier = catalog_reads.published_files(config, "daily_bars", first.revision_id)
    assert earlier is not None
    files, schema = earlier
    rows = pl.scan_parquet(files, schema=schema, extra_columns="ignore", missing_columns="insert")
    assert rows.collect().height == 1  # March is not in the first revision

    # Once the catalog has let that snapshot's files go, it no longer answers for it.
    catalog_reads.close_all()
    with Catalog(lake_root(config)) as lake:
        lake.execute("CALL ducklake_expire_snapshots('lake', older_than => now() + INTERVAL 1 DAY)")
        lake.execute("CALL ducklake_cleanup_old_files('lake', cleanup_all => true)")
    assert catalog_reads.published_files(config, "daily_bars", first.revision_id) is None


def test_retention_keeps_recent_and_held_revisions_and_deletes_after_the_grace(cfg, catalog_reads):
    from cnequity.storage.revisions import RevisionStore
    from equitylake_core.retention import apply_retention

    revisions = [RevisionStore(cfg.meta_root, cfg.curated_root).latest("daily_bars").revision_id]
    for month in range(3, 9):
        published = _publish_month(
            cfg, _rows(date(2024, month, 1), {"600000.SH": 1.0 * month}), f"m{month}"
        )
        revisions.append(published.revision_id)
    catalog_reads.close_all()
    oldest, held, recent = revisions[0], revisions[1], revisions[-2]
    hold = {f"revision/daily_bars/{held}"}

    with Catalog(lake_root(cfg)) as lake:
        preview = apply_retention(lake, keep=2, held=hold, apply=False)
        assert preview.snapshots_expired > 0 and preview.files_deleted == 0
    assert (
        catalog_reads.published_files(cfg, "daily_bars", oldest) is not None
    )  # nothing changed yet
    catalog_reads.close_all()

    with Catalog(lake_root(cfg)) as lake:
        # Expired, but their files wait out the grace period.
        kept = apply_retention(lake, keep=2, held=hold, apply=True)
        assert kept.files_deleted == 0
        gone = apply_retention(lake, keep=2, held=hold, apply=True, grace_hours=-1)
    # Each revision here only added a month's file, so no file was replaced
    # and expiring the old snapshots frees none.
    assert gone.files_deleted == 0
    assert catalog_reads.published_files(cfg, "daily_bars", oldest) is None
    assert catalog_reads.published_files(cfg, "daily_bars", held) is not None
    assert catalog_reads.published_files(cfg, "daily_bars", recent) is not None
    assert catalog_reads.published_files(cfg, "daily_bars", revisions[-1]) is not None


def _stray(lake, name: str, *, days_old: float) -> Path:
    import os
    import time

    path = lake.table_dir("daily_bars") / "2024-01" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    _rows(date(2024, 1, 2), {"600000.SH": 99.0}).write_parquet(path)
    stamp = time.time() - days_old * 86400
    os.utime(path, (stamp, stamp))
    return path


def test_retention_reads_holds_after_entering_the_writer_lock(tmp_path, monkeypatch):
    from contextlib import contextmanager

    from cnequity.storage import catalog_bridge
    from cnequity.storage.lifecycle import LifecycleStore
    from equitylake_core.records import revision_snapshot

    config = Config(data_root=tmp_path, revision_keep_generations=1)
    day = date(2024, 1, 2)
    older = publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 10.0}), run_id="older")
    publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 11.0}), run_id="newer")
    assert older is not None
    store = LifecycleStore(config.meta_root)
    store._save(
        {
            "schema_version": 1,
            "meta_root": str(store.meta),
            "lake_id": "test-lake",
            "holds": {},
        }
    )
    lock = catalog_bridge.lake_mutation_lock

    @contextmanager
    def hold_before_retention_acquires(*args, **kwargs):
        store.hold(f"revision/daily_bars/{older.revision_id}", "keep historical revision")
        with lock(*args, **kwargs):
            yield

    # Patched where retention uses it: a module first imported while the lock
    # module itself is patched would keep this stand-in for later tests.
    monkeypatch.setattr(catalog_bridge, "lake_mutation_lock", hold_before_retention_acquires)
    catalog_bridge.catalog_retention(config, apply=True)
    with Catalog(lake_root(config), read_only=True) as catalog:
        version, _ = revision_snapshot(catalog, "daily_bars", older.revision_id)
        assert catalog.execute(
            f"SELECT close FROM daily_bars AT (VERSION => {version})"
        ).fetchall() == [(10.0,)]


def test_catalog_retention_ignores_a_note_citing_a_revision_and_keeps_a_hold(tmp_path):
    from cnequity.storage.catalog_bridge import catalog_retention
    from cnequity.storage.lifecycle import LifecycleStore
    from equitylake_core.records import revision_snapshot

    config = Config(data_root=tmp_path / "lake", revision_keep_generations=1)
    day = date(2024, 1, 2)
    cited = publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 10.0}), run_id="a")
    held = publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 11.0}), run_id="b")
    publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 12.0}), run_id="c")
    notes = config.meta_root / "research"
    notes.mkdir()
    (notes / "report.md").write_text(f"revision {cited.revision_id}", encoding="utf-8")
    LifecycleStore(config.meta_root).hold(
        f"revision/daily_bars/{held.revision_id}", "kept for review", until=date.today()
    )
    catalog_retention(config, apply=True)
    with Catalog(lake_root(config), read_only=True) as catalog:
        assert revision_snapshot(catalog, "daily_bars", cited.revision_id) is None
        version, _ = revision_snapshot(catalog, "daily_bars", held.revision_id)
        assert catalog.execute(
            f"SELECT close FROM daily_bars AT (VERSION => {version})"
        ).fetchall() == [(11.0,)]


def _read_pinned_snapshot(root, channel):
    with channel, Catalog(root, read_only=True) as reader, reader.pin_snapshot() as held:
        channel.send(held)
        if channel.poll(30):
            channel.recv()
            rows = reader.execute(f"SELECT close FROM daily_bars AT (VERSION => {held})").fetchall()
            channel.send(rows)


def test_retention_skips_an_active_snapshot_while_publication_can_continue(tmp_path):
    from cnequity.storage.catalog_bridge import catalog_retention
    from equitylake_core.lock import lake_read

    config = Config(data_root=tmp_path, revision_keep_generations=1)
    day = date(2024, 1, 2)
    root = lake_root(config)
    publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 10.0}), run_id="first")
    ctx = get_context("spawn")
    parent, child = ctx.Pipe()
    process = ctx.Process(target=_read_pinned_snapshot, args=(root, child))
    process.start()
    child.close()
    try:
        with parent:
            assert parent.poll(20)
            held = parent.recv()
            publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 11.0}), run_id="second")
            with lake_read(root):
                outcome = catalog_retention(config, apply=True)
                assert outcome["active_readers"] and not outcome["applied"]
            outcome = catalog_retention(config, apply=True)
            assert outcome["active_readers"] and outcome["applied"]
            parent.send("read")
            assert parent.poll(20)
            assert parent.recv() == [(10.0,)]
    finally:
        process.join(5)
        if process.is_alive():
            process.terminate()
            process.join(5)
    assert process.exitcode == 0
    catalog_retention(config, apply=True)
    with Catalog(root, read_only=True) as reader:
        from equitylake_core.catalog import CatalogError

        with (
            pytest.raises(CatalogError, match="snapshot .* has expired"),
            reader.pin_snapshot(held),
        ):
            pytest.fail("retention should expire the snapshot after the reader exits")


def test_zero_retention_never_applies_catalog_cleanup(cfg, lake, monkeypatch):
    from cnequity.storage import catalog_bridge

    old = _stray(lake, "left-by-a-crash.parquet", days_old=3)
    lake.close()
    cfg.revision_keep_generations = 0

    def refused(*args, **kwargs):
        pytest.fail("disabled retention attempted to delete orphans")

    monkeypatch.setattr(catalog_bridge, "delete_orphans", refused)
    preview = catalog_bridge.catalog_retention(cfg, apply=False)
    assert catalog_bridge.catalog_retention(cfg, apply=True) == preview
    assert preview["keep_revisions"] == 0
    assert preview["snapshots_expired"] == preview["files_deleted"] == 0
    assert not preview["applied"]
    assert old.exists()


def test_retention_deletes_files_no_snapshot_registers_once_past_the_grace(cfg, lake):
    from cnequity.storage.catalog_bridge import catalog_retention

    registered = {
        Path(row[0])
        for row in lake.execute(
            "SELECT data_file FROM ducklake_list_files('lake', 'daily_bars')"
        ).fetchall()
    }
    old = _stray(lake, "left-by-a-crash.parquet", days_old=3)
    fresh = _stray(lake, "placed-just-now.parquet", days_old=0)
    lake.close()

    assert catalog_retention(cfg, apply=False)["orphans_deleted"] == 0
    result = catalog_retention(cfg, apply=True)
    assert result["orphans_deleted"] == 1
    assert not old.exists() and fresh.exists()
    assert all(path.exists() for path in registered)


def _factors(day: date, factor: float) -> pl.DataFrame:
    from cnequity.domain.schemas import ADJ_FACTORS_SCHEMA

    return pl.DataFrame(
        [
            {
                "symbol": "600000.SH",
                "trade_date": day,
                "adjust_type": "hfq",
                "factor": factor,
                "source": "test",
                "data_version": "v1",
                "fetched_at": FETCHED,
            }
        ],
        schema=ADJ_FACTORS_SCHEMA,
    )


def _factor_at(root, revision_id: str) -> tuple[int, list]:
    from equitylake_core.records import revision_snapshot

    with Catalog(root, read_only=True) as catalog:
        version, _ = revision_snapshot(catalog, "adj_factors", revision_id)
        rows = catalog.execute(f"SELECT factor FROM adj_factors AT (VERSION => {version})")
        return version, rows.fetchall()


def _live(root) -> set[int]:
    with Catalog(root, read_only=True) as catalog:
        rows = catalog.execute("SELECT snapshot_id FROM ducklake_snapshots('lake')").fetchall()
    return {int(row[0]) for row in rows}


def test_retention_keeps_no_old_snapshot_for_a_dataset_that_has_not_changed(tmp_path):
    from equitylake_core.retention import apply_retention, plan_retention

    config = Config(data_root=tmp_path)
    root = lake_root(config)
    day = date(2024, 1, 2)
    publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 10.0}), run_id="bars-0")
    factors = publish_rows(config, "adj_factors", _factors(day, 1.0), run_id="factors")
    for close in (11.0, 12.0, 13.0):
        publish_rows(config, "daily_bars", _rows(day, {"600000.SH": close}), run_id=f"{close}")
    recorded, _ = _factor_at(root, factors.revision_id)

    with Catalog(root) as catalog:
        # Each dataset keeps only its current revision: the latest snapshot holds both.
        assert plan_retention(catalog, keep=1).keep == {catalog.snapshot()}
        preview = apply_retention(catalog, keep=1)
        assert preview.bytes_freed > 0 and preview.snapshots_expired > 0
        result = apply_retention(catalog, keep=1, apply=True, grace_hours=-1)
    assert result.applied and result.files_deleted > 0
    assert recorded not in _live(root)
    version, rows = _factor_at(root, factors.revision_id)
    assert version != recorded and rows == [(1.0,)]


def test_retention_moves_a_kept_revision_to_a_later_snapshot_with_the_same_rows(tmp_path):
    from equitylake_core.retention import apply_retention

    config = Config(data_root=tmp_path)
    root = lake_root(config)
    day = date(2024, 1, 2)
    publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 10.0}), run_id="bars-0")
    first = publish_rows(config, "adj_factors", _factors(day, 1.0), run_id="f1")
    first_recorded, _ = _factor_at(root, first.revision_id)
    publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 11.0}), run_id="bars-1")
    second = publish_rows(config, "adj_factors", _factors(day, 2.0), run_id="f2")
    publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 12.0}), run_id="bars-2")

    with Catalog(root) as catalog:
        assert apply_retention(catalog, keep=2, apply=True).applied
    assert first_recorded not in _live(root)
    assert _factor_at(root, first.revision_id)[1] == [(1.0,)]

    # The revision that was current when retention ran stays readable once replaced.
    publish_rows(config, "adj_factors", _factors(day, 3.0), run_id="f3")
    assert _factor_at(root, second.revision_id)[1] == [(2.0,)]
    with Catalog(root) as catalog:
        assert apply_retention(catalog, keep=2, apply=True).applied
    assert _factor_at(root, second.revision_id)[1] == [(2.0,)]
    with Catalog(root, read_only=True) as catalog:
        from equitylake_core.records import revision_snapshot

        # Out of the newest two: no longer readable, and no longer pointed at.
        assert revision_snapshot(catalog, "adj_factors", first.revision_id) is None


def test_retention_keeps_a_replaced_revision_only_within_the_days_unless_held(tmp_path):
    import time

    from equitylake_core.retention import plan_retention

    config = Config(data_root=tmp_path)
    root = lake_root(config)
    day = date(2024, 1, 2)
    publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 10.0}), run_id="bars")
    first = publish_rows(config, "adj_factors", _factors(day, 1.0), run_id="f1")
    publish_rows(config, "adj_factors", _factors(day, 2.0), run_id="f2")
    first_recorded, _ = _factor_at(root, first.revision_id)
    later = time.time() + 3 * 86400
    held = {f"revision/adj_factors/{first.revision_id}"}
    with Catalog(root, read_only=True) as catalog:
        assert first_recorded in plan_retention(catalog, keep=5, keep_days=7, now=later).keep
        assert first_recorded not in plan_retention(catalog, keep=5, keep_days=1, now=later).keep
        assert first_recorded in plan_retention(catalog, keep=5, keep_days=0, now=later).keep
        assert (
            first_recorded
            in plan_retention(catalog, keep=5, held=held, keep_days=1, now=later).keep
        )


def test_an_upgrade_holds_the_lake_as_it_found_it_and_retention_keeps_it(tmp_path, monkeypatch):
    """The hold names the snapshot before the first migration; retention honours it."""
    from cnequity.ops import upgrade as upgrading
    from cnequity.storage import migrations
    from cnequity.storage.catalog_bridge import catalog_retention
    from cnequity.storage.lifecycle import LifecycleStore

    config = Config(data_root=tmp_path)
    root = lake_root(config)
    day = date(2024, 1, 2)
    publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 10.0}), run_id="bars-0")
    found = _live(root)
    publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 11.0}), run_id="bars-1")
    before = max(_live(root))
    monkeypatch.setattr("cnequity.storage.lake_record.BRIDGE_MIGRATIONS", {})
    ran = []

    def fix(cfg, *, apply):
        ran.append(apply)
        return {"rows": 0}

    monkeypatch.setattr(
        migrations, "MIGRATIONS", (migrations.Migration("fix", "A fix", "99.0.0", fix),)
    )

    result = upgrading.run(config)

    assert result["done"] and ran == [True]
    holds = LifecycleStore(config.meta_root).registry()["holds"]
    assert "fix" in holds[f"snapshot/{before}"][0]["reason"]
    assert upgrading.plan(config)["migrations"] == []  # recorded, so not owed again
    publish_rows(config, "daily_bars", _rows(day, {"600000.SH": 12.0}), run_id="bars-2")
    catalog_retention(config, apply=True, keep=1)
    assert before in _live(root)
    assert not found & _live(root)  # an unheld older snapshot went


def test_a_new_table_takes_the_declared_types_not_the_first_files(tmp_path):
    # industry_index once stored its counts as UINTEGER (the frame's UInt32)
    # though they are declared BIGINT.
    config = Config(data_root=tmp_path)
    rows = pl.DataFrame(
        {
            "trade_date": [date(2024, 1, 2)],
            "industry_code": ["801010"],
            "level": ["L1"],
            "weighting": ["equal"],
            "ret": [0.01],
            "n_members": [10],
            "n_priced": [9],
            "n_excluded": [1],
            "amount": [1.0],
            "source": ["derived"],
            "data_version": ["v"],
            "fetched_at": [datetime(2024, 1, 2, tzinfo=timezone.utc)],
        },
        schema_overrides={c: pl.UInt32 for c in ("n_members", "n_priced", "n_excluded")},
    )
    publish_rows(config, "industry_index", rows)
    with Catalog(lake_root(config), read_only=True) as catalog:
        types = catalog.column_types("industry_index")
        stored = catalog.execute("SELECT n_members, n_excluded FROM industry_index").fetchall()
    assert {types[c] for c in ("n_members", "n_priced", "n_excluded")} == {"BIGINT"}
    assert stored == [(10, 1)]
