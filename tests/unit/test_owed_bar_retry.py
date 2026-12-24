"""The daily run retries the daily bars the coverage planner owes from the last 45 days."""

from __future__ import annotations

from datetime import date

from cnequity.cli import backfill_cmds, run_cmds
from cnequity.config import Config
from cnequity.quality import planned_coverage
from cnequity.run_scope import backfill_of, set_backfill

DAY = date(2026, 11, 19)
RECENT, OLD = date(2026, 11, 13), date(2026, 9, 1)  # inside and outside the 45 days


def _lake(tmp_path) -> Config:
    return Config(data_root=tmp_path / "data")


def test_the_retry_repairs_the_planner_s_keys_and_puts_the_window_back(tmp_path, monkeypatch):
    cfg = _lake(tmp_path)
    plans = iter([[("600000.SH", RECENT), ("600001.SH", RECENT)], [("600001.SH", RECENT)]])
    monkeypatch.setattr(planned_coverage, "gap_keys", lambda c, ds, day: next(plans))
    seen = {}

    def repair(c, dataset, workers, *, since=None, owed_rows=None):
        seen.update(since=since, rows=owed_rows)
        set_backfill(c, active=True, symbols=["600000.SH"], start=RECENT, end=RECENT)
        return {"status": "warning"}

    monkeypatch.setattr(backfill_cmds, "_repair_outstanding", repair)
    before = backfill_of(cfg)
    out = backfill_cmds.retry_recent_owed(cfg, "daily_bars", DAY)
    assert seen["since"] == date(2026, 10, 5)
    assert [row["symbol"] for row in seen["rows"]] == ["600000.SH", "600001.SH"]
    assert out["outstanding"] == {"before": 2, "filled": 1, "still_owed": 1}
    assert out["coverage_status"] == out["publication_status"] == "partial"
    assert out["usable_result"]
    assert out["status"] == "degraded"
    assert backfill_of(cfg) == before and not backfill_of(cfg).active
    # Nothing is written to meta/state.
    assert not (cfg.meta_root / "state" / "daily_bars.json").exists()


def test_retry_receipt_counts_resolved_pairs_even_if_new_gaps_appear(tmp_path, monkeypatch):
    plans = iter([[("600000.SH", RECENT)], [("600001.SH", RECENT), ("600002.SH", DAY)]])
    monkeypatch.setattr(planned_coverage, "gap_keys", lambda *args: next(plans))
    monkeypatch.setattr(
        backfill_cmds,
        "_repair_outstanding",
        lambda *a, **k: dict(
            status="success", coverage_status="complete", publication_status="unchanged"
        ),
    )
    out = backfill_cmds.retry_recent_owed(_lake(tmp_path), "daily_bars", DAY)
    assert out["outstanding"] == {"before": 1, "filled": 1, "still_owed": 2}
    assert out["coverage_status"] == out["publication_status"] == "partial"


def test_only_the_recent_keys_are_repaired_and_older_debt_stays_owed(tmp_path, monkeypatch):
    cfg = _lake(tmp_path)
    asked = []
    monkeypatch.setattr("cnequity.steps.bars.bar_scope._last_final_session", lambda *a, **k: DAY)
    monkeypatch.setattr(backfill_cmds, "_bar_fingerprint", lambda *a, **k: None)
    owed = [("000001.SZ", RECENT), ("000002.SZ", OLD)]
    monkeypatch.setattr(
        planned_coverage,
        "owed_cells",
        lambda c, ds, start, end: [(s, d) for s, d in owed if start <= d <= end],
    )

    def once(c, dataset):
        window = backfill_of(c)
        asked.append((tuple(window.symbols or ()), window.start, window.end))
        return {"status": "success"}

    monkeypatch.setattr(backfill_cmds, "_backfill_once", once)
    out = backfill_cmds._repair_outstanding(cfg, "daily_bars", 1, since=date(2026, 10, 5))
    assert asked == [(("000001.SZ",), RECENT, RECENT)]
    # Nothing landed (the planner still owes it), and the old key was not tried.
    assert out["outstanding"] == {"before": 1, "filled": 0, "still_owed": 1}


def test_a_failed_retry_never_fails_the_day(tmp_path, monkeypatch):
    def broken(c, dataset, day):
        raise RuntimeError("tdx down")

    monkeypatch.setattr(backfill_cmds, "retry_recent_owed", broken)
    out = run_cmds._retry_owed_bars(Config(data_root=tmp_path / "data"), DAY)
    assert out["status"] == "failed" and "tdx down" in out["error"]


def test_the_daily_run_retries_owed_bars(tmp_path, monkeypatch):
    from types import SimpleNamespace

    cfg = SimpleNamespace(
        schedule_groups={"core": SimpleNamespace(steps=["daily_bars"], cadence="daily")},
        events_groups={},
    )
    calls = []
    monkeypatch.setattr(run_cmds, "_group_is_runnable", lambda c, g: True)
    monkeypatch.setattr("cnequity.orchestrator.cadence.due_steps", lambda g, d: g.steps)
    monkeypatch.setattr(run_cmds, "_settled_session", lambda c, td: DAY)
    monkeypatch.setattr(run_cmds, "attach_revision_retention", lambda c, p: None)
    monkeypatch.setattr(run_cmds, "emit_json", lambda payload, **k: calls.append(payload))
    monkeypatch.setattr(
        run_cmds, "_retry_owed_bars", lambda c, day: {"status": "success", "day": day}
    )
    engine = SimpleNamespace(run_job=lambda *a, **k: {"status": "success"})
    run_cmds._run_all_groups(cfg, engine, None, backfill=False, repairs=[])
    assert calls[-1]["owed_bars"]["day"] == DAY


def test_owed_keys_are_counted_not_recorded_and_no_absence_is_cached(tmp_path):
    from cnequity.steps.common import load_negative_evidence, owe_keys, record_negative_evidence

    cfg = _lake(tmp_path)
    assert owe_keys(cfg, "daily_bars", {("600000.SH", DAY)}, run_id="r", reason="x") == 1
    record_negative_evidence(
        cfg, "daily_bars", ["000003.SZ"], RECENT, DAY, reason="verified_no_data", source="t"
    )
    assert load_negative_evidence(cfg, "daily_bars") == []
    assert not (cfg.meta_root / "state" / "daily_bars.json").exists()


def test_the_repair_derives_factors_once_after_every_yearly_pass(tmp_path, monkeypatch):
    """2026-11-23: twelve 1991-94 months each paid a ~4-minute factor sync.

    The passes now only note what changed; factors are realigned once for the
    union of symbols, and suspensions once per window, overlapping months
    merged. A pass that failed but published bars still gets its lineage.
    The keys go a year per pass: 1991's two months share one.
    """
    from cnequity.derive import lineage

    cfg = _lake(tmp_path)
    monkeypatch.setattr("cnequity.steps.bars.bar_scope._last_final_session", lambda *a, **k: DAY)
    owed = [
        ("000004.SZ", date(1991, 10, 9)),
        ("000003.SZ", date(1991, 11, 7)),
        ("600652.SH", date(1994, 4, 4)),
    ]
    monkeypatch.setattr(
        planned_coverage, "owed_cells", lambda c, ds, start, end: owed if start is None else []
    )
    monkeypatch.setattr(backfill_cmds, "_bar_fingerprint", lambda *a, **k: object())
    statuses = iter(["success", "failed"])
    monkeypatch.setattr(
        backfill_cmds, "_backfill_once", lambda c, ds: {"status": next(statuses), "rows_written": 1}
    )
    scopes = iter(
        [
            (["000003.SZ", "000004.SZ"], date(1991, 10, 1), date(1991, 11, 1)),
            (["600652.SH"], date(1994, 4, 1), date(1994, 4, 1)),
        ]
    )
    monkeypatch.setattr(lineage, "changed_bar_scope", lambda before, after: next(scopes))
    synced, derived = [], []

    def sync(c, affected, **kwargs):
        synced.append(sorted(affected))
        return {"synchronized": True}

    def derive(c, start, end):
        derived.append((start, end))
        return {"status": "success"}

    monkeypatch.setattr(backfill_cmds, "_sync_adj_factors", sync)
    monkeypatch.setattr(backfill_cmds, "_derive_suspensions", derive)
    out = backfill_cmds._repair_outstanding(cfg, "daily_bars", 1)

    assert synced == [["000003.SZ", "000004.SZ", "600652.SH"]]
    assert derived == [
        (date(1991, 7, 3), date(1991, 11, 7)),
        (date(1994, 1, 1), date(1994, 4, 4)),
    ]
    assert out["passes"] == 2
    assert out["followups"][0]["months"] == ["1991-10", "1994-04"]


def test_suspension_windows_merge_only_when_they_overlap():
    spans = [
        (date(2020, 3, 1), date(2020, 3, 1), date(2020, 3, 31)),
        (date(2020, 1, 1), date(2020, 1, 1), date(2020, 1, 31)),
        (date(2024, 6, 1), date(2024, 7, 1), date(2024, 7, 15)),
    ]
    assert backfill_cmds._suspension_windows(spans, 90) == [
        (date(2019, 10, 3), date(2020, 3, 31)),
        (date(2024, 3, 3), date(2024, 7, 15)),
    ]


def _suspended(pairs):
    import polars as pl

    from cnequity.domain.schemas import with_provenance

    frame = pl.DataFrame(pairs, schema=["symbol", "trade_date"], orient="row").with_columns(
        pl.lit(False).alias("is_trading"),
        pl.lit("suspended").alias("status"),
        pl.lit(False).alias("risk_warning"),
    )
    return with_provenance(frame, source="baostock", data_version="v1")


def test_recovery_keeps_only_the_original_pass_pairs(tmp_path, monkeypatch):
    import polars as pl

    from cnequity.domain.schemas import with_provenance
    from cnequity.orchestrator.backfill_scope import capture_backfill_scope, restore_backfill_scope
    from cnequity.orchestrator.manifest import Manifest
    from cnequity.steps.compact_hooks import hooks_for
    from cnequity.storage.parquet import StagingWriter

    cfg = _lake(tmp_path)
    manifest = Manifest(cfg.manifest_path)
    runs = []
    first, second = "920001.BJ", "920002.BJ"
    wanted = [(first, RECENT), (second, DAY)]

    def stage(c, dataset):
        runs.append(manifest.start_run("backfill", {"backfill_scope": capture_backfill_scope(c)}))
        return {"status": "success"}

    monkeypatch.setattr(backfill_cmds, "_backfill_once", stage)
    monkeypatch.setattr(backfill_cmds, "_bar_fingerprint", lambda *args: None)
    monkeypatch.setattr("cnequity.steps.bars.bar_scope._last_final_session", lambda: DAY)
    backfill_cmds._repair_passes(
        cfg,
        "daily_bars",
        1,
        owed_rows=[{"symbol": s, "trade_date": d.isoformat()} for s, d in wanted],
    )
    assert backfill_of(cfg).owed_bar_keys is None
    [run] = runs
    saved = manifest.get_run_metadata(run)["backfill_scope"]
    restore_backfill_scope(cfg, saved)
    assert capture_backfill_scope(cfg) == saved
    # Another backfill triggers recovery with a different outstanding key.
    set_backfill(cfg, owed_bar_keys=[(first, DAY.isoformat())])
    frame = with_provenance(
        pl.DataFrame(
            {
                "symbol": [first, first, second, second],
                "trade_date": [RECENT, DAY, RECENT, DAY],
                "open": [10.0] * 4,
                "high": [10.0] * 4,
                "low": [10.0] * 4,
                "close": [10.0] * 4,
                "pre_close": [10.0] * 4,
                "volume": [100] * 4,
                "amount": [1000.0] * 4,
            }
        ),
        source="sina",
        data_version="v2",
    )
    writer = StagingWriter(cfg.staging_root)
    part = writer.write_batch("daily_bars", run, "range", frame)
    extra = writer.write_batch("daily_bars", run, "extra", frame.slice(1, 1))
    checked = hooks_for("daily_bars").before_merge(cfg, run, lambda _: [], [part, extra])
    assert checked.files == [part] and not extra.exists()
    assert writer.is_sealed(part, "daily_bars", run)
    assert pl.read_parquet(part).select("symbol", "trade_date").rows() == wanted
    statuses = _suspended(frame.select("symbol", "trade_date").rows())
    sidecar = writer.write_batch("trading_status", run, "range", statuses)
    extra = writer.write_batch("trading_status", run, "extra", statuses.slice(1, 1))
    observed = []
    monkeypatch.setattr(
        "cnequity.storage.staged_contracts.enforce_daily_bar_contracts",
        lambda *args, staged_status, **kw: (
            observed.extend(staged_status.select("symbol", "trade_date").rows()) or []
        ),
    )
    hooks_for("daily_bars").before_merge(
        cfg, run, lambda ds: [sidecar] if ds == "trading_status" else [], [part]
    )
    assert observed == wanted
    assert pl.read_parquet(sidecar).height == 4
    checked = hooks_for("trading_status").before_merge(cfg, run, lambda _: [], [sidecar, extra])
    assert checked.files == [sidecar] and not extra.exists()
    assert not extra.with_suffix(".sealed.json").exists()
    assert writer.is_sealed(sidecar, "trading_status", run)
    assert pl.read_parquet(sidecar).select("symbol", "trade_date").rows() == wanted
    restore_backfill_scope(cfg, {})
    assert backfill_of(cfg).owed_bar_keys is None


def test_status_only_recovery_distinguishes_empty_scope_from_no_scope(tmp_path):
    from cnequity.orchestrator.manifest import Manifest
    from cnequity.steps.compact_hooks import hooks_for
    from cnequity.storage.parquet import StagingWriter

    cfg = _lake(tmp_path)
    manifest = Manifest(cfg.manifest_path)
    frame = _suspended([("600000.SH", RECENT)])
    for scope in ({}, {"owed_bar_keys": []}):
        run = manifest.start_run("backfill", {"backfill_scope": scope})
        path = StagingWriter(cfg.staging_root).write_batch("trading_status", run, "range", frame)
        checked = hooks_for("trading_status").before_merge(cfg, run, lambda _: [], [path])
        assert checked.files == ([] if scope else [path])
        assert path.exists() == (not scope)


def test_a_failed_pass_does_not_limit_the_next_explicit_backfill(tmp_path, monkeypatch):
    import pytest

    from cnequity.orchestrator.backfill_scope import capture_backfill_scope

    cfg = _lake(tmp_path)

    def fail(c, dataset):
        assert capture_backfill_scope(c)["owed_bar_keys"] == [["000001.SZ", RECENT.isoformat()]]
        raise RuntimeError("interrupted")

    monkeypatch.setattr(backfill_cmds, "_backfill_once", fail)
    monkeypatch.setattr(backfill_cmds, "_bar_fingerprint", lambda *args: None)
    monkeypatch.setattr("cnequity.steps.bars.bar_scope._last_final_session", lambda: DAY)
    with pytest.raises(RuntimeError, match="interrupted"):
        backfill_cmds._repair_passes(
            cfg,
            "daily_bars",
            1,
            owed_rows=[{"symbol": "000001.SZ", "trade_date": RECENT.isoformat()}],
        )
    assert "owed_bar_keys" not in capture_backfill_scope(cfg)


def test_review_hold_leaves_a_visible_debt_even_in_a_shared_window(tmp_path, monkeypatch):
    import json

    from cnequity.storage.repairs import reviewed

    cfg = _lake(tmp_path)
    monkeypatch.setattr(reviewed, "approval_directory", lambda c: tmp_path)
    held = {"symbol": "000001.SZ", "trade_date": OLD.isoformat()}
    other = {"symbol": "000002.SZ", "trade_date": OLD.isoformat()}
    (tmp_path / "daily-bars-hold.json").write_text(
        json.dumps({"data_root": str(cfg.data_root.resolve()), "rows": [held]})
    )
    plans = iter([[held, other], [held], [held]])
    monkeypatch.setattr(backfill_cmds, "_planned_owed_rows", lambda *args: next(plans))
    monkeypatch.setattr(backfill_cmds, "_bar_fingerprint", lambda *args: None)
    monkeypatch.setattr("cnequity.steps.bars.bar_scope._last_final_session", lambda: DAY)
    calls = []

    def once(c, ds):
        calls.append(backfill_of(c).owed_bar_keys)
        return {"status": "success"}

    monkeypatch.setattr(backfill_cmds, "_backfill_once", once)
    out = backfill_cmds._repair_passes(cfg, "daily_bars", 1)
    assert out["outstanding"] == {"before": 2, "filled": 1, "still_owed": 1}
    assert out["held_for_review"] == 1 and out["coverage_status"] == "partial"
    again = backfill_cmds._repair_passes(cfg, "daily_bars", 1)
    assert again["held_for_review"] == again["outstanding"] == 1
    assert calls == [(("000002.SZ", OLD.isoformat()),)]
