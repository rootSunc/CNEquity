from datetime import date

import cnequity.steps  # noqa: F401
from cnequity.config import Config, WaveConfig
from cnequity.orchestrator.engine import JobEngine
from cnequity.storage.layout import init_data_layout


def test_reused_run_id_metadata_merge_new_values_win(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "data")
    init_data_layout(cfg)
    engine = JobEngine(cfg)
    monkeypatch.setattr(engine, "_run_wave", lambda *args, **kwargs: ([], 0, 0, False, False))

    run_id = engine.manifest.start_run("init", {"phases": ["phase1", "phase2c"]})
    engine.run_job(
        "init",
        date(2024, 6, 28),
        steps=["trading_calendar"],
        backfill=False,
        run_id=run_id,
    )
    assert engine.manifest.get_run_metadata(run_id)["backfill"] is False

    engine.run_job(
        "init",
        date(2024, 6, 28),
        steps=["daily_bars"],
        backfill=True,
        run_id=run_id,
    )
    meta = engine.manifest.get_run_metadata(run_id)
    assert meta["backfill"] is True
    assert meta["phases"] == ["phase1", "phase2c"]
    assert meta["trade_date"] == "2024-06-28"


def test_explicit_waves_not_overridden_by_steps(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "data")
    init_data_layout(cfg)
    engine = JobEngine(cfg)
    captured: list[bool] = []

    def _capture_wave(wave, *args, **kwargs):
        captured.append(wave.parallel)
        return ([], 0, 0, False, False)

    monkeypatch.setattr(engine, "_run_wave", _capture_wave)
    waves = [WaveConfig(name="group:core", parallel=False, steps=["instruments"])]
    engine.run_job(
        "daily:core",
        date(2024, 6, 28),
        steps=["instruments"],
        waves=waves,
    )
    assert captured == [False]


def test_a_run_records_the_datasets_each_step_read(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    from cnequity.orchestrator.registry import STEP_REGISTRY, StepEntry
    from cnequity.read_trace import carry
    from cnequity.storage import StagingWriter

    cfg = Config(data_root=tmp_path / "data")
    init_data_layout(cfg)

    def step(config, trade_date, run_id, context):
        staging = StagingWriter(config.staging_root)
        staging.list_run_files("trading_status", run_id)
        # A pool's work counts for the step when it is handed over with ``carry``.
        with ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(carry(staging.list_run_files), "corporate_actions", run_id).result()
        return {"rows_read": 0, "rows_written": 0}

    monkeypatch.setitem(STEP_REGISTRY, "trading_calendar", StepEntry(fn=step, group="core"))
    engine = JobEngine(cfg)
    run_id = engine.manifest.start_run("daily:core", {})
    engine.run_job("daily:core", date(2024, 6, 28), steps=["trading_calendar"], run_id=run_id)

    reads = engine.manifest.get_run_metadata(run_id)["step_reads"]["trading_calendar"]
    assert {"trading_status", "corporate_actions"} <= set(reads)
