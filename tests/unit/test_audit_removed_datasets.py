"""Datasets the audit treats as already behind."""

from datetime import date


def test_a_dataset_removed_from_the_schedule_counts_as_behind(tmp_path, monkeypatch):
    from cnequity.config import Config
    from cnequity.domain import datasets
    from cnequity.quality import audit

    cfg = Config(data_root=tmp_path / "data")
    # Only these two have published rows.
    monkeypatch.setattr(
        audit,
        "dataset_has_parquet",
        lambda root, **kw: kw.get("dataset") in {"sector_fund_flow", "daily_bars"},
    )
    monkeypatch.setattr(datasets, "is_dataset_enabled", lambda name, config: True)
    from cnequity.quality import freshness

    monkeypatch.setattr(freshness, "is_stale", lambda name, mark, anchor, config=None, **kw: False)
    monkeypatch.setattr(
        datasets, "removed_from_schedule", lambda config, name: name == "sector_fund_flow"
    )
    monkeypatch.setattr(audit, "last_trading_day", lambda config, day: day)
    assert audit._stale_dataset_names(cfg, date(2026, 10, 30)) == {"sector_fund_flow"}
