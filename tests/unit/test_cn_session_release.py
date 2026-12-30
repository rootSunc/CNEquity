"""The session release speaks for the closing tables, not for the rest of the day."""

import json
from datetime import date, datetime, timezone
from types import SimpleNamespace

import polars as pl
import pytest

from cnequity.cli import run_cmds
from cnequity.config import Config
from cnequity.services import session_release as release

DAY = date(2026, 12, 25)
SUNDAY = date(2026, 12, 27)
NOW = datetime(2026, 12, 28, 4, tzinfo=timezone.utc)


@pytest.fixture
def lake(tmp_path, monkeypatch):
    """A lake whose closing tables are whole; tests break one thing each."""
    metrics = ["advance_count", "decline_count", "limit_up_count", "limit_down_count"]
    state = SimpleNamespace(
        root=tmp_path,
        owed=[],
        partial=set(),
        revised=[],
        pending=[],
        data={
            "trading_calendar": pl.DataFrame(
                {"trade_date": [DAY, SUNDAY], "is_trading": [True, False]}
            ),
            "trading_status": pl.DataFrame({"symbol": ["000001.SZ"]}),
            "daily_bars": pl.DataFrame({"symbol": ["000001.SZ"], "volume": [20]}),
            "index_bars": pl.DataFrame({"symbol": ["000300.SH", "000852.SH"], "close": [1.0, 2.0]}),
            "adj_factors": pl.DataFrame(
                {"symbol": ["000001.SZ"], "adjust_type": ["hfq"], "factor": [1.1]}
            ),
            "market_breadth": pl.DataFrame({"metric_id": metrics, "value": [1.0, 0.0, 0.0, 0.0]}),
        },
    )

    def load(name, *, snapshot, end, **kwargs):
        assert (name, snapshot, end) == ("trading_calendar", 9, SUNDAY)
        return state.data[name]

    def load_session(names, *, day, snapshot):
        assert (day, snapshot) == (DAY, 9)
        return {name: state.data[name] for name in names}

    opened = SimpleNamespace(snapshot=lambda: 9, load=load, load_session=load_session)
    monkeypatch.setattr(release, "open_lake", lambda cfg: opened)
    monkeypatch.setattr(release, "build_release", lambda lake, **kwargs: kwargs)
    monkeypatch.setattr(release, "pending", lambda cfg: state.pending)
    monkeypatch.setattr(release, "owed_cells", lambda cfg, name, start, end: state.owed)
    monkeypatch.setattr(release, "partial_days", lambda cfg, name: state.partial)
    monkeypatch.setattr(release, "revised_days", lambda cfg, name, start, end: state.revised)
    return state


def problems(lake):
    return release.session_release(lake.root, now=NOW)["issues"]


def test_a_whole_session_passes_and_names_its_rule_versions(lake):
    checked = release.session_release(lake.root, now=NOW)
    assert checked["session"] == DAY
    assert not checked["issues"]
    assert set(checked["data_versions"]) == {*checked["required"], *checked["also"]}
    assert checked["also"] == ("valuation_metrics",)
    assert checked["data_versions"]["market_breadth"] == "v2"
    assert checked["lake_id"].startswith("cn-path-")


@pytest.mark.parametrize("name", ["trading_calendar", "index_bars", "market_breadth"])
def test_a_table_short_of_rows_blocks(lake, name):
    lake.data[name] = lake.data[name].head(1)
    assert [p.split(":")[0] for p in problems(lake)] == [name]


@pytest.mark.parametrize(
    "name", ["daily_bars", "adj_factors", "index_bars", "market_breadth", "trading_status"]
)
def test_an_empty_table_blocks(lake, name):
    lake.data[name] = lake.data[name].clear()
    assert f"{name}: no rows for {DAY}" in problems(lake)


def test_a_factor_that_is_not_a_number_blocks(lake):
    lake.data["adj_factors"] = lake.data["adj_factors"].with_columns(factor=pl.lit(float("nan")))
    assert problems(lake) == ["adj_factors: 1 missing factors for 1 trades"]


def test_rows_still_owed_or_to_be_derived_again_block(lake):
    lake.owed = [("000002.SZ", DAY)]
    lake.partial = {DAY}
    lake.revised = [DAY]
    lake.pending = [SimpleNamespace(kind="corporate_actions"), SimpleNamespace(kind="other")]
    assert [p.split(":")[0] for p in problems(lake)] == [
        "daily_bars",
        "trading_status",
        "market_breadth",
        "pending derivation",
    ]


# ---------------------------------------------------------------- the daily update


class Engine:
    """Runs nothing; each group ends with the status it was given."""

    def __init__(self, statuses, seen):
        self.statuses, self.seen = statuses, seen

    def run_job(self, name, **kwargs):
        self.seen.append(name)
        return {"run_id": name, "status": self.statuses.get(name, "success"), "results": []}


@pytest.fixture
def daily(tmp_path, monkeypatch, capsys):
    seen = []
    config = Config(data_root=tmp_path / "data")
    (config.data_root / "lake").mkdir(parents=True)
    (config.data_root / "lake" / "catalog.sqlite").touch()
    group = SimpleNamespace(parallel=True, cadence="daily", weekday=None)
    config.schedule_groups = {
        "core": SimpleNamespace(**vars(group), steps=["daily_bars", "market_breadth"]),
        "research": SimpleNamespace(**vars(group), steps=["news_headlines"]),
    }
    monkeypatch.setattr(run_cmds, "_settled_session", lambda cfg, td: DAY)
    monkeypatch.setattr(run_cmds, "_recheck_daily_keys", lambda *_: None)
    monkeypatch.setattr(run_cmds, "_record_lost_snapshots", lambda *_: None)
    monkeypatch.setattr(run_cmds, "_run_same_day_first", lambda *_: None)
    monkeypatch.setattr(run_cmds, "_retry_owed_bars", lambda *_: seen.append("owed bars"))
    monkeypatch.setattr(run_cmds, "attach_revision_retention", lambda *_: None)
    monkeypatch.setattr("cnequity.derive.market_breadth.days_due", lambda *_: [])

    def run(statuses=(), **kwargs):
        engine = Engine(dict(statuses), seen)
        try:
            run_cmds._run_all_groups(
                config, engine, None, **{"backfill": False, "repairs": [], **kwargs}
            )
            code = 0
        except SystemExit as exc:
            code = exc.code
        return code, json.loads(capsys.readouterr().out)

    def publish(root, *, session, publish):
        assert (root, session, publish) == (config.data_root, DAY, True)
        seen.append("release")
        return {
            "session_date": DAY.isoformat(),
            "release_id": "cn-1",
            "snapshot": 9,
            "quality_gate_ok": True,
            "quality_issues": [],
        }

    monkeypatch.setattr(release, "session_release", publish)
    return SimpleNamespace(run=run, seen=seen)


def test_the_close_is_released_before_the_other_groups_run(daily):
    code, payload = daily.run()
    assert daily.seen == [
        "daily:core",
        "release",
        "daily:research",
        "release",
        "owed bars",
        "release",
    ]
    assert (code, payload["release"]["status"]) == (0, "ready")


def test_breadth_is_derived_again_when_the_owed_bars_changed_its_inputs(daily, monkeypatch):
    monkeypatch.setattr("cnequity.derive.market_breadth.days_due", lambda *_: [DAY])
    code, _payload = daily.run()
    assert code == 0
    assert daily.seen[-3:] == ["owed bars", "daily:closing", "release"]


def test_a_failed_second_derivation_is_left_to_the_release_check(daily, monkeypatch):
    def broken(*_):
        raise RuntimeError("no inputs")

    monkeypatch.setattr("cnequity.derive.market_breadth.days_due", broken)
    code, _payload = daily.run()
    assert (code, daily.seen[-1]) == (0, "release")


def test_a_failed_side_group_does_not_hold_the_close_back(daily):
    code, payload = daily.run({"daily:research": "failed"})
    assert code == 1
    assert payload["release"]["quality_gate_ok"] is True


def test_a_backfill_replay_releases_nothing(daily):
    _code, payload = daily.run(backfill=True)
    assert "release" not in daily.seen
    assert "release" not in payload


def test_a_release_that_cannot_be_written_does_not_fail_the_update(daily, monkeypatch):
    def moved(*args, **kwargs):
        raise ValueError("snapshot changed during release checks")

    monkeypatch.setattr(release, "session_release", moved)
    code, payload = daily.run()
    assert code == 0
    assert daily.seen == ["daily:core", "daily:research", "owed bars"]
    assert payload["release"]["status"] == "failed"
