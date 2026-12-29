from datetime import date, datetime, timezone
from types import SimpleNamespace

import polars as pl

from cnequity.query import release


def test_closed_day_factor_and_breadth_checks(tmp_path, monkeypatch):
    day = date(2026, 12, 25)
    sunday = date(2026, 12, 27)
    now = datetime(2026, 12, 28, 4, tzinfo=timezone.utc)
    data = {
        "trading_calendar": pl.DataFrame(
            {"trade_date": [day, sunday], "is_trading": [True, False]}
        ),
        "trading_status": pl.DataFrame({"symbol": ["000001.SZ"]}),
        "daily_bars": pl.DataFrame({"symbol": ["000001.SZ"], "volume": [20]}),
        "index_bars": pl.DataFrame({"symbol": ["000300.SH", "000852.SH"], "close": [1.0, 2.0]}),
        "adj_factors": pl.DataFrame(
            {"symbol": ["000001.SZ"], "adjust_type": ["hfq"], "factor": [1.1]}
        ),
        "market_breadth": pl.DataFrame(
            {
                "metric_id": [
                    "advance_count",
                    "decline_count",
                    "limit_up_count",
                    "limit_down_count",
                ],
                "value": [1.0, 0.0, 0.0, 0.0],
            }
        ),
    }

    def load(name, *, snapshot, end, **kwargs):
        assert snapshot == 9
        assert end == (sunday if name == "trading_calendar" else day)
        return data[name]

    monkeypatch.setattr(
        release, "open_lake", lambda cfg: SimpleNamespace(snapshot=lambda: 9, load=load)
    )
    monkeypatch.setattr(release, "build_release", lambda lake, **kwargs: kwargs)
    monkeypatch.setattr(release, "pending", lambda cfg: [])
    checked = release.session_release(tmp_path, now=now)
    assert checked["session"] == day
    assert not checked["issues"]
    data["adj_factors"] = data["adj_factors"].with_columns(factor=pl.lit(float("nan")))
    for name in ("trading_calendar", "index_bars", "market_breadth"):
        data[name] = data[name].head(1)
    monkeypatch.setattr(release, "pending", lambda cfg: [SimpleNamespace(kind="corporate_actions")])
    problems = release.session_release(tmp_path, now=now)["issues"]
    for name in (
        "adj_factors",
        "trading_calendar",
        "index_bars",
        "market_breadth",
        "corporate_actions",
    ):
        assert any(name in p for p in problems)
