"""commodity_bars on the core source protocol: Sina domestic main-continuous and COMEX gold."""

from __future__ import annotations

import json
from datetime import date, datetime
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from cnequity.datasets.commodity_bars import source as cb
from cnequity.domain.datasets import get_dataset
from cnequity.domain.schemas import (
    DATASET_SCHEMAS,
    PRIMARY_KEYS,
    validate_dataframe,
    with_provenance,
)
from cnequity.run_scope import set_backfill
from equitylake_core.source import Policy, Response

AU = (("AU0.SHF", "AU0", "沪金主连", "SHF"),)
AG = (("AG0.SHF", "AG0", "沪银主连", "SHF"),)
NY = ZoneInfo("America/New_York")
LATE = datetime(2030, 1, 1, tzinfo=NY)


def _domestic(*bars: dict) -> bytes:
    return (
        b"/*<script>location.href='//sina.com';</script>*/\nx(" + json.dumps(bars).encode() + b");"
    )


def _dbar(d: str, close: str = "905", **over) -> dict:
    return {"d": d, "o": "900", "h": "910", "l": "895", "c": close, "v": "1000", "p": "50", **over}


def _obar(d: str, close: str = "4077.7", **over) -> dict:
    bar = {"date": d, "open": close, "high": close, "low": close, "close": close, "volume": "0"}
    return {**bar, "position": "0", "settlement": "0", **over}


@pytest.fixture
def sina(monkeypatch):
    """Answer Sina from ``bodies[symbol]`` (bytes, or an exception to raise); records URLs."""
    from cnequity.sources import sina as sina_source

    state = {"bodies": {}, "asked": []}

    def transport(url, headers, timeout):
        state["asked"].append(url)
        answer = state["bodies"][url.rsplit("symbol=", 1)[1]]
        if isinstance(answer, Exception):
            raise answer
        return Response(200, answer)

    monkeypatch.setattr(
        sina_source,
        "policy",
        lambda config, client=None: Policy(sina_source.SOURCE, attempts=1, transport=transport),
    )
    return state


def test_commodity_bars_registered():
    spec = get_dataset("commodity_bars")
    assert spec.partition_col == "trade_date"
    assert spec.fetch_semantics == "by_date"
    assert spec.required is False
    assert "commodity_bars" in DATASET_SCHEMAS
    assert PRIMARY_KEYS["commodity_bars"] == ["symbol", "trade_date"]


def test_contract_tables_are_unique_and_named_after_the_lake_symbol():
    tables = cb.DOMESTIC_CONTRACTS + cb.OFFSHORE_CONTRACTS
    assert len({row[0] for row in tables}) == len(tables)
    for symbol, sina_symbol, _name, exchange in cb.DOMESTIC_CONTRACTS:
        assert symbol == f"{sina_symbol}.{exchange}"
    assert ("GC0.CMX", "GC", "COMEX黄金", "CMX") in cb.OFFSHORE_CONTRACTS


def test_a_request_names_the_contract_and_no_window():
    request = cb.request_for("domestic", "AU0")
    assert request.key == "commodity_bars:domestic:AU0"
    assert dict(request.params) == {"symbol": "AU0"}
    assert request.reuse_within == cb.REUSE_SECONDS


def test_domestic_and_offshore_rows_are_held_to_the_window(sina):
    sina["bodies"] = {
        "AU0": _domestic(_dbar("2026-07-20"), _dbar("2026-07-21", "905.5"), _dbar("2026-07-22")),
        "GC": json.dumps(
            [_obar("2019-01-02"), _obar("2026-07-21", settlement="4077.7"), _obar("2026-07-22")]
        ).encode(),
    }
    df = cb.fetch_commodity_bars_range(date(2026, 7, 21), date(2026, 7, 21), contracts=AU, now=LATE)
    assert df.select("symbol", "trade_date", "close").rows() == [
        ("AU0.SHF", date(2026, 7, 21), 905.5),
        ("GC0.CMX", date(2026, 7, 21), 4077.7),
    ]
    au, gc = df.row(0, named=True), df.row(1, named=True)
    assert (au["open_interest"], au["amount"], au["exchange"]) == (50.0, None, "SHF")
    # A COMEX 0 position is "none carried", and settlement is a price, not a fill.
    assert gc["open_interest"] is None
    assert df["source"].unique().to_list() == ["sina"]
    validated = validate_dataframe(
        with_provenance(df, source="eastmoney", data_version="v1"), "commodity_bars"
    )
    assert validated["source"].unique().to_list() == ["sina"]


@pytest.mark.parametrize(
    "bar",
    [
        _dbar("2026-07-21", v="1e300"),  # volume overflows int64
        _dbar("2026-07-21", o=None),  # missing OHLCV is not filled
        _dbar("2026-07-21", v=None),
        _dbar("2026-07-21", c="0"),
    ],
)
def test_a_malformed_bar_is_dropped(sina, bar):
    sina["bodies"] = {"AU0": _domestic(bar)}
    day = date(2026, 7, 21)
    assert cb.fetch_commodity_bars_range(day, day, contracts=AU, include_offshore=False).is_empty()


def test_non_object_rows_are_skipped_and_nonfinite_open_interest_is_null(sina):
    sina["bodies"] = {"AU0": _domestic(None, _dbar("2026-07-21", p="inf"))}
    day = date(2026, 7, 21)
    df = cb.fetch_commodity_bars_range(day, day, contracts=AU, include_offshore=False)
    assert df.height == 1
    assert df["open_interest"][0] is None


def test_an_unreadable_answer_fails_a_strict_fetch_and_is_skipped_otherwise(sina):
    sina["bodies"] = {"AU0": b"<html>rate limited</html>", "AG0": _domestic(_dbar("2026-07-21"))}
    day = date(2026, 7, 21)
    loose = cb.fetch_commodity_bars_range(day, day, contracts=AU + AG, include_offshore=False)
    assert loose["symbol"].to_list() == ["AG0.SHF"]
    with pytest.raises(RuntimeError, match="commodity_bars failed for AU0.SHF"):
        cb.fetch_commodity_bars_range(day, day, contracts=AU, include_offshore=False, strict=True)


def test_an_offshore_answer_that_is_not_a_list_fails_a_strict_fetch(sina):
    sina["bodies"] = {"GC": b'{"error": true}'}
    day = date(2026, 7, 21)
    assert cb.fetch_offshore_commodity_bars_range(day, day).is_empty()
    with pytest.raises(RuntimeError, match="commodity_bars failed for GC0.CMX"):
        cb.fetch_offshore_commodity_bars_range(day, day, strict=True)


def test_a_transport_failure_is_not_an_empty_history(sina):
    sina["bodies"] = {"GC": OSError("route down")}
    day = date(2026, 7, 21)
    with pytest.raises(RuntimeError, match="commodity_bars failed for GC0.CMX"):
        cb.fetch_offshore_commodity_bars_range(day, day, strict=True)


def test_an_explicit_empty_selection_asks_nothing(sina):
    day = date(2026, 7, 21)
    assert cb.fetch_commodity_bars_range(day, day, contracts=(), include_offshore=False).is_empty()
    assert sina["asked"] == []


def test_a_strict_day_rejects_a_partial_contract_set(sina):
    sina["bodies"] = {"AU0": _domestic(_dbar("2026-07-21")), "AG0": _domestic(_dbar("2026-07-20"))}
    day = date(2026, 7, 21)
    with pytest.raises(RuntimeError, match="missing 1 domestic contract.*AG0.SHF"):
        cb.fetch_commodity_bars_range(
            day, day, contracts=AU + AG, include_offshore=False, strict=True
        )


def test_an_unfinished_offshore_session_is_not_emitted(sina):
    sina["bodies"] = {"GC": json.dumps([_obar("2026-10-22"), _obar("2026-10-23")]).encode()}
    # 06:49 New York on 10-23: that session is still trading.
    intraday = datetime(2026, 10, 23, 6, 49, tzinfo=NY)
    df = cb.fetch_offshore_commodity_bars_range(
        date(2026, 10, 22), date(2026, 10, 23), now=intraday
    )
    assert df["trade_date"].to_list() == [date(2026, 10, 22)]
    closed = datetime(2026, 10, 23, 18, 0, tzinfo=NY)
    df = cb.fetch_offshore_commodity_bars_range(date(2026, 10, 23), date(2026, 10, 23), now=closed)
    assert df["trade_date"].to_list() == [date(2026, 10, 23)]


def test_a_disabled_sina_source_asks_nothing(sina):
    config = MagicMock(sources={"sina": False})
    day = date(2026, 7, 21)
    assert cb.fetch_commodity_bars_range(day, day, config=config).is_empty()
    assert sina["asked"] == []


def test_every_day_of_a_run_reuses_one_download_per_contract(sina, tmp_path):
    """Each answer is a whole history, so a weekly run's five days and its
    offshore recheck used to download the same bodies six times."""
    from cnequity.config import Config

    config = Config(data_root=tmp_path / "data")
    bars = [_dbar(f"2026-11-{d}") for d in (16, 17, 18, 19, 20)]
    sina["bodies"] = {
        "AU0": _domestic(*bars),
        "GC": json.dumps([_obar(f"2026-11-{d}") for d in (13, 16, 17, 18, 19)]).encode(),
    }
    days = [date(2026, 11, d) for d in (16, 17, 18, 19, 20)]
    with patch.object(cb, "DOMESTIC_CONTRACTS", AU):
        got = [cb.fetch_commodity_bars(day, config=config, strict=True) for day in days]
        recheck = cb.fetch_offshore_commodity_bars_range(
            date(2026, 11, 13), date(2026, 11, 19), config=config
        )
    assert [frame.filter(pl.col("symbol") == "AU0.SHF").height for frame in got] == [1] * 5
    assert recheck.height == 5
    assert len(sina["asked"]) == 2


def test_a_sina_rate_limit_cools_every_lane_instead_of_retrying_straight_away():
    """Sina answers 456 when a sweep exceeds a vendor-wide budget: every lane is
    cooled before the next try, rather than asking again at once."""
    import httpx

    from cnequity.domain import rate_limit as rl
    from cnequity.sources import sina

    deferred: list[tuple[str, float]] = []

    class _Config:
        def defer_source(self, source, seconds):
            deferred.append((source, seconds))

    calls = []

    def answer(request):
        calls.append(request.url)
        return httpx.Response(456, request=request)

    client = httpx.Client(transport=httpx.MockTransport(answer))
    transport = sina.policy(_Config(), client).transport
    reply = transport(str(cb.request_for("domestic", "NI0").url) + "?symbol=NI0", {}, 30.0)

    assert reply.status == 456
    assert len(calls) == rl.SINA_FETCH_ATTEMPTS
    assert deferred == [("sina", rl.SINA_RATE_LIMIT_COOLDOWN_SECONDS)] * (
        rl.SINA_FETCH_ATTEMPTS - 1
    )


def test_replay_reads_archived_answers_offline():
    request = cb.request_for("domestic", "AU0")
    body = _domestic(_dbar("2026-07-20"), _dbar("2026-07-21"))
    df = cb.replay(date(2026, 7, 21), date(2026, 7, 21), [(request, body)])
    assert df.select("symbol", "trade_date").rows() == [("AU0.SHF", date(2026, 7, 21))]


# --- the step ---------------------------------------------------------------


def _range_frame(days: list[date]) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "symbol": ["AU0.SHF"] * len(days),
            "name": ["沪金主连"] * len(days),
            "exchange": ["SHF"] * len(days),
            "trade_date": days,
            "open": [1.0] * len(days),
            "high": [1.0] * len(days),
            "low": [1.0] * len(days),
            "close": [1.0] * len(days),
            "volume": [1] * len(days),
            "amount": [None] * len(days),
            "open_interest": [None] * len(days),
            "source": ["sina"] * len(days),
        },
        schema_overrides={"amount": pl.Float64, "open_interest": pl.Float64},
    )


def _backfill_config(tmp_path, start: date, end: date):
    from cnequity.config import Config

    cfg = Config(data_root=tmp_path / "data")
    set_backfill(cfg, active=True, start=start, end=end)
    return cfg


def test_backfill_writes_every_session_of_the_window(tmp_path):
    """The range fetch used to be rejected for not being dated the run day."""
    from cnequity.steps.commodity import step_commodity_bars

    cfg = _backfill_config(tmp_path, date(2026, 9, 23), date(2026, 9, 24))
    days = [date(2026, 9, 23), date(2026, 9, 24)]
    with patch(
        "cnequity.steps.commodity.fetch_commodity_bars_range",
        return_value=_range_frame(days),
    ) as fetch:
        result = step_commodity_bars(cfg, date(2026, 9, 24), "run-bf", {})

    fetch.assert_called_once_with(date(2026, 9, 23), date(2026, 9, 24), config=cfg, strict=True)
    assert result["rows_written"] == 2
    staged = pl.concat(
        [pl.read_parquet(p) for p in (cfg.staging_root / "commodity_bars").rglob("*.parquet")]
    )
    assert sorted(staged["trade_date"].to_list()) == days


def test_backfill_rejects_rows_outside_the_window(tmp_path):
    from cnequity.steps.commodity import step_commodity_bars

    cfg = _backfill_config(tmp_path, date(2026, 9, 23), date(2026, 9, 24))
    frame = _range_frame([date(2026, 9, 22), date(2026, 9, 23)])
    with patch("cnequity.steps.commodity.fetch_commodity_bars_range", return_value=frame):
        with pytest.raises(RuntimeError, match="outside the window"):
            step_commodity_bars(cfg, date(2026, 9, 24), "run-bf", {})


def test_backfill_window_is_capped_at_the_run_day(tmp_path):
    from cnequity.steps.commodity import step_commodity_bars

    cfg = _backfill_config(tmp_path, date(2026, 9, 23), date(2026, 12, 31))
    with patch(
        "cnequity.steps.commodity.fetch_commodity_bars_range",
        return_value=_range_frame([date(2026, 9, 23)]),
    ) as fetch:
        step_commodity_bars(cfg, date(2026, 9, 24), "run-bf", {})

    assert fetch.call_args.args == (date(2026, 9, 23), date(2026, 9, 24))


def test_a_disabled_sina_source_fails_the_step():
    from cnequity.orchestrator.outcomes import SourceUnavailableError
    from cnequity.steps.commodity import step_commodity_bars

    config = MagicMock(sources={"sina": False})
    with pytest.raises(SourceUnavailableError, match="sina source is disabled"):
        step_commodity_bars(config, date(2026, 10, 19), "run-1", {})


def test_daily_step_rereads_recent_offshore_sessions(monkeypatch):
    from cnequity.steps import commodity

    calls = []
    writes = []

    def fake_range(start, end, *, config=None):
        calls.append((start, end))
        return pl.DataFrame({"trade_date": [date(2026, 10, 16)], "symbol": ["GC0.CMX"]})

    def fake_write(config, run_id, dataset, df, *, source, batch_id):
        writes.append((dataset, source, batch_id, df.height))
        return {"rows_read": df.height, "rows_written": df.height}

    monkeypatch.setattr(commodity, "fetch_offshore_commodity_bars_range", fake_range)
    monkeypatch.setattr(commodity, "write_fetched", fake_write)
    monkeypatch.setattr(
        commodity,
        "run_incremental_fetched",
        lambda *a, **k: {"rows_read": 15, "rows_written": 15},
    )
    config = MagicMock(sources={"sina": True}, _backfill=False)

    result = commodity.step_commodity_bars(config, date(2026, 10, 19), "run-1", {})

    # The run-day validator only accepts 10-19, so the trailing window is a
    # separate batch that ends the day before.
    assert calls == [(date(2026, 10, 12), date(2026, 10, 18))]
    assert writes[0][:2] == ("commodity_bars", "sina")
    assert writes[0][2].startswith("offshore-recheck-")
    assert result == {"rows_read": 16, "rows_written": 16}


def test_offshore_recheck_failure_does_not_fail_daily_step(monkeypatch):
    from cnequity.steps import commodity

    def boom(*a, **k):
        raise RuntimeError("sina down")

    monkeypatch.setattr(commodity, "fetch_offshore_commodity_bars_range", boom)
    monkeypatch.setattr(
        commodity, "run_incremental_fetched", lambda *a, **k: {"rows_read": 15, "rows_written": 15}
    )
    config = MagicMock(sources={"sina": True}, _backfill=False)
    result = commodity.step_commodity_bars(config, date(2026, 10, 19), "run-1", {})
    assert result == {"rows_read": 15, "rows_written": 15}
