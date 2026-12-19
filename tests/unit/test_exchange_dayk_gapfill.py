"""Exchange day k-lines fill the sub-lot fund sessions TDX leaves unpublished."""

from __future__ import annotations

import json
from datetime import date

import httpx

from cnequity.config import Config
from cnequity.datasets.daily_bars.exchange_history import (
    dayk_answer,
    fetch_fund_dayk,
    fetch_fund_dayk_answer,
    no_trade_sessions,
)
from cnequity.steps import bars

PAYLOAD = {
    "code": "501217",
    "total": 3,
    "begin": 0,
    "end": 3,
    "kline": [
        [20261022, 0.923, 0.923, 0.923, 0.923, 100, 92],
        [20261023, 0, 0, 0, 0, 0, 0],
        [20261026, 0.915, 0.915, 0.915, 0.915, 15, 14],
    ],
}


def _client(payload=PAYLOAD) -> httpx.Client:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/sh1/dayk/501217")
        return httpx.Response(200, content=json.dumps(payload).encode())

    return httpx.Client(transport=httpx.MockTransport(handler))


def test_fetch_fund_dayk_keeps_share_quantities():
    frame = fetch_fund_dayk("501217.SH", trade_dates={date(2026, 10, 26)}, client=_client())

    assert frame.select("trade_date", "close", "volume", "amount").rows() == [
        (date(2026, 10, 26), 0.915, 15, 14.0)
    ]


def test_gapfill_asks_only_exchange_funds_and_stages_their_keys(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "lake")
    cfg.sources["exchange"] = True
    asked, staged = [], {}

    def fake_fetch(symbol, *, client, config):
        asked.append(symbol)
        return fetch_fund_dayk_answer(symbol, client=_client())

    def fake_stage(config, run_id, *, batch_id, source, frame, symbols, start, end):
        staged.update(source=source, rows=frame.select("symbol", "trade_date", "volume").rows())
        return frame.height

    monkeypatch.setattr(
        "cnequity.datasets.daily_bars.exchange_history.fetch_fund_dayk_answer", fake_fetch
    )
    monkeypatch.setattr(bars.gapfill, "_stage_daily_gap_batch", fake_stage)
    day = date(2026, 10, 26)

    result = bars.gapfill._gapfill_fund_keys_via_exchange_dayk(
        cfg,
        "run-1",
        missing={("501217.SH", day), ("600519.SH", day)},
        start=day,
        end=day,
    )

    assert asked == ["501217.SH"]
    assert staged == {"source": "exchange", "rows": [("501217.SH", day, 15)]}
    assert result["rows_written"] == 1


def test_gapfill_is_off_with_the_exchange_source(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    cfg.sources["exchange"] = False
    day = date(2026, 10, 26)

    result = bars.gapfill._gapfill_fund_keys_via_exchange_dayk(
        cfg, "run-1", missing={("501217.SH", day)}, start=day, end=day
    )

    assert result["rows_written"] == 0


def test_a_session_the_day_k_does_not_trade_is_a_no_trade_session():
    answer = dayk_answer(
        json.dumps(
            {
                **PAYLOAD,
                "kline": [*PAYLOAD["kline"][:2], [20261026, 0.4, 0.4, 0.4, 0.4, 1, 0]],
                "total": 3,
                "end": 3,
            }
        ).encode(),
        "501217.SH",
    )
    wanted = {date(2026, 10, d) for d in (21, 22, 23, 26, 27)}

    # 10-21: not listed; 10-23: listed with zeros. 10-26 traded one share for
    # a turnover that rounds to 0 yuan: traded, though its bar is not kept.
    # 10-27 is after the last session the answer speaks for.
    assert no_trade_sessions(wanted, answer) == {date(2026, 10, 21), date(2026, 10, 23)}
    assert answer.last == date(2026, 10, 26)


def _fund_lake(tmp_path):
    cfg = Config(data_root=tmp_path / "lake")
    cfg.sources["exchange"] = True
    return cfg


def test_gapfill_records_no_trade_sessions_only_for_funds_the_primary_answered(
    tmp_path, monkeypatch
):
    cfg = _fund_lake(tmp_path)
    recorded = []
    monkeypatch.setattr(
        "cnequity.datasets.daily_bars.exchange_history.fetch_fund_dayk_answer",
        lambda symbol, *, client, config: fetch_fund_dayk_answer(symbol, client=_client()),
    )
    monkeypatch.setattr(bars.gapfill, "_stage_daily_gap_batch", lambda *a, **k: 0)
    monkeypatch.setattr(
        "cnequity.quality.planned_coverage.record_cell_answers",
        lambda config, dataset, cells, *, run: recorded.append((dataset, sorted(cells), run)),
    )
    missing = {("501217.SH", date(2026, 10, 23))}
    day = date(2026, 10, 23)

    bars.gapfill._gapfill_fund_keys_via_exchange_dayk(
        cfg, "run-1", missing=missing, start=day, end=day
    )
    assert recorded == []

    result = bars.gapfill._gapfill_fund_keys_via_exchange_dayk(
        cfg, "run-1", missing=missing, start=day, end=day, primary_answered=frozenset({"501217.SH"})
    )
    assert recorded == [("daily_bars", [("2026-10-23", "501217.SH")], "step:no_trade")]
    assert result["source_outcomes"]["exchange_dayk"]["no_trade_sessions"] == 1


def test_a_day_k_missing_a_session_another_source_traded_answers_nothing():
    answer = dayk_answer(json.dumps(PAYLOAD).encode(), "501217.SH")
    wanted = {date(2026, 10, 23)}

    assert no_trade_sessions(wanted, answer, {date(2026, 10, 22)}) == wanted
    assert no_trade_sessions(wanted, answer, {date(2026, 10, 21)}) == set()
