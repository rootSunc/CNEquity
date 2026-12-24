"""Security identity belongs to the answer, even for an empty event list."""

from datetime import date

import polars as pl
import pytest
from tests.tdx_fakes import dividend, install, xdxr_body

from cnequity.config import Config
from cnequity.datasets.corporate_actions import xdxr
from cnequity.query.action_repairs import rebuild_cash_paths
from cnequity.sources import tdx
from cnequity.storage.raw_archive import RawArchiveError, RawPayloadArchive
from equitylake_core.source import FetchError


@pytest.mark.parametrize("market,code", [(0, "600519"), (1, "600520")])
@pytest.mark.parametrize("rows", [[], [dividend(2024, 6, 6)]])
def test_replay_rejects_another_market_or_code(market, code, rows):
    wire = tdx.frame(xdxr_body(market, code, rows))
    with pytest.raises(FetchError, match="identity mismatch"):
        xdxr.replay({"xdxr:600519.SH": [wire]})


def test_each_detail_is_bound_to_the_request():
    body = bytearray(xdxr_body(1, "600519", [dividend(2024, 6, 6), dividend(2024, 7, 9)]))
    body[41:47] = b"600510"
    with pytest.raises(FetchError, match="record identity"):
        xdxr.records(xdxr.request_for("600519.SH"), tdx.frame(bytes(body)))
    with pytest.raises(FetchError, match="record count"):
        xdxr.records(xdxr.request_for("600519.SH"), tdx.frame(bytes(body[:-1])))


def test_shifted_answer_drops_connection_before_capture(tmp_path, monkeypatch):
    cfg = Config(data_root=tmp_path / "lake")
    server = install(monkeypatch)
    wrong = tdx.frame(xdxr_body(1, "600520", [dividend(2024, 6, 6)]))
    right = tdx.frame(xdxr_body(1, "600519", []))
    replies = iter([wrong, right, wrong, wrong])
    monkeypatch.setattr(tdx, "send", lambda *args: next(replies))
    monkeypatch.setattr("time.sleep", lambda s: None)
    assert xdxr.fetch_corporate_actions_tdx(
        ["600519.SH"], config=cfg, backfill=True, run_id="first"
    ).is_empty()
    assert server.connections == 2
    with pytest.raises(RawArchiveError):
        xdxr.fetch_corporate_actions_tdx(["600519.SH"], config=cfg, backfill=True, run_id="second")
    store = RawPayloadArchive(cfg.meta_root)
    (record,) = store.records("corporate_actions")
    assert store.read(record) == right


def test_recompute_preserves_an_independent_cash_step_and_rejects_stale_factors():
    d = [date(2025, 1, n) for n in (6, 7, 8)]
    bars = pl.DataFrame(dict(symbol=["600519.SH"] * 3, trade_date=d, close=[12.0, 11.0, 10.0]))
    factors = bars.drop("close").with_columns(
        pl.lit("hfq").alias("adjust_type"), pl.Series("factor", [3.0, 3.0, 3.3])
    )
    actions = pl.DataFrame(
        dict(
            symbol=["600519.SH"], ex_date=[d[2]], cash_dividend=[1.0], action_type=["cash_dividend"]
        )
    )
    disputed = actions.with_columns(pl.lit(d[1]).alias("ex_date"))
    rebuilt = rebuild_cash_paths(bars, factors, actions, disputed)
    assert rebuilt["rebuilt"].to_list() == pytest.approx([3.0, 3.0, 3.3])
    with pytest.raises(ValueError, match="disagrees"):
        rebuild_cash_paths(
            bars, factors.with_columns(pl.lit(3.0).alias("factor")), actions, disputed
        )
    with pytest.raises(ValueError, match="incomplete"):
        rebuild_cash_paths(bars, factors.tail(2), actions, disputed)
