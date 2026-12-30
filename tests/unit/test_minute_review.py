"""A minute decision needs a complete input, interval evidence and a reversible publication."""

import json
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone

import polars as pl
import pytest
from click.testing import CliRunner
from tests.catalog_seed import publish_rows

from cnequity.cli.main import cli
from cnequity.config import Config
from cnequity.config.bootstrap import path_for_toml
from cnequity.datasets.minute_bars.evidence import BeijingSnapshots, Evidence, agree
from cnequity.derive.standard_minutes import plan_day
from cnequity.quality.minute_evidence import verify_prices
from cnequity.quality.minute_reconciliation import (
    BAR,
    compare_intervals,
    counts,
    cross_frequency_findings,
    daily_comparison,
    eligible,
)
from cnequity.query import load, resample_minute_history, resample_trade_bars
from cnequity.steps.finalize import step_compact
from cnequity.storage import StagingWriter
from cnequity.storage.minute_decisions import FIVE, ONE, Journal, decode, events
from cnequity.storage.repairs.minutes import review_minutes

DAY = date(2024, 6, 28)
SYM = "920001.BJ"
OTHER = "920002.BJ"
STAMP = datetime(2024, 6, 28, 10, tzinfo=timezone.utc)


@pytest.fixture
def lake(tmp_path):
    cfg = Config(
        data_root=tmp_path / "lake",
        minute_bars_enabled=True,
        minute_bars_frequencies=["1m", "5m"],
        publication_gate="off",
    )
    assert cfg.data_root.resolve().parent == tmp_path.resolve()
    return cfg


def bars(step=1, symbol=SYM):
    return pl.DataFrame(
        {
            "symbol": symbol,
            "trade_date": DAY,
            "bar_time": [
                datetime(2024, 6, 28, h, m) + timedelta(minutes=i)
                for h, m in [(9, 30), (13, 0)]
                for i in range(step, 121, step)
            ],
            "frequency": f"{step}m",
            "open": 10.0,
            "high": 10.0,
            "low": 10.0,
            "close": 10.0,
            "volume": 100 * step,
            "amount": 1000.0 * step,
            "source": "tdx_protocol",
            "data_version": "v1",
            "fetched_at": STAMP,
        }
    )


def reference(symbol=SYM, high=11.0):
    return (
        bars(symbol=symbol)
        .head(1)
        .drop("bar_time", "frequency")
        .with_columns(
            pre_close=pl.lit(12.0),
            high=pl.lit(high),
            volume=pl.lit(24000, dtype=pl.Int64),
            amount=pl.lit(240000.0),
            data_version=pl.lit("v2"),
        )
    )


def evidence(symbol, day):
    assert day == DAY
    return Evidence(("left", "right"), ((570, 1100, 0), (570, 1000, 1 if symbol == SYM else 5)))


def test_choose_one_complete_session(lake):
    with pytest.raises(ValueError, match="undo"):
        review_minutes(lake, undo="", apply=True)
    assert lake.should_archive_raw(ONE) and lake.should_archive_raw(FIVE)
    lake.raw_archive_enabled = False
    assert not lake.should_archive_raw(FIVE)
    one = bars()
    native = pl.concat([bars(5).with_columns(high=pl.lit(11.0)), bars(5, OTHER)])
    out = resample_minute_history(one, native, "5m")
    assert out.height == 96
    assert out.filter(pl.col("symbol") == SYM)["high"].max() == 10
    assert out.group_by("symbol").agg(pl.col("resampled_from").unique().first()).sort(
        "symbol"
    ).rows() == [(SYM, "1m"), (OTHER, "5m")]
    for invalid in [
        one.slice(5),
        pl.concat([one.head(239), one.head(1)]),
        one.with_columns(low=pl.lit(12.0)),
    ]:
        assert eligible(invalid, 1).is_empty()
        with pytest.raises(ValueError):
            resample_minute_history(invalid, native, "5m")


def test_offsets_do_not_hide_intraday_disagreement():
    expected = resample_trade_bars(bars(), "5m")
    shifted = bars(5).with_columns(pl.Series("volume", [400, 600] + [500] * 46))
    assert counts(compare_intervals(expected, shifted))["volume_diff"] == 2
    assert not daily_comparison(shifted, reference())["volume_diff"].item()
    old = reference().with_columns(data_version=pl.lit("v1"), volume=pl.lit(240))
    assert not daily_comparison(shifted, old)["volume_diff"].item()


def shifted_pair():
    return bars(5).with_columns(
        pl.Series("volume", [400, 600] + [500] * 46),
        pl.Series("amount", [4000.0, 6000.001] + [5000.0] * 46),
        pl.Series("close", [9.99] + [10.0] * 47),
        pl.Series("low", [9.99] + [10.0] * 47),
    )


def test_compact_confirms_both_intervals_and_preserves_a_reversal(lake, monkeypatch):
    publish_rows(lake, "daily_bars", reference(high=10.0))
    publish_rows(lake, ONE, bars())
    native = shifted_pair()
    requests = []

    def fetch(self, host, symbol, day):
        requests.append((host, symbol, day))
        return [dict(hour=9, minute=m, price_raw=1000, vol=1) for m in range(30, 40)]

    monkeypatch.setattr(BeijingSnapshots, "_read", fetch)
    lake.minute_bars_verify_ticks = 1
    lake.tdx_host_pool = ["one:1", "two:1"]
    writer = StagingWriter(lake.staging_root)
    writer.write_batch(FIVE, "boundary", "batch", native)
    stats = step_compact(lake, DAY, "boundary", {})["minute_review"]
    assert stats["verified_5m_shift_days"] == stats["tick_sessions_requested"] == 1
    assert stats["conflicting_5m_days"] == 0
    assert requests == [(host, SYM, DAY) for host in lake.tdx_host_pool]
    restored = load(FIVE, config=lake).sort(BAR)
    rolled = resample_trade_bars(bars(), "5m")
    assert restored.select(rolled.columns).equals(rolled)
    changes = decode(events(lake)["payload"].item()).sort(BAR)
    assert changes["rule"].to_list() == ["aggregate_1m+snapshot"] * 2
    proof = json.loads(changes["evidence"][0])
    assert proof["hosts"] == lake.tdx_host_pool and proof["interval_lots"] == 5
    assert proof["paired_with"] == changes["bar_time"][1].isoformat()
    assert review_minutes(lake, fetch_ticks=True)["changes"] == 0
    assert review_minutes(lake, apply=True, undo="boundary")["changes"] == 2
    assert load(FIVE, config=lake).select(native.columns).sort(BAR).equals(native)
    assert review_minutes(lake, fetch_ticks=True)["changes"] == 0
    assert len(requests) == 2


def test_shift_requires_complete_adjacent_conservation_and_evidence():
    shifted = shifted_pair()
    fine = bars()
    daily = reference(high=10.0)
    first = (574, 1000, 5)
    second = (575, 1000, 5)

    def plan(five=shifted, one=fine, ref=daily, lookup=None):
        return plan_day(
            DAY, one, five, ref, journal=Journal("preview"), stats=Counter(), lookup=lookup
        )

    def unexpected(*_):
        pytest.fail("unqualified session requested evidence")

    assert not plan()
    assert not plan(lookup=unexpected, ref=daily.clear())
    assert not plan(lookup=unexpected, one=bars().head(239))
    assert not plan(lookup=unexpected, one=bars().with_columns(source=pl.lit("other")))
    for rejected in [
        shifted.head(47),
        shifted.with_columns(source=pl.lit("other")),
        shifted.with_columns(pl.Series("amount", [4000.0, 6010.0] + [5000.0] * 46)),
        shifted.with_columns(pl.Series("volume", [400, 500] + [500] * 46)),
        shifted.with_columns(pl.Series("amount", [6000.0, 4000.0] + [5000.0] * 46)),
        shifted.with_columns(volume=pl.lit(500, dtype=pl.Int64)),
        shifted.with_columns(
            pl.Series("volume", [400, 500, 600] + [500] * 45),
            pl.Series("amount", [4000.0, 5000.0, 6000.0] + [5000.0] * 45),
        ),
    ]:
        assert not plan(five=rejected, lookup=unexpected)
    for obs in [
        None,
        Evidence(("left:1", "left:2"), (first, second)),
        Evidence(("left", "right"), (first,)),
        Evidence(("left", "right"), (first, (575, 1000, 4))),
        Evidence(("left", "right"), ((574, 999, 5), second)),
    ]:
        assert not plan(lookup=lambda *_args, result=obs: result)


def test_price_and_shift_use_one_observation_per_session():
    requests = []

    def both(symbol, day):
        requests.append((symbol, day))
        return Evidence(
            ("left", "right"), ((570, 1100, 0), (570, 1000, 1), (574, 1000, 4), (575, 1000, 5))
        )

    result = plan_day(
        DAY,
        bars(),
        shifted_pair(),
        reference(),
        journal=Journal("preview"),
        stats=Counter(),
        lookup=both,
    )
    assert requests == [(SYM, DAY)]
    assert result[ONE]["high"].max() == result[FIVE]["high"].max() == 11


def test_only_independently_witnessed_intervals_are_eligible():
    rows = [
        dict(hour=9, minute=30, price_raw=1100, vol=0),
        dict(hour=9, minute=30, price_raw=1000, vol=1),
    ]
    assert agree(rows, rows, ("left", "right")) == evidence(SYM, DAY)
    assert agree(rows, rows[:1], ("left", "right")) is None
    assert agree(rows, rows, ("one:1", "one:2")) is None
    assert agree([{}], [{}], ("left", "right")) is None
    assert verify_prices(bars(), reference(), 1, evidence)[0][0][0]["high"] == 11
    for prints in [
        ((570, 1100, 0), (570, 1000, 2)),
        ((570, 1100, 0), (570, 990, 1)),
        ((570, 1000, 1),),
    ]:
        assert not verify_prices(
            bars(), reference(), 1, lambda *_args, p=prints: Evidence(("a", "b"), p)
        )[0]
    # Seeing the high in a later interval does not establish a first-bar high.
    first = bars(5).with_columns(
        high=pl.when(pl.col("bar_time") == datetime(2024, 6, 28, 9, 35)).then(12.0).otherwise(10.0)
    )
    late = Evidence(("left", "right"), ((571, 1000, 5), (576, 1100, 1), (576, 1000, 4)))
    assert not verify_prices(
        first, reference().with_columns(previous=pl.lit(12.0)), 5, lambda *_: late
    )[0]
    assert not verify_prices(
        bars(), reference(high=10.0), 1, lambda *_: pytest.fail("unexpected request")
    )[0]


def test_reversible_mixed_batch_and_cli(lake, tmp_path):
    one = bars()
    five = pl.concat([bars(5).with_columns(high=pl.lit(10.5)), bars(5, OTHER)])
    for name, frame in [
        (ONE, one),
        (FIVE, five),
        ("daily_bars", pl.concat([reference(), reference(OTHER)])),
    ]:
        publish_rows(lake, name, frame)
    assert review_minutes(lake, lookup=evidence)["changes"] == 50
    assert events(lake).is_empty()
    result = review_minutes(lake, lookup=evidence, apply=True)
    assert result["changes"] == 50
    assert not cross_frequency_findings(lake, DAY, DAY)
    assert review_minutes(lake, apply=True, lookup=evidence)["changes"] == 0
    batch = result["batch"]
    assert sum(decode(payload).height for payload in events(lake, batch=batch)["payload"]) == 50
    path = tmp_path / "config.toml"
    path.write_text(f'[data]\nroot = "{path_for_toml(lake.data_root)}"\n')
    for args in [["--history"], ["--show", batch, "--symbols", SYM]]:
        output = CliRunner().invoke(cli, ["repair", "minute-bars", "--config", str(path), *args])
        assert output.exit_code == 0, output.output
        assert batch in output.output
    assert review_minutes(lake, apply=True, undo=batch)["changes"] == 50
    assert load(ONE, config=lake).select(one.columns).equals(one)
    assert load(FIVE, config=lake).select(five.columns).sort(BAR).equals(five.sort(BAR))
    assert review_minutes(lake, apply=True, lookup=evidence)["changes"] == 0
    with pytest.raises(ValueError, match="already reverted"):
        review_minutes(lake, undo=batch)


def test_compact_builds_5m_and_undo_removes_insertions(lake):
    StagingWriter(lake.staging_root).write_batch(ONE, "arrived", "batch", bars())
    summary = step_compact(lake, DAY, "arrived", {})
    assert summary["minute_review"]["aggregated_5m_days"] == 1
    assert load(FIVE, config=lake)["source"].unique().to_list() == ["derived"]
    assert review_minutes(lake, apply=True, undo="arrived")["changes"] == 48
    assert review_minutes(lake, apply=True)["changes"] == 0


def test_only_bars_that_change_value_are_replaced(lake):
    # The vendor opens an interval at the carried quote when its first minute has no trade.
    one = bars().with_columns(
        *[
            pl.when(pl.col("bar_time").dt.time() == time(10, 1)).then(9.9).otherwise(k).alias(k)
            for k in ("open", "high", "low", "close")
        ],
        *[
            pl.when(pl.col("bar_time").dt.time() == time(10, 1)).then(0).otherwise(k).alias(k)
            for k in ("volume", "amount")
        ],
    )
    quoted = pl.col("bar_time").dt.time() == time(10, 5)
    native = resample_trade_bars(one, "5m").with_columns(
        *[pl.when(quoted).then(9.9).otherwise(k).alias(k) for k in ("open", "low")],
        source=pl.lit("tdx_protocol"),
        data_version=pl.lit("v1"),
        fetched_at=pl.lit(STAMP),
    )
    publish_rows(lake, ONE, one)
    publish_rows(lake, FIVE, native)
    assert cross_frequency_findings(lake, DAY, DAY)
    assert review_minutes(lake, apply=True)["changes"] == 1
    held = load(FIVE, config=lake).sort(BAR)
    assert held.filter(quoted).select("open", "low", "source").rows() == [(10.0, 10.0, "derived")]
    assert held.filter(~quoted).select(native.columns).equals(native.sort(BAR).filter(~quoted))
    assert not cross_frequency_findings(lake, DAY, DAY)


def test_drift_blocks_whole_reversal(lake):
    publish_rows(lake, ONE, bars())
    batch = review_minutes(lake, apply=True)["batch"]
    publish_rows(lake, FIVE, bars(5).with_columns(high=pl.lit(11.0)))
    with pytest.raises(ValueError, match="changed since"):
        review_minutes(lake, apply=True, undo=batch)
    assert events(lake)["batch"].unique().to_list() == [batch]


def test_repeated_capture_preserves_opening_and_prior_values(lake):
    quote = reference().with_columns(open=pl.lit(11.0), source=pl.lit("bse"))
    publish_rows(lake, "daily_bars", quote)
    writer = StagingWriter(lake.staging_root)
    for i, run in enumerate(["first", "again"]):
        for name, frame in [(ONE, bars()), (FIVE, bars(5))]:
            writer.write_batch(
                name, run, "batch", frame.with_columns(fetched_at=pl.lit(STAMP + timedelta(days=i)))
            )
        step_compact(lake, DAY, run, {})
        for name in (ONE, FIVE):
            assert load(name, config=lake).sort(BAR)["open"][0] == 11
    history = events(lake)
    assert history["batch"].unique().to_list() == ["first"]
    assert (
        decode(history.filter(pl.col("dataset") == ONE)["payload"][0])["rule"].item() == "opening"
    )
    assert review_minutes(lake, undo="first", apply=True)["changes"] == 2
    assert load(ONE, config=lake).sort(BAR)["open"][0] == 10


def test_publication_gate_drops_both_frequencies_and_evidence(lake, monkeypatch):
    from cnequity.quality import publication

    def reject(*args, **kwargs):
        return {"blocked": True, "blocked_datasets": [FIVE], "new_errors": []}

    monkeypatch.setattr(publication, "evaluate_publication", reject)
    StagingWriter(lake.staging_root).write_batch(ONE, "refused", "batch", bars())
    summary = step_compact(lake, DAY, "refused", {})
    skipped = summary["context_updates"]["compact_skipped_datasets"]
    assert {s["dataset"] for s in skipped} == {ONE, FIVE}
    assert events(lake).is_empty()
    assert review_minutes(lake)["changes"] == 0
