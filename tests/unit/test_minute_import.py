"""`cne import minute-bars`: history the source no longer serves, checked against daily bars."""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta

import polars as pl
import pytest
from tests.catalog_seed import publish_rows

import cnequity.steps  # noqa: F401 — register steps
from cnequity.cli.backfill_cmds import _run_minute_import
from cnequity.config import Config
from cnequity.datasets.minute_bars.source import in_session
from cnequity.domain.datasets import get_dataset
from cnequity.domain.schemas import with_provenance
from cnequity.meta_layout import IMPORT_RECEIPTS
from cnequity.query.parquet_scan import scan_dataset
from cnequity.steps.minute_import import ImportFileError, import_minute_bars

DAYS = (date(2021, 3, 1), date(2021, 3, 2))
SYMBOLS = ("600000.SH", "000001.SZ")
TODAY = date(2026, 12, 18)
BAR_VOLUME = 1_000
PRICE = 10.0


@pytest.fixture
def config(tmp_path):
    config = Config(data_root=tmp_path / "lake")
    config.curated_root.mkdir(parents=True, exist_ok=True)
    return config


def stamps(day: date, frequency: str = "1m") -> list[datetime]:
    step = int(frequency[:-1])
    out, stamp = [], datetime(day.year, day.month, day.day, 9, 30 + step)
    while stamp.hour < 15 or (stamp.hour == 15 and stamp.minute == 0):
        if in_session(stamp):
            out.append(stamp)
        stamp += timedelta(minutes=step)
    return out


def minute_frame(days=DAYS, symbols=SYMBOLS, frequency="1m", price=PRICE, volume=BAR_VOLUME):
    rows = [
        {
            "symbol": symbol,
            "trade_date": day,
            "bar_time": stamp,
            "frequency": frequency,
            "open": price,
            "high": price,
            "low": price,
            "close": price,
            "volume": volume,
            "amount": BAR_VOLUME * PRICE,
        }
        for day in days
        for symbol in symbols
        for stamp in stamps(day, frequency)
    ]
    return pl.DataFrame(rows).with_columns(pl.col("bar_time").cast(pl.Datetime("us")))


def seed_daily(config, days=DAYS, symbols=SYMBOLS, bars=240):
    rows = pl.DataFrame(
        [
            {
                "symbol": symbol,
                "trade_date": day,
                "open": PRICE,
                "high": PRICE,
                "low": PRICE,
                "close": PRICE,
                "volume": BAR_VOLUME * bars,
                "amount": BAR_VOLUME * PRICE * bars,
            }
            for day in days
            for symbol in symbols
        ]
    )
    publish_rows(config, "daily_bars", with_provenance(rows, "tdx_protocol", "v2"))


def write(tmp_path, frame: pl.DataFrame, name="bars.parquet"):
    path = tmp_path / name
    if name.endswith(".csv"):
        frame.write_csv(path)
    else:
        frame.write_parquet(path)
    return path


def preview(config, path, **kwargs):
    return import_minute_bars(config, None, [path], today=TODAY, **kwargs)


def test_clean_history_is_published_as_user_import_with_a_receipt(config, tmp_path):
    seed_daily(config)
    path = write(tmp_path, minute_frame())

    result = _run_minute_import(config, [path], "1m")

    assert result["status"] == "success", result
    assert result["accepted_symbol_days"] == 4
    assert result["compact"]["status"] == "success"
    rows = scan_dataset(config, "minute_bars").collect()
    assert rows.height == 4 * 240
    assert rows["source"].unique().to_list() == ["user_import"]
    receipt_path = config.meta_root / IMPORT_RECEIPTS / "minute_bars" / f"{result['run_id']}.json"
    receipt = json.loads(receipt_path.read_text())
    assert receipt["files"][0]["sha256"] == result["files"][0]["sha256"]
    assert len(receipt["files"][0]["sha256"]) == 64
    assert receipt["accepted_range"] == ["2021-03-01", "2021-03-02"]


def test_preview_checks_everything_and_writes_nothing(config, tmp_path):
    seed_daily(config)
    result = preview(config, write(tmp_path, minute_frame()))

    assert result["applied"] is False
    assert result["accepted_symbol_days"] == 4
    assert result["rows_written"] == 4 * 240
    assert not (config.meta_root / IMPORT_RECEIPTS).exists()
    assert not (config.staging_root / "minute_bars").exists()


@pytest.mark.parametrize(
    ("frame", "reason"),
    [
        # Volume in 手: turnover still agrees, volume is 100x short.
        (minute_frame(volume=BAR_VOLUME // 100), "daily_volume"),
        # Forward-adjusted prices: the last close is off the raw daily close.
        (minute_frame(price=PRICE * 0.95), "daily_close"),
        # Bars labelled by their opening minute: 09:30 is not a closing label.
        (
            minute_frame().with_columns(pl.col("bar_time") - timedelta(minutes=1)),
            "off_session",
        ),
        (minute_frame().with_columns(pl.lit("5m").alias("frequency")), "wrong_frequency"),
        (minute_frame().with_columns(pl.lit("sh600000").alias("symbol")), "bad_symbol"),
        (pl.concat([minute_frame(), minute_frame().head(1)]), "duplicate_bars"),
    ],
)
def test_a_file_that_breaks_the_contract_is_rejected_by_symbol_day(config, tmp_path, frame, reason):
    seed_daily(config)
    result = preview(config, write(tmp_path, frame))

    assert result["status"] == "warning"
    assert reason in result["rejected_by_reason"], result["rejected_by_reason"]
    assert result["rejected_samples"][reason]


def test_one_bad_symbol_day_does_not_cost_the_others(config, tmp_path):
    seed_daily(config)
    frame = minute_frame().with_columns(
        pl.when((pl.col("symbol") == "600000.SH") & (pl.col("trade_date") == DAYS[0]))
        .then(pl.col("volume") // 100)
        .otherwise(pl.col("volume"))
        .alias("volume")
    )
    result = preview(config, write(tmp_path, frame))

    assert result["rejected_by_reason"] == {"daily_volume": 1}
    assert result["accepted_symbol_days"] == 3
    assert result["rejected_samples"]["daily_volume"] == [
        {"symbol": "600000.SH", "trade_date": "2021-03-01"}
    ]


def test_a_day_without_a_daily_bar_is_not_accepted(config, tmp_path):
    seed_daily(config, symbols=SYMBOLS[:1])
    result = preview(config, write(tmp_path, minute_frame()))

    assert result["rejected_by_reason"] == {"no_daily_bar": 2}
    assert result["accepted_symbol_days"] == 2


def test_days_the_source_still_serves_are_left_to_backfill(config, tmp_path):
    seed_daily(config)
    result = import_minute_bars(
        config, None, [write(tmp_path, minute_frame())], today=date(2021, 3, 10)
    )

    assert result["rejected_by_reason"] == {"not_before_horizon": 4}
    assert result["accepted_symbol_days"] == 0


def test_a_symbol_day_the_lake_holds_is_left_alone(config, tmp_path):
    seed_daily(config)
    held = minute_frame(days=DAYS[:1], symbols=SYMBOLS[:1], price=PRICE)
    publish_rows(config, "minute_bars", with_provenance(held, "tdx_protocol", "v1"))

    result = _run_minute_import(config, [write(tmp_path, minute_frame())], "1m")

    assert result["protected_symbol_days"] == 1
    assert result["accepted_symbol_days"] == 3
    rows = scan_dataset(config, "minute_bars").collect()
    kept = rows.filter((pl.col("symbol") == SYMBOLS[0]) & (pl.col("trade_date") == DAYS[0]))
    assert kept["source"].unique().to_list() == ["tdx_protocol"]
    assert rows.height == 4 * 240


def test_csv_keeps_leading_zero_symbols_and_parses_times(config, tmp_path):
    seed_daily(config)
    result = preview(config, write(tmp_path, minute_frame(), "bars.csv"))

    assert result["accepted_symbol_days"] == 4, result["rejected_by_reason"]


def test_five_minute_bars_go_to_their_own_dataset(config, tmp_path):
    seed_daily(config, bars=48)
    result = preview(config, write(tmp_path, minute_frame(frequency="5m")), frequency="5m")

    assert result["dataset"] == "minute_bars_5m"
    assert result["accepted_symbol_days"] == 4, result["rejected_by_reason"]


def test_one_minute_labels_are_not_five_minute_bars(config, tmp_path):
    seed_daily(config, bars=48)
    frame = minute_frame(frequency="5m").with_columns(pl.col("bar_time") - timedelta(minutes=1))
    result = preview(config, write(tmp_path, frame), frequency="5m")

    assert result["rejected_by_reason"] == {"off_session": 4}


def test_a_file_missing_a_contract_column_is_refused(config, tmp_path):
    with pytest.raises(ImportFileError, match="amount"):
        preview(config, write(tmp_path, minute_frame().drop("amount")))


def _calendar(config, days):
    part = config.curated_root / "trading_calendar" / "trade_date=all"
    part.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"trade_date": days, "is_trading": [True] * len(days)}).write_parquet(
        part / "part-0.parquet"
    )


def _minute_days(config, days):
    for day in days:
        part = config.curated_root / "minute_bars" / f"trade_date={day.isoformat()}"
        part.mkdir(parents=True, exist_ok=True)
        frame = minute_frame(days=(day,), symbols=SYMBOLS[:1]).head(1)
        with_provenance(frame, "tdx_protocol", "v1").write_parquet(part / "part-merged.parquet")


def test_imported_history_and_a_gap_before_the_horizon_do_not_pin_the_watermark(
    config, monkeypatch
):
    from cnequity.quality.verify import verify_dataset, watermark_date

    today = date(2026, 12, 16)
    monkeypatch.setattr("cnequity.domain.market_time.shanghai_today", lambda: today)
    floor = get_dataset("minute_bars").earliest_available(today)
    old = [date(2021, 3, 1), date(2021, 3, 2), date(2021, 3, 3)]
    recent = [floor + timedelta(days=offset) for offset in range(0, 5)]
    _calendar(config, old + recent)
    # 2021-03-02 is missing: a hole no fetch can fill any more.
    _minute_days(config, [old[0], old[2], *recent])

    assert watermark_date(config, "minute_bars", "trade_date") == recent[-1]
    gaps = verify_dataset(config, get_dataset("minute_bars"), anchor=today, watermark=recent[-1])
    assert not [gap for gap in gaps if gap.kind == "interior"]


def test_a_hole_inside_the_horizon_still_holds_the_watermark_back(config, monkeypatch):
    from cnequity.quality.verify import watermark_date

    today = date(2026, 12, 16)
    monkeypatch.setattr("cnequity.domain.market_time.shanghai_today", lambda: today)
    floor = get_dataset("minute_bars").earliest_available(today)
    recent = [floor + timedelta(days=offset) for offset in range(0, 5)]
    _calendar(config, recent)
    _minute_days(config, [recent[0], recent[1], recent[3], recent[4]])

    assert watermark_date(config, "minute_bars", "trade_date") == recent[1]
