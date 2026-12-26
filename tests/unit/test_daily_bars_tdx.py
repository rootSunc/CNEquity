"""``daily_bars`` from TDX's K-line command on the core protocol: one batch, one connection."""

from __future__ import annotations

import struct
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

import polars as pl
import pytest
from tests.tdx_fakes import bars_args, install_bars_client, price

from cnequity.datasets.daily_bars import tdx as daily
from cnequity.sources import tdx
from cnequity.sources.tdx_protocol.client import TdxSourceError

DAY = date(2026, 11, 26)


def daily_body(days: list[date]) -> bytes:
    """A daily K-line body, one bar per day: open 10.00 + 0.01·i, volume 1e7 lots."""
    out = bytearray(struct.pack("<H", len(days)))
    previous = 0
    for index, day in enumerate(days):
        open_ = 10_000 + index * 10
        close = open_ + 50
        out += struct.pack("<I", day.year * 10000 + day.month * 100 + day.day)
        out += price(open_ - previous) + price(close - open_) + price(100) + price(-100)
        out += struct.pack("<II", 0x4B189680, 0x50000000)
        previous = close
    return bytes(out)


def sessions(start: date, end: date) -> list[date]:
    days, day = [], start
    while day <= end:
        if day.weekday() < 5:
            days.append(day)
        day += timedelta(days=1)
    return days


class Server:
    """Answers daily K-line packets as real frames from each symbol's sessions."""

    def __init__(self, history: dict):
        self.history = history
        self.asked: list[tuple[str, int, int]] = []
        self.connections: list[object] = []
        self.closed: list[object] = []

    def connect(self):
        quotes = object()
        self.connections.append(quotes)
        return quotes

    def send(self, quotes, packet: bytes, *_) -> bytes:
        args = bars_args(packet)
        self.asked.append((args["symbol"], args["market"], args["start"]))
        days = self.history.get(args["symbol"], [])
        if callable(days):
            days = days()
        if isinstance(days, Exception):
            raise days
        stop = max(0, len(days) - args["start"])
        return tdx.frame(daily_body(days[max(0, stop - args["offset"]) : stop]))


@pytest.fixture
def server(monkeypatch):
    days = sessions(date(2026, 1, 1), DAY)
    fake = Server({"600519": days, "000001": days, "920819": days, "510300": days})
    monkeypatch.setattr(tdx, "send", fake.send)
    monkeypatch.setattr(
        "cnequity.sources.tdx_protocol.client._connect_with_retry",
        lambda config=None: fake.connect(),
    )
    monkeypatch.setattr(
        "cnequity.sources.tdx_protocol.session.close_quotes_client", fake.closed.append
    )
    resets: list[int] = []
    monkeypatch.setattr(
        "cnequity.sources.tdx_protocol.client.reset_tdx_server_cache", lambda: resets.append(1)
    )
    fake.resets = resets
    return fake


def test_page_request_names_symbol_offset_and_market():
    request = daily.page_request("920819.BJ", 800)
    assert request.key == "daily_bars:920819.BJ:800"
    assert bars_args(request.body) == {
        "symbol": "920819",
        "frequency": 9,
        "market": 2,
        "start": 800,
        "offset": 800,
    }
    assert bars_args(daily.page_request("600519.SH", 0).body)["market"] == 1


def test_a_batch_reads_one_page_per_symbol_on_one_connection(server):
    frame = daily.fetch_daily_bars(["600519.SH", "000001.SZ", "920819.BJ"], DAY, DAY)
    assert sorted(frame["symbol"]) == ["000001.SZ", "600519.SH", "920819.BJ"]
    row = frame.filter(pl.col("symbol") == "600519.SH").row(0, named=True)
    assert row["trade_date"] == DAY
    # Daily K is in lots; the lake stores shares.
    assert row["volume"] == 10_000_000 * 100
    assert row["amount"] == float(2**33)
    assert len(server.connections) == 1
    assert server.closed == server.connections
    assert [market for _, market, _ in server.asked] == [1, 0, 2]


def test_duplicate_symbols_give_one_row_each(server):
    frame = daily.fetch_daily_bars(["600519.SH", "600519.SH"], DAY, DAY)
    assert frame.height == 1


def test_a_window_deeper_than_a_page_walks_back(server, monkeypatch):
    monkeypatch.setattr(daily.tdx_bars, "PAGE_SIZE", 20)
    frame = daily.fetch_daily_bars(["600519.SH"], date(2026, 9, 1), DAY)
    assert sorted(frame["trade_date"]) == sessions(date(2026, 9, 1), DAY)
    assert [start for *_, start in server.asked] == [0, 20, 40, 60]


def test_a_backfill_seeks_and_checks_the_tip_again(server, monkeypatch):
    monkeypatch.setattr(daily.tdx_bars, "PAGE_SIZE", 10)
    start, end = date(2026, 2, 2), date(2026, 2, 13)
    frame = daily.fetch_daily_bars(["600519.SH"], start, end, backfill=True)
    assert sorted(frame["trade_date"]) == sessions(start, end)
    offsets = [offset for *_, offset in server.asked]
    assert offsets.count(0) == 2
    assert len(offsets) < len(sessions(date(2026, 1, 1), DAY)) // 10


def test_one_failing_symbol_keeps_the_others(server):
    server.history["000001"] = ConnectionResetError("reset")
    frame = daily.fetch_daily_bars(["000001.SZ", "600519.SH"], DAY, DAY)
    assert frame["symbol"].to_list() == ["600519.SH"]
    # A failed packet is sent again on a fresh connection before the symbol fails.
    assert [symbol for symbol, *_ in server.asked].count("000001") == 2
    assert server.resets


def test_a_symbol_past_its_time_closes_the_batch_and_leaves_the_rest(server, monkeypatch):
    monkeypatch.setattr(daily, "SYMBOL_TIMEOUT_SECONDS", 0.2)
    release = threading.Event()

    def stuck():
        release.wait(5)
        return []

    server.history["000001"] = stuck
    try:
        frame = daily.fetch_daily_bars(["600519.SH", "000001.SZ", "510300.SH"], DAY, DAY)
    finally:
        release.set()
    assert frame["symbol"].to_list() == ["600519.SH"]
    assert "510300" not in [symbol for symbol, *_ in server.asked]
    assert server.closed == server.connections


def test_no_connection_raises(server, monkeypatch):
    def down(config=None):
        raise ConnectionRefusedError("down")

    monkeypatch.setattr("cnequity.sources.tdx_protocol.client._connect_with_retry", down)
    with pytest.raises(TdxSourceError, match="TDX fetch failed: down"):
        daily.fetch_daily_bars(["600519.SH"], DAY, DAY)
    assert server.asked == []


def test_no_rows_at_all_raises(server):
    for code in list(server.history):
        server.history[code] = []
    with pytest.raises(TdxSourceError, match="TDX returned no bars"):
        daily.fetch_daily_bars(["600519.SH"], DAY, DAY)


def test_metrics_count_requests_and_time(server):
    metrics: dict = {}
    frame = daily.fetch_daily_bars(["600519.SH", "000001.SZ"], DAY, DAY, metrics=metrics)
    assert metrics["requests"] == metrics["pages"] == 2
    assert metrics["rows_read"] == frame.height
    assert metrics["request_seconds"] >= 0.0


def test_mock_rows_skip_the_network(server):
    frame = daily.fetch_daily_bars(["600519.SH"], DAY, DAY, allow_mock=True)
    assert set(frame["source"]) == {"mock"}
    assert server.asked == []


def test_two_batches_reach_the_wire_at_once_on_their_own_connections(server, monkeypatch):
    barrier = threading.Barrier(2)
    send = server.send

    def meeting(quotes, packet, *_):
        barrier.wait(timeout=2.0)
        return send(quotes, packet)

    monkeypatch.setattr(tdx, "send", meeting)
    with ThreadPoolExecutor(max_workers=2) as pool:
        frames = list(
            pool.map(lambda s: daily.fetch_daily_bars([s], DAY, DAY), ["600519.SH", "000001.SZ"])
        )
    assert all(frame.height == 1 for frame in frames)
    assert len(set(map(id, server.connections))) == 2


def test_the_shared_inflight_cap_bounds_concurrent_pages(server, tmp_path, monkeypatch):
    from equitylake_core.rate_limit import RateLimitSpec

    active = peak = 0
    changed = threading.Condition()
    send = server.send

    def counted(quotes, packet, *_):
        nonlocal active, peak
        with changed:
            active += 1
            peak = max(peak, active)
            changed.notify_all()
            # Hold the page until a second one is in flight (or give up after a
            # while): a fixed sleep let slow CI runners connect one at a time,
            # so the pages never overlapped and the cap went untested.
            changed.wait_for(lambda: active >= 2, timeout=2.0)
        try:
            return send(quotes, packet)
        finally:
            with changed:
                active -= 1

    monkeypatch.setattr(tdx, "send", counted)
    spec = RateLimitSpec(
        str(tmp_path / "rate_limits"),
        "tdx_protocol",
        0.0,
        concurrency_limit=2,
        concurrency_state_dir=str(tmp_path / "rate_limits"),
    )
    with ThreadPoolExecutor(max_workers=4) as pool:
        frames = list(
            pool.map(
                lambda s: daily.fetch_daily_bars([s], DAY, DAY, rate_limit=spec),
                ["600519.SH", "000001.SZ", "920819.BJ", "510300.SH"],
            )
        )
    assert all(frame.height == 1 for frame in frames)
    assert peak == 2


def test_replay_rebuilds_the_rows_from_saved_frames(server):
    live = daily.fetch_daily_bars(["600519.SH", "000001.SZ"], date(2026, 11, 2), DAY)
    frame = tdx.frame(daily_body(sessions(date(2026, 1, 1), DAY)))
    answers = {daily.page_request(s, 0).key: [frame] for s in ("600519.SH", "000001.SZ")}
    replayed = daily.replay(date(2026, 11, 2), DAY, answers)
    key = ["symbol", "trade_date"]
    assert replayed.sort(key).equals(live.sort(key))


def test_answers_are_archived_only_when_configured(server, tmp_path):
    from cnequity.config import Config
    from cnequity.storage.raw_archive import RawPayloadArchive

    config = Config(data_root=tmp_path / "data")
    config.raw_archive_datasets = ["daily_bars"]
    daily.fetch_daily_bars(["600519.SH", "000001.SZ"], DAY, DAY, config=config)
    kept = RawPayloadArchive(config.meta_root, enabled=True, datasets=["daily_bars"])
    assert len(kept.sidecars("daily_bars", "tdx_protocol")) == 2
    off = Config(data_root=tmp_path / "off")
    off.raw_archive_datasets = ["corporate_actions"]
    assert daily._kept(off) is None


def test_the_fake_client_shim_reads_the_same_rows(monkeypatch):
    """``install_bars_client`` (row-level fakes for older tests) drives the same fetch."""

    class Client:
        def bars(self, *, symbol, frequency, market, start, offset):
            if start:
                return []
            return [
                {
                    "datetime": f"{DAY.isoformat()} 15:00",
                    "open": 1.0,
                    "high": 1.0,
                    "low": 1.0,
                    "close": 1.0,
                    "vol": 3,
                    "amount": 3.0,
                }
            ]

    install_bars_client(monkeypatch, lambda config: Client())
    frame = daily.fetch_daily_bars(["600519.SH"], DAY, DAY)
    assert frame["volume"].to_list() == [300]
