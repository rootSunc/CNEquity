"""``index_bars`` on the core protocol: TDX index K-line frames, walked and replayed."""

from __future__ import annotations

import struct
from datetime import date, timedelta

import polars as pl
import pytest

from cnequity.adapters.tdx_protocol.client import TdxSourceError
from cnequity.datasets.index_bars import source
from cnequity.sources import tdx

_VOL, _AMOUNT = 0x4B189680, 0x50000000  # 1e7 and 2**33 once decoded


def _price(value: int) -> bytes:
    """TDX's signed varint: 6 bits and a sign in the first byte, 7 bits after."""
    sign, value = (0x40 if value < 0 else 0), abs(value)
    first = (value & 0x3F) | sign
    value >>= 6
    out = bytearray()
    while value:
        out.append(first | 0x80)
        first = value & 0x7F
        value >>= 7
    out.append(first)
    return bytes(out)


def bars_body(days: list[date], *, base: int = 3000_000) -> bytes:
    """An index daily K-line body, one bar per day, every price ``base`` thousandths + a step."""
    out = bytearray(struct.pack("<H", len(days)))
    previous = 0
    for index, day in enumerate(days):
        open_ = base + index * 1000
        close = open_ + 500
        out += struct.pack("<I", day.year * 10000 + day.month * 100 + day.day)
        out += _price(open_ - previous) + _price(close - open_)
        out += _price(close - open_ + 1000) + _price(-1000)
        out += struct.pack("<IIHH", _VOL, _AMOUNT, 1, 2)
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
    """Answers index K-line packets from each symbol's sessions (oldest first)."""

    def __init__(self, history: dict[str, list[date] | Exception]):
        self.history = history
        self.asked: list[tuple[str, int]] = []
        self.connections = 0

    def connect(self):
        self.connections += 1
        return object()

    def send(self, _quotes, packet: bytes) -> bytes:
        fields = struct.unpack("<HIHHHH6sHHHHIIH", packet)
        market, code, start, count = fields[5], fields[6].decode(), fields[9], fields[10]
        symbol = f"{code}.{'SH' if market == 1 else 'SZ'}"
        self.asked.append((symbol, start))
        days = self.history.get(symbol, [])
        if isinstance(days, Exception):
            raise days
        stop = max(0, len(days) - start)
        return tdx.frame(bars_body(days[max(0, stop - count) : stop]))


@pytest.fixture
def server(monkeypatch):
    days = sessions(date(2026, 1, 1), date(2026, 11, 26))
    fake = Server({symbol: days for symbol in source.symbols()})
    monkeypatch.setattr(tdx, "send", fake.send)
    monkeypatch.setattr(
        "cnequity.adapters.tdx_protocol.client._connect_with_retry",
        lambda config=None: fake.connect(),
    )
    monkeypatch.setattr(
        "cnequity.adapters.tdx_protocol.session.close_quotes_client", lambda q: None
    )
    rotations: list[int] = []
    monkeypatch.setattr(
        "cnequity.adapters.tdx_protocol.client.reset_tdx_server_cache",
        lambda: rotations.append(1),
    )
    fake.rotations = rotations
    return fake


def test_page_request_names_symbol_offset_and_market():
    request = source.page_request("399006.SZ", 800)
    assert request.key == "index_bars:399006.SZ:800"
    assert request.url == "tdx://index_bars/0/399006?start=800"
    fields = struct.unpack("<HIHHHH6sHHHHIIH", request.body)
    assert (fields[5], fields[6], fields[7], fields[9], fields[10]) == (0, b"399006", 9, 800, 800)
    assert source.page_request("000001.SH", 0).body[12] == 1


def test_daily_window_reads_one_page_and_keeps_tdx_volume(server):
    frame = source.fetch_index_bars(date(2026, 11, 24), date(2026, 11, 26))
    assert frame.height == 3 * 8
    assert set(frame["symbol"]) == set(source.symbols())
    assert frame["frequency"].unique().to_list() == ["1d"]
    row = frame.filter(pl.col("symbol") == "000300.SH").sort("trade_date").row(-1, named=True)
    assert row["trade_date"] == date(2026, 11, 26)
    # The index unit is TDX's own: no lot-to-share conversion.
    assert row["volume"] == 10_000_000
    assert row["amount"] == float(2**33)
    assert row["close"] == row["open"] + 0.5
    assert sorted(server.asked) == sorted((symbol, 0) for symbol in source.symbols())


def test_a_window_deeper_than_a_page_walks_back_in_order(server, monkeypatch):
    monkeypatch.setattr(source, "PAGE_SIZE", 20)
    frame = source.fetch_index_bars(date(2026, 9, 1), date(2026, 11, 26))
    expected = sessions(date(2026, 9, 1), date(2026, 11, 26))
    one = frame.filter(pl.col("symbol") == "000001.SH")
    assert one["trade_date"].to_list() == expected
    offsets = [offset for symbol, offset in server.asked if symbol == "000001.SH"]
    assert offsets == [0, 20, 40, 60]


def test_a_backfill_seeks_its_window_and_checks_the_tip_again(server, monkeypatch):
    monkeypatch.setattr(source, "PAGE_SIZE", 10)
    start, end = date(2026, 2, 2), date(2026, 2, 13)
    frame = source.fetch_index_bars(start, end, backfill=True)
    one = frame.filter(pl.col("symbol") == "000905.SH")
    assert one["trade_date"].to_list() == sessions(start, end)
    offsets = [offset for symbol, offset in server.asked if symbol == "000905.SH"]
    sequential = (len(sessions(date(2026, 1, 1), date(2026, 11, 26))) - 23) // 10 + 1
    assert len(offsets) < sequential
    assert offsets.count(0) == 2


def test_a_failing_symbol_is_asked_again_on_another_server_then_left_out(server):
    server.history["000688.SH"] = ConnectionResetError("reset")
    frame = source.fetch_index_bars(date(2026, 11, 26), date(2026, 11, 26))
    assert set(frame["symbol"]) == set(source.symbols()) - {"000688.SH"}
    asked = [symbol for symbol, _ in server.asked]
    # Two attempts per round (a fresh connection the second time), three rounds.
    assert asked.count("000688.SH") == 2 * source.ROTATIONS
    assert asked.count("000300.SH") == 1
    assert len(server.rotations) == source.ROTATIONS


def test_an_empty_symbol_is_rotated_like_a_failed_one(server):
    server.history["000688.SH"] = []
    frame = source.fetch_index_bars(date(2026, 11, 26), date(2026, 11, 26))
    assert set(frame["symbol"]) == set(source.symbols()) - {"000688.SH"}
    assert [symbol for symbol, _ in server.asked].count("000688.SH") == source.ROTATIONS


def test_no_rows_at_all_raises(server):
    for symbol in source.symbols():
        server.history[symbol] = ConnectionRefusedError("down")
    with pytest.raises(TdxSourceError, match="index_bars"):
        source.fetch_index_bars(date(2026, 11, 26), date(2026, 11, 26))


def test_a_tip_that_moves_during_a_seek_fails_the_symbol(server, monkeypatch):
    monkeypatch.setattr(source, "PAGE_SIZE", 10)
    days = list(server.history["000016.SH"])
    first_asks = {"n": 0}
    send = server.send

    def moving(quotes, packet):
        fields = struct.unpack("<HIHHHH6sHHHHIIH", packet)
        if fields[6] == b"000016" and fields[9] == 0:
            first_asks["n"] += 1
            if first_asks["n"] % 2 == 0:
                server.history["000016.SH"] = days + [date(2026, 11, 27)]
            else:
                server.history["000016.SH"] = days
        return send(quotes, packet)

    monkeypatch.setattr(tdx, "send", moving)
    frame = source.fetch_index_bars(date(2026, 2, 2), date(2026, 2, 13), backfill=True)
    assert "000016.SH" not in set(frame["symbol"])
    assert len(server.rotations) == source.ROTATIONS


def test_replay_rebuilds_the_rows_from_saved_frames(server):
    live = source.fetch_index_bars(date(2026, 11, 20), date(2026, 11, 26))
    answers = {
        source.page_request(symbol, 0).key: [
            tdx.frame(bars_body(sessions(date(2026, 1, 1), date(2026, 11, 26))))
        ]
        for symbol in source.symbols()
    }
    replayed = source.replay(date(2026, 11, 20), date(2026, 11, 26), answers)
    assert replayed.equals(live)


def test_mock_rows_skip_the_network(server):
    frame = source.fetch_index_bars(date(2026, 11, 26), date(2026, 11, 26), allow_mock=True)
    assert set(frame["source"]) == {"mock"}
    assert server.asked == []


def test_answers_are_archived_when_configured(server, tmp_path):
    from cnequity.config import Config
    from cnequity.storage.raw_archive import RawPayloadArchive

    config = Config(data_root=tmp_path / "data")
    config.raw_archive_datasets = ["index_bars"]
    source.fetch_index_bars(date(2026, 11, 26), date(2026, 11, 26), config=config)
    kept = RawPayloadArchive(config.meta_root, enabled=True, datasets=["index_bars"])
    assert len(kept.sidecars("index_bars", "tdx_protocol")) == 8

    off = Config(data_root=tmp_path / "off")
    off.raw_archive_datasets = ["corporate_actions"]
    assert source.archive_for(off) is None
