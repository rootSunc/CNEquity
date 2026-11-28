"""A TDX server for tests: xdxr answers as the frames a real server sends."""

from __future__ import annotations

import struct

from cnequity.sources import tdx


def xdxr_body(market: int, code: str, records: list[dict]) -> bytes:
    """The body of an xdxr answer holding *records* (dividend and unit-split rows)."""
    out = bytearray(9) + struct.pack("<H", len(records))
    for record in records:
        out += struct.pack("<B6s", market, code.encode()) + b"\x00"
        stamp = record["year"] * 10000 + record["month"] * 100 + record["day"]
        category = record.get("category", 1)
        out += struct.pack("<IB", stamp, category)
        if category == 1:
            out += struct.pack(
                "<ffff",
                record.get("fenhong", 0.0),
                record.get("peigujia", 0.0),
                record.get("songzhuangu", 0.0),
                record.get("peigu", 0.0),
            )
        elif category in (11, 12):
            out += struct.pack("<IIfI", 0, 0, record.get("suogu", 0.0), 0)
        else:
            out += bytes(16)
    return bytes(out)


def dividend(year: int, month: int, day: int, fenhong: float = 10.0, **more) -> dict:
    return {"year": year, "month": month, "day": day, "category": 1, "fenhong": fenhong, **more}


class Server:
    """Answers xdxr packets from ``answers[symbol]`` (records, or an exception)."""

    def __init__(self, answers: dict | None = None):
        self.answers = dict(answers or {})
        self.asked: list[tuple[int, str]] = []
        self.connections = 0

    def connect(self):
        self.connections += 1
        return object()

    def send(self, _quotes, packet: bytes) -> bytes:
        market, raw = struct.unpack("<B6s", packet[-7:])
        code = raw.decode()
        self.asked.append((market, code))
        exch = {1: "SH", 0: "SZ", 2: "BJ"}[market]
        answer = self.answers.get(f"{code}.{exch}", [])
        if isinstance(answer, Exception):
            raise answer
        return tdx.frame(xdxr_body(market, code, answer))


def install(monkeypatch, answers: dict | None = None) -> Server:
    """Route every TDX packet to a :class:`Server` and return it."""
    server = Server(answers)
    monkeypatch.setattr(tdx, "send", server.send)
    monkeypatch.setattr(
        "cnequity.adapters.tdx_protocol.client._connect_with_retry",
        lambda config=None: server.connect(),
    )
    monkeypatch.setattr(
        "cnequity.adapters.tdx_protocol.session.close_quotes_client", lambda q: None
    )
    return server


def bars_args(packet: bytes) -> dict:
    """The arguments a K-line packet carries, as a fake client's ``bars()`` takes them."""
    fields = struct.unpack("<HIHHHH6sHHHHIIH", packet)
    return {
        "symbol": fields[6].decode(),
        "frequency": fields[7],
        "market": fields[5],
        "start": fields[9],
        "offset": fields[10],
    }


def _pickled_rows(_request, frame: bytes) -> list[dict]:
    import pickle

    return pickle.loads(frame)


def minute_walk(client, symbol, start, end, *, frequency="1m", **walk) -> list[dict]:
    """One symbol's minute bars, walked by the core source against a fake ``client.bars()``.

    The fake answers rows, not frames; they travel pickled and ``records`` reads
    them back, so the walk, its failures and the row mapping are what is tested.
    """
    import pickle
    from unittest.mock import patch

    import polars as pl

    from cnequity.datasets.minute_bars import source
    from equitylake_core.source import Fetcher, Policy, Response

    def transport(url, headers, timeout, body=None):
        try:
            rows = client.bars(**bars_args(body))
        except Exception as exc:  # noqa: BLE001 — a failed send, as the session reports it
            raise OSError(str(exc)) from exc
        return Response(200, pickle.dumps(list(rows or [])))

    minutes = source.MinuteBars("minute_bars", frequency, start, end, [symbol], **walk)
    fetcher = Fetcher({tdx.SOURCE: Policy(tdx.SOURCE, attempts=1, transport=transport)})
    with patch.object(source, "records", _pickled_rows):
        pages = minutes.answer(fetcher, minutes.plan(pl.DataFrame())[0])
        frames = [minutes.parse(page, body) for page, body in pages]
    rows = pl.concat(frames, how="diagonal_relaxed") if frames else pl.DataFrame()
    return source._finish(minutes, rows).to_dicts()


def install_minute_client(monkeypatch, factory) -> None:
    """Route every TDX connection to ``factory()`` and answer packets from its ``bars()``."""
    import pickle

    from cnequity.datasets.minute_bars import source

    monkeypatch.setattr(
        "cnequity.adapters.tdx_protocol.client._connect_with_retry",
        lambda config=None: factory(config),
    )
    monkeypatch.setattr(
        "cnequity.adapters.tdx_protocol.session.close_quotes_client", lambda q: None
    )
    monkeypatch.setattr(
        tdx, "send", lambda quotes, body: pickle.dumps(list(quotes.bars(**bars_args(body)) or []))
    )
    monkeypatch.setattr(source, "records", _pickled_rows)


def price(value: int) -> bytes:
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
