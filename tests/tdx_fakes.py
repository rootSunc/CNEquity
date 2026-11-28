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
