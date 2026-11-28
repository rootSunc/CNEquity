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


def _rows_of(answer) -> list[dict]:
    if answer is None:
        return []
    if hasattr(answer, "to_dicts"):
        return answer.to_dicts()
    return list(answer)


def daily_walk(
    client, symbol, start, end, *, backfill=False, on_page=None, metrics=None
) -> list[dict]:
    """One symbol's daily bars, walked by the core source against a fake ``client.bars()``.

    Rows travel pickled and ``records`` reads them back, as in :func:`minute_walk`.
    """
    import pickle
    from unittest.mock import patch

    import polars as pl

    from cnequity.datasets.daily_bars import tdx as daily
    from equitylake_core.source import Fetcher, Policy, Response

    def transport(url, headers, timeout, body=None):
        try:
            rows = _rows_of(client.bars(**bars_args(body)))
        except Exception as exc:  # noqa: BLE001 — a failed send, as the session reports it
            raise OSError(str(exc)) from exc
        return Response(200, pickle.dumps(rows))

    walk = daily.DailyBars(start, end, backfill=backfill, on_page=on_page, metrics=metrics)
    fetcher = Fetcher({tdx.SOURCE: Policy(tdx.SOURCE, attempts=1, transport=transport)})
    with patch.object(daily, "records", _pickled_rows):
        rows = daily._rows(walk, fetcher, symbol)
    if not rows:
        return []
    frame = pl.DataFrame(rows).unique(subset=["symbol", "trade_date"], keep="last")
    if metrics is not None:
        metrics["rows_read"] = int(metrics.get("rows_read", 0)) + frame.height
    return frame.sort("trade_date").to_dicts()


def install_minute_client(monkeypatch, factory) -> None:
    """Route every TDX connection to ``factory()`` and answer packets from its ``bars()``."""
    install_bars_client(monkeypatch, factory)


def install_bars_client(monkeypatch, factory) -> None:
    """Route every TDX connection to ``factory(config)``; answer K-line packets from its ``bars()``."""
    import pickle

    from cnequity.datasets.daily_bars import tdx as daily
    from cnequity.datasets.minute_bars import source

    monkeypatch.setattr(
        "cnequity.adapters.tdx_protocol.client._connect_with_retry",
        lambda config=None: factory(config),
    )
    monkeypatch.setattr(
        "cnequity.adapters.tdx_protocol.session.close_quotes_client", lambda q: None
    )
    monkeypatch.setattr(
        tdx, "send", lambda quotes, body: pickle.dumps(_rows_of(quotes.bars(**bars_args(body))))
    )
    monkeypatch.setattr(source, "records", _pickled_rows)
    monkeypatch.setattr(daily, "records", _pickled_rows)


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


def quote_pairs(packet: bytes) -> list[tuple[int, str]]:
    """The ``(market, code)`` pairs a batch-quotes packet names."""
    body = packet[22:]
    return [(body[i], body[i + 1 : i + 7].decode()) for i in range(0, len(body), 7)]


def install_quote_client(monkeypatch, client) -> None:
    """Answer batch-quotes packets from ``client.get_security_quotes(pairs)`` (rows, pickled)."""
    import pickle

    from cnequity.sources import tdx_quotes

    monkeypatch.setattr(
        "cnequity.adapters.tdx_protocol.client._connect_with_retry", lambda config=None: client
    )
    monkeypatch.setattr(
        "cnequity.adapters.tdx_protocol.session.close_quotes_client", lambda q: None
    )
    monkeypatch.setattr(
        tdx,
        "send",
        lambda quotes, body: pickle.dumps(
            list(quotes.get_security_quotes(quote_pairs(body)) or [])
        ),
    )
    monkeypatch.setattr(tdx_quotes, "records", _pickled_rows)


def quotes_body(quotes: list[dict]) -> bytes:
    """A batch-quotes answer body: each quote's price, previous close, OHLC, volume, amount."""
    out = bytearray(b"\xb1\xcb") + struct.pack("<H", len(quotes))
    for q in quotes:
        out += struct.pack("<B6sH", q["market"], q["code"].encode(), 0)
        price = q["price_raw"]
        for value in (
            price,
            q["last_close_raw"] - price,
            q["open_raw"] - price,
            q["high_raw"] - price,
            q["low_raw"] - price,
            0,  # server time
            0,
            q["vol"],
            0,  # current volume
        ):
            out += _varint(value)
        out += struct.pack("<I", q["amount_raw"])
        out += b"".join(_varint(0) for _ in range(4 + 20))
        out += b"\x00\x00"
        out += b"".join(_varint(0) for _ in range(4))
        out += struct.pack("<hH", 0, 0)
    return bytes(out)


def _varint(value: int) -> bytes:
    return price(value)
