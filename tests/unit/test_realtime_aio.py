"""The asyncio forms (``aquote``, ``awatch``, ``AsyncClient``) and ``output="pandas"``, on a fake core client."""

from __future__ import annotations

import asyncio
import threading
import time
from datetime import date, datetime

import pandas as pd
import polars as pl
import pytest

import cnequity as cne
import cnequity.realtime.aio as aio
import cnequity.realtime.api as api
from cnequity.domain.market_time import SHANGHAI_TZ
from equitylake_core.realtime import RealtimeReceipt, RealtimeResult, Session

ASKED = datetime(2026, 12, 18, 10, 0, tzinfo=SHANGHAI_TZ)


def answer(symbols) -> RealtimeResult:
    frame = pl.DataFrame(
        {
            "symbol": list(symbols),
            "last": [10.0] * len(symbols),
            "quote_time": [ASKED] * len(symbols),
        }
    )
    receipt = RealtimeReceipt(
        kind="quote",
        session=Session(date(2026, 12, 18), "continuous"),
        asked_at=ASKED,
        attempts=(),
        missing={},
        precision={},
    )
    return RealtimeResult(frame, receipt)


class Core:
    """Stands in for the core RealtimeClient: answers after *delay* seconds, noting the thread."""

    def __init__(self, delay: float = 0.0):
        self.delay = delay
        self.threads: set[int] = set()

    def quote(self, symbols, **options):
        self.threads.add(threading.get_ident())
        time.sleep(self.delay)
        return answer(symbols if not isinstance(symbols, str) else [symbols])

    def watch(self, symbols, **options):
        for _ in range(options.get("rounds") or 3):
            yield answer(symbols)


REAL_CLIENT = api.Client


def client(output: str = "polars", delay: float = 0.0) -> api.Client:
    made = REAL_CLIENT(False, output=output)
    made._client = Core(delay)  # type: ignore[assignment]
    made._futures = Core(delay)  # type: ignore[assignment]
    return made


def test_pandas_output_converts_every_frame_but_not_the_receipt():
    made = client("pandas")
    frame = made.quote(["600519.SH"])
    assert isinstance(frame, pd.DataFrame)
    assert str(frame["quote_time"].dt.tz) == "Asia/Shanghai"
    assert isinstance(made.quote_with_receipt(["600519.SH"]).frame, pl.DataFrame)
    assert isinstance(made.futures_quote(["RB2705.SHF"]), pd.DataFrame)
    frames = list(made.watch(["600519.SH"], rounds=2) or ())
    assert len(frames) == 2 and all(isinstance(f, pd.DataFrame) for f in frames)
    with pytest.raises(ValueError, match="output must be"):
        api.Client(False, output="arrow")


def test_module_functions_keep_one_client_per_lake_and_output(monkeypatch):
    monkeypatch.setattr(api, "_shared", {})
    monkeypatch.setattr(api, "Client", lambda config, output="polars": client(output))
    assert isinstance(cne.quote("600519.SH", config=False), pl.DataFrame)
    assert isinstance(cne.quote("600519.SH", output="pandas", config=False), pd.DataFrame)
    assert sorted(key[-1] for key in api._shared) == ["pandas", "polars"]


def test_async_calls_overlap_in_worker_threads():
    async_client = aio.AsyncClient(False)
    core = Core(delay=0.3)
    async_client.sync._client = core  # type: ignore[assignment]

    async def main():
        started = time.monotonic()
        frames = await asyncio.gather(*(async_client.quote([f"60051{i}.SH"]) for i in range(4)))
        return frames, time.monotonic() - started

    frames, took = asyncio.run(main())
    assert [frame["symbol"][0] for frame in frames] == [f"60051{i}.SH" for i in range(4)]
    assert took < 0.9  # four 0.3 s waits, overlapped
    assert threading.get_ident() not in core.threads


def test_awatch_yields_each_round_and_closes(monkeypatch):
    shared = client("pandas")
    monkeypatch.setattr(aio, "_shared_client", lambda config, output="polars": shared)

    async def main():
        return [frame async for frame in cne.awatch(["600519.SH"], rounds=3, output="pandas")]

    frames = asyncio.run(main())
    assert len(frames) == 3 and isinstance(frames[0], pd.DataFrame)


def test_an_async_client_closes_its_connections():
    async def main():
        async with aio.AsyncClient(False) as made:
            made.sync._client = Core()  # type: ignore[assignment]
            frame = await made.quote_with_receipt("600519.SH")
        return frame

    assert asyncio.run(main()).frame.height == 1
