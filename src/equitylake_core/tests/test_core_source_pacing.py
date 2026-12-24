"""Pacing shared across processes: one lane per source for every fetcher on one directory.

Marked ``real_backoff``: the suite otherwise turns the shared limiter's wait into a no-op.
"""

from __future__ import annotations

import json
import multiprocessing
import time

import pytest

from equitylake_core.source import Fetcher, FetchError, Policy, Request, Response

INTERVAL = 0.4


def _ask(pacing, log, worker: int) -> None:
    def transport(url, headers, timeout):
        with open(log, "a") as handle:
            handle.write(f"{time.time()}\n")
        return Response(200, b"ok")

    fetcher = Fetcher(
        {"vendor": Policy("vendor", min_interval=INTERVAL)},
        transport=transport,
        pacing=pacing,
    )
    for n in range(5):
        fetcher.fetch(Request("vendor", f"{worker}/{n}", "https://vendor.test/"))


def _starts(tmp_path, pacing) -> list[float]:
    log = tmp_path / "starts.log"
    context = multiprocessing.get_context("spawn")
    workers = [context.Process(target=_ask, args=(pacing, log, n)) for n in range(2)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(60)
        assert worker.exitcode == 0
    return sorted(float(line) for line in log.read_text().split())


def _closest(starts: list[float]) -> float:
    return min(b - a for a, b in zip(starts, starts[1:], strict=False))


def _never_ahead(starts: list[float], began: float, interval: float) -> bool:
    """Whether the k-th start came no sooner than k intervals after *began*.

    The lane books its first slot after *began* and each next one an interval
    later; a start never runs before its slot. A thread or process that wakes
    late only moves its own start later, so this holds on any loaded machine,
    while a lane that stops pacing fails it at once. Measuring from the first
    observed start instead fails whenever that first start runs late.
    """
    return all(at >= began + k * interval for k, at in enumerate(sorted(starts)))


@pytest.mark.real_backoff
def test_two_processes_on_one_pacing_directory_share_the_interval(tmp_path):
    began = time.time()
    starts = _starts(tmp_path, tmp_path / "pacing")
    assert len(starts) == 10
    assert _never_ahead(starts, began, INTERVAL)


@pytest.mark.real_backoff
def test_without_a_pacing_directory_each_process_paces_alone(tmp_path):
    # The case the shared directory is for: two backfills each keep their own
    # interval and together ask twice as often (a vendor answers 429).
    assert _closest(_starts(tmp_path, None)) < INTERVAL / 2


@pytest.mark.real_backoff
def test_a_429_holds_the_lane_back_for_every_fetcher(tmp_path):
    pacing = tmp_path / "pacing"
    fetcher = Fetcher(
        {"vendor": Policy("vendor", attempts=1)},
        transport=lambda url, headers, timeout: Response(429, b"slow down"),
        pacing=pacing,
    )
    with pytest.raises(FetchError, match="HTTP 429"):
        fetcher.fetch(Request("vendor", "k", "https://vendor.test/"))
    state = json.loads((pacing / "vendor.json").read_text())
    assert state["next_allowed_at"] >= time.time() + 1.5


@pytest.mark.real_backoff
def test_threads_of_one_fetcher_keep_the_shared_interval(tmp_path):
    starts: list[float] = []

    def transport(url, headers, timeout):
        starts.append(time.time())
        return Response(200, b"ok")

    fetcher = Fetcher(
        {"vendor": Policy("vendor", min_interval=0.2, concurrency=3)},
        transport=transport,
        pacing=tmp_path / "pacing",
    )
    requests = [Request("vendor", str(n), "https://vendor.test/") for n in range(6)]
    began = time.time()
    assert fetcher.fetch_all(requests) == [b"ok"] * 6
    assert _never_ahead(starts, began, 0.2)
