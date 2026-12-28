"""Corroboration for settled Beijing sessions, never a public tick feed.

The wire reports snapshots, not individual prints. Even a matching pair of
servers cannot establish the absence of an intra-snapshot extreme.
"""

from __future__ import annotations

import logging
from contextlib import ExitStack
from dataclasses import dataclass, replace
from datetime import date

from cnequity.config import Config
from cnequity.datasets.trade_ticks.tdx import SessionPages
from cnequity.datasets.trade_ticks.tdx_records import MAX_SESSION_PAGES
from cnequity.sources import tdx
from cnequity.sources.tdx_protocol.quotes import MAX_TICK_PAGE
from equitylake_core.source import Fetcher

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Evidence:
    hosts: tuple[str, str]
    # Minutes from midnight, integer fen, whole lots.
    prints: tuple[tuple[int, int, int], ...]


def _walk(pages: SessionPages, symbol: str, day: date) -> list[dict]:
    result: list[dict] = []
    for _ in range(MAX_SESSION_PAGES):
        chunk = pages.ticks_history(
            symbol[:6], day, market=2, start=len(result), offset=MAX_TICK_PAGE
        )
        result = list(chunk) + result
        if len(chunk) < MAX_TICK_PAGE:
            return result
    return []


def agree(left: list[dict], right: list[dict], hosts: tuple[str, str]) -> Evidence | None:
    if not left or left != right or hosts[0].split(":")[0] == hosts[1].split(":")[0]:
        return None
    stamps = []
    for row in left:
        hour, minute, price, lots = (row.get(k) for k in ("hour", "minute", "price_raw", "vol"))
        if (
            any(type(n) is not int for n in (hour, minute, price, lots))
            or not 0 <= minute < 60
            or price <= 0
            or lots < 0
        ):
            return None
        clock = 60 * hour + minute
        if clock == 565 or 570 <= clock <= 690 or 780 <= clock <= 900:
            if stamps and clock < stamps[-1][0]:
                return None
            stamps.append((clock, price, lots))
        elif not (555 <= clock < 565 or 905 <= clock <= 930):
            return None
    if not stamps:
        return None
    return Evidence(hosts, tuple(stamps))


class BeijingSnapshots(ExitStack):
    """Lazy, bounded and paced. A failed or conflicting pair leaves the bar alone."""

    def __init__(self, config: Config, limit: int):
        super().__init__()
        self.config = config
        self.left = limit
        self.requests = 0
        self.pages: dict[str, SessionPages] = {}
        self.failed: set[str] = set()

    def _read(self, host: str, symbol: str, day: date) -> list[dict]:
        if host not in self.pages:
            session = self.enter_context(tdx.Session(replace(self.config, tdx_servers=host)))
            session.open()
            self.pages[host] = SessionPages(Fetcher({tdx.SOURCE: session.policy(concurrency=1)}))
        return _walk(self.pages[host], symbol, day)

    def __call__(self, symbol: str, day: date) -> Evidence | None:
        from cnequity.sources.tdx_protocol.hosts import VERIFIED_HOSTS

        if not symbol.endswith(".BJ") or self.left <= 0:
            return None
        self.left -= 1
        self.requests += 1
        servers = self.config.tdx_servers
        hosts = list(self.config.tdx_host_pool or [])
        if servers and servers.lower() != "auto":
            hosts.insert(0, servers)
        elif not hosts:
            hosts = [f"{h}:{p}" for h, p in VERIFIED_HOSTS]
        first = None
        for host in dict.fromkeys(hosts):
            if host in self.failed or (first and host.split(":")[0] == first[0].split(":")[0]):
                continue
            try:
                rows = self._read(host, symbol, day)
            except Exception as exc:  # noqa: BLE001 — optional evidence is fail-closed
                logger.warning("Minute verification unavailable for %s on %s: %s", symbol, day, exc)
                self.failed.add(host)
                continue
            if not rows:
                continue
            if first:
                return agree(first[1], rows, (first[0], host))
            first = (host, rows)
        return None
