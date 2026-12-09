from __future__ import annotations

import logging
import time
from concurrent.futures import FIRST_COMPLETED
from concurrent.futures import wait as _wait
from datetime import date, timedelta

import polars as pl

from cnequity.config import Config
from cnequity.domain.frames import with_columns_unless_blank
from cnequity.domain.schemas import MOCK_SOURCE
from cnequity.sources.tdx_protocol._wire.exceptions import TdxSessionRefused
from cnequity.sources.tdx_protocol.session import TDX_DISCOVERY_LOCK, close_quotes_client
from equitylake_core.lock import LockIOError, LockUnavailable
from equitylake_core.rate_limit import (
    source_request,
)

logger = logging.getLogger(__name__)


_close_quotes_client = close_quotes_client


class TdxSourceError(RuntimeError):
    """Raised when the TDX source cannot deliver real data.

    Fabricated data is only allowed behind an explicit `allow_mock=True`
    (config `[tdx_protocol].allow_mock`), which skips the network entirely —
    an upstream bestip scan can block indefinitely offline — and returns rows
    labeled `source="mock"` so audit can reject them.
    """

    reason_code = "source_unavailable"


class TdxNoDataError(TdxSourceError):
    """Hosts took the connection but none answered with bars.

    Not a network fault: the session has no market-data access, which is how a
    handshake the servers no longer honour shows (#72). ``refusal`` is the
    host's own words when its handshake reply said why.
    """

    def __init__(self, message: str, refusal: str | None = None):
        super().__init__(message)
        self.refusal = refusal


# A validated (host, port) reused across fetches in this process. An upstream
# bestip scan is slow (~75s) and intermittently selects a server that then
# fails the actual fetch. Worse, some bundled hosts are TCP-reachable but
# return zero rows for every symbol (dead data feed), so we validate a
# candidate by actually fetching a known bar before trusting it.
_TDX_SERVER_CACHE: tuple[str, int] | None = None
_TDX_TCP_TIMEOUT = 1.5
_TDX_PROBE_SYMBOL = "000001"  # SSE composite; market=1
# One daily_bars page (``datasets.daily_bars.tdx.PAGE_SIZE``); the composite
# has decades of history, so a healthy server always fills it.
_TDX_PROBE_BARS = 800
_TDX_MAX_CANDIDATES = 16
_TDX_PROBE_CONCURRENCY = 8  # parallel probes; first live responder wins
_TDX_FETCH_ATTEMPTS = 3  # server rotations before a bar fetch fails loud
# TDX exposes not-yet-listed stock/fund placeholders with a tiny positive
# ``pre_close`` sentinel (observed as 5.877471754111438e-39). The smallest
# valid price tick for the supported SH/SZ stock and ETF universe is 0.001.
_TDX_MIN_LISTED_PRE_CLOSE = 0.001


def reset_tdx_server_cache() -> None:
    """Forget the cached TDX server so the next client re-probes (on failure)."""
    global _TDX_SERVER_CACHE
    with TDX_DISCOVERY_LOCK:
        _TDX_SERVER_CACHE = None


def _reachable(host: str, port: int, timeout: float = _TDX_TCP_TIMEOUT) -> bool:
    import socket

    sock = socket.socket()
    sock.settimeout(timeout)
    try:
        sock.connect((host, int(port)))
        return True
    except OSError:
        return False
    finally:
        sock.close()


def _serves_data(host: str, port: int, timeout: int) -> bool:
    """A server passes only if it returns a real bar — filters dead feeds.

    Uses ``heartbeat=False`` so the throwaway probe leaves no lingering thread.
    """
    from cnequity.sources.tdx_protocol.quotes import Quotes

    client = None
    try:
        client = Quotes.factory(server=(host, int(port)), timeout=timeout, heartbeat=False)
        # A full page, not one bar: a server was seen answering one bar while
        # every 800-bar page came back as a count with no bars, so it passed
        # the probe and then failed every daily_bars symbol.
        rows = client.bars(_TDX_PROBE_SYMBOL, market=1, start=0, offset=_TDX_PROBE_BARS)
        return len(rows or []) == _TDX_PROBE_BARS
    except TdxSessionRefused:
        raise  # the host said why; `_pick_reachable_server` keeps its words
    except Exception:
        return False
    finally:
        if client is not None:
            client.close()


def _candidate_servers(config: Config | None) -> list[tuple[str, int]]:
    """Configured pool, then the verified hosts, then the shuffled remainder.

    Only the first ``_TDX_MAX_CANDIDATES`` entries are ever probed, and the
    bundled list is shuffled to spread load across it. A caller with no
    configured pool — which is exactly what ``cne init --profile demo`` writes — therefore had
    every probed slot filled by a random draw from the whole bundled list. On a
    network where only a handful of those hosts answer, that draw misses all of
    them often enough that the first command a new user runs simply fails,
    while the same machine reaches TDX fine through a configured pool.

    ``VERIFIED_HOSTS`` are the hosts observed to serve real data. Placing them
    ahead of the shuffle is what makes discovery reproducible; the shuffled
    remainder still spreads load over everything else.
    """
    import random

    from cnequity.sources.tdx_protocol.hosts import HQ_HOSTS, VERIFIED_HOSTS

    ordered: list[tuple[str, int]] = []
    if config is not None and config.tdx_host_pool:
        for entry in config.tdx_host_pool:
            host, _, port = entry.rpartition(":")
            if host and port.isdigit():
                ordered.append((host, int(port)))

    verified = [(host, int(port)) for host, port in VERIFIED_HOSTS]
    ordered.extend(verified)
    remainder = [
        (host, int(port)) for host, port in HQ_HOSTS if (host, int(port)) not in set(verified)
    ]
    random.shuffle(remainder)  # spread load across the rest of the fallback list
    ordered.extend(remainder)

    seen: set[tuple[str, int]] = set()
    out: list[tuple[str, int]] = []
    for hp in ordered:
        if hp not in seen:
            seen.add(hp)
            out.append(hp)
    return out


def _probe(host: str, port: int, timeout: int) -> str:
    """``"ok"``, ``"empty"`` (connected, no full page of bars) or ``"down"``."""
    if not _reachable(host, port):
        return "down"
    return "ok" if _serves_data(host, port, timeout) else "empty"


def _pick_reachable_server(
    config: Config | None = None, timeout: int = 10, *, settle_after: float | None = None
) -> tuple[str, int]:
    """Probe candidates in parallel; return the first that serves real data.

    Parallel probing means the first future to resolve true is effectively the
    lowest-latency live server, so selection is both fast and fastest-first.

    With *settle_after*, a scan that has seen hosts connect without data and
    no host with data by then stops there: a probe on a budget learns "empty"
    in seconds instead of waiting out every dead host (#76).
    """
    from concurrent.futures import ThreadPoolExecutor

    candidates = _candidate_servers(config)[:_TDX_MAX_CANDIDATES]
    if not candidates:
        raise TdxSourceError("no TDX candidate servers configured or bundled")

    def _probe_one(host: str, port: int) -> str:
        # Discovery is a real TDX wire request too.  Bound it with the same
        # source lease as ordinary pages so a concurrent DAG wave cannot probe
        # an unbounded number of hosts while workers are already in flight.
        from equitylake_core.rate_limit import source_request

        with source_request(config, "tdx_protocol"):
            return _probe(host, port, timeout)

    pool = ThreadPoolExecutor(max_workers=min(len(candidates), _TDX_PROBE_CONCURRENCY))
    futures = {pool.submit(_probe_one, h, p): (h, p) for h, p in candidates}
    deadline = None if settle_after is None else time.monotonic() + settle_after
    empty = 0
    refusal: str | None = None
    pending = set(futures)
    try:
        while pending:
            settled = deadline is not None and time.monotonic() >= deadline
            if settled and empty:
                break
            wait_for = None if deadline is None or settled else deadline - time.monotonic()
            done, pending = _wait(pending, timeout=wait_for, return_when=FIRST_COMPLETED)
            for fut in done:
                try:
                    outcome = fut.result()
                except TdxSessionRefused as exc:
                    outcome, refusal = "empty", str(exc)
                if outcome == "ok":
                    return futures[fut]
                empty += outcome == "empty"
    finally:
        # Not a `with` block: leaving one waits for every probe already
        # running, so the first live host (1.6s) was returned only when the
        # slowest dead one gave up (4s+). The stragglers finish on their own.
        pool.shutdown(wait=False, cancel_futures=True)
    if empty:
        said = f"; a host said: {refusal}" if refusal else ""
        raise TdxNoDataError(
            f"{empty} of {len(candidates)} TDX host(s) connected but returned no bars "
            f"(the session has no market-data access; the handshake may no longer be honoured){said}",
            refusal=refusal,
        )
    raise TdxSourceError(
        f"no TDX server responded with data (probed {len(candidates)} host(s); "
        "network down or all feeds degraded)"
    )


def discover_server(config: Config, *, settle_after: float) -> None:
    """Find and cache a host that serves bars, as the first fetch would.

    Discovery gives up after *settle_after* seconds once hosts have connected
    without data, raising :class:`TdxNoDataError`. A configured host is not
    discovered, so this does nothing for one.
    """
    global _TDX_SERVER_CACHE
    if (config.tdx_servers or "auto").strip().lower() != "auto":
        return
    with TDX_DISCOVERY_LOCK:
        if _TDX_SERVER_CACHE is None:
            _TDX_SERVER_CACHE = _pick_reachable_server(
                config, timeout=config.tdx_connect_timeout_sec, settle_after=settle_after
            )


def _quotes_client(config: Config | None = None):
    """Build a TDX client bound to a reachable, cached server.

    Isolated so tests can monkeypatch it.
    """
    global _TDX_SERVER_CACHE
    from cnequity.sources.tdx_protocol.quotes import Quotes

    timeout = config.tdx_connect_timeout_sec if config else 10
    servers = (config.tdx_servers if config else "auto").strip()
    kwargs: dict[str, object] = {
        "multithread": True,
        "heartbeat": True,
        "timeout": timeout,
    }
    if servers.lower() == "auto":
        # Discovery can be expensive and publication of the process-local
        # cache must be atomic.  Keep this narrow critical section around the
        # discovery/cache operation only; the returned client owns an
        # independent socket and all subsequent requests run concurrently.
        with TDX_DISCOVERY_LOCK:
            if _TDX_SERVER_CACHE is None:
                _TDX_SERVER_CACHE = _pick_reachable_server(config, timeout=timeout)
            server = _TDX_SERVER_CACHE
        kwargs["server"] = server
    else:
        host, sep, port = servers.partition(":")
        if not sep:
            raise TdxSourceError(
                f"invalid [tdx_protocol].servers {servers!r}; use 'auto' or host:port"
            )
        kwargs["server"] = (host.strip(), int(port.strip()))
    # ``Quotes.factory`` performs the TCP connect and the initial protocol
    # setup packets. Keep that handshake inside the same source budget as
    # ordinary pages; later page calls use the pickle-friendly spec below.
    with source_request(config, "tdx_protocol"):
        return Quotes.factory(**kwargs)


# A cold TCP handshake to a TDX host occasionally times out under sustained
# load rather than failing outright — measured on a full-market intraday
# seed (7,747 symbols, 50-per-batch), which reconnects on every batch and hit
# a `socket.recv` timeout during setup after ~44 minutes and ~600 prior
# reconnects. One retry, against a re-probed server, clears this without
# escalating all the way to a failed batch.
_CONNECT_RETRY_ATTEMPTS = 2
_CONNECT_RETRY_BACKOFF_SEC = 2.0


def _connect_with_retry(config: Config | None = None):
    """``_quotes_client``, retrying once (with a fresh server) on failure."""
    last_exc: Exception | None = None
    for attempt in range(_CONNECT_RETRY_ATTEMPTS):
        try:
            return _quotes_client(config)
        except (LockIOError, LockUnavailable):
            raise
        except Exception as exc:  # noqa: BLE001 — retried, then re-raised as-is
            last_exc = exc
            if attempt + 1 < _CONNECT_RETRY_ATTEMPTS:
                # The cached server just failed us; re-probe rather than
                # retrying the same one straight into the same timeout.
                reset_tdx_server_cache()
                time.sleep(_CONNECT_RETRY_BACKOFF_SEC)
    assert last_exc is not None
    raise last_exc


def _mark_mock(df: pl.DataFrame) -> pl.DataFrame:
    # An empty symbol list makes a column-less frame, which would otherwise
    # gain one fabricated row labelled `source="mock"`.
    return with_columns_unless_blank(df, pl.lit(MOCK_SOURCE).alias("source"))


def _mock_bars(symbols: list[str], start: date, end: date) -> pl.DataFrame:
    rows = []
    d = start
    while d <= end:
        if d.weekday() < 5:
            for i, sym in enumerate(symbols):
                base = 10.0 + i
                rows.append(
                    {
                        "symbol": sym,
                        "trade_date": d,
                        "open": base,
                        "high": base + 1,
                        "low": base - 0.5,
                        "close": base + 0.2,
                        "volume": 1_000_000,
                        "amount": base * 1_000_000,
                    }
                )
        d += timedelta(days=1)
    return _mark_mock(pl.DataFrame(rows))


def _fail_or_mock(
    dataset: str,
    reason: str,
    allow_mock: bool,
    mock_df: pl.DataFrame,
    cause: BaseException | None = None,
) -> pl.DataFrame:
    if not allow_mock:
        # No `allow_mock` hint here. This message reaches operators in a real
        # daily run, where the answer to "TDX timed out" is to check the source
        # — never to switch on fabricated rows and write them to a lake whose
        # whole premise is that every row is traceable to a source.
        raise TdxSourceError(
            f"{dataset}: {reason} (check the source with `cne sources probe --only tdx_protocol`)"
        ) from cause
    logger.warning("%s: %s; returning mock rows labeled source=%s", dataset, reason, MOCK_SOURCE)
    return mock_df


_MOCK_SHORT_CIRCUIT = "allow_mock enabled; skipping network fetch"


# Fetch-side shape (pre-provenance), so an all-failed batch still returns a
# frame the writer can validate instead of a schema-less empty one.
