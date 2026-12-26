"""Shared baostock session: login, per-symbol retry, periodic relogin.

Long sweeps drop sessions; retry each symbol with backoff and refresh every
``_RELOGIN_EVERY``. Failures are returned to the caller (no silent partial).
"""

from __future__ import annotations

import importlib
import logging
import signal
import socket
import threading
import time
from collections.abc import Callable
from contextlib import contextmanager, nullcontext
from datetime import date

from cnequity.domain.symbols import to_baostock_symbol  # noqa: F401 - re-exported
from cnequity.sources.baostock.access import hold_baostock_connection, record_blacklist
from cnequity.storage.raw_archive import RawArchiveError
from equitylake_core.http_policy import SourceCoolingDown
from equitylake_core.rate_limit import source_request

logger = logging.getLogger(__name__)

_MAX_RETRIES = 3
_BACKOFF_SECONDS = (1.0, 3.0, 8.0)
_RELOGIN_EVERY = 300
_LOGIN_RETRIES = 5
_LOGIN_BACKOFF_SECONDS = (2.0, 5.0, 10.0, 20.0, 30.0)
_DEFAULT_MIN_INTERVAL = 1.0
_DEFAULT_BATCH_SIZE = 20
# Published access rules (daily cap, one connection, blacklist freeze) live in
# ``access``. The batch rest below is extra pacing so a long sweep does not
# arrive at that cap in one burst.
_DEFAULT_BATCH_REST = 120.0
# Watchdog: baostock can trickle bytes forever at ~0 CPU; kill past this.
_PER_SYMBOL_DEADLINE_SECONDS = 45.0
# Bound blocked reads (dropped conn can leave ESTABLISHED forever).
_SOCKET_TIMEOUT_SECONDS = 30.0
_LOGIN_DEADLINE_SECONDS = 30.0
_LOGOUT_DEADLINE_SECONDS = 10.0


def check_result(result, *, config=None):
    """Stop every BaoStock path on the SDK's explicit IP-blacklist response.

    The free TCP API reports this in its result object, not an HTTP status.
    The freeze is the published one: strikes this calendar year times 6 hours.
    A repeated response during that freeze does not add another strike, and
    this call does not log in again to refresh an empty release time.
    """
    code = str(getattr(result, "error_code", "0") or "0").strip()
    message = str(getattr(result, "error_msg", "") or "")
    if code == "10001011" or "黑名单" in message or "blacklist" in message.lower():
        recorded = record_blacklist(config, message)
        hours = recorded["seconds"] / 3600
        release = (
            "响应里没有待释放时间，冷却结束前不再刷新"
            if not recorded["release_known"]
            else "按响应中的释放时间与公布冻结时长中较晚者等待"
        )
        raise SourceCoolingDown(
            "baostock: IP 已进入黑名单（10001011）。"
            f"本自然年第 {recorded['strikes']} 次，冻结 {hours:g} 小时，本次起不再请求。"
            f"{release}。"
        )
    return result


def _request_context(config, source: str = "baostock"):
    """Use the shared request boundary for real Config instances.

    A few downstream callers intentionally pass tiny config doubles exposing
    only ``rate_limit``. The session driver's legacy per-symbol pacing already
    covers those doubles; adding compatibility calls for login/logout/query
    would change their observable call counts without providing a shared
    ledger. Production ``Config`` always exposes ``source_request``.
    """
    if config is None or getattr(config, "source_request", None) is None:
        return nullcontext()
    return source_request(config, source)


class _FetchDeadline(TimeoutError):
    """Raised in the fetching thread when one vendor query exceeds its budget."""


class _AlarmDeadline(BaseException):
    """Internal cancellation that the SDK's broad Exception handlers cannot eat."""


def _fetch_with_deadline(fetch, deadline: float, on_deadline):
    """Run one vendor query with a hard deadline.

    A background thread can close a socket, but closing a descriptor from
    another thread does not reliably interrupt ``recv`` on macOS. The main
    ingestion path therefore uses ``SIGALRM`` so the blocked Python socket
    call is interrupted in the same thread.

    ``SIGALRM``/``setitimer`` is POSIX-only (absent on Windows) and can only
    be armed from the main thread, so both callers off the main thread and
    every caller on Windows fall through to running ``fetch`` in a daemon
    worker thread instead. That worker cannot be killed if it never returns,
    but the caller does not wait on it past ``deadline`` either way: it is a
    bound on the *caller's* wait, not on the query itself. ``on_deadline``
    still gets a chance to close the underlying connection so the orphaned
    worker fails fast rather than lingering, but nothing here depends on that
    succeeding for the deadline to hold.
    """
    use_alarm = (
        threading.current_thread() is threading.main_thread()
        and hasattr(signal, "setitimer")
        and hasattr(signal, "ITIMER_REAL")
    )
    if use_alarm:
        previous_handler = signal.getsignal(signal.SIGALRM)

        def _alarm_handler(_signum, _frame):
            on_deadline()
            raise _AlarmDeadline(f"vendor query exceeded {deadline:.1f}s deadline")

        signal.signal(signal.SIGALRM, _alarm_handler)
        signal.setitimer(signal.ITIMER_REAL, deadline)
        try:
            return fetch()
        except _AlarmDeadline as exc:
            raise _FetchDeadline(str(exc)) from None
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, previous_handler)

    outcome: dict = {}
    done = threading.Event()

    def _run():
        try:
            outcome["value"] = fetch()
        except Exception as exc:  # noqa: BLE001 — re-raised in the caller below
            outcome["error"] = exc
        finally:
            done.set()

    worker = threading.Thread(target=_run, daemon=True)
    worker.start()
    if not done.wait(deadline):
        on_deadline()
        raise _FetchDeadline(f"vendor query exceeded {deadline:.1f}s deadline")
    if "error" in outcome:
        raise outcome["error"]
    return outcome["value"]


def import_baostock():
    try:
        import baostock as bs  # noqa: PLC0415 — hard dep; lazy so import-time stays light
    except ImportError as exc:  # pragma: no cover
        raise RuntimeError(
            "baostock is not installed; historical backfill requires it. "
            "Reinstall with `pip install --force-reinstall cnequity` "
            "(or `uv sync` from a source checkout)."
        ) from exc
    return bs


class _SessionDeadline(RuntimeError):
    """A session operation exceeded its total budget, even if recv kept moving."""

    reason_code = "source_transient"


def _log_sdk_print(*args, **_kwargs) -> None:
    logger.debug("baostock: %s", " ".join(map(str, args)))


def _silence_sdk_prints() -> None:
    """Send what the SDK prints around login, logout and socket errors to the log.

    The SDK prints "login success!" / "logout success!" on stdout; a new user's
    `cne init` showed a column of them, and `--json` callers need stdout to be
    the report alone. The result object carries the outcome.

    This used to be ``redirect_stdout`` around each call, but ``sys.stdout`` is
    process-wide and the call can run in a worker thread (always on Windows)
    that outlives its deadline: until it returned, everything the process
    printed was swallowed with the banner. A ``print`` of the SDK modules' own
    needs no restore, so there is nothing to race.
    """
    try:
        # By name: the package's own `login` function hides its `login` subpackage,
        # so `import baostock.login.loginout as ...` finds the function and fails.
        modules = [
            importlib.import_module(name)
            for name in ("baostock.login.loginout", "baostock.util.socketutil")
        ]
    except ImportError:  # pragma: no cover — import_baostock reports this
        return
    for module in modules:
        vars(module)["print"] = _log_sdk_print


def _session_call(operation, *, config, label: str, deadline: float):
    _silence_sdk_prints()
    expired = False

    def expire():
        nonlocal expired
        expired = True
        _force_close_baostock_socket()

    def invoke():
        # Keep the lease in the worker until the actual vendor call returns.
        with _request_context(config):
            return operation()

    try:
        result = _fetch_with_deadline(invoke, deadline, expire)
    except _FetchDeadline as exc:
        raise _SessionDeadline(f"baostock {label} exceeded {deadline:.1f}s deadline") from exc
    # The vendor catches Exception around recv, including the alarm exception.
    # Closing the socket gets it out of recv, but a swallowed deadline must
    # still fail the session instead of looking like a successful login.
    if expired:
        raise _SessionDeadline(f"baostock {label} exceeded {deadline:.1f}s deadline")
    return result


def _login(bs, *, sleep=time.sleep, config=None) -> None:
    # Every path that logs in gets sockets that time out, not only the sweep
    # driver: a direct query on a half-dead connection otherwise waits in recv
    # forever (a daily run hung 22 hours in the instruments step).
    _install_socket_timeout()
    last_msg = "unknown"
    for attempt in range(_LOGIN_RETRIES):
        try:
            login = check_result(
                _session_call(
                    bs.login, config=config, label="login", deadline=_LOGIN_DEADLINE_SECONDS
                ),
                config=config,
            )
        except SourceCoolingDown:
            # The login call already reached the vendor. Do not retry it, and
            # do not send logout: both would be further requests on a blacklist
            # or a spent daily budget.
            _force_close_baostock_socket()
            raise
        except _SessionDeadline as exc:
            # A deadline is not a login result. The SDK keeps one process-global
            # socket, and the call that just died may still be sitting in recv
            # after a long history query was torn down. Drop it and try a new
            # connection; treating the first stall as fatal skips the retries
            # below and aborts the next batch.
            last_msg = str(exc)
            _force_close_baostock_socket()
            if attempt + 1 < _LOGIN_RETRIES:
                sleep(_LOGIN_BACKOFF_SECONDS[min(attempt, len(_LOGIN_BACKOFF_SECONDS) - 1)])
                continue
            raise
        if getattr(login, "error_code", None) == "0":
            return
        last_msg = getattr(login, "error_msg", "missing login response")
        if attempt + 1 < _LOGIN_RETRIES:
            sleep(_LOGIN_BACKOFF_SECONDS[min(attempt, len(_LOGIN_BACKOFF_SECONDS) - 1)])
    from cnequity.orchestrator.outcomes import SourceUnavailableError

    raise SourceUnavailableError(f"baostock login failed: {last_msg}")


def _logout(bs, *, config=None) -> None:
    _session_call(bs.logout, config=config, label="logout", deadline=_LOGOUT_DEADLINE_SECONDS)


def _finish_session(bs, *, config, blacklisted: bool) -> None:
    """Leave the vendor session without another request after a refusal.

    Logout is itself an API call. Sending it after a blacklist or a spent
    daily budget would touch the source again. Closing the local socket drops
    our side of the one allowed connection.
    """
    if blacklisted:
        _force_close_baostock_socket()
        return
    try:
        _logout(bs, config=config)
    except SourceCoolingDown:
        _force_close_baostock_socket()
        raise
    except Exception as exc:  # noqa: BLE001 — retain completed query results
        logger.warning("baostock logout failed: %s", exc)


def _relogin(bs, *, sleep=time.sleep, config=None) -> None:
    try:
        _logout(bs, config=config)
    except _SessionDeadline:
        # Do not establish another connection while an orphaned logout may
        # still own the vendor's process-global socket.
        raise
    except Exception:  # noqa: BLE001 - logout on a dead socket may raise; ignore
        pass
    _login(bs, sleep=sleep, config=config)


class _TimedSocketModule:
    """What baostock sees as ``socket``: every socket it opens times out.

    ``SocketUtil.connect`` opens its socket with no timeout, so a dead server
    hangs ``login``. This used to be covered by ``socket.setdefaulttimeout``
    around each sweep, saved and restored — but that default is process-wide,
    and two sweeps on different threads (the engine runs a DAG level's steps
    concurrently) restored each other's values in the wrong order. In 163 of
    200 rounds of four concurrent sweeps the 30-second default outlived them,
    applying to every socket the run opened afterwards; on macOS that broke
    the ``forkserver`` handshake outright. Scoping the timeout to baostock's
    own module needs no restore, so there is nothing to race.
    """

    def __init__(self, timeout: float) -> None:
        self._timeout = timeout

    def __getattr__(self, name: str):
        return getattr(socket, name)

    def socket(self, *args, **kwargs) -> socket.socket:
        sock = _TimedSocket(*args, **kwargs)
        sock.settimeout(self._timeout)
        return sock


class _TimedSocket(socket.socket):
    """A socket that remembers a failed read or write.

    The SDK's ``send_msg`` catches every exception, prints it and returns
    None, and ``ResultData.next`` reads None as "no more pages". A timeout in
    the middle of paging would end a query early and look like a complete
    result. The failure kept here lets :func:`raise_if_socket_failed` tell.
    """

    failure: OSError | None = None

    def recv(self, *args, **kwargs):
        try:
            return super().recv(*args, **kwargs)
        except OSError as exc:
            self.failure = exc
            raise

    def send(self, *args, **kwargs):
        try:
            return super().send(*args, **kwargs)
        except OSError as exc:
            self.failure = exc
            raise

    def sendall(self, *args, **kwargs):
        try:
            return super().sendall(*args, **kwargs)
        except OSError as exc:
            self.failure = exc
            raise


def _live_socket():
    try:
        import baostock.common.context as bctx  # noqa: PLC0415 — optional dep, lazy
    except ImportError:  # pragma: no cover
        return None
    return getattr(bctx, "default_socket", None)


def clear_socket_failure() -> None:
    """Forget an earlier failure before a query, so the check sees only its own."""
    sock = _live_socket()
    if sock is not None and getattr(sock, "failure", None) is not None:
        sock.failure = None


def raise_if_socket_failed() -> None:
    """Raise when the connection failed during the query the SDK just finished.

    The SDK swallows the error and reports a short result; this turns that
    back into a failure the caller retries instead of publishing.
    """
    sock = _live_socket()
    failure = getattr(sock, "failure", None)
    if sock is not None and failure is not None:
        sock.failure = None
        raise ConnectionError(f"baostock connection failed mid-query: {failure}") from failure


def _install_socket_timeout(timeout: float = _SOCKET_TIMEOUT_SECONDS) -> None:
    """Give sockets baostock opens a timeout, without touching anyone else's."""
    try:
        import baostock.util.socketutil as socketutil  # noqa: PLC0415 — optional dep, lazy
    except ImportError:  # pragma: no cover — import_baostock reports this
        return
    if not isinstance(socketutil.socket, _TimedSocketModule):
        socketutil.socket = _TimedSocketModule(timeout)


def _ensure_socket_timeout(timeout: float = _SOCKET_TIMEOUT_SECONDS) -> None:
    """Pin timeout on baostock's live socket (setdefaulttimeout is not enough).

    ``SocketUtil.connect`` creates the socket without ``settimeout``; on some
    platforms the module-global default is ignored once the fd is in a blocking
    ``recv`` loop waiting for baostock's ``<![CDATA[]]>`` terminator.
    """
    try:
        import baostock.common.context as bctx  # noqa: PLC0415 — optional dep, lazy

        sock = getattr(bctx, "default_socket", None)
        if sock is not None:
            sock.settimeout(timeout)
    except Exception:  # noqa: BLE001 — best-effort; never break the sweep
        pass


def _force_close_baostock_socket() -> None:
    """Interrupt baostock's live socket so a blocked/slowloris read raises at once.

    baostock keeps the connection as a module global. ``shutdown(SHUT_RDWR)`` —
    not ``close()`` — is what reliably wakes a ``recv`` blocked in another thread:
    ``close()`` only drops this thread's reference and the peer's read can keep
    hanging. Shut down then close; the next retry relogins onto a fresh socket.
    """
    try:
        import baostock.common.context as bctx  # noqa: PLC0415 — optional dep, lazy

        sock = getattr(bctx, "default_socket", None)
        if sock is None:
            return
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass  # already torn down / not connected
        try:
            sock.close()
        except OSError:
            pass
        # login() publishes whatever object connect() left here. Leaving a
        # closed socket in place makes the next attempt send on a dead fd
        # (Errno 9) instead of opening a new one.
        bctx.default_socket = None
    except Exception:  # noqa: BLE001 — best-effort interrupt; never raise from the timer
        pass


class _WireRecorder:
    """Tee baostock's socket so a caller can archive the exact response bytes.

    The SDK decodes every response to ``str`` inside ``send_msg`` and keeps
    only parsed fields on the result object, so an adapter that must archive
    exact wire bytes has nowhere to read them from.  Recording at the socket
    is the only place the real bytes still exist.  Each request clears the
    buffer, so what a query leaves behind is exactly the response the SDK
    read for it.
    """

    def __init__(self, sock) -> None:
        self._sock = sock
        self.received = bytearray()

    def send(self, data, *args, **kwargs):
        self.received.clear()
        return self._sock.send(data, *args, **kwargs)

    def sendall(self, data, *args, **kwargs):
        self.received.clear()
        return self._sock.sendall(data, *args, **kwargs)

    def recv(self, *args, **kwargs):
        chunk = self._sock.recv(*args, **kwargs)
        self.received += chunk
        return chunk

    def __getattr__(self, name):
        # settimeout/shutdown/close and anything else the session pins on the
        # live socket must reach the real one.
        return getattr(self._sock, name)


@contextmanager
def capture_wire(enabled: bool = True):
    """Yield a recorder of the bytes baostock reads for queries in this block.

    Yields ``None`` when there is nothing to record from — no baostock import,
    no live socket, or capture not asked for — which leaves the caller to
    decide whether a captureless query is publishable.
    """
    if not enabled:
        yield None
        return
    try:
        import baostock.common.context as bctx  # noqa: PLC0415 - optional dep, lazy
    except Exception:  # noqa: BLE001 - never break a sweep over a capture
        yield None
        return
    sock = getattr(bctx, "default_socket", None)
    if sock is None:
        yield None
        return
    recorder = _WireRecorder(sock)
    bctx.default_socket = recorder
    try:
        yield recorder
    finally:
        # A relogin inside the block installs a fresh socket; leave that one.
        if getattr(bctx, "default_socket", None) is recorder:
            bctx.default_socket = sock


def _pace_before_symbol(config, *, sleep=time.sleep) -> None:
    """Cross-process min_interval when Config is set; else local default sleep."""
    if config is not None:
        # ``source_request`` reserves both the QPS start and the in-flight
        # lease at each actual query. Keep the legacy call for lightweight
        # doubles, but do not reserve a second pacing slot for production.
        if getattr(config, "source_request", None) is not None:
            return
        config.rate_limit("baostock")
        return
    sleep(_DEFAULT_MIN_INTERVAL)


def _batch_rest(config, index: int, *, sleep=time.sleep) -> None:
    """Extra pause every N symbols so free APIs cool down between bursts."""
    batch = (
        int(getattr(config, "baostock_batch_size", _DEFAULT_BATCH_SIZE))
        if config is not None
        else _DEFAULT_BATCH_SIZE
    )
    rest = (
        float(getattr(config, "baostock_batch_rest_seconds", _DEFAULT_BATCH_REST))
        if config is not None
        else _DEFAULT_BATCH_REST
    )
    if batch <= 0 or rest <= 0:
        return
    # Rest after completing a batch (index is 0-based; rest when about to start next).
    if index > 0 and index % batch == 0:
        logger.info("baostock batch rest %.0fs after %d symbols", rest, index)
        sleep(rest)


def fetch_per_symbol(
    symbols: list[str],
    start: date,
    end: date,
    fetch_one: Callable[[object, str, date, date], list[dict] | None],
    *,
    bs=None,
    sleep=time.sleep,
    label: str = "baostock",
    deadline: float = _PER_SYMBOL_DEADLINE_SECONDS,
    on_deadline: Callable[[], None] = _force_close_baostock_socket,
    config=None,
    rest_after_batch: bool = False,
    request_managed: bool = False,
) -> tuple[list[dict], list[str]]:
    """Drive ``fetch_one(bs, symbol, start, end)`` over ``symbols`` with retry/relogin.

    ``fetch_one`` returns a list of row dicts, or ``None`` on a retryable query
    error (an ``error_code == '0'`` result with zero rows is a legitimate empty
    and must be returned as ``[]``). Returns ``(rows, failed_symbols)``. Fail-loud
    on login failure before any symbol. A later source refusal (daily cap,
    blacklist, or a second connection) keeps rows already fetched, returns the
    current symbol and the rest as failed, and does not log out — logout would
    be another API call. ``bs`` / ``sleep`` are injectable for offline tests.

    Pacing (anti-blacklist for free baostock):
    - ``config.rate_limit("baostock")`` before each symbol (cross-process), or
      ``_DEFAULT_MIN_INTERVAL`` when ``config`` is None;
    - batch rest every ``baostock_batch_size`` symbols.

    ``request_managed`` is used by the built-in adapters whose callback wraps
    each individual Baostock query itself. For an injected callback (the
    default), the driver places a source lease inside the deadline worker so a
    timed-out/orphaned query cannot release its slot before the vendor call
    actually returns.
    """
    if bs is None:
        bs = import_baostock()

    _install_socket_timeout()
    logged_in = False
    blacklisted = False
    rows: list[dict] = []
    failed: list[str] = []
    n_symbols = len(symbols)

    def _keep_partial(index: int, exc: BaseException) -> None:
        nonlocal blacklisted
        if blacklisted:
            return
        logger.warning(
            "%s stopped at %d/%d symbol=%s: %s; keeping %d fetched row(s)",
            label,
            index + 1,
            n_symbols,
            symbols[index],
            exc,
            len(rows),
        )
        blacklisted = True
        failed.extend(symbols[index:])

    with hold_baostock_connection(config):
        try:
            _login(bs, sleep=sleep, config=config)
            logged_in = True
            _ensure_socket_timeout()
            for i, symbol in enumerate(symbols):
                _batch_rest(config, i, sleep=sleep)
                _pace_before_symbol(config, sleep=sleep)
                if i and _RELOGIN_EVERY and i % _RELOGIN_EVERY == 0:
                    try:
                        _relogin(bs, sleep=sleep, config=config)
                        _ensure_socket_timeout()
                    except SourceCoolingDown as exc:
                        _keep_partial(i, exc)
                        break
                    except Exception as exc:  # noqa: BLE001 - any relogin failure
                        # Keep rows already collected so the caller can checkpoint;
                        # remaining symbols stay on the resume set.
                        logger.error(
                            "%s mid-sweep login failed at %d/%d: %s; returning partial",
                            label,
                            i + 1,
                            n_symbols,
                            exc,
                        )
                        failed.extend(symbols[i:])
                        break
                # Heartbeat every 10 symbols so multi-hour sweeps look alive on stdout.
                if i == 0 or (i + 1) % 10 == 0 or i + 1 == n_symbols:
                    logger.info(
                        "%s progress %d/%d symbol=%s ok_rows=%d failed=%d",
                        label,
                        i + 1,
                        n_symbols,
                        symbol,
                        len(rows),
                        len(failed),
                    )
                got: list[dict] | None = None
                abort_remaining = False
                for attempt in range(_MAX_RETRIES):
                    try:

                        def invoke(symbol: str = symbol):
                            clear_socket_failure()
                            if request_managed or config is None:
                                got = fetch_one(bs, symbol, start, end)
                            else:
                                with _request_context(config):
                                    got = fetch_one(bs, symbol, start, end)
                            raise_if_socket_failed()
                            return got

                        got = _fetch_with_deadline(
                            invoke,
                            deadline,
                            on_deadline,
                        )
                    except Exception as exc:  # noqa: BLE001 — stalled socket / broken pipe
                        if isinstance(exc, SourceCoolingDown):
                            _keep_partial(i, exc)
                            break
                        if isinstance(exc, RawArchiveError):
                            # A configured critical archive is a publish contract,
                            # not a transient vendor query failure. Retrying and
                            # converting it into a "failed symbol" would let a
                            # captureless repair look like a legitimate empty.
                            raise
                        # A socket timeout, dropped connection, or watchdog-closed
                        # socket raises here; treat it like a query error so the
                        # symbol is retried on a fresh login.
                        logger.warning("%s query error for %s: %s", label, symbol, exc)
                        got = None
                    if got is not None:
                        break
                    sleep(_BACKOFF_SECONDS[min(attempt, len(_BACKOFF_SECONDS) - 1)])
                    try:
                        _relogin(bs, sleep=sleep, config=config)
                        _ensure_socket_timeout()
                    except SourceCoolingDown as exc:
                        _keep_partial(i, exc)
                        break
                    except Exception as exc:  # noqa: BLE001 - keep the partial sweep
                        logger.error(
                            "%s login failed while retrying %s: %s; returning partial",
                            label,
                            symbol,
                            exc,
                        )
                        got = None
                        abort_remaining = True
                        break
                if blacklisted:
                    break
                if got is None:
                    logger.warning("%s failed for %s after retries", label, symbol)
                    failed.append(symbol)
                    if abort_remaining:
                        failed.extend(symbols[i + 1 :])
                        break
                else:
                    rows.extend(got)
        except SourceCoolingDown:
            blacklisted = True
            raise
        finally:
            if logged_in:
                _finish_session(bs, config=config, blacklisted=blacklisted)

    # Callers that split a long sweep into checkpoint-sized batches need the
    # same cooldown that the in-process loop applies before symbol N+1. Keep
    # the default off so short one-shot adapter calls do not sleep after their
    # final request.
    if rest_after_batch and config is not None and n_symbols and not blacklisted:
        batch = int(getattr(config, "baostock_batch_size", _DEFAULT_BATCH_SIZE))
        if batch > 0 and n_symbols % batch == 0:
            _batch_rest(config, n_symbols, sleep=sleep)

    return rows, failed
