import importlib.util
import os
import sys
import tempfile
import threading
import time
from pathlib import Path

import pytest

# Captured at import, before any test runs. `register_step` writes to a
# process-global registry, and `test_deps` registers throwaway steps to build a
# cycle. It does clean up, so the registry is not actually leaky — but an
# assertion about the *shipped* step count should not depend on that staying
# true, nor on a run being interrupted between the registration and its
# `finally`. Compare against this snapshot rather than the live registry.
import cnequity.steps  # noqa: E402, F401 — importing is what registers them
from cnequity.config import load_config
from cnequity.config.bootstrap import path_for_toml
from cnequity.orchestrator.registry import STEP_REGISTRY as _LIVE_STEP_REGISTRY  # noqa: E402

PRISTINE_STEP_NAMES = frozenset(_LIVE_STEP_REGISTRY)

# Before any test opens DuckDB. An xdist worker otherwise inherits the engine
# default, about 80% of RAM and one thread per core, and several of those
# running together are what the OS kills during pre-push.
_bounds_path = Path(__file__).parent / "_subprocess_guard" / "duckdb_bounds.py"
_bounds_spec = importlib.util.spec_from_file_location("_cne_duckdb_bounds", _bounds_path)
if _bounds_spec is None or _bounds_spec.loader is None:
    raise RuntimeError(f"cannot load {_bounds_path}")
_bounds = importlib.util.module_from_spec(_bounds_spec)
_bounds_spec.loader.exec_module(_bounds)
_bounds.install()


def _arm_subprocess_network_guard() -> None:
    """Put `tests/_subprocess_guard` on `PYTHONPATH` for every child process.

    The in-process fixture below cannot reach a `ProcessPoolExecutor` worker:
    the start method is `spawn` on Windows/macOS and `forkserver` on Linux 3.14+,
    so the child is a fresh interpreter that re-imports everything and inherits
    no patching. `sitecustomize` runs before any user code in that child, which
    is the one hook early enough to matter.

    Set here rather than in the fixture because a child inherits the
    environment as it was when it started, and pools outlive individual tests.
    """
    guard_dir = str(Path(__file__).parent / "_subprocess_guard")
    existing = os.environ.get("PYTHONPATH", "")
    parts = [p for p in existing.split(os.pathsep) if p]
    if guard_dir not in parts:
        os.environ["PYTHONPATH"] = os.pathsep.join([guard_dir, *parts])
    os.environ["CNE_TEST_NO_NETWORK"] = "1"
    # `cne init` tests must not hold the developer's machine awake.
    os.environ["CNE_ALLOW_SLEEP"] = "1"
    # A lake's job executor waits ten idle minutes before exiting; a test lake's
    # should not outlive its test by long.
    os.environ["CNE_EXECUTOR_IDLE_SECONDS"] = "3"
    # Commands run in-process without taking a turn in the lake's job queue;
    # the tests of that queue switch it back on.
    os.environ["CNE_RUN_DIRECT"] = "1"
    # The batch slot is one per user: parallel test workers would queue behind
    # each other, and behind the developer's own jobs.
    os.environ["EQUITYLAKE_BATCH_SLOT"] = "0"
    # A command must not look the network up, or wait for one, under test;
    # `test_network_outage.py` switches the wait back on.
    os.environ["CNE_OFFLINE_WAIT_SECONDS"] = "0"


_arm_subprocess_network_guard()

# Output a test asserts on must not depend on the machine's locale: a zh_CN
# developer box would otherwise render `用法：` where CI renders `Usage:`. Set
# for the whole process, so CLI subprocesses inherit it too; a test about
# language selection sets its own and calls `cnequity.i18n.reset()`.
os.environ["CNE_LANG"] = "en"

# A command without `--config` falls back to the per-user config, and `cne init`
# writes one there. Point that location at an empty directory for the whole
# process (subprocesses inherit it) so no test reads or writes the developer's
# real lake config, and drop a CNE_CONFIG the developer's shell may export.
_USER_CONFIG_HOME = tempfile.mkdtemp(prefix="cne-test-config-")
os.environ["XDG_CONFIG_HOME"] = _USER_CONFIG_HOME
os.environ["APPDATA"] = _USER_CONFIG_HOME
# The dashboard and the reference fingerprint keep caches in the user's cache
# directory; tests must never read or write the developer's.
os.environ["XDG_CACHE_HOME"] = tempfile.mkdtemp(prefix="cne-test-cache-")
os.environ.pop("CNE_CONFIG", None)
# Credentials in the developer's shell would outrank the config under test
# (environment first, see `config.loader._credential`).
for _credential_env in ("TUSHARE_TOKEN", "HITHINK_FINANCE_API_KEY"):
    os.environ.pop(_credential_env, None)


def pytest_configure(config):
    """Arm strict lease checks; keep Windows pool teardown from aborting the suite.

    A spawned worker that exits on Windows can inject ``CTRL_C_EVENT`` into
    the parent's console group. pytest then raises ``KeyboardInterrupt``
    mid-session — CI has seen this right after the rate-limiter process
    tests, with every earlier test already green. Ignoring the console
    signal is the usual workaround (CPython issue 33725).
    """
    from tests import lease_guard

    lease_guard.install()
    if sys.platform != "win32":
        return
    import ctypes

    ctypes.windll.kernel32.SetConsoleCtrlHandler(None, True)


def pytest_collection_modifyitems(config, items):
    """Narrow the suite for pre-push and for CI shards.

    ``CNE_SKIP_SLOW=1`` leaves out the tests in ``tests/slow_tests.txt``
    (``scripts/dev/slow_tests.py`` writes it); CI always runs them.

    ``CNE_TEST_SHARD=i/n`` keeps one shard's share, round-robin over
    collection order, so a slow module is spread across the shards instead of
    landing on one. Collection order is the same on every runner, so the
    shards together run every test exactly once.
    """
    if os.environ.get("CNE_SKIP_SLOW") == "1":
        listed = Path(__file__).with_name("slow_tests.txt")
        slow = {
            line.strip()
            for line in listed.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.startswith("#")
        }
        config.hook.pytest_deselected(items=[item for item in items if item.nodeid in slow])
        items[:] = [item for item in items if item.nodeid not in slow]
    spec = os.environ.get("CNE_TEST_SHARD")
    if not spec:
        return
    index, total = (int(part) for part in spec.split("/"))
    if not 1 <= index <= total:
        raise pytest.UsageError(f"CNE_TEST_SHARD={spec!r}: expected i/n with 1 <= i <= n")
    keep = [item for position, item in enumerate(items) if position % total == index - 1]
    config.hook.pytest_deselected(
        items=[item for position, item in enumerate(items) if position % total != index - 1]
    )
    items[:] = keep


@pytest.hookimpl(hookwrapper=True, trylast=True)
def pytest_sessionfinish(session, exitstatus):
    """Keep a green Windows suite from exiting 1 in multiprocessing atexit.

    After every test passed, CI still reported exit code 1: leftover
    ``ProcessPoolExecutor`` workers run atexit handlers that replace pytest's
    status. Wait for the terminal summary, then skip those handlers.
    """
    yield
    # Only the controlling process: an xdist worker that exits here never
    # reports back, and the controller counts it as crashed.
    if hasattr(session.config, "workerinput"):
        return
    if sys.platform == "win32" and os.environ.get("CI") == "true" and int(exitstatus or 0) == 0:
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(0)


@pytest.fixture(autouse=True)
def _no_outbound_network(request, monkeypatch):
    """Refuse an outbound connection from a test that never declared one.

    `-m 'not network'` only skips the tests that *say* they need the network.
    Nothing stopped one that reaches it by accident, and eight did: two asked
    baostock, four asked EastMoney, two asked a sentiment endpoint. Seven of
    them still passed — the adapter fell back when the connection failed — so
    the only symptom was time. `test_exchange_trading_status.py` took 19.2s
    against 0.09s with the socket closed, which is most of why a full run
    drifted between 129s and 169s and twice timed out.

    The eighth was worse: `test_a_window_spent_entirely_halted_...` passed only
    *because* the query succeeded, so its conclusion came partly from a live
    vendor. On a machine without that route it failed, and failed obscurely.

    Marked tests are let through — in their subprocesses too, by clearing the
    variable `sitecustomize` reads, or the marker would mean one thing in the
    test and the opposite in a pool worker it starts. Everything else fails at
    the connect, naming itself and the address, which turns "slow and
    occasionally red" into one obvious line.
    """
    if request.node.get_closest_marker("network"):
        previous = os.environ.pop("CNE_TEST_NO_NETWORK", None)
        try:
            yield
        finally:
            if previous is not None:
                os.environ["CNE_TEST_NO_NETWORK"] = previous
        return

    import socket

    # Whether the developer's machine is online must not decide a test.
    monkeypatch.setattr("cnequity.sources.network.offline", lambda: False)
    monkeypatch.setattr("cnequity.sources.network._has_route", lambda: True)

    connect = socket.socket.connect
    connect_ex = socket.socket.connect_ex
    local: set[int] = set()

    def _is_local(address) -> bool:
        # `cne serve` and `cne mcp` are exercised over a real loopback socket by
        # their own tests. Those are not the network this guards — nothing
        # outside the machine is reached — so they are let through by address.
        # AF_UNIX is the same class of traffic: Linux 3.14's forkserver talks
        # to `/tmp/pymp-*/sock-*`, which is a filesystem path rather than
        # `(host, port)`. Treating that path as a hostname made every
        # ProcessPoolExecutor test fail on the interpreter CI added to close
        # an untested-claim gap.
        if not isinstance(address, tuple):
            return True
        host = address[0]
        return isinstance(host, str) and (host in ("localhost", "::1") or host.startswith("127."))

    def _refuse(self, address, *, _real):
        if _is_local(address):
            local.add(self.fileno())
            return _real(self, address)
        raise AssertionError(
            f"{request.node.nodeid} opened an outbound connection to {address}. "
            "Stub the adapter, or mark the test `@pytest.mark.network`."
        )

    socket.socket.connect = lambda self, address: _refuse(self, address, _real=connect)
    socket.socket.connect_ex = lambda self, address: _refuse(self, address, _real=connect_ex)
    # Native libcurl does not call Python's socket.connect. Keep AkShare's
    # curl_cffi transport inside the same offline boundary as Python clients.
    try:
        from curl_cffi.requests import Session
    except ImportError:
        pass
    else:
        from urllib.parse import urlparse

        real_request = Session.request

        def guarded_request(self, method, url, *args, **kwargs):
            parsed = urlparse(url)
            if _is_local((parsed.hostname, parsed.port)):
                return real_request(self, method, url, *args, **kwargs)
            raise AssertionError(
                f"{request.node.nodeid} attempted native outbound HTTP; stub the adapter"
            )

        monkeypatch.setattr(Session, "request", guarded_request)
    try:
        yield
    finally:
        socket.socket.connect = connect
        socket.socket.connect_ex = connect_ex


@pytest.fixture(autouse=True)
def _no_retry_backoff(request, monkeypatch):
    """Skip the seconds a source waits before it is asked again.

    A failed TDX connect or fetch backed off for seconds, and request pacing
    spaced the attempts; nothing in the test depends on how long. The slowest
    unit tests spent nearly all of their 30 to 60 seconds there. The attempts
    themselves still happen. A test about backoff or pacing is marked
    `real_backoff`.
    """
    if request.node.get_closest_marker("real_backoff"):
        yield
        return
    from cnequity.datasets.instruments import tdx as instruments_tdx
    from cnequity.sources import exchange_boards
    from cnequity.sources.tdx_protocol import client as tdx_client
    from equitylake_core import rate_limit as core_rate_limit
    from equitylake_core import source as core_source

    monkeypatch.setattr(tdx_client, "_CONNECT_RETRY_BACKOFF_SEC", 0.0)
    monkeypatch.setattr(instruments_tdx, "_CONNECT_RETRY_BACKOFF_SEC", 0.0)
    monkeypatch.setattr(exchange_boards, "_sleep", lambda _seconds: None)
    init = core_source.Fetcher.__init__

    def without_backoff(self, *args, **kwargs):
        init(self, *args, **kwargs)
        if kwargs.get("sleep") is None and self._sleep is time.sleep:
            self._sleep = lambda _seconds: None

    monkeypatch.setattr(core_source.Fetcher, "__init__", without_backoff)
    # Request pacing between attempts: with the backoff gone, a source the test
    # never stubbed spent the same seconds here instead.
    monkeypatch.setattr(core_rate_limit.RateLimiter, "wait", lambda self: None)
    yield


@pytest.fixture(autouse=True)
def _plenty_of_disk_space(monkeypatch):
    """Tests see an ample disk, so [storage.free_space] never depends on the machine.

    Below warn_gb retention would keep one day, and below
    stop_gb every write would be refused, on a nearly full laptop or CI runner.
    tests/unit/test_free_space.py sets the free space it tests.
    """
    from collections import namedtuple

    from cnequity.storage import free_space

    usage = namedtuple("usage", "total used free")(10**13, 0, 10**13)
    monkeypatch.setattr(free_space, "_disk_usage", lambda _path: usage)


@pytest.fixture(autouse=True)
def _private_user_config_home(tmp_path_factory, monkeypatch):
    """A fresh per-user config directory for every test.

    The process-wide one above keeps collection-time code off the developer's
    real config; this one keeps a test that runs `cne init` or `config create`
    without `--config` from handing its config to every later test.
    """
    home = str(tmp_path_factory.mktemp("user-config"))
    monkeypatch.setenv("XDG_CONFIG_HOME", home)
    monkeypatch.setenv("APPDATA", home)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path_factory.mktemp("user-cache")))


@pytest.fixture(autouse=True)
def _no_real_timer_pin(monkeypatch):
    """Scheduling from this checkout would `uv tool install` its commit; tests keep this python."""
    import os
    import sys

    monkeypatch.setattr(
        "cnequity.ops.scheduler_backend.scheduled_python",
        lambda: os.path.abspath(sys.executable),
    )
    monkeypatch.setattr("cnequity.ops.scheduler_backend.check_install", lambda *_: None)


@pytest.fixture(autouse=True)
def _stop_test_executor():
    """Wait out an in-process executor before the next test starts.

    ``executor_in_thread`` leaves a daemon thread that keeps polling the
    previous lake's manifest until it has been idle. The next test can patch
    ``sqlite3.connect`` and count those polls as its own.
    """
    yield
    for thread in threading.enumerate():
        if thread.name == "test-executor":
            thread.join(timeout=5)
            if thread.is_alive():
                raise RuntimeError("in-process test executor did not stop")


@pytest.fixture(autouse=True)
def _no_leaked_heartbeat():
    """Stop any heartbeat thread a test started before the next test runs.

    `start_heartbeat` spawns a daemon thread, which in a CLI process dies with
    the process and in a pytest process lives for thousands of tests after the
    one that armed it. Any test that CliRunner-invokes `cne init`, `cne run
    daily`, `cne run events` or `cne backfill` starts one.

    That leaked thread broke an unrelated test: `test_retry_hardening` fakes
    `time.sleep` to capture its arguments, and because `module.time` is the
    shared `time` module, the fake applied process-wide. The heartbeat's
    throttle became a no-op and the thread spun, appending tens of millions of
    entries to that test's list. It only failed under CPU contention — the
    window had to span the thread's wake-up — so it flaked rather than failed.
    """
    from cnequity.progress import stop_heartbeat

    yield
    stop_heartbeat()


@pytest.fixture(autouse=True)
def _close_cached_catalog_reads():
    """Start every test without the catalogs an earlier test left open in the read caches.

    ``catalog_read`` and ``revision_records`` keep a few lake catalogs open
    (bounded, see ``equitylake_core.catalog_cache``); a test should not see
    records cached from another test's lake.
    """
    yield
    from cnequity.query import catalog_read
    from cnequity.storage import revision_records

    catalog_read.close_all()
    revision_records.forget()


@pytest.fixture(autouse=True)
def _baostock_starts_off(request, monkeypatch):
    """A test lake asks baostock only when the test's config switches it on.

    It is the last resort of several chains, so a test about something else
    reaches it whenever its fakes answer nothing, and then waits out the login
    retries against the blocked network. ``real_source_defaults`` keeps the
    shipped rule, under which a source nobody named is on.
    """
    if request.node.get_closest_marker("real_source_defaults"):
        return
    from cnequity.domain import source_routes

    monkeypatch.setattr(
        source_routes, "OPT_IN_SOURCES", source_routes.OPT_IN_SOURCES | {"baostock"}
    )


@pytest.fixture
def config(tmp_path):
    """Minimal offline config wiring a daily Wave over mock adapters."""
    cfg_path = tmp_path / "test.toml"
    cfg_path.write_text(
        f"""
[data]
root = "{path_for_toml(tmp_path / "data")}"

[orchestrator]
workers = 1
batch_size = 2

[tdx_protocol]
allow_mock = true

[[job.daily.waves]]
name = "reference"
parallel = true
steps = ["instruments", "trading_calendar"]

[[job.daily.waves]]
name = "bars"
parallel = false
steps = ["daily_bars", "compact", "derive_adj_factors", "audit"]

[job.init.phases]
names = ["phase1_reference"]
""",
        encoding="utf-8",
    )
    return load_config(cfg_path)


@pytest.fixture(autouse=True)
def _restore_logging_state():
    """Give every test the logging configuration the one before it found.

    CLI commands call ``basicConfig(force=True)`` and attach file handlers to
    the root logger. A test that did not undo that left a stderr handler
    behind, so a later CLI test saw an expected error's traceback in its
    output, but only when the two happened to run in that order.
    """
    import logging

    root = logging.getLogger()
    package = logging.getLogger("cnequity")
    saved = (list(root.handlers), root.level, package.level, logging.root.manager.disable)
    yield
    for handler in root.handlers[:]:
        if handler not in saved[0]:
            root.removeHandler(handler)
            try:
                handler.close()
            except Exception:  # noqa: BLE001 - a closed stream must not fail the suite
                pass
    root.handlers = saved[0]
    root.setLevel(saved[1])
    package.setLevel(saved[2])
    logging.disable(saved[3])


@pytest.fixture
def chinese_output(monkeypatch):
    """Render CLI output in Chinese, for tests that assert on Chinese wording.

    Messages are English in the code and Chinese in the catalog, so these tests
    also prove the catalog still says what the CLI used to say.
    """
    from cnequity import i18n

    monkeypatch.setenv(i18n.ENV_VAR, "zh_CN")
    i18n.reset()
    yield
    i18n.reset()
