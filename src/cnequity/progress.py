"""Liveness for work that is slow and quiet.

The pipeline logs what it has finished, not what it is doing, so a step that
fetches for twenty minutes says its first word when it is already over. From
the terminal that is indistinguishable from a hang, and a run that looks hung
gets killed — which is how `cne init` loses the hours it had already banked.

Three deliberately dumb pieces: a reporter for a sweep that walks one item at a
time, a registry of the steps running right now, and a thread that names them
whenever the log has gone quiet for too long. The heartbeat speaks only while
something is actually running; an idle process has nothing to reassure anyone
about.
"""

from __future__ import annotations

import faulthandler
import itertools
import logging
import os
import signal
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress

from cnequity.i18n import N_, NP_, Message

logger = logging.getLogger(__name__)

HEARTBEAT_INTERVAL_SECONDS = 30
_POLL_SECONDS = 5.0


def hms(seconds: float) -> str:
    """Compact duration. A backfill runs for hours; `7245.3s` is not readable."""
    total = int(seconds)
    if total >= 3600:
        return f"{total // 3600}h{(total % 3600) // 60:02d}m"
    if total >= 60:
        return f"{total // 60}m{total % 60:02d}s"
    return f"{total}s"


# The units sweeps count in, for the terminal's translation of progress lines.
# A unit not listed here is shown as the caller wrote it.
PROGRESS_UNITS = (
    NP_("progress unit", "symbols"),
    NP_("progress unit", "windows"),
    NP_("progress unit", "datasets"),
    NP_("progress unit", "boards"),
    NP_("progress unit", "files"),
)


def sweep_progress(
    log: logging.Logger,
    label: str,
    total: int,
    *,
    every: int = 100,
    unit: str = "symbols",
) -> Callable[[int], None]:
    """Report a long per-item sweep: the first report, every *every*, and the last.

    Whole-market sweeps that walk one symbol at a time — statements, share
    structure, adjustment factors — printed nothing at all between the line
    saying the step began and the line saying it ended, which on a full init is
    a long time to look stopped. This is the shape the TDX xdxr sweep already
    used, factored out so the rest can have it for one call.

    The first report carries no estimate: one item in, the elapsed time is
    still mostly whatever setup ran before the loop, and with a worker pool the
    first items all land together. By the hundredth that has washed out.
    """
    started_at = time.monotonic()
    last = 0

    def report(done: int) -> None:
        # Crossing a multiple of *every*, not landing on one: a sweep that
        # advances a chunk at a time would otherwise report only if its chunk
        # size happened to divide it.
        nonlocal last
        if total <= 0 or done <= last:
            return
        first = last == 0
        due = first or done >= total or done // every > last // every
        last = done
        if not due:
            return
        elapsed = time.monotonic() - started_at
        eta = ""
        if not first:
            eta = Message(N_(" · ~%s left"), hms((elapsed / done) * (total - done)))
        log.info(
            N_("%s %d/%d %s · %s elapsed%s"),
            label,
            done,
            total,
            Message.word("progress unit", unit),
            hms(elapsed),
            eta,
        )

    return report


def stage_progress(log: logging.Logger, label: str, total: int) -> Callable[..., None]:
    """Report a step that is a short chain of slow calls, one line per call.

    `instruments` is that shape: the TDX security list, the Beijing board,
    listing dates from the exchanges, Baostock and EastMoney, the delisted
    directory. None of them is a per-item sweep, and the step printed nothing
    for 234s on a full-market init. Naming each call as it starts also says
    which source a long gap belongs to.
    """
    started_at = time.monotonic()
    done = 0

    def enter(stage: str, *, held: int | None = None) -> None:
        nonlocal done
        done += 1
        tail = Message(N_(" · %s so far"), held) if held is not None else ""
        log.info(
            N_("%s %d/%d %s · %s elapsed%s"),
            label,
            done,
            total,
            Message(stage),
            hms(time.monotonic() - started_at),
            tail,
        )

    return enter


_lock = threading.Lock()
# Token-keyed, not name-keyed: a wave can run the same step twice (a retry
# alongside the original), and a name key would let the second scope's exit
# erase the first one's entry.
_active: dict[int, tuple[str, float]] = {}
_tokens = itertools.count(1)
_last_record = time.monotonic()
_heartbeat: threading.Thread | None = None
_heartbeat_interval: float | None = None
# The thread waits on its own event instead of sleeping, which makes it both
# stoppable and immune to a patched `time.sleep`: a test that fakes sleep to
# capture its arguments would otherwise turn this loop into a full-speed spin,
# and the millions of calls it makes land in that test's capture list. The
# event is per-thread and passed in, so a stop can never signal a generation
# other than the one it took.
_stop: threading.Event | None = None


#: The step running on each thread, innermost last, for lock holder notes:
#: ``_active`` says what runs in the process, not which thread took a lock.
_thread_steps = threading.local()


@contextmanager
def step_scope(name: str) -> Iterator[None]:
    """Count *name* as running for as long as the block runs."""
    token = next(_tokens)
    with _lock:
        _active[token] = (name, time.monotonic())
    stack = getattr(_thread_steps, "stack", None)
    if stack is None:
        stack = _thread_steps.stack = []
    stack.append(name)
    try:
        yield
    finally:
        stack.pop()
        with _lock:
            _active.pop(token, None)


def current_step() -> str | None:
    """The step running on the calling thread, if any."""
    stack = getattr(_thread_steps, "stack", None)
    return stack[-1] if stack else None


_details: dict[int, Callable[[], object]] = {}
_stack_dumps = False
_hinted = False


#: How often the Windows watcher looks for its trigger file.
_TRIGGER_POLL_SECONDS = 2.0
_trigger_watch: threading.Thread | None = None


def stack_trigger_path(pid: int | None = None) -> str:
    """The file whose creation makes process *pid* dump its stacks (Windows)."""
    import tempfile

    return os.path.join(tempfile.gettempdir(), f"cne-stack-{pid or os.getpid()}")


def dump_if_triggered(path: str, file=None) -> bool:
    """Write every thread's stack to *file* (stderr) if *path* exists, and remove it."""
    try:
        os.remove(path)
    except OSError:
        return False
    _dump_stacks(file or sys.stderr)
    return True


def _dump_stacks(file) -> None:
    """Write every thread's stack to *file*, from a thread that holds the interpreter lock.

    Holding it keeps the other threads' frames still while they are read. The
    C signal handler ``faulthandler.register`` installs reads them while they
    run, and crashed every busy run it was tried on (Python 3.12, 2026-12-25).
    """
    with suppress(OSError, ValueError, RuntimeError):
        faulthandler.dump_traceback(file=file, all_threads=True)


def _watch_stack_trigger(path: str) -> None:
    # An event, not time.sleep: a test that replaces time.sleep would turn
    # this loop into a spin, and every call would land in that test's list.
    # The heartbeat waits the same way.
    pause = threading.Event()
    while not pause.wait(_TRIGGER_POLL_SECONDS):
        dump_if_triggered(path)


#: The process whose SIGUSR1 already reaches a watcher: a fork inherits the
#: handler but not the thread.
_signal_watch_pid: int | None = None


def _watch_stack_signal(reader: int, signum: int) -> None:
    while data := os.read(reader, 1024):
        if signum in data:
            _dump_stacks(sys.stderr)


def _dump_on_signal(signum: int) -> None:
    """Wake a thread that dumps the stacks whenever *signum* arrives.

    A Python signal handler waits for the main thread to leave C code, which a
    stuck one may never do. The wakeup descriptor is written the moment the
    signal arrives, whatever the main thread is doing.
    """
    global _signal_watch_pid
    if _signal_watch_pid == os.getpid():
        return
    reader, writer = os.pipe()
    os.set_blocking(writer, False)

    def handler(_signum: int, _frame: object) -> None:
        # An event loop (`cne serve`) puts its own descriptor in place of
        # this one; leave it there and pass the request on by hand.
        current = signal.set_wakeup_fd(writer, warn_on_full_buffer=False)
        if current != writer:
            signal.set_wakeup_fd(current)
            with suppress(BlockingIOError):
                os.write(writer, bytes([signum]))

    signal.signal(signum, handler)
    signal.set_wakeup_fd(writer, warn_on_full_buffer=False)
    threading.Thread(
        target=_watch_stack_signal, args=(reader, signum), name="cne-stack-signal", daemon=True
    ).start()
    _signal_watch_pid = os.getpid()


def enable_stack_dumps() -> bool:
    """Make ``kill -USR1 <pid>`` write every thread's stack to stderr.

    #56 asked how to see where a quiet run was stuck, and the only answer was
    to install py-spy on the server first. The interpreter can already do it
    (:func:`_dump_stacks`), from a daemon thread, so it answers while the main
    thread is blocked. Pool workers call this too, so a worker's own stack is
    one ``kill`` away.

    Windows has no SIGUSR1: the daemon thread there watches for the file
    :func:`stack_trigger_path` names. Either way a thread stuck inside C code
    that holds the interpreter lock delays the dump. Off when stderr has no
    file descriptor, and outside the main thread, which alone may set a signal
    handler. Returns whether dumps are on.
    """
    global _stack_dumps, _trigger_watch
    try:
        sys.stderr.fileno()
    except (AttributeError, OSError, ValueError):
        return False
    sig = getattr(signal, "SIGUSR1", None)
    if sig is not None:
        if threading.current_thread() is not threading.main_thread():
            return False
        _dump_on_signal(sig)
    elif sys.platform == "win32":
        with _lock:
            if _trigger_watch is None:
                _trigger_watch = threading.Thread(
                    target=_watch_stack_trigger,
                    args=(stack_trigger_path(),),
                    name="cne-stack-trigger",
                    daemon=True,
                )
                _trigger_watch.start()
    else:
        return False
    _stack_dumps = True
    return True


@contextmanager
def detail_scope(describe: Callable[[], object]) -> Iterator[None]:
    """Add *describe*'s answer to every heartbeat while the block runs.

    A step name says *that* something is running, not *where*: #56 sat at
    "still working: daily_bars" for 23 minutes and nobody could tell which of
    105 batches was holding it. A step that knows its own in-flight work
    registers a callable here; it runs on the heartbeat thread, so it must be
    cheap and thread-safe, and returning None (or raising) prints nothing.
    """
    token = next(_tokens)
    with _lock:
        _details[token] = describe
    try:
        yield
    finally:
        with _lock:
            _details.pop(token, None)


@contextmanager
def wait_scope(label: str, describe: Callable[[], object] | None = None) -> Iterator[None]:
    """Expose the reason for a wait to the same heartbeat as ordinary work."""
    with step_scope(Message(N_("waiting for %s"), label)):
        if describe is None:
            yield
        else:
            with detail_scope(describe):
                yield


def running_steps() -> list[tuple[str, float]]:
    """Active steps as (name, seconds running), oldest first."""
    now = time.monotonic()
    with _lock:
        active = sorted(_active.values(), key=lambda item: item[1])
    return [(name, now - started) for name, started in active]


class _ActivityFilter(logging.Filter):
    """Records the moment anything was logged, without dropping records."""

    def filter(self, record: logging.LogRecord) -> bool:
        global _last_record
        _last_record = time.monotonic()
        return True


_ACTIVITY = _ActivityFilter()


def start_heartbeat(interval_seconds: float = HEARTBEAT_INTERVAL_SECONDS) -> None:
    """Log a liveness line whenever nothing else has logged for *interval_seconds*.

    Call this after logging is configured, and again after any reconfiguration:
    `logging.basicConfig(force=True)` replaces the root handlers and takes the
    activity filter with them.

    The filter goes on the root *handlers* rather than on a logger, because a
    filter attached to a logger never sees the records its children propagate —
    and every record this pipeline emits comes from a child.
    """
    global _heartbeat, _heartbeat_interval, _last_record, _stop
    if interval_seconds <= 0:
        stop_heartbeat()
        return
    for handler in logging.getLogger().handlers:
        handler.addFilter(_ACTIVITY)
    if _heartbeat_interval == interval_seconds:
        return
    stop_heartbeat()
    with _lock:
        if _heartbeat is not None:
            return
        _heartbeat_interval = interval_seconds
        _last_record = time.monotonic()
        _stop = stop = threading.Event()
        _heartbeat = threading.Thread(
            target=_beat,
            args=(interval_seconds, stop),
            name="cne-heartbeat",
            daemon=True,
        )
        thread = _heartbeat
    thread.start()


def stop_heartbeat(timeout: float = 5.0) -> None:
    """Stop the thread and allow a later `start_heartbeat` to start a new one.

    A daemon thread dies with the process, so nothing in production needed
    this. A test process is one process for thousands of tests, and a thread
    one test started keeps running through every test after it.
    """
    global _heartbeat, _heartbeat_interval, _stop
    with _lock:
        thread, _heartbeat = _heartbeat, None
        _heartbeat_interval = None
        stop, _stop = _stop, None
    if stop is not None:
        stop.set()
    if thread is not None:
        thread.join(timeout)


# A slow first request is ordinary; asking a newcomer to send signals after half
# a minute of it reads as a crash. Measured on the running step, not on silence:
# each liveness line is itself a record and restarts the silence.
_STACK_HINT_AFTER_SECONDS = 180.0


def _beat_once(interval_seconds: float) -> bool:
    """Emit one liveness line if the log has been quiet that long. Testable."""
    silent_for = time.monotonic() - _last_record
    if silent_for < interval_seconds:
        return False
    active = running_steps()
    if not active:
        return False
    groups: dict[str, tuple[float, int]] = {}
    for name, elapsed in active:
        oldest, count = groups.get(name, (elapsed, 0))
        groups[name] = (oldest, count + 1)
    labels = [
        f"{name} {hms(elapsed)}" + (f" ×{count}" if count > 1 else "")
        for name, (elapsed, count) in list(groups.items())[:12]
    ]
    if len(groups) > 12:
        labels.append(f"+{len(groups) - 12}")
    logger.info(
        N_("still working: %s (no output for %s)"),
        ", ".join(labels),
        hms(silent_for),
    )
    global _hinted
    running_for = max(elapsed for _name, elapsed in active)
    if _stack_dumps and not _hinted and running_for >= _STACK_HINT_AFTER_SECONDS:
        _hinted = True
        if sys.platform == "win32":
            logger.info(
                N_(
                    "To see where it is, create the file %s (PowerShell: `New-Item %s`): "
                    "every thread's stack goes to stderr."
                ),
                stack_trigger_path(),
                stack_trigger_path(),
            )
        else:
            logger.info(
                N_("To see where it is, run `kill -USR1 %d`: every thread's stack goes to stderr."),
                os.getpid(),
            )
    with _lock:
        describers = list(_details.values())
    for describe in describers:
        try:
            detail = describe()
        except Exception:  # noqa: BLE001 — a heartbeat must never take the run down
            continue
        if detail:
            logger.info("%s", detail)
    return True


def _beat(interval_seconds: float, stop: threading.Event) -> None:
    poll = min(_POLL_SECONDS, interval_seconds) or _POLL_SECONDS
    while not stop.wait(poll):
        _beat_once(interval_seconds)
