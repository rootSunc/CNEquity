# cython: language_level=3
import contextlib
import functools
import socket
import struct
import threading
import time

from cnequity.sources.tdx_protocol._wire.exceptions import ConnectionLost
from cnequity.sources.tdx_protocol._wire.heartbeat import HeartBeatThread
from cnequity.sources.tdx_protocol._wire.logger import logger

DEFAULT_HEARTBEAT_INTERVAL = 10.0

CONNECT_TIMEOUT = 5.000
RSP_HEADER_LEN = 0x10


def last_ack_time(func):
    """Note when the connection was last used, so the heartbeat only fills idle time."""

    @functools.wraps(func)
    def wrapper(self, *args, **kw):
        self.last_ack_time = time.time()
        return func(self, *args, **kw)

    return wrapper


class PipelinedSocket(socket.socket):
    """One TDX connection that carries overlapping requests.

    A server answers a connection in the order it was asked. A thread therefore
    sends at once and reads when the answer before its own has been read, so
    requests in flight share one connection and none of them waits a round trip
    for another. After a failed read the position in the stream is unknown:
    every request still in flight fails with it, and so does any later one.
    """

    def __init__(self, family=socket.AF_INET, kind=socket.SOCK_STREAM):
        super().__init__(family, kind)
        self._sending = threading.Lock()
        self._last_asked: threading.Event | None = None
        self.broken = False

    def exchange(self, packet: bytes, timeout: float | None = None) -> bytes:
        """The exact frame (header and body, as received) that answers *packet*.

        *timeout* bounds the whole exchange. The socket's own timeout bounds
        only each read, which a server trickling bytes never trips.
        """
        deadline = None if timeout is None else time.monotonic() + max(float(timeout), 0.0)
        done = threading.Event()
        with self._sending:
            before, self._last_asked = self._last_asked, done
            try:
                self._require_in_step()
                self.sendall(packet)
            except BaseException:
                self.broken = True
                done.set()
                raise
        try:
            if before is not None and not before.wait(_remaining(deadline)):
                raise TimeoutError(_DEADLINE)
            self._require_in_step()
            header = self._read(RSP_HEADER_LEN, deadline)
            *_, zipped, _unzipped = struct.unpack("<IIIHH", header)
            return header + self._read(zipped, deadline)
        except Exception as exc:
            if self.broken:  # closed or replaced while this answer was awaited
                raise ConnectionLost(f"the TDX connection was dropped: {exc}") from exc
            self.broken = True
            raise
        except BaseException:
            self.broken = True
            raise
        finally:
            done.set()

    def _require_in_step(self) -> None:
        if self.broken:
            raise ConnectionLost("an earlier request on this TDX connection failed")

    def _read(self, size: int, deadline: float | None) -> bytes:
        out = bytearray()
        idle = self.gettimeout()
        try:
            while True:
                left = _remaining(deadline)
                if left is not None and (idle is None or left < idle):
                    self.settimeout(left)
                chunk = self.recv(size - len(out))
                if not chunk:
                    raise ConnectionError("the TDX server closed the connection")
                out += chunk
                if len(out) == size:
                    return bytes(out)
        finally:
            self.settimeout(idle)


_DEADLINE = "TDX response exceeded its request deadline"


def _remaining(deadline: float | None) -> float | None:
    if deadline is None:
        return None
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError(_DEADLINE)
    return left


class BaseSocketClient:
    """One connection to a quote server, kept alive by a heartbeat when asked to."""

    def __init__(self, heartbeat=False):
        self.client: PipelinedSocket | None = None
        self.heartbeat = heartbeat
        self.heartbeat_thread = None
        self.stop_event = None
        self.heartbeat_interval = DEFAULT_HEARTBEAT_INTERVAL
        self.last_ack_time = time.time()
        self.ip, self.port = None, None

    def connect(self, ip: str, port: int = 7709, time_out=CONNECT_TIMEOUT):
        """Connect and shake hands; ``False`` when the server does not take the connection."""
        if not ip:
            raise ValueError("a TDX server needs an address")
        self.ip, self.port = ip, port
        self.client = PipelinedSocket()
        self.client.settimeout(time_out)
        logger.debug(f"connecting to server: {ip} on port: {port}")
        try:
            self.client.connect((ip, port))
        except OSError as exc:
            logger.debug(f"connection failed: {exc}")
            self.client.close()
            return False
        try:
            self.setup()
        except BaseException:
            self.disconnect()
            raise
        if self.heartbeat:
            self.stop_event = threading.Event()
            self.heartbeat_thread = HeartBeatThread(
                client=self, stop_event=self.stop_event, interval=self.heartbeat_interval
            )
            self.heartbeat_thread.start()
        return self

    def disconnect(self):
        """Stop the heartbeat and close the socket; a request still reading fails at once."""
        if self.heartbeat_thread and self.heartbeat_thread.is_alive():
            self.stop_event.set()
            # Join briefly so Windows spawn workers do not linger on the
            # wait() wake-up; ignore timeout — daemon=True is the backstop.
            self.heartbeat_thread.join(timeout=1.0)
        sock, self.client = self.client, None
        if sock is None:
            return
        sock.broken = True
        with contextlib.suppress(OSError):
            sock.shutdown(socket.SHUT_RDWR)
        sock.close()

    close = disconnect

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def setup(self):
        """The handshake; the standard-market client sends one."""
