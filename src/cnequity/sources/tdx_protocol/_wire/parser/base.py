# cython: language_level=3
import abc
import struct
import zlib

try:
    import cython  # noqa

    if cython.compiled:

        def buffer(x):
            return x

except ImportError:
    pass


class SocketClientNotReady(Exception):
    pass


class SendPkgNotReady(Exception):
    pass


class BaseParser:
    """One TDX command: the packet it sends and how its answer is read."""

    def __init__(self, client):
        self.send_pkg = None
        self.client = client
        self.category = None

    def setParams(self, *args, **xargs):  # noqa
        """
        构建请求
        :return:
        """
        pass

    @abc.abstractmethod
    def parseResponse(self, body_buf):  # noqa
        """
        解析结果
        :param body_buf:
        """
        pass

    @staticmethod
    def _parse_date(num):
        """

        :param num:
        :return:
        """
        month = (num % 2048) // 100
        year = num // 2048 + 2004
        day = (num % 2048) % 100

        return year, month, day

    @staticmethod
    def _parse_time(num):
        """

        :param num:
        :return:
        """
        return (num // 60), (num % 60)

    @staticmethod
    def _cal_price1000(base_p, diff):
        return float(base_p + diff) / 1000

    def setup(self):
        pass

    def call_api(self):
        """Send the packet on the client's socket and parse the answer."""
        self.setup()
        if not self.client:
            raise SocketClientNotReady("socket client not ready")
        if not self.send_pkg:
            raise SendPkgNotReady("send pkg not ready")
        frame = self.client.exchange(bytes(self.send_pkg))
        *_, zipped, unzipped = struct.unpack("<IIIHH", frame[:16])
        body = frame[16:]
        return self.parseResponse(body if zipped == unzipped else zlib.decompress(body))
