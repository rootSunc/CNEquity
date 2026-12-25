# cython: language_level=3
import time
from threading import Thread

from cnequity.sources.tdx_protocol._wire.logger import logger

# 10秒一个heartbeat
DEFAULT_HEARTBEAT_INTERVAL = 10.0


class HeartBeatThread(Thread):
    # 参考 :https://stackoverflow.com/questions/6524459/stopping-a-thread-after-a-certain-amount-of-time

    def __init__(self, client, stop_event, interval=DEFAULT_HEARTBEAT_INTERVAL):
        """
        初始化
        :param client: 客户端主进程
        :param stop_event: 停止事件进程
        :param interval: 心跳周期
        """

        self.heartbeat_interval = interval
        self.stop_event = stop_event

        self.client = client.client
        self.api = client

        # Daemon so a forgotten disconnect cannot keep the process alive on
        # Windows spawn workers (and macOS/Linux alike).
        super().__init__(daemon=True)

    def run(self):
        while not self.stop_event.is_set():
            if self.client.broken:
                return  # nothing can be read in step any more; the owner reconnects
            if time.time() - self.api.last_ack_time > self.heartbeat_interval:
                try:
                    self.api.do_heartbeat()
                except Exception as exc:  # noqa: BLE001 — the next request reports it
                    logger.debug(f"heartbeat failed: {exc}")
            self.stop_event.wait(self.heartbeat_interval)
