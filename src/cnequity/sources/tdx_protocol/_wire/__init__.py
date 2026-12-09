"""Vendored TDX wire protocol client.

Derived from tdxpy 0.2.7 (MIT, https://github.com/mootdx/tdxpy) — see
LICENSE.tdxpy. Vendored rather than depended on because both tdxpy and its
sibling mootdx were last released in 2024 and are no longer maintained, and
mootdx additionally drags in `py-mini-racer`, a compiled V8 binding this
project has no use for.

Only the seven standard-market calls this project makes are kept, against
tdxpy's 22 — `test_tdx_decoupling` pins the set, so this count cannot drift the
way it did when the two transaction commands were added. The extended market
(`exhq`), local-file readers and the financial crawler are all dropped, as is
the pandas dependency — the lake converts to polars anyway.

The TDX wire format is a frozen legacy binary protocol; the parsers below are
fixed-width `struct.unpack` and do not track a moving upstream.
"""

from __future__ import annotations

import re

from cnequity.sources.tdx_protocol._wire.constants import TDXParams
from cnequity.sources.tdx_protocol._wire.exceptions import (
    TdxConnectionError,
    TdxFunctionCallError,
    TdxSessionRefused,
    ValidationException,
)
from cnequity.sources.tdx_protocol._wire.parser.setup_commands import (
    SetupCmd1,
    SetupCmd2,
)
from cnequity.sources.tdx_protocol._wire.parser.std.get_history_transaction_data import (
    GetHistoryTransactionDataCmd,
)
from cnequity.sources.tdx_protocol._wire.parser.std.get_index_bars import GetIndexBarsCmd
from cnequity.sources.tdx_protocol._wire.parser.std.get_security_bars import (
    GetSecurityBarsCmd,
)
from cnequity.sources.tdx_protocol._wire.parser.std.get_security_count import (
    GetSecurityCountCmd,
)
from cnequity.sources.tdx_protocol._wire.parser.std.get_security_list import GetSecurityList
from cnequity.sources.tdx_protocol._wire.parser.std.get_security_quotes import (
    MAX_QUOTES_PER_REQUEST,
    GetSecurityQuotesCmd,
)
from cnequity.sources.tdx_protocol._wire.parser.std.get_transaction_data import (
    GetTransactionDataCmd,
)
from cnequity.sources.tdx_protocol._wire.parser.std.get_xdxr_info import GetXdXrInfo
from cnequity.sources.tdx_protocol._wire.socket_client import BaseSocketClient, last_ack_time

__all__ = [
    "TDXParams",
    "TdxConnectionError",
    "TdxFunctionCallError",
    "TdxWireClient",
    "ValidationException",
]

# TDX market ids: 0 = Shenzhen, 1 = Shanghai.
MARKET_SZ = 0
MARKET_SH = 1

# Daily K-line. TDX category ids are positional, not an enum in the protocol.
CATEGORY_DAILY = 9

# TDX refuses more than 800 rows per response; asking for more silently truncates.
MAX_PAGE = 800

# Transaction records page separately from bars, and deeper. The value comes
# from `TDXParams.MAX_TRANSACTION_COUNT`, which had sat unreferenced since the
# vendoring — public write-ups disagree between 1000 and 2000, so treat it as
# an upper bound to request and read the returned row count, not as a promise.
MAX_TICK_PAGE = TDXParams.MAX_TRANSACTION_COUNT


#: Words a host uses to turn a session away in a handshake reply. A normal
#: reply is binary server info whose only text is the host's name and site
#: (银河证券富丰1, 上海双线主站6, www.tdx.com.cn). The refusal seen on
#: 2026-12-07 read "客户端与行情主站不匹配,不能使用!".
_REFUSAL_WORDS = ("不能使用", "不匹配", "拒绝", "禁止", "不允许", "无权", "停止服务", "请升级")


def handshake_refusal(reply) -> str | None:
    """The host's own message when a handshake *reply* refuses the session."""
    text = bytes(reply or b"").decode("gbk", "ignore")
    for run in re.split(r"[\x00-\x1f]+", text):
        if any(word in run for word in _REFUSAL_WORDS):
            return run.strip()
    return None


class TdxWireClient(BaseSocketClient):
    """The standard-market calls the lake needs, and nothing else."""

    def setup(self):
        # Two frames, not upstream's three. Hosts accept a session that also
        # sends upstream's third login frame, then answer its bars, quotes and
        # same-day ticks with zero rows (#72). With no handshake nothing answers.
        for frame in (SetupCmd1, SetupCmd2):
            refusal = handshake_refusal(frame(self.client).call_api())
            if refusal:
                self.disconnect()
                raise TdxSessionRefused(refusal)

    @last_ack_time
    def get_security_bars(self, category: int, market: int, code: str, start: int, count: int):
        cmd = GetSecurityBarsCmd(self.client, lock=self.lock)
        cmd.setParams(category, market, code, start, min(int(count), MAX_PAGE))
        return cmd.call_api()

    @last_ack_time
    def get_security_quotes(self, stocks: list[tuple[int, str]]):
        """Batch quotes for up to ``MAX_QUOTES_PER_REQUEST`` (market, code) pairs."""
        cmd = GetSecurityQuotesCmd(self.client, lock=self.lock)
        cmd.setParams(list(stocks)[:MAX_QUOTES_PER_REQUEST])
        return cmd.call_api()

    @last_ack_time
    def get_index_bars(self, category: int, market: int, code: str, start: int, count: int):
        cmd = GetIndexBarsCmd(self.client, lock=self.lock)
        cmd.setParams(category, market, code, start, min(int(count), MAX_PAGE))
        return cmd.call_api()

    @last_ack_time
    def get_security_count(self, market: int):
        cmd = GetSecurityCountCmd(self.client, lock=self.lock)
        cmd.setParams(market)
        return cmd.call_api()

    @last_ack_time
    def get_security_list(self, market: int, start: int):
        cmd = GetSecurityList(self.client, lock=self.lock)
        cmd.setParams(market, start)
        return cmd.call_api()

    @last_ack_time
    def get_transaction_data(self, market: int, code: str, start: int, count: int):
        """Same-session transaction records, newest block first (start=0)."""
        cmd = GetTransactionDataCmd(self.client, lock=self.lock)
        cmd.setParams(market, code, int(start), min(int(count), MAX_TICK_PAGE))
        return cmd.call_api()

    @last_ack_time
    def get_history_transaction_data(
        self, market: int, code: str, start: int, count: int, date: int
    ):
        """Transaction records for a past session; ``date`` is an int yyyymmdd."""
        cmd = GetHistoryTransactionDataCmd(self.client, lock=self.lock)
        cmd.setParams(market, code, int(start), min(int(count), MAX_TICK_PAGE), int(date))
        return cmd.call_api()

    @last_ack_time
    def get_xdxr_info(self, market: int, code: str):
        cmd = GetXdXrInfo(self.client, lock=self.lock)
        cmd.setParams(market, code)
        return cmd.call_api()

    def do_heartbeat(self):
        """Keepalive packet. Required by HeartBeatThread, which calls it by name.

        A security-count request is the cheapest round trip the protocol has.
        Upstream passed ``secrets.randbelow(1)``, which is always 0 — Shenzhen.
        """
        return self.get_security_count(MARKET_SZ)

    def to_df(self, v):  # pragma: no cover - kept off the hot path deliberately
        raise NotImplementedError("the lake builds polars frames directly from these dicts")
