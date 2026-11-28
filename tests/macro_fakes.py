"""Fakes for macro_indicators' sources: a datacenter client and Sina's forex kline."""

from __future__ import annotations

import json
from datetime import date

from equitylake_core.source import Policy, Response


class DatacenterReply:
    """What ``EastMoneyClient.get`` returns: a status and the exact body."""

    def __init__(self, payload: dict):
        self.status_code = 200
        self.content = json.dumps(payload).encode()

    def raise_for_status(self):
        return None

    def json(self):
        return json.loads(self.content)


def rows_reply(rows: list[dict]) -> DatacenterReply:
    return DatacenterReply({"success": True, "result": {"data": rows}})


def usdcnh_body(closes: dict[date, float]) -> bytes:
    """A Sina day-kline body; a 2014 bar is always there, as on the real page."""
    bars = {date(2014, 11, 7): 6.1, **closes}
    quoted = "|".join(f"{day.isoformat()},{v},{v},{v},{v}" for day, v in sorted(bars.items()))
    return f'var _fx_susdcnh=("{quoted}");'.encode()


def fake_sina(
    monkeypatch, closes: dict[date, float] | None = None, *, error: Exception | None = None
):
    """Answer Sina from *closes* (or fail with *error*); returns the URLs asked."""
    from cnequity.sources import sina

    asked: list[str] = []

    def transport(url, headers, timeout):
        asked.append(url)
        if error is not None:
            raise error
        return Response(200, usdcnh_body(closes or {}))

    monkeypatch.setattr(
        sina,
        "policy",
        lambda config, client=None: Policy(sina.SOURCE, attempts=1, transport=transport),
    )
    return asked
