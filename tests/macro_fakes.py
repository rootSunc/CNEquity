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


def central_parity_body(rows: dict[date, dict[str, str]]) -> bytes:
    """A SAFE 人民币汇率中间价 page: a header row, then one row per day, newest first."""
    columns = ["美元", "欧元", "日元", "港元"]
    head = "<tr><th>日期</th>" + "".join(f"<th>{c}</th>" for c in columns) + "</tr>"
    body = "".join(
        f"<tr><td>{day.isoformat()}</td>"
        + "".join(f"<td>{cells.get(c, '-')}</td>" for c in columns)
        + "</tr>"
        for day, cells in sorted(rows.items(), reverse=True)
    )
    return f"<html><table>{head}{body}</table></html>".encode()


def fake_safe(
    monkeypatch,
    rows: dict[date, dict[str, str]] | None = None,
    *,
    error: Exception | None = None,
):
    """Answer SAFE from *rows* (or fail with *error*); returns the URLs asked."""
    from cnequity.sources import safe

    asked: list[str] = []

    def transport(url, headers, timeout):
        asked.append(url)
        if error is not None:
            raise error
        return Response(200, central_parity_body(rows or {}))

    monkeypatch.setattr(
        safe, "policy", lambda config: Policy(safe.SOURCE, attempts=1, transport=transport)
    )
    return asked
