"""The error a failed EastMoney datacenter read raises.

The reads themselves are on the core source protocol
(``cnequity.sources.eastmoney_dc``, ``cnequity.datasets.eastmoney_windows``).
"""

from __future__ import annotations


class EastMoneyDatacenterError(RuntimeError):
    """Raised when datacenter pagination fails after partial or zero results."""

    reason_code = "source_payload_invalid"
