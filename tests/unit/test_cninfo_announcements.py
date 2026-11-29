"""CNINFO row helpers shared by announcement_index and the repairs."""

from __future__ import annotations

from cnequity.datasets.announcement_index.cninfo_query import _symbol_from_cninfo


def test_symbol_from_cninfo_maps_exchange_prefixes():
    assert _symbol_from_cninfo("600519") == "600519.SH"
    assert _symbol_from_cninfo("000001") == "000001.SZ"
    assert _symbol_from_cninfo("920001") == "920001.BJ"
    assert _symbol_from_cninfo("830001") == "830001.BJ"


def test_symbol_from_cninfo_rejects_non_all_a_codes():
    assert _symbol_from_cninfo("810001") is None


def test_symbol_from_cninfo_rejects_malformed_codes():
    assert _symbol_from_cninfo("abc") is None
    assert _symbol_from_cninfo("0000001") is None
