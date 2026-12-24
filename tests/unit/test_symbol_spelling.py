"""The spellings of a symbol every reader and `--symbols` accept."""

import pytest

from cnequity.domain.symbols import infer_symbol, lake_symbols


def test_common_spellings_read_as_one_symbol():
    assert lake_symbols(["600519", "sh600519", "600519.sh", "600519.SS", " 600519.SH "]) == [
        "600519.SH"
    ]
    assert lake_symbols("000001") == ["000001.SZ"]
    assert lake_symbols(["000001", "399006"], kind="index") == ["000001.SH", "399006.SZ"]


def test_other_markets_symbols_pass_unchanged():
    symbols = ["CU2501.SHF", "IO2104P4950.CFE", "10004512.SH"]
    assert lake_symbols(symbols) == symbols


@pytest.mark.parametrize("query", ["贵州茅台", "maotai", "60051", ""])
def test_what_is_not_a_symbol_raises(query):
    with pytest.raises(ValueError, match="not a symbol"):
        lake_symbols([query])


def test_bond_codes_find_their_exchange():
    assert [infer_symbol(c) for c in ("113050", "132001", "117001", "128104")] == [
        "113050.SH",
        "132001.SH",
        "117001.SZ",
        "128104.SZ",
    ]
