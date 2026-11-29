from __future__ import annotations

import json
from pathlib import Path

from cnequity.adapters.tdx_protocol._decode import decoded_quantity_or_none

ROOT = Path(__file__).parents[1] / "fixtures" / "source_contracts"


class _Response:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class _EastmoneyClient:
    def __init__(self, payload):
        self.payload = payload

    def get(self, *args, **kwargs):
        return _Response(self.payload)


def _fixture(name: str):
    return json.loads((ROOT / name).read_text(encoding="utf-8"))


def test_tdx_decoder_golden_boundary_contract():
    fixture = _fixture("tdx_decoded_quantities.json")
    assert [decoded_quantity_or_none(item["wire_value"]) for item in fixture["cases"]] == [
        item["expected"] for item in fixture["cases"]
    ]
