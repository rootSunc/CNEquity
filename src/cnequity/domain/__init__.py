"""Domain contracts, schemas, symbols and universe profiles (loaded on access)."""

from __future__ import annotations

import importlib
from typing import Any

_EXPORTS: dict[str, tuple[str, str]] = {
    "DATASET_SCHEMAS": ("cnequity.domain.schemas", "DATASET_SCHEMAS"),
    "PRIMARY_KEYS": ("cnequity.domain.schemas", "PRIMARY_KEYS"),
    "PIT_STORAGE_COLUMNS": ("cnequity.domain.pit", "PIT_STORAGE_COLUMNS"),
    "PIT_STORAGE_DTYPES": ("cnequity.domain.pit", "PIT_STORAGE_DTYPES"),
    "PIT_MODES": ("cnequity.domain.pit", "PIT_MODES"),
    "PIT_QUALITIES": ("cnequity.domain.pit", "PIT_QUALITIES"),
    "PitMode": ("cnequity.domain.pit", "PitMode"),
    "PitQuality": ("cnequity.domain.pit", "PitQuality"),
    "build_contract": ("cnequity.domain.contracts", "build_contract"),
    "contract_fingerprint": ("cnequity.domain.contracts", "contract_fingerprint"),
    "data_contract_fingerprint": ("cnequity.domain.contracts", "data_contract_fingerprint"),
    "dataset_contract": ("cnequity.domain.contracts", "dataset_contract"),
    "diff_contracts": ("cnequity.domain.contracts", "diff_contracts"),
    "export_contract": ("cnequity.domain.contracts", "export_contract"),
    "validate_contract": ("cnequity.domain.contracts", "validate_contract"),
    "format_symbol": ("cnequity.domain.symbols", "format_symbol"),
    "is_all_a_symbol": ("cnequity.domain.symbols", "is_all_a_symbol"),
    "is_cdr_symbol": ("cnequity.domain.symbols", "is_cdr_symbol"),
    "is_etf_symbol": ("cnequity.domain.symbols", "is_etf_symbol"),
    "parse_symbol": ("cnequity.domain.symbols", "parse_symbol"),
    "COMPATIBILITY_PROFILE_NAMES": (
        "cnequity.domain.universe_profiles",
        "COMPATIBILITY_PROFILE_NAMES",
    ),
    "DEFAULT_RESEARCH_PROFILE": (
        "cnequity.domain.universe_profiles",
        "DEFAULT_RESEARCH_PROFILE",
    ),
    "OFFICIAL_PROFILE_NAMES": (
        "cnequity.domain.universe_profiles",
        "OFFICIAL_PROFILE_NAMES",
    ),
    "PROFILE_REGISTRY": ("cnequity.domain.universe_profiles", "PROFILE_REGISTRY"),
    "UniverseProfile": ("cnequity.domain.universe_profiles", "UniverseProfile"),
    "UniverseProfileError": ("cnequity.domain.universe_profiles", "UniverseProfileError"),
    "list_universe_profiles": ("cnequity.domain.universe_profiles", "list_universe_profiles"),
    "profile_for_legacy_universe": (
        "cnequity.domain.universe_profiles",
        "profile_for_legacy_universe",
    ),
    "profile_scope_hash": ("cnequity.domain.universe_profiles", "profile_scope_hash"),
    "resolve_universe_profile": ("cnequity.domain.universe_profiles", "resolve_universe_profile"),
    "scope_hash": ("cnequity.domain.universe_profiles", "scope_hash"),
    "show_universe_profile": ("cnequity.domain.universe_profiles", "show_universe_profile"),
    "symbol_scope_hash": ("cnequity.domain.universe_profiles", "symbol_scope_hash"),
}

__all__ = list(_EXPORTS)


def __getattr__(name: str) -> Any:
    target = _EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr = target
    value = getattr(importlib.import_module(module_name), attr)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})
