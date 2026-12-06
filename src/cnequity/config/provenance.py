"""Non-secret effective settings suitable for a run receipt."""

import hashlib
import json
from dataclasses import asdict, fields
from hashlib import sha256
from pathlib import Path
from typing import Any

from cnequity import __version__
from cnequity.config.logging import logging_settings
from cnequity.config.resources import DEFAULT_RESOURCES, resources_for
from cnequity.config.retention import revision_keep, revision_keep_days
from cnequity.domain.source_defaults import DEFAULT_SOURCE_INTERVALS
from cnequity.run_scope import LEGACY_RUN_FLAG_ATTRS

_RECORDED_SOURCES = frozenset(DEFAULT_SOURCE_INTERVALS) | {
    "baostock",
    "eastmoney",
    "eastmoney_dc",
    "tdx_protocol",
    "ths_official",
    "tushare",
}


def run_configuration(config) -> dict:
    """Capture a fixed allowlist of operational settings at run creation."""
    path = getattr(config, "config_path", None)
    resources = {
        name: {
            key: str(value) if key == "temp_directory" else value
            for key, value in resources_for(config, name).options().items()
        }
        for name in DEFAULT_RESOURCES
    }
    effective = {
        "workers": getattr(config, "workers", None),
        "batch_size": getattr(config, "batch_size", None),
        "max_retries": getattr(config, "max_retries", None),
        "retry_backoff_seconds": getattr(config, "retry_backoff_seconds", None),
        "batch_stale_seconds": getattr(config, "batch_stale_seconds", None),
        "audit_gate": getattr(config, "audit_gate", None),
        "publication_gate": getattr(config, "publication_gate", None),
        "run_failure_window_hours": getattr(config, "run_failure_window_hours", None),
        "run_failure_streak": getattr(config, "run_failure_streak", None),
        "margin_trading_source": getattr(config, "margin_trading_source", None),
        "financial_statements_source": getattr(config, "financial_statements_source", None),
        "adj_factors_source": getattr(config, "adj_factors_source", None),
        "sources": {
            name: bool(enabled)
            for name, enabled in getattr(config, "sources", {}).items()
            if name in _RECORDED_SOURCES
        },
        "source_intervals": {
            name: seconds
            for name, seconds in getattr(config, "source_intervals", {}).items()
            if name in _RECORDED_SOURCES
        },
        "tdx_enabled": bool(getattr(config, "tdx_enabled", False)),
        "tushare_configured": bool(getattr(config, "tushare_token", None)),
        "keep_generations": revision_keep(config),
        "keep_days": revision_keep_days(config),
        "duckdb": resources,
        "query_scan_budget_rows": getattr(config, "query_scan_budget_rows", None),
        "logging": asdict(logging_settings(config)),
    }
    encoded = json.dumps(effective, sort_keys=True, separators=(",", ":")).encode()
    return {
        "schema_version": 1,
        "version": __version__,
        "config_path": str(path) if path is not None else None,
        "digest": sha256(encoded).hexdigest(),
        "settings": effective,
    }


#: Fingerprinted as "configured or not" under these older payload names.
_LEGACY_SECRET_KEYS = {
    "tushare_token": "tushare_configured",
    "eastmoney_proxy": "eastmoney_proxy_configured",
}
_LOCATION_FIELDS = frozenset({"data_root", "config_path", "duckdb_path"})
#: Runtime plumbing and diagnostics, not data-affecting settings.
#: Run flags that were declared Config fields, hashed under those names.
_FINGERPRINTED_FLAGS = (
    "_corporate_actions_baostock_repair",
    "_corporate_actions_ths_repair",
    "_bse_tip_repair",
    "_tdx_amount_repair",
    "_turnover_repair",
    "_turnover_peer_review",
    "_sector_bars_force",
)
_NOT_DATA_FIELDS = frozenset(
    {
        "_rate_limiters",
        "inline_credentials",
        "backfill_window",
        "run_flags",
        # Where the planner starts owing cells; it changes no fetched row.
        "history_from",
        "history_until",
        "eastmoney_proxy_hosts",
        "storage_publish",
    }
)


def _json_value(value: Any) -> Any:
    if isinstance(value, Path):
        return value.as_posix()
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    if isinstance(value, (set, frozenset)):
        # Sorted: str() of a set follows per-process hash order, which made
        # the same config hash differently on every run.
        return sorted(_json_value(item) for item in value)
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def config_fingerprint(config) -> str:
    """Hash data-affecting configuration without serialising credentials or paths."""
    payload: dict[str, Any] = {}
    for item in fields(config):
        name = item.name
        value = getattr(config, name)
        if name in _NOT_DATA_FIELDS or name in _LOCATION_FIELDS:
            continue
        if name in _LEGACY_SECRET_KEYS:
            payload[_LEGACY_SECRET_KEYS[name]] = bool(value)
            continue
        if not item.repr:
            # Any field hidden from repr is a credential: hash whether it is
            # set, never its value, so rotating a key keeps the fingerprint.
            # None stays None, which keeps fingerprints of unset keys unchanged.
            payload[name] = "configured" if value else None
            continue
        payload[name] = _json_value(value)
    # These two were Config fields before the backfill window became one
    # value. Hash them under their old names, exactly as before, so a config
    # keeps its fingerprint and nothing reads as changed.
    window = getattr(config, "backfill_window", None)
    if window is not None:
        payload["_backfill"] = window.active
        payload["_backfill_symbols"] = window.symbol_list()
    # Likewise the run flags that used to be declared Config fields; the
    # others were never fields and never hashed.
    flags = getattr(config, "run_flags", None)
    if flags is not None:
        for name in _FINGERPRINTED_FLAGS:
            payload[name] = getattr(flags, LEGACY_RUN_FLAG_ATTRS[name])
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()
