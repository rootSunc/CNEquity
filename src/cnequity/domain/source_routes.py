"""Which vendor a source name belongs to, and whether the config lets it be asked.

:func:`source_enabled` is the only reader of the switches: ``[sources.<name>]
enabled`` and ``[tdx_protocol] enabled``. The throttle, every core ``Policy``,
the steps, the realtime client and the reports all ask it, so a source that is
off is off everywhere, its pacing lanes included.
"""

from __future__ import annotations

from cnequity.domain.source_defaults import CREDENTIAL_ATTRS, OPT_IN_SOURCES


class SourceUnavailableError(RuntimeError):
    """All permitted sources failed to produce a usable requested result."""

    reason_code = "source_unavailable"


def source_family(source: str) -> str:
    text = str(source).strip().lower()
    if text == "ths_official":
        return text  # independent keyed service, not the public THS website
    if text.startswith("tdx_fin"):
        return "tdx_fin"  # HTTP package server, not the TDX quote protocol
    for prefix in ("ths", "cninfo", "eastmoney_dc", "eastmoney_nid", "sina"):
        if text.startswith(prefix):
            return prefix
    if text.startswith("tdx"):
        return "tdx_protocol"
    if text.startswith("eastmoney") or text in {"em", "datacenter"}:
        return "eastmoney"
    return text


def source_enabled(config, source: str) -> bool:
    """Whether *config* lets *source* be asked; with no config, every source may be.

    A lane is on only when its vendor is on too: ``ths`` switches off
    ``ths_pages``, ``eastmoney`` every EastMoney lane, ``futures_exchange``
    each exchange's host. A source the config does not name is on, except the
    ones that need the user's own credential (``OPT_IN_SOURCES``).
    """
    if config is None:
        return True
    switches = getattr(config, "sources", None) or {}
    family = source_family(source)
    names = {source, family}
    if family.startswith("eastmoney"):
        names.add("eastmoney")
    if family.startswith("futures_exchange_"):
        names.add("futures_exchange")
    if family == "tdx_protocol" and not getattr(config, "tdx_enabled", True):
        return False
    return all(switches.get(name, name not in OPT_IN_SOURCES) for name in names)


def disabled_reason(config, source: str) -> str | None:
    """Why *source* may not be asked, for a core ``Policy``; ``None`` when it may."""
    return None if source_enabled(config, source) else "source disabled in config"


def require_source(config, source: str, *, dataset: str | None = None) -> None:
    """Raise ``SourceUnavailableError`` when *config* switches *source* off."""
    if reason := disabled_reason(config, source):
        subject = f"{dataset}: {source}" if dataset else f"{source}:"
        raise SourceUnavailableError(f"{subject} {reason}")


def keyed_source_ready(source: str, config) -> bool:
    """Whether *config* can call a credentialed *source*: switched on, with its key."""
    attr = CREDENTIAL_ATTRS.get(source)
    if attr is None or config is None or not source_enabled(config, source):
        return False
    return bool(getattr(config, attr, None))
