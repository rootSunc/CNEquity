"""Config errors whose message is safe to print."""

from __future__ import annotations


class ConfigError(ValueError):
    """A config problem named by key and path only, never by value.

    The CLI prints these as they are. Any other ``ValueError`` from loading is
    reduced to its type, because a parser message can quote a token or proxy
    straight out of the TOML.
    """


class SettingError(RuntimeError):
    """A setting the operator has to change, raised while a step runs.

    Its message names the setting and the fix, so the engine logs it as one
    line: a traceback only buries what to do under frames that do not help.
    """
