"""MCP over stdio: the core protocol, with this market's tools bound to a Config.

The JSON-RPC loop, UTF-8 framing and read-only tool descriptors live in
:mod:`equitylake_core.app.mcp`. This module keeps the Config-shaped entry
points the CLI, HTTP transport and tests already call.
"""

from __future__ import annotations

import inspect
from typing import Any, TextIO

from cnequity.config import Config
from cnequity.mcp_server.catalog import DESCRIPTORS, HANDLERS
from cnequity.mcp_server.tools import ToolError
from equitylake_core.app.mcp import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    PARSE_ERROR,
    PROTOCOL_VERSION,
    Server,
    Tool,
)
from equitylake_core.app.mcp import ToolError as CoreToolError
from equitylake_core.app.mcp import dispatch as dispatch_server
from equitylake_core.app.mcp import handle_message as handle_server_message
from equitylake_core.app.mcp import handle_payload as handle_server_payload
from equitylake_core.app.mcp import serve_stdio as serve_server_stdio

__all__ = [
    "INTERNAL_ERROR",
    "INVALID_PARAMS",
    "INVALID_REQUEST",
    "METHOD_NOT_FOUND",
    "PARSE_ERROR",
    "PROTOCOL_VERSION",
    "SERVER_NAME",
    "dispatch",
    "handle_message",
    "handle_payload",
    "serve_stdio",
]

SERVER_NAME = "cnequity"

INSTRUCTIONS = (
    "A local A-share Parquet lake. Call describe_lake first: it "
    "returns coverage and the rules that make an answer correct "
    "(price adjustment, point-in-time cutoffs, which series have no "
    "real history). Prefer run_sql for anything that aggregates."
)


def _server_version() -> str:
    from importlib.metadata import PackageNotFoundError, version

    try:
        return version("cnequity")
    except PackageNotFoundError:  # pragma: no cover — editable checkout without install
        return "0"


def _bind(config: Config, handler):
    def call(**arguments: Any):
        try:
            return handler(config, **arguments)
        except ToolError as exc:
            raise CoreToolError(str(exc)) from exc

    signature = inspect.signature(handler)
    parameters = list(signature.parameters.values())
    if parameters and parameters[0].name == "config":
        parameters = parameters[1:]
    call.__signature__ = signature.replace(parameters=parameters)
    return call


def server(config: Config) -> Server:
    return Server(
        SERVER_NAME,
        _server_version(),
        INSTRUCTIONS,
        tuple(
            Tool(
                item["name"],
                item["description"],
                item["inputSchema"],
                _bind(config, HANDLERS[item["name"]]),
            )
            for item in DESCRIPTORS
        ),
    )


def dispatch(config: Config, method: str, params: dict) -> dict:
    """Handle one request method. Protocol faults stay JSON-RPC errors."""
    return dispatch_server(server(config), method, params)


def handle_message(config: Config, message: object) -> dict | None:
    """Turn one decoded JSON-RPC message into a response, or None for a notification."""
    return handle_server_message(server(config), message)


def handle_payload(config: Config, message: object) -> dict | list[dict] | None:
    """Handle a transport payload with identical batch rules on stdio and HTTP."""
    return handle_server_payload(server(config), message)


def serve_stdio(
    config: Config,
    *,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
) -> None:
    """Read requests from stdin and write responses to stdout until EOF."""
    serve_server_stdio(server(config), stdin=stdin, stdout=stdout)
