"""MCP over stdio: newline-delimited JSON-RPC 2.0, with no market in it.

A :class:`Server` names itself, says what an agent should read first, and
lists its tools; this module answers ``initialize``, ``ping``, ``tools/list``
and ``tools/call``. The tools themselves belong to each market.

Hand-rolled rather than the ``mcp`` SDK: the SDK brings some fifteen packages
(an OAuth stack, tracing, a second HTTP client) for a local stdio server that
uses three request methods.

**stdout is the wire.** A stray ``print`` corrupts the stream, so nothing
here writes to stdout but :func:`_send`, and ``serve_stdio`` sends logging to
stderr. The wire is UTF-8 whatever the console's code page.
"""

from __future__ import annotations

import inspect
import io
import json
import logging
import sys
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any, TextIO

logger = logging.getLogger(__name__)

__all__ = [
    "INTERNAL_ERROR",
    "INVALID_PARAMS",
    "INVALID_REQUEST",
    "METHOD_NOT_FOUND",
    "PARSE_ERROR",
    "PROTOCOL_VERSION",
    "Server",
    "Tool",
    "ToolError",
    "dispatch",
    "handle_message",
    "handle_payload",
    "serve_stdio",
]

#: The revision written against; a client's own requested version is echoed back.
PROTOCOL_VERSION = "2025-06-18"

PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603


class ToolError(ValueError):
    """A bad call, phrased for the agent that made it: which argument to change."""


@dataclass(frozen=True)
class Tool:
    name: str
    description: str
    schema: dict
    #: Called with the call's arguments as keywords; returns a JSON-able value.
    handler: Callable[..., Any]

    def descriptor(self) -> dict:
        # Every tool is read-only; saying so lets a client run it without asking each time.
        return {
            "name": self.name,
            "description": self.description,
            "inputSchema": self.schema,
            "annotations": {"readOnlyHint": True},
        }


@dataclass(frozen=True)
class Server:
    name: str
    version: str
    instructions: str
    tools: tuple[Tool, ...]

    def tool(self, name: object) -> Tool | None:
        return next((tool for tool in self.tools if tool.name == name), None)


class _RpcError(Exception):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code, self.message = code, message


def _text_result(payload: Any, *, is_error: bool = False) -> dict:
    return {
        "content": [{"type": "text", "text": json.dumps(payload, ensure_ascii=False, default=str)}],
        "isError": is_error,
    }


def dispatch(server: Server, method: str, params: dict) -> dict:
    """One request method's result; raises ``_RpcError`` for protocol faults."""
    if method == "initialize":
        return {
            "protocolVersion": params.get("protocolVersion") or PROTOCOL_VERSION,
            "capabilities": {"tools": {}},
            "serverInfo": {"name": server.name, "version": server.version},
            "instructions": server.instructions,
        }
    if method == "ping":
        return {}
    if method == "tools/list":
        return {"tools": [tool.descriptor() for tool in server.tools]}
    if method == "tools/call":
        return _call(server, params)
    raise _RpcError(METHOD_NOT_FOUND, f"unknown method {method!r}")


def _call(server: Server, params: dict) -> dict:
    name = params.get("name")
    tool = server.tool(name)
    if tool is None:
        raise _RpcError(INVALID_PARAMS, f"unknown tool {name!r}")
    arguments = params.get("arguments") or {}
    if not isinstance(arguments, dict):
        raise _RpcError(INVALID_PARAMS, "arguments must be an object")
    # A failing tool is a result with isError, which the agent reads and can
    # act on; a JSON-RPC error would reach the client, not the model. Bind
    # first, so only a mismatch with the signature reads as bad arguments.
    try:
        inspect.signature(tool.handler).bind(**arguments)
    except TypeError as exc:
        return _text_result({"error": f"bad arguments for {name}: {exc}"}, is_error=True)
    try:
        return _text_result(tool.handler(**arguments))
    except ToolError as exc:
        return _text_result({"error": str(exc)}, is_error=True)
    except Exception as exc:  # noqa: BLE001 — one bad call must not end the session
        logger.exception("tool %s failed", name)
        return _text_result({"error": f"{type(exc).__name__}: {exc}"}, is_error=True)


def handle_message(server: Server, message: object) -> dict | None:
    """The response to one decoded message, or ``None`` for a notification."""
    if not isinstance(message, dict):
        return _error(None, INVALID_REQUEST, "message must be an object")
    request_id, method = message.get("id"), message.get("method")
    if not isinstance(method, str):
        return None if request_id is None else _error(request_id, INVALID_REQUEST, "no method")
    if request_id is None:
        return None  # a notification: the spec forbids a reply
    params = message.get("params") or {}
    if not isinstance(params, dict):
        params = {}
    try:
        return {"jsonrpc": "2.0", "id": request_id, "result": dispatch(server, method, params)}
    except _RpcError as exc:
        return _error(request_id, exc.code, exc.message)
    except Exception as exc:  # noqa: BLE001 — keep the session alive
        logger.exception("dispatch failed for %s", method)
        return _error(request_id, INTERNAL_ERROR, f"{type(exc).__name__}: {exc}")


def handle_payload(server: Server, message: object) -> dict | list[dict] | None:
    """One transport payload, a batch included."""
    if isinstance(message, list) and message:
        replies = [r for r in (handle_message(server, m) for m in message) if r is not None]
        return replies or None
    return handle_message(server, message)


def _error(request_id: object, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": request_id, "error": {"code": code, "message": message}}


def _send(out: TextIO, message: dict | list[dict]) -> None:
    out.write(json.dumps(message, ensure_ascii=False, default=str) + "\n")
    out.flush()


def serve_stdio(
    server: Server, *, stdin: TextIO | None = None, stdout: TextIO | None = None
) -> None:
    """Answer requests from stdin on stdout until EOF."""
    frames: Iterable[str | bytes]
    if stdin is not None:
        frames = stdin
    else:
        frames = getattr(sys.stdin, "buffer", sys.stdin)
    if stdout is None:
        logging.basicConfig(stream=sys.stderr, level=logging.WARNING)
        stdout = sys.stdout
        if stdout is None:
            raise RuntimeError("MCP needs stdout")
        if isinstance(stdout, io.TextIOWrapper):
            stdout.reconfigure(encoding="utf-8", errors="backslashreplace", newline="\n")
    for line in frames:
        if isinstance(line, bytes):
            try:
                line = line.decode("utf-8")
            except UnicodeDecodeError as exc:
                _send(stdout, _error(None, PARSE_ERROR, f"frame is not UTF-8: {exc}"))
                continue
        line = line.strip()
        if not line:
            continue
        try:
            message = json.loads(line)
        except json.JSONDecodeError as exc:
            _send(stdout, _error(None, PARSE_ERROR, str(exc)))
            continue
        reply = handle_payload(server, message)
        if reply is not None:
            _send(stdout, reply)
