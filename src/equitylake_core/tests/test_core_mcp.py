"""The core MCP protocol: handshake, tools, and a stdio loop with no market."""

from __future__ import annotations

import io
import json

from equitylake_core.app.mcp import (
    INVALID_PARAMS,
    METHOD_NOT_FOUND,
    PROTOCOL_VERSION,
    Server,
    Tool,
    ToolError,
    handle_message,
    serve_stdio,
)


def _echo(*, query: str) -> dict:
    if not query:
        raise ToolError("query is required")
    return {"query": query}


SERVER = Server(
    "lake",
    "0",
    "Call echo first.",
    (Tool("echo", "Echo a query.", {"type": "object"}, _echo),),
)


def _call(method, params=None, request_id=1):
    return handle_message(
        SERVER, {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params or {}}
    )


def test_initialize_echoes_the_clients_protocol_version():
    reply = _call("initialize", {"protocolVersion": "2024-11-05"})
    assert reply["result"]["protocolVersion"] == "2024-11-05"
    assert reply["result"]["serverInfo"] == {"name": "lake", "version": "0"}
    assert reply["result"]["instructions"] == "Call echo first."


def test_initialize_falls_back_to_the_written_version():
    assert _call("initialize")["result"]["protocolVersion"] == PROTOCOL_VERSION


def test_tools_list_marks_every_tool_read_only():
    tools = _call("tools/list")["result"]["tools"]
    assert tools == [
        {
            "name": "echo",
            "description": "Echo a query.",
            "inputSchema": {"type": "object"},
            "annotations": {"readOnlyHint": True},
        }
    ]


def test_a_tool_error_is_a_readable_result():
    reply = _call("tools/call", {"name": "echo", "arguments": {"query": ""}})
    assert reply["result"]["isError"] is True
    assert "query is required" in json.loads(reply["result"]["content"][0]["text"])["error"]


def test_unknown_method_and_tool_are_protocol_errors():
    assert _call("resources/list")["error"]["code"] == METHOD_NOT_FOUND
    assert _call("tools/call", {"name": "nope", "arguments": {}})["error"]["code"] == INVALID_PARAMS


def test_stdio_round_trip_ignores_notifications():
    stdin = io.StringIO(
        "\n".join(
            [
                json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
                json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {"name": "echo", "arguments": {"query": "AAPL"}},
                    }
                ),
            ]
        )
        + "\n"
    )
    stdout = io.StringIO()
    serve_stdio(SERVER, stdin=stdin, stdout=stdout)
    replies = [json.loads(line) for line in stdout.getvalue().splitlines()]
    assert [reply["id"] for reply in replies] == [1, 2]
    assert json.loads(replies[1]["result"]["content"][0]["text"]) == {"query": "AAPL"}
