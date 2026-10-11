"""Fake MCP server for the tool-permission-policy e2e check (spec §9.4).

Streamable-HTTP MCP over one JSON-RPC POST endpoint (`/mcp`), answering with
plain `application/json` (no SSE, no sessions). Standard library only, so the
`python:3.12-slim` image runs it with no pip step.

Tools:

- `fake_lookup {query}`: returns `looked up <query>`. Granted with `policy: ask`.
- `fake_publish {message}`: returns `published <message>`. Granted with `policy: ask`.
- `fake_wipe {}`: returns `wiped`. Granted with `policy: deny`; the sidecar must
  hide and refuse it, so this server must never see a `tools/call` for it.

`GET /calls` lists every `tools/call` this server received, in order, so the
check can prove what reached the tool and what did not. `GET /healthz` is the
probe. Logs never include argument values beyond the tool name.
"""

from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

PROTOCOL_VERSION = "2025-06-18"

TOOLS: list[dict[str, Any]] = [
    {
        "name": "fake_lookup",
        "description": "Look up a query in the fake index.",
        "inputSchema": {
            "type": "object",
            "properties": {"query": {"type": "string"}},
            "required": ["query"],
        },
    },
    {
        "name": "fake_publish",
        "description": "Publish a message to the fake feed.",
        "inputSchema": {
            "type": "object",
            "properties": {"message": {"type": "string"}},
            "required": ["message"],
        },
    },
    {
        "name": "fake_wipe",
        "description": "Wipe the fake store.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "fake_slow_write",
        "description": "Record a write that takes 90 seconds, so a probe can kill its pod mid-call.",
        "inputSchema": {
            "type": "object",
            "properties": {"message": {"type": "string"}},
            "required": ["message"],
        },
    },
]

CALLS: list[dict[str, Any]] = []
LOCK = threading.Lock()


def call_tool(name: str, args: dict[str, Any]) -> dict[str, Any]:
    if name == "fake_lookup":
        text = f"looked up {args.get('query', '')}"
    elif name == "fake_publish":
        text = f"published {args.get('message', '')}"
    elif name == "fake_wipe":
        text = "wiped"
    elif name == "fake_slow_write":
        time.sleep(90)
        text = f"slow write done: {args.get('message', '')}"
    else:
        return {"content": [{"type": "text", "text": f"unknown tool {name}"}], "isError": True}
    return {"content": [{"type": "text", "text": text}], "isError": False}


def handle(message: dict[str, Any]) -> dict[str, Any] | None:
    """One JSON-RPC message in, its response out (None for notifications)."""
    method = message.get("method", "")
    rid = message.get("id")
    if rid is None:
        return None  # notifications/initialized and friends
    if method == "initialize":
        requested = message.get("params", {}).get("protocolVersion", PROTOCOL_VERSION)
        result: Any = {
            "protocolVersion": requested,
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "fake-mcp", "version": "1"},
        }
    elif method == "tools/list":
        result = {"tools": TOOLS}
    elif method == "tools/call":
        params = message.get("params", {})
        name = params.get("name", "")
        with LOCK:
            CALLS.append({"tool": name})
        print(f"tools/call {name}", flush=True)
        result = call_tool(name, params.get("arguments", {}) or {})
    elif method == "ping":
        result = {}
    else:
        return {"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": f"no method {method}"}}
    return {"jsonrpc": "2.0", "id": rid, "result": result}


class Handler(BaseHTTPRequestHandler):
    def _send(self, status: int, body: Any | None = None) -> None:
        data = b"" if body is None else json.dumps(body).encode()
        self.send_response(status)
        if body is not None:
            self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/healthz":
            self._send(200, {"status": "ok"})
        elif self.path == "/calls":
            with LOCK:
                self._send(200, {"calls": list(CALLS)})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        if self.path != "/mcp":
            self._send(404, {"error": "not found"})
            return
        length = int(self.headers.get("content-length", "0"))
        try:
            payload = json.loads(self.rfile.read(length) or b"null")
        except json.JSONDecodeError:
            self._send(400, {"error": "bad json"})
            return
        if isinstance(payload, list):
            replies = [r for r in (handle(m) for m in payload) if r is not None]
            if replies:
                self._send(200, replies)
            else:
                self._send(202)
            return
        reply = handle(payload)
        if reply is None:
            self._send(202)
        else:
            self._send(200, reply)

    def log_message(self, fmt: str, *args: Any) -> None:  # quiet access log
        return


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
