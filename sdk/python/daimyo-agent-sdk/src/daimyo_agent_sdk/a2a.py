"""A2A 0.3.0 JSON-RPC frames the agent contract exchanges (spec §13.1).

Shapes match ``daimyo_a2a::protocol``: camelCase fields and a ``kind``
discriminator. Only the four contract methods are built here.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

JSONRPC = "2.0"

KIND_MESSAGE = "message"
KIND_TASK = "task"
KIND_STATUS_UPDATE = "status-update"
KIND_ARTIFACT_UPDATE = "artifact-update"

METHOD_MESSAGE_STREAM = "message/stream"
METHOD_TASKS_GET = "tasks/get"
METHOD_TASKS_CANCEL = "tasks/cancel"
METHOD_TASKS_RESUBSCRIBE = "tasks/resubscribe"

CODE_PARSE_ERROR = -32700
CODE_INVALID_REQUEST = -32600
CODE_METHOD_NOT_FOUND = -32601
CODE_INVALID_PARAMS = -32602
CODE_INTERNAL = -32603
CODE_TASK_NOT_FOUND = -32001
CODE_TASK_NOT_CANCELABLE = -32002

STATE_SUBMITTED = "submitted"
STATE_WORKING = "working"
STATE_COMPLETED = "completed"
STATE_CANCELED = "canceled"
STATE_FAILED = "failed"
STATE_REJECTED = "rejected"

TERMINAL_STATES = frozenset({STATE_COMPLETED, STATE_CANCELED, STATE_FAILED, STATE_REJECTED})


def now() -> str:
    """An RFC 3339 timestamp with a ``Z`` suffix."""
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def data_part(data: dict[str, Any]) -> dict[str, Any]:
    """A structured part."""
    return {"kind": "data", "data": data}


def message(
    *,
    role: str,
    parts: list[dict[str, Any]],
    message_id: str,
    task_id: str | None = None,
    context_id: str | None = None,
) -> dict[str, Any]:
    """One conversational turn."""
    body: dict[str, Any] = {
        "kind": KIND_MESSAGE,
        "role": role,
        "parts": parts,
        "messageId": message_id,
    }
    if task_id is not None:
        body["taskId"] = task_id
    if context_id is not None:
        body["contextId"] = context_id
    return body


def task_status(state: str, status_message: dict[str, Any] | None = None) -> dict[str, Any]:
    """A task status, timestamped now."""
    status: dict[str, Any] = {"state": state, "timestamp": now()}
    if status_message is not None:
        status["message"] = status_message
    return status


def task_object(
    *,
    task_id: str,
    context_id: str,
    status: dict[str, Any],
    history: list[dict[str, Any]] | None = None,
    artifacts: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """A task snapshot."""
    body: dict[str, Any] = {
        "kind": KIND_TASK,
        "id": task_id,
        "contextId": context_id,
        "status": status,
    }
    if history is not None:
        body["history"] = history
    if artifacts is not None:
        body["artifacts"] = artifacts
    return body


def status_update(
    *,
    task_id: str,
    context_id: str,
    status: dict[str, Any],
    final: bool,
) -> dict[str, Any]:
    """A status-update stream event."""
    return {
        "kind": KIND_STATUS_UPDATE,
        "taskId": task_id,
        "contextId": context_id,
        "status": status,
        "final": final,
    }


def artifact_update(
    *,
    task_id: str,
    context_id: str,
    artifact: dict[str, Any],
    last_chunk: bool = True,
) -> dict[str, Any]:
    """An artifact-update stream event."""
    return {
        "kind": KIND_ARTIFACT_UPDATE,
        "taskId": task_id,
        "contextId": context_id,
        "artifact": artifact,
        "append": False,
        "lastChunk": last_chunk,
    }


def result_artifact(task_id: str, data: dict[str, Any]) -> dict[str, Any]:
    """The artifact carrying the terminal data part (spec §13.4)."""
    return {
        "artifactId": f"{task_id}-result",
        "name": "result",
        "parts": [data_part(data)],
    }


def success(request_id: Any, result: Any) -> dict[str, Any]:
    """A JSON-RPC success response."""
    return {"jsonrpc": JSONRPC, "id": request_id, "result": result}


def failure(request_id: Any, code: int, message_text: str) -> dict[str, Any]:
    """A JSON-RPC error response."""
    return {
        "jsonrpc": JSONRPC,
        "id": request_id,
        "error": {"code": code, "message": message_text},
    }


def sse(request_id: Any, result: Any) -> bytes:
    """One SSE event whose ``data`` is a JSON-RPC success response."""
    payload = json.dumps(success(request_id, result), separators=(",", ":"))
    return f"data: {payload}\n\n".encode()
