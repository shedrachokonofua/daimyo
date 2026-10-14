"""Client tests: sandbox round-trip, exec SSE, and agent call (plan Task B)."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from daimyo_agent_sdk.client import AgentCallError, AgentClient, SandboxClient

SBX = {
    "id": "01J9Z8ABCDEFGHJKMNPQRSTVW",
    "state": "ready",
    "class": "shell",
    "owner": "task:seven30/marrow/echo/01J9Z8ABCDEFGHJKMNPQRSTVW",
    "expiresAt": "2026-10-09T21:15:00Z",
    "labels": {"suite": "probe"},
}

TASK_RUNNING = {
    "id": "01KABCDEFGHJKMNPQRSTVWXYZ",
    "org": "seven30",
    "project": "marrow",
    "agent": "echo",
    "operation": "say",
    "revision": "r-1",
    "state": "running",
    "result": None,
    "createdAt": "2026-10-09T20:00:00Z",
    "updatedAt": "2026-10-09T20:00:01Z",
    "deadline": "2026-10-09T21:00:00Z",
}

TASK_SUCCEEDED = {**TASK_RUNNING, "state": "succeeded", "result": {"echo": {"text": "hi"}}}

TASK_NEEDS_REVIEW = {
    **TASK_RUNNING,
    "state": "needs_review",
    "blocked": {"reason": "approval", "details": {"ticket": "T-1"}},
}

EXEC_SSE = (
    'data: {"type": "stdout", "data": "hi\\n"}\n'
    "\n"
    'data: {"type": "exit", "exitCode": 0, "timedOut": false}\n'
    "\n"
)

STATE_SSE = (
    "id: 1\nevent: daimyo.task.state.v1\n"
    'data: {"id": "e1", "type": "daimyo.task.state.v1", '
    '"subject": "agents/echo/tasks/01KABCDEFGHJKMNPQRSTVWXYZ", '
    '"sequence": 1, "data": {"state": "running"}}\n'
    "\n"
    "id: 2\nevent: daimyo.task.state.v1\n"
    'data: {"id": "e2", "type": "daimyo.task.state.v1", '
    '"subject": "agents/echo/tasks/01KABCDEFGHJKMNPQRSTVWXYZ", '
    '"sequence": 2, "data": {"state": "succeeded"}}\n'
    "\n"
)


def json_response(doc: dict[str, Any], status: int = 200) -> httpx.Response:
    return httpx.Response(status, json=doc)


def sse(status: int = 200) -> httpx.Response:
    return httpx.Response(
        status, headers={"content-type": "text/event-stream"}, content=EXEC_SSE.encode()
    )


def sandbox_client(
    seen: list[httpx.Request],
    routes: dict[tuple[str, str], httpx.Response] | None = None,
) -> SandboxClient:
    return SandboxClient(
        base_url="http://api", org="seven30", transport=make_transport(routes or {}, seen)
    )


def make_transport(
    routes: dict[tuple[str, str], httpx.Response],
    seen: list[httpx.Request],
    task_doc: dict[str, Any] = TASK_SUCCEEDED,
    state_events: str = STATE_SSE,
) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        key = (request.method, request.url.path)
        if key == ("POST", "/v1/sandboxes/01J9Z8ABCDEFGHJKMNPQRSTVW/exec"):
            return sse()
        if key == ("POST", "/v1/orgs/seven30/projects/marrow/agents/echo/operations/say/tasks"):
            return json_response(TASK_RUNNING)
        if key == ("GET", f"/v1/tasks/{TASK_RUNNING['id']}/events"):
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                content=state_events.encode(),
            )
        if key == ("GET", f"/v1/tasks/{TASK_RUNNING['id']}"):
            return json_response(task_doc)
        if key in routes:
            return routes[key]
        return httpx.Response(404, json={"title": "not found"})

    return httpx.MockTransport(handler)


def test_sandbox_create_get_round_trip() -> None:
    seen: list[httpx.Request] = []
    routes = {
        ("POST", "/v1/orgs/seven30/sandboxes"): json_response(SBX),
        ("GET", "/v1/sandboxes/01J9Z8ABCDEFGHJKMNPQRSTVW"): json_response(SBX),
    }
    client = sandbox_client(seen, routes)
    try:
        created = client.create("shell", ttl="30m", labels={"suite": "probe"})
        assert created["id"] == SBX["id"]
        create_request = seen[0]
        assert json.loads(create_request.content) == {
            "class": "shell",
            "ttl": "30m",
            "labels": {"suite": "probe"},
        }
        assert create_request.headers["Idempotency-Key"]

        fetched = client.get(SBX["id"])
        assert fetched == SBX
    finally:
        client.close()


def test_sandbox_create_explicit_idempotency_key() -> None:
    seen: list[httpx.Request] = []
    client = sandbox_client(
        seen, {("POST", "/v1/orgs/seven30/sandboxes"): json_response(SBX)}
    )
    try:
        client.create("shell", idempotency_key="key-1")
        assert seen[0].headers["Idempotency-Key"] == "key-1"
    finally:
        client.close()


def test_sandbox_create_requires_org() -> None:
    client = SandboxClient(
        base_url="http://api", transport=make_transport({}, [], TASK_SUCCEEDED)
    )
    try:
        with pytest.raises(RuntimeError, match="org"):
            client.create("shell")
    finally:
        client.close()


def test_sandbox_exec_sse_parsing() -> None:
    seen: list[httpx.Request] = []
    client = sandbox_client(seen)
    try:
        events = list(
            client.exec(SBX["id"], ["echo", "hi"], env={"A": "1"}, timeout_seconds=30)
        )
        assert events == [
            {"type": "stdout", "data": "hi\n"},
            {"type": "exit", "exitCode": 0, "timedOut": False},
        ]
        body = json.loads(seen[0].content)
        assert body == {
            "command": ["echo", "hi"],
            "env": {"A": "1"},
            "timeoutSeconds": 30,
            "stdin": False,
        }
    finally:
        client.close()


def test_sandbox_files_and_archive_round_trip() -> None:
    tar_bytes = b"fake-tar-bytes"
    seen: list[httpx.Request] = []
    routes = {
        ("GET", "/v1/sandboxes/01J9Z8ABCDEFGHJKMNPQRSTVW/files/notes/hello.txt"): (
            httpx.Response(200, content=b"hello")
        ),
        ("PUT", "/v1/sandboxes/01J9Z8ABCDEFGHJKMNPQRSTVW/files/notes/hello.txt"): (
            httpx.Response(200)
        ),
        ("PUT", "/v1/sandboxes/01J9Z8ABCDEFGHJKMNPQRSTVW/archive"): httpx.Response(200),
        ("GET", "/v1/sandboxes/01J9Z8ABCDEFGHJKMNPQRSTVW/archive"): httpx.Response(
            200, content=tar_bytes
        ),
        ("DELETE", "/v1/sandboxes/01J9Z8ABCDEFGHJKMNPQRSTVW"): httpx.Response(204),
    }
    client = sandbox_client(seen, routes)
    try:
        assert client.read_file(SBX["id"], "notes/hello.txt") == b"hello"
        client.write_file(SBX["id"], "notes/hello.txt", b"hello")
        client.put_archive(SBX["id"], tar_bytes)
        assert seen[2].url.params.get("path") is None
        client.put_archive(SBX["id"], tar_bytes, path="notes")
        assert seen[3].url.params.get("path") == "notes"
        assert seen[3].headers["content-type"] == "application/octet-stream"
        assert client.get_archive(SBX["id"], path="notes") == tar_bytes
        client.delete(SBX["id"])
    finally:
        client.close()


def test_sandbox_errors_raise() -> None:
    seen: list[httpx.Request] = []
    routes = {
        ("GET", "/v1/sandboxes/missing"): httpx.Response(404, json={"title": "missing"}),
    }
    client = sandbox_client(seen, routes)
    try:
        with pytest.raises(httpx.HTTPStatusError):
            client.get("missing")
    finally:
        client.close()


def test_agent_call_follows_to_terminal() -> None:
    seen: list[httpx.Request] = []
    client = AgentClient(base_url="http://api", transport=make_transport({}, seen))
    try:
        result = client.call("seven30/marrow/echo", "say", {"text": "hi"})
        assert result == {"echo": {"text": "hi"}}
        create = next(r for r in seen if r.method == "POST" and r.url.path.endswith("/tasks"))
        assert create.headers["Idempotency-Key"]
        assert json.loads(create.content) == {"input": {"text": "hi"}}
    finally:
        client.close()


def test_agent_call_nowait_returns_task() -> None:
    seen: list[httpx.Request] = []
    client = AgentClient(base_url="http://api", transport=make_transport({}, seen))
    try:
        task = client.call("seven30/marrow/echo", "say", {"text": "hi"}, wait=False)
        assert task["state"] == "running"
    finally:
        client.close()


def test_agent_call_blocked_raises() -> None:
    seen: list[httpx.Request] = []
    transport = make_transport({}, seen, task_doc=TASK_NEEDS_REVIEW)
    client = AgentClient(base_url="http://api", transport=transport)
    try:
        with pytest.raises(AgentCallError) as excinfo:
            client.call("seven30/marrow/echo", "say", {"text": "hi"})
        assert excinfo.value.state == "needs_review"
        assert excinfo.value.task["blocked"]["reason"] == "approval"
    finally:
        client.close()


def test_agent_call_rejects_bad_path() -> None:
    client = AgentClient(
        base_url="http://api", transport=make_transport({}, [], TASK_SUCCEEDED)
    )
    try:
        with pytest.raises(ValueError, match="org/project/name"):
            client.start_task("echo", "say", {})
    finally:
        client.close()


def test_client_requires_base_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DAIMYO_API_URL", raising=False)
    with pytest.raises(RuntimeError, match="DAIMYO_API_URL"):
        SandboxClient()
    with pytest.raises(RuntimeError, match="DAIMYO_API_URL"):
        AgentClient()


def test_client_reads_base_url_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMYO_API_URL", "http://sidecar:15003/")
    sandbox = SandboxClient(
        org="seven30", transport=make_transport({}, [], TASK_SUCCEEDED)
    )
    agent = AgentClient(transport=make_transport({}, [], TASK_SUCCEEDED))
    try:
        assert sandbox._base == "http://sidecar:15003"
        assert agent._base == "http://sidecar:15003"
    finally:
        sandbox.close()
        agent.close()

def test_session_rewind_fork_and_list() -> None:
    """The session methods post the documented bodies (§11a.7)."""
    seen: list[httpx.Request] = []
    routes = {
        ("POST", "/v1/sessions/s-1:rewind"): json_response({"session": {"id": "s-1"}, "turn": None}),
        ("POST", "/v1/sessions/s-1:fork"): json_response({"id": "s-2", "forkedFrom": "s-1"}),
        ("GET", "/v1/sessions"): json_response({"items": [{"id": "s-2"}]}),
    }
    client = AgentClient(base_url="http://api", transport=make_transport(routes, seen))
    rewound = client.rewind_session(
        "s-1", 2, message={"input": {"n": 3}}, idempotency_key="rw-1"
    )
    forked = client.fork_session(
        "s-1", at_turn=2, message={"input": {"n": 4}}, idempotency_key="fk-1"
    )
    listed = client.list_sessions("seven30", forked_from="s-1")
    assert rewound["session"]["id"] == "s-1"
    assert forked["forkedFrom"] == "s-1"
    assert listed["items"][0]["id"] == "s-2"
    rewind = next(request for request in seen if request.url.path.endswith(":rewind"))
    assert json.loads(rewind.content) == {
        "toTurn": 2,
        "restore": "both",
        "message": {"input": {"n": 3}},
    }
    assert rewind.headers["idempotency-key"] == "rw-1"
    listing = next(request for request in seen if request.url.path == "/v1/sessions")
    assert listing.url.params["forkedFrom"] == "s-1"
