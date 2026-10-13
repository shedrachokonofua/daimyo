"""Durable-task tests (spec §8.7): the journal posts and the resume scope.

The SDK posts each emitted event to the sidecar's journal when the pod
journals (``DAIMYO_JOURNAL=1``), and a task relaunched from its journal
arrives with a ``resume`` scope its context exposes as ``resumed`` and
``interrupted``.
"""
from __future__ import annotations

import json
import socket
import threading
import time
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from daimyo_agent_sdk import Agent, Text
from daimyo_agent_sdk.context import InterruptedToolCall, TaskResumeScope, TaskScope

TASK = {
    "id": "01J9Z8ABCDEFGHJKMNPQRSTVW",
    "org": "seven30",
    "project": "marrow",
    "agent": "echo",
    "revision": "r-1",
    "configVersion": 7,
    "deadline": "2026-10-06T21:15:00Z",
    "trigger": {"kind": "api", "by": "user:shdrch"},
}
RESUME = {
    "lastEvent": 42,
    "journal": "tasks/marrow/echo/2026/10/01J/journal/",
    "interrupted": [
        {
            "id": "t1",
            "name": "shell",
            "args": {"command": "deploy"},
            "server": "tools",
            "output": "partial",
        },
        {"id": "t2", "name": "publish", "args": {"target": "docs"}},
    ],
}
EMITTED = {"type": "text", "text": "hello journal"}


def stream_request(input_data: Any, *, task: dict[str, Any] | None = None) -> dict[str, Any]:
    """One ``message/stream`` body for the ``say`` operation."""
    return {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "message/stream",
        "params": {
            "message": {
                "kind": "message",
                "role": "user",
                "messageId": "msg-1",
                "parts": [
                    {
                        "kind": "data",
                        "data": {"operation": "say", "input": input_data, "task": task or TASK},
                    }
                ],
            }
        },
    }


async def collect(response: httpx.Response) -> list[dict[str, Any]]:
    frames: list[dict[str, Any]] = []
    async for line in response.aiter_lines():
        if line.startswith("data:"):
            frames.append(json.loads(line.removeprefix("data:").strip()))
    return frames


def final_data(frames: list[dict[str, Any]]) -> Any:
    """The terminal status update's data part."""
    final = frames[-1]["result"]
    assert final["final"] is True
    return final["status"]["message"]["parts"][0]["data"]


def build_agent(record: dict[str, Any]) -> Agent:
    """An agent whose ``say`` records its context and emits one event."""
    agent = Agent("echo", description="Echoes its input.")

    @agent.operation(
        "say",
        input_schema={"type": "object"},
        output_schema={"type": "object", "required": ["echo"], "properties": {"echo": {}}},
    )
    async def say(ctx, payload):  # noqa: ANN001
        record["resumed"] = ctx.resumed
        record["interrupted"] = ctx.interrupted
        await ctx.emit(Text(text="hello journal"))
        return {"echo": payload}

    return agent


async def run(
    agent: Agent,
    task: dict[str, Any] | None = None,
    *,
    timeout: httpx.Timeout | float | None = None,
) -> list[dict[str, Any]]:
    """Drive one ``message/stream`` against ``agent`` and return its frames.

    ``timeout`` is the test client's own wait for frames: a turn whose
    journal start is deliberately slow silences the stream for that long.
    """
    app = agent.asgi()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://agent", timeout=timeout
    ) as http:
        async with http.stream("POST", "/", json=stream_request({"text": "hi"}, task=task)) as response:
            return await collect(response)


class _JournalHandler(BaseHTTPRequestHandler):
    """The sidecar's journal endpoints (§8.7): records what it receives."""

    received: list[dict[str, Any]] = []
    calls: list[str] = []
    turn_status = 204
    turn_delay = 0.0

    def do_POST(self) -> None:  # noqa: N802 — the stdlib's name
        length = int(self.headers.get("content-length", "0"))
        body = self.rfile.read(length).decode("utf-8")
        if self.path == "/journal/events":
            type(self).received.extend(json.loads(body))
            status = 204
        else:
            type(self).calls.append(f"{self.path} {body}".strip())
            if self.path == "/journal/turn" and type(self).turn_delay:
                time.sleep(type(self).turn_delay)
            status = type(self).turn_status if self.path == "/journal/turn" else 204
        self.send_response(status)
        self.end_headers()

    def log_message(self, *args: Any) -> None:
        """Silence the stdlib request log."""


@pytest.fixture
def journal() -> Iterator[list[dict[str, Any]]]:
    """The sidecar's fixed loopback journal port (§8.7), recording its posts."""
    _JournalHandler.received = []
    _JournalHandler.calls = []
    _JournalHandler.turn_status = 204
    _JournalHandler.turn_delay = 0.0
    server = ThreadingHTTPServer(("127.0.0.1", 15000), _JournalHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield _JournalHandler.received
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.fixture
def sidecar_calls(journal: list[dict[str, Any]]) -> list[str]:
    """The turn-start and sync requests the sidecar received, in order."""
    return _JournalHandler.calls


async def test_emitted_events_are_posted_with_the_session_turn(
    journal: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DAIMYO_JOURNAL", "1")
    agent = build_agent({})
    task = {**TASK, "session": {"id": "01JA0EXK2CHVARG90P8QW3S7D5", "turn": 7, "resumed": False}}
    frames = await run(agent, task)
    assert final_data(frames) == {"result": {"echo": {"text": "hi"}}}
    await agent.journal_drained()
    assert journal == [{"turn": 7, "event": EMITTED}]


async def test_a_one_shot_task_journals_a_null_turn(
    journal: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DAIMYO_JOURNAL", "1")
    agent = build_agent({})
    await run(agent)
    await agent.journal_drained()
    assert journal == [{"turn": None, "event": EMITTED}]


async def test_nothing_is_posted_without_the_journal_env(
    journal: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DAIMYO_JOURNAL", raising=False)
    agent = build_agent({})
    await run(agent)
    await agent.journal_drained()
    assert journal == []


async def test_a_session_turn_starts_its_journal_turn_before_its_handler_and_syncs_after(
    journal: list[dict[str, Any]], sidecar_calls: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DAIMYO_JOURNAL", "1")
    agent = Agent("echo", description="Echoes its input.")

    @agent.operation("say", input_schema={"type": "object"}, output_schema={"type": "object"})
    async def say(ctx, payload):  # noqa: ANN001
        sidecar_calls.append("handler")
        await ctx.emit(Text(text="turn two"))
        return {"echo": payload}

    task = {**TASK, "session": {"id": "01JA0EXK2CHVARG90P8QW3S7D5", "turn": 2, "resumed": False}}
    frames = await run(agent, task)
    assert frames[-1]["result"]["status"]["state"] == "completed"
    await agent.journal_drained()
    assert sidecar_calls == ['/journal/turn {"turn":2}', "handler", "/journal/sync"]
    assert journal == [{"turn": 2, "event": {"type": "text", "text": "turn two"}}]


async def test_a_session_turn_does_not_run_when_the_journal_cannot_start_it(
    journal: list[dict[str, Any]], sidecar_calls: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DAIMYO_JOURNAL", "1")
    _JournalHandler.turn_status = 502
    ran: list[str] = []
    agent = Agent("echo", description="Echoes its input.")

    @agent.operation("say", input_schema={"type": "object"}, output_schema={"type": "object"})
    async def say(ctx, payload):  # noqa: ANN001
        ran.append("handler")
        return {"echo": payload}

    task = {**TASK, "session": {"id": "01JA0EXK2CHVARG90P8QW3S7D5", "turn": 2, "resumed": False}}
    frames = await run(agent, task)
    assert frames[-1]["result"]["status"]["state"] == "failed"
    assert ran == []
    assert sidecar_calls[:1] == ['/journal/turn {"turn":2}']


def deadline_in(seconds: int) -> str:
    """A task deadline `seconds` ahead, as RFC 3339 (§13.5)."""
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


async def test_a_slow_journal_turn_start_still_runs_the_turn(
    journal: list[dict[str, Any]], sidecar_calls: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A turn start the sidecar answers slowly still runs the turn (§8.7).

    The sidecar may hold the journal's lock for as long as a real archive
    takes — after a large restore, minutes — and httpx's 5 s default read
    timeout read that as failure and failed the turn. The SDK waits for
    the sidecar, bounded only by the task's deadline.
    """
    monkeypatch.setenv("DAIMYO_JOURNAL", "1")
    _JournalHandler.turn_delay = 8.0
    agent = build_agent({})
    task = {
        **TASK,
        "deadline": deadline_in(60),
        "session": {"id": "01JA0EXK2CHVARG90P8QW3S7D5", "turn": 7, "resumed": False},
    }
    frames = await run(agent, task, timeout=None)
    assert final_data(frames) == {"result": {"echo": {"text": "hi"}}}
    await agent.journal_drained()
    assert sidecar_calls[0].startswith("/journal/turn")
    assert sidecar_calls[-1] == "/journal/sync"


async def test_a_journal_turn_start_never_answered_fails_at_the_task_deadline(
    journal: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A sidecar that never answers a turn start fails the turn when the
    task's deadline passes: the journal wait is bounded by it (§8.7, §13.5).
    """
    monkeypatch.setenv("DAIMYO_JOURNAL", "1")
    _JournalHandler.turn_delay = 8.0
    agent = build_agent({})
    task = {
        **TASK,
        "deadline": deadline_in(2),
        "session": {"id": "01JA0EXK2CHVARG90P8QW3S7D5", "turn": 7, "resumed": False},
    }
    frames = await run(agent, task, timeout=None)
    assert frames[-1]["result"]["status"]["state"] == "failed"


async def test_a_failed_post_does_not_fail_the_task(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMYO_JOURNAL", "1")
    stop = threading.Event()
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 15000))
        listener.listen(8)
        listener.settimeout(0.2)

        def drop() -> None:
            while not stop.is_set():
                try:
                    connection, _ = listener.accept()
                except TimeoutError:
                    continue
                connection.close()

        thread = threading.Thread(target=drop, daemon=True)
        thread.start()
        try:
            agent = build_agent({})
            frames = await run(agent)
            assert final_data(frames) == {"result": {"echo": {"text": "hi"}}}
            await agent.journal_drained()
        finally:
            stop.set()
            thread.join(timeout=5)


def test_task_resume_parsing_exposes_the_resume_scope() -> None:
    scope = TaskScope.model_validate({**TASK, "resume": RESUME})
    assert scope.resume is not None
    assert scope.resume.last_event == 42
    assert scope.resume.journal == "tasks/marrow/echo/2026/10/01J/journal/"
    interrupted = scope.resume.interrupted
    assert [call.id for call in interrupted] == ["t1", "t2"]
    assert all(isinstance(call, InterruptedToolCall) for call in interrupted)
    first = interrupted[0]
    assert first.name == "shell"
    assert first.args == {"command": "deploy"}
    assert first.server == "tools"
    assert first.output == "partial"
    assert TaskResumeScope.model_validate({"lastEvent": 1, "journal": "j/"}).interrupted == []
    # One call from before the list reads as a one-element list.
    single = TaskResumeScope.model_validate(
        {"lastEvent": 1, "journal": "j/", "interrupted": {"id": "t1", "name": "shell"}}
    )
    assert [call.name for call in single.interrupted] == ["shell"]


async def test_ctx_resumed_and_ctx_interrupted() -> None:
    record: dict[str, Any] = {}
    agent = build_agent(record)
    await run(agent, {**TASK, "resume": RESUME})
    assert record["resumed"] is True
    interrupted = record["interrupted"]
    assert [call.name for call in interrupted] == ["shell", "publish"], "every open call is named"
    assert all(isinstance(call, InterruptedToolCall) for call in interrupted)
    record.clear()
    await run(agent)
    assert record["resumed"] is False
    assert record["interrupted"] == []


def test_a_malformed_resume_object_is_rejected() -> None:
    with pytest.raises(ValidationError):
        TaskResumeScope.model_validate({"lastEvent": "x", "journal": "j/"})
    with pytest.raises(ValidationError):
        TaskResumeScope.model_validate({"lastEvent": 1})
    with pytest.raises(ValidationError):
        TaskResumeScope.model_validate({"lastEvent": 1, "journal": "j/", "interrupted": {"id": 2}})
    with pytest.raises(ValidationError):
        TaskResumeScope.model_validate(
            {"lastEvent": 1, "journal": "j/", "interrupted": [{"id": "t1", "name": "shell"}, {"id": 2}]}
        )


async def test_a_malformed_resume_object_is_rejected_on_the_wire() -> None:
    agent = build_agent({})
    app = agent.asgi()
    bad = {**TASK, "resume": {"lastEvent": "x", "journal": "j/"}}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http:
        response = await http.post("/", json=stream_request({"text": "hi"}, task=bad))
    body = response.json()
    assert body["error"]["code"] == -32602
    assert "task is not a valid task context" in body["error"]["message"]


async def test_a_resumed_durable_task_runs_the_resume_hook_with_no_checkpoint() -> None:
    seen: list[tuple[Any, list[Any]]] = []
    agent = build_agent({})

    @agent.on_resume
    async def resume(checkpoint, history):  # noqa: ANN001
        seen.append((checkpoint, history))

    await run(agent, {**TASK, "resume": RESUME})
    assert seen == [(None, [])]
    await run(agent)
    assert len(seen) == 1, "the hook must not run on a first launch"
