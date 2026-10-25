"""Contract tests for the agent app (plan Task 9)."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest

from daimyo_agent_sdk import (
    Agent,
    Blocked,
    MemoryMount,
    Text,
    http_grant_url,
    mcp_servers,
    memory,
    model_base_url,
    task_id,
)
from daimyo_agent_sdk.agent import load_config
from daimyo_agent_sdk.context import (
    TaskContext,
    TaskScope,
    SessionCheckpoint,
    SessionHistoryEntry,
    SessionScope,
)
from daimyo_agent_sdk.events import (
    Artifact,
    Checkpoint,
    Done,
    FileChange,
    Reasoning,
    ToolCall,
    ToolResult,
)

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


def stream_request(input_data: Any, *, operation: str = "say", request_id: Any = 1) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "message/stream",
        "params": {
            "message": {
                "kind": "message",
                "role": "user",
                "messageId": "msg-1",
                "parts": [
                    {
                        "kind": "data",
                        "data": {"operation": operation, "input": input_data, "task": TASK},
                    }
                ],
            }
        },
    }


def build_agent(**kwargs: Any) -> Agent:
    agent = Agent("echo", description="Echoes its input.", config={"voice": "plain"}, **kwargs)

    @agent.operation(
        "say",
        input_schema={"type": "object"},
        output_schema={
            "type": "object",
            "required": ["echo"],
            "properties": {"echo": {}},
        },
        description="Echo the input.",
    )
    async def say(ctx, payload):  # noqa: ANN001
        assert ctx.task.config_version == 7
        assert ctx.config == {"voice": "plain"}
        await ctx.emit(Text(text=json.dumps(payload)))
        delay = payload.get("sleepMs") if isinstance(payload, dict) else None
        if delay:
            try:
                await asyncio.sleep(delay / 1000)
            except asyncio.CancelledError:
                return None
        if ctx.cancelled:
            return None
        return {"echo": payload}

    return agent


async def collect(response: httpx.Response) -> list[dict[str, Any]]:
    frames: list[dict[str, Any]] = []
    async for line in response.aiter_lines():
        if line.startswith("data:"):
            frames.append(json.loads(line.removeprefix("data:").strip()))
    return frames


@pytest.fixture
async def client():
    app = build_agent().asgi()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http:
        yield http


async def test_card_lists_operations(client: httpx.AsyncClient) -> None:
    response = await client.get("/.well-known/agent-card.json")
    assert response.status_code == 200
    card = response.json()
    assert card["protocolVersion"] == "0.3.0"
    assert card["preferredTransport"] == "JSONRPC"
    assert card["capabilities"]["streaming"] is True
    assert [skill["id"] for skill in card["skills"]] == ["say"]
    ready = await client.get("/readyz")
    assert ready.status_code == 200


async def test_stream_yields_status_updates_then_final_result(client: httpx.AsyncClient) -> None:
    async with client.stream("POST", "/", json=stream_request({"text": "hi"})) as response:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        frames = await collect(response)

    kinds = [frame["result"]["kind"] for frame in frames]
    assert kinds[0] == "task"
    assert "status-update" in kinds
    progress = [frame for frame in frames if frame["result"]["kind"] == "status-update" and not frame["result"]["final"]]
    assert progress[-1]["result"]["status"]["state"] == "working"
    event = progress[-1]["result"]["status"]["message"]["parts"][0]["data"]
    assert event == {"type": "text", "text": '{"text": "hi"}'}

    final = frames[-1]["result"]
    assert final["kind"] == "status-update"
    assert final["final"] is True
    assert final["status"]["state"] == "completed"
    assert final["status"]["message"]["parts"][0]["data"] == {"result": {"echo": {"text": "hi"}}}
    artifact = next(frame["result"] for frame in frames if frame["result"]["kind"] == "artifact-update")
    assert artifact["artifact"]["parts"][0]["data"] == {"result": {"echo": {"text": "hi"}}}


async def test_a_quiet_handler_keeps_the_stream_alive_with_comments() -> None:
    # The supervisor reads agent streams with an idle timeout: a handler that
    # emits nothing for a while (a long model call) must still send bytes.
    app = build_agent(keepalive=0.05).asgi()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http:
        async with http.stream("POST", "/", json=stream_request({"sleepMs": 300})) as response:
            lines = [line async for line in response.aiter_lines()]
    assert sum(1 for line in lines if line == ": keepalive") >= 2
    frames = [json.loads(line.removeprefix("data:").strip()) for line in lines if line.startswith("data:")]
    final = frames[-1]["result"]
    assert final["final"] is True
    assert final["status"]["state"] == "completed"

async def test_status_is_busy_while_running() -> None:
    # httpx's ASGI transport buffers a streaming body until the app returns,
    # so /status can only be observed busy from inside the running handler.
    seen: dict[str, str] = {}
    agent = Agent("echo", cancel_grace=0.2)
    app = agent.asgi()

    @agent.operation("say")
    async def say(ctx, payload):  # noqa: ANN001
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as inner:
            seen["during"] = (await inner.get("/status")).json()["state"]
        await ctx.emit(Text(text="working"))
        return {"echo": payload}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http:
        assert (await http.get("/status")).json() == {"state": "idle"}
        async with http.stream("POST", "/", json=stream_request({"text": "hi"})) as response:
            frames = await collect(response)
        assert (await http.get("/status")).json() == {"state": "idle"}
    assert seen["during"] == "busy"
    assert frames[-1]["result"]["final"] is True


async def test_cancel_ends_with_canceled() -> None:
    agent = Agent("echo")
    app = agent.asgi()

    @agent.operation("say")
    async def say(ctx, payload):  # noqa: ANN001
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as inner:
            cancel = await inner.post(
                "/",
                json={"jsonrpc": "2.0", "id": 2, "method": "tasks/cancel", "params": {"id": ctx.task_id}},
            )
            assert cancel.status_code == 200
            assert "error" not in cancel.json()
        while not ctx.cancelled:
            await asyncio.sleep(0.01)
        return None

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http:
        async with http.stream("POST", "/", json=stream_request({"sleepMs": 30000})) as response:
            frames = await collect(response)
        task_id = frames[0]["result"]["id"]
        fetched = await http.post(
            "/",
            json={"jsonrpc": "2.0", "id": 3, "method": "tasks/get", "params": {"id": task_id}},
        )
    final = frames[-1]["result"]
    assert final["final"] is True
    assert final["status"]["state"] == "canceled"
    assert fetched.json()["result"]["status"]["state"] == "canceled"
    assert all(frame["result"]["kind"] != "artifact-update" for frame in frames)
    assert_no_null_data(frames)


async def _cancel_long_task(agent: Agent, started: asyncio.Event, ids: list[str]) -> tuple[list[dict[str, Any]], float]:
    """Start a long task, cancel it from outside, return its frames and the cancel-to-end seconds."""
    app = agent.asgi()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http:

        async def run() -> list[dict[str, Any]]:
            async with http.stream("POST", "/", json=stream_request({"sleepMs": 30000})) as response:
                return await collect(response)

        streaming = asyncio.create_task(run())
        await asyncio.wait_for(started.wait(), 2)
        loop = asyncio.get_running_loop()
        begun = loop.time()
        cancel = await http.post(
            "/",
            json={"jsonrpc": "2.0", "id": 2, "method": "tasks/cancel", "params": {"id": ids[0]}},
        )
        assert "error" not in cancel.json()
        frames = await asyncio.wait_for(streaming, 5)
        return frames, loop.time() - begun


def data_parts(node: Any) -> list[dict[str, Any]]:
    """Every JSON object with ``kind: "data"`` anywhere under ``node``."""
    if isinstance(node, list):
        return [part for item in node for part in data_parts(item)]
    if not isinstance(node, dict):
        return []
    found = [node] if node.get("kind") == "data" else []
    return found + [part for value in node.values() for part in data_parts(value)]


def assert_no_null_data(frames: list[dict[str, Any]]) -> None:
    """A canceled stream never carries a data part without an object (campaign 2 I-D1)."""
    assert all(isinstance(part.get("data"), dict) for part in data_parts(frames))


async def test_cancel_interrupts_a_long_handler() -> None:
    agent = Agent("echo")
    started = asyncio.Event()
    ids: list[str] = []
    seen: dict[str, bool] = {}

    @agent.operation("say")
    async def say(ctx, payload):  # noqa: ANN001
        ids.append(ctx.task_id)
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            seen["cancelled"] = ctx.cancelled
            raise
        return {"echo": payload}

    frames, elapsed = await _cancel_long_task(agent, started, ids)
    assert elapsed < 2
    assert seen == {"cancelled": True}
    final = frames[-1]["result"]
    assert final["final"] is True
    assert final["status"]["state"] == "canceled"
    assert "message" not in final["status"]
    assert all(frame["result"]["kind"] != "artifact-update" for frame in frames)
    assert_no_null_data(frames)


async def test_a_handler_that_swallows_cancel_is_abandoned_after_the_grace() -> None:
    agent = Agent("echo", cancel_grace=0.2)
    started = asyncio.Event()
    ids: list[str] = []

    @agent.operation("say")
    async def say(ctx, payload):  # noqa: ANN001
        ids.append(ctx.task_id)
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await asyncio.sleep(30)
        return {"echo": payload}

    frames, elapsed = await _cancel_long_task(agent, started, ids)
    assert elapsed < 2
    assert frames[-1]["result"]["status"]["state"] == "canceled"
    assert all(frame["result"]["kind"] != "artifact-update" for frame in frames)
    assert_no_null_data(frames)


async def test_blocked_maps_to_blocked_data_part(client: httpx.AsyncClient) -> None:
    agent = Agent("echo")

    @agent.operation("hold")
    async def hold(ctx, payload):  # noqa: ANN001, ARG001
        await ctx.emit(Text(text="waiting"))
        raise Blocked("needs-human", {"field": "approval"})

    app = agent.asgi()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http:
        async with http.stream("POST", "/", json=stream_request({}, operation="hold")) as response:
            frames = await collect(response)
    final = frames[-1]["result"]
    assert final["final"] is True
    assert final["status"]["message"]["parts"][0]["data"] == {
        "blocked": {"reason": "needs-human", "details": {"field": "approval"}}
    }
    artifact = next(frame["result"]["artifact"] for frame in frames if frame["result"]["kind"] == "artifact-update")
    assert artifact["parts"][0]["data"] == {
        "blocked": {"reason": "needs-human", "details": {"field": "approval"}}
    }


async def test_resubscribe_replays_until_terminal() -> None:
    agent = Agent("echo")
    app = agent.asgi()
    holder: dict[str, str] = {}

    @agent.operation("say")
    async def say(ctx, payload):  # noqa: ANN001
        holder["id"] = ctx.task_id
        await ctx.emit(Text(text="one"))
        return {"echo": payload}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http:
        async with http.stream("POST", "/", json=stream_request({"text": "hi"})) as response:
            await collect(response)
        async with http.stream(
            "POST",
            "/",
            json={"jsonrpc": "2.0", "id": 9, "method": "tasks/resubscribe", "params": {"id": holder["id"]}},
        ) as resumed:
            frames = await collect(resumed)
    assert frames[0]["result"]["kind"] == "task"
    assert frames[0]["result"]["id"] == holder["id"]
    assert frames[-1]["result"]["final"] is True
    assert frames[-1]["result"]["status"]["state"] == "completed"


async def test_unknown_task_and_method(client: httpx.AsyncClient) -> None:
    missing = await client.post(
        "/",
        json={"jsonrpc": "2.0", "id": 4, "method": "tasks/get", "params": {"id": "nope"}},
    )
    assert missing.json()["error"]["code"] == -32001
    unknown = await client.post("/", json={"jsonrpc": "2.0", "id": 5, "method": "tasks/foo"})
    assert unknown.json()["error"]["code"] == -32601
    bad = await client.post("/", content=b"not json", headers={"content-type": "application/json"})
    assert bad.json()["error"]["code"] == -32700


def test_task_scope_uses_camel_case_config_version() -> None:
    scope = TaskScope.model_validate(TASK)
    assert scope.config_version == 7
    assert scope.model_dump(by_alias=True)["configVersion"] == 7


def test_event_vocabulary_shapes() -> None:
    events = [
        Text(text="hi"),
        Reasoning(text="because"),
        ToolCall(id="1", name="echo", args={"n": 1}),
        ToolResult(id="1", ok=True, summary="done"),
        FileChange(path="a.txt", kind="create"),
        Artifact(name="out", uri="s3://bucket/out"),
        Checkpoint(label="step", state={"n": 1}),
        Done(result={"ok": True}),
    ]
    types = [event.model_dump()["type"] for event in events]
    assert types == [
        "text",
        "reasoning",
        "tool_call",
        "tool_result",
        "file_change",
        "artifact",
        "checkpoint",
        "done",
    ]


def test_tool_result_content_round_trips_without_changing_old_events() -> None:
    old = {"type": "tool_result", "id": "1", "ok": True, "summary": "done"}
    assert ToolResult.model_validate(old).model_dump() == old
    full = {
        **old,
        "result": [
            {"type": "text", "text": "full result"},
            {"type": "image", "data": "aGVsbG8=", "mimeType": "image/png"},
        ],
        "resultTruncated": True,
    }
    assert ToolResult.model_validate(full).model_dump() == full


def test_environment_accessors(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMYO_TASK_ID", "01J")
    monkeypatch.setenv("DAIMYO_MODEL_BASE_URL", "http://127.0.0.1:15001/v1")
    monkeypatch.setenv("DAIMYO_HTTP_PLAN_ARTIFACTS_URL", "http://127.0.0.1:15004/plan-artifacts")
    monkeypatch.setenv(
        "DAIMYO_MCP_SERVERS",
        '[{"name": "web", "url": "http://127.0.0.1:15006/web/mcp"}]',
    )
    assert task_id() == "01J"
    assert model_base_url() == "http://127.0.0.1:15001/v1"
    assert http_grant_url("plan-artifacts") == "http://127.0.0.1:15004/plan-artifacts"
    assert mcp_servers() == [
        {"name": "web", "url": "http://127.0.0.1:15006/web/mcp"}
    ]


def test_mcp_servers_absent_is_none(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DAIMYO_MCP_SERVERS", raising=False)
    assert mcp_servers() is None


def test_mcp_servers_invalid_json_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMYO_MCP_SERVERS", "not json")
    with pytest.raises(ValueError, match="DAIMYO_MCP_SERVERS"):
        mcp_servers()
    monkeypatch.setenv("DAIMYO_MCP_SERVERS", '[{"name": "web"}]')
    with pytest.raises(ValueError, match="DAIMYO_MCP_SERVERS"):
        mcp_servers()


MEMORY_JSON = [
    {
        "store": "notes",
        "path": "/memory/notes",
        "access": "write",
        "scope": "shared",
        "description": "What the agent has learned about marrow.",
    },
    {"store": "policy", "path": "/memory/policy", "access": "read", "scope": "perUser"},
]
MEMORY_MOUNTS = [
    MemoryMount(
        store="notes",
        path="/memory/notes",
        access="write",
        scope="shared",
        description="What the agent has learned about marrow.",
    ),
    MemoryMount(store="policy", path="/memory/policy", access="read", scope="perUser"),
]


def test_memory_mounts(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMYO_MEMORY", json.dumps(MEMORY_JSON))
    assert memory() == MEMORY_MOUNTS
    monkeypatch.setenv("DAIMYO_MEMORY", "[]")
    assert memory() == []


def test_memory_read_per_user_mount_keeps_its_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DAIMYO_MEMORY", json.dumps([MEMORY_JSON[1]]))
    mounts = memory()
    assert mounts is not None
    (mount,) = mounts
    assert mount.store == "policy"
    assert mount.path == "/memory/policy"
    assert mount.access == "read"
    assert mount.scope == "perUser"
    assert mount.description is None


def test_memory_absent_is_none(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DAIMYO_MEMORY", raising=False)
    assert memory() is None


def test_memory_invalid_json_is_none(monkeypatch: pytest.MonkeyPatch) -> None:
    for raw in (
        "not json",
        '{"store": "notes"}',
        '[{"store": "notes"}]',
        '[{"store": "notes", "path": "/memory/notes", "access": "append",'
        ' "scope": "shared"}]',
        '[{"store": "notes", "path": "/memory/notes", "access": "write",'
        ' "scope": "everyone"}]',
        '[{"store": "notes", "path": "/memory/notes", "access": "write",'
        ' "scope": "shared", "description": 7}]',
    ):
        monkeypatch.setenv("DAIMYO_MEMORY", raw)
        assert memory() is None


def test_context_memory_reads_env(monkeypatch: pytest.MonkeyPatch) -> None:
    ctx = TaskContext(
        TaskScope.model_validate(TASK),
        {},
        job=False,
        events=asyncio.Queue(),
        cancel=asyncio.Event(),
        task_id="t",
    )
    monkeypatch.setenv("DAIMYO_MEMORY", json.dumps(MEMORY_JSON))
    assert ctx.memory == MEMORY_MOUNTS
    monkeypatch.delenv("DAIMYO_MEMORY")
    assert ctx.memory is None


async def test_job_mode_hides_model_base_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMYO_MODEL_BASE_URL", "http://127.0.0.1:15001/v1")
    seen: dict[str, Any] = {}

    agent = Agent("job", job=True)

    @agent.operation("run")
    async def run(ctx, payload):  # noqa: ANN001, ARG001
        seen["model"] = ctx.model_base_url
        return {"ok": True}

    app = agent.asgi()

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http:
        async with http.stream("POST", "/", json=stream_request({}, operation="run")) as response:
            await collect(response)
    assert seen["model"] is None


def test_load_config_reads_bundle(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    bundle = tmp_path / "bundle.json"
    bundle.write_text('{"voice": "plain"}', encoding="utf-8")
    monkeypatch.setenv("DAIMYO_CONFIG", str(bundle))
    assert load_config() == {"voice": "plain"}
    assert load_config(path=str(bundle)) == {"voice": "plain"}

SESSION = {
    "id": "01JA0EXK2CHVARG90P8QW3S7D5",
    "turn": 7,
    "resumed": True,
    "checkpoint": {"label": "plan-drafted", "state": {}},
    "history": [
        {"turn": 6, "role": "user", "input": {}},
        {"turn": 6, "role": "agent", "result": {}},
    ],
}


def session_request(*, resumed: bool = True, session: dict[str, Any] | None = None) -> dict[str, Any]:
    body = stream_request({"text": "hi"})
    task = dict(body["params"]["message"]["parts"][0]["data"]["task"])
    task["session"] = SESSION if session is None else session
    task["session"] = dict(task["session"])
    task["session"]["resumed"] = resumed
    body["params"]["message"]["parts"][0]["data"]["task"] = task
    return body


def test_session_scope_matches_11a4_exactly() -> None:
    scope = SessionScope.model_validate(SESSION)
    assert scope.id == "01JA0EXK2CHVARG90P8QW3S7D5"
    assert scope.turn == 7
    assert scope.resumed is True
    assert scope.checkpoint is not None
    assert scope.checkpoint.label == "plan-drafted"
    assert scope.checkpoint.state == {}
    assert [(entry.turn, entry.role) for entry in scope.history] == [(6, "user"), (6, "agent")]
    assert scope.history[0].input == {}
    assert scope.history[1].result == {}
    assert scope.model_dump(exclude_none=True) == SESSION


async def test_ctx_session_is_none_for_one_shot_tasks() -> None:
    seen: dict[str, Any] = {}
    agent = Agent("echo")

    @agent.operation("say")
    async def say(ctx: TaskContext, payload: Any) -> Any:
        seen["session"] = ctx.session
        return {"echo": payload}

    app = agent.asgi()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http:
        async with http.stream("POST", "/", json=stream_request({"text": "hi"})) as response:
            frames = await collect(response)
    assert frames[-1]["result"]["final"] is True
    assert seen["session"] is None


async def test_on_resume_runs_only_when_resumed() -> None:
    seen: dict[str, Any] = {}
    agent = Agent("echo")

    @agent.on_resume
    async def resume(
        checkpoint: SessionCheckpoint | None, history: list[SessionHistoryEntry]
    ) -> None:
        seen["checkpoint"] = checkpoint
        seen["history"] = history

    @agent.operation("say")
    async def say(ctx: TaskContext, payload: Any) -> Any:
        seen.setdefault("sessions", []).append(ctx.session)
        return {"echo": payload}

    app = agent.asgi()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http:
        async with http.stream("POST", "/", json=session_request(resumed=True)) as response:
            await collect(response)
        assert seen["checkpoint"].label == "plan-drafted"
        assert seen["checkpoint"].state == {}
        assert [entry.role for entry in seen["history"]] == ["user", "agent"]
        resumed_session = seen["sessions"][-1]
        assert resumed_session is not None
        assert resumed_session.id == "01JA0EXK2CHVARG90P8QW3S7D5"
        assert resumed_session.turn == 7
        assert resumed_session.resumed is True

        del seen["checkpoint"]
        del seen["history"]
        async with http.stream("POST", "/", json=session_request(resumed=False)) as response:
            await collect(response)
        assert "checkpoint" not in seen, "the hook must not run when resumed is false"
        assert seen["sessions"][-1].resumed is False


async def test_history_stays_available_without_a_hook() -> None:
    seen: dict[str, Any] = {}
    agent = Agent("echo")

    @agent.operation("say")
    async def say(ctx: TaskContext, payload: Any) -> Any:
        seen["history"] = ctx.session.history if ctx.session else None
        return {"echo": payload}

    app = agent.asgi()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http:
        async with http.stream("POST", "/", json=session_request(resumed=True)) as response:
            await collect(response)
    assert seen["history"] is not None
    assert [entry.role for entry in seen["history"]] == ["user", "agent"]
