"""The agent application: spec §13.1 served as a Starlette app.

``a2a-sdk`` 0.3.x speaks a newer protocol revision than the pinned A2A 0.3.0
JSON-RPC binding (spec §22), so this server implements that surface directly:
``message/stream``, ``tasks/get``, ``tasks/cancel``, and ``tasks/resubscribe``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import httpx
import jsonschema
from pydantic import ValidationError
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route

from daimyo_agent_sdk import a2a
from daimyo_agent_sdk.context import (
    TaskContext,
    TaskScope,
    SessionCheckpoint,
    SessionHistoryEntry,
    terminal_data,
)
from daimyo_agent_sdk.env import journal_enabled, journal_url
from daimyo_agent_sdk.events import Blocked

Handler = Callable[[TaskContext, Any], Awaitable[Any]]

#: Seconds a canceled handler has to unwind after its CancelledError before
#: the SDK sends the canceled terminal without it: well inside the contract's
#: 60 s (spec §13.5), so the terminal never races the caller's bound.
CANCEL_GRACE_SECONDS = 10.0

#: Seconds a journal call waits to connect to the sidecar (§8.7): it is on
#: loopback, so this only bounds a sidecar that never came up.
JOURNAL_CONNECT_SECONDS = 5.0

#: Seconds between SSE keepalive comments on a quiet event stream. The
#: supervisor reads agent streams with a 300 s idle timeout (a liveness check),
#: so a handler busy for minutes without events (a long model call) must still
#: keep bytes flowing; the TypeScript SDK uses the same 15 s.
KEEPALIVE_SECONDS = 15.0

#: A resume hook: ``on_resume(checkpoint, history)`` runs before the handler
#: when ``session.resumed`` is true (spec §11a.4).
ResumeHook = Callable[
    [SessionCheckpoint | None, list[SessionHistoryEntry]], Awaitable[None]
]


def _deadline_timestamp(deadline: str) -> float | None:
    """The task's deadline (§13.5) as a unix timestamp; ``None`` when the
    value is missing or not an aware RFC 3339 time."""
    try:
        parsed = datetime.fromisoformat(deadline)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.timestamp()


def _journal_timeout(task: "_Task") -> httpx.Timeout:
    """The timeout of a journal call to the sidecar (§8.7).

    The sidecar may hold the journal's lock for as long as a real archive
    takes — after a large turn, minutes — so the call has no read timeout:
    waiting is correct, while httpx's 5 s default would read it as failure
    and kill the turn. Connecting stays bounded (the sidecar is on
    loopback), and so does the whole call, by the task's deadline while one
    is still ahead. A task already past its deadline waits like the rest of
    the turn does; the pod's supervisor is what ends it.
    """
    if task.deadline is not None:
        remaining = task.deadline - time.time()
        if remaining > 0:
            return httpx.Timeout(remaining, connect=JOURNAL_CONNECT_SECONDS)
    return httpx.Timeout(None, connect=JOURNAL_CONNECT_SECONDS)


@dataclass
class Operation:
    """One operation the agent card advertises and the server dispatches."""
    name: str
    handler: Handler
    input_schema: dict[str, Any]
    output_schema: dict[str, Any]
    description: str = ""
    job: bool = False


@dataclass
class _Task:
    """One accepted A2A task and everything a subscriber needs to follow it."""

    id: str
    context_id: str
    request_id: Any
    user_message: dict[str, Any]
    state: str = a2a.STATE_SUBMITTED
    status: dict[str, Any] = field(default_factory=dict)
    history: list[dict[str, Any]] = field(default_factory=list)
    artifacts: list[dict[str, Any]] = field(default_factory=list)
    frames: list[bytes] = field(default_factory=list)
    subscribers: list[asyncio.Queue[bytes | None]] = field(default_factory=list)
    cancel: asyncio.Event = field(default_factory=asyncio.Event)
    done: asyncio.Event = field(default_factory=asyncio.Event)
    worker: asyncio.Task[None] | None = None
    turn: int | None = None  # the session turn, for the journal (§8.7)
    deadline: float | None = None  # the task deadline (§13.5) as a unix timestamp

    def snapshot(self) -> dict[str, Any]:
        return a2a.task_object(
            task_id=self.id,
            context_id=self.context_id,
            status=self.status,
            history=self.history,
            artifacts=self.artifacts or None,
        )


class Agent:
    """A Daimyo agent: operations plus the A2A 0.3.0 JSON-RPC server.

    Register operations with :meth:`operation` before serving. The ASGI app is
    :meth:`asgi`; :meth:`serve` runs it on port 8080. ``job=True`` is job mode
    (spec §13.6): the same contract with no model endpoint exposed.
    """

    def __init__(
        self,
        name: str,
        *,
        description: str = "",
        version: str = "0.1.0",
        url: str = "http://127.0.0.1:8080/",
        config: Any = None,
        job: bool = False,
        cancel_grace: float = CANCEL_GRACE_SECONDS,
        keepalive: float = KEEPALIVE_SECONDS,
    ) -> None:
        self.name = name
        self.description = description
        self.version = version
        self.url = url
        self._config = config
        self._job = job
        self._cancel_grace = cancel_grace
        self._keepalive = keepalive
        self._operations: dict[str, Operation] = {}
        self._tasks: dict[str, _Task] = {}
        self._lock = asyncio.Lock()
        self._on_resume: ResumeHook | None = None
        self._journal_posts: set[asyncio.Task[None]] = set()

    def on_resume(self, hook: ResumeHook) -> ResumeHook:
        """Register the ``on_resume(checkpoint, history)`` hook (spec §11a.4).

        The hook runs before the operation handler when the incoming
        message carries a session with ``resumed`` true, or when a durable
        task is relaunched from its journal (spec §8.7) — then with no
        checkpoint and an empty history. Without a hook,
        ``history`` stays available to the handler on ``ctx.session``.
        """
        self._on_resume = hook
        return hook

    def operation(
        self,
        name: str,
        *,
        input_schema: dict[str, Any] | None = None,
        output_schema: dict[str, Any] | None = None,
        description: str = "",
        job: bool | None = None,
    ) -> Callable[[Handler], Handler]:
        """Register ``name`` and return the decorator for its async handler.

        The handler receives ``(ctx, input)`` and returns the result. Raising
        :class:`Blocked` reports that the operation cannot finish. ``job``
        overrides the agent's mode for this operation only.
        """

        def decorate(handler: Handler) -> Handler:
            if name in self._operations:
                raise ValueError(f"operation {name!r} is already registered")
            self._operations[name] = Operation(
                name=name,
                handler=handler,
                input_schema=input_schema or {},
                output_schema=output_schema or {},
                description=description or f"Operation {name}.",
                job=self._job if job is None else job,
            )
            return handler

        return decorate

    @property
    def operations(self) -> dict[str, Operation]:
        """The registered operations, keyed by name."""
        return dict(self._operations)

    def card(self) -> dict[str, Any]:
        """The A2A agent card; one skill per operation (spec §13.1)."""
        skills = [
            {
                "id": op.name,
                "name": op.name,
                "description": op.description,
                "tags": ["job" if op.job else "agent"],
                "examples": [],
            }
            for op in self._operations.values()
        ]
        return {
            "protocolVersion": "0.3.0",
            "name": self.name,
            "description": self.description,
            "url": self.url,
            "preferredTransport": "JSONRPC",
            "version": self.version,
            "capabilities": {"streaming": True, "pushNotifications": False},
            "defaultInputModes": ["application/json"],
            "defaultOutputModes": ["application/json"],
            "skills": skills,
        }

    def _busy(self) -> bool:
        return any(not task.done.is_set() for task in self._tasks.values())

    def asgi(self) -> Starlette:
        """The Starlette application serving spec §13.1."""
        agent = self

        async def readyz(_: Request) -> Response:
            return Response(status_code=200)

        async def status(_: Request) -> JSONResponse:
            state = "busy" if agent._busy() else "idle"
            return JSONResponse({"state": state})

        async def agent_card(_: Request) -> JSONResponse:
            return JSONResponse(agent.card())

        async def rpc(request: Request) -> Response:
            return await agent._rpc(request)

        return Starlette(
            routes=[
                Route("/readyz", readyz, methods=["GET"]),
                Route("/status", status, methods=["GET"]),
                Route("/.well-known/agent-card.json", agent_card, methods=["GET"]),
                Route("/", rpc, methods=["POST"]),
            ]
        )

    def serve(self, host: str = "0.0.0.0", port: int = 8080) -> None:
        """Serve the agent until interrupted."""
        import uvicorn

        uvicorn.run(self.asgi(), host=host, port=port)

    async def _rpc(self, request: Request) -> Response:
        try:
            body = await request.json()
        except json.JSONDecodeError:
            return JSONResponse(a2a.failure(None, a2a.CODE_PARSE_ERROR, "Invalid JSON payload"))
        if not isinstance(body, dict) or body.get("jsonrpc") != a2a.JSONRPC or "method" not in body:
            return JSONResponse(
                a2a.failure(body.get("id") if isinstance(body, dict) else None, a2a.CODE_INVALID_REQUEST, "Invalid JSON-RPC Request")
            )
        request_id = body.get("id")
        method = body["method"]
        params = body.get("params") or {}
        if not isinstance(params, dict):
            return JSONResponse(a2a.failure(request_id, a2a.CODE_INVALID_PARAMS, "Invalid method parameters"))
        if method == a2a.METHOD_MESSAGE_STREAM:
            return await self._message_stream(request_id, params)
        if method == a2a.METHOD_TASKS_GET:
            return await self._tasks_get(request_id, params)
        if method == a2a.METHOD_TASKS_CANCEL:
            return await self._tasks_cancel(request_id, params)
        if method == a2a.METHOD_TASKS_RESUBSCRIBE:
            return await self._tasks_resubscribe(request_id, params)
        return JSONResponse(a2a.failure(request_id, a2a.CODE_METHOD_NOT_FOUND, "Method not found"))

    async def _message_stream(self, request_id: Any, params: dict[str, Any]) -> Response:
        try:
            incoming, scope, payload = self._parse_message(params)
        except _ParamError as exc:
            return JSONResponse(a2a.failure(request_id, a2a.CODE_INVALID_PARAMS, str(exc)))
        operation = self._operations.get(payload["operation"])
        if operation is None:
            return JSONResponse(
                a2a.failure(request_id, a2a.CODE_INVALID_PARAMS, f"Unknown operation {payload['operation']!r}")
            )
        if operation.input_schema and not _valid(operation.input_schema, payload["input"]):
            return JSONResponse(a2a.failure(request_id, a2a.CODE_INVALID_PARAMS, "Input does not match the operation schema"))

        task_id = str(uuid.uuid4())
        context_id = incoming.get("contextId") or str(uuid.uuid4())
        user_message = dict(incoming)
        user_message["taskId"] = task_id
        user_message["contextId"] = context_id
        task = _Task(
            id=task_id,
            context_id=context_id,
            request_id=request_id,
            user_message=user_message,
            history=[user_message],
            status=a2a.task_status(a2a.STATE_SUBMITTED),
            turn=scope.session.turn if scope.session is not None else None,
            deadline=_deadline_timestamp(scope.deadline),
        )
        async with self._lock:
            self._tasks[task_id] = task
        task.worker = asyncio.create_task(self._run(task, operation, scope, payload["input"]))
        return self._stream(task, replay=True)

    def _parse_message(self, params: dict[str, Any]) -> tuple[dict[str, Any], TaskScope, dict[str, Any]]:
        message = params.get("message")
        if not isinstance(message, dict) or message.get("kind") not in (None, a2a.KIND_MESSAGE):
            raise _ParamError("message/stream requires a message")
        parts = message.get("parts")
        if not isinstance(parts, list) or len(parts) != 1 or not isinstance(parts[0], dict):
            raise _ParamError("the message must have a single data part")
        part = parts[0]
        if part.get("kind") != "data" or not isinstance(part.get("data"), dict):
            raise _ParamError("the message must have a single data part")
        data = part["data"]
        for key in ("operation", "input", "task"):
            if key not in data:
                raise _ParamError(f"the data part is missing {key!r}")
        if not isinstance(data["operation"], str):
            raise _ParamError("operation must be a string")
        try:
            scope = TaskScope.model_validate(data["task"])
        except ValidationError as exc:
            raise _ParamError(f"task is not a valid task context: {exc.errors()[0]['msg']}") from exc
        return message, scope, data

    def _stream(self, task: _Task, *, replay: bool) -> Response:
        queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        if replay:
            for frame in task.frames:
                queue.put_nowait(frame)
            if task.done.is_set():
                queue.put_nowait(None)
        task.subscribers.append(queue)

        async def body() -> AsyncIterator[bytes]:
            try:
                while True:
                    try:
                        frame = await asyncio.wait_for(queue.get(), timeout=self._keepalive)
                    except TimeoutError:
                        # An SSE comment: ignored by clients, but it keeps the
                        # supervisor's idle read timeout from firing (§13.4).
                        yield b": keepalive\n\n"
                        continue
                    if frame is None:
                        return
                    yield frame
            finally:
                if queue in task.subscribers:
                    task.subscribers.remove(queue)

        return StreamingResponse(body(), status_code=200, media_type="text/event-stream")

    async def _publish(self, task: _Task, result: dict[str, Any]) -> None:
        frame = a2a.sse(task.request_id, result)
        task.frames.append(frame)
        for queue in list(task.subscribers):
            await queue.put(frame)

    async def _finish(self, task: _Task) -> None:
        task.done.set()
        for queue in list(task.subscribers):
            await queue.put(None)

    async def _set_status(self, task: _Task, state: str, status_message: dict[str, Any] | None, *, final: bool) -> None:
        task.state = state
        task.status = a2a.task_status(state, status_message)
        await self._publish(
            task,
            a2a.status_update(
                task_id=task.id,
                context_id=task.context_id,
                status=task.status,
                final=final,
            ),
        )

    async def _run(self, task: _Task, operation: Operation, scope: TaskScope, payload: Any) -> None:
        events: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        ctx = TaskContext(scope, self._config, job=operation.job, events=events, cancel=task.cancel, task_id=task.id)
        await self._publish(task, task.snapshot())
        await self._set_status(task, a2a.STATE_WORKING, None, final=False)
        outcome: dict[str, Any] = {}

        async def drive() -> None:
            try:
                # The turn's state starts from what the previous turn left, before
                # its CLI writes anything (§8.7).
                if task.turn is not None:
                    await self._journal_turn(task)
                session = scope.session
                if self._on_resume is not None:
                    if session is not None and session.resumed:
                        await self._on_resume(session.checkpoint, session.history)
                    elif scope.resume is not None:
                        # A durable task relaunched from its journal (§8.7):
                        # no session checkpoint, and the transcript is the
                        # restored workspace.
                        await self._on_resume(None, [])
                result = await operation.handler(ctx, payload)
            except Blocked as blocked:
                outcome["blocked"] = blocked
                return
            except asyncio.CancelledError:
                outcome["canceled"] = True
                return
            except Exception as exc:  # noqa: BLE001 — an agent failure is a terminal task state
                if task.cancel.is_set():
                    outcome["canceled"] = True
                    return
                outcome["failed"] = str(exc) or exc.__class__.__name__
                return
            if task.cancel.is_set():
                outcome["canceled"] = True
                return
            if operation.output_schema and not _valid(operation.output_schema, result):
                outcome["failed"] = "result does not match the operation output schema"
                return
            outcome["result"] = result

        worker = asyncio.create_task(drive())
        try:
            while not worker.done():
                event = await self._next_event(events, task, worker)
                if event is not None:
                    await self._emit_progress(task, event)
                if task.cancel.is_set():
                    await self._interrupt(worker)
                    break
            if worker.done():
                with contextlib.suppress(asyncio.CancelledError):
                    await worker
                final = outcome
            else:
                # An abandoned handler may still write `outcome`; it no longer counts.
                final = {"canceled": True}
            await self._drain(task, events)
            if worker.done() and task.turn is not None:
                # The state the finished turn left is archived under its turn (§8.7).
                await self._journal_sync(task)
            await self._close(task, final)
        finally:
            task.done.set()

    async def _interrupt(self, worker: asyncio.Task[None]) -> None:
        """Cancel the handler and give it the grace to unwind (spec §13.5).

        The handler sees :class:`asyncio.CancelledError` at its current await,
        with ``ctx.cancelled`` already true. One that swallows the error and
        keeps going is cancelled again after the grace and abandoned: the
        canceled terminal does not wait for it.
        """
        worker.cancel()
        await asyncio.wait({worker}, timeout=self._cancel_grace)
        if not worker.done():
            worker.cancel()

    async def _next_event(
        self,
        events: asyncio.Queue[dict[str, Any] | None],
        task: _Task,
        worker: asyncio.Task[None],
    ) -> dict[str, Any] | None:
        """The next progress event, or ``None`` when the handler finishes or is canceled."""
        while not worker.done():
            try:
                return await asyncio.wait_for(events.get(), timeout=0.05)
            except TimeoutError:
                if task.cancel.is_set():
                    return None
        return None

    async def _drain(self, task: _Task, events: asyncio.Queue[dict[str, Any] | None]) -> None:
        while True:
            try:
                event = events.get_nowait()
            except asyncio.QueueEmpty:
                return
            if event is not None:
                await self._emit_progress(task, event)

    async def _emit_progress(self, task: _Task, event: dict[str, Any]) -> None:
        status_message = a2a.message(
            role="agent",
            parts=[a2a.data_part(event)],
            message_id=str(uuid.uuid4()),
            task_id=task.id,
            context_id=task.context_id,
        )
        task.history.append(status_message)
        await self._set_status(task, a2a.STATE_WORKING, status_message, final=False)
        self._journal(task, event)

    def _journal(self, task: _Task, event: dict[str, Any]) -> None:
        """Post one event to the sidecar's journal (§8.7), fire-and-forget.

        The sidecar assigns the sequence and streams the event to the org
        bucket; a pod that does not journal (``DAIMYO_JOURNAL`` unset) posts
        nothing. A failed post is dropped: the journal is a recovery point,
        not a delivery guarantee — the A2A stream above is what the engine
        relays.
        """
        if not journal_enabled():
            return
        post = asyncio.create_task(self._post_journal(task, event))
        self._journal_posts.add(post)
        post.add_done_callback(self._journal_posts.discard)

    async def journal_drained(self) -> None:
        """Resolve once every journal post so far has landed (§8.7); a test seam."""
        while self._journal_posts:
            await asyncio.gather(*self._journal_posts, return_exceptions=True)

    async def _post_journal(self, task: _Task, event: dict[str, Any]) -> None:
        body = json.dumps([{"turn": task.turn, "event": event}])
        try:
            async with httpx.AsyncClient(timeout=_journal_timeout(task)) as client:
                await client.post(
                    journal_url(),
                    content=body,
                    headers={"content-type": "application/json"},
                )
        except Exception:  # noqa: BLE001 — a failed post is dropped (§8.7)
            pass

    async def _journal_turn(self, task: _Task) -> None:
        """Start a session turn in the journal (§8.7).

        Waits for the posts of the turns before it, then has the sidecar
        archive what they left and tag what follows with the turn. A turn the
        journal cannot start does not run — but a sidecar that is slow to
        start it is waited for, not failed (see :func:`_journal_timeout`).
        """
        if not journal_enabled():
            return
        await self.journal_drained()
        async with httpx.AsyncClient(timeout=_journal_timeout(task)) as client:
            response = await client.post(journal_url("turn"), json={"turn": task.turn})
        if response.status_code >= 300:
            raise RuntimeError(f"the journal did not start turn {task.turn}: HTTP {response.status_code}")

    async def _journal_sync(self, task: _Task) -> None:
        """Archive the state a finished turn left (§8.7); best effort, since the sidecar's interval sync retries."""
        if not journal_enabled():
            return
        await self.journal_drained()
        try:
            async with httpx.AsyncClient(timeout=_journal_timeout(task)) as client:
                await client.post(journal_url("sync"))
        except Exception:  # noqa: BLE001 — the sidecar's interval sync retries (§8.7)
            pass

    async def _close(self, task: _Task, outcome: dict[str, Any]) -> None:
        if "canceled" in outcome or (task.cancel.is_set() and "result" not in outcome and "blocked" not in outcome):
            # A canceled task has no terminal payload: the final status alone
            # ends it, with no message and no result artifact.
            await self._set_status(task, a2a.STATE_CANCELED, None, final=True)
            await self._finish(task)
            return
        if "blocked" in outcome:
            state = a2a.STATE_COMPLETED
            blocked: Blocked = outcome["blocked"]
            data = terminal_data(blocked=blocked)
        elif "failed" in outcome:
            state = a2a.STATE_FAILED
            data = {"message": outcome["failed"]}
        else:
            state = a2a.STATE_COMPLETED
            data = terminal_data(result=outcome.get("result"))

        # The final status data part is the terminal payload itself
        # ({"result"} or {"blocked"}), which is what the engine decodes.
        # A `done` vocabulary event is not also sent: the contract treats it
        # as the terminal payload, and a non-final `done` is a contract error.
        done_message = a2a.message(
            role="agent",
            parts=[a2a.data_part(data)],
            message_id=str(uuid.uuid4()),
            task_id=task.id,
            context_id=task.context_id,
        )
        task.history.append(done_message)
        artifact = a2a.result_artifact(task.id, data)
        task.artifacts.append(artifact)
        await self._publish(
            task,
            a2a.artifact_update(task_id=task.id, context_id=task.context_id, artifact=artifact),
        )
        await self._set_status(task, state, done_message, final=True)
        await self._finish(task)

    async def _tasks_get(self, request_id: Any, params: dict[str, Any]) -> JSONResponse:
        task = self._tasks.get(params.get("id"))
        if task is None:
            return JSONResponse(a2a.failure(request_id, a2a.CODE_TASK_NOT_FOUND, "Task not found"))
        return JSONResponse(a2a.success(request_id, task.snapshot()))

    async def _tasks_cancel(self, request_id: Any, params: dict[str, Any]) -> JSONResponse:
        task = self._tasks.get(params.get("id"))
        if task is None:
            return JSONResponse(a2a.failure(request_id, a2a.CODE_TASK_NOT_FOUND, "Task not found"))
        if task.state in a2a.TERMINAL_STATES:
            return JSONResponse(a2a.failure(request_id, a2a.CODE_TASK_NOT_CANCELABLE, "Task cannot be canceled"))
        task.cancel.set()
        return JSONResponse(a2a.success(request_id, task.snapshot()))

    async def _tasks_resubscribe(self, request_id: Any, params: dict[str, Any]) -> Response:
        task = self._tasks.get(params.get("id"))
        if task is None:
            return JSONResponse(a2a.failure(request_id, a2a.CODE_TASK_NOT_FOUND, "Task not found"))
        task.request_id = request_id
        return self._stream(task, replay=True)


class _ParamError(Exception):
    """``params`` failed validation; mapped to JSON-RPC ``-32602``."""


def _valid(schema: dict[str, Any], instance: Any) -> bool:
    try:
        jsonschema.validate(instance, schema)
    except jsonschema.ValidationError:
        return False
    return True


def load_config(path: str | None = None) -> Any:
    """Load the config bundle from ``path`` or ``DAIMYO_CONFIG``.

    Returns ``None`` when no bundle is configured. A missing file is an error:
    the launcher always mounts the bundle the environment names.
    """
    import os

    from daimyo_agent_sdk.env import CONFIG

    bundle = path or os.environ.get(CONFIG)
    if not bundle:
        return None
    with open(bundle, encoding="utf-8") as handle:
        return json.load(handle)


def app_from(agent: Agent) -> Starlette:
    """Return ``agent``'s ASGI app. Present so a module can do ``app = app_from(agent)``."""
    return agent.asgi()
