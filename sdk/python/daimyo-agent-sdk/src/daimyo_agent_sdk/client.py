"""Clients for the sidecar Daimyo API (``DAIMYO_API_URL``).

:class:`SandboxClient` covers sandboxes (spec §10.1): create, exec, single-file
and archive transfer, delete. :class:`AgentClient` calls another agent's
operation (spec §14.1) and optionally follows the child task to its terminal
state. Both are synchronous ``httpx`` clients; call them from
:func:`asyncio.to_thread` inside async handlers.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Iterator, Sequence
from typing import Any
from urllib.parse import quote

import httpx

from daimyo_agent_sdk.env import api_url

#: Task states after which no further transition is legal (spec §8.1).
TERMINAL_STATES = frozenset(
    {
        "succeeded",
        "needs_review",
        "failed",
        "canceled",
        "timed_out",
        "lost",
        "rejected",
    }
)

_TASK_STATE_EVENT = "daimyo.task.state.v1"


def _base_url(explicit: str | None) -> str:
    base = explicit if explicit is not None else api_url()
    if not base:
        raise RuntimeError("DAIMYO_API_URL is not set and no base_url was given")
    return base.rstrip("/")


def _quote(value: str) -> str:
    return quote(value, safe="")


def _quote_path(path: str) -> str:
    return "/".join(quote(part, safe="") for part in path.split("/"))


def _parse_agent(agent: str) -> tuple[str, str, str]:
    parts = agent.split("/")
    if len(parts) != 3 or not all(parts):
        raise ValueError(f"agent must look like 'org/project/name', got {agent!r}")
    return parts[0], parts[1], parts[2]


class AgentCallError(RuntimeError):
    """A waited-for agent call ended in a non-success terminal state.

    :attr:`state` is the terminal task state; :attr:`task` is the terminal task
    document, which carries ``blocked`` for ``needs_review`` tasks.
    """

    def __init__(self, state: str, task: dict[str, Any]) -> None:
        super().__init__(f"agent call ended in state {state!r}")
        self.state = state
        self.task = task


class SandboxClient:
    """Sandboxes over the sidecar Daimyo API (spec §10.1).

    ``org`` names the organization that owns created sandboxes; ``create``
    raises when it is missing.
    """

    def __init__(
        self,
        base_url: str | None = None,
        org: str | None = None,
        *,
        transport: httpx.BaseTransport | None = None,
        timeout: float | None = None,
    ) -> None:
        self._base = _base_url(base_url)
        self._org = org or ""
        self._client = httpx.Client(base_url=self._base, transport=transport, timeout=timeout)

    def close(self) -> None:
        """Releases the underlying connection pool."""
        self._client.close()

    def __enter__(self) -> SandboxClient:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def create(
        self,
        class_: str,
        ttl: str | None = None,
        labels: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
        image: str | None = None,
    ) -> dict[str, Any]:
        """``POST /v1/orgs/{org}/sandboxes``; idempotent on ``Idempotency-Key``.

        A key is generated when ``idempotency_key`` is absent because the API
        requires the header. ``image`` (``<repository>@sha256:<64 hex>``) is
        required for a class with ``imageRepository`` and refused for a
        fixed-image class.
        """
        if not self._org:
            raise RuntimeError("SandboxClient needs org=... to create sandboxes")
        body: dict[str, Any] = {"class": class_}
        if image is not None:
            body["image"] = image
        if ttl is not None:
            body["ttl"] = ttl
        if labels is not None:
            body["labels"] = labels
        headers = {"Idempotency-Key": idempotency_key or str(uuid.uuid4())}
        response = self._client.post(
            f"/v1/orgs/{_quote(self._org)}/sandboxes", json=body, headers=headers
        )
        response.raise_for_status()
        return response.json()

    def get(self, id: str) -> dict[str, Any]:
        """``GET /v1/sandboxes/{id}`` — state, class, owner, expiry."""
        response = self._client.get(f"/v1/sandboxes/{_quote(id)}")
        response.raise_for_status()
        return response.json()

    def exec(
        self,
        id: str,
        command: Sequence[str],
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        timeout_seconds: int | None = None,
        stdin: bool | bytes | str | None = None,
    ) -> Iterator[dict[str, Any]]:
        """``POST /v1/sandboxes/{id}/exec`` — yields one dict per SSE event.

        ``stdin`` is presence-only (the JSON exec body carries ``stdin: bool``,
        not bytes): anything other than ``None``/``False`` attaches stdin to
        the command. Stream input bytes through :meth:`write_file` instead.
        """
        body: dict[str, Any] = {
            "command": list(command),
            "stdin": stdin is not None and stdin is not False,
        }
        if cwd is not None:
            body["cwd"] = cwd
        if env is not None:
            body["env"] = dict(env)
        if timeout_seconds is not None:
            body["timeoutSeconds"] = timeout_seconds
        with self._client.stream("POST", f"/v1/sandboxes/{_quote(id)}/exec", json=body) as response:
            response.raise_for_status()
            data_lines: list[str] = []
            for line in response.iter_lines():
                if line:
                    if line.startswith("data:"):
                        data_lines.append(line[5:].strip())
                    continue
                if not data_lines:
                    continue
                payload = json.loads("\n".join(data_lines))
                data_lines = []
                if isinstance(payload, dict):
                    yield payload

    def read_file(self, id: str, path: str) -> bytes:
        """``GET /v1/sandboxes/{id}/files/{path}`` — paths relative to ``/workspace``."""
        response = self._client.get(f"/v1/sandboxes/{_quote(id)}/files/{_quote_path(path)}")
        response.raise_for_status()
        return response.content

    def write_file(self, id: str, path: str, data: bytes | str) -> None:
        """``PUT /v1/sandboxes/{id}/files/{path}``."""
        response = self._client.put(
            f"/v1/sandboxes/{_quote(id)}/files/{_quote_path(path)}", content=data
        )
        response.raise_for_status()

    def put_archive(self, id: str, data: bytes, path: str | None = None) -> None:
        """``PUT /v1/sandboxes/{id}/archive?path=`` — uploads a tar stream."""
        params = {"path": path} if path is not None else None
        response = self._client.put(
            f"/v1/sandboxes/{_quote(id)}/archive",
            params=params,
            content=data,
            headers={"content-type": "application/octet-stream"},
        )
        response.raise_for_status()

    def get_archive(self, id: str, path: str | None = None) -> bytes:
        """``GET /v1/sandboxes/{id}/archive?path=`` — downloads a tar stream."""
        params = {"path": path} if path is not None else None
        response = self._client.get(f"/v1/sandboxes/{_quote(id)}/archive", params=params)
        response.raise_for_status()
        return response.content

    def delete(self, id: str) -> None:
        """``DELETE /v1/sandboxes/{id}``."""
        response = self._client.delete(f"/v1/sandboxes/{_quote(id)}")
        response.raise_for_status()


class AgentClient:
    """Calls another agent's operation through the Daimyo API (spec §14.1)."""

    def __init__(
        self,
        base_url: str | None = None,
        *,
        transport: httpx.BaseTransport | None = None,
        timeout: float | None = None,
    ) -> None:
        self._base = _base_url(base_url)
        self._client = httpx.Client(base_url=self._base, transport=transport, timeout=timeout)

    def close(self) -> None:
        """Releases the underlying connection pool."""
        self._client.close()

    def __enter__(self) -> AgentClient:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def start_task(
        self,
        agent: str,
        operation: str,
        input: dict[str, Any],
        *,
        endpoint: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """``POST .../operations/{op}/tasks``; ``agent`` is ``org/project/name``.

        A key is generated when ``idempotency_key`` is absent because the API
        requires the header.
        """
        org, project, name = _parse_agent(agent)
        body: dict[str, Any] = {"input": input}
        if endpoint is not None:
            body["endpoint"] = endpoint
        headers = {"Idempotency-Key": idempotency_key or str(uuid.uuid4())}
        response = self._client.post(
            f"/v1/orgs/{_quote(org)}/projects/{_quote(project)}"
            f"/agents/{_quote(name)}/operations/{_quote(operation)}/tasks",
            json=body,
            headers=headers,
        )
        response.raise_for_status()
        return response.json()

    def get_task(self, id: str) -> dict[str, Any]:
        """``GET /v1/tasks/{id}``."""
        response = self._client.get(f"/v1/tasks/{_quote(id)}")
        response.raise_for_status()
        return response.json()

    def cancel_task(self, id: str) -> dict[str, Any]:
        """``POST /v1/tasks/{id}:cancel`` — returns the task document."""
        response = self._client.post(f"/v1/tasks/{_quote(id)}:cancel")
        response.raise_for_status()
        return response.json()


    def rewind_session(
        self,
        session: str,
        to_turn: int,
        *,
        message: dict[str, Any] | None = None,
        restore: str = "both",
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """``POST /v1/sessions/{id}:rewind`` (§11a.7).

        ``message`` is the body of a session message, ``{"input", "files"}``,
        queued as the next turn. Returns ``{"session", "turn"}``.
        """
        body: dict[str, Any] = {"toTurn": to_turn, "restore": restore}
        if message is not None:
            body["message"] = message
        response = self._client.post(
            f"/v1/sessions/{_quote(session)}:rewind",
            json=body,
            headers={"Idempotency-Key": idempotency_key or str(uuid.uuid4())},
        )
        response.raise_for_status()
        return response.json()

    def fork_session(
        self,
        session: str,
        *,
        at_turn: int | None = None,
        message: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """``POST /v1/sessions/{id}:fork`` (§8.7, §11a.7).

        ``message`` is queued as the fork's first turn. Returns the new session.
        """
        body: dict[str, Any] = {}
        if at_turn is not None:
            body["atTurn"] = at_turn
        if message is not None:
            body["message"] = message
        response = self._client.post(
            f"/v1/sessions/{_quote(session)}:fork",
            json=body,
            headers={"Idempotency-Key": idempotency_key or str(uuid.uuid4())},
        )
        response.raise_for_status()
        return response.json()

    def list_sessions(
        self,
        org: str,
        *,
        forked_from: str | None = None,
        agent: str | None = None,
        state: str | None = None,
    ) -> dict[str, Any]:
        """``GET /v1/sessions`` (§11a.7). ``forked_from`` lists one session's forks."""
        params = {"org": org}
        if forked_from is not None:
            params["forkedFrom"] = forked_from
        if agent is not None:
            params["agent"] = agent
        if state is not None:
            params["state"] = state
        response = self._client.get("/v1/sessions", params=params)
        response.raise_for_status()
        return response.json()
    def call(
        self,
        agent: str,
        operation: str,
        input: dict[str, Any],
        wait: bool = True,
        *,
        endpoint: str | None = None,
        idempotency_key: str | None = None,
    ) -> Any:
        """Starts a child task; with ``wait`` follows its events to a terminal state.

        Returns the task document when ``wait`` is false, else the terminal
        task's ``result``. Raises :class:`AgentCallError` when the terminal
        state is anything but ``succeeded``.
        """
        task = self.start_task(
            agent, operation, input, endpoint=endpoint, idempotency_key=idempotency_key
        )
        if not wait:
            return task
        if task.get("state") not in TERMINAL_STATES:
            task = self._follow_to_terminal(task["id"])
        if task.get("state") == "succeeded":
            return task.get("result")
        raise AgentCallError(task.get("state", "unknown"), task)

    def _follow_to_terminal(self, task_id: str) -> dict[str, Any]:
        with self._client.stream("GET", f"/v1/tasks/{_quote(task_id)}/events") as response:
            response.raise_for_status()
            event_type = ""
            data_lines: list[str] = []
            for line in response.iter_lines():
                if not line:
                    if event_type == _TASK_STATE_EVENT and data_lines:
                        payload = json.loads("\n".join(data_lines))
                        data = payload.get("data") if isinstance(payload, dict) else None
                        state = data.get("state") if isinstance(data, dict) else None
                        if state in TERMINAL_STATES:
                            break
                    event_type = ""
                    data_lines = []
                elif line.startswith("event:"):
                    event_type = line[6:].strip()
                elif line.startswith("data:"):
                    data_lines.append(line[5:].strip())
        task = self.get_task(task_id)
        if task.get("state") not in TERMINAL_STATES:
            raise RuntimeError(
                f"event stream for task {task_id} ended in state {task.get('state')!r}"
            )
        return task
