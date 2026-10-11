"""The per-task context an operation handler receives (spec §13.2, §13.4)."""

from __future__ import annotations

import asyncio
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr, field_validator

from daimyo_agent_sdk.env import MemoryMount, mcp_servers, memory, model_base_url
from daimyo_agent_sdk.events import AgentEvent, Blocked, Done, Trigger


class SessionCheckpoint(BaseModel):
    """The agent's last ``checkpoint`` event state (spec §11a.4)."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    label: str
    state: Any = None


class SessionHistoryEntry(BaseModel):
    """One turn of the transcript sent on resume (spec §11a.4)."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    turn: int
    role: str
    input: Any = None
    result: Any = None


class SessionScope(BaseModel):
    """The ``session`` object of a session turn (spec §11a.4).

    The ``task`` object of the message data part carries this exactly
    as §11a.4 writes it: ``id``, ``turn``, ``resumed``, an optional
    ``checkpoint`` and the transcript ``history`` (sent only when
    ``resumed`` is true).
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    id: str
    turn: int
    resumed: bool
    checkpoint: SessionCheckpoint | None = None
    history: list[SessionHistoryEntry] = Field(default_factory=list)


class InterruptedToolCall(BaseModel):
    """The tool call a crash interrupted, as the resumed agent receives it (§8.7)."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    id: StrictStr
    name: StrictStr
    args: Any = None
    server: str | None = None
    output: Any = None


class TaskResumeScope(BaseModel):
    """The ``resume`` object of a relaunched durable task (§8.7).

    Event sequence numbers continue without gaps or repeats: the resumed
    agent's first event is ``last_event + 1``. ``interrupted`` holds every
    tool call the crash left open; it is empty when nothing was in flight.
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    last_event: StrictInt = Field(alias="lastEvent")
    interrupted: list[InterruptedToolCall] = Field(default_factory=list)
    journal: StrictStr

    @field_validator("interrupted", mode="before")
    @classmethod
    def one_or_many(cls, value: Any) -> Any:
        """A list of calls; one call from before the list is a one-element list (§8.7)."""
        if value is None:
            return []
        if isinstance(value, dict):
            return [value]
        return value


class TaskScope(BaseModel):
    """The ``task`` object of the message data part (spec §13.2).

    ``session`` is present only for turns of a session-enabled agent
    (spec §11a.4); one-shot tasks never carry it. ``resume`` is present
    only on the relaunch of a durable task (spec §8.7).
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    id: str
    org: str
    project: str
    agent: str
    revision: str
    config_version: int = Field(alias="configVersion")
    deadline: str
    trigger: Trigger
    session: SessionScope | None = None
    resume: TaskResumeScope | None = None


class TaskContext:
    """What one operation invocation can see and do.

    ``task_id`` is the A2A task id. ``session`` is the session scope when
    this invocation is a session turn, or ``None`` for one-shot tasks
    (spec §11a.4). ``resumed`` is true and ``interrupted`` names every tool
    call a crash left open, when the task is relaunched from its journal
    (spec §8.7). ``emit`` publishes one vocabulary event
    as an A2A status update. On ``tasks/cancel`` ``cancelled`` becomes true
    and the SDK cancels the handler's asyncio task, so the handler sees
    :class:`asyncio.CancelledError` at its current await; it has a short
    grace to clean up before the SDK sends the canceled terminal without it
    (spec §13.5). ``config`` is the loaded bundle, and ``model_base_url`` is
    ``None`` in job mode.
    """

    def __init__(
        self,
        task: TaskScope,
        config: Any,
        *,
        job: bool,
        events: asyncio.Queue[dict[str, Any] | None],
        cancel: asyncio.Event,
        task_id: str,
    ) -> None:
        self.task = task
        self.session = task.session
        self.resume = task.resume
        self.config = config
        self.task_id = task_id
        self._job = job
        self._events = events
        self._cancel = cancel

    @property
    def cancelled(self) -> bool:
        """Whether ``tasks/cancel`` has been received for this task."""
        return self._cancel.is_set()

    @property
    def resumed(self) -> bool:
        """Whether this task is a durable task relaunched from its journal (§8.7)."""
        return self.resume is not None

    @property
    def interrupted(self) -> list[InterruptedToolCall]:
        """Every tool call a crash left open, or ``[]`` when none was (§8.7)."""
        return self.resume.interrupted if self.resume is not None else []

    @property
    def model_base_url(self) -> str | None:
        """The sidecar model endpoint, or ``None`` in job mode (spec §13.6)."""
        if self._job:
            return None
        return model_base_url()

    @property
    def mcp_servers(self) -> list[dict[str, str]] | None:
        """The task's MCP servers from ``DAIMYO_MCP_SERVERS`` (spec §13.3)."""
        return mcp_servers()

    @property
    def memory(self) -> list[MemoryMount] | None:
        """The task's mounted memory stores from ``DAIMYO_MEMORY`` (§11c.3).

        A mount is a directory under ``/memory`` — ``/memory/<store>`` — whose
        contents Daimyo versions and, when its access is ``write``, writes
        back at the end of the task or turn: what the agent leaves there is
        what its later tasks and sessions read. ``None`` when the agent
        attaches no store.
        """
        return memory()

    async def emit(self, event: AgentEvent | dict[str, Any]) -> None:
        """Publish one vocabulary event (spec §13.4).

        Accepts an event model or a dict with a ``type`` field, so a future
        Strands hook provider can forward events without importing the models.
        ``done`` is reserved for the SDK's terminal frame and is rejected.
        """
        payload = event.model_dump() if isinstance(event, BaseModel) else dict(event)
        if payload.get("type") == "done":
            raise ValueError("handlers emit progress events; the SDK emits done")
        if "type" not in payload:
            raise ValueError("an agent event needs a type")
        await self._events.put(payload)

    async def wait_cancelled(self) -> None:
        """Block until this task is canceled."""
        await self._cancel.wait()


def terminal_data(result: Any = None, blocked: Blocked | None = None) -> dict[str, Any]:
    """The terminal data part: ``{"result": ...}`` or ``{"blocked": ...}``."""
    if blocked is not None:
        return {"blocked": blocked.payload()}
    return {"result": result}


def done_event(result: Any = None, blocked: Blocked | None = None) -> dict[str, Any]:
    """The terminal vocabulary event."""
    if blocked is not None:
        return Done(blocked=blocked.payload()).model_dump()
    return Done(result=result).model_dump()
