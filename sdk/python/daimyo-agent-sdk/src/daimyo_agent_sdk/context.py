"""The per-run context an operation handler receives (spec §13.2, §13.4)."""

from __future__ import annotations

import asyncio
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from daimyo_agent_sdk.env import model_base_url
from daimyo_agent_sdk.events import AgentEvent, Blocked, Done, Trigger


class RunScope(BaseModel):
    """The ``run`` object of the message data part (spec §13.2).

    Field names are the wire names: ``configVersion`` stays camelCase.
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


class RunContext:
    """What one operation invocation can see and do.

    ``task_id`` is the A2A task id. ``emit`` publishes one vocabulary event
    as an A2A status update. ``cancelled`` is set when ``tasks/cancel``
    arrives; handlers should stop
    and return (or raise :class:`asyncio.CancelledError`) so the SDK can emit
    the terminal event within 60 seconds (spec §13.5). ``config`` is the
    loaded bundle, and ``model_base_url`` is ``None`` in job mode.
    """

    def __init__(
        self,
        run: RunScope,
        config: Any,
        *,
        job: bool,
        events: asyncio.Queue[dict[str, Any] | None],
        cancel: asyncio.Event,
        task_id: str,
    ) -> None:
        self.run = run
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
    def model_base_url(self) -> str | None:
        """The sidecar model endpoint, or ``None`` in job mode (spec §13.6)."""
        if self._job:
            return None
        return model_base_url()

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
