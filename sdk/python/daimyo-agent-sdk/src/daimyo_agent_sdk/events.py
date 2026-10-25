"""The shared agent event vocabulary (spec §13.4).

Events serialize with a ``type`` discriminator in ``snake_case``, matching
``daimyo_types::AgentEvent``. :class:`Blocked` is also the exception an
operation raises when it cannot finish.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class _Event(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Text(_Event):
    """Free-form assistant text."""

    type: Literal["text"] = "text"
    text: str


class Reasoning(_Event):
    """Model reasoning trace."""

    type: Literal["reasoning"] = "reasoning"
    text: str


class ToolCall(_Event):
    """A tool call started."""

    type: Literal["tool_call"] = "tool_call"
    id: str
    name: str
    args: Any = None


class ToolResult(_Event):
    """A tool call finished."""

    model_config = ConfigDict(extra="forbid", serialize_by_alias=True, validate_by_name=True)

    type: Literal["tool_result"] = "tool_result"
    id: str
    ok: bool
    summary: str
    result: list[dict[str, Any]] | None = Field(default=None, exclude_if=lambda value: value is None)
    result_truncated: bool = Field(default=False, alias="resultTruncated", exclude_if=lambda value: not value)


class FileChangeKind:
    """What a :class:`FileChange` describes."""

    CREATE = "create"
    MODIFY = "modify"
    DELETE = "delete"


class FileChange(_Event):
    """A file in the workspace changed. ``kind`` is ``create``, ``modify``, or ``delete``."""

    type: Literal["file_change"] = "file_change"
    path: str
    kind: Literal["create", "modify", "delete"]


class Artifact(_Event):
    """An artifact was stored."""

    type: Literal["artifact"] = "artifact"
    name: str
    uri: str


class Checkpoint(_Event):
    """A resumable checkpoint."""

    type: Literal["checkpoint"] = "checkpoint"
    label: str
    state: Any = None


class Done(_Event):
    """The terminal event: a result, a blocked report, or neither."""

    type: Literal["done"] = "done"
    result: Any = None
    blocked: dict[str, Any] | None = None


AgentEvent = Annotated[
    Text | Reasoning | ToolCall | ToolResult | FileChange | Artifact | Checkpoint | Done,
    Field(discriminator="type"),
]


class Trigger(BaseModel):
    """How a task was started (spec §13.2)."""

    model_config = ConfigDict(extra="ignore")

    kind: str
    by: str


class Blocked(Exception):
    """The operation cannot finish; maps to task state ``needs_review`` (spec §13.4).

    Raising it ends the task with a terminal data part
    ``{"blocked": {"reason": ..., "details": ...}}``. It is an exception, not
    an event, so handlers use ``raise Blocked(...)``.
    """

    def __init__(self, reason: str, details: Any = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.details: Any = {} if details is None else details

    def payload(self) -> dict[str, Any]:
        """The ``blocked`` object of the terminal data part."""
        return {"reason": self.reason, "details": self.details}
