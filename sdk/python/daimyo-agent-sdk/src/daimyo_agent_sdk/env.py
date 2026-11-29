"""Environment variables every agent container receives (spec §13.3, §11c.3).

No variable holds a secret. Accessors read the process environment at call
time so tests can set them per case.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Any, Literal

#: The task ID.
TASK_ID = "DAIMYO_TASK_ID"
#: OpenAI-compatible model endpoint, ``http://127.0.0.1:15001/v1``.
MODEL_BASE_URL = "DAIMYO_MODEL_BASE_URL"
#: Git endpoint, ``http://127.0.0.1:15002``.
GIT_BASE_URL = "DAIMYO_GIT_BASE_URL"
#: Daimyo API endpoint, ``http://127.0.0.1:15003``.
API_URL = "DAIMYO_API_URL"
#: ``/workspace``.
WORKSPACE = "DAIMYO_WORKSPACE"
#: Path of the resolved config bundle, ``/run/config/bundle.json``.
CONFIG = "DAIMYO_CONFIG"
#: W3C trace context of the task's root span.
TRACEPARENT = "TRACEPARENT"
#: The task's local MCP endpoints, JSON ``[{"name": "<grant>", "url":
#: "http://127.0.0.1:15006/<grant>/mcp"}]`` for the task's ``mcp`` grants;
#: absent when the task has none (spec §13.3).
MCP_SERVERS = "DAIMYO_MCP_SERVERS"
#: ``1`` when the pod journals its progress to the sidecar (spec §8.7).
JOURNAL = "DAIMYO_JOURNAL"
#: The task's mounted memory stores, JSON ``[{"store", "path", "access",
#: "scope", "description"?}]``, one entry per store the agent attaches;
#: absent when it attaches none (spec §11c.3).
MEMORY = "DAIMYO_MEMORY"


@dataclass
class MemoryMount:
    """One memory store mounted in the pod (spec §11c.3).

    ``path`` is the directory the store is mounted at, ``/memory/<store>``,
    holding the store's documents as ordinary files. Daimyo versions what the
    agent leaves there and, when ``access`` is ``write``, the sidecar writes
    the changes back at the end of the task or turn, so a later task or
    session reads them. ``scope`` is always ``shared``: a mount is a whole
    store (SPEC-0004). ``description`` is what the store holds, as the store
    says, and ``instructions`` how to use it in this task or session, as
    whoever attached it says.
    """

    store: str
    path: str
    access: Literal["read", "write"]
    scope: Literal["shared", "perUser"]
    description: str | None = None
    instructions: str | None = None

    @classmethod
    def parse(cls, entry: Any) -> MemoryMount | None:
        """One ``DAIMYO_MEMORY`` entry, or ``None`` when it is not a mount."""
        if not isinstance(entry, dict):
            return None
        store = entry.get("store")
        path = entry.get("path")
        access = entry.get("access")
        scope = entry.get("scope")
        description = entry.get("description")
        instructions = entry.get("instructions")
        if (
            not isinstance(store, str)
            or not isinstance(path, str)
            or access not in ("read", "write")
            or scope not in ("shared", "perUser")
            or not (description is None or isinstance(description, str))
            or not (instructions is None or isinstance(instructions, str))
        ):
            return None
        return cls(
            store=store,
            path=path,
            access=access,
            scope=scope,
            description=description,
            instructions=instructions,
        )


def task_id() -> str | None:
    """The current task's ID, or ``None`` outside a task."""
    return os.environ.get(TASK_ID)


def model_base_url() -> str | None:
    """The sidecar model endpoint (``DAIMYO_MODEL_BASE_URL``)."""
    return os.environ.get(MODEL_BASE_URL)


def git_base_url() -> str | None:
    """The sidecar git endpoint (``DAIMYO_GIT_BASE_URL``)."""
    return os.environ.get(GIT_BASE_URL)


def api_url() -> str | None:
    """The sidecar Daimyo API endpoint (``DAIMYO_API_URL``)."""
    return os.environ.get(API_URL)


def workspace() -> str | None:
    """The workspace directory (``DAIMYO_WORKSPACE``)."""
    return os.environ.get(WORKSPACE)


def config_path() -> str | None:
    """Path of the resolved config bundle (``DAIMYO_CONFIG``)."""
    return os.environ.get(CONFIG)


def traceparent() -> str | None:
    """W3C trace context of the task's root span."""
    return os.environ.get(TRACEPARENT)


def http_grant_url(name: str) -> str | None:
    """The sidecar URL of one ``http`` grant (``DAIMYO_HTTP_<GRANT>_URL``).

    ``name`` is the grant name; hyphens become underscores and the result is
    uppercased, matching ``daimyo_types::env::http_grant_url``.
    """
    key = f"DAIMYO_HTTP_{name.upper().replace('-', '_')}_URL"
    return os.environ.get(key)


def mcp_servers() -> list[dict[str, str]] | None:
    """The task's MCP servers from ``DAIMYO_MCP_SERVERS`` (spec §13.3).

    Each entry is ``{"name": "<grant>", "url":
    "http://127.0.0.1:15006/<grant>/mcp"}``. Returns ``None`` when the
    variable is absent, and raises ``ValueError`` when it is present but
    not a JSON list of ``{"name", "url"}`` objects.
    """
    raw = os.environ.get(MCP_SERVERS)
    if raw is None:
        return None
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ValueError(f"{MCP_SERVERS} is not valid JSON: {error}") from error
    if not isinstance(parsed, list) or any(
        not isinstance(entry, dict)
        or not isinstance(entry.get("name"), str)
        or not isinstance(entry.get("url"), str)
        for entry in parsed
    ):
        raise ValueError(f"{MCP_SERVERS} must be a JSON list of {{\"name\", \"url\"}} objects")
    return parsed


def memory() -> list[MemoryMount] | None:
    """The task's mounted memory stores from ``DAIMYO_MEMORY`` (spec §11c.3).

    Returns ``None`` when the variable is absent and when it holds anything
    other than a JSON list of mounts: unlike :func:`mcp_servers`, a value this
    SDK cannot read is dropped rather than raised, so memory never fails the
    task it was mounted for.
    """
    raw = os.environ.get(MEMORY)
    if raw is None:
        return None
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, list):
        return None
    mounts: list[MemoryMount] = []
    for entry in parsed:
        mount = MemoryMount.parse(entry)
        if mount is None:
            return None
        mounts.append(mount)
    return mounts


def journal_enabled() -> bool:
    """Whether this pod journals (§8.7): the engine sets ``DAIMYO_JOURNAL=1``."""
    return os.environ.get(JOURNAL) == "1"


def journal_url(route: str = "events") -> str:
    """The sidecar's journal endpoint for ``route`` on the readiness port (§8.7)."""
    return f"http://127.0.0.1:15000/journal/{route}"
