"""Notes agent: operation ``note`` keeps a running notes file across a session.

The agent is built for the M6 sessions gate (spec §11a, plan Task E). Every
turn appends one line to ``/workspace/notes.txt`` — the line the caller sent
as ``input.note``, or the whole turn input when there is no ``note`` field —
and emits a ``checkpoint`` event whose state carries the running note count.
The file is the session's memory: it survives every hot turn because the pod
stays up, and it survives going cold because the engine snapshots and
restores ``/workspace``.

A turn whose input has a ``question`` is answered from earlier turns instead
of being recorded. While the session is hot the answer comes from the file.
On a cold resume the file is restored, and ``history`` (sent only when
``resumed`` is true, spec §11a.4) is the second source, so the answer still
holds when the workspace did not come back. ``recall: "two-messages-ago"``
answers with the note recorded two turns before the current one.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from daimyo_agent_sdk import Agent, Checkpoint, Text
from daimyo_agent_sdk.agent import load_config
from daimyo_agent_sdk.context import SessionHistoryEntry

def notes_path() -> Path:
    """Where the running notes file lives.

    ``DAIMYO_NOTES_FILE`` overrides the whole path (tests); otherwise the file
    is ``notes.txt`` inside ``DAIMYO_WORKSPACE`` (spec §13.3), which the
    launcher mounts read-write at ``/workspace``.
    """
    override = os.environ.get("DAIMYO_NOTES_FILE")
    if override:
        return Path(override)
    return Path(os.environ.get("DAIMYO_WORKSPACE", "/workspace")) / "notes.txt"


def read_notes() -> list[str]:
    """The notes recorded so far, one per line, in turn order."""
    if not notes_path().exists():
        return []
    return [line for line in notes_path().read_text(encoding="utf-8").splitlines() if line]


def history_notes(history: list[SessionHistoryEntry]) -> list[str]:
    """The notes earlier turns recorded, read from the resume transcript.

    ``history`` is sent only on resume (spec §11a.4). A turn that asked a
    question recorded nothing, so only user entries carrying a ``note`` count.
    """
    notes: list[str] = []
    for entry in history:
        if entry.role != "user" or not isinstance(entry.input, dict):
            continue
        note = entry.input.get("note")
        if isinstance(note, str) and note:
            notes.append(note)
    return notes


def answer_for(question: str, notes: list[str], recall: str | None) -> str:
    """The earlier-turn answer a question turn returns."""
    if recall == "two-messages-ago":
        # The question itself is the latest message, so two messages before it
        # is the second to last note recorded.
        return notes[-2] if len(notes) >= 2 else ""
    return json.dumps(notes)


agent = Agent(
    "notes-agent",
    description="Keeps a running notes file across a session and recalls earlier turns.",
    version="0.1.0",
    url="http://127.0.0.1:8080/",
    config=load_config(),
)


@agent.operation(
    "note",
    input_schema={"type": "object"},
    output_schema={
        "type": "object",
        "required": ["notes", "count"],
        "properties": {
            "notes": {"type": "array", "items": {"type": "string"}},
            "count": {"type": "integer"},
            "answer": {"type": "string"},
            "recorded": {"type": "string"},
        },
    },
    description=(
        "Record input.note into the session's notes file, or answer input.question "
        "from the notes recorded on earlier turns."
    ),
)
async def note(ctx, payload: dict[str, Any]) -> dict[str, Any]:
    session = ctx.session
    notes = read_notes()
    if session is not None and session.resumed and not notes:
        # The workspace did not come back; the transcript did (spec §11a.4).
        notes = history_notes(session.history)

    question = payload.get("question")
    if isinstance(question, str):
        recall = payload.get("recall")
        reply = answer_for(question, notes, recall if isinstance(recall, str) else None)
        await ctx.emit(Text(text=reply))
        await ctx.emit(Checkpoint(label="notes", state={"count": len(notes)}))
        return {"notes": notes, "count": len(notes), "answer": reply}

    recorded = payload.get("note")
    recorded = recorded if isinstance(recorded, str) else json.dumps(payload)
    notes.append(recorded)
    notes_path().parent.mkdir(parents=True, exist_ok=True)
    notes_path().write_text("\n".join(notes) + "\n", encoding="utf-8")
    await ctx.emit(Text(text=recorded))
    await ctx.emit(Checkpoint(label="notes", state={"count": len(notes)}))
    return {"notes": notes, "count": len(notes), "recorded": recorded}


app = agent.asgi()

if __name__ == "__main__":
    agent.serve(host="0.0.0.0", port=8080)
