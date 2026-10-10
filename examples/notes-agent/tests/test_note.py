"""The notes agent's contract, driven over ASGI the way the SDK tests do.

A session's turns share one process, so the notes file carries memory between
them; a cold resume is a fresh process whose ``history`` (spec §11a.4) is the
only memory, and the answers have to come out the same.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest

WORKSPACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSPACE))

import agent as notes  # noqa: E402

SESSION_ID = "01JA0EXK2CHVARG90P8QW3S7D5"
NOTES = ["alpha-fern-41", "bravo-lark-42", "charlie-mink-43"]


def message(payload: dict[str, Any], session: dict[str, Any] | None) -> dict[str, Any]:
    """One ``message/stream`` request, with the §11a.4 session object when set."""
    task: dict[str, Any] = {
        "id": "01JATASK000000000000000000",
        "org": "qa",
        "project": "qa",
        "agent": "notes-agent",
        "revision": "r-1",
        "configVersion": 1,
        "deadline": "2026-10-10T00:10:00Z",
        "trigger": {"kind": "mcp", "by": "user:test"},
    }
    if session is not None:
        task["session"] = session
    return {
        "jsonrpc": "2.0",
        "id": "1",
        "method": "message/stream",
        "params": {
            "message": {
                "role": "user",
                "parts": [
                    {
                        "kind": "data",
                        "data": {"operation": "note", "input": payload, "task": task},
                    }
                ],
                "messageId": "m-1",
                "kind": "message",
            }
        },
    }


async def collect(response: httpx.Response) -> list[dict[str, Any]]:
    frames = []
    async for line in response.aiter_lines():
        if line.startswith("data:"):
            frames.append(json.loads(line.removeprefix("data:").strip()))
    return frames


def session(turn: int, *, resumed: bool = False, history: list[dict] | None = None) -> dict:
    body: dict[str, Any] = {"id": SESSION_ID, "turn": turn, "resumed": resumed}
    if history is not None:
        body["history"] = history
    return body


@pytest.fixture(autouse=True)
def workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Each test gets its own empty notes file."""
    monkeypatch.setenv("DAIMYO_NOTES_FILE", str(tmp_path / "notes.txt"))


async def drive(payloads: list[tuple[dict, dict | None]]) -> list[list[dict]]:
    app = notes.agent.asgi()
    frames = []
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://agent"
    ) as http:
        for payload, scope in payloads:
            async with http.stream("POST", "/", json=message(payload, scope)) as response:
                frames.append(await collect(response))
    return frames


def result_of(frames: list[dict]) -> dict:
    final = frames[-1]["result"]
    assert final["status"]["state"] == "completed"
    return final["status"]["message"]["parts"][0]["data"]["result"]


def checkpoints_of(frames: list[dict]) -> list[dict]:
    """Checkpoint events ride status-update frames as data parts."""
    found = []
    for frame in frames:
        message = frame["result"].get("status", {}).get("message")
        if not message:
            continue
        for part in message["parts"]:
            data = part["data"]
            if isinstance(data, dict) and data.get("type") == "checkpoint":
                found.append(data)
    return found


async def test_three_turns_then_a_question_about_an_earlier_turn() -> None:
    turns = [( {"note": note}, session(index) ) for index, note in enumerate(NOTES, start=1)]
    turns.append(
        (
            {"question": "what did I tell you two messages ago?", "recall": "two-messages-ago"},
            session(4),
        )
    )
    frames = await drive(turns)

    assert [result_of(turn)["recorded"] for turn in frames[:3]] == NOTES
    assert [checkpoints_of(turn)[0]["state"]["count"] for turn in frames[:3]] == [1, 2, 3]
    assert result_of(frames[3])["answer"] == NOTES[1]
    assert notes.notes_path().read_text(encoding="utf-8").splitlines() == NOTES


async def test_cold_resume_answers_from_history_when_the_workspace_is_empty() -> None:
    history = [
        {"turn": index, "role": "user", "input": {"note": note}} for index, note in enumerate(NOTES, start=1)
    ]
    history += [
        {"turn": index, "role": "agent", "result": {"recorded": note, "count": index}}
        for index, note in enumerate(NOTES, start=1)
    ]
    frames = await drive(
        [
            (
                {"question": "repeat every note I gave you, in order"},
                session(4, resumed=True, history=history),
            )
        ]
    )

    assert result_of(frames[0])["answer"] == json.dumps(NOTES)
    assert checkpoints_of(frames[0])[0]["state"] == {"count": 3}
    assert not notes.notes_path().exists()


async def test_one_shot_turn_records_without_a_session() -> None:
    frames = await drive([({"note": "solo"}, None)])
    assert result_of(frames[0])["recorded"] == "solo"
