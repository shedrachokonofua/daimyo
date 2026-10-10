"""Asker agent: operation ``ask`` waits for the user's answer (spec §11a.3).

The first turn emits one text event, then ends with :class:`Blocked`, so the
turn is ``needs_review`` with ``blocked.reason = "awaiting_input"`` and
``blocked.details.question``. The user's reply is the next turn of the
session; that turn returns ``{"answer": ...}``: the reply's ``answer`` field,
or the whole reply input when it has none.

A hot session remembers the open question in memory. A cold resume has no
memory, so the question counts as open when the previous turn in ``history``
has no agent result (blocked turns store none).
"""

from __future__ import annotations

from typing import Any

from daimyo_agent_sdk import Agent, Blocked, Text
from daimyo_agent_sdk.agent import load_config
from daimyo_agent_sdk.context import SessionScope

DEFAULT_QUESTION = "What is your answer?"

agent = Agent(
    "asker",
    description="Asks a question and returns the user's answer.",
    version="0.1.0",
    url="http://127.0.0.1:8080/",
    config=load_config(),
)

# Sessions whose last turn asked and is still waiting for the reply.
_asked: set[str] = set()


def _question_open(session: SessionScope) -> bool:
    if session.id in _asked:
        return True
    if not session.resumed:
        return False
    previous = [entry for entry in session.history if entry.turn < session.turn]
    if not previous:
        return False
    last = max(entry.turn for entry in previous)
    return not any(entry.turn == last and entry.role == "agent" for entry in previous)


@agent.operation(
    "ask",
    input_schema={"type": "object"},
    output_schema={
        "type": "object",
        "required": ["answer"],
        "properties": {"answer": {}},
    },
    description="Ask a question (input.question); the reply turn returns the answer.",
)
async def ask(ctx, payload: dict[str, Any]) -> dict[str, Any]:
    session = ctx.session
    if session is not None and _question_open(session):
        _asked.discard(session.id)
        answer = payload.get("answer", payload)
        await ctx.emit(Text(text=f"answer: {answer}"))
        return {"answer": answer}
    question = str(payload.get("question") or DEFAULT_QUESTION)
    await ctx.emit(Text(text=question))
    if session is not None:
        _asked.add(session.id)
    raise Blocked("awaiting_input", {"question": question})


app = agent.asgi()

if __name__ == "__main__":
    agent.serve(host="0.0.0.0", port=8080)
