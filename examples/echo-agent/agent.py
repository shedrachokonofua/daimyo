"""Echo agent: operation ``say`` emits one text event and returns the input.

``sleepMs`` in the input delays completion so cancellation and adoption tests
can observe a task that is still going. ``tasks/cancel`` interrupts the sleep:
the SDK cancels the handler, and the CancelledError ends the task canceled.
"""

from __future__ import annotations

import asyncio

from daimyo_agent_sdk import Agent, Text
from daimyo_agent_sdk.agent import load_config

agent = Agent(
    "echo",
    description="Echoes its input.",
    version="0.1.0",
    url="http://127.0.0.1:8080/",
    config=load_config(),
)


@agent.operation(
    "say",
    input_schema={"type": "object"},
    output_schema={
        "type": "object",
        "required": ["echo"],
        "properties": {"echo": {"type": "object"}},
    },
    description="Echo the input back as the result.",
)
async def say(ctx, payload: dict) -> dict:
    await ctx.emit(Text(text=str(payload.get("text", ""))))
    delay = payload.get("sleepMs")
    if isinstance(delay, int | float) and delay > 0:
        await asyncio.sleep(delay / 1000)
    return {"echo": payload}


app = agent.asgi()


if __name__ == "__main__":
    agent.serve(host="0.0.0.0", port=8080)
