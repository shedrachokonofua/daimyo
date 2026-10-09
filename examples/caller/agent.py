"""Caller agent: operation ``relay`` calls ``echo.say`` and returns it.

The agent spec declares ``calls: [echo.say]`` so Cedar rule 2 admits the
delegation; the child task's token carries the caller's ``act`` chain.
"""

from __future__ import annotations

import asyncio

from daimyo_agent_sdk import Agent, AgentClient, Text
from daimyo_agent_sdk.agent import load_config

agent = Agent(
    "caller",
    description="Relays its input through echo.say.",
    version="0.1.0",
    url="http://127.0.0.1:8080/",
    config=load_config(),
)


@agent.operation(
    "relay",
    input_schema={
        "type": "object",
        "required": ["text"],
        "properties": {"text": {"type": "string"}},
    },
    output_schema={
        "type": "object",
        "required": ["echo"],
        "properties": {"echo": {"type": "object"}},
    },
    description="Call echo.say with the input and return its result.",
)
async def relay(ctx, payload: dict) -> dict:
    text = str(payload["text"])
    await ctx.emit(Text(text=f"relaying {text!r}"))
    client = AgentClient()
    target = f"{ctx.task.org}/{ctx.task.project}/echo"
    result = await asyncio.to_thread(client.call, target, "say", {"text": text}, True)
    if not isinstance(result, dict) or "echo" not in result:
        raise RuntimeError(f"echo.say returned an unexpected result: {result!r}")
    return result


app = agent.asgi()


if __name__ == "__main__":
    agent.serve(host="0.0.0.0", port=8080)
