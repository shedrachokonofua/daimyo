"""Dataset reader agent: serves a JSON Lines dataset for offline evaluation.

Operation ``read`` returns the rows the workflow maps over: the caller
either passes ``rows`` directly, or names an org-bucket ``dataset`` the
agent fetches from the sidecar Daimyo API.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx

from daimyo_agent_sdk import Agent
from daimyo_agent_sdk.agent import load_config
from daimyo_agent_sdk.env import api_url

agent = Agent(
    "dataset-reader",
    description="Reads a JSON Lines dataset for evaluation.",
    version="0.1.0",
    url="http://127.0.0.1:8080/",
    config=load_config(),
    job=True,
)


@agent.operation(
    "read",
    input_schema={
        "type": "object",
        "oneOf": [{"required": ["dataset"]}, {"required": ["rows"]}],
        "properties": {
            "dataset": {"type": "string"},
            "rows": {"type": "array"},
        },
    },
    output_schema={
        "type": "object",
        "required": ["rows"],
        "properties": {"rows": {"type": "array"}},
    },
    description="Read a JSON Lines dataset and return its rows.",
)
async def read(ctx, payload: dict) -> dict:
    if "rows" in payload:
        return {"rows": payload["rows"]}
    base = api_url()
    if not base:
        raise RuntimeError("DAIMYO_API_URL is not set and no dataset rows were given")
    url = f"{base.rstrip('/')}/v1/orgs/{ctx.task.org}/datasets/{payload['dataset']}"

    def fetch() -> httpx.Response:
        with httpx.Client() as client:
            return client.get(url)

    response = await asyncio.to_thread(fetch)
    if response.status_code >= 400:
        raise RuntimeError(
            f"reading dataset {payload['dataset']!r} failed: HTTP {response.status_code}"
        )
    rows: list[Any] = []
    for line in response.text.splitlines():
        if line.strip():
            rows.append(json.loads(line))
    return {"rows": rows}


app = agent.asgi()


if __name__ == "__main__":
    agent.serve(host="0.0.0.0", port=8080)
