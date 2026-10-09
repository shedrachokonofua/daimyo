"""Score evaluator agent: deterministic scoring for offline evaluation.

Operation ``score`` compares an agent output against its expected value
with exact equality and returns the score record
``daimyoctl eval compare`` aggregates.
"""

from __future__ import annotations

from daimyo_agent_sdk import Agent
from daimyo_agent_sdk.agent import load_config

agent = Agent(
    "score-evaluator",
    description="Deterministic exact-equality scoring for evaluation.",
    version="0.1.0",
    url="http://127.0.0.1:8080/",
    config=load_config(),
    job=True,
)


@agent.operation(
    "score",
    input_schema={
        "type": "object",
        "required": ["output", "expected"],
        "properties": {
            "output": {},
            "expected": {},
            "endpoint": {"type": "string"},
        },
    },
    output_schema={
        "type": "object",
        "required": ["score", "match"],
        "properties": {
            "endpoint": {"type": "string"},
            "score": {"type": "number"},
            "match": {"type": "boolean"},
        },
    },
    description="Score an output against its expected value by exact equality.",
)
async def score(ctx, payload: dict) -> dict:
    match = payload["output"] == payload["expected"]
    return {
        "endpoint": payload.get("endpoint"),
        "score": 1.0 if match else 0.0,
        "match": match,
    }


app = agent.asgi()


if __name__ == "__main__":
    agent.serve(host="0.0.0.0", port=8080)
