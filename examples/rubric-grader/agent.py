"""Rubric grader agent: deterministic grading for the outcome loop (§6.4).

Operation ``grade`` takes the input the engine hands a grader —
``{rubric, result, artifacts}`` — and returns the grade object the loop
validates: ``{passed, criteria}``.

The verdict is deterministic so an end-to-end gate can drive every branch of
the loop without a model:

* a result that renders without ``draft`` passes, so a first attempt can pass;
* a result carrying the loop's own ``feedback`` passes, so an agent that
  echoes its input fails its first attempt and passes the retry;
* a result that renders ``draft`` with no ``feedback`` fails, so an exhausted
  ``maxIterations`` ends the caller ``failed/outcome``.
"""

from __future__ import annotations

import json

from daimyo_agent_sdk import Agent
from daimyo_agent_sdk.agent import load_config

agent = Agent(
    "rubric-grader",
    description="Deterministic rubric grading for the outcome loop.",
    version="0.1.0",
    url="http://127.0.0.1:8080/",
    config=load_config(),
    job=True,
)


@agent.operation(
    "grade",
    input_schema={
        "type": "object",
        "required": ["rubric", "result"],
        "properties": {
            "rubric": {"type": "string"},
            "result": {},
            "artifacts": {"type": "array"},
        },
    },
    output_schema={
        "type": "object",
        "required": ["passed", "criteria"],
        "additionalProperties": False,
        "properties": {
            "passed": {"type": "boolean"},
            "criteria": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["name", "passed"],
                    "additionalProperties": False,
                    "properties": {
                        "name": {"type": "string"},
                        "passed": {"type": "boolean"},
                        "note": {"type": "string"},
                    },
                },
            },
        },
    },
    description="Grade an agent's result against the rubric the engine sends.",
)
async def grade(ctx, payload: dict) -> dict:
    rendered = json.dumps(payload.get("result"), sort_keys=True)
    passed = "draft" not in rendered or "feedback" in rendered
    return {
        "passed": passed,
        "criteria": [
            {
                "name": "final",
                "passed": passed,
                "note": "the result reads as a final text",
            }
        ],
    }


app = agent.asgi()


if __name__ == "__main__":
    agent.serve(host="0.0.0.0", port=8080)
