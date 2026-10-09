"""Fake Siege agent: deterministic `attack` findings and `file-issue` stubs.

Stand-in for the M3 Siege agent in the M4 e2e: `attack` returns two fixed
findings so the `staging-attack` workflow can exercise map, human triage,
and issue filing without a real browser sandbox.
"""

from __future__ import annotations

from daimyo_agent_sdk import Agent, Text
from daimyo_agent_sdk.agent import load_config

agent = Agent(
    "siege",
    description="Fake Siege agent: deterministic attack findings.",
    version="0.1.0",
    url="http://127.0.0.1:8080/",
    config=load_config(),
)

_issue_counter = 0


@agent.operation(
    "attack",
    input_schema={
        "type": "object",
        "required": ["stagingUrl", "repo", "sha"],
        "properties": {
            "stagingUrl": {"type": "string"},
            "repo": {"type": "string"},
            "sha": {"type": "string"},
        },
    },
    output_schema={
        "type": "object",
        "required": ["findings"],
        "properties": {
            "findings": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["title", "severity"],
                    "properties": {
                        "title": {"type": "string"},
                        "severity": {"type": "string"},
                        "detail": {"type": "string"},
                    },
                },
            },
        },
    },
    description="Attack the staging URL and return two fixed findings.",
)
async def attack(ctx, payload: dict) -> dict:
    await ctx.emit(Text(text=f"attacked {payload.get('stagingUrl', '')}"))
    return {
        "findings": [
            {"title": "reflected XSS in /search", "severity": "high"},
            {"title": "SQL injection in /login", "severity": "critical"},
        ]
    }


@agent.operation(
    "file-issue",
    input_schema={
        "type": "object",
        "required": ["finding"],
        "properties": {"finding": {"type": "object"}, "notes": {"type": "string"}},
    },
    output_schema={
        "type": "object",
        "required": ["issue"],
        "properties": {"issue": {"type": "string"}},
    },
    description="File an issue for a finding and return its number.",
)
async def file_issue(ctx, payload: dict) -> dict:
    global _issue_counter
    _issue_counter += 1
    finding = payload.get("finding", {})
    title = finding.get("title", "") if isinstance(finding, dict) else ""
    await ctx.emit(Text(text=f"filed issue for {title}"))
    return {"issue": f"#{_issue_counter}"}


app = agent.asgi()


if __name__ == "__main__":
    agent.serve(host="0.0.0.0", port=8080)
