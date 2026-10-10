#!/usr/bin/env python3
"""M6 sessions gate: a four-turn conversation over the public MCP endpoint.

Drives one session of a sessions-enabled agent entirely through MCP Streamable
HTTP (spec §14.3), the same way Open WebUI's MCP client does:

  session_create -> session_send x3 (wait) -> session_events_tail
  -> wait for the idle TTL to take the session cold -> session_send (the turn
  that must recall an earlier turn) -> session_close.

The third turn asks what was recorded two turns earlier and the fourth, after
the cold resume, asks for everything recorded before it. Both answers have to
come back right, and the checkpoint the agent emits has to keep counting
across the resume. Prints one JSON object with the evidence.

Requires ``mcp==1.27.2`` (the version Open WebUI v0.11.4 vendors, whose
``streamablehttp_client`` takes headers) on Python 3.12:
``uv run --python 3.12 --with mcp==1.27.2 scripts/m6-gate.py``.

Usage:
  scripts/m6-gate.py --token "$TOKEN" --agent m6-notes \
      [--url https://daimyo.home.shdr.ch/mcp?org=qa] [--org qa] [--project qa] \
      [--idle-ttl 60s] [--cold-timeout 300]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
import urllib.request

NOTES = ["alpha-fern-41", "bravo-lark-42", "charlie-mink-43"]
# The question is itself a message, so two messages before it is the second
# note recorded (NOTES[1]); the first note is three messages back.
TWO_MESSAGES_AGO = NOTES[1]


def rest(base: str, token: str, method: str, path: str) -> dict:
    """One JSON request against the REST API, for the cold-state poll."""
    request = urllib.request.Request(
        base + path,
        method=method,
        headers={"authorization": f"Bearer {token}", "accept": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode())


def checkpoints(events: list[dict]) -> list[dict]:
    """The checkpoint payloads the agent emitted, in session order."""
    found = []
    for event in events:
        data = event.get("data")
        if isinstance(data, dict) and data.get("type") == "checkpoint":
            found.append(data)
    return found


async def run(args: argparse.Namespace) -> dict:
    from mcp import ClientSession
    from mcp.client.streamable_http import streamablehttp_client

    evidence: dict = {"url": args.url, "agent": args.agent, "turns": []}
    async with streamablehttp_client(
        args.url, headers={"authorization": f"Bearer {args.token}"}
    ) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()

            created = await tool(
                session,
                "session_create",
                {
                    "org": args.org,
                    "project": args.project,
                    "agent": args.agent,
                    "operation": "note",
                    "idleTtl": args.idle_ttl,
                    "idempotencyKey": f"m6-gate-{int(time.time())}",
                },
            )
            session_id = created["id"]
            evidence["sessionId"] = session_id
            evidence["createdState"] = created["state"]

            for index, note in enumerate(NOTES, start=1):
                evidence["turns"].append(
                    await turn(session, session_id, {"note": note}, f"m6-gate-t{index}")
                )

            question = await turn(
                session,
                session_id,
                {
                    "question": "what did I tell you two messages ago?",
                    "recall": "two-messages-ago",
                },
                "m6-gate-q1",
            )
            evidence["turns"].append(question)

            tailed = await tool(
                session, "session_events_tail", {"sessionId": session_id, "after": 0}
            )
            evidence["events"] = len(tailed["events"])
            evidence["nextAfter"] = tailed["nextAfter"]
            evidence["checkpoints"] = checkpoints(tailed["events"])

            cold = wait_until_cold(args, session_id)
            evidence["cold"] = cold

            resumed = await turn(
                session,
                session_id,
                {"question": "repeat every note I gave you, in order"},
                "m6-gate-q2",
            )
            evidence["turns"].append(resumed)
            evidence["resumedState"] = resumed["session"]["state"]

            tailed = await tool(
                session, "session_events_tail", {"sessionId": session_id, "after": 0}
            )
            evidence["checkpointsAfterResume"] = checkpoints(tailed["events"])

            closed = await tool(session, "session_close", {"sessionId": session_id})
            evidence["closedState"] = closed["state"]
    return evidence


async def tool(session, name: str, arguments: dict) -> dict:
    """One MCP tool call, failing loudly on an error result."""
    result = await session.call_tool(name, arguments)
    if result.isError:
        raise SystemExit(f"{name} failed: {result.content}")
    return json.loads(result.content[0].text)


async def turn(session, session_id: str, payload: dict, key: str) -> dict:
    """One ``session_send`` with ``wait``, retried when the 30 s wait runs out."""
    sent = await tool(
        session,
        "session_send",
        {
            "sessionId": session_id,
            "input": payload,
            "wait": True,
            "idempotencyKey": key,
        },
    )
    while sent["timedOut"]:
        await asyncio.sleep(5)
        sent = await tool(
            session,
            "session_send",
            {
                "sessionId": session_id,
                "input": payload,
                "wait": True,
                "idempotencyKey": key,
            },
        )
    task = sent["task"]
    return {
        "turn": sent["turn"],
        "task": task["id"],
        "state": task["state"],
        "result": task.get("result"),
        "session": {"state": sent["session"]["state"]},
    }


def wait_until_cold(args: argparse.Namespace, session_id: str) -> dict:
    """Poll the session until the idle TTL takes it cold, or time out."""
    base = args.rest or args.url.split("/mcp")[0]
    deadline = time.monotonic() + args.cold_timeout
    last = {}
    while time.monotonic() < deadline:
        last = rest(base, args.token, "GET", f"/v1/sessions/{session_id}")
        if last.get("state") == "cold":
            return {
                "state": "cold",
                "workspaceRef": last.get("workspaceRef"),
                "checkpoint": last.get("checkpoint"),
                "pod": session_pod(args, session_id),
            }
        time.sleep(5)
    raise SystemExit(f"session never went cold; last state {last.get('state')}")


def session_pod(args: argparse.Namespace, session_id: str) -> str | None:
    """Whether the session's pod still exists, when ``--tasks-namespace`` is set.

    A session pod is named ``task-<session id>`` (lowercased), the same name a
    task pod gets, and carries no session label.
    """
    if not args.tasks_namespace:
        return None
    import subprocess

    listed = subprocess.run(
        [
            "kubectl",
            "--context",
            args.context,
            "-n",
            args.tasks_namespace,
            "get",
            "pod",
            f"task-{session_id.lower()}",
            "-o",
            "name",
            "--ignore-not-found",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    return listed.stdout.strip() or None


def verdict(evidence: dict) -> list[str]:
    """What the gate asserts, as human-readable failures (empty means pass)."""
    failures = []
    turns = evidence["turns"]
    if [turn["state"] for turn in turns] != ["succeeded"] * 5:
        failures.append(f"turn states: {[turn['state'] for turn in turns]}")
    asked = turns[3]["result"] or {}
    if asked.get("answer") != TWO_MESSAGES_AGO:
        failures.append(f"two-messages-ago answer: {asked.get('answer')!r}")
    resumed = turns[4]["result"] or {}
    if resumed.get("answer") != json.dumps(NOTES):
        failures.append(f"resumed answer: {resumed.get('answer')!r}")
    if evidence["cold"]["state"] != "cold":
        failures.append("session did not go cold")
    if evidence["cold"].get("pod"):
        failures.append(f"session pod still exists: {evidence['cold']['pod']}")
    if evidence.get("resumedState") != "hot":
        failures.append(f"resume state: {evidence.get('resumedState')}")
    counts = [
        item["state"]["count"]
        for item in evidence["checkpointsAfterResume"]
        if isinstance(item.get("state"), dict)
    ]
    if counts != [1, 2, 3, 3, 3]:
        failures.append(f"checkpoint counts: {counts}")
    if evidence["closedState"] != "closed":
        failures.append(f"close state: {evidence['closedState']}")
    return failures


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="https://daimyo.home.shdr.ch/mcp?org=qa")
    parser.add_argument("--rest", help="REST base URL (default: derived from --url)")
    parser.add_argument("--token", required=True)
    parser.add_argument("--org", default="qa")
    parser.add_argument("--project", default="qa")
    parser.add_argument("--agent", default="m6-notes")
    parser.add_argument("--idle-ttl", default="60s")
    parser.add_argument("--cold-timeout", type=int, default=300)
    parser.add_argument("--tasks-namespace", help="namespace to check for the session pod")
    parser.add_argument("--context", default="admin@aether-k8s")
    args = parser.parse_args()

    evidence = asyncio.run(run(args))
    failures = verdict(evidence)
    evidence["pass"] = not failures
    evidence["failures"] = failures
    json.dump(evidence, sys.stdout, indent=2)
    sys.stdout.write("\n")
    sys.exit(0 if evidence["pass"] else 1)


if __name__ == "__main__":
    main()
