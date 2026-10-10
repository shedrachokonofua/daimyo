"""Browser probe agent: operation ``probe`` checks a URL in a sandbox.

Creates a browser sandbox, writes a Playwright script that loads the URL
and records its title and status, runs it, returns ``{findings: [...]}``
matching the output schema, and deletes the sandbox.

The sandbox class is the config bundle's ``sandboxClass`` value, else the
``BROWSER_PROBE_SANDBOX_CLASS`` environment variable, else ``browser``.
"""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any

from daimyo_agent_sdk import Agent, SandboxClient, Text
from daimyo_agent_sdk.agent import load_config

agent = Agent(
    "browser-probe",
    description="Probes a URL in a browser sandbox and reports findings.",
    version="0.1.0",
    url="http://127.0.0.1:8080/",
    config=load_config(),
)

DEFAULT_SANDBOX_CLASS = "browser"
SANDBOX_CLASS_ENV = "BROWSER_PROBE_SANDBOX_CLASS"


def sandbox_class(config: Any, environ: dict[str, str] | None = None) -> str:
    """The sandbox class to create: bundle ``sandboxClass``, env, then ``browser``."""
    if isinstance(config, dict):
        configured = config.get("sandboxClass")
        if isinstance(configured, str) and configured.strip():
            return configured.strip()
    from_env = (os.environ if environ is None else environ).get(SANDBOX_CLASS_ENV, "").strip()
    return from_env or DEFAULT_SANDBOX_CLASS


PROBE_SCRIPT = """\
from playwright.sync_api import sync_playwright

import json
import sys

url = sys.argv[1]
with sync_playwright() as p:
    browser = p.chromium.launch()
    page = browser.new_page()
    response = page.goto(url, wait_until="domcontentloaded", timeout=30000)
    findings = [
        {
            "title": page.title(),
            "url": page.url,
            "status": response.status if response else 0,
        }
    ]
    browser.close()
print(json.dumps({"findings": findings}))
"""


@agent.operation(
    "probe",
    input_schema={
        "type": "object",
        "required": ["url"],
        "properties": {"url": {"type": "string"}},
    },
    output_schema={
        "type": "object",
        "required": ["findings"],
        "properties": {
            "findings": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["title", "url", "status"],
                    "properties": {
                        "title": {"type": "string"},
                        "url": {"type": "string"},
                        "status": {"type": "integer"},
                    },
                },
            }
        },
    },
    description="Load a URL in a browser sandbox and report its findings.",
)
async def probe(ctx, payload: dict) -> dict:
    url = str(payload["url"])
    await ctx.emit(Text(text=f"probing {url}"))
    sandbox = SandboxClient(org=ctx.task.org)
    created = await asyncio.to_thread(
        sandbox.create,
        sandbox_class(ctx.config),
        None,
        {"probe": url},
        None,
    )
    sandbox_id = str(created["id"])
    try:
        await asyncio.to_thread(sandbox.write_file, sandbox_id, "probe.py", PROBE_SCRIPT.encode())
        # `exec` is a blocking generator over the SSE stream: drain it in the
        # worker thread so the event loop stays free while the script runs.
        events = await asyncio.to_thread(
            lambda: list(sandbox.exec(sandbox_id, ["python3", "probe.py", url], None, None, 300))
        )
        chunks: list[str] = []
        errors: list[str] = []
        for event in events:
            if event.get("type") == "stdout" and "data" in event:
                chunks.append(str(event["data"]))
            elif event.get("type") == "stderr" and "data" in event:
                errors.append(str(event["data"]))
            elif event.get("type") == "exit":
                if event.get("exitCode") not in (0, None):
                    detail = "".join(errors)[-2000:]
                    raise RuntimeError(f"probe script exited {event.get('exitCode')}: {detail}")
                if event.get("timedOut"):
                    raise RuntimeError("probe script timed out")
        output = json.loads("".join(chunks).strip().splitlines()[-1])
        findings = output["findings"]
        await ctx.emit(Text(text=f"found {len(findings)} page(s)"))
        return {"findings": findings}
    finally:
        await asyncio.to_thread(sandbox.delete, sandbox_id)


app = agent.asgi()


if __name__ == "__main__":
    agent.serve(host="0.0.0.0", port=8080)
