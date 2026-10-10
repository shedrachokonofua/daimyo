# daimyo-agent-sdk

Python SDK for the Daimyo agent contract v1 (spec §13). An `Agent` is a
Starlette application serving A2A 0.3.0 JSON-RPC: `GET /readyz`, `GET /status`,
`GET /.well-known/agent-card.json`, and `POST /` with `message/stream`,
`tasks/get`, `tasks/cancel`, and `tasks/resubscribe`.

`a2a-sdk` is not used. The versions that implement `message/stream` speak a
newer protocol revision than the pinned 0.3.0 binding, so the SDK implements
that surface directly (spec §22).

```python
from daimyo_agent_sdk import Agent, Text

agent = Agent("echo", description="Echoes its input.")

@agent.operation("say", input_schema={"type": "object"}, output_schema={"type": "object"})
async def say(ctx, payload):
    await ctx.emit(Text(text="hello"))
    return {"echo": payload}

agent.serve()  # 0.0.0.0:8080
```

The handler receives `(ctx, input)`. `ctx.emit` publishes one vocabulary event
(`text`, `reasoning`, `tool_call`, `tool_result`, `file_change`, `artifact`,
`checkpoint`). On `tasks/cancel` the SDK cancels the handler's asyncio task:
the handler sees `asyncio.CancelledError` at its current await, with
`ctx.cancelled` true. One still running `cancel_grace` seconds (default 10)
later is abandoned and the `canceled` terminal is sent without it (spec
§13.5); a canceled task has no result artifact. `ctx.task` is the task
context (`configVersion` on the wire). `ctx.config` is the loaded bundle.
`ctx.model_base_url` is the sidecar model endpoint, or `None` in job mode
(`Agent(..., job=True)`). The return value becomes the final status data part `{"result": ...}`;
raising `Blocked(reason, details)` becomes `{"blocked": ...}`. The final
A2A state is `completed`, `canceled`, or `failed`.

The Strands hook provider is M2+. `ctx.emit` accepts a vocabulary model or a
dict with a `type` field so that provider can forward events unchanged.

`SandboxClient` and `AgentClient` (in `daimyo_agent_sdk.client`) talk to the
sidecar Daimyo API (`DAIMYO_API_URL`): sandboxes (spec §10.1) and agent-call
tasks (spec §14.1).

```python
from daimyo_agent_sdk import AgentClient, SandboxClient

with SandboxClient(org="seven30") as sandboxes:
    sandbox = sandboxes.create("shell", ttl="30m")
    for event in sandboxes.exec(sandbox["id"], ["echo", "hi"]):
        print(event)  # {"type": "stdout"|"stderr"|"exit", ...}
    sandboxes.delete(sandbox["id"])

result = AgentClient().call("seven30/marrow/echo", "say", {"text": "hi"})
```

Both clients are synchronous `httpx` clients; call them from
`asyncio.to_thread` inside async handlers.
