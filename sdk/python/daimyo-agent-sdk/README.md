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
`checkpoint`). `ctx.cancelled` reports `tasks/cancel`. `ctx.run` is the run
context (`configVersion` on the wire). `ctx.config` is the loaded bundle.
`ctx.model_base_url` is the sidecar model endpoint, or `None` in job mode
(`Agent(..., job=True)`). The return value becomes the final status data part `{"result": ...}`;
raising `Blocked(reason, details)` becomes `{"blocked": ...}`. The final
A2A state is `completed`, `canceled`, or `failed`.

The Strands hook provider is M2+. `ctx.emit` accepts a vocabulary model or a
dict with a `type` field so that provider can forward events unchanged.
