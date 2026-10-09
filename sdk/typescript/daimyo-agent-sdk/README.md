# daimyo-agent-sdk

Daimyo agent contract v1 for TypeScript agents (spec §13): an A2A 0.3.0
JSON-RPC server with no framework dependency. Bun-first ESM; also runs on
Node ≥ 22.

```ts
import { Agent, Text } from "daimyo-agent-sdk";

const agent = new Agent("echo", { description: "Echoes its input." });

agent.operation("say", {
  inputSchema: { type: "object" },
  outputSchema: { type: "object", required: ["echo"] },
})(async (ctx, payload) => {
  await ctx.emit(Text({ text: "working" }));
  return { echo: payload };
});

await agent.serve("0.0.0.0", 8080);
// or: Bun.serve({ fetch: agent.fetch });
```

Handlers receive `(ctx, input)` and return the result, or raise `Blocked`
(task state `needs_review`). `ctx.emit` publishes one §13.4 vocabulary
event; `ctx.cancelled` / `ctx.waitCancelled()` observe `tasks/cancel`
(terminal event within 60 s); `ctx.modelBaseUrl` is `undefined` in job
mode. `loadConfig()` reads the `DAIMYO_CONFIG` bundle.

`SandboxClient`, `ArtifactClient`, and `AgentClient` talk to the sidecar
Daimyo API (`DAIMYO_API_URL`): sandboxes (spec §10.1), artifacts
(spec §13.4), and agent-call tasks (spec §14.1).

`fromPiOmp`, `fromCodexExecJson`, and `fromClaudeStreamJson` take an async
iterable of JSON lines from those CLIs (`pi --mode json` / omp RPC
session events, `codex exec --json` thread/item events, Claude Code
`--output-format stream-json`) and yield §13.4 events plus a final result.

```sh
bun test            # contract + adapter tests
bunx tsc --noEmit   # typecheck
```
