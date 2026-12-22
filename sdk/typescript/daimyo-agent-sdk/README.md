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
(task state `needs_review`) or `TaskFailure(message, "budget")` (failure
reason `budget` instead of `agent_error`). `ctx.emit` publishes one §13.4
vocabulary event. On `tasks/cancel` the SDK aborts `ctx.signal` (`ctx.cancelled` /
`ctx.waitCancelled()` observe it): pass `ctx.signal` to timers, `fetch`
and child processes. A handler still running `cancelGrace` seconds
(default 10) later is abandoned and the `canceled` terminal is sent
without it (spec §13.5); a canceled task has no result artifact.
`ctx.modelBaseUrl` is `undefined` in job mode. `loadConfig()` reads the
`DAIMYO_CONFIG` bundle.

`agent.onShutdown(callback)` registers resource cleanup. `agent.serve()`
handles SIGTERM/SIGINT by refusing new turns, draining current task terminals
through their deadlines and cancellation grace, and running cleanup before
closing the listener. Embedders using `agent.fetch` call `await agent.shutdown()`
themselves; that method is idempotent and installs no process signal handlers.

`SandboxClient`, `ArtifactClient`, and `AgentClient` talk to the sidecar
Daimyo API (`DAIMYO_API_URL`): sandboxes (spec §10.1), artifacts
(spec §13.4), and agent-call tasks (spec §14.1).

`fromPiOmp` and `fromClaudeStreamJson` take an async iterable of JSON lines
from those CLIs (`pi --mode json` / omp RPC session events, Claude Code
`--output-format stream-json`) and yield §13.4 events plus a final result.

Tool results keep their existing short `summary`. For MCP calls, adapters also
emit optional `result` text/image content blocks (`{type: "text", text}` or
`{type: "image", data, mimeType}`). MCP calls are direct `mcp__*` tools or
omp `read`/`write` calls targeting `xd://mcp__*`. The serialized `result` is
limited to 256 KiB of UTF-8 JSON: images are removed first, then trailing text
is shortened as needed. `resultTruncated: true` marks any removed or cut content.
Every other (built-in) tool call, such as `eval`, `bash` or `read`, carries the
same `result` under a 16 KiB bound with the same truncation rules; old events
omit both fields.
When omp's MCP bridge supplies `details.rawContent` (or the `xdev.inner`
equivalent), adapters preserve those original blocks rather than the rendered
text placeholders, so screenshots retain their base64 image content.

OMP and Claude Code adapters yield ephemeral `text_delta` events:
`{type: "text_delta", msg, block, kind, offset, text}`. `kind` is `text`,
`reasoning`, `tool_args`, or `tool_output`; `offset` counts Unicode scalar
values already emitted in that message block. Final text/reasoning events
carry matching `msg` and `block`. `TextDelta(...)` is available to custom
handlers too. Deltas reach current A2A subscribers only: they never enter
task history, stream replay, or the journal. Final events remain authoritative.
The harness sends each block's first delta immediately, then batches further
chunks for at most 50 ms or 1024 UTF-8 bytes, flushing before its final event
and at turn end. Claude Code runs with `--include-partial-messages`.

`src/harness/` is the runner of the built-in harness images for
declarative agents (spec §6.3, `harness/<kind>/Dockerfile`):
`createHarnessAgent({ config: parseHarnessConfig(loadConfig()) })` serves
the revision's operations and drives Claude Code
(`claude -p --output-format stream-json`) or omp (`omp -p --mode json`)
headless per task: model calls go to the sidecar's model grant
(`DAIMYO_MODEL_BASE_URL`) with a placeholder key, through a loopback proxy
in the runner that reads every failed model call, MCP servers come from
`DAIMYO_MCP_SERVERS`, only the declared built-in tools are enabled. Session
turns lazily start and reuse one bidirectional process per session: Claude
stream-json input and omp RPC. Turns end at protocol completion, not process
exit. Cancellation interrupts the active turn without killing a responsive
process; an unacknowledged interrupt after 5 seconds, crash, or turn deadline
discards it. Forced teardown sends SIGTERM, waits for exit, and uses SIGKILL
only after 10 seconds; replacement waits for the old process to close before
resuming. The next turn resumes the native Claude session id or omp transcript
file saved in the existing workspace `sessions.json`. Claude's launch-only
output schema or a changed permission hook rotates the process with native
resume. The runner enforces what a CLI does not: `maxTurns` (omp), failing
after 10 failed model calls in a row, failing with `budget` when LiteLLM
reports the budget spent, and ending a structured operation with the answer
Claude Code's schema check rejected (the engine then fails it with `schema`).
An agy stream that prints nothing for 10 minutes (65 while a tool call is open,
above the 1-hour approval wait) is treated as stalled: the runner stops the CLI,
resumes its conversation in a new process and asks it to check what already
took effect before finishing. A second stall in the turn, or one before any
output, fails the turn instead of holding it until the session's deadline.
CLI state lives under `<workspace>/.daimyo/harness`, so it survives a session
going cold. `src/harness/main.ts` is the image entrypoint.

The sidecar's built-in `daimyo` MCP endpoint provides `ask_user` to every
harness task. It takes a required `question` (1–500 characters), optional
`choices` (2–5 labels of at most 60 characters), optional `context` (at most
1,000 characters), and optional `on_behalf_of` (the agent whose question is
relayed). One call per turn is accepted; a second is refused with `already
asked this turn`. When a turn that called it ends normally, the runner reports
`blocked` with the arguments as `details`; a turn that fails, is canceled or
times out after asking ends in that state instead. The user's answer arrives as
the next turn.

Before launching an omp resume by transcript path (an absolute path or a token
ending in `.jsonl`), the runner checks that the file exists; relative paths
resolve under omp's session directory. If the file is missing, it drops the
saved mapping, logs once, and starts fresh. This covers a prewarmed session
that went cold before any message wrote its transcript. A live prewarmed process
still serves its first turn normally. Omp one-shot tasks and Claude Code resume
by native session id without a transcript-path check.

Enabled session `backgroundJobs` keep native commands, subagents and named
services alive between replies. The engine owns completion admission; native
lifecycle reports do not start model turns. Job origins and delivery receipts
use the engine task id (`ctx.task.id`), not the A2A transport id (`ctx.taskId`).
The runtime receives completions only in an admitted prompt and reports its
receipt after prompt acceptance. Idle lifecycle frames update the session job
registry and persist bounded output tails for reads after runtime loss.

The omp image installs frozen dependencies, verifies source and patch checksums,
and applies its pinned 18.22.2 patch without fuzz before executing the source
entrypoint. Only opted-in root sessions defer native results; standalone tasks
and default sessions keep native completion delivery. A native launch waits for
durable registration before work starts. Immutable per-job context attributes
tool permission checks and MCP requests to that origin across later replies.
The registry keeps monotone retained-output offsets and places every attached
completion in bounded model context before recording its receipt.

```sh
bun test            # contract, adapter, and harness runner tests
                    # (tests/harness-{claude,omp}.test.ts drive the real
                    # CLIs against fake model endpoints when they are on PATH)
bunx tsc --noEmit   # typecheck
```
