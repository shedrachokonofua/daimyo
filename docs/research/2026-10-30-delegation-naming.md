# What others call subagents, agent calls and background work

Research note, 2026-10-30. Question: are Daimyo's background-job kinds standard? The kinds are `agent` (native subagent), `call` (delegated call to another registered agent; see `docs/specs/2026-10-30-background-agent-calls-design.md`) and `command`, all under the umbrella "background job".

Every claim comes from official docs, protocol specs or published source; the URLs are listed at the end. Lines marked [INFERENCE] are our reading, not something the source states.

## 1. Native subagent (child context inside the same runtime)

| Product | Term | Identifiers |
|---|---|---|
| Claude Code / Agent SDK | subagent | `Agent` tool (old name `Task`, still an alias); `subagent_type`, `run_in_background`; `task_type: "local_agent"`; `parent_tool_use_id` |
| OpenAI Codex | subagent, agent thread | `spawn_agent`, `wait_agent`, `close_agent`, …; `CollabAgentToolCall`; `ThreadSourceKind.subAgent*` |
| Cursor | subagent | "Task tool"; frontmatter `is_background` |
| Gemini CLI | subagent | frontmatter `kind: local`; "exposed to the main agent as a tool of the same name" |
| OpenCode | subagent | agent `mode: subagent`; `task` tool with `subagent_type` |
| Amp | subagent | Task tool; `amp.createAgent` |
| omp | agent (spawned by the `task` tool) | `AsyncJobType = "bash" \| "task" \| "eval"` |
| OAR | subagent | `createSubagents`, `SubagentReport` |
| Infinity | thread / child thread | `spawn_thread`, `report_to_parent` |
| LangChain Deep Agents, MS Agent Framework | subagent | `SubAgent`, `AsyncSubAgent`; background agents |
| Google ADK | sub-agent | `sub_agents`, `transfer_to_agent` |
| OpenAI Agents SDK, Strands, AutoGen | agent as tool | `Agent.as_tool`, `AgentTool`, `TeamTool` |

**Finding:** "subagent" is close to universal. Only omp says "agent" and only Infinity says "thread". Daimyo's `agent` follows its pinned runtime (omp), not the field.

## 2. Delegated call to a separately deployed agent

| Product | Term | Identifiers |
|---|---|---|
| Gemini CLI | remote subagent | `kind: remote`, `agent_card_url`, over A2A |
| A2A protocol | remote agent (A2A server) | Agent Card; `Task` |
| MS Agent Framework | A2A agent | `A2AAgent` wraps a remote endpoint as an `AIAgent` |
| Strands | A2A agent | `A2AAgent(endpoint=...)`, usable "as a tool" |
| LangChain Deep Agents | async subagent with `url` | `AsyncSubAgent(name, description, graph_id, url)` |
| AWS Bedrock Agents | collaborator agent (of a supervisor agent) | `AssociateAgentCollaborator`, `agentCollaboration: SUPERVISOR` |
| Claude Code | none; "expose it as an MCP server" | `task_type: "remote_agent"` is a cloud session of Claude itself, not another agent |
| Codex, Cursor, OpenCode, omp, OAR, Infinity | none | (Cursor's "cloud subagent" is the same agent on a VM) |

**Findings:**

- No consensus. The recurring words are **remote** (Gemini, A2A, Claude's `remote_agent`) and **A2A agent** (Agent Framework, Strands).
- "Agents as tools" is ambiguous. OpenAI, Strands and AutoGen use it for the *in-process* case, while Daimyo §11a.8 uses it for the delegated case.
- [INFERENCE] "Remote" names the transport, not what distinguishes the callee in Daimyo. In Daimyo the callee is another registered agent with its own revision, identity, grants and deadline.

## 3. Umbrella for work that outlives the reply, and its completion signal

| Product | Umbrella | Completion |
|---|---|---|
| Claude Code | background task | `task_notification` (`completed \| failed \| stopped`); synthetic turn `origin.kind: "task-notification"`; tool result `status: "async_launched"` |
| OAR | task (`task_started` / `task_ended`) | report (`SubagentReport`, `onReport`); input marked as "a notification from that subagent" |
| MCP | task (task-augmented request) | `tasks/get`, `tasks/result`, optional `notifications/tasks/status`; poll first |
| A2A | task | push notification (`TaskPushNotificationConfig`), `returnImmediately` |
| MS Agent Framework | background agent / background response | `continuation_token`; tools `background_agents_start_task`, … |
| LangChain Deep Agents / LangGraph | background task / background run | `start_async_task`, `check_async_task`; webhook; `notify_parent` |
| AWS AgentCore | asynchronous task | `add_async_task`; `/ping` → `HealthyBusy` |
| omp | background job / async job | `async-result` delivery as `<system-notice>` |
| OpenCode | background (task tool `background`) | result injected as `synthetic: true` |
| Codex | background terminal (commands only) | "notification message" |
| Infinity | child thread | `report_to_parent` |

**Findings:**

- The common umbrella is **task**: "background task" or "async task".
- The common completion word is **notification**, with **report** as the alternative. Most products inject the completion as a turn marked non-human.

## Implications for Daimyo [INFERENCE]

- **The umbrella can't be "task" in Daimyo.** A Daimyo task is the core unit: every turn is a task, and the child of an agent call is a task. Calling a background job "task" would collide everywhere.
- **"Job" is the right fallback, though already overloaded.** omp and OpenCode use it. Inside Daimyo it also means a "job operation" (§13.6), the workflow-runner's `job` operation (§11.5) and `trigger.kind: "job"` (§11a.9). Keep "background job". Avoid adding a fourth meaning.
- **Kind `agent` → `subagent`.**
  - This matches nearly every competitor, including Claude's `local_agent` / "subagent".
  - It removes the clash with Daimyo's own `Agent` resource. "A job of kind `agent`" reads like "a job that is a Daimyo Agent", which is exactly what the new kind is.
  - Background jobs are implemented but not deployed, so renaming now costs:
    - one migration of `session_jobs.kind` values;
    - the Rust/TypeScript enums;
    - the Orion labels.
- **Kind `call` → `agent_call`.**
  - No external term is standard.
  - Daimyo already says "agent call" everywhere: the `tasks.agent_call` column, the `[agentCalls]` config and the `Too many agent calls in this turn` error.
  - `remote_agent` would match Gemini/A2A, but it describes transport rather than identity. It also collides with Claude's `remote_agent`, which is a cloud copy of the same agent.
- **Kind `command`.** No change needed. Others say `bash`, `local_bash` or "background terminal", and `command` is neutral.
- **Completion.** Daimyo's "completion" and "delivery" are internal names. The model-facing text already says "job completion notice", which matches the notification convention.

## Sources

- Claude Code / Agent SDK:
  - https://code.claude.com/docs/en/agent-sdk/typescript.md (`AgentInput`, `SDKTaskStartedMessage`, `SDKTaskNotificationMessage`, `SDKBackgroundTasksChangedMessage`)
  - https://code.claude.com/docs/en/sub-agents
  - https://code.claude.com/docs/en/agent-sdk/subagents
  - https://code.claude.com/docs/en/agents.md
- Codex:
  - https://github.com/openai/codex/blob/main/codex-rs/app-server-protocol/src/protocol/v2/item.rs
  - https://github.com/openai/codex/blob/main/codex-rs/app-server-protocol/src/protocol/v2/thread.rs
  - https://github.com/openai/codex/blob/main/codex-rs/core/src/tools/handlers/multi_agents_spec.rs
- omp: `@oh-my-pi/pi-coding-agent@18.14.0` tarball (https://registry.npmjs.org/@oh-my-pi/pi-coding-agent/-/pi-coding-agent-18.14.0.tgz), files:
  - `src/async/job-manager.ts`
  - `src/prompts/tools/async-result.md`
  - `src/prompts/tools/task.md`
  - `src/modes/rpc/wire/events.ts`
- Cursor: https://cursor.com/docs/subagents.md
- Gemini CLI:
  - https://github.com/google-gemini/gemini-cli/blob/main/docs/core/subagents.md
  - https://github.com/google-gemini/gemini-cli/blob/main/docs/core/remote-agents.md
- OpenCode:
  - https://opencode.ai/docs/agents/
  - `packages/opencode/src/tool/task.ts`. Read from a fork mirror, because the upstream raw URL returned 404.
- Amp:
  - https://ampcode.com/docs/markdown/models-and-subagents
  - https://ampcode.com/docs/markdown/customize/plugins
- Infinity:
  - https://infinity.hydro.run/docs/infinity-runtime/built-in/threading
  - https://infinity.hydro.run/docs/infinity-code/background-agents
- OAR:
  - https://github.com/botiverse/oar/blob/main/docs/spec/subagents.md
  - https://github.com/botiverse/oar/blob/main/docs/spec/record-stream.md
  - https://github.com/botiverse/oar/blob/main/packages/oar/src/agents/types.ts
- OpenAI Agents SDK: https://openai.github.io/openai-agents-python/tools/
- Google ADK:
  - https://raw.githubusercontent.com/google/adk-docs/main/docs/tools-custom/function-tools.md
  - https://raw.githubusercontent.com/google/adk-docs/main/docs/workflows/collaboration.md
- LangChain / LangGraph:
  - https://docs.langchain.com/oss/python/langchain/multi-agent/subagents.md
  - https://docs.langchain.com/oss/python/deepagents/async-subagents.md
  - https://docs.langchain.com/langsmith/background-run.md
  - https://docs.langchain.com/langsmith/use-webhooks.md
- MS Agent Framework:
  - https://learn.microsoft.com/en-us/agent-framework/agents/background-agents
  - https://learn.microsoft.com/en-us/agent-framework/integrations/by-component/agent-services/a2a
- AutoGen: https://microsoft.github.io/autogen/stable/reference/python/autogen_agentchat.tools.html
- Strands:
  - https://strandsagents.com/latest/documentation/docs/user-guide/concepts/multi-agent/agents-as-tools/
  - https://strandsagents.com/latest/documentation/docs/user-guide/concepts/multi-agent/agent-to-agent/
- AWS:
  - https://docs.aws.amazon.com/bedrock/latest/APIReference/API_agent_AssociateAgentCollaborator.html
  - https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/runtime-long-run.html
- A2A: https://a2a-protocol.org/latest/specification/
- MCP Tasks: https://modelcontextprotocol.io/specification/2025-11-25/basic/utilities/tasks.md
