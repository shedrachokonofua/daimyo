# Agents as tools, discoverable thread agents, sessions that pick up new revisions

Status: design, 2026-10-25, approved in direction by Shedrach ("sure"). Motivation, from production on 2026-10-25:

- **Delegation lives in prose.** `orion` delegates through the generic Daimyo MCP `task_create` plus a prompt paragraph naming agents and operations. A project coordinator (moira/flash) inspected its own `mcp.json`, saw no travel tool, and told Shedrach no travel agent exists. Its prompt said otherwise, and the tool list won.
- **Running sessions keep old config.** A hot session runs the revision its pod started with. `:upgrade` only moves the pointer, which takes effect at the next cold start (§11a.1), and idle TTL is 24 h. A coordinator kept answering from the old prompt for hours after the fix was applied.
- **Never-used sessions break after a cold start.** An evicted session whose CLI never ran a turn cannot resume: the runner stores omp's transcript path when the CLI starts, but omp only creates the file on the first message. Thread `01M5RSB3E9SAZHQQBR9ZQHRD58` failed both turns with `Session "…jsonl" not found`.

Research basis: Orion `docs/subagents-research.md`. A specialist is called as a tool and the caller keeps the user; this is OpenAI's agents-as-tools and ADK's `single_turn`/`task`.

## 1. Agents as tools (Daimyo)

An agent's `calls` (e.g. `["trip-planner.ask", "dev.chat"]`) become tools in its own tool list, described by the callee. The caller's prompt no longer has to name other agents.

- **Grants file.** At mint the broker resolves each call to the target agent's current endpoint revision and adds to `GrantsFile` a `calls` list. Each entry has `call` (`<agent>.<operation>`), target `org` and `project` (for scoped task creation without reading the parent workload), `agent`, `operation`, `description` (target `spec.description`), `inputSchema` (the operation's, or the harness default `{prompt, files?}`) and `deadline`. A target that fails to resolve is left out and logged; it never fails the mint.
- **Built-in MCP server `agents`** on the sidecar, path `/agents/mcp` on `ports::MCP`, dispatched before grant routes like the memory server. The engine adds `agents` to `DAIMYO_MCP_SERVERS` when the list is non-empty. `agents` joins `daimyo` in the reserved grant names (`GrantNameReserved`).
- **Tools.** One per call:
  - **Name.** `<agent>_<operation>` with `-` replaced by `_`, e.g. `trip_planner_ask`, `dev_chat`.
  - **Description.** The callee's description, plus one line: "Runs the <agent> agent's <operation> operation as a child task and returns its answer; may take up to <deadline>."
  - **Input schema.** The operation's input schema.
- **Call.** The server creates the child task through the loopback API (`127.0.0.1:15003`, task token). On MCP initialization it issues a random `Mcp-Session-Id`. Its idempotency key is derived from the workload id, MCP client session id and JSON-RPC request id, so a retried request in the same client session reuses the child without colliding with another client's request ids. The server follows `GET /v1/tasks/{id}/events` to a terminal state, then returns:
  - on success, `result.text` when present, else the result JSON;
  - otherwise an error result naming the state, reason and message.

  There is no timeout beyond the parent's deadline. Event-stream and task-read transport/5xx failures retry after a short delay, reconnecting SSE with `Last-Event-ID` from the last complete frame. Permanent failures (including 401/403) return an error without retrying. If following fails permanently or the client disconnects before a terminal child state is known, the child is cancelled; known terminal outcomes are never cancelled. Parent cancellation already cascades (§7.3). API Problem details are included in tool errors, without forwarding raw response bodies or headers.
  Workload tokens may cancel only child tasks whose owner equals their own principal sub, including session tokens; org boundaries and forbids remain effective. Child event reads require the org's task-read policy.
- **Policy is unchanged.** Cedar `baseline-task-calls` still decides; the tool only exists for calls the revision declares.
- **Spec.** §9.1 gains the `agents` server row; §11a documents the tools.

## 2. Thread agents come from Daimyo (Orion)

Orion's hardcoded `THREAD_AGENTS` goes away.

- **Daimyo.** `AgentView`/`AgentDoc` gain `labels` (`metadata.labels` of the Agent CR), so a client can see an operator's opt-in.
- **Opt-in.** The label `orion.shdr.ch/thread: <operation>` marks an agent as a thread agent and names the operation its sessions use (`chat` for orion and dev, `ask` for trip-planner). The agent must also have `sessions.enabled`. `coordinator`, the feed agents and notes-keeper carry no label.
- **Orion.** Orion lists `GET /v1/orgs/personal/agents` (cached 60 s, last good list kept on error) and builds the thread agents (name, description, operation) from it.
  - New chat's picker shows each agent's name with its description as the hint.
  - `POST /api/threads` validates `agent` against the list.
  - The threads MCP `thread_start` schema is built per request: `agent` is an enum whose values are described by each agent's description.
  - The spare stays `orion`-only.
- **aether.** Descriptions and labels go on orion, dev and trip-planner. The orion and coordinator prompts lose their delegation and worker-agent paragraphs, which the tools now carry.

## 3. A hot session picks up a new revision at its next turn (Daimyo)

When the session supervisor dequeues a turn while no turn is running and the session's `revision_id` differs from the running pod's revision, it runs `go_cold` (sync memory, save workspace, release pod) and then `ensure_hot` on the new revision before running the turn. The conversation, workspace and journal survive as on any cold resume. The cost is one cold start, about 2–4 s, on the first turn after an upgrade. Orion already calls `:upgrade` on send when the session's revision is stale (`upgradeIfStale`), so a config change reaches a live conversation on its next message.

Pods created before launched-revision tracking have an unknown pod revision and cycle once before their next fresh turn. The migration must not infer a pod's revision from the upgrade pointer, which may already have moved while that pod stayed hot.

## 4. Fix: a never-used session survives a cold start

- **Daimyo harness runner** (`sdk/typescript/daimyo-agent-sdk/src/harness/runner.ts`). Before resuming a stored native session, check that the transcript exists for drivers that resume by path (omp). If it is missing, drop the mapping and start a fresh CLI session. No history is lost: a missing transcript means no turn ever ran.
- **Orion stopgap until the harness images deploy.** A spare whose session is no longer `hot` is closed and replaced, like a stale-revision spare, so New chat never inherits a cold, never-used session.

## Tests

- **Broker.** The grants file lists resolved calls with description and schema; an unresolvable call is skipped.
- **Sidecar `agents` server.**
  - `tools/list` names and schemas follow the calls.
  - `tools/call` creates the task with the idempotency key, follows events (fake API) and returns `result.text`.
  - Failure states become error results.
  - A client disconnect cancels the child.
  - A grant named `agents` is refused.
- **Engine.** A turn on a hot session whose pointer moved cycles cold→hot before running, keeping the workspace and history (existing session test rig). With no pointer change there is no cycle.
- **Runner.** A stored omp path that is missing starts a fresh session. One that exists resumes.
- **Orion.** The agent list from a fake Daimyo filters on label and sessions; the picker and `thread_start` enum follow it; an unknown agent gets 400; a cold spare is replaced.
- **Production E2E.**
  - A coordinator asked about travel starts a `trip-planner` thread, or an orion thread that calls `trip_planner_ask`, unprompted.
  - orion answers a travel question through `trip_planner_ask` and a cluster question through `dev_chat`.
  - A config change reaches a hot session on its next message.
  - A spare that is evicted and then used works.
