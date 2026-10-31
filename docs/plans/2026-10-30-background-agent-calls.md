# Background Agent Calls Implementation Plan

> **For agentic workers:** Implement your task only. Do not run builds, tests, linters or formatters while sibling tasks are editing; the integration owner runs every check once on the Coder workspace (`scripts/remote.sh`, host `daimyo-dev`) after edits settle.

**Goal:** A session agent can start a delegated agent call with `background: true`. The call returns immediately, the parent can go cold, and the child's answer arrives as an admitted job-completion turn.

**Architecture:** A background call is an engine-owned session job of kind `agent_call` under the reserved generation `engine`. It is registered when the child task is admitted, settled when the child task becomes terminal, and delivered through the existing §11a.9 completion path. Nothing runs in the parent's pod, so the job does not keep the session hot.

**Tech Stack:** Rust (sqlx/PostgreSQL, axum, hyper sidecar), TypeScript/Bun harness SDK.

**Spec:** `docs/specs/2026-10-30-background-agent-calls-design.md`. Base: SPEC-0001 §11a.8 (agents as tools) and §11a.9 (background jobs).

## Global Constraints

- The job kind is `agent_call`; native subagents are `subagent`. The generation is `daimyo_types::jobs::ENGINE_GENERATION` (`"engine"`). The job id is `daimyo_types::jobs::scoped_job_id(session, ENGINE_GENERATION, child_task_id)`, and its `nativeId` is the child task id.
- Background calls exist only for **session** workloads whose pinned revision enables `sessions.backgroundJobs`. One-shot tasks keep blocking calls.
- The answer text is `daimyo_types::agent_result::render(agent, task, state, body)` for both blocking and background calls. Do not keep a second copy of the wrapper.
- A running `agent_call` job never makes the session busy. Pending and claimed deliveries still do.
- A background child is exempt from its spawning turn's cancel cascade. Session close and expiry cancel it.
- Never fabricate outcomes: the job turns terminal only when the child task does.

## Shared Contract (already in `daimyo-types`)

- `JobKind::{Subagent, Command, AgentCall}`; wire `subagent | command | agent_call`. `JobKind::NATIVE` = `[Subagent, Command]` replaces the old `ALL` (runtime capability and handshake).
- `BackgroundJob.child_task: Option<String>` (`childTask`). Every existing `BackgroundJob { .. }` literal gains `child_task: None`.
- `JobCounts.agent_call: u32` (`agentCall`).
- `GrantsFile.background_calls: bool` (`backgroundCalls`, default false). Every `GrantsFile { .. }` literal gains `background_calls: false`.
- `daimyo_types::jobs::{ENGINE_GENERATION, scoped_job_id}`. Store callers switch from `daimyo_store::session_jobs::scoped_job_id` to the types function; delete the store copy.
- `daimyo_types::agent_result::{HEADER, escape_xml, render}`.
- Task creation body (`POST /v1/tasks`, API `CreateTaskRequest` and engine `CreateTask`): `background: bool` (serde default false; camelCase `background`).

---

### Task 1: Engine, store, API and broker

**Files:** `crates/daimyo-store/migrations/0057_background_agent_calls.sql` (new), `crates/daimyo-store/src/{tasks.rs,session_jobs.rs,sessions.rs}`, `crates/daimyo-engine/src/{admission.rs,view.rs,completion.rs}`, `crates/daimyo-engine/src/session/{mod.rs,jobs.rs,supervise.rs}`, `crates/daimyo-api/src/{dto.rs,routes/tasks.rs,routes/sessions.rs,routes/openapi.rs}`, `crates/daimyo-broker/src/broker.rs`, plus every `BackgroundJob` literal in `bins/daimyo-molecule/src/run.rs`, `crates/daimyo-store/tests/session_jobs_test.rs`, `crates/daimyo-engine/tests/sessions.rs`, `crates/daimyo-workflow/tests/engine.rs`.

1. **Migration 0057.**
   - `ALTER TABLE tasks ADD COLUMN background_call boolean NOT NULL DEFAULT false;`
   - `ALTER TABLE session_jobs ADD COLUMN child_task text;`
   - `CREATE INDEX session_jobs_live_agent_calls ON session_jobs (session_id) WHERE kind = 'agent_call' AND state IN ('running','stopping');`
   - `CREATE INDEX session_jobs_child_task ON session_jobs (child_task) WHERE child_task IS NOT NULL;`
2. **Store `session_jobs`.**
   - `parse_kind` accepts `agent_call`. The row mapping reads and writes `child_task`.
   - `busy` ignores live `agent_call` jobs.
   - `end_live` excludes `agent_call` jobs.
   - New `register_agent_call(conn, session, org, job: &BackgroundJob) -> Result<BackgroundJob>`: inserts or returns the existing row by id (idempotent).
   - New `stop_agent_calls(conn, session) -> Result<Vec<BackgroundJob>>`: moves live `agent_call` jobs to `stopping` and returns them, so close/expiry can cancel each child.
   - New `settle_agent_call(conn, child: &TaskRow) -> Result<Option<(SessionId, BackgroundJob)>>`, under the session row lock (lock order session → deliveries):
     - Maps the child state: `succeeded→succeeded`; `failed|timed_out|needs_review→failed` with `summary` naming the child state and failure message; `canceled→canceled`; `lost→lost`.
     - Sets `result` to the JSON string `agent_result::render(job label agent, child id, child state, body)`. The body is the child's `result.text` when it is a string, else the result JSON; for a non-success it is `"<state>: <failure_message>"`. Sets `ended_at` and `revision + 1`.
     - Inserts one `pending` delivery, or `suppressed` with reason `closed` when the session is closed.
     - Appends the `daimyo.session.job.v1` event, built exactly as the engine's `emit_job` builds it (move that builder into the store and make engine `emit_job` call it, so there is one builder). Notifies the session.
     - A job already terminal is left alone (idempotent).
3. **Store `tasks`.**
   - `NewTask`/insert carries `background_call`, and `TaskRow` exposes it.
   - `cancel_calls` and `flagged_admitted_calls` add `AND NOT background_call`.
   - `call_counts(conn, parent)` concurrent = the parent's nonterminal agent calls **plus** the nonterminal background calls of the parent's session (via `session_jobs` live `agent_call` rows for `tasks.session_id` of the parent). Total stays per parent turn.
   - In `transition`, when `to.is_terminal()` and the task has `background_call`, call `session_jobs::settle_agent_call` in the same transaction.
4. **Admission** (`admission.rs`, `view.rs`). `CreateTask.background` must be honoured only when **all** of these hold:
   - the principal is a session workload;
   - the session's pinned revision has `sessions.backgroundJobs`;
   - this is an agent call (`agent_call == true`).

   Otherwise refuse with `422 invalid-input` and detail `background calls need a session with background jobs`.

   When honoured, admission:
   - locks the session row before the parent-turn lock;
   - inserts the child with `background_call = true`;
   - registers the job with `kind: AgentCall`, `generation: ENGINE_GENERATION`, `native_id`/`child_task` = child id, `origin_task`/`origin_turn` = parent turn, `parent_tool_call_id` = `"api"` unless the body carries one (see Task 2: the sidecar sends `parentToolCallId` = `mcp:<mcp-session>:<json-rpc id>` in the create body as `parentToolCallId`), `label` = `<agent>.<operation>`, `state: Running`, `started_at = created_at = now`;
   - emits the job event in the same transaction.

   An idempotent replay returns the existing child without re-registering.
5. **Session lifecycle** (`session/mod.rs`, `session/jobs.rs`, `session/supervise.rs`).
   - **Waking a cold parent.** `queue_completion_batch` currently returns `None` unless the session is `hot`. A cold session with runnable pending deliveries is warmed through the existing `warm` path with a new trigger constant `WARMED_BY_JOB` (beside `WARMED_BY_MESSAGE`/`WARMED_BY_WARM`), then queues the completion turn. Hot-slot refusal leaves the delivery pending (existing quota backoff).
   - **Discovery.** Session work discovery must find a cold session whose deliveries are pending. Reuse the existing `w:sessions` notification (`settle_agent_call` notifies the session) plus the periodic scan, so a crash between the child's terminal commit and the wake is recovered.
   - **Close and expiry.** Where `end_live` is called (session `mod.rs` close, `supervise.rs` expiry), also call `stop_agent_calls` and, for each returned job, `tasks::request_cancel` the child with `set_cancel_message("session <id> closed")` (or `expired`), emitting each stopping snapshot.
   - **`POST …/jobs/{job}:stop`.** On an `agent_call` job: record `stopping`, request the child's cancel with message `stopped by <principal sub>`, return 202. No pod control.
   - **`POST …/job-events`.** Refuses `kind: agent_call` with `422 invalid-input`.
   - **Capability.** The session view's `backgroundJobs.kinds` = the native kinds (`JobKind::NATIVE`) plus `AgentCall` when the revision has `backgroundJobs` and non-empty `calls`. The runtime handshake validates against `JobKind::NATIVE`.
   - **Counts.** `job_counts` counts `AgentCall` into `agent_call`.
6. **API.**
   - `CreateTaskRequest` gains `background: Option<bool>` and `parentToolCallId: Option<String>`, passed to the engine `CreateTask`.
   - `JobCountsDoc` gains `agentCall`.
   - The OpenAPI document lists both.
   - `GET /v1/workload/parent` keeps its shape; its `childCalls.concurrent` uses the new `call_counts`.
7. **Broker.** When minting a session workload's grants, set `background_calls = true` iff the pinned revision enables `sessions.backgroundJobs` and the resolved `calls` list is non-empty.

**Tests (permanent, beside existing suites):**
- **`session_jobs_test`:**
  - `register_agent_call` is idempotent.
  - `busy` ignores a running `agent_call`.
  - `settle_agent_call` maps each child state and inserts exactly one delivery, or a suppressed one when closed.
  - Settling twice is a no-op.
- **Engine `sessions` tests (dev stack):**
  - A background child created by a session token registers a job and the turn can succeed while the child runs.
  - Cancelling the spawning turn leaves the child running.
  - Child success creates one completion that a job-origin turn receives.
  - Closing the session cancels the child.
  - A task token, or a session without `backgroundJobs`, gets 422.

### Task 2: Sidecar `agents` server

**Files:** `bins/daimyo-sidecar/src/{agents.rs,agents_tests.rs,policy.rs,mcp_tests.rs}` (GrantsFile literals).

1. `child_result` uses `daimyo_types::agent_result::render`; delete the local `escape_xml`.
2. **`tools/list`.** When `grants.background_calls` is true **and** the call's `inputSchema` is an object schema (`type: "object"` or has `properties`) **and** `properties` has no `background` key:
   - add `properties.background = {"type":"boolean","description":"Start the call and continue without its answer. The result arrives in a later message."}`;
   - append the description line `Pass background: true to start it and get the answer in a later message instead of waiting.`

   Otherwise list the tool unchanged.
3. **`tools/call`.** Read `arguments.background` only if the tool advertised it:
   - A non-boolean value is an MCP tool error.
   - When `true`, remove the key from the input. Create the child through the loopback API with `background: true` and `parentToolCallId: "mcp:<mcp-session-id>:<json-rpc id>"`, using the same idempotency key derivation.
   - Do **not** follow events, and do not cancel on disconnect.
   - Release the local concurrent slot once the create response arrives; the persisted count carries it from then on.
   - Reply with `content[0].text` = `render(agent, child, "running", "Started <agent> <operation> in the background as job <job id>. Its result will arrive in a later message; do not wait for it or call it again.")`, `isError: false` and `_meta: {task, agent, operation, job}`, where job = `scoped_job_id(session id from grants.workload, ENGINE_GENERATION, child)`.
   - `false` or absent keeps today's blocking path unchanged.
4. **Tests in `agents_tests.rs`:**
   - The property and description line are listed only with `backgroundCalls` and an object schema without its own `background`.
   - A background call returns before the child is terminal (the fake API never ends it) with the start text and `_meta.job`.
   - The create body carries `background: true` and no `background` input field.
   - The total budget is spent, and the concurrent slot is released after the reply.
   - A non-boolean `background` is a tool error.
   - Without `backgroundCalls`, a callee field named `background` passes through as input.

### Task 3: Harness SDK delivery

**Files:** `sdk/typescript/daimyo-agent-sdk/src/{background-jobs.ts,harness/session-jobs.ts}` and tests.

1. `JobKind` = `"subagent" | "command" | "agent_call"`. `BackgroundJob.childTask?: string`, parsed when present. `ENGINE_GENERATION = "engine"`.
2. `SessionJobs.unconsumed` and `unconsumedDeliveries` keep deliveries whose job generation is the runtime's, **or** whose `kind === "agent_call"` and generation is `ENGINE_GENERATION`.
3. `SessionJobs.deliver` passes only native deliveries to `native.deliver`. `agent_call` deliveries are already in the prompt (`completionNotice`); count them as placed and receipt them through the same spool path native deliveries use.
4. `completionNotice` renders an `agent_call` job's `result` like any job. Its `result` is the already-wrapped answer; keep it verbatim within the existing cap.
5. **Tests:** an `agent_call` delivery with generation `engine` is kept, placed once, receipted once, and not sent to `native.deliver` on omp or Claude.

### Task 4: Integration, verification, docs, deploy (integration owner)

1. On Coder (`DAIMYO_REMOTE_DIR=daimyo-rename scripts/remote.sh …`):
   - `cargo fmt --all --check`;
   - `cargo clippy --workspace --all-targets -- -D warnings` (`SQLX_OFFLINE`, after `cargo sqlx prepare` against an isolated PostgreSQL if queries changed);
   - the store/engine/sidecar/API suites with an isolated PostgreSQL, NATS and S3 as available;
   - the TypeScript suite plus `tsc`.
2. Update SPEC-0001 §6.5, §9.1, §11a.8, §11a.9, §12.1 and §14.1 to match.
3. Commit, push `main`, wait for the main pipeline images, resolve digests, back up PostgreSQL, and pin server, sidecar, claude-code and omp in `aether/tofu/home/kubernetes/daimyo.tf`. Apply the targeted `helm_release.daimyo`. The pre-upgrade hook runs migrations 0056 and 0057.
4. Smoke on aether with a throwaway session agent that enables `backgroundJobs` and `calls` echo: a background call returns at once, the parent goes cold, the completion wakes it and lands exactly once. Then delete the throwaway agent.

## Observed Evidence (2026-10-31)

- **Coder (`scripts/remote.sh`, cluster dev services):**
  - fmt, Clippy with warnings denied and `sqlx prepare --check` pass.
  - The workspace tests, the engine lib and the `agent`, `canary`, `durable`, `session_files` and `sessions` binaries pass, `sessions` 150/150. This includes the new store and engine agent-call tests.
  - The TypeScript suite passes except the real-CLI `two background jobs` test, which fails the same way at d5dfb4f in that workspace. `tsc` passes.
- **Main pipelines:** 9177 (c151904) all green, 9181 (1c24a22) `ts-test` and the claude-code harness green.
- **aether, helm revisions 95 and 96:**
  - server and sidecar c151904, claude-code harness 1c24a22;
  - omp left on its separately built 18.14.1 harness (harness-1030a, then harness-1031a in revision 97);
  - migrations 0051–0057, after the CNPG backup `daimyo-pg-pre-bgcalls-202610310642`.
- **Production smoke (org `qa`, throwaway claude-code agent `e2e-bgcall` calling `e2e-omp.ask`, since deleted):**
  - **Hot parent.** The tool call carried `background: true` and returned the wrapped start text at once. Turn 1 answered `STARTED`. The `agent_call` job settled `succeeded` with the wrapped `PONG`, and a second, job-origin turn answered `RESULT PONG`.
  - **Cold parent.** The child ran `sleep 240`. The parent went `cold` while it ran, the completion warmed it, and turn 2 answered `RESULT SLEPT`.
  - **Found and fixed (1c24a22).** The SDK validated a job-origin turn's delivery envelope against the operation's user-input schema, so harness operations requiring `prompt` refused every completion turn. Such turns now skip that check and prompt from the completion notice.
  - **Regression.** A turn on the existing claude-code agent `d-r2-cc-int` succeeded on the new harness.
- **omp parents (helm revision 101, omp and claude-code harness c2fb823, main pipeline 9257).** Main's omp harness is omp 18.14.1 with the job patch. The same throwaway agent on harness `omp`:
  - **Hot parent.** Turn 1 answered `STARTED`; the `agent_call` job settled `succeeded` with the wrapped `PONG`; job-origin turn 2 answered `RESULT PONG`.
  - **Cold parent.** The child ran `sleep 200` past the 2-minute idle window; the completion warmed the parent, and turn 2 answered `RESULT SLEPT`.
  - **Regression.** A default-session turn on `d-r2-cc-int` succeeded on the new claude-code harness.
  - The `orion` agent now enables background jobs (`budgetUsd: 20`, revision r-51 on omp c2fb823).
- **Not exercised in production:** pod loss mid-call (acceptance 5) and stopping a call through `:stop`. Both are covered only by the store and engine tests.
