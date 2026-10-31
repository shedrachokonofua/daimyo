# Background agent calls

Status: implemented (ecb42b3, 1c24a22) and deployed on aether 2026-10-31; omp parents since helm revision 101 (omp harness c2fb823). Direction approved by Shedrach. The model chooses background per call, and a running call does not keep the parent hot. Production evidence is in `docs/plans/2026-10-30-background-agent-calls.md`.

Extends SPEC-0001 §11a.8 (agents as tools) and §11a.9 (background jobs). On implementation, update those sections and §6.5, §9.1, §12.1 and §14.1 in the same change.

## 1. Problem

An agent call (`<agent>_<operation>`) is a blocking MCP tool call. The sidecar's `agents` server creates the child task, then follows `GET /v1/tasks/{id}/events` until the child is terminal (`bins/daimyo-sidecar/src/agents.rs:227-277`). While it waits:

- The parent reply stays open. Every human message queues behind it (§11a.3).
- The parent session stays hot. Its pod, grants and hot slot are held for the child's whole run, which can be up to the callee's deadline (one hour by default, `call_deadline_default`).
- If the MCP client disconnects, the child is cancelled (`CallBody::drop`), so a parent CLI restart throws away the child's work.

§11a.9 already gives sessions everything needed to deliver a result later: session-owned jobs, durable completions, admitted follow-up turns and delivery receipts. What is missing is a job whose execution is a Daimyo child task, not a native process.

Prior art: Infinity (hydro-project) treats a waiting agent as pure data and wakes it when a tool result arrives through a callback. OAR (botiverse) routes subagent reports through `deliver`, which wakes an idle parent or queues behind a running one.

## 2. Decisions

| # | Decision | Rationale |
|---|---|---|
| D1 | The **model chooses per call**. Each agent tool gains an optional `background: true` argument. Without it, the call blocks exactly as today. | The caller knows whether it needs the answer before it replies. Quick lookups stay inline and need no second turn. |
| D2 | A background call is a session job of a new kind, **`agent_call`**, owned by the engine. Its execution is the child task. Native subagents are kind `subagent`. | This reuses the §11a.9 projection, events, deliveries, follow-up admission, receipts, rewind and close rules. No second completion path. The names follow `docs/research/2026-10-30-delegation-naming.md`: "subagent" is the industry term for an in-runtime child, and "agent call" is Daimyo's existing term for delegation (`tasks.agent_call`, `[agentCalls]`). |
| D3 | A running `agent_call` job **does not keep the session busy**. A pending or claimed completion still does. When the result arrives, a cold parent is warmed through hot admission. | The child runs in its own pod, so nothing in the parent's pod must stay alive. Idle parents cool as usual, which is the cost saving. |
| D4 | `agent_call` jobs live under the reserved generation **`engine`**, never a runtime generation. | Runtime generations are ULIDs (`session/jobs.rs:606`), so `engine` cannot collide. Losing a pod or replacing the runtime (`lost_generation`) must not touch a child that runs elsewhere. A pod cannot report against `engine`, because it is never the session's current generation. |
| D5 | Only sessions whose pinned revision enables `sessions.backgroundJobs` get background calls. One-shot tasks keep blocking calls. | Delivery needs the session job module and the follow-up scheduler. A standalone task has no later turn to deliver to (§11a.9: standalone tasks remain turn-owned). |
| D6 | The parent link stays on the spawning turn, but a background child is **exempt from the turn's cancel cascade**. Session close and expiry cancel it. | §11a.9 says interrupt acts on the current reply, never on backgrounded jobs. Today `tasks::cancel_calls` cancels every live child when the turn ends canceled, timed out or lost (`tasks.rs:642-665`). That would kill a background call whenever the spawning turn is interrupted or its pod dies. |

## 3. Non-goals

- Agent calls from inside a **native** background subagent. Today `GET /v1/workload/parent` refuses a session with no running turn, and the `agents` server ignores `X-Daimyo-Background-Job`. That is a separate change to how origin is resolved.
- Background calls from molecule agents. Molecule refuses `calls` at compile (SPEC-0003 §10).
- Steering a running parent with the result. Completions reach a running turn only at a safe step boundary, as for every job (§11a.9). Mid-turn steering is its own design.
- A wait tool. A model that needs the answer now makes a blocking call.

## 4. Model contract

**Tool list.** The `agents` server adds a `background` property to a call's tool only when all of these hold:

- the grants file has `backgroundCalls: true` (§5);
- the callee's input schema is an object schema;
- that schema does not already declare a top-level `background` property.

The added property is:

```json
"background": {
  "type": "boolean",
  "description": "Start the call and continue without its answer. The result arrives in a later message."
}
```

The tool description gains one line: `Pass background: true to start it and get the answer in a later message instead of waiting.` A callee whose schema already has a `background` field, or whose schema is not an object, is listed unchanged and is always blocking.

**Call.** The sidecar removes `background` from the arguments before the callee sees the input. A background call returns as soon as the child and its job are registered (§6). The result has the same `Output of another agent` header and `<agent_result agent task state="running">` wrapper as a blocking call, and its text is:

```
Started <agent> <operation> in the background as job <job id>. Its result will arrive in a later message; do not wait for it or call it again.
```

`_meta` carries `{task, agent, operation, job}`. Errors before the child exists stay ordinary tool errors, as today.

**Result.** The child's terminal outcome arrives as a job completion (§8). Its `result` holds exactly the text a blocking call would have returned (header plus escaped `<agent_result …>`). Move the wrapper that builds it out of the sidecar (`child_result`) into `daimyo-types`, so the sidecar and the engine share one implementation. Do not copy it.

## 5. Grants

- `GrantsFile` gains `backgroundCalls: bool` (default `false`; older files read as `false`).
- The broker sets it only when the workload is a session, its pinned revision enables `sessions.backgroundJobs`, and `calls` is non-empty.
- When it is true, the session view advertises `agent_call` in `backgroundJobs.kinds` (§11a.9 capability reporting).

## 6. Admission and registration

The sidecar creates the child through the loopback API, as for a blocking call, with `background: true` in the body. The idempotency key is derived as today: workload id, resolved parent turn, MCP session id and JSON-RPC request id.

Admission of a background call checks everything a blocking call checks: Cedar `baseline-task-calls`, depth and cycle walk, quotas, budgets and input schema. In addition it:

1. Requires a **session** workload token whose session's pinned revision enables `sessions.backgroundJobs`. Otherwise it refuses with `422 invalid-input` ("background calls need a session with background jobs"). A task token is refused the same way.
2. Takes the **session row lock** before the parent turn lock. This matches the §11a.9 lock order (session, then deliveries) and the session-before-turn order in agents-as-tools.
3. Counts limits (§9) and refuses with the existing `Too many agent calls in this turn`.
4. In the same transaction:
   - inserts the child with `agent_call = true` and the new `background_call = true`;
   - registers the job: `kind: agent_call`, `generation: engine`, `nativeId` = child task id, `originTask`/`originTurn` = the spawning turn, `parentToolCallId` = `mcp:<mcp session id>:<json-rpc id>`, `label` = `<agent>.<operation>`, `childTask` = child task id, `state: running`;
   - emits `daimyo.session.job.v1`.

An idempotent replay returns the existing child and job without spending another call.

The child's deadline is the callee operation's deadline, as for a blocking call. It no longer has to fit inside the parent turn, because nothing waits on it.

## 7. Lifecycle

`tasks::transition` is where an admitted task becomes terminal (`tasks.rs:470`). It already runs the cancel cascade (`tasks.rs:584-587`). A child refused at admission never reaches it, but it registers no job either: the refusal rolls back registration (§6), and the tool returns the error. When the task has `background_call`, the same transaction also does the following.

**Job state.** Moved to the terminal state that matches the child:

| Child | Job |
|---|---|
| `succeeded` | `succeeded` |
| `failed`, `timed_out`, `needs_review` | `failed`, with `summary` naming the child state and reason |
| `canceled` | `canceled` |
| `lost` | `lost` |

**Job fields.** `result` is set to the shared wrapper (§4) and `endedAt` is set. A job snapshot event is emitted.

**Delivery.** A `pending` delivery is inserted, unless the session is closed. A closed session suppresses it, as `end_live` does.

**Stop.** `POST /v1/sessions/{id}/jobs/{job}:stop` on an `agent_call` job:

- records `stopping`;
- requests the child's cancel, with `cancel_message` = `stopped by <principal>`;
- returns `202`.

The job becomes terminal only when the child does. A stop never forwards pod control, because no native process exists. Stop failures and stopped calls are completions, as for every job.

**Cancel cascade.** `tasks::cancel_calls` and `flagged_admitted_calls` skip children with `background_call`. A background child's own calls still cascade from it as usual.

## 8. Session interactions

**Cooling and eviction.** `session_jobs::busy` ignores `running`/`stopping` jobs of kind `agent_call`. Pending and claimed deliveries of any kind still count as busy. An upgrade that replaces the process does not wait for `agent_call` jobs, because they are not in the process.

**Waking a cold parent.** Today `queue_completion_batch` returns early unless the session is `hot` (`session/jobs.rs:1358`). Change it so that a cold session with runnable pending deliveries is warmed through `warm` with a new trigger, `WARMED_BY_JOB`, under the session lock, then queues the completion turn:

- Hot-slot refusal (`quota-exceeded`) leaves the delivery pending and retries through the existing quota-deferral backoff.
- An owner who may no longer use the session refuses the deliveries, as today, and does not warm the session.
- The child's supervisor wakes session discovery after committing the terminal transition.
- A crash between that commit and the wake is covered by session discovery scanning cold sessions with pending deliveries.

**Pod loss.** `lost_generation` only touches the lost runtime generation, so `agent_call` jobs keep running. The spawning turn ending `lost` no longer cancels them (D6).

**Interrupt.** `interrupt: true` cancels the current reply. Background children of that turn or earlier turns keep running (D6).

**Close and expiry.** `end_live` excludes `agent_call` jobs. Instead, the close/expiry transaction:

- moves each live `agent_call` job to `stopping`;
- requests its child's cancel with `cancel_message` = `session <id> closed` or `expired`.

The child's terminal transition then ends the job, and suppresses the delivery because the session is closed.

**Rewind, fork, upgrade.** The §11a.9 rules apply unchanged:

- Rewind is refused while any job is nonterminal, including `agent_call` jobs. Stop them first.
- Fork copies no jobs.
- An upgrade does not wait for `agent_call` jobs (above), but it does wait for claimed deliveries.

**Spend.** A child is billed to its own task ledger, as for a blocking call. It never draws on the parent session's `budgetUsd`.

## 9. Limits

`agentCallLimits` keeps its meaning and defaults (4 concurrent, 16 total):

- **Total.** A background call counts against its spawning turn's total, like a blocking call.
- **Concurrent.** A turn's concurrent count becomes its own nonterminal blocking calls plus **every nonterminal background call of the session**. A session therefore never has more than `concurrent` live children, however many turns started them.

Changes:

- `tasks::call_counts` takes the session into account.
- `GET /v1/workload/parent` returns the combined `childCalls.concurrent`.
- The sidecar's in-memory budget treats `background` calls like other calls. A background call releases its local slot as soon as the start reply is sent, and the persisted count carries it from then on.

## 10. Harness delivery

`agent_call` deliveries go through the existing prompt path (`runner.ts:671-687`, `completionNotice`). Two changes:

- **Generation filter.** `JobRegistry.unconsumed` and `unconsumedDeliveries` keep a delivery only when its job's generation is the runtime's. They must also keep `kind: agent_call` jobs with generation `engine`.
- **Placement.** Native placement (`daimyo_deliver_jobs` on omp) is skipped for `agent_call` deliveries; omp has no such native job. They are placed in the prompt and receipted in the job spool after the runtime accepts the prompt. This is the same receipt rule Claude deliveries already follow (`native-jobs.ts:343-349`).

`completionNotice` already renders `result` with a cap (`JOB_NOTICE_RESULT_LIMIT`). Truncation can drop the closing `</agent_result>` tag, but the content stays escaped. The full result remains readable through the child task.

## 11. Wire and storage

- **`JobKind`.** Add `agent_call` (Rust `daimyo-types/src/jobs.rs`, TypeScript `background-jobs.ts`, store `parse_kind`).
- **`BackgroundJob.childTask?: string`.** Present for `agent_call` jobs and stored in a new `session_jobs.child_task` column, so Orion can link the job to the child's own event stream. An `agent_call` job emits snapshots only at registration, stop and terminal; the child's progress stays on the child task.
- **`POST …/job-events`.** Refuses `kind: agent_call` with `422`, so a pod cannot register or update engine-owned jobs.
- **Migration.**
  - `tasks.background_call boolean NOT NULL DEFAULT false`;
  - `session_jobs.child_task text`;
  - an index on `session_jobs (session_id) WHERE kind = 'agent_call' AND state IN ('running','stopping')` for close/expiry and the concurrent count.
- **Task create body.** `background?: boolean`, accepted only from session workload tokens (§6).

## 12. Tests

Permanent tests, beside the existing suites:

- **Sidecar `agents`.**
  - The `background` property is listed only with `backgroundCalls: true` and an object schema without its own `background` field.
  - A background call is answered before the child ends, with the start text and `_meta.job`.
  - `background` never reaches the callee input.
  - A client disconnect after the reply does not cancel the child.
- **Engine admission.**
  - A task token, or a session without `backgroundJobs`, is refused.
  - A replay returns the same child and job.
  - The session-wide concurrent count refuses the fifth live child across two turns.
- **Lifecycle.**
  - Each child terminal state maps to its job state and creates exactly one delivery.
  - A stop cancels the child, and the job ends only when the child does.
  - Closing the session cancels the child and suppresses the delivery.
  - Interrupting the spawning turn, or losing its pod, leaves the child running.
- **Cooling and wake.**
  - A session with only a running `agent_call` job goes cold at its idle window.
  - The child's completion warms it and runs one completion turn.
  - Under hot-slot pressure the delivery waits and is delivered after the slot frees.
  - A crash between the child's terminal commit and the wake is recovered by discovery.
- **Harness.**
  - An `agent_call` delivery with generation `engine` is placed in the prompt and receipted once, on omp and Claude.
  - Redelivery after adoption does not place it twice.

## 13. Acceptance evidence

Run on the Coder workspace (`scripts/remote.sh`, host `daimyo-dev`): the real pinned CLIs against deterministic local model endpoints, plus the actual engine, sidecar and session transport. This is the §11a.9 evidence bar. Prove each of these:

1. A parent on claude-code and on omp starts `trip_planner_ask` with `background: true`, replies, and goes cold while the child runs.
2. The child's result wakes the parent and enters its context exactly once.
3. A second human message sent while the child runs completes before the result arrives.
4. Stopping the job cancels the child, and the parent receives the cancellation once.
5. Killing the parent pod mid-call leaves the child running; its result reaches the restored session.
