---
status: draft
created: 2026-12-16
updated: 2026-12-19
---

# Daimyo proposal — Workflow machines, swarm boards and durable signals

**Draft for review.** The new syntax and behavior below are proposed. The existing [`Workflow` resource](../../crates/daimyo-types/src/crd.rs#L3704) still has two ways to define a workflow. Write a graph of `steps` or supply a `script`.

An editor is reviewing revision 7 when the author submits several new drafts. The same run can request one fresh review for the newest revision, keep the old answer for the record and explain which revision it is waiting on. The team can keep working throughout.

| Where it fits | Proposed addition | What a workflow can do |
|---|---|---|
| Graph step | `machine` | Revisit named states with new input and return a result to the surrounding graph. |
| Graph step | `board` | Request, collect or cancel typed `board_items` on a swarm. |
| Graph step | `workflow` handles | Start child workflows without blocking (`wait: false`), then await, signal or cancel them by run ID. |
| Graph step | `await` | Resume on a board item, child workflow, human decision, signal or timer. |
| Workflow runtime | Durable signals | Accept input for a running workflow before it reaches a wait. |
| Workflow runtime | Continuation | Hand unfinished work to a successor run at an explicit checkpoint. |

The graph is how steps compose. A machine fits wherever a [step](../../crates/daimyo-types/src/crd.rs#L4241) fits, and each state can run its own graph. A workflow can use Board or wait for signals without a machine. A machine can run entirely in code, with no swarm, lead agent or fixed rounds. This draft describes the graph syntax. The existing script interface stays unchanged.

## Who owns what

| Owner | Responsibility |
|---|---|
| Swarm owner | Chooses the team and controls its lifetime. Several workflows can use the same team. |
| Daimyo | Executes steps, records signals and results, and resumes waits after a restart. It can explain which step is waiting and why. |
| Application | Identifies the goal across runs, decides which evidence still applies and controls follow-up actions such as publication. |

For example, a publisher starts a draft review with an existing editorial team's `swarmId`. Finishing or canceling the review leaves the team available for the newsletter it was already writing. Passing a swarm ID grants no additional permissions.

## Workflow machines

**Each machine instance has one active state at a time.** It can be waiting on three reviews with an unanswered question and two pending signals. Those are outstanding requests and inputs. Only a transition changes the active state.

- **`initial`** selects the first state (a static state name, or a CEL expression that evaluates to a declared state name so a continued run can resume where it left off).
- **`enter`** runs ordinary workflow steps on each visit. A state can run an agent, a swarm, a child workflow, or deterministic operations alone.
- **`transitions`** run after the entry steps finish. The first matching CEL condition selects the next state. `with` supplies its input. An unconditional final transition is the fallback. If none matches, the step fails (`error.code == "no_matching_transition"`).
- **State-level `onFailure`** is an ordered list of transitions for an unhandled `enter` failure, after step retries and compensation. The first matching `when` wins. Guards and `with` see `input`, `run`, `state`, `machine`, completed siblings in `steps`, and `error` with the failing path, code, message, current state and transition count. Both transition lists preserve `state.input` when `with` is absent and share the same transition budget and `onLimit`. If no recovery edge matches, the original error reaches the machine step’s handler or fails the run.
- **`return`** completes the machine and exposes its output to the surrounding graph. A terminal state may also declare **`continue`** (top-level machines only) to hand off to a linked successor run. Neither terminal form may declare `transitions`.
- **`onLimit`** (optional) names a terminal state (`return` or top-level `continue`, validated at admission to have no `transitions`). Entering a terminal state on transition `maxTransitions` completes normally. If a non-terminal transition would exceed `maxTransitions`, Daimyo diverts it to `onLimit` with the chosen transition's `with` value as `state.input` and its intended target as `machine.nextState`. If `onLimit` is omitted, the machine step fails with `error.code == "max_transitions"` (matching [`loop.maxIterations`](../../crates/daimyo-workflow/src/graph.rs#L712)).

The workflow's original `input` stays available throughout. `state.input` holds the value for the current visit, initially supplied by `machine.input` or inherited from `input`. Inside a state, `steps` refers to that visit's step outputs. Read-only `run` metadata (`run.id` and `run.openHandles`, listing open `children`, `boardItems` and `approvals` owned or tracked by the chain, each tagged with its close `policy`) is available across steps and visits. When a step fails and runs `onFailure`, Daimyo binds a structured `error` object (`code`, `message`, `path`, plus `state` and `transitions` for machines) in `onFailure`'s CEL scope so existing `condition` steps can branch on `error.code` (such as `"max_transitions"` or `"timeout"`).

For independent progress, place machines in separate `parallel` branches or inside a `map`. Each instance has its own visits, inputs and transition count (nested machines may use `return` for `onLimit`, not `continue`). Within a run, `maxTransitions` counts committed transitions, including deliberate re-entry into the same state. Receiving, filtering or consuming signals costs no transitions. The enclosing deadlines still apply.

## Swarm boards

A swarm has **messages** (freeform coordination and steering) and a **board** of **`board_items`** (evolving the existing [`swarm_items` ledger](../../crates/daimyo-engine/src/swarm/mod.rs#L399) in `daimyo-engine` into one unified item model shared by regular swarms and workflows). Items already have IDs, assignees, dependencies, leases, versions and optional JSON results. The existing [`swarm` step](../../crates/daimyo-workflow/src/engine.rs#L1760) still waits for the team to go idle or close.

| Proposed operation | Behavior |
|---|---|
| `board.request` | Create a board item with structured `input`, optional `resultSchema`, optional `maxAttempts` and `onRunClose` (`abandon` default, or `cancel`). Return its ID immediately. |
| `board.collect` | Read the selected items without waiting. Return recorded outcomes and the IDs still pending. |
| `board.cancel` | Cooperatively cancel one item or a list of items (`mode: try` default, or `wait`) with an optional `reason`. |
| `board.await` | Shorthand for an `await` with a single Board source. Use the same result format and recovery rules. |

When an item is ready, Daimyo [queues a wake for its assignee](../../crates/daimyo-engine/src/swarm/mod.rs#L1618), including a cold member. Blocked items follow the existing wake-on-unblock policy. Normal admission limits apply. Members can ask each other for help. Their additional items only affect the original wait through explicit dependencies.

Validate a declared result schema when a member writes `done`. A rejected write leaves the item open for correction and returns validation details to the caller. For each accepted completion, record the item ID, item version, author and result together. Waits and collection use the same immutable completion record. Later edits cannot change a verdict already used by a workflow.

### Item lifecycle, liveness and stall detection

Daimyo's other work units (`agent` tasks, `call`, child workflows and approvals) already enforce terminal settlement at the engine layer. Giving `board_items` the same lifecycle envelope in `daimyo-engine` ensures items cannot rot `in_progress` in regular swarms, coarse `swarm` steps or `board` waits alike.

- **Explicit `failed` status.** Extend [`SwarmItemStatus`](../../crates/daimyo-types/src/swarm.rs#L143) with terminal `failed` alongside `done` and `canceled`, carrying a structured `failure` reason (`max_turns`, `budget_exhausted`, `abandoned`, `lease_expired`, `member_unavailable`, `delivery_failed` or `member_reported`).
- **Auto-heartbeat during active turns.** While an assignee has a running turn for a leased item, Daimyo extends the lease automatically so long tool calls do not false-expire.
- **Turn-end settlement check.** When an assignee's turn finishes (normally, or on `maxTurns`, turn budget exhaustion or error) and an item it was woken for or holds a lease on is not terminal:
  - Items in `blocked` (waiting on helper dependencies) or paused on an open approval stay parked.
  - Otherwise, if `maxAttempts` remains and the stop reason is retryable (`abandoned`, `lease_expired`), release the lease and re-wake the assignee.
  - If attempts are exhausted or the stop reason is non-retryable (`budget_exhausted`, `member_unavailable`, `max_turns` with no retries left), settle the item to `failed` with that reason, update swarm quiescence and wake any waiting `await`.
- **Lease sweeper for hard crashes.** A background sweeper detects `lease_expires_at <= now` when a worker dies without running turn-end hooks and applies the same retry-or-`failed(lease_expired)` rule.
- **Separate workflow SLAs.** Board liveness detects dead or exhausted attempts fast; `after` and `until` timers in `await` bound total workflow phase deadlines even while an agent is still making healthy progress.

### Cooperative cancellation

`board.cancel` cancels only the specified item(s). It never closes the swarm or touches unrelated items.

- **Already terminal (`done`, `failed`, `canceled`):** idempotent no-op. Returns the immutable recorded outcome and never overwrites `done`.
- **`open` or `blocked`:** atomically transitions to `canceled` and drops any queued wake.
- **`in_progress`:** transitions to `canceled` (or `cancel_requested` under `mode: wait`), releases the lease and delivers a cooperative steer/interrupt to the assignee's active turn so it stops work and frees locks or sandboxes. Under `mode: wait`, the step waits until the item settles to `canceled` or wins a race with `done`.
- **`onRunClose` on `board.request`:** defaults to `abandon` so finishing or canceling a workflow leaves a shared team untouched. Setting `onRunClose: cancel` binds cleanup to the workflow's continuation chain — matching `onParentClose: cancel`, unfinished items are canceled when the chain reaches any final state (`succeeded`, `failed`, `canceled` or `timed_out`), never when a run ends in `continued` (which atomically re-parents ownership to `successorRunId`).

## Durable signals

A signal is a named input addressed to a run. For example, the publisher can send a new draft while the review request is still being created.

```http
POST /v1/workflow-runs/{id}/signals
Idempotency-Key: guide-revision-8
Content-Type: application/json

{"name":"draft.revised","input":{"draft":{"id":"guide","revision":8,"reviewBy":"2026-12-16T18:00:00Z"}}}
```

HTTP signal delivery and `workflow.signal` authorize and audit Cedar `workflow::signal` on the target `WorkflowRun`. User and service owners have this permission by default within their org. An org policy can grant a trigger service permission to signal runs of a specific workflow independently of `workflow::cancel`. In-workflow targets must be other runs in the same org and project. Waiting and cancellation also require the same principal.

A workflow may declare JSON Schemas for its signals under `spec.signals` (just like `spec.input.schema`). Validate incoming payloads against any declared schema **before** acknowledging receipt: direct calls receive `400` with validation details, and trigger-routed deliveries are dead-lettered without entering the inbox. Persist the signal ID, sequence, name, input and sender before acknowledging receipt. A retry with the same key and payload returns the same receipt. Reusing the key for different input is a conflict.

Today's [`waitEvent`](../../crates/daimyo-workflow/src/engine.rs#L203) matches events against open waits. A signal remains available even if no step is listening yet. It never rewrites `input`, interrupts an entry step or automatically steers an agent.

The receipt confirms **delivery**. A signal stays pending until a wait consumes it, marks it superseded, or dead-letters it on a runtime payload error. History records all three outcomes by signal ID. Sending a new signal to a finished run (`succeeded`, `failed`, `canceled` or `timed_out`) is rejected; sending to a `continued` run follows `successorRunId` to the active run (or callers can address by `{workflow, key}`). Only an explicit continuation carries pending signals into another run.

### Routing by trigger key

An event producer can also address a document by its stable ID. Here the publisher's [webhook](../../crates/daimyo-api/src/routes/webhooks.rs#L91) carries a draft and the editorial team's swarm ID. The trigger names the signal explicitly because webhook events share the CloudEvent type `daimyo.ext.v1`.

```yaml
triggers:
  - subject: daimyo.publisher.ext.drafts
    key: event.data.draft.id
    input: event.data
    onOverlap: signal
    signalName: draft.revised
```

The first eligible event supplies the initial run input and creates no inbox entry. While that run holds the key, the trigger's [overlap policy](../../crates/daimyo-types/src/crd.rs#L3967) determines what happens to later events.

| `onOverlap` | While a run holds the key |
|---|---|
| `skip` | Ignore this trigger event. This remains the default. |
| `defer` | Defer admission until the key is available for another run. Keep `queue` as a compatible spelling. |
| `signal` | Append the mapped input to the active run. The trigger declares both `key` and `signalName`. The sender needs no run ID. |

Decide whether to start or signal under the [trigger key lock](../../crates/daimyo-workflow/src/admission.rs#L128). Record the event ID and that decision in the same transaction so redelivery cannot turn an earlier start into a second input. For `signal`, route to an active run before applying cooldown to new starts. Direct delivery and trigger delivery share the same durable inbox.

## Asking and waiting

Requesting work and waiting for it are separate decisions. The `wait: false` options on `approval` and child [`workflow`](../../crates/daimyo-types/src/crd.rs#L4626) steps return their handle (`approvalId` or `runId`) immediately, matching `board.request`. The workflow can commission independent work before it waits. Both steps keep blocking (`wait: true`) as their default. Only the approval service can record an authorized approval decision.

```yaml
- id: next
  await:
    any:
      - signal: draft.revised
      - approval: state.input.approvalId
      - board: {swarm: input.swarmId, items: state.input.pendingIds, mode: any}
      - workflow: {runs: state.input.childRunIds, mode: any}
      - after: 2h
```

The step returns the first ready source as `kind` with its recorded data. When multiple sources are ready at the same check, declaration order breaks the tie. Only the winning source supplies output and consumes its selected signals. An explicit [revision cutoff](#retiring-obsolete-revisions) can retire stale signals independently. Outstanding requests keep running.

| Source | What the next step can read |
|---|---|
| `signal` | One matching signal by default, or a list when the source requests `mode: all`. |
| `approval` | A single `approvalId`, `outcome`, `decision`, `values`, and `resolvedBy`, or a list of settled `results` and `pendingIds`. |
| `board` | The outcome for an `item`, or the completed results and `pendingIds` for an `items` list. |
| `workflow` | The terminal outcome and output/error for a `run`, or settled results and `pendingIds` for a `runs` list. |
| `after` or `until` | A `timer` result with outcome `timed_out` at a relative or absolute deadline. Recovery preserves the recorded deadline. |

To check for a signal without blocking, put the signal first and `after: 0s` last. To keep a fixed deadline across separate visits, use `until` with an absolute timestamp.

### Selecting approvals

- `approval: input.id` and `approval: {id: input.id}` select one approval. Specify exactly one of `id` and `ids`.
- `approval: {ids: run.openHandles.approvals, mode: any}` snapshots the chain’s open approvals. The CEL list can contain IDs or handles. Duplicate IDs count once, in first-seen order.
- `any` returns all settled results once at least one is ready. The default `all` waits for every ID and completes immediately for an empty list. Only approvals belonging to this run and org are eligible. Overdue approvals expire with an audit record.

### Selecting signals

Use `signal: draft.revised` for the oldest pending signal of that name. The longer form takes a `name`, an optional CEL `filter` and a consumption `mode`. The filter can read the candidate as `signal` alongside the step's usual inputs. A false result leaves the signal available to other waits. An empty match set leaves this source pending in every mode, including `all`. The other sources and the original deadline remain active.

| Mode | When this source wins | Output when `kind` is `signal` |
|---|---|---|
| `one` (default) | Consume the oldest match by inbox sequence. | Its `id`, `name` and `input`. |
| `all` | Consume every match pending at this check. | `signals`, a list of those records in inbox order. |
| `latest` | Consume the winner and mark the other eligible matches superseded by it. | The winner's `id`, `name` and `input`. |

Choose `all` when each input matters. For example, a single step can collect the editor's pending comments without waiting for a future comment.

```yaml
- id: comments
  await:
    any:
      - signal: {name: editor.comment, mode: all}
      - after: 0s
```

Choose `latest` when one value replaces earlier ones. By default the last arrival wins. Set `orderBy` to a CEL expression to select the greatest value, such as a document revision. The last arrival by inbox sequence breaks ties. If an unschematized signal causes a payload evaluation error or supplies an incomparable `orderBy` value, move that offending signal to the run's **dead-letter** list (removing it from pending, recording the error in history and surfacing it in the run view) so one malformed payload cannot wedge the wait for valid signals. Expression errors in the workflow's own inputs or step scope still fail the step without consuming signals.

When a wait completes, commit the selected IDs, any superseded IDs and the step output together. A signal can belong to only one winning wait, even across parallel branches. Replay reads the recorded selection.

**Each selection uses a snapshot of pending signals.** Later arrivals remain pending and can drive separate transitions. To group events over time before delivery, use the existing trigger [`batchWindow` and `batchMaxEvents`](../../crates/daimyo-types/src/crd.rs#L4001). A [mapped trigger batch](../../crates/daimyo-workflow/src/triggers.rs#L1023) produces one input. Direct signals bypass trigger batching.

Inbox capacity and step output size have separate limits from `maxTransitions`. Only pending signals count toward capacity. If the inbox is full, reject new deliveries before acknowledging them. If an `all` result exceeds the output limit, fail the step and leave the matches pending. Never silently truncate an accepted set.

### Retiring obsolete revisions

A filter answers whether a signal belongs to this wait. A revision cutoff answers whether the workflow has already moved past it. For example, an editor reviewing revision 7 can safely retire revisions 5 and 6 of that document. Another document's revision 5 may still matter.

For `mode: latest` with `orderBy`, the optional CEL expression `supersedeThrough` sets an inclusive cutoff from the step's inputs. Evaluate it once when the wait starts. Supersession applies across the run, so use it only when every consumer can ignore matching values at or below the cutoff.

1. Match the name and apply `filter`. Leave other signals pending.
2. For each match whose `orderBy` value is at or below the cutoff, record the signal ID, cutoff and wait in history as superseded. Remove it from the pending set.
3. Consider the remaining matches for `latest`. If another source wins, those newer matches stay pending.

If every match is stale, commit the superseded IDs and leave the signal source pending. The same wait can still accept a new revision or reach its original deadline. Retiring stale signals alone produces no step output or machine transition. Replay uses the recorded IDs.

### Waiting on a changing set of items

A `map` can run `board.request` for each input. Pass the resulting IDs to `await` or `board.collect` as a CEL list. Each wait takes a snapshot of its list when it starts.

- Board mode `any` returns all currently settled items once at least one settles. Carry `pendingIds` through `with` and add any newly requested IDs for the next wait.
- Board mode `all` waits for every selected item to settle. An empty list satisfies `all` immediately and contributes no ready source to `any`.

Board outcomes surface `done`, `canceled`, `failed` (with its structured `failure` reason) and `invalid_result` as data. Only `done` supplies a usable result. A timer lets the machine handle a local timeout as data. Hard step deadlines, run deadlines and run cancellation keep their existing behavior.

### Non-blocking child workflows

Giving [`workflow`](../../crates/daimyo-types/src/crd.rs#L4626) the same non-blocking handle model lets a parent workflow coordinate concurrent child workflows without collapsing into one mega-machine or polling.

| Proposed operation | Behavior |
|---|---|
| `workflow` (`wait: false`) | Start the child workflow and return its `runId` immediately. Accepts `onParentClose: cancel \| abandon`. |
| `workflow.signal` | Deliver a durable signal to a target `run` ID or `{workflow, key}`. Derives the `Idempotency-Key` automatically from `(parentRunId, stepPath, visit)` so replay never double-signals. |
| `workflow.cancel` | Request cancellation of one `run` ID, a list of `run` IDs or `{workflow, key}`. Already-finished runs are an idempotent no-op. |

- **`onParentClose`:** `cancel` binds cleanup to the parent's continuation chain — unfinished children are canceled when the chain reaches a final state (`succeeded`, `failed`, `canceled` or `timed_out`), never when a run ends in `continued` (which atomically re-parents ownership of open children to `successorRunId`); `abandon` lets detached children outlive the parent (such as follow-up MR or remediation workflows).
- **Awaiting child runs:** `await` accepts `workflow: {run: <runId>}` or `workflow: {runs: <cel-list>, mode: any | all}`, using the same snapshot and `pendingIds` semantics as Board lists. A `continued` child run transparently follows `successorRunId`; `await` only resolves when the chain reaches a final outcome (`succeeded`, `failed`, `canceled` or `timed_out`), returning it as step data rather than failing the parent's `enter` block.

### Approvals from session and swarm machines

*Landed (INV-APPROVAL-1).* A session or swarm machine asks a person with the `requestApproval` action and hears the answer as an `approvalResolved` event. It uses the same durable approval as a workflow `approval` step: one row in the shared `approvals` table (`kind: machine`), listed in the same inbox (`GET /v1/approvals`, the swarm's approvals, the MCP `approvals_list`), decided through the same resolve path (`POST /v1/approvals/{id}:resolve` and MCP `approval_resolve`, under Cedar `approval::resolve`, the allowed decisions and the form schema) and recorded in one audit trail and one `daimyo.approval.v1` event stream. Nothing about the caller is special-cased: a phone that resolves workflow approvals resolves these unchanged.

```yaml
states:
  waiting_for_release:
    enter:
      - requestApproval:
          key: "='deploy:' + data.env"        # correlation key (CEL after `=`); the event's name
          title: "='Deploy ' + data.sha + ' to ' + data.env"
          message: "'CI passed on ' + data.branch"   # CEL
          decisions: [approve, deny]          # default
          form: {type: object, properties: {note: {type: string}}}
          assignees: [user:alice, group:release]     # literal only
          timeout: 4h
          bind: releaseApproval               # data key receiving the approval id
    on:
      - event: {kind: approvalResolved, name: "deploy:prod",
                filter: "event.payload.state == 'resolved'"}
        when: event.payload.decision == 'approve'
        assign: {approvedBy: event.payload.resolvedBy}
        to: deploying
      - event: {kind: approvalResolved, name: "deploy:prod"}   # denied or expired
        to: held
```

- **Payload.** `{approvalId, key, state, decision, values, resolvedBy, title, at}`, `state` one of `resolved`, `expired`, `canceled`. The item carries the resolver's verified provenance (`authorKind: user | service | member`, `sender: <sub>`); an expiry is `authorKind: engine`.
- **Exactly once.** The kernel decides the request whole (key, title and message evaluated; decisions defaulted; deadline fixed) and outboxes it in the decision's transaction. The host opens the row under the machine's lock, idempotent per effect (`<instance>:<journal seq>:<ordinal>`), so a replay opens nothing twice. While a key is open, asking again keeps the open approval. Whoever moves the row out of `open` (a resolution, the expiry sweep, a too-late resolution) writes the event, the audit record and the inbox item in that transaction, deduplicated as `approval:<id>`.
- **Scope.** The approval lives in the machine's own org and project (and its swarm, for the swarm's listing, quiescence and close); the action cannot name another. Assignees are literal `user:` or `group:` names, never CEL, so no event can choose who approves it. Without them the swarm's `approvers` apply, else the machine's owner when that is a user; an approval with no assignee is decided by org policy. Requesting an approval grants nothing.
- **Withdrawal.** Use `withdrawApproval: {key: "deploy:prod"}` when that question no longer applies. The key can also be a CEL expression beginning with `=`. Only the issuing machine can withdraw it. Wait for the matching `approvalResolved` event to learn which action won. A withdrawal delivers `canceled` with no decision, a deadline delivers `expired`, and an earlier human decision stands. Retrying an old withdrawal cannot cancel a newer request. The optional `effectEnded` receipt reports the attempt and grants no authority.
- **Stopping.** A machine that completes, fails or closes (with its session or swarm) cancels its open approvals in the same transaction and hears nothing more; a resolution racing the close finishes first or finds the approval canceled. The engine's sweep expires overdue approvals into active machines and cancels any a stopped machine left.
- Workflow machines keep the graph's `approval` step and `await: {approval: …}`, which already use this primitive.

## How they compose in a document review

In this illustrative `spec.steps` fragment, a draft has a stable document ID, an increasing revision number and a `reviewBy` timestamp. The publisher supplies the original `input.draft` and `input.swarmId`. The editor can request changes, approve the draft or report that it could not be reviewed. A new draft can arrive at any time.

```yaml
- id: editorial
  timeout: 24h
  machine:
    initial: review
    input: input.draft
    maxTransitions: 24
    states:
      review:
        enter:
          - id: request
            board:
              swarm: input.swarmId
              request:
                title: Review draft
                assignee: editor
                input: state.input
                resultSchema:
                  type: object
                  required: [decision, feedback]
                  properties:
                    decision:
                      type: string
                      enum: [approved, changes_requested, unable_to_review]
                    feedback: {type: string, minLength: 1}
        transitions:
          - to: waiting
            with: '{"draft": state.input, "itemId": steps.request.output.id}'
      waiting:
        enter:
          - id: next
            await:
              any:
                - signal:
                    name: draft.revised
                    mode: latest
                    filter: signal.input.draft.id == state.input.draft.id
                    orderBy: signal.input.draft.revision
                    supersedeThrough: state.input.draft.revision
                - board: {swarm: input.swarmId, item: state.input.itemId}
                - until: state.input.draft.reviewBy
        transitions:
          - when: 'steps.next.output.kind == "signal"'
            to: review
            with: steps.next.output.input.draft
          - when: >-
              steps.next.output.kind == "board" &&
              steps.next.output.outcome == "done" &&
              steps.next.output.result.decision == "changes_requested"
            to: revise
            with: >-
              {"draft": state.input.draft, "feedback": steps.next.output.result.feedback}
          - to: done
            with: '{"draft": state.input.draft, "review": steps.next.output}'
      revise:
        enter:
          - id: rewrite
            agent:
              agent: writer
              operation: revise
              input: state.input
        transitions:
          - to: review
            with: steps.rewrite.output
      done:
        return: state.input
```

The next graph step reads `steps.editorial.output.draft` and `steps.editorial.output.review`. Only an explicit request for changes runs the writer. Its `revise` operation returns a new revision for review. Finishing the machine means the caller has an outcome. Publication still requires a valid approval for the current draft and a separate decision by the publisher.

### When the draft changes

1. The first event starts a run for revision 7. The `review` state opens item 51. The machine moves to `waiting`.
2. At the first check, revisions `[5, 6, 8, 9, 12, 10, 11]` are pending for that document. The cutoff retires 5 and 6. Revision 12 wins even though 11 arrived last, superseding 8 through 11. All seven signals leave the pending set. A single transition takes the machine back to `review`, which opens item 52 for revision 12.
3. While the machine waits on item 52, the editor approves item 51 late. Its answer remains attached to revision 7. If another signal arrives for revision 12 or earlier, the cutoff retires it without changing the current wait, its deadline or the transition count.
4. If the editor cannot open revision 12, the publisher receives `unable_to_review`. If the timer wins, the publisher knows the wait expired. Neither outcome establishes that revision 12 was reviewed successfully.

The publisher checks the reviewed revision against its current document before acting, including when a change arrives just after a wait completes. The document revision belongs to the application. The item's `version` protects concurrent updates to the Board record.

## Explaining a wait

Authorized readers can inspect the state visit, recorded transition, pending sources and relevant IDs through the run view and event stream. A CLI or dashboard can show what happened after step 3 without parsing agent conversations or advancing the run.

```text
Draft review       Running
Current state      waiting
Waiting for        draft.revised · item #52 · 18:00 UTC
Requested draft    Revision 12
Superseded         5 and 6 by cutoff 7 · 8 through 11 by revision 12
Earlier answer     Revision 7 · item #51 · approved
Current approval   None for revision 12
```

The publisher derives the last line. It can change as the document changes, even if the recorded answers stay the same.

### Why didn't this wake my run?

`POST /v1/workflow-runs/{id}/explain` (`daimyoctl workflows explain`) answers the opposite question for one probe, with `workflow::read`: a CloudEvent on a subject (`{"kind":"event","subject","event"}`), a signal not yet sent (`{"kind":"signal","name","input"}`) or a signal already in the inbox (`{"kind":"signalId","id"}`). It is a dry run: the evaluation transaction is always rolled back, so nothing is delivered, consumed, superseded or advanced.

- **`waitEvent` waiters** list the trigger consumer's checks in its order (`subject`, `org`, `open`, `deadline`, `step`, `filter`), stopping at the first failure. A filter that fails to evaluate is reported as `error`, because the consumer logs it and treats it as no match.
- **`await` signal sources** run the engine's own wait check in a savepoint with the probe in the inbox, so the verdict accounts for older pending signals, `latest` ordering, `supersedeThrough` and earlier sources. The per-source checks (`name`, `filter`, `orderBy`, `cutoff`) say why. Delivery checks (`run`, `schema`, `inbox`) come first.
- Verdicts are `wakes`, `no_match`, `outranked`, `superseded`, `dead_letter` and `error`. `blockedOn` lists the running steps, so an empty waiter list still shows what the run is waiting on.

## State, side effects and recovery

- **Guards are pure.** Daimyo evaluates recorded inputs and results, then persists the chosen transition. Rechecking a condition never reruns entry actions.
- **Actions can have effects.** Entry steps can start work. Agents can independently use permitted tools, post messages and update items. Existing grants, approvals and budgets still apply.
- **Every state visit has an identity.** Recovery resumes the same visit and reuses its recorded requests. Deliberately returning to `review` creates a new visit and a new item. A late answer to an earlier draft cannot satisfy the new wait.
- **Waits survive races and restarts.** Register the wait and check persisted sources without a gap. A concurrent delivery either satisfies that check or marks the run ready to advance. Recovery checks the same sources again. A recorded winner stays fixed on replay.
- **External effects have their own guarantees.** If a remote call may have succeeded before a crash, the caller needs an idempotency key or a way to check the outcome before retrying.

## Continuation across runs

Some goals outlive a single run. At an explicit checkpoint — such as a terminal `continue` state reached directly or via `onLimit` — a top-level workflow can finish its current run and start a linked successor with a new run ID. For example, a long-running editorial workflow can pass `machine.nextState` and domain state (revision 12 and its `reviewBy` deadline) to a successor whose `initial` resumes directly in `waiting`, while Daimyo carries the chain's open handles automatically in `run.openHandles` (the workflow can still include a specific ID in `state.input` when distinguishing one open item from another).

- The workflow supplies the successor's input (such as `machine.nextState`, domain state and original deadlines). A handoff requires a checkpoint where no entry action is in flight (true at every transition boundary).
- In the handoff transaction, Daimyo closes the original run in terminal state **`continued`** with `successorRunId` (extending [`WorkflowRunState`](../../crates/daimyo-store/src/workflow_runs.rs#L20) distinctly from `succeeded`, keeping `superseded` strictly for retired signals), transfers the active trigger key, carries only pending signals forward and **automatically carries over every open handle** started by the chain (`children`, `boardItems` and `approvals`, regardless of `cancel` or `abandon` policy, each tagged with its `policy` in `run.openHandles` and in the run view). Cleanup ownership for `cancel`-policy handles re-parents atomically to `successorRunId`, so reaching any final state on a later successor still cancels work started earlier in the chain even if omitted from `input`, while `abandon`-policy handles remain awaitable from `run.openHandles` without being canceled on chain close. Consumed and superseded signals stay in the original run's history. Retrying the handoff resolves to the same successor. Any `await.workflow`, `workflow.signal` or `workflow.cancel` targeting a `continued` `runId` follows `successorRunId` transparently, while keyed callers (`{workflow, key}`) route straight through the transferred key.
- **Definition versioning:** Each run stays pinned to the `Workflow` revision it started on for deterministic replay. At continuation, `version: latest` (the default) starts the successor on the workflow's current active revision; `version: pin` keeps the prior run's revision. Before committing the handoff, Daimyo validates the successor's `input` against the target revision's `spec.input.schema` and verifies that `initial` resolves to a declared state (and dead-letters any carried pending signal that fails an updated `spec.signals` schema). If `version: latest` is incompatible, Daimyo falls back to the prior run's pinned revision and records the skipped upgrade in history so the chain stays alive; if the pinned revision also rejects the handoff (for example, malformed `continue` input or an unknown state name), the continuation step fails with `error.code == "continuation_rejected"` so `onFailure`, parent `await.workflow` and normal close cleanup run rather than wedging the trigger key.
- Each run has its own execution limits. Continuation respects the remaining budget, applicable authorization, any overall deadline and a chain continuation cap so runaway loops cannot continue indefinitely. Cancellation or an expired run never starts a successor automatically.

Restart recovery resumes the same visit. A deliberate state transition starts a new visit. Continuation marks the prior run `continued` and starts a linked successor run. Each is visible in the workflow history.

## Delivery order

1. Add `machine` to the [graph interpreter](../../crates/daimyo-workflow/src/graph.rs#L82), including `onLimit` terminal validation and structured `error` bindings (plus container support) in `onFailure`. Test nested instances, re-entry, `maxTransitions` failure vs. `onLimit` diversion, `error.code` matching and recovery using existing steps.
2. Evolve `swarm_items` into `board_items` with `failed(reason)`, auto-heartbeat, turn-end settlement, lease sweeping and cooperative `board.cancel` (`onRunClose`), then expose Board requests, collection and the shared `await` step. Test early results, stalled/budget-exhausted turns, cooperative cancel races, dynamic sets, schema rejection and late answers.
3. Add direct and keyed signals (`spec.signals` delivery validation, dead-lettering poison payloads, `supersedeThrough`), deferred approval waits, non-blocking child workflows (`workflow: {wait: false}`, `workflow.signal` by `run` or `{workflow, key}`, `workflow.cancel`, `onParentClose`) and timers to `await`. Test redelivery, malformed/poison signals, simultaneous sources, out-of-order bursts, parallel consumers, child signaling/cancellation and replay with new arrivals. Verify that a batch of stale revisions alone frees inbox space while another document's signals stay pending.
4. Add explicit continuation (`continued` run state + `successorRunId`, `version: latest | pin` definition rollover with fallback-to-pin and `error.code == "continuation_rejected"`, chain-level handle carryover in `run.openHandles`, terminal `continue` states and `onLimit` handoff). Test a signal or parent `await.workflow` racing with handoff across `continued` runs, verify an incompatible latest revision falls back to the pinned revision while an invalid pinned handoff fails with `continuation_rejected`, verify that closing or failing a successor cleans up `cancel`-policy children and `onRunClose: cancel` board items started before the handoff (while leaving `abandon`-policy handles running), and verify that the successor resumes at `nextState` with `run.openHandles` intact.
