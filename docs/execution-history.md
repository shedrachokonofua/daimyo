# Execution history

Daimyo keeps the kernel journal, delivery outbox and turn journal separate. The kernel records decisions. The outbox identifies work by instance, journal sequence and ordinal. Migration 0134 records the lifecycle of dispatched work in the same transactions that schedule, claim and settle it. Inline machine StateStore writes record success or refusal with the decision, including refusals that roll back their own savepoint. No request headers, arguments or tool results go into the lifecycle log.

The reconciler commits each non-call effect before claiming the next. A member projection updates the swarm sequence and holds the swarm row until commit. A later operation must never wait for that lock through a second connection. Board creation, settlement and acceptance share the claim transaction with their receipt. A savepoint lets a failed write roll back while the attempt is recorded. The scan advances past failures until the next tick. HTTP and MCP calls continue to use expiring claims.

## Operating a controller

Use `POST /v1/sessions/{id}/machine/execution` with session rewind authority or `POST /v1/swarms/{id}/machine/execution` with swarm management authority. The host supplies the identity. The JSON body selects the action.

| Request | Result |
| --- | --- |
| `{"action":"history","after":0}` | Up to 100 lifecycle records in sequence order, recent checkpoints and unresolved operations with their keys and attempt counts. Use the last event sequence for the next page. |
| `{"action":"checkpoint"}` | Save the controller, pinned graph, revision, turn, mount versions, owned store positions, epoch and journal, inbox and effect watermarks. |
| `{"action":"simulate","checkpoint":12,"kind":"signal","name":"ready","input":{}}` | Run the pure kernel on the saved graph and snapshot with a probe. No dispatch. Uses the current ceiling and clock. Live host projections are absent. |
| `{"action":"replay","checkpoint":12}` | Read up to 100 recorded decisions after the checkpoint. Pass `after` to continue. No effects are reissued. |
| `{"action":"restore","checkpoint":12}` | Preview restoration to the recorded state on the currently pinned graph. |
| `{"action":"upgrade","machine":{"initial":"idle","states":{"idle":{"on":[]}}}}` | Preview replacement of a swarm graph by its attaching principal. Roles and grant source stay fixed. |
| `{"action":"reconcile","effect":42,"ok":true,"result":{"receipt":"abc"},"evidence":"Verified receipt abc at destination"}` | Record a verified result. Only an active controller with an uncanceled operation receives `callEnded`. A second resolution conflicts. |

Inspect the preview and the history range it names. For a same-turn restore or a swarm upgrade, resubmit the identical request with the returned `token` to accept the plan, including external effects that remain in place. A changed cut invalidates the token. The operation checkpoints the previous state and appends a decision. Visits and epochs advance, and journal positions and transition consumption never move backwards.

An in-place swarm upgrade can preserve open machine approvals and external events the current graph has finished evaluating. Check `plan.preserveApprovals` for approval IDs and keys and `plan.parkedExternal` for the backlog size. The current state must still exist. For each open key the ordered resolution matchers, guards and consumption rules must match. Actions and destinations may change. The same approvals remain resolvable and the new graph evaluates the original inbox. An upgrade snapshot containing live approvals or parked deliveries is available for inspection and replay only. Checkpoint and restore still require a quiet machine.

The default `GET /v1/approvals` inbox includes unassigned swarm requests for swarms the caller may read. Use `?assignee=me` to see only assignments to the caller and their groups. Resolution keeps its own authorization check.

A checkpoint requires an active machine with no unsettled dispatch, turn, pending inbox item, live mount writer, lease, timer or open approval. The restore transaction rechecks these conditions under lock. It can restore versions on unchanged writable mounts and session-owned StateStore documents through normal Cedar and version checks. Keys added since the cut are deleted through the regular write path. Changed TTL records, missing historical keys, incompatible schemas, changed DocStores and same-turn changes to the underlying workspace snapshot fail closed. Shared data, budgets, grants, lease ownership, receipts and historical journal rows are preserved. A database crash rolls the transaction back or leaves it fully committed.

If the preview returns `plan.rewindToTurn`, submit the cut through `POST /v1/sessions/{id}:rewind` with an idempotency key and a body such as `{"toTurn":3,"restore":"both","executionCheckpoint":12,"token":"<preview token>"}`. A session with a controller requires this preview for rewind. The target must still be on the active branch. Checkpoint operations refuse a compacted journal whose oldest available base is newer than the requested turn. The next turn keeps its monotonic number.

Migration 0135 records any S3 manifest replacement or PVC retirement with the rewind receipt, transcript and controller changes. While this record exists, machine decisions and new checkpoints wait, and pod launch and workspace access require successful publication. A supervisor sweep or an idempotent retry finishes the same operation after interruption. Publication can repeat if the worker dies before committing its claim. Storage must support overwriting the same object and deleting an already absent PVC. The workspace and database do not share a distributed transaction.

For a session, `:upgrade` uses the graph sealed into the stable agent revision. The same validation and commit path protects compatible upgrades. The active state must remain a waiting state and existing data must satisfy the target schema. Old compiled revisions without a pinned graph cannot be machine upgrade targets.

Use `POST /v1/sessions/{id}:fork` with the usual idempotency key and `{"executionCheckpoint":12}` to branch a controller on its recorded turn and matching parent revision. The child gets a fresh instance, the requesting principal and empty effective grants. The engine copies live records from the checkpoint versions of private session StateStores into new stores owned by the child. Each starts its own version history. Expired records stay expired. The graph keeps its logical store names. The child receives no shared store attachments, leases, timers, outstanding operations or live mount writers. Ordinary transcript forks retain their existing behavior.

## Cancellation

Closing a swarm closes member sessions and releases machine leases. The engine fences pending effects before running the closing handler. A concurrent worker can finish a request already sent. Verify uncertain outcomes at the destination even after shutdown. Reconciliation records the evidence without waking a canceled turn.

An abort flags foreground descendants. The reconciler closes child sessions when their parent closes or their spawning task is canceled, times out or is lost. Successful completion alone leaves child sessions available. Task cancellation covers effects from the decision that launched the turn and releases turn leases at settlement. Independent background calls and leases with a longer explicit lifetime retain their existing rules.

## Losing a worker

An HTTP GET, HEAD or OPTIONS call is replayable. For other HTTP methods and MCP calls, set `idempotent: true` on the machine call only when the destination actually guarantees deduplication. A retry count or an Idempotency-Key header cannot establish that property. The machine worker uses the evidence from each attempt to decide what happens next.

| Attempt outcome | Replayable call | Other mutation |
|---|---|---|
| Local validation, grant or policy refusal, or HTTP 4xx except 408 and 429 | Fail immediately | Fail immediately |
| HTTP 429 or failure resolving grant credentials before dispatch | Retry within budget | Fail immediately |
| HTTP 408, 5xx, lost connection, timeout during dispatch, incomplete body or malformed declared JSON | Retry within budget | Wait for reconciliation |

A failure that settles delivers one `callEnded` with `ok: false` and an error to an active machine. A 4xx response other than 408 establishes refusal even if its body is unreadable. HTTP 429 explicitly refuses the attempt for rate limiting. A timeout or a broken response leaves the write outcome unknown. A lost or expired claim on a non-replayable mutation also pauses without a receipt, even if no retries remain. Verify the operation at its destination before submitting the result. A late claimant cannot overwrite a newer attempt. MCP tool-list hints are advisory on interrupted harness calls.

For journaled TypeScript tasks, await `ctx.emit` for tool intent before dispatch and for its result before continuing. The SDK orders posts and fails the next durability boundary if a prior block was lost. Strands calls `ctx.commitModelResponse` after a successful model response. This flushes the preceding blocks with a journal-only marker and leaves the application checkpoint alone. Streaming text deltas stay live-only. Strands and Molecule also save the completed model answer, tool intents and tool results in the journaled workspace. On replacement, the runner resumes the last saved step. A tool with an intent and no result returns an interruption for verification. A model request interrupted before its answer was saved may run again. External CLI harnesses depend on their own resume protocol.

New sidecars stream zstd-compressed JSONL into immutable, digest-qualified objects. The manifest tracks unresolved intents by turn, sequence and segment key. Recovery reads only the referenced segments, including intents older than the recent segment window. The read cost scales with outstanding calls. Legacy manifests use the ordered scan. Workspace bases and increments also include a digest so writes after a rewind leave every fork’s archived bytes intact.

## Rolling upgrade

1. Apply migrations 0134 through 0136 with the server upgrade. Migration 0134 marks previously attempted, released mutations uncertain. Active leases can finish. An infinite backoff excludes those calls from older workers while the new expiry sweep handles lost leases. Check history for uncertain calls after the rollout.
2. Wait for all server readers and workers to upgrade before restoring sessions or writing compressed journals. Deploy the matching runner images. Migration 0136 records spawning tasks and turn decisions for new work. Older sessions retain their existing parent links. Update the Agent CRD before setting `idempotent`.
3. Roll out the sidecar, Molecule and harness images. Once a compressed segment has been written, keep a server capable of reading it even if you roll back writers. Leave the migrations in place.

## Verification and remaining work

The Postgres tests in `machines_test.rs` exercise lease loss, duplicate delivery, late completions, rollback and reconciliation. Engine `sessions.rs` and `swarms.rs` exercise private versus shared state, receipt retention, new fork authority, stale previews and migration. `durable.rs` covers replacement and interrupted turns with an S3-compatible store. The nightly `verify:recovery` job repeats the recovery tests with one and two test threads. The existing `verify:pg19` job also exercises the machine store when `PG19_IMAGE` is configured.

P1c remains partial. Remaining work includes external CLI continuation, a ledger covering every primitive and unmediated network access, historical DocStore forks, arbitrary schema migrations and complete epoch propagation to callbacks. Recovery currently requires a quiet controller for restoration. The journal index bounds lookups by outstanding calls, while large payloads still live inside segments. The local tests do not qualify rolling cluster upgrades, placement across isolation classes or a full concurrent build under worker loss.

## Board effects and recovery

A swarm controller can issue `{"cancelBoard":{"item":"data.work","mode":"wait","reason":"deadline"}}`. The item expression resolves to an ID on its own board. The attaching principal must still have swarm management authority. The default `try` mode records cancellation immediately. For in-progress work, `wait` requests cancellation pending acknowledgement or turn end. Both use cooperative steering. A member can be working on several items in one turn.

After the final failed attempt, board effects deliver one engine-authored `board/effectFailed` event to their originating machine. Its payload includes `effect`, `effectId`, `item` (when known), and `attempts`. Inspect the unapplied effect for the failure detail. A refused settlement leaves the verdict unchanged.

A `requestBoard` or `requestBoardMany` item that the board can never accept,
such as an input over 65536 bytes, fails on the first attempt. The event has
`reason: "refused"`, `attempts: 1` and `refusal: {category, itemKey,
actualBytes, limitBytes}`. `category` is `item_too_large` or `invalid_item`.
A batch creates nothing and names its first refused key. `itemKey` is null for
a single request without a `key`. The sizes are null for `invalid_item`. The
refusal never carries item content.

The board sweep recognizes native requests by their applied effect receipt. A missing direct assignee fails that request. A queued role request returns to its pool. An in-progress role request keeps its lease until expiry.

### Closing a keyed swarm on completion

Set `closeOnMachineComplete: true` alongside `machine` on swarm creation.
The caller needs swarm close authority. Successful completion schedules the
ordinary close path after pending and uncertain effects drain, and after
each ready item of an `onParentClose: abandon` workflow member has its run.
A blocked item does not delay the close. A failed
machine remains available for diagnosis. By default completion leaves the
swarm open. During the drain a fresh keyed wake returns HTTP 409 with
`swarm_key_closing`. Retry the same request after the indicated delay.
With `onClosed: recreate`, the next wake can reuse the stable key with a
new idempotency key and a fresh machine.

### Swarm lifecycle diagnostics

`GET /v1/swarms/{id}/view` includes `diagnostics`. The pending signal count
and oldest arrival cover the whole pending queue. A controller is marked
`stalled` when a pump has been queued without updates, a timer has been
overdue, or an effect has remained pending for five minutes. This is a
triage hint. A quiet controller waiting on a signal or approval is normal.
Check the last decision time, open approvals, uncertain effects, machine
status, remaining transitions, local spend ceiling (including reservations)
and unresolved member renewal failures together. Renewal failures report
only the alias, problem category and last failure time.

### Strict signals

Send `{"kind":"signal","name":"ready","strict":true}` to a session or
swarm inbox to require settlement during this request. A new signal that
would remain pending returns HTTP 409 (`signal_pending`). The transaction
rolls back and the same key can be retried later. Normal receipts, including
explicit machine rejections and dead letters, retain their status. A
duplicate returns the original item. Omit `strict` to allow deferral until
a later state. Messages do not support strict delivery.

### Worker settlement failures

After the last failed `settleBoard` attempt the worker and its active swarm
controller each receive one `board/effectFailed` receipt. Use `effectKey`
to correlate retries and `itemId` to match the work being supervised.
An invalid identifier becomes null. The parent receives a fixed
`retries_exhausted` reason and attempt count. Results and raw errors stay
out of the forwarded event. The item can still need recovery.

### Workflow leases

A standalone workflow can take an exclusive lease for its remaining run.

```yaml
- id: take
  acquireLease:
    resource: deploy/staging
```

The step rechecks `workflow::start` for the pinned workflow and uses its
own project. Resource keys are literal unless the workflow declares
[an expression beginning with `=`](workflow-resources.md#choose-a-lease-resource).
The step records the resolved key. A conflicting holder or earlier waiter makes the
step fail. Use the ordinary step retry policy to wait. Subsequent steps
can pass the output's `fencingToken` to a service that rejects stale writes.
Machines and workflows share the same resource hierarchy and token sequence.

By default (`releaseOn: run`) the lease ends with the run, including at
continuation. Use [`releaseOn: chain`](workflow-resources.md#keep-a-fence-across-continuation)
to transfer the grant and fencing token to the successor. On success,
failure, timeout or cancellation, durable release notices let the
machine reconciler promote queued waiters even after a restart.

### Fenced machine calls

Set `fence: writer` on a machine `call` to require a lease acquired as
`writer`. Schedule the call after the grant. The decision records the grant
token in the outbox. Every attempt checks that the same machine still holds
that exact, unexpired grant. A missing, released or replaced grant ends the
call with `callEnded` and `ok: false` without dispatch or further retry.

Daimyo strips caller-supplied `X-Daimyo-Fence-Token` headers case-insensitively
and supplies the decimal token for fenced HTTP requests. MCP receives the
preflight check only. A lease can change after dispatch. The HTTP service
must enforce monotonic tokens at the write to reject stale in-flight work.
Finish rolling out the new dispatchers before enabling fenced calls.
