# Machine language

## Operation selection

Investigator, Reviewer and Verifier can collapse handlers that differ only in
the operation literal. Keep the assignment filter, state transition and context
policy. Replace each literal runTurn with a single action like this one.

```yaml
- runTurn:
    select:
      expr: event.payload.item.input.op
      allowed: [investigate, diagnose-ci, trace-regression, research]
    input: event.payload.item.input
```

Every choice must belong to the agent catalog and fit the destination state.
Selection replaces a literal operation and takes precedence over state defaults.
Missing, non-string or undeclared choices void the decision and dead-letter
the input. A selected turn queues if steering would reuse another operation.
Simulation and history contain the ordinary resolved turn. Session admission
still applies its input schema, skills, context and grant restrictions.
Keep separate handlers when transitions differ, as in Lead.

## Values without persisted state

Builder can bind the next failure count once, replacing repeated arithmetic
before and after assignment. Intent Swarm can similarly bind an owner request
before removing it from data.

```yaml
derived:
  nextFailure: data.ciFailures + 1
# In a handler
let:
  - {name: count, value: "derived('nextFailure')"}
  - {name: ask, value: "data.ownerAsks.filter(a, a.key == event.payload.key)[0]"}
when: local.count <= 3
assign: {ciFailures: local.count}
actions:
  - runTurn: {input: "[local.ask, local.count]"}
```

Each derived call takes a literal name. It sees input, current data and host
projections. CEL short circuiting skips unused calls. Memoization lasts one
expression, so another call after assignment reads updated data. Up to 64
definitions and 12 levels are allowed. Initializers run before derived values.
Up to 32 ordered locals run after event selection and before the guard, with
access to earlier locals. A missing lookup fails the handler, so use an event
filter to establish prerequisites. Locals stay fixed through assignments and
actions. Neither namespace becomes part of the snapshot.

Workflow machine transitions and onFailure edges share the same let syntax
before when and with. Workflow data denotes the visit input, input retains
the workflow input, and the edge sees the usual steps and error bindings.
Derived calls are available on edges and at return/continue.

## Session turn retries

Instead of persisting a copy of turnInput and looping through an alarm state
on every failure, a Builder can opt into retries of safe launch failures.

```yaml
- runTurn:
    operation: implement
    input: event.payload
    retry:
      attempts: 3
      on: [start, availability_hold]
      backoff: {initial: 5s, max: 1m}
```

Attempts include the initial admission (2–16). The workflow backoff rule
doubles the delay to a ceiling of at most one day. The session supervisor
must certify a pending turn failed before execution. This excludes crashes,
loss, timeouts, cancellation, rejected admissions and all model outcomes,
including blocked or disputed work. No absence of tool receipts can prove a
mutation was safe to repeat. Keep application recovery for those cases.

Each admitted attempt has a task and a machine_turn_attempts record keyed by
the original effect and attempt number. The machine continues waiting during
backoff. The ordinary missed-completion scan resumes after restart using
the pinned operation, input, context and capabilities. Replacement of the
awaited task, session close, visit change or a changed or expired lease
prevents another launch. Heartbeats extend only live leases. A sweep after
expiry retires the token, even if the holder is still active. Re-admission checks session use and the current
grant ceiling. Retries queue without repeating an interrupt or steering.
Only the final outcome reaches turnEnded while the machine still owns the
turn. Apply 0141 before upgrading the server. Enable new language features
only after every evaluator understands them.
When a turn did not succeed, turnEnded also carries `error`: the task's failure
reason and message, as in `budget: Budget has been exceeded`, with secrets
removed. A handler reads it as `event.payload.error`; use `has()` first, because
a task without a recorded reason has none, and a successful turn never does. A
refused turn (outcome `rejected`) carries the refusal there.
The session machine view and daimyoctl expose turnAttempt with attempt, effectKey and optional retryAt.

## State timeouts and agent queue wait

When a machine waits on a turn queued in a `lifetime: turn` lease group, the
state's `@timeout` deadline excludes the portion of the wait that overlaps the
current state visit. Due `@timeout` timers stay pending in `machine_timers`
while the awaited turn waits for a place. Multiple waits in one visit (including
retries and launch retries) add together. A turn that leaves the line without
starting (withdrawn, canceled, or `no_place`) also excludes its overlapping
wait before `turnEnded` is delivered, so a stale timeout cannot race `turnEnded`.

A state can also wait for a board item. For example, bind the item id with
`requestBoard.bind: requestItemId` and set this timeout on the requesting state:

```yaml
timeout:
  after: 8h
  to: expired
  awaitsItem: 'has(data.requestItemId) ? data.requestItemId : ""'
```

The assigned member sets `runTurn: {item: data.itemId}` with the same id.
`item` evaluates in the normal action scope. An absent or empty string means
no link. An invalid assignment or another swarm fails admission. The worker
machine view exposes `servedItemId` and retries retain the id.

Daimyo evaluates `awaitsItem` against `data` when it checks a due timeout.
Missing data or an empty string gives no credit. Only the assigned member's
verified group queue wait counts. An unclaimed item, a busy member without a
queued turn, or a turn that joins after expiry cannot extend the deadline.
Daimyo counts overlapping waits once, including the machine's own turns.
The first hold for each task in a visit logs `machine state deadline held for awaited item`
with `instance`, `state`, `item` and `task`. The total appears in `queueWaitSecs`.
Upgrade all servers before publishing definitions that use these fields.

A machine-awaited turn that waits at least 2 days (or twice the group's
`overdueAfter` when longer) ends `failed` with failure reason `no_place` and an
`error` starting with `no_place:`. For any turn that waited for a place, `turnEnded`
carries `queue` with integer `waitedSecs` and boolean `started`; turns that did
not wait omit `queue`.

When leaving a state visit (not a self-transition), Daimyo withdraws every
never-started turn requested before that decision unless the destination state
has a `turnEnded` handler with a `to`, non-empty `assign`, or non-empty
`actions`. Bare discard handlers do not keep a turn. Turns issued by the same
decision and turns that already started are not withdrawn.

When a state timeout fires, `machine.timedOut` records:

- `state`: the state whose timeout fired.
- `afterSecs`: that state's configured timeout duration in seconds.
- `queueWaitSecs`: total place wait excluded during that visit (0 when none).
- `turnStarted`: `false` only when the visit requested a turn that had not
  started when the timeout fired; omitted when the visit requested no turn.

`machine.timedOut` is absent until a state timeout fires (`has(machine.timedOut)`
is `false`). Each subsequent state timeout overwrites it, and it stays readable
in following states. Every delivered state timeout also emits a structured log
with message `machine state timeout fired` and fields `instance`, `state`,
`afterSecs`, `queueWaitSecs`, `turnStarted` (when a turn was requested), and
`queued` (`true` when the awaited turn has not started).

## Reusable actions

A Lead that repeats a request and its alarm can keep different transitions
in the handlers and name the common sequence once.

```yaml
actionGroups:
  dispatch:
    params: [job]
    actions:
      - requestBoard:
          title: Review
          input: local.job
          name: issued
          correlation: local.job.id
      - alarm: {name: check, after: 15m}
# A handler's actions
actions:
  - use: {group: dispatch, args: {job: event.payload}}
```

Arguments are pure CEL evaluated once in the caller after assignments.
Each call replaces local with exactly its named arguments and restores the
caller on return. Groups may call groups to depth eight. Each action list
allows 256 group calls and expanded actions combined, with up to 32 parameters
per group. Cycles, missing or extra arguments and hidden transitions are
errors. The invoking state's capability checks still apply. An invalid action
voids the whole decision. Only ordinary effects get ordinals and outbox keys.
Changing a group changes the pinned definition hash. Existing definitions
serialize without empty optional fields.

The Agent CRD and OpenAPI derive these shapes from the Rust machine types.
Workflow CRDs preserve the machine step as an object. The agent SDKs receive
ordinary operation requests and need no interpreter. Use the machine explain
endpoint or `daimyoctl sessions machine ID --probe message --input "{}" -o json` to inspect effects
before launching a turn.
