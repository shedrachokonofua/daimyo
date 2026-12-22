# Supervised session and swarm machines

Omitting `version` retains language 1. Its serialized definitions, delivery rules,
and decision semantics stay unchanged. A new dead letter in either language
creates a durable alert, including when an old writer settles the event.
Apply migration 0144 and update **all** readers, reconcilers and dispatchers
before admitting v2. Older binaries do not understand v2 fields. Drain v2
work before rolling back to them.

## Contracts and progress

```yaml
version: 2
initial: waiting
maxLifetime: 2h
workflowOutputs:
  inspect:
    type: object
    properties:
      outcome: {type: string}
    required: [outcome]
states:
  waiting:
    timeout: {after: 30m, to: expired}
    on:
      - event:
          kind: board
          name: done
          filter: "event.payload.item.result.inspect.output.outcome == 'ready'"
        to: done
  done: {terminal: true}
  expired: {terminal: true}
```

Declare payload JSON schemas in `eventSchemas`, keyed by kind or
`kind/name`. Machine data uses `data.schema` and immutable input uses
`inputSchema`. The host supplies contracts for `board`, `members`, `memberList`,
`leases`, `sandboxes` and engine receipt envelopes. The validator walks CEL selections,
literal indexes, guards and comparisons with scalar literals. It checks
declared paths even with `allowUntyped: true`. Use that switch deliberately
when a projection or payload lacks a schema. This is a partial static check.
Computed indexes, aliases and general CEL function result types may still
require runtime checks.

`workflowOutputs` supplies shared step contracts.
`workflowMemberOutputs.<alias>.<step>` supplies an alias-specific contract.
Declared workflow swarm output schemas take precedence over supplied
contracts. Dynamic assignees and `requestBoardMany` can select any workflow
member. Narrow by assignee before reading fields specific to one producer.
Each evaluated item pins the selected producer's `result.<step>.output`
envelope. Incompatible workflow success fails the item without publishing
the invalid result. Producer changes leave existing requests intact.

Validation expands action groups and checks failure coverage in the state
that receives the receipt, including the destination of a transition.
A success-only guard needs a failure branch or `onError`.
Nonterminal states need a timeout or a request for approval on entry.
`maxLifetime` is measured from creation. Neither transitions nor upgrades
renew it. `onError` names a fallback state for an unhandled failure receipt.
A bad expression or failed fallback is handled outside CEL. A poisoned
batch commits no actions from an unrelated winner. A fault holds the machine
in its current state. Owner cancellation remains available. Inbox entries,
timer deliveries and scheduled reads remain observable while held.

## Scheduled reads and external writes

```yaml
enter:
  - call:
      grant: inventory
      name: observe
      path: "'/v1/documents/current'"
      every: {after: 10s, cap: 5m}
```

An entry HTTP read executes immediately. A terminal receipt schedules the
next read at 80–100% of the capped exponential interval. A tick consumes
the schedule once and allocates a fresh effect ordinal. It reuses the
evaluated request and reauthorizes it. A visit change invalidates repeats.
A retry of one read cannot spawn a concurrent repeat.

```yaml
- call:
    grant: inventory
    method: PUT
    path: "'/v1/documents/current'"
    body: data.desired
    mutation:
      kind: deduplicated
      resource: "'inventory/documents/current'"
      operation: replace
      inputs: data.desired
      generation: 0
```

Use one canonical opaque resource across all producers. Include the desired
revision and all semantic parameters in `inputs`. Generation defaults to 0.
Use a fixed integer or CEL such as `data.generation` returning a nonnegative
integer or a short nonempty string. Only `data`, `input` and derived
expressions over them are available. The journal records the evaluated
value. Polls, claims and upgrades never increment it.
The tenant and these fields determine the operation key. The request
fingerprint covers target base, method, path, normalized headers, body
and mutation kind. Grant aliases and host-owned headers are excluded. Reusing the key with
different parameters faults. A join rechecks authority and path policy.
A receipt proves historical occurrence only. Read current state and check
current authority before making a new decision.

* `ensure` requires a strong `If-Match` header. The target must check it on
  both the preliminary GET and the write.
* `deduplicated` requires durable target support for `Idempotency-Key`.
* `once` never permits a blind resend.

While retry budget remains, `ensure` repeats its precondition read before
each write and `deduplicated` reuses the same target key. Other writers
wait without consuming attempts. Same-key callers join a settled receipt
after authorization. A `once` ambiguity or exhausted ambiguity leaves the
resource reserved. A subsequent refusal cannot clear earlier uncertainty. The host schedules an authorized GET on the
same path for evidence and escalates an unresolved record at its deadline.
A GET cannot prove that a delayed request will never land. Use the existing
`reconcile` command with the effect id, result, success flag and evidence
once the target outcome is known. Never mark a request refused based only
on absence from a read. The unique open-resource index remains in force
across machine and process lifetimes.

## Inspection, children and recovery

`supervision.waitingFor` shows expected event kinds, current turn, recovery
hold and up to 64 IDs each for approvals, calls, other effects and open
swarm board items. Inspect it alongside `accepts`, `pending`,
`timers` and `unapplied`. Alert on nonzero `stalled` or `unknown`, increases
in `dead_letters`, stale `heartbeat_seconds`, or missing scrapes of
`daimyo_machine_supervision{measure="…"}`. Machine alerts use the existing
retrying CloudEvent outbox on `daimyo.<org>.machines.<project>.<id>.alert`.
Owner and parent identifiers are routing data. An external subscriber
handles human notification. A v2 parent also receives `member/alert`.

Use existing swarm recruitment and machine-backed member sessions for child
machines. The controller reads `members[alias].state` and `.status` from the
live projection. Member changes are wake hints. A parent fault leaves
healthy members alone. Host shutdown stops dispatch. The machine enters `draining` if an
operation remains open at shutdown. Its reservation persists until
reconciliation. Once the last receipt arrives the host finalizes closure.

The attaching principal can POST to `/v1/swarms/{id}/machine/execution`
or `/v1/sessions/{id}/machine/execution`. To stop dispatch before preflight,
send `{"action":"drain"}`. This immediately holds the controller and
invalidates pending dispatch. Let running turns finish. Resolve untracked
ambiguous writes with evidence. Tracked unknown operations retain their
resource reservation across recovery. Session recovery keeps the current
agent revision, operation catalog and capability ceiling.

After checking the target, POST to the same endpoint
with `action: recover`, corrected `machine`, destination `state`, complete
replacement `data`, and `evidence` from inspecting current reality. Optional
`redeliver` lists up to 32 original dead-letter ids or ignored turn/approval
answers. Omit `token` for preflight. Repeat the same request with the
returned token. A changed cut requires another preview. Live turns and
claimed work must drain. The host invalidates undispatched work on a held
machine, checkpoints the old definition, repins the graph, preserves the
original timeout and lifetime, and copies approved events with their
original provenance in one transaction. Entry actions do not replay.
Session revision upgrades keep the existing authorized revision path.
