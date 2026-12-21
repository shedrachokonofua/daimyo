# Workflow-owned resources

## Create a swarm without waiting

A blocking `swarm` step (the default, or `wait: true`) sends its kickoff,
waits for quiescence or closure, and collects the result. Use `wait: false`
when later steps coordinate the swarm. The workflow supplies the owner
run. The step returns `{"swarmId":"…"}` once the create transaction commits.

```yaml
project: research
input:
  schema:
    type: object
    required: [pool]
    properties:
      pool: {type: object}
steps:
  - id: pool
    swarm:
      wait: false
      onParentClose: cancel
      members:
        - {agent: analyst, operation: investigate, alias: lead}
      bootstrap: input.pool
  - id: draft
    board:
      swarm: steps.pool.output.swarmId
      request:
        title: Draft findings
        assignee: lead
  - id: review
    timer: {duration: 10m}
```

Apply a Workflow manifest or bare spec with `daimyoctl workflows apply`.
For example, pass `{"pool":{"metadata":{"region":"east"}}}` as run input.
`bootstrap` is one CEL expression returning an object. It accepts the same
roles, governance, sandbox, workflowMembers, machine, persistent,
closeOnMachineComplete, stores, subscriptions and triggers as native
swarm bootstrap. The expression can also supply metadata and additional
members. Workflow identity metadata takes precedence. Dynamic member
endpoints are literal data. Declare member memory and endpoint expressions
on the static roster. Restrict untrusted inputs with the workflow input
schema and construct only the fields callers should control.

Omit both `to` and `prompt` for creation alone, or provide both for a
kickoff. Ownership, bootstrap, kickoff and the step receipt share one
transaction. A failed kickoff rolls back creation. A restart sees either
no creation or a completed attempt. An active key collision fails the step,
even if the caller can read the existing swarm. Busy, missing, drop,
output schema and close-on-completion policies belong to blocking steps.
A closed key follows `onClosed` (recreate or reject).

Ownership follows workflow continuation. The final run ending closes
`cancel` swarms (the default), including on success. Choose `abandon`
to let a swarm outlive the chain under its own budget and expiry.

## Track ownership across continuations

Use `originWorkflowRunId` to correlate an owned swarm with the run that
created it, even if that run was already partway through a chain.
`ownerRunId` identifies the current lifecycle owner. Both fields appear
in the swarm view and under `swarm` in the flat machine view. Unowned
swarms omit both fields and `onParentClose`.

Observe `swarm.state` in the swarm event stream or the durable
`daimyo.swarm.v1` feed. An owned swarm opens with this payload.

```json
{"state":"open","originWorkflowRunId":"run-A","ownerRunId":"run-A","onParentClose":"cancel"}
```

A continuation appends one event per unclosed swarm in the same transaction
as the handoff. Its payload identifies the transfer without reporting a
second open or waking the swarm machine.

```json
{"action":"ownershipTransferred","swarmId":"pool","originWorkflowRunId":"run-A","fromOwnerRunId":"run-B","ownerRunId":"run-C"}
```

Use the swarm ID and sequence to deduplicate replayed events. A transfer
alone leaves the current idle interval intact. Closure still uses
`state: closed`.

Migration 0143 records the owner at migration time for existing swarms.
Earlier transfers cannot be reconstructed from that column. The database
also pins the first owner for older writers. During a rolling upgrade,
older replicas can read the event kind but do not emit ownership details
or ignore transfers when checking idle. Consumers should tolerate missing
fields and repeated idle hints until all replicas have upgraded.

## Choose a lease resource

A plain key such as `deploy/staging` is literal. Prefix the declaration with
`=` to evaluate CEL in the current step scope. Use `resource: "=input.resource"`
when the caller can choose any key in the project. To limit contention to
one namespace, build the key from a fixed prefix and a validated input.

```yaml
- id: protect
  acquireLease:
    resource: '="intent/" + string(input.intentId)'
    releaseOn: chain
```

For an integer `intentId` of 42 the step records `intent/42` in its input
and output. The resolved string is never evaluated again as CEL. Literal
and resolved keys must be 1–256 UTF-8 bytes with no leading or trailing
whitespace, control characters, or empty, `.` or `..` path segments.
Evaluation errors, non-strings and invalid keys fail the step before a
lease is granted. A continuation transfers the resolved key unchanged.
A successor that repeats the acquisition must resolve to that same key.

## Keep a fence across continuation

```yaml
- id: protect
  acquireLease:
    resource: deploy/staging
    releaseOn: chain
```

A workflow takes an exclusive project lease after authorization. The
default `run` policy releases it on every exit. With `chain`, the database
transfers the existing lease to the successor in the statement that marks
the predecessor continued. The lease ID, resource, grant time and fencing
token stay fixed. There is no unlock window or waiter notification at
handoff. A rolled-back handoff leaves the original holder in place.

A successor can repeat the same step path, lifetime and resource to read
the original token. Otherwise pass the token through continuation input.
A different path competing for the same resource follows ordinary conflict
rules. Success, failure, cancellation and timeout release all remaining
grants and queue durable waiter promotion. There is no per-run TTL for a
chain grant, so set a workflow deadline appropriate for the work.

Apply migration 0142 before rolling out the server. The transfer trigger
also handles old replicas performing continuation. Existing definitions
keep their previous behavior. Wait for every replica and the Workflow CRD
to be updated before publishing definitions with the new fields. Drain
those runs before rolling back to binaries that cannot read their specs.
