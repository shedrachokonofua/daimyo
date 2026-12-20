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
