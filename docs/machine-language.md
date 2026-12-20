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
