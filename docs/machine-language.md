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
