# Board projections

Item reads, the flat swarm view and machine `board.items` expose the same
live dependency fields. Only a predecessor with status `done` satisfies an edge.

| dependencyState | Meaning |
| --- | --- |
| `ready` | All direct prerequisites are done, including the empty set. |
| `waiting` | Some prerequisite is outstanding and none is known to be impossible. |
| `impossible` | At least one path through unsettled items leads to a failed or canceled prerequisite. |

`unsatisfiedBy` lists the first 32 distinct terminal causes in ascending item ID
order. It is empty for ready and waiting items. A settled predecessor ends
the search on that path. An accepted result is unnecessary for unblocking.

The graph spans the swarm, including other groups and predecessors outside
the item filter or settled history window. A dependency change does not
edit the dependent, bump its version, fail it, or cancel it. Re-read the
projection to see the current graph. Event payloads describe their own snapshot.

## Group activity

Read `board.groups.<group>` in CEL or `boardGroups[group]` in the flat view.
Both cover every item, including settled history outside the display window.

| Field | Counts |
| --- | --- |
| `running` | In progress or still acknowledging a cancellation |
| `runnable` | Open with every prerequisite done |
| `waiting` | Open or blocked on still-satisfiable dependencies, even in other groups |
| `impossible` | Open or blocked with terminal dependency causes |

A manually blocked item with no outstanding dependencies remains paused.
`quiescent` is true exactly when running, runnable and waiting are all zero.
A later insertion or edit can change it. There is no quiescence notification.

The INV-BOARD-11 barrier and its once-only `board/group_settled` notification
are unchanged. A failed group can still be running. A group containing only
impossible descendants can be quiescent with no settlement outcome.

## Named outbox completion

A literal `name` requests one `effectEnded` event if the originating machine
is still active when the effect completes. The optional `correlation`
expression uses plain CEL without a leading `=`. It is evaluated once in
the action's scope before dispatch. Omitting it produces JSON null.
Supplying it without a name is a validation error. Unnamed effects keep
their existing behavior.

```yaml
enter:
  - requestBoard:
      title: Check build
      name: issued
      correlation: "data.requestId"
on:
  - event: {kind: effectEnded, name: issued}
    when: event.payload.ok
    assign:
      item: event.payload.result.item
      request: event.payload.correlation
```

| Action | Successful result fields |
| --- | --- |
| `requestBoard` | `item` |
| `requestBoardMany` | `items` maps batch keys to item IDs |
| `settleBoard` | `item` and `status`, `already` or `acceptedBy` |
| `cancelBoard` | `item` and `mode`, or `item` and `already` for a terminal item or a cancellation already pending in wait mode |
| `requestApproval` | `approval` and `created` |
| `withdrawApproval` | `withdrawn`, `reason` and `approval` when present |
| `recruit` | `recruited` |
| `retire` | `retired` or `already` |

For `retire`, the existing `name` selects the member. Put the receipt options
under `completion`, e.g. `{retire: {name: worker, completion: {name: retired}}}`.

Success means the operation applied. The item can still be open, a
cancellation may still need acknowledgment, and a newly opened approval
still awaits `approvalResolved`. The existing `board/effectFailed` notification
and `callEnded` protocol are unchanged.

The inbox receipt and the final outbox status commit together. Deduplication
uses the effect's journal position, so two effects sharing a name or a
correlation still get separate receipts. Retry attempts produce no receipt.
Success sets `ok` to true and `error` to null. Exhaustion sets `ok` to false,
`result` to null and `error` to `{"code":"retries_exhausted","attempts":5}`
for the current five-attempt limit. A board item refused as invalid instead
gets `{"code":"refused","attempts":1,"refusal":{…}}`
([board requests](execution-history.md)). The event inherits the causal hop budget
and the triggering trust level.

Use non-secret identifiers. Names use 1–128 ASCII letters, digits or
`_ . : -`. Correlation is bounded to 4 KiB of JSON. A value that would
undergo the standard argument redaction or truncation is rejected before
scheduling to preserve exact matching. Only the result fields above are
returned, bounded to 16 KiB with an explicit `{"truncated":true}` fallback.
Raw failures, action inputs and worker result bodies stay out of this receipt.

Install the updated Agent CRD and finish rolling all outbox consumers
before enabling named actions. Older consumers can apply an action without
publishing a completion receipt.
