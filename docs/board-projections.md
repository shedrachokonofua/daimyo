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
