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
