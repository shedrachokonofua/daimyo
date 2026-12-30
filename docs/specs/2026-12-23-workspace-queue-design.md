---
created: 2026-12-23
status: implemented
roadmap: "#17"
---

# Waiting for a workspace, and giving it back after a turn

Extends the [swarm sandbox](2026-12-19-swarm-sandbox-design.md). On
2026-12-23, over 24 hours, about 107 of 2,713 workspace starts came up. Nearly
all the others were pods that no node had room for. Daimyo deleted such a pod
at once and made a new one 30 seconds later, so nobody ever kept a place in
line. The pods that did run were held for their members' whole life and ran a
command 17% of that time.

Two rules follow.

## 1. No room means wait, not fail

A start that finds no room stays `creating` and keeps its place. There are
three reasons to wait, and each has one queue:

| No room because | The queue | What wakes it | Backstop |
|---|---|---|---|
| no node fits the pod | the Kubernetes scheduler: the pod stays `Pending` | the scheduler, on any freed capacity; Daimyo watches the pod | 30 s |
| the namespace quota refuses the pod | `swarm_pod_launches`: only the oldest start of the org may try | a pod that goes (`workspaces` wake) | 10 s |
| every container of the swarm's pod is held | `swarm_sandbox_waits`: a free container goes to the longest waiting member | a freed container (`workspaces` wake) | 3 s |

A passing Kubernetes API error is retried in place. Any other failure (a bad
image) still fails the start.

- **The caller.** A call waits 20 seconds in the server, then gets 503 or 409
  with `queued: true` and a `retry_after`. Molecule keeps asking while it is
  queued, for up to two hours. Its place is its row in `swarm_sandbox_waits`,
  not its connection.
- **Nobody waits any more.** A start none of whose members has asked for ten
  minutes is given up, so it holds neither its place nor quota.
- **Restart.** A start belongs to its database row. The replica running it
  marks `seen_at`; when that is 90 seconds old, the sweeper adopts the start
  and goes on with the same pod, creating it again if it is missing.
- **Lost.** Only a recorded start decides that its own pod is lost, so the
  loss check skips it, whatever it waits for. When the start has created the
  pod and a later read finds it missing, the sandbox fails at once as
  `the sandbox pod was lost (pod not found)`, and the next call may start
  again. A node wait whose pending pod goes away creates it again.
- **Lost wakes** cost at most one backstop interval.

## 2. A workspace is held for a turn

At the end of a turn Molecule asks for a sync with `park=true`. When the save
succeeded and none of its calls still runs, the container is *parked*: still
the member's, but first to go. The member's next call takes it back with
everything in it, and a call that comes while the save still runs keeps it
from being parked (`calls`). The sweeper parks the container of a `cold` session itself,
in case the runner died.

A parked container is released (saved again, reset, freed):

- at once, when its swarm has a member waiting for a container;
- at once, when a start waits for a node or for quota and no other container
  of the pod is in use. The longest parked pods go first, and only as many as
  there are starts waiting;
- otherwise after the class's `idleTtl`.

A member refused by the org's own sandbox quota also gets `queued: true`, but
does not make parked containers yield early: they go after `idleTtl`.

So a warm container costs nothing when there is room and yields when there is
not. After a release the next turn starts from the saved workspace: files
under the work directory come back, except the workspace exclusions
(`target/`, `node_modules/`, …). `HOME`, `/tmp` and processes left running do
not. The shared caches stay with the pod.
