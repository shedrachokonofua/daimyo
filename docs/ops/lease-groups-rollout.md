# Rollout of the lease groups

Order: Org CRD, Daimyo, groups, Cicada. One step at a time; go on only when
its checks hold. Design: `docs/specs/2026-12-23-lease-groups-design.md`.

## Before

- [ ] The launch-renewal commit is in with its fix: the launch step must keep
      running while its lease is renewed. Without the fix, ten launches at once
      can empty the engine pool.
- [ ] No other rollout is under way, and the last one has been steady.
- [ ] The database rollout with `max_connections` 150 is done:
      `SHOW max_connections` says 150 (why: see the end).
- [ ] A recent database backup exists. Daimyo's migration cannot be undone by
      going back to the old image.

## 1. Org CRD

- [ ] Apply `deploy/helm/daimyo/crds/daimyo-orgs.yaml` from the release's commit.
      Helm does not do it. Without it the API server drops `leaseGroups`.
- **Check:** `kubectl explain org.spec.leaseGroups` knows the field. All Orgs
  are still Ready.
- **Stop:** nothing to undo. An unused field does no harm.

## 2. Daimyo

- [ ] Roll out the server. Leave the Orgs as they are.
- Migration 0150 runs first, as a job. It rewrites the small `leases` table and
  builds an index on `workflow_steps`, which blocks writes there meanwhile. If
  it waits over 5 s for a lock it fails, and the old servers stay up.
- **Check:** both servers Ready without restarts; running turns were adopted; a
  new task starts and ends; no `PoolTimedOut` or "pool timed out" in the logs;
  `GET /v1/orgs/personal/lease-groups` answers with an empty list.
- **Watch:** 30 minutes. Without groups nothing is limited.
- **Stop:** before the migration, cancel. After it, **forward only**: an older
  image does not start on the new schema, so a fault needs a fixed release.

## 3. Groups

Before the new Cicada, so that there is no time in which it starts nothing.
Today's Cicada asks for no places, and 1000 agent turns limit nothing.

- [ ] Add to the Org `personal`, the one Cicada works in:

```yaml
leaseGroups:
  cicada-triage: { capacity: 5, projects: [cicada] }
  cicada-investigations: { capacity: 5, projects: [cicada] }
  cicada-intents:
    capacity: 5
    projects: [cicada]
    overflow: { capacity: 2, priorities: [1, 2] }
  cicada-agents: { capacity: 1000, projects: [cicada], lifetime: turn }
```

- **Check:** all four show `configured: true`. `cicada-agents` counts each new
  turn and nothing waits there. The other three show 0 in use, which is right:
  nobody asks for those places yet.
- **Watch:** 15 minutes. Cicada starts and ends work as before.
- **Stop:** remove `leaseGroups` from the Org. That is safe here, and only until
  the new Cicada is out.

## 4. Cicada

- [ ] Its live test has passed with this Daimyo and this order: the old Cicada
      starts work while the groups exist, then the new one takes over.
- [ ] Roll it out. No limit holds until then; from here 5, 5 and 5 do.
- **Check:** Ready; no "Daimyo has no such lease groups" in its log. Within about
  5 minutes every intent and investigation that works has a place. Cicada
  registers them before it asks for anything new, so more than 5 in use is right
  at first: running work is counted, never stopped, and new work waits until
  fewer than 5 are left (7 for urgent work). Triage runs from before are not
  counted; they end by themselves.
- **Watch for an hour:**
  - `daimyo_lease_group_places`: no place is held without running work
  - `daimyo_lease_group_wait_seconds` for `cicada-agents`: close to 0
  - the most agent turns at once, which shows what a limit of 10 will hold back
  - 429 answers, pool timeouts, connections in use
- **Stop:** set the capacity of the group at fault to 1000. Its line drains in
  seconds. Do not remove the groups now: Cicada would start nothing new.
- **Back to the old Cicada:** the groups can stay, it ignores them. Its database
  then has migrations the old image does not know; follow the rollback steps of
  Cicada's own branch.
- **Pause all new work:** capacity 0 on triage, investigations and intents.
  `cicada-agents` at 0 also stops running work at its next turn.

## 5. Ten agents

- [ ] After that hour, set `cicada-agents` to **10**. This limit has not yet been
      tested with real agent turns.
- **Watch another hour:** a freed place is taken within seconds, and an agent
  that waits for another one does not block it.
- **Stop:** back to 1000.

## Database connections

The lease groups add **no connections**. Their two loops and the waiting turns
use the existing engine pool, and a waiting turn holds none.

| | Most connections |
|---|---|
| One server: pools of 10 + 10 + 4 + 4 + 4 + 1 | 33 |
| Two servers | 66 |
| Leader locks, one connection each, for all servers together | about 14 |
| **Normal, at most** | **about 80** |
| During a rollout: a third server and the migration | **about 114** |

Postgres keeps 3 connections for superusers. With `max_connections` 100 a rollout
under full load can therefore run out, with or without lease groups; with 150
there is room. A rollout that goes from two servers to one and back to two needs
no third server and stays at about 81. Members' workspaces take one more lock
connection each while they are being changed.

In practice the pools are far from full: a local burst of 200 turns used 15
connections in one process.

Cicada has its own database, so its connections do not count here.
