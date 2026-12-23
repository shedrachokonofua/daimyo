# Rollout of the lease groups

Order: Org CRD, Daimyo, Cicada, groups. One step at a time; go on only when
its checks hold. Design: `docs/specs/2026-12-23-lease-groups-design.md`.

## Before

- [ ] The launch-renewal commit is in with its fix: the launch step must keep
      running while its lease is renewed. Without the fix, ten launches at once
      can empty the engine pool.
- [ ] No other rollout is under way, and the last one has been steady.
- [ ] Database connections in use, all roles: **60 or fewer** (see below).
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

## 3. Cicada

- [ ] Rebase its branch onto its current main and rerun its tests first.
- [ ] Have step 4 ready to apply: from here until then Cicada starts **nothing
      new**. What runs goes on.
- **Check:** Ready; it logs "Daimyo has no such lease groups" (expected); running
  intents still move.
- **Stop:** return to the previous Cicada. Its database then has migrations the
  old image does not know; follow the rollback steps of Cicada's own branch.

## 4. Groups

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

- **Check after a few minutes:** all four show `configured: true`; the error from
  step 3 has stopped; every running intent and investigation has a place. More
  than 5 in use is right at first: running work is counted, never stopped.
- **Watch for an hour:**
  - `daimyo_lease_group_places`: no place is held without running work
  - `daimyo_lease_group_wait_seconds` for `cicada-agents`: close to 0
  - the most agent turns at once, which shows what a limit of 10 will hold back
  - 429 answers, pool timeouts, connections in use
- [ ] Then set `cicada-agents` to **10**. Turns that began before the group
      existed are not counted. This limit has not yet been tested with real
      agent turns, so watch another hour: a freed place is taken within seconds,
      and an agent that waits for another one does not block it.
- **Stop:** set the capacity of the group at fault to 1000. Its line drains in
  seconds. Do not remove the groups: Cicada would start nothing new.
- **Pause all new work:** capacity 0 on triage, investigations and intents.
  `cicada-agents` at 0 also stops running work at its next turn.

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

`max_connections` is 100, and Postgres keeps 3 of those for superusers. So a
rollout under full load can run out, with or without lease groups. In practice
the pools are far from full: a local burst of 200 turns used 15 connections in
one process. Hence the check for 60 or fewer: it leaves 37 for the third server
(33), the migration (1) and a few lock attempts. If more are in use, wait for a
quiet moment. Members' workspaces take one more lock connection each while they
are being changed.

Cicada has its own database, so its connections do not count here.
