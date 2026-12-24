# Rollout of the lease groups

Order: Org CRD, Daimyo, groups, Cicada. One step at a time; go on only when
its checks hold. Design: `docs/specs/2026-12-23-lease-groups-design.md`.
The numbers for the switch-on come from the page `limits-switch-on.md` in the
field notes (`cicada-spec-v2/research/machines-review`), which wins if they differ.

## Before

- [ ] The launch-renewal commit is in with its fix: the launch step must keep
      running while its lease is renewed. Without the fix, ten launches at once
      can empty the engine pool.
- [ ] No other rollout is under way, and the last one has been steady.
- [ ] The database rollout with `max_connections` 150 is done:
      `SHOW max_connections` says 150 (why: see the end).
- [ ] The Cicada release with `a9a0225` and `ea1cdec` is live. It is the way back
      from the limits: it starts on the newer Cicada database and lets work that
      asks for a place go on. Releases before `ea1cdec` refuse that database.
- [ ] A recent database backup exists. Going back to the old image leaves
      Daimyo's migration in place.

## 1. Org CRD

- [ ] Apply `deploy/helm/daimyo/crds/daimyo-orgs.yaml` from the release's commit.
      Helm does not do it. Without it the API server drops `leaseGroups`.
- **Check:** `kubectl explain org.spec.leaseGroups` knows the field. All Orgs
  are still Ready.
- **Stop:** nothing to undo. An unused field does no harm.

## 2. Daimyo

- [ ] Roll out the server. Leave the Orgs as they are.
- Migration 0151 runs first, as a job. It rewrites the small `leases` table and
  builds an index on `workflow_steps`, which blocks writes there meanwhile. If
  it waits over 5 s for a lock it fails, and the old servers stay up.
- **Check:** both servers Ready without restarts; running turns were adopted; a
  new task starts and ends; no `PoolTimedOut` or "pool timed out" in the logs;
  `GET /v1/orgs/<org>/lease-groups` answers with an empty list for `personal`
  and for `seven30`.
- **Watch:** 30 minutes. Without groups nothing is limited.
- **Stop:** before the migration, cancel. After it, deploy the image from before
  with `migrate.enabled=false`: its migrate Job refuses the database, its server
  runs on it. Leave the migration in place ("Lease groups" in `upgrades.md`).
  From step 3 on, first take the groups out again, and Cicada before them.

## 3. Groups

Before the new Cicada, so that there is no time in which it starts nothing.
Today's Cicada asks for no places, and 1000 agent turns limit nothing.

- [ ] Add the same block to the Orgs `personal` **and** `seven30`. Cicada works in
      both, in the project `cicada`, and the new one starts nothing new in an Org
      without the groups.

```yaml
leaseGroups:
  cicada-triage: { capacity: 5, projects: [cicada] }
  cicada-investigations: { capacity: 5, projects: [cicada] }
  cicada-intents:
    capacity: 5
    projects: [cicada]
    overflow: { capacity: 30, priorities: [1] } # until the backlog is gone
    overdueAfter: 7d # else normal work may use those places after a day
  cicada-agents: { capacity: 1000, projects: [cicada], lifetime: turn }
```

- [ ] The user has confirmed the larger reserve. On 24 December 29 delivery
      intents were open in `personal`; with only 2 extra places a direct request
      would wait until fewer than 7 are left.
- **Check** for both Orgs: all four show `configured: true`. `cicada-agents` counts each new
  turn and nothing waits there. The other three show 0 in use, which is right:
  nobody asks for those places yet.
- **Watch:** 15 minutes. Cicada starts and ends work as before.
- **Stop:** remove `leaseGroups` from both Orgs. That is safe here, and only until
  the new Cicada is out.

## 4. Cicada

- [ ] Its live test has passed with this Daimyo and this order: the old Cicada
      starts work while the groups exist, then the new one takes over.
- [ ] Roll it out. No limit holds until then; from here 5, 5 and 5 do.
- **Check:** Ready; no "Daimyo has no such lease groups" in its log. Within about
  5 minutes every intent and investigation that works has a place. Cicada
  registers them before it asks for anything new, so more than 5 in use is right
  at first: running work is counted, never stopped, and new work waits until
  fewer than 5 are left. Direct requests start at once, from the reserve. Triage runs from before are not
  counted; they end by themselves.
- **Watch for an hour:**
  - `daimyo_lease_group_places`: no place is held without running work
  - `daimyo_lease_group_wait_seconds` for `cicada-agents`: close to 0
  - the most agent turns at once, which shows what a limit of 10 will hold back
  - 429 answers, pool timeouts, connections in use
- **Stop:** set `capacity` to 1000 for the group at fault, in both Orgs. Its line
  drains in seconds. Do not remove the groups now: Cicada would start nothing new.
- **Way back,** if the new Cicada itself is at fault: first set all four
  capacities to 1000 in both Orgs, then roll out the release from "Before" again.
  Leave the groups and the database alone. Steps, also for going forward again:
  "The way back to the release before" in `limits-switch-on.md`. Never go back
  further than that release. Tested locally, limits to back to limits; the last
  version of Daimyo's completion fix came after that test.
- **Pause all new work:** capacity 0 on triage, investigations and intents, in
  both Orgs. `cicada-agents` at 0 also stops running work at its next turn.

## 5. Ten agents

- [ ] After that hour, set `cicada-agents` to **10** in both Orgs. This limit has not yet been
      tested with real agent turns.
- **Watch another hour:** a freed place is taken within seconds, and an agent
  that waits for another one does not block it.
- **Stop:** back to 1000 in both Orgs.

## 6. The normal reserve

- [ ] Once `personal` has 7 intents or fewer in use, set `overflow` in both Orgs to
      `{ capacity: 2, priorities: [1, 2] }` and remove `overdueAfter`.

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
