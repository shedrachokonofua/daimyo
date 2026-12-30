# Lease groups: places an Org shares out

An Org says how much of something may go on at once. Daimyo gives out the
places, in order. One mechanism carries agent turns and work that an app
counts by its own key. Daimyo knows nothing about what the work is.

## Org config

```yaml
leaseGroups:
  cicada-triage:
    capacity: 5
    projects: [cicada]
  cicada-investigations:
    capacity: 5
    projects: [cicada]
  cicada-intents:
    capacity: 5
    projects: [cicada]
    overflow: { capacity: 2, priorities: [1, 2] }
  cicada-agents:
    capacity: 10
    projects: [cicada]
    lifetime: turn
```

- `lifetime: turn`: every agent turn of the projects takes a place before it
  starts, without asking, and gives it back when it ends. Only turns can.
- `lifetime: explicit`, the default: an app asks, and the place counts until it
  is given back. A machine uses the same API through `call`.
- `overflow`: places on top of `capacity`, here never more than 7 in all, for
  the priorities listed. 1 goes first, 5 last.
- `overdueAfter`: one day when absent.

A smaller capacity stops nobody. No place is given out until fewer are in use.

## Who is next

The grant and queue view use `daimyo_kernel::lease::places`. When a place opens, the first eligible turn wins by these rules.

1. Ordinary work past `overdueAfter` goes first, longest wait first. It may use overflow capacity.
2. Lower priority numbers go first. The default is 3.
3. Within a priority, explicit `orderKey`s come first in ascending byte order, then work without an `orderKey`.
4. Ties go to the fairness key with the fewest places in use.
5. A key never served goes first, then the one served longest ago.
6. Within a key, the oldest work (`since`) goes first, then whoever asked first.

**Ordinary work** retains the starvation guarantee. Only a longer wait passes overdue work, assuming running work eventually finishes. The model `lease-turns-oldest-first` shows why fairness normally comes before work age.

**Explicit ordering** lets a scheduler keep the original order of work across turns and replacement swarms. Turn groups can list `preferredOperations` to serve first within shared capacity before comparing priorities and order keys. Overdue work still goes first based on elapsed queue time. Order keys never change wait clocks or displace a holder.

**Keys.** A key is opaque. Whatever starts under a swarm, run or caller
inherits its key and priority unless it sets its own. Everyone without a key
shares one bucket, which counts as one key. A group in which nobody sends a
key is therefore ordered by priority, then oldest work.

A swarm that sets neither has the priority and key of the place that ends with
it, now and when they change; the place's own key stands in for a fairness key.
Raising an intent's place therefore reaches the agents of its swarm.

**Not counted by dispatches.** Temporal gives each key an equal share of
starts. Our turns last from seconds to 45 minutes, so equal starts are not
equal use. We count the places in use now. A weight could come later as places
divided by weight, default 1; it would be a new optional field.

The last grant of each key is a row of `lease_group_keys`, written in the
transaction of the grant. A row older than `overdueAfter` is removed when the
group is next filled, so there is at most one row for each key that ran in
that time.

## Places of an app

The base is `/v1/orgs/{org}/projects/{project}/places/{key}`. Who may create
swarms in the project may use it. A key has at most one place in its project.

| Call | Number | Answer |
|---|---|---|
| `PUT` body below | in the body | 200, the place |
| `GET` | | 200, the place; 404 `no_place` |
| `POST .../rest` body `{"number": 41}` | in the body, required | 200, the place |
| `DELETE ?number=41` | in the query, required | 204, also when the key has no place |

```json
{ "group": "cicada-intents", "number": 41, "priority": 3, "fairnessKey": "x",
  "since": "2026-12-23T09:00:00Z", "follows": {"run": "..."}, "ttl": "1h",
  "wake": {"run": "...", "name": "wake"}, "continuing": false }
```

Only `group` is required, and what is absent stays as it is. `follows` has one
of `run` and `swarm`, and excludes `ttl`. A place is

```json
{ "key": "intent-7", "number": 42, "group": "cicada-intents",
  "state": "waiting", "priority": 3, "since": "...", "askedAt": "...",
  "follows": {"run": "..."}, "position": 2, "reason": "..." }
```

with `state` one of `waiting`, `held`, `resting`; `grantedAt`, `expiresAt`,
`fairnessKey`, `follows`, `position` and `reason` only when they apply.

`PUT`

- **asks**; asked again it changes nothing. It leaves a resting place at rest:
  the answer shows that, and the call has to say which it wants, `continuing`
  or, with the `number`, a new wait in line;
- **changes** priority, key, `since` and `wake` at once;
- **changes `follows`** only with the `number`. The run that asked first must
  not take the place back from the swarm that has it now;
- **hands over** when `group` differs, with the `number`: in one transaction
  the key leaves the old group and waits in the new one. It keeps `since`; its
  waiting time starts again. It never holds both, so two groups cannot block
  each other.

Refusals carry a `code`:

| Status | `code` | |
|---|---|---|
| 404 | `no_lease_group` | the Org has no such group for apps of this project |
| 404 | `no_place` | a number was sent for a key without a place |
| 409 | `place_number` | not the current number, which is in `number` |
| 409 | `place_not_resting` | `continuing` for work that is not resting in this group and not an untracked running swarm |
| 409 | `place_not_held` | it cannot rest or carry a swarm |
| 409 | `place_owner_ended` | the run or swarm is not a live one of the project |
| 403, 422 | | not permitted, invalid |

`GET /v1/orgs/{org}/lease-groups` answers

```json
{ "groups": [ { "name": "cicada-intents", "configured": true, "capacity": 5,
  "overflow": {"capacity": 2, "priorities": [1, 2]}, "projects": ["cicada"],
  "inUse": 4, "places": [] } ] }
```

`places` has who holds one, then the line in its order, then those at rest. A
turn has `task`, `agent` and `swarm` in place of `key` and `number`.

`PUT /v1/swarms/{id}/rank` and `PUT /v1/tasks/{id}/rank` with
`{"priority": 1, "fairnessKey": "x", "orderKey": "2026-12-21T01:00:00.000000Z:0001"}`
rank turns, including those already waiting. Only authorized callers may change a rank. Swarm creation accepts the same optional fields. A turn inherits missing fields from its swarm, run or caller. An order key must contain 1–200 bytes and no control characters. Use a fixed width for dates and numeric identifiers if their byte order must match their chronological or numeric order. The group view includes the effective `orderKey` when present.

**No groups.** An Org without a group limits nothing, and Daimyo cannot tell a
missing group from an unwanted one. So the app says what it needs. An ask
fails with 404 `no_lease_group`. The turn group is never asked for, so the app
looks for its names in the view when it starts and at each regular look: 200
without one of them means it is not configured (or not permitted), any other
status is an error. Either way it stays up, lets running work go on, starts nothing
new and says so loudly. It does not fail its health check: a restart would not
help.

**Late calls.** Every ask, handover and return gets a new `number`. A call that
names an older one is refused.

**Lifetime.** The group's `lifetime` says who takes the place. `follows` says
how an explicit place is recovered when its app forgets it; it is not a second
lifetime.

- `follows` a run (and its continuations) or a swarm: the place ends with it.
- Otherwise `ttl`, one hour unless given: it ends when nobody asks in time.
- `POST /v1/swarms` takes `place: <key>`. The transaction that creates the
  swarm checks that the key holds its place and makes the place follow the
  swarm. Without a held place there is no swarm.

**Active vs. inactive.** A place is **active** while `held` inside
`capacity + overflow` (or registered from before the limit), and **inactive**
while `waiting` or `resting` (holding zero slots). `continuing: true` keeps
the two cleanly separated:

- a key whose place in this group rests moves to `waiting` (preserving `since`,
  restarting its wait timer) and runs `fill()` in the same transaction. It
  upgrades to `held` immediately (`granted`) only if `capacity + overflow`
  allows and no higher-priority/fairer waiter is ahead; otherwise it stays
  `waiting` and is woken through the normal grant signal. It never cuts ahead
  of higher-priority waiters and is held in `waiting` when `capacity: 0`. A
  handover to another group does not carry resting status over;
- a new key that follows a swarm which is already open and has no place
  registers directly as `held` (`registered`), even above `capacity` and
  `overflow`, so work from before the limit counts honestly while it drains. It
  opens no way around the line: whoever may create swarms can create one
  without a place anyway, and registering it only makes it count. It is an
  event of its own, so that it is seen.

A resting key is forgotten seven days after its swarm closed or it was lost.

**Events.** `daimyo.place.v1` with the `kind` `granted`, `registered`, or
`ended` with the reason for every end the app did not ask for. (Resting
resumes emit `granted` once `fill()` moves them to `held`.)
They go out on `daimyo.<org>.swarms.<project>.place.<key>`, where a swarm's
machine can subscribe. The run in `wake` gets its signal once for each grant,
in a transaction that records it as told.

**When Daimyo cannot be reached** the app waits. It never starts without an
answer, and could not: Daimyo creates the swarm.

## Two records of one intent

| Question | Whose answer counts | After a crash |
|---|---|---|
| May it start? | Daimyo's: the place, checked where the swarm is created | granted, no swarm yet: the place follows the run and ends with it |
| Is it at work, or does it rest? | Cicada's: the epoch | epoch rests, place still held: Cicada's look every two minutes repeats `rest`; until then one place is held too long |
| | | epoch works, place lost: the same look sends `continuing` |

No run or swarm lives as long as an intent, so the place belongs to its key.
A workflow only to hold it would be a third record to keep in step.

## Turns

A turn that waits for an agent it called, or for a person's answer, does not
count. Otherwise callers could fill the group and wait forever for the agents
they called. It goes on without asking again, so the group can be above its
capacity for a moment. What a turn waited is added to its deadline, its
session's and swarm's lifetime, and its workflow step's timeout.

A turn joins the line in the transaction that admits it. While it waits it
counts for no task or session quota, so a burst is not refused with 429.

**Known limits.**

- A turn that polls for work it started keeps its place; only one that calls
  an agent and waits gives it back.
- A turn that has its place and waits for cluster capacity keeps it.
- The wait is not added to a workflow run's own deadline or the deadline of a
  caller. Machine state timeouts exclude the portion of an awaited turn's queue
  wait that overlaps the current state visit, and a machine-awaited turn that
  waits at least 2 days (or twice `overdueAfter` when longer) ends `failed`
  with reason `no_place`.

## The four limits

| Limit | Key | Ends | Priority |
|---|---|---|---|
| triage | the `cicada-triage` run | `DELETE` at the decision, not at the run's end: the run can wait days for the owner or an intent place | person 1, else 3 |
| investigations | the intent | follows the investigation's swarm | person 1, high 2, normal 3 |
| intents | the intent | `rest` when stuck or waiting for the owner; `DELETE` when live and checked | the same |
| agents | each turn by itself; the intent's key, from its place | the turn's end | the intent's, from its place |

A triage batch takes its exclusive workflow lease first and its place second.
The other way round, waiting batches would fill the group. It sends the
fairness key `batch` and single signals send `signal`, so it gets the next
free place when no other batch runs.

## Cicada's list of needs

From `daimyo-lease-needs.md`, by its numbers.

| Need | |
|---|---|
| 1 pools of the org, 2 limit on the pool, 6 changing priority, 9 one request per key, 11 reading the line | covered |
| 3 a line for workflows | covered: the run parks on its signal, no lease step and no retries |
| 4 handing over from run to swarm | covered by `place` on swarm creation |
| 5 letting go inside a machine | covered by `rest`; asking again needs no line |
| 7 above the limit | changed: at most 2 extra places, for overdue work too |
| 8 age of the work | covered by `since`, apart from the waiting time |
| 10 withdrawing by someone else | covered by `DELETE`. Telling the waiting run why is left to the app, which has the reason and can signal the run already |
| 12 triage's batches | changed: a fairness key in place of a reserved place. A batch waits for the next free place, which takes under a minute |
| resuming before new work | changed: re-enters `waiting` with its original `since` and goes through `fill()` in priority, fairness and age order; never exceeds `capacity + overflow` |
| no expiry by time | covered: with `follows` there is none |

## Switching it on

1. Apply the new Org CRD, then roll out Daimyo. Without `leaseGroups` nothing
   changes.
2. Add the groups to the Org, with `cicada-agents` high at first. The Cicada
   from before asks for no places, so nothing is limited yet.
3. Roll out Cicada. It registers each running intent and investigation, with
   `continuing` and its swarm, before it asks for anything new. In the other
   order it says loudly that the groups are missing and starts nothing new
   until they exist.
4. Turns that already run take no place. The agent limit holds once they have
   ended.

**Undoing it.** Removing a group from the Org lifts its limit: turns in line go
on without a place, and running intents are not touched, because no work ever
depends on its place once it has started. Asks of apps stay in line, and Cicada
starts nothing until it is rolled back too. The version of Cicada before this
one ignores places and goes on with the same swarms. Daimyo's older image runs
on the newer schema with its migrate Job off; migration 0151 stays ("Lease
groups" in `docs/ops/upgrades.md`).

## Pausing

`capacity: 0` pauses a group: nothing new starts, by the extra places neither,
urgent or overdue. What runs goes on and ends, and the line keeps its order.
Untracked open swarms still register (`held`) so existing work is counted;
resting places that ask to resume (`continuing: true`) enter `waiting` and
stay parked until `capacity` is raised above 0.

- The view shows the group with `configured: true, capacity: 0`, and an ask
  waits. A missing group is absent, or `configured: false` while places are
  left in it, and an ask gets 404.
- **`cicada-agents` at 0 is a full stop, not a gentle pause.** It holds the
  next turn of running work too: intents stop between two turns, and an agent
  that called another waits for it until the pause is over. To let running
  intents finish, pause `cicada-triage`, `cicada-investigations` and
  `cicada-intents` instead.
- After a pause longer than `overdueAfter`, all that waited so long goes by its
  waiting time first, not by its priority.
- A waiting run still has its own deadline: 30 days for Cicada's.

## Order of building

1. Groups, places of apps, events, the view.
2. Turns in groups with `lifetime: turn`.
