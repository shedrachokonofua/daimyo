---
id: SPEC-0004
status: review
created: 2026-11-28
updated: 2026-11-28
---

# Memory stores are attached per session

Status: design approved 2026-11-28; built on branch `memory-attachments-design` except for what §10 lists. Not merged, not deployed, never run on a cluster. Requested by Shedrach. Extends SPEC-0001 §11c.3 (memory); the normative text will be written into §11c.3, §11a, §7.4 and §14 in the change that builds it. This document records the shape, why, and what is still open.

An earlier draft of the same day let the caller pick a namespace inside a store. It was dropped: a namespace is a store inside a store, and it needed its own permissions, nesting rules and ownership rules. §6 keeps what that draft found.

## 1. Problem

A mount with `scope: perUser` maps to `memory/<store>/users/<person>/`, where `<person>` is derived from the caller: the outermost link of the workload's `act` chain (`memory::namespace_of`, `caller_sub`). Three things follow from deriving it.

1. **The only partition is "per person".** A product that wants memory per team, per customer or per project cannot say so. That is one product's model inside the control plane.
2. **A pod's memory is fixed by who started it.** Mounts are resolved at launch from the caller, so a pod cannot exist before its user is known. A warm pool per agent needs pods that start with no user and take one when claimed.
3. **Every runtime re-implements the rule.** The molecule runner is about to port `spec.memory`. If it ports the derivation, the rule exists twice.

## 2. The design in one line

Today the agent says "I use store `personal`, per user" and Daimyo picks the user's folder from who called. After this change, whoever creates the session says which stores it gets:

```json
POST /v1/orgs/personal/sessions
{ "agent": "orion", "operation": "chat", "memory": ["ada-personal", "handbook"] }
```

The store is the only concept. A product makes one store per user, team, customer or whatever it partitions by, and Daimyo attaches no meaning to which.

### 2.1 What others do

Looked up 2026-11-28 from each product's documentation. None of them derives the partition from who authenticated: the caller always names it. They differ in what the caller names.

| Product | The caller names | Isolation enforced by |
|---|---|---|
| Claude Managed Agents | Memory stores, listed on the session at create; mounted as directories | Nothing below the workspace |
| Letta | Memory blocks, attached to agents by id and shareable between them | The application |
| Amazon Bedrock AgentCore Memory | An actor id and session id; long-term records live in namespaces built from templates with custom variables (org, team) | IAM conditions on the namespace |
| Vertex AI Agent Engine Memory Bank | A scope: a free-form dictionary of up to five keys, matched exactly; defaults to the session's `user_id` | IAM conditions on the scope |
| LangGraph store | A namespace tuple, such as `(user_id, "memories")` | The application; namespaces are shared across callers by default |
| mem0 | `user_id`, `agent_id`, `app_id`, `run_id` | The application |

Two camps: attach a resource (the first two), or pass a scope key to a memory API (the rest). The scope-key products are query APIs the agent calls. Daimyo's memory, like Managed Agents', is files mounted into the workload, and a mount is an attachment of a thing. That is why this design attaches stores. A scope key is not a wrong abstraction in general; it is the wrong one for a mount.

Neither camp gives a mount or a scope an alias. Managed Agents mounts a store under a path made from its name and tells the agent the path.

## 3. Design

### 3.1 Attaching stores

Session create, task create, MCP `session_create` and the A2A create path accept `memory`: a list whose entries are a store name, or `{store, access, instructions}` when there is more to say.

```json
"memory": [
  { "store": "ada-personal", "instructions": "What is known about the person. Check it before asking them a personal fact." },
  { "store": "handbook", "access": "read" }
]
```

`instructions` is optional text, at most 4096 characters, on how to use the store in this session. The harness shows it to the agent beside the store's name and description. Managed Agents has the same field with the same limit.

`access` is `write` or `read` and defaults to the most the caller may have on the store. The list is recorded on the workload's row at create and never derived again. A pod launch, a cold resume and a molecule run all read the row. The session and task views return the list with each store's mount path.

### 3.2 The agent spec

`Agent.spec.memory` becomes the stores every session and task of the agent gets, such as a shared handbook: `[{store, access, instructions}]`. The request's list is added to it. `scope` is removed. A store's `description` says what the store holds and lives on the store. How an agent should use a store is said in the attachment's `instructions` (§3.1), by the caller or, for a store the spec lists, in the spec.

A session created with no `memory` and an agent that lists none simply has no memory. Daimyo does not check that an agent got the memory its prompt assumes; that is the caller's to get right.

An agent no longer declares which stores it may be given. That is decided by permission on the store (§3.4) and by the existing rule that a store belongs to one project and mounts only into that project's agents.

### 3.3 Where a store is mounted

`/memory/<store name>`, as today. The path now differs per user (`/memory/ada-personal`), so a prompt or skill must not hardcode one. The harness already tells the agent which stores are mounted, where, and what each is for, on every turn (`memoryBrief`) and in `DAIMYO_MEMORY`. There is no alias to give a store a fixed mount name: a prompt that needs one is the thing to fix.

### 3.4 Authorization

How it works today (`crates/daimyo-authz/baseline.cedar`): any user or service of an org may read, write, delete and dream any store (`baseline-memory-user`, `baseline-memory-service`), except that a per-user namespace is its person's alone: `baseline-memory-namespace` forbids the four actions unless the resource's `owner` is empty or equals the principal's person. `owner` is derived from the namespace. A task or session reaches only the stores in its `context.memory` and `context.memory_write` lists, which are its mounts. Creating a store is `memory::write` on it.

What changes:

- **`owner` becomes a column on the store**, set when the store is created, instead of a value read off the namespace. Empty means shared. The forbid rule is unchanged in text and keeps its meaning: a store with an owner is that person's alone.
- **Attaching** is a new action `memory::attach` on the store, with the access asked for in context. The baseline permits it wherever the caller could read (for `read`) or write (for `write`) the store, so a user attaches their own stores and shared ones and nothing else. Org policy widens it, for example to a product's service principal that fronts many users.
- **A task or session** is unchanged: its `context.memory` lists are the stores attached to it. It may pass on to an agent it calls only stores in those lists, with no more access than it holds.
- **Stores are created explicitly**, through `POST /v1/orgs/{org}/memory-stores` with a name and an optional owner, checked as `memory::write` on the new store. Attaching a name that does not exist is `404`. Nothing is created by attaching.

**Agent calls.** A called agent gets none of its caller's stores unless the caller's spec says so. An entry of `spec.calls` may carry `memory: read | write`: the callee is then given every store the caller holds, with at most that access. The model making the call never chooses. Today the callee's own spec decides whether it mounts the person's memory; passing everything on by default would hand a person's memory to every agent their assistant calls, including ones that never had it.

### 3.5 Dreams, upkeep and recall

All three find conversations through the person today. They move to the store, together.

| Question | Answer |
|---|---|
| Which conversations does a dream or an observation of a store read? | The turns of workloads that attached the store, with either access |
| Which stores does upkeep visit? | Those attached by a workload active in the last 30 days |
| Who does a dream run as? | The store's owner when it has one, `service:memory-upkeep` when it is shared (see §10) |
| What does a workload's recall search? | Conversations of workloads that share a store **that has an owner** with it, with either access. A shared store links nobody's conversations. `memory_search` returns the same |
| What does a user's own recall search, outside any workload? | The conversations that user owns, as today |

A new table `memory_attachments(org_id, store, workload_kind, workload_id, access, attached_at)` records every attachment and answers the first, second and fourth rows.

Recall must not follow shared stores. Today two people who use an agent with a shared store each recall only their own conversations. If a shared store linked conversations, each would recall the other's. A first version of this table had that mistake.

Access does not matter for any of these rows, as it does not today. Orion's coordinator mounts the personal store read-only, and its threads are among those the nightly dream reads and the person's recall finds. A rule that counted only `write` attachments would drop them.

A session that attaches two stores gives its conversation to both stores' dreams. That is the caller's explicit choice and is not prevented.

### 3.6 Store settings

A store holds only the upkeep settings it sets itself, and the server's `[memory.upkeep]` already fills the rest. So a thousand user stores do not mean a thousand copies of the settings. `search` is the one per-store flag with no default today; it gets a server default.

### 3.7 Attaching after create

Not in the first change, but the row model is chosen so it can follow: `POST /v1/sessions/{id}:attach` on a session that has run no turn, with the sidecar fetching the store into `/memory/<store>` in the running pod and adding it to its sync. That is what lets a pooled, ownerless session take a user's memory when it is claimed. The sidecar already takes turn files into a running pod (§11a.2), and renewed grants reach it over exec, so the transport exists.

### 3.8 Molecule

The runner consumes the resolved mounts the engine hands it per run and implements no rule of its own. An idle molecule session holds no instance, so attaching after create costs it nothing: the next run reads the row.

## 4. Migration

There is no compatibility period. The data is moved once and the clients change in the same release.

What exists on aether, counted 2026-11-28: one person in `personal/personal`, and 302 in `qa/memory-eval`, which is test data. Orion is the only product that creates sessions for agents with a per-user mount.

- Each `(store, users/<person>)` becomes a store named `<store>-<person>`, owned by that person. Its document rows, versions, search chunks and objects are moved to the new store. Every person name counted above is already a valid store name; the migration stops with an error on one that is not.
- The original store keeps what was in its shared namespace, with no owner.
- Every existing session and task gets the `memory_attachments` rows it would have had: for each per-user mount of its agent's revision, the migrated store of its owner or starter; for each shared mount, the store. Without this, past conversations belong to no store, and dreams and recall lose the history.
- The `namespace` column and `scope` are removed once the move is verified. Nothing derives a store from the caller afterwards, in the engine or in any runner.
- Orion passes `memory: ["personal-<user>"]` on create and creates that store when it first sees a user. Its agents' per-mount descriptions become the `instructions` it passes.

## 5. Credentials take the same shape

The same leak exists in grants: `<owner>` in an S3 grant prefix expands to `users/<owner>/` at mint. The matching change is a **vault**: a named bundle of credentials in the org's OpenBao path, created through the API and attached per session (`vaults: ["<name>"]`) under a `vault::attach` action. The sidecar still holds the secrets and the agent still never sees them. It gets its own spec.

## 6. What keying by owner would expose

Kept from the dropped draft, because it applies to any design where memory is chosen by the caller while something else is still keyed by owner. Today the owner stands in for "whose memory this is" in recall, dreams and upkeep. That only holds while a person's memory is always the one their own sessions get.

1. **Recall across memories.** A user opens a session on a team's store. Recall by owner hands it that user's private conversations, and the agent writes what it learned into the team's store. `memory_search` carries recall results, so an agent hits this without calling recall.
2. **Dreams lose their guarantee.** Today a person's dream reads only sessions that person owns. If dreams follow attachment while anything else follows the owner, the two disagree about whose conversation it was.
3. **A dream acts as a person over conversations that person does not own.**

§3.5 closes all three by keying everything on the store and running dreams as the upkeep service.

## 6a. Work this design leaves

Not flaws in the shape, but things the build has to get right.

1. **Who may read a dream's task.** `baseline-memory-agent-task` was added after one person read another's dreamer task in org `qa`. It keys on the principal the dream runs as. With dreams running as the upkeep service it is rewritten around `memory::dream` on the store, with a test that reproduces the original leak.
2. **Attaching to a running pod** (§3.7) is not built and is not part of this change. It belongs to the warm pool.

Ownership stays what it is today: a store is one person's or everyone's, and anything in between is an org policy. Group ownership is not added here because nothing needs it yet.

## 7. Not in this design

- Opaque store ids. Stores stay named per org.
- Attaching a store from another project.
- Changing how documents are versioned, merged, searched or synced.
- The warm pool itself.

## 8. Open decisions

1. Closed 2026-11-28. Stores are created explicitly (§3.4).
2. Closed 2026-11-28. Migrated stores are named `<store>-<person>`. Every per-user namespace on aether (302 in `qa/memory-eval`, 1 in `personal/personal`) already has a person that is a valid store name. The migration stops with an error on one that is not.
3. Closed 2026-11-28 on review. Agent calls pass stores on only when the caller's `spec.calls` entry says so (§3.4).
4. Closed 2026-11-28. No cap on stores per workload; `[launcher] memoryMaxMountBytes` bounds the total size.

## 9. Order of work

1. Types and CRD: the attachment list, `scope` removed.
2. Store: `owner` on `memory_stores`, `memory` on `sessions` and `tasks`, the `memory_attachments` table.
3. API: the create field on REST, MCP and A2A; the views; `memory::attach`.
4. Engine: mounts resolved from the row; `spec.calls` entries that pass stores on.
5. Dreams, upkeep and recall by store.
6. The one-time migration (§4), with Orion's change in the same release.
7. SPEC-0001 text, SDKs, `daimyoctl`.
8. Later, with the warm pool: `:attach` on a live session.

## 10. As built, 2026-11-28

What the branch does, where it differs from the text above, and what is left.

**Built and tested**

- `memory_stores.owner` and the `memory_attachments` table (migration 0070). Attachments are the only record of what a workload holds; `sessions` and `tasks` gained no column.
- `memory` on session create, task create and session import over REST, and on `session_create` and `task_create` over MCP. Each store must exist (`404` otherwise), belong to the agent's project, and pass `memory::attach` plus `memory::read` or `memory::write` for the access asked. With no access named the caller gets `write` if it may write and `read` otherwise.
- A forked session holds the stores its parent held, with the same access and instructions. The forking principal must itself be allowed to attach them, or the fork is refused.
- `scripts/memory_eval` gives each person a store of their own, `<store>-<person>`.
- **Tasks no request creates.** A schedule (`Agent.spec.schedules[]`, `Workflow` schedules for their agent steps, and the standalone `Schedule`), a trigger (`Agent.spec.triggers[]`) and a workflow's `agent` step each take `memory: [{store, access, instructions}]`, and the task they start holds those stores beside the ones the agent's spec lists. The declaration is the grant, as the agent's own list is: when the task starts, the stores are checked to exist and to belong to the project, and policy is not asked. A missing store stops the task. A standalone `Schedule` written through the API is checked then instead: its writer must be allowed to attach each store with that access. `schedules.memory` (migration 0071) holds the list.
- Stores are created only through the store API, with an optional `owner`. Mounting a store that does not exist fails the launch.
- Mounts, the sync, search, the Cedar context of a workload, and whether a pod has memory to sync are all read from what the workload holds: the spec's list plus its attachments.
- `Agent.spec.memory[].scope` is removed. A spec that says `perUser` is `Ready=False` (`MemoryMountInvalid`); a pinned revision compiled before the removal mounts nothing for that entry. `description` on a spec mount is still read, as the former name of `instructions`.
- The `user` parameter of the memory, dream and search requests is refused with `invalid-input` and a message that says to name the person's store.
- Dreams and upkeep read a store's conversations from the workloads that hold it. The transcript index wants a turn whose workload holds any store.
- The harness SDKs carry `instructions`, and the per-turn memory block names what each store holds and how to use it. `scope` is still sent to pods, always `shared`, because SDKs released before this drop a mount without it.
- The split, `POST /v1/orgs/{org}/memory-stores:split-users` with `{"apply": true}` (`daimyoctl memory split-users [--apply]`): a dry run by default, an org admin's to run (`project::delete` on the store's project), and safe to run again. It copies objects, then moves rows and records past workloads in one transaction. It leaves the old objects in place.

**Differs from the design**

- **A dream of an owned store runs as its owner**, not as the upkeep service. That keeps `baseline-memory-agent-task` as it is, so the rule that closed the `qa` leak needs no rewrite. A service's own store (an owner with a `kind:` prefix) is not dreamed, as before.
- **Recall is still keyed by the conversation's owner**, narrowed to the agents that hold a store the caller holds. It does not yet follow owned stores alone as §3.5 says. Nothing regresses while each person calls as themselves; a product that calls as one service principal for all its users must not rely on recall until this is done.
- **The namespace column is still there.** After the split every row is in the empty namespace and nothing addresses another, but the column, and the parameter that carries it through the storage calls, are not removed.

**Not built**

- Passing stores on to a called agent through `spec.calls` (§3.4). A called agent gets only what its own spec lists.
- The attached stores in the session and task views (§3.1).
- `memory` on the A2A create path.
- `memory` for a script workflow's agent calls. They hold only what the agent's spec lists.
- `daimyoctl` flags for a store's `owner` and a create's `memory`. `memory dream --user` is removed.
- The paragraphs of SPEC-0001 §11c.3 below its definition still say "namespace" and `perUser`; the definition says how to read them.
- `:attach` on a live session (§3.7).

**Orion** (branch `feat/memory-stores` of `so/orion`, not merged). It learns the user's principal from `GET /v1/me/orgs`, creates `personal-<person>` owned by that person the first time it is needed, attaches it writable to `orion` sessions and read-only to `coordinator` sessions with the instructions the chart's mount descriptions used to carry, reads dreams from that store, and drops both `scope: perUser` mounts from the chart. The name matches what the split produces from the `personal` store.

**Release order**

1. Deploy the server. Agents that still say `perUser` go `Ready=False`, and sessions pinned to old revisions run with no personal memory.
2. Run the split dry, read it, run it with `apply`.
3. Deploy Orion's change.

Steps 1 to 3 belong in one maintenance window: between 1 and 3 nobody's personal memory is mounted.
