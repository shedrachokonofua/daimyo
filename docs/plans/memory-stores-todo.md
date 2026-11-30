# Memory stores: what is left

Follow-ups to SPEC-0004 (`docs/specs/2026-11-28-memory-attachments-design.md`), written 2026-11-28. §10 of that spec says what the branch built. Nothing here is started unless it says so.

## Before the release

Released 2026-11-30; see docs/ops/upgrades.md.

- [x] Run the split dry on aether (`daimyoctl memory split-users`) and read the answer. It has only run against test data. The real data is one person in `personal/personal` and 302 in `qa/memory-eval`.
- [x] Release in one window: deploy the server, run the split with `--apply`, deploy Orion's `feat/memory-stores`. Between the first and the last step nobody's personal memory is mounted.
- [ ] Tell the molecule runner work (its Phase 4) to read mounts from what the engine hands it and to implement no `perUser` rule.

## Ownership

- [ ] **Group owners.** A store is one person's or the whole org's. A team's store has to be shared with everyone or opened by a hand-written org policy.
  - Principals already carry `groups`, and the baseline policies already test `principal in Group::"admin"`.
  - Shape: an optional `ownerGroup` on the store beside `owner`. The baseline forbid on an owned store gains one more way through: the principal is in that group.
  - Decide with it: who may create a store for a group (a member, or an admin only), and whether a group's store is dreamed as the upkeep service, as a shared one is.
- [ ] **Stores across projects.** A store mounts only into agents of its own project. An org-shared store that every project's agents can use means dropping that check at attach and at launch. SPEC-0001 refuses it today on purpose.

## Left out of the first build

- [ ] **Recall by store.** Recall is keyed by the conversation's owner, narrowed to the agents that hold a store the caller holds. A product that calls as one service principal for all its users would recall everyone's conversations together. Move it to "conversations of workloads that share an owned store with the caller" (SPEC-0004 §3.5) before any product stops calling as each user.
- [ ] **Stores for called agents.** `spec.calls` entries that pass the caller's stores on, with at most a stated access (SPEC-0004 §3.4). Today a called agent gets only what its own spec lists.
- [ ] **Attached stores in the session and task views**, with each store's mount path.
- [ ] **`memory` on the A2A create path.**
- [ ] **Stores for a script workflow's agent calls.** Schedules, triggers and `agent` steps take a `memory` list; a script workflow's calls do not yet.
- [ ] **Say so at compile time.** A schedule, trigger or step that names a store that does not exist, or one of another project, is found when its task starts. Report it as a condition on the Agent, Workflow or Schedule too.
- [ ] **`daimyoctl`**: `--owner` when creating a store, `--memory` when creating a session or a task.
- [ ] **Drop the namespace column.** After the split every row is in the empty namespace. Remove the column from `memory_documents`, `memory_versions`, `memory_chunks` and `memory_dreams`, and the parameter that carries it through the storage calls.
- [ ] **Delete the old objects.** The split leaves `memory/<store>/users/<person>/` and the old version bodies in the bucket as the way back. Remove them once the release has run for a while.
- [ ] **SPEC-0001 §11c.3.** The paragraphs below the definition still say "namespace" and `perUser`.
- [ ] **The spec's own mount limit.** `Agent.spec.memory` is capped at 8 entries; what a caller attaches is not capped. Decide whether the spec cap stays.

## With the warm pool

- [ ] **Attach to a running session** (`POST /v1/sessions/{id}:attach`, SPEC-0004 §3.7): the sidecar fetches the store into a live pod and starts syncing it. This is what lets a pooled session with no owner take a person's memory when it is claimed.
- [ ] **Vaults.** Credentials chosen per session the way stores are, replacing `<owner>` expansion in grant prefixes (SPEC-0004 §5). Needs its own spec.
