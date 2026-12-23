---
status: active
created: 2026-12-17
updated: 2026-12-18
---

# Daimyo — Feature Roadmap & Architectural Decisions

High-level roadmap for evolving Daimyo from a task/session/workflow control plane into a **durable, programmable runtime for stateful agents and Session Machine Swarms**, integrated with **Aether Postgres PG-19** (`pg_cedar`, `pg_lattice`, `pg_loro`).

## Baseline (Already Shipped)

- **Daimyo (`origin/main`):** Kata microVMs + Molecule Wasm (~0.39 MiB idle, bundling WASI P2 `everystate.wasm` TLA+ checker), zero-credential sidecar (`install-grants --expected-sha256 --wait-drain`), Cedar authz + hash-chained audit, keyed hibernating sessions with live steering/fork/rewind/alarms, runtime swarms + `board_items`, workflow machines (`onFailure`, `await`, durable signals, `supersedeThrough`, continuation), attachable Markdown `MemoryStore`s with observer + daily dreamer, SQL execution recall, REST/SSE + MCP `2026-07-28` + A2A `0.3.0`.
- **Live validation:** Metatron (`camp-3pqrkq`) and Cicada v3 (`so/daimyo!79`) running end-to-end on Daimyo workflow machines and swarm boards.
- **Aether Postgres (`aether-postgres:19.0`):** 56 extensions qualified together on PG-19, including **`pg_cedar`** (RFC 8725 JWS binding, `FORCE RLS`, cell-level disclosure, rollback-safe shmem audit/shadow flusher), **`pg_lattice`** (schemaless JSONB → typed writable `security_invoker` views, autonomous concurrent B-tree/GIN indexes, online L3 promotion/demotion), **`pg_trickle`** (incrementally maintained views), and **`pg_loro`** (native Loro 1.21.1 CRDT with per-key/per-node `40001` stale-read protection, transactional JSONB projection ordered ahead of `pg_lattice`, and RLS-mirrored `loro.journal`).

---

## Implementation status

The 44 features below describe the target architecture. **P0 (`#1–#10`), P1a (`#11–#20`), P1b (`#21–#26`), and Layered Verification (`V1–V5`)** are merged on `main` (`5e6875d9`). See the [implementation plan](plans/2026-12-17-p0-p1-build.md) and [invariant registry](invariants.md) for details.

| Phase | Landed on `main` | What remains to verify or finish |
| --- | --- | --- |
| P0 · #1–10 | [Machine kernel](../crates/daimyo-machine/src/eval.rs), [shared machine host](../crates/daimyo-engine/src/machine_host/), durable inbox, multi-op turn dispatch, compact/isolated context policies, grant narrowing, and `explain-event` diagnostics. | Live verification with real Cicada/Metatron workloads (including Risk #2: whether external CLI harnesses refresh `tools/list` on mid-session grant narrowing). |
| P1a · #11–20 | Swarm machines, polymorphic workflow/session members, reactive boards, scaled role pools, fenced leases, sandbox attachment, rolling budgets, persistent swarms, and deadlock detection ([swarms.rs](../crates/daimyo-engine/tests/swarms.rs)). | Exercise a full Cicada build and Metatron campaign under member replacement, cancellation, and lease loss; decouple compute-only `#17` sandboxes from durable workspaces in `#42`. |
| P1b · #21–26 | [Store APIs](../crates/daimyo-engine/src/stores/mod.rs), attachments, subscriptions, same-TX writes, Helm `cnpg.aether`, and live `aether-postgres:19.0` (`pg_cedar`, `pg_lattice`, `pg_loro`) tests. | Daimyo's primary reported PostgreSQL 19.0 on 2026-12-19. The `daimyo` database listed `plpgsql`, `pg_trgm` and `vector`. Verify the extension rollout separately (`pg_cedar`, `pg_lattice`, `pg_loro` including the returning-peer fix) and check the PG19 and nightly CI settings. |
| V1–V5 | [docs/invariants.md](invariants.md), zero-dep [daimyo-kernel](../crates/daimyo-kernel), 5 Stateright models in [daimyo-models](../crates/daimyo-models) (531k states, 7 defects fixed & pinned), PG17/PG-19 fault injection, and 5/5 Kani proofs in [verification/kani](../verification/kani). | Run first GitLab CI MR + nightly verification pipelines. |
| P1c–P3 · #27–44 | Existing session checkpoints, S3/PVC workspace rewinds, interrupted-tool replay guards, and pooled Molecule execution provide the base. | Finish [P1c execution history and recovery](execution-history.md), P2 `daimyo-vfs` workspaces + external runtimes + SDKs + `daimyo dev` + Pop UI (`#42–#43`, `#30–#32`), and P3 (`#33–#39`). |

## Conditions before switching something on

- **Webhooks (spec §12.4):** the receiver publishes straight to NATS. When NATS refuses the event, the sender gets a 503 and Daimyo keeps nothing, so the event is lost once the sender stops trying. No deployment has a webhook configured yet. Before the first one is, the receiver must write the event to the outbox and answer from there, like every other event Daimyo publishes.

## Locked Architectural Decisions

| # | Decision | Rationale |
|---|---|---|
| **D1** | **Session is the durable actor identity; one shared machine kernel (`daimyo-machine`) drives `Session`, `Swarm`, and `Workflow`.** | Keyed sessions already provide durable identity, hibernation, and alarms. No new `MachineInstance` or user-facing `Effect` resource—keep Daimyo's vocabulary (`Operation`, `Task`, `Turn`, `Step`, `Signal`, `Board`, `Grant`) and put a shared control-plane execution journal underneath. |
| **D2** | **Session Machine Swarms are the primary multi-agent paradigm.** | Every swarm member runs its own declarative state machine (with an optional 0-LLM Swarm Machine on top for collective phases, quorum, and membership), enabling pipelined parallelism and mid-flight steering instead of waterfall kill-and-restart. |
| **D3** | **Keep the name `Swarm Board` (`board_items`) as a built-in Swarm primitive—not a 4th store type.** | The board is a work-dispatch and liveness engine (`blocked → open → in_progress → done \| failed \| canceled`, auto-heartbeated leases, DAG cycle checks, turn-end settlement, cooperative cancel, immutable schema-validated verdicts). |
| **D4** | **Polymorphic Swarm members (`Session \| Workflow`) + workflow-backed Board items.** | Allows heterogeneous swarms (e.g., Cicada mixing Session Machines and multi-step `Workflow`s) on one Board, spend ceiling, event stream, and atomic `:close`. Board items can launch, cancel, and auto-settle bound Workflows as well as Sessions. |
| **D5** | **Three distinct, first-class Store types (`MemoryStore`, `StateStore`, `DocStore`), uniformly scoped `org \| project \| swarm \| session`.** | Avoids tagged-union bloat while sharing one PG-19 database, one attachment/non-inheritance contract (`"spawned tasks and forks inherit nothing"`), and one `pg_cedar` authorization plane. `MemoryStore` = Markdown + observer/dreamer; `StateStore` = `pg_lattice` + `pg_cedar` structured records; `DocStore` = `pg_loro` + `pg_lattice` projection + `pg_cedar` collaborative CRDT docs. |
| **D6** | **Multi-store memory hygiene & opt-in Swarm dreaming.** | Every attached store is addressed explicitly by name. Only `MemoryStore`s dream; `access: read` mounts never feed observation/dreaming. Each attachment carries an explicit `upkeep: true \| false` switch (default `false` on reads and swarms unless opted in); Swarm dreaming distills verified outcomes (settled Board verdicts / opted-in docs) and always excludes `trust: external` turns. |
| **D7** | **Capability-bound fenced `Lease`s as a general Daimyo primitive (`org \| project \| swarm` scope), built in plain Postgres SQL + `daimyo-engine` (not a custom PG extension).** | Lock-free by default for data and code (`StateStore` MVCC/CAS, `DocStore` CRDTs, `git worktree`s). Leases omit `session` scope intentionally because leases coordinate *multiple* contenders—single-session exclusivity is already turn/state serialization (and a single session can still hold an `org`/`project`/`swarm` lease bound to its turn or state). Supports `exclusive \| shared \| capacity: K`, prefix conflict, monotonic `fencing_token`, turn/state/run auto-release, auto-heartbeat, optional proxy/grant gating, 0-LLM `await`, and wait-graph deadlock detection. |
| **D8** | **Swarm-attached shared `Sandbox`es (`org \| project \| swarm \| session` scope).** | Extends existing `daimyo-sandbox` so a Swarm can own a shared integration environment VM or a per-builder `git worktree` + `sccache` build VM (paired with Molecule Wasm Session Machines) with scoped member `exec`. |
| **D9** | **Inbox-first 0-LLM evaluation + explicit busy-state (`queue \| steer \| interrupt`) and context (`carry \| compact \| isolated`) policies.** | Every message, typed signal, board event, alarm, approval, and store wake enters one durable inbox with verified `authorKind` / `trust` provenance and unified cross-vector causal hop caps. States declare which senders/signals may `steer` or `interrupt` mid-turn and whether entering a state carries, compacts, or isolates LLM context. The next `runTurn` consumes the strongest policy entered since the previous turn (`carry` < `compact` < `isolated`). |
| **D10** | **Strict monotonic state-dependent capability narrowing across both sandbox grants and `pg_cedar` JWS claims.** | States can only restrict declared grants, tools, operations, messaging targets, and DB disclosure profiles—never escalate. Never widen grants inside a tainted session context without an `isolated` context or approval boundary. Never grant agents raw underlying JSONB access behind `pg_cedar`/`pg_lattice` views. |
| **D11** | **Declarative scaled role pools (`min`, `max`, `scaleOn`, `idleRetire`) decide live worker count `N` deterministically.** | Callers post Board items to a `role` (not hardcoded member aliases). Daimyo grows up to `N = min(unblocked non-colliding Board items, role.max, swarm.maxConcurrentSessions, budget headroom, org runtime quota, optional sandbox capacity lease)` and shrinks in two stages: hibernate (`idleTtl`) → close excess (`idleRetire`). |
| **D12** | **Flat introspection, `"why didn't this event wake my machine?"` diagnostics, static validation, and deterministic testing are P0—not P2.** | Avoids UI endpoint stitching and NATS/inbox guesswork from day one. Visual UIs live in Pop/apps on top of these flat APIs. |
| **D13** | **Git stays the source of truth for code, specs, schemas, and fixtures; SDKs compile to declarative machine IR.** | Never transcribe code specs into ad-hoc `StateStore` JSON blobs—store operational records and `{ repo, branch, sha, paths }` pointers. Keep TS/Python SDKs compiling to the declarative machine IR to preserve 0-LLM Rust execution, static validation, and TLA+ formal checks. |
| **D14** | **Unified internal Execution History (`Machine Journal` + `Turn Journal` + `Effect Ledger` → `Checkpoints` & `Epochs` → one `Restoration` engine).** | Keeps physical storage separated by transactional boundary (no monolithic GateLog service, no user-facing `Effect` CRUD resource) while powering `recover`, `rewind`, `fork`, `upgrade`, `simulate`, and `replay` through one restoration mechanism. Uses event-tiered persistence (buffer streaming deltas, durable boundaries for model results and external writes, compressed turn segments + blob offload, bounded O(1) recovery cost), three independent effect dimensions (`scope × retry × reversal`), four undo verbs (`restore` / `cancel` / `compensate` / `acknowledge`), and 12 timeline/authority invariants (`INV-REWIND-1..12`). |
| **D15** | **Storage-agnostic dynamic `Workspace` via internal `crates/daimyo-vfs`; agents own durable workspaces and borrow compute.** | Separates durable files (`Workspace`, dynamic authorized mount table) from replaceable execution (`Molecule` Wasm or on-demand `Kata` Sandbox). Agents decide *what* to mount within grants/machine-state ceilings; Daimyo decides *how* to materialize it through `WorkspaceBackend` profiles (D16) and implementations (`journal`, `pvc`, `ephemeral`, and `layerfs` pending K8s/Kata/compile qualification). Git stays the repository publication protocol (D13); build caches stay disposable; no separate VFS daemon or user-facing CRD. |
| **D16** | **Portable execution.** Place model inference, the agent loop, workspace storage and command execution independently. | A session keeps its identity and history across worker changes. Tasks bind operations to eligible backends. Match execution `requirements` against `BackendProfile { features, guarantees }`. Grants and machine-state capabilities govern authority separately. See the [portable execution contract](#portable-execution-contract). |

### Target Session Anatomy

```text
Session
├── Machine       How I behave        (daimyo-machine + daimyo-kernel)
├── Grants        What I'm allowed    (daimyo-authz + daimyo-broker + sidecar)
├── Stores        What I know         (MemoryStore, StateStore, DocStore)
├── Workspace     What I'm working on (daimyo-vfs dynamic mount table)
├── Compute       What I execute with (Molecule Wasm / on-demand Kata Sandbox)
├── Budget        What I can spend    (hierarchical/rolling micro-USD limits)
└── History       What I've done      (Journal + Turn Log + Effect Ledger + Checkpoints)
```

---

## System Architecture Overview

```mermaid
flowchart TB
  subgraph Machines["Unified Machine Engine (daimyo-machine · 0-LLM transitions · Unified Inbox)"]
    SM["Session Machine<br/>multi-op · context & busy policies · narrowed grants"]
    SW["Swarm Machine<br/>collective phases · quorum · role pools · Board"]
    WF["Workflow Machine<br/>deterministic process orchestration · continuation"]
  end

  subgraph Coord["Built-in Coordination Primitives (daimyo-engine + Postgres)"]
    BD["Swarm Board (board_items)<br/>DAG · leases · retries · auto-settlement (Session | Workflow)"]
    LS["Fenced Leases (org | project | swarm)<br/>exclusive | shared | capacity:K · fencing_token · capability-bound"]
    SB["Shared Sandboxes (SandboxClass)<br/>integration envs · worktree build VMs"]
  end

  subgraph Stores["Scoped Attachable Stores (org | project | swarm | session · PG-19)"]
    ST["StateStore<br/>pg_lattice + pg_cedar (structured records)"]
    DC["DocStore<br/>pg_loro + pg_cedar (CRDT docs · 40001 stale-read)"]
    MM["MemoryStore<br/>Markdown + observer/dreamer (institutional prose)"]
  end

  SM & SW & WF --> BD & LS & SB
  SM & SW & WF --> ST & DC & MM
  BD & LS & ST & DC -. "durable events / reactive wakes" .-> Machines
```

---

## P0 — Core Runtime & Session Machines
*Self-contained on current Postgres; unblocks Session Machines immediately.*

| # | Feature | Status | Purpose |
|---|---|---|---|
| 1 | **Shared machine kernel** | `landed` | Extract a pure, host-agnostic transition, guard, and typed-data kernel (`daimyo-machine`) reusable across Session, Swarm, and Workflow hosts. |
| 2 | **Session state machines** | `landed` | Give keyed sessions persistent behavioral states enforcing D9's context and busy policies, plus turn-to-transition and board auto-settlement (including for tool-less `trust: external` agents). |
| 3 | **Multi-operation sessions** | `landed` | Allow a single session to invoke different declared `Agent` operations per turn/state (different schemas, models, reasoning effort, skills) while preserving `/workspace`, caches, and session continuity. |
| 4 | **Typed machine `data`** | `landed` | Persistent local control-plane variables, counters, schemas, and deterministic CEL assignments mutated atomically inside transitions. |
| 5 | **Unified durable event inbox** | `landed` | Route messages, typed signals, board events, alarms, approvals, store wakes, and external JetStream bridges through one interface—with verified provenance (`authorKind`, `trust`) in guards, `one \| all \| latest` / `supersedeThrough`, dead-lettering, and **bounded match/rejection evaluation traces**. |
| 6 | **Atomic transitions & control-plane journal** | `landed` | Commit state changes, `data` updates, inbox consumption, and scheduled work in one Postgres transaction with consistent tracking, retries, deduplication, and recovery across existing primitives. |
| 7 | **State-dependent capabilities** | `landed` | Monotonically narrow sidecar (`install-grants --wait-drain`) / Molecule grants, tools, messaging targets, and operations according to machine state. |
| 8 | **Zero-LLM machine execution** | `landed` | Evaluate guards, coalesce bursts, and execute deterministic steps/gates without launching agent compute. |
| 9 | **Static validation & deterministic machine tests** | `landed` | Reject unreachable states, bad CEL/schemas, and invalid grant subsets at admission; test pure machines headlessly with mock operations, simulated clocks, and concurrent event races. |
| 10 | **Flat introspection, event diagnostics & continuation** *(splittable)* | `landed` | Single-query read model (`state`, `blockedOn`, pending inbox, folded loops/retries, active work), **`explain-event` ("why didn't event X wake waiter Y?")** live/dry-run diagnostics (shippable early on existing `waitEvent`/`await`), and revision pinning / continuation rollover. |

**P0 dependencies.** Event diagnostics (#10a) can ship independently. The kernel (#1) and transactional journal (#6) support typed data and inbox processing (#4–5). Session machines (#2) build on these for multi-operation turns (#3), grant narrowing (#7) and deterministic execution (#8). Validate and inspect each step with #9 and #10b.

### Session execution contract (#2, #5, #6, #10)

- **One writer per session.** Serialize committed machine decisions. Queue ordinary messages. Deliver authorized steering to the active turn. An interrupt requests cancellation, and a late completion from that turn cannot advance its replacement.
- **Responsive reads.** Serve queries from committed state without queuing behind a running model call. Show the active turn, pending work and last committed transition so callers can distinguish progress from completion.
- **Durable dispatch.** Commit the decision and the intent to start a task, workflow or board item together. Retry delivery with the same identity. Deduplicate results against the originating visit and attempt. Never assume an external mutation succeeded or failed solely because its acknowledgement was lost.
- **Bounded execution.** Limit transitions and inbox scans per pass, then yield and resume from durable state. Test that a busy session cannot starve unrelated sessions or timers.

**P0 exit criteria:** A keyed multi-op Session Machine (e.g., Cicada `builder`) runs end-to-end across `studying` (read-only) → `implementing` (narrowed branch write, live-steerable) → `waiting_ci` (0-LLM dormant) → `diagnosing_ci` (same warm `/workspace`), survives pod/server restarts and concurrent inbox bursts cleanly, passes `explain-event` and static validation checks, and keeps all existing Metatron/Cicada workflow specs and REST/MCP `2026-07-28`/A2A `0.3.0` contracts backward-compatible.

---

## P1a — Session Machine Swarms, Boards & Leases
*Ships independently of PG-19 cutover; unlocks native Metatron swarm lifecycle and full-stack concurrent building in Cicada.*

| # | Feature | Status | Purpose |
|---|---|---|---|
| 11 | **Swarm state machines** | `landed` | Give swarms a 0-LLM collective controller and first-class `members.<alias>.state` projections (eliminating workflow↔swarm lifecycle races). |
| 12 | **Polymorphic Swarm members & Board bindings** | `landed` | Let Swarm `members` and the **Swarm Board** dispatch, heartbeat, cancel, and auto-settle both `Session`s and `Workflow`s uniformly. Correlate asynchronous results with the current board assignment so neither side must hold a worker while waiting. |
| 13 | **Reactive Swarm Boards & typed Swarm signals** | `landed` | Trigger member machines from board transitions and alias/role/topic signals under unified cross-vector causal hop caps. |
| 14 | **Collective coordination primitives** | `landed` | Support barriers, quorum, voting, collective guards, and completion conditions over member states, board items, and stores. |
| 15 | **Dynamic swarm composition & scaled role pools** | `landed` | Board-by-role dispatch with declarative role pools (`min`/`max`, `scaleOn: board`, `idleTtl` hibernate → `idleRetire` close) plus programmatic recruit, replace, and retire. |
| 16 | **Capability-bound fenced `Lease`s** | `landed` | General `org \| project \| swarm` leases (`exclusive \| shared \| capacity: K`, prefix conflict, monotonic `fencing_token`, turn/state/run auto-release, auto-heartbeat, optional proxy/grant enforcement, 0-LLM `await`). |
| 17 | **Portable sandbox execution** | `partial` | Swarm sandbox attachment and scoped member `exec` are available. A [swarm sandbox](specs/2026-12-19-swarm-sandbox-design.md) (`sandbox: {class, roles}`) gives the members of chosen roles their own confined container (`daimyo-exec`: Landlock, scoped abstract sockets) of one Kata pod per swarm, backing molecule's remote workspace; a `SandboxClass` names its `runtimeClassName` and pod-level budget. With org workspace storage, each member gets durable `/work` (#42). The server restores the last committed version at bind and fences writes at model and tool checkpoints, turn end and release. Extend `SandboxClass` placement with a `SandboxBackend` profile for Kata. Use `sandbox.exec` for interactive commands and command tasks with authorized workspace references (#42) for durable jobs. Keep shared integration environments and disposable build caches separate from durable files. Qualify paired devices in P2 (#43). |
| 18 | **Hierarchical & rolling resource governance** | `landed` | Allocate and enforce nested budgets, rolling/epoch caps, concurrency, and permissions across Swarm → Session / Workflow trees. |
| 19 | **Persistent swarms** | `landed` | Support indefinitely addressable teams with independently sleeping Molecule/cold members. |
| 20 | **Coordinated cancellation, deadlock detection & flat Swarm view** | `landed` | Safe recursive `:close` and compensating transitions, wait-graph circular-wait detection across boards/leases/approvals/members, and a single-screen Swarm read API. |
| 20a | **Native machine approvals** | `landed` | `requestApproval` action + `approvalResolved` event on session and swarm machines: the same durable approval Workflows use (one inbox, one resolve path and audit trail, no caller special-casing), delivered exactly once, cancelled when the machine stops (INV-APPROVAL-1). |

---

## P1b — Aether Postgres PG-19 Stores & Reactivity
*Wires Daimyo to the already-qualified `aether-postgres:19.0` stack (`pg_cedar`, `pg_lattice`, `pg_loro`).*

| # | Feature | Status | Purpose |
|---|---|---|---|
| 21 | **PG-19 cutover & single-source `pg_cedar` integration** | `landed` | Move Daimyo CNPG to `aether-postgres:19.0`, compile/sync org Cedar policies from `daimyo-authz` into `pg_cedar`, and mint state-attenuated RFC 8725 JWS tokens (`challenge() → bind($1)`). |
| 22 | **`StateStore` (`pg_lattice` + `pg_cedar`)** | `landed` | First-class structured operational records (`org \| project \| swarm \| session` scope) with adaptive typed views/indexes and cell-level disclosure (no raw-JSONB bypass). |
| 23 | **`DocStore` (`pg_loro` + `pg_cedar`)** | `landed` | First-class concurrent collaborative docs, plans, trees, and canvases (`org \| project \| swarm \| session` scope) with per-key/per-node `40001` stale-read protection, `fork`/`diff`/`propose_merge`, and `pg_lattice` projections. |
| 24 | **Unified store attachments & opt-in Swarm memory upkeep** | `landed` | Shared attachment and non-inheritance contract across `MemoryStore`, `StateStore`, and `DocStore`; per-attachment `upkeep: true \| false` (`read` mounts never dream) and opt-in Swarm dreaming over verified outcomes. |
| 25 | **Reactive store subscriptions** | `landed` | Route `pg_trickle`/outbox/`loro.journal` changes into the Unified Inbox, waking 0-LLM transitions that re-check authoritative state inside the transition TX. |
| 26 | **Same-TX 0-LLM store writes** | `landed` | Allow deterministic 0-LLM machine transitions to execute bounded `StateStore`/`DocStore` mutations in the **exact same Postgres transaction** as `#6`'s state/inbox commit (strictly never holding DB transactions open across LLM inference or external tool loops). |

---

## P1c — Deep Reliability, Execution History & Lifecycle

[Implemented boundaries, API examples and remaining work](execution-history.md).

| # | Feature | Status | Purpose |
|---|---|---|---|
| 40 | **Internal effect ledger** | `partial` | Append-only history of executed operations and consequences (logically distinct from the `machine_effects` dispatch outbox; no user-facing `Effect` CRUD resource). Derived from runtime primitives and explicit tool/grant contracts along three orthogonal dimensions: `scope` (`private \| shared \| external`), `retry` (`safe \| idempotent \| reconcile \| unsafe`), and `reversal` (`none \| restore \| compensate \| irreversible`), plus lifecycle `scheduled → running → completed \| failed \| uncertain \| compensated`. MCP annotations are advisory hints only; unmediated open-egress sandbox turns are tagged `unmediated_egress`. |
| 41 | **Execution checkpoints, epochs & unified restoration** | `partial` | Consistent checkpoints capturing `(epoch, turn, machineJournalSeq, machineRevision, machineSnapshot, workspaceMountManifest, inboxWatermark, effectWatermark, stateStoreVersions, docStoreVersions)` plus monotonic timeline `epoch` fencing tokens. One internal **Checkpoint Restoration Engine** drives `recover`, `rewind`, `fork`, `upgrade`, `simulate`, and `replay` with explicit verbs (`restore` owned state, `cancel` in-flight work, `compensate` supported completed ops, `acknowledge` permanent external effects) and mandatory preflight (`--dry-run`) blocking on unresolved `uncertain` effects. Adds historical `StateStore` fork/restore by watermark, compressed turn segments + blob offload for bounded O(1) recovery cost, and `INV-REWIND-1..12` (including recoverable `restoring` lifecycle `INV-REWIND-12`). |
| 27 | **Fine-grained reasoning recovery** | `partial` | Resume interrupted turns at recorded model/tool execution boundaries consuming `#40` Effect Ledger and `#41` Checkpoints (full on Molecule/Strands; checkpoint + replay-guard on external CLI harnesses). Apply event-tiered persistence: buffer streaming deltas, commit durable boundaries for completed model responses and external mutation intent/outcome, and compact completed turns into compressed segments. |
| 28 | **In-place machine versioning & migration** | `partial` | Upgrade long-lived sleeping sessions and persistent swarms safely across state-graph and schema changes, built on `#41`'s Restoration Engine — enabling the primary real workflow of **restarting or forking from checkpoint X on a new compatible revision**. |
| 29 | **Recovery & fault-injection testing** | `partial` | Continuous chaos suite verifying correctness across crashes, retries, concurrent inbox races, lease expiry, interrupted restoration (`INV-REWIND-12`), and rolling deployments. |

### Portable execution contract

Design target for #17, #18, #27 and #40–43. A builder can edit files in Molecule, start a native build through a command task, and resume on another compatible worker when the build finishes. The model provider, agent loop, workspace storage and command executor can each live in a different place.

Use one internal `BackendProfile { features, guarantees }` shape across three roles. `AgentBackend` runs operations, `SandboxBackend` runs commands and `WorkspaceBackend` materializes files. These are internal interfaces. Keep the existing launcher and sandbox adapters where they fit.

| Term | Meaning | Examples |
| --- | --- | --- |
| `features` | Functions a backend supports | Streaming, steering, command execution, snapshots, incremental sync |
| `guarantees` | Properties Daimyo can rely on for a particular configuration | Isolation, egress controls, persistence, cancellation, accounting and recovery boundary |
| `requirements` | Placement constraints for an execution, including mandatory policy limits | Needs command execution, microVM isolation and mediated egress |
| `grants` and `capabilities` | Delegated authority and the restrictions imposed by the current machine state (D10) | Read one repository, with publication disabled during review |

Check required features and guarantees on admission, dispatch and reassignment. Use trusted configuration to establish guarantees. A provider's self-report cannot raise them. Reject a missing or unknown required guarantee and report the mismatch. Check grants, state restrictions, leases and budget independently. Supporting a feature never authorizes its use.

For example, a paired device may support `exec` under a logged-in user. Even with explicit Cedar approval for that device, a build requiring microVM isolation cannot run there. Record isolation and egress separately in #40. Mark `unmediated_egress` when network access bypasses mediation.

| Existing primitive | Contract |
| --- | --- |
| Agent, operation and task | Select a compatible runtime for the operation. Check required isolation, data locality, tools and recovery support before dispatch. An incompatible placement fails explicitly. |
| Session and turn | Keep identity, pinned revision and committed progress in Daimyo. A worker may cache context. A replacement must be able to resume from the advertised recovery boundary without that cache. |
| Sandbox and command task | Use sandbox exec for interactive work and a durable command task for work that must outlive the caller. Persist the task handle before suspending. A durable wait releases active compute and retains the completion subscription. |
| Workspace | Pass authorized mount versions and artifact references. Check the current writer fence and expected base version before publishing edits. A local path alone cannot identify remote inputs. |
| Grants, leases and budgets | Bind each attempt to short-lived, scoped authority. Recheck authority on resume and before privileged dispatch. Preserve charges and reservations across retries. |
| Journal, inbox and checkpoint | Correlate progress, cancellation and results by task, epoch and attempt. Keep the logical operation ID stable across retries. Reject stale completions and reconcile uncertain external writes before retrying. |

Keep transport details inside adapters. Today's [launcher backend](../crates/daimyo-launcher/src/backend.rs) returns an A2A URL for a running agent and a durable handle for a command. The engine must be able to recover work by identity even when the original connection disappears. A pod address, permanent callback connection or particular tunnel cannot be a prerequisite for a durable result.

### Recovery acceptance tests (#27–29)

Publish a matrix for each supported harness covering three independent recovery points.

| Layer | Crash test | Expected result |
| --- | --- | --- |
| Machine | Stop the engine after a board assignment commits and before delivery is acknowledged. | The assignment remains recoverable and only one logical result settles it. |
| Turn | Stop the agent after a recorded model result or during a tool call. | Reuse durable results where supported. Surface interrupted operations with uncertain outcomes and reconcile them before any unsafe retry. |
| Workspace | Replace a sandbox after checkpointing a file and then modifying it. | Recover the promised version and report the checkpoint boundary. Never infer file durability from transcript recovery. |
| Eligibility | Remove the only microVM worker while a pending task requires microVM isolation. Leave an authorized host-user device online. | No command runs on the device. The placement diagnostic identifies the unmet isolation requirement. |
| Placement | Start a command from worker A, disconnect A, then resume on worker B with an empty cache. Deliver the completion twice and a late write from A. | B resumes against the pinned workspace with one logical result and one charge for the completed command. Reject A's stale write. Exercise this with local test backends. |

Run these tests together on a Cicada build with concurrent builders and reviewers. Kill workers mid-turn, expire a lease and restart the controller. Compare assignments, accepted results, model usage, workspace versions and budget charges with a failure-free run.

---

## P2 — Workspace Unification, Developer & Operator Experience

| # | Feature | Status | Purpose |
|---|---|---|---|
| 42 | **Dynamic versioned workspaces & lazy compute (`crates/daimyo-vfs`)** | `partial` | Internal shared workspace crate (filesystem counterpart to `daimyo-machine`; no separate daemon or user-facing CRD) with a `WorkspaceBackend` profile declaring supported features (`snapshots`, `branching`, `incremental_sync`, `lazy_reads`, `native_mounting`) over `backends/{journal, pvc, ephemeral, layerfs}` and pure mount-narrowing/fencing rules in `daimyo-kernel`. Agents dynamically compose authorized mounts (`workspace_mount/unmount/list/fork/diff/checkpoint`, `shell(..., { compute })`), edit in Molecule Wasm, and attach on-demand Kata compute to the same logical workspace while keeping build caches disposable and Git as repository publication protocol (D13, D15). Qualify LayerFS (including Postgres-backed multi-machine mode) against zero-copy S3 journals and PVCs on K8s + Kata + concurrent Rust/TS builds before adoption. **First slice landed:** session mount table (`repo \| fileset \| artifact \| scratch \| cache \| workspace`, `ro \| rw`, versions, fenced live copy) with `snapshot`, `materialize`, incremental `sync`, zero-copy `fork` and `diff` over the `journal` backend (versions are content-addressed records naming sidecar journal state chains), a local-directory materialization target behind an abstract `MaterializationTarget`, kernel rules `INV-VFS-1..6`, and `vfs_mounts`/`vfs_versions` (migration 0130). Swarm members automatically get a private journal mount at `/work` when storage is configured (0145). Molecule calls `POST /v1/swarms/{id}/sandbox/sync` at dirty checkpoints and turn end. Replacement containers reclaim a fresh epoch and restore the last successful sync including `.git` and source edits. General live mounting and MCP tools remain open. **Legacy consolidation & retirement:** unify session and sandbox filesystem access behind `daimyo-vfs`, replace manual tar-sync, agent-managed `git clone`, worktree bookkeeping, and compute-bound persistence with compatibility adapters during Cicada/Metatron migration, then retire superseded implementations. |
| 43 | **External agent runtimes and paired devices** | `planned` | Use A2A to delegate objectives to externally hosted agents. Add endpoint registration, routing, availability checks and feature negotiation. Default to `trust: external` and require explicit delegation within existing trust limits. Use Deskplane for explicitly authorized device commands through `SandboxBackend`. Local agents can call Daimyo tools over MCP without registering as A2A agents. Apply D16 to each placement. |
| 44 | **[Grant-derived egress](grant-egress.md)** | `landed` | Compile active Kata agent grants into per-agent Cilium policies in place of the org-wide task allowlist. Each SandboxClass declares independent egress. Report EgressApplied and flag unauthenticated upstreams (D-3). Kata placement supplies `mediated_egress` only under verified policy and authenticated direct access. Operator opt-in and cluster cutover required. |
| 30 | **Typed machine SDKs (TS & Python)** | `planned` | Author machines, events, operations, leases, and store bindings in TypeScript and Python compiling down to Daimyo's declarative machine IR. |
| 31 | **Lightweight local dev runtime (`daimyo dev`)** | `planned` | Single-process local execution with Molecule, mock LLMs, and simulated clocks without a full K8s deployment. |
| 32 | **Visual statechart, Swarm, Store & History inspectors (Pop UI)** | `planned` | Live statechart viewer, Swarm board/member/lease inspector, unified Execution History (`#40` Effect Ledger + `#41` Checkpoints), and live `StateStore` / collaborative `DocStore` explorer built on P0/P1's flat APIs. |

---

## P3 — Advanced Differentiation

| # | Feature | Status | Purpose |
|---|---|---|---|
| 33 | **Deterministic historical replay** | `planned` | Reconstruct and regression-test machine execution from `#40` recorded outcomes and `#41` checkpoints without re-executing external effects. |
| 34 | **Machine-aware fork & rewind** | `partial` | Full public `:fork` and `:rewind` policies across behavioral machine state, `#42` dynamic workspace mounts, and attached `StateStore`/`DocStore` watermarks over `#41`'s Restoration Engine, plus optional opt-in declarative `compensate:` hooks (freshly authorized and independently journaled). |
| 35 | **Gnomon-backed simulation** | `planned` | Explore isolated counterfactual execution histories and application data once `so/gnomon` adds PG-19 support (currently PG 16/18). |
| 36 | **Multi-agent swarm simulation** | `planned` | Test emergent interactions and convergence across multiple autonomous Session Machines over `#41` checkpoints before deploying. |
| 37 | **Formal machine verification** | `planned` | Compile declarative machines + grant-narrowing rules to bounded TLA+ (via Molecule's bundled `everystate.wasm`) to verify safety and deadlock invariants. |
| 38 | **Behavioral revision evaluation** | `planned` | Compare machine revisions, models, prompts, and swarm configurations from the same `#41` checkpoint against equivalent scenarios. |
| 39 | **Runtime performance optimization** | `planned` | Benchmark engine-only transitions, shared Molecule pool, dedicated Kata pods, attached sandboxes, and `daimyo-vfs` backends (`S3 journal` vs `PVC` vs `LayerFS`), plus GateLog-style long-session scaling at **100 / 1k / 10k / 100k turns** (storage amplification, bytes written per turn, WAL volume, cold/warm resume latency). Target sub-50 ms p99 zero-LLM wake, O(1) bounded resume cost independent of total turn count, no resident worker per dormant machine, and stateless Molecule worker correctness (warm affinity as optimization only). |

---

## Layered verification

*Every runtime invariant has one stable ID in [`docs/invariants.md`](invariants.md), with the code that keeps it and evidence per layer.* Each layer checks what the one below cannot:

| Phase | Layer | Status | Deliverable |
|---|---|---|---|
| V1 | Registry | `landed` | `docs/invariants.md`: `INV-INBOX/LEASE/BOARD/CAPS/BUDGET/AUTH/STORE-*`, statements, traceability, assumptions, bounds, trusted components, unverified boundaries |
| V2 | Kernel + proptest | `landed` | `crates/daimyo-kernel`: zero runtime dependencies, pure and Verus-shaped (bounded types, checked arithmetic, no clocks, randomness or globals). The production decisions themselves — capability narrowing, lease conflict/capacity/FIFO/wait cycles, budget arithmetic, task and board settlement machines, edge selection and transition budgets — called directly by `daimyo-machine`, `daimyo-store`, `daimyo-engine` and `daimyo-types`, with a `proptest!` suite per invariant |
| V3 | Stateright | `landed` | `crates/daimyo-models`: bounded protocol models (inbox/pump/outbox, fenced leases, board claims, budget reserve/settle, data-store grant reuse and pg_cedar revocation, workflow members across a swarm close, workflow-owned swarms across continuations and a crash, board group barriers under concurrent settlement) checked breadth-first by [Stateright](https://github.com/stateright/stateright) inside `cargo test`. The models call `daimyo-kernel` for every decision, so the checked decisions are the production ones (no spec-to-code drift, no JVM); every counterexample becomes a Rust/Postgres regression test. Landed: eight models, ~532k unique states, eight defects found, fixed and pinned (D1–D7, R4 in the registry). `everystate.wasm` stays reserved for checking user-defined machines at runtime inside Molecule (#37) |
| V4 | Postgres / PG-19 | `landed` | Multi-task concurrency and fault injection on real databases (advisory-lock races, stale fencing tokens, fail-closed pg_cedar, crash-after-commit outbox replay); proptest and the Stateright models in merge-request CI, deeper nightly exploration keeping counterexample traces |
| V5 | Verus / Kani | `landed` | Time-boxed qualification in isolated jobs against `crates/daimyo-kernel` (capability narrowing first, then lease capacity and conflicts); never blocks normal builds, which stay on pinned Rust 1.97 with one implementation. Landed: **Kani** qualified (`verification/kani`, nightly `verify:kani`, `allow_failure`) — capability narrowing (`INV-CAPS-1..3`) and lease conflicts (`INV-LEASE-3`) proved on the unmodified kernel source; lease exclusion and promotion stay with proptest and the `leases` model. **Verus** evaluated, not adopted: it proves code restated inside `verus!`, a second implementation |

Non-goal: proving the SQL. Statements are covered by integration tests against the models' transaction-level abstractions (see *Unverified boundaries*).

---

## Non-Goals

- **No provider-specific infrastructure in P1 (D16).** Use existing backends and local test doubles. External A2A and Deskplane placement are P2 work. Cloudflare deployment, tunnels, edge databases and new public compute resources remain out of scope.
- **No user-facing `Effect` resource, VFS CRD, or separate `MachineInstance` identity:** `Session`, `Swarm`, and `Workflow` remain the only actor/process identities (D1); Effect Ledger (`#40`) and `daimyo-vfs` (`#42`) are internal runtime subsystems exposed via existing `Session`/`Workspace` APIs (D14, D15).
- **No separate GateLog or VFS daemon:** Execution history and workspace management live inside Daimyo's runtime over existing Postgres/S3/PVC (and evaluated embedded/PG-backed LayerFS) rather than introducing new cluster control-plane services (D14, D15).
- **No automatic external compensation saga engine in P1c:** P1c implements `restore` (owned state), `cancel` (in-flight Daimyo work), `acknowledge` (completed external effects), and reconciliation for `uncertain` effects; optional external `compensate:` hooks stay opt-in and freshly authorized (`#34`).
- **No 4th store type for work dispatch:** `Swarm Board` stays a built-in Swarm primitive (D3).
- **No custom native Postgres extension for Leases:** Fenced leases stay in plain Postgres SQL + `daimyo-engine` (D7).
- **No arbitrary TS/Python execution inside the transition engine:** SDKs compile to declarative machine IR (D13).
- **No bespoke full web console inside `daimyo-server`:** Daimyo ships flat introspection APIs + `daimyoctl`/MCP; interactive visual UIs live in Pop/consumer apps (D12).

---

## Key Risks & Open Questions

1. **Backward compatibility during `daimyo-machine` extraction (D1):** Extracting the shared kernel from `daimyo-workflow` touches live code running Metatron and Cicada today. Gate the cutover behind golden regression tests covering existing workflow YAML specs, REST `/v1/*` OpenAPI routes, MCP `2026-07-28`, and A2A `0.3.0` before switching workflow execution onto `daimyo-machine`.
2. **Hot-pod MCP tool-list refresh under `#7` (State-dependent capabilities):** `daimyo-sidecar install-grants --wait-drain` already swaps grants atomically on Kata pods, but external CLI harnesses (`claude-code`, `omp`) may cache `tools/list` across turns—verify whether state-induced tool narrowing requires an explicit MCP `tools/list_changed` notification or harness reconnect.
3. **Single-source Cedar policy sync (`daimyo-authz` ↔ `pg_cedar`, `#21`):** Verify policy reconciliation across schema upgrades, failed activation and revocation. Compare Rust authorization decisions with Postgres row and field disclosure under the same policy revision.
4. **External `so/gnomon` PG-19 dependency (`#35`):** `so/gnomon` currently ships PG 16/18 CNPG images while `aether-postgres` is on PG-19; keep `#35` isolated in P3 until `so/gnomon` supports PG-19.

---

## Incremental Adoption Path (Metatron & Cicada)

Avoid a big-bang rewrite while shipping P0 → P1:

1. **Immediate quick win (before P0 finishes):** Ship `explain-event` diagnostics (`#10`) on existing `waitEvent` / `await` paths to eliminate NATS/bridge debugging guesswork.
2. **After P0 lands:** Upgrade Cicada `builder` to a multi-op Session Machine (warm `/workspace` + `target/` cache across CI/review/rebase + live `steer` + state-narrowed grants) and Metatron `triage` to auto-settle Board items cleanly.
3. **After P1a lands:** Move Metatron campaigns and Cicada intents onto native Swarm Machines + polymorphic Board + scaled `builder` pools + fenced `Lease`s (replacing Metatron's custom `acquire_target_lock` and Cicada's `activeChildRunIds` bookkeeping).
4. **After P1b lands:** Move Cicada's operational tables (`intents`, `mrs`, `verdicts`, `deploys`) to `StateStore` and `intent-plan` / `review-notebook` to `DocStore` (`pg_loro`), making the Cicada console a thin Pop UI over Daimyo + PG-19.
