---
id: SPEC-0005
status: approved
created: 2026-12-07
updated: 2026-12-07
---

# Runtime Swarms and Addressable Sessions

Status: design approved 2026-12-07 after codebase review and validation with Metatron (autonomous pentest swarms) and Inquest (incident triage and remediation). Extends SPEC-0001 (§7.4, §11a, §12, §14, §17), SPEC-0003 (Molecule runtime), and SPEC-0004 (memory attachments).

## 1. Summary

Daimyo adds one runtime-only, project-scoped PostgreSQL resource — **`Swarm`** — and extends **`Session`** with runtime-split hot quotas and Stage 2 addressable/wakeable semantics.

- **No `kind: Swarm` CRD and no topology engine.** A `Swarm` sits beside `Session` and `Sandbox` as a dynamic runtime resource: a bounded set of swarm-owned ordinary `Session`s, an addressed append-only message log feeding `queue_completion_batch`, a minimal CAS work-item ledger (`swarm_items`), one spend ceiling, one TTL, one event stream, and one atomic `:close`.
- **Every member stays an isolated `Session`.** Each member keeps its own Kata pod or Molecule Wasm instance, zero-credential sidecar, ES256 workload JWT (augmented with signed `swarm_id` + `swarm_alias` claims), grants, `trust` boundary, `/workspace`, and context window.
- **No forced LLM coordinator root.** Headless services (`service:metatron`, `service:colony`) coordinate directly in code; swarms that want an LLM coordinator add a member (e.g., `alias: "lead"`).

## 2. Decisions (Locked)

| # | Decision | Rationale |
|---|---|---|
| D1 | Runtime resource name is **`Swarm`** (`POST /v1/orgs/{org}/projects/{project}/swarms`), with **no CRD** and **no built-in topologies**. | Matches Metatron, Inquest, Orion, and operator vocabulary without suggesting a chat UI (`Room`) or a CrewAI topology CRD. |
| D2 | Initial `members[]` are created **`cold`** by default (optional `warm: true`), with **eager synchronous validation** of agent, revision, grants, project, and trust at creation. | Unused specialists consume zero pods/quotas; misconfigurations fail fast at creation rather than mid-campaign. |
| D3 | Inside a `Swarm`, turn admission locks the single `swarms` row and reserves **`min(turn_cap, remaining)`** against `swarm.budget_usd`, clamping the turn's virtual key budget to that reservation. Reverses `background-calls §8` **inside swarms only**. | Hard campaign spend bound without a global budget lock and without tail-turn starvation when `remaining < memberTurnBudgetUsd`. |
| D4 | Partition `lock_hot_admission`, `count_hot_by_org`, and `pick_eviction_victim` **internally** by `(org_id, runtime)` (`pod` vs `molecule`), with **no Molecule fields on the `Org` CRD** (`Org.spec.quotas.concurrentSessions` continues to govern VM-backed sessions; Wasm sessions use an internal `EngineConfig` ceiling + `daimyo-molecule`'s `maxRuns`), plus optional runtime-agnostic **`maxConcurrentSessions`** on `Swarm`. | Keeps runtime details out of customer-facing K8s/REST APIs (SPEC-0003 Goal 7) while ensuring 0.39 MiB Wasm workers never evict VM pods and background swarms never starve interactive org sessions. |
| D5 | Ship a minimal, domain-agnostic CAS **`swarm_items`** ledger (`items`, never `tasks`) with cycle-checked `blockedBy[]` and optional `wakeOnUnblock`. | Prevents duplicate work and forgotten leads across Metatron, Inquest, Orion, and CLI without pulling domain schemas (CVSS, target locks, PR merges) into Daimyo. |
| D6 | **Single owner** (`service:metatron`, `user:shdrch`) owns the `Swarm` and all member `Session`s; optional **`approvers[]`** populates tool-approval `assignees`. **No `attached` mode**, **no sibling `session::use`**, **`409` on member `:rewind`/`:fork`**, and **no memory dreams** on swarm member transcripts. | Eliminates multi-owner approval leaks, dual-parent session invariants, board/context rewind divergence, and prompt-injection persistence into org memory. |

## 3. Stage 0 — Prerequisite Security & Ownership Fixes

These are live bugs independent of swarms and ship first:

1. **Strict `owner_principal` (`crates/daimyo-engine/src/session/jobs.rs:1514`):**
   - `user:<id>` (non-empty `<id>`) → `Principal::User { org, id, groups: Vec::new() }`.
   - `task:*` or `session:*` or empty/whitespace → return `Err(...)` (refuse/hold the delivery instead of fabricating a `Service` principal).
   - Otherwise → `Principal::Service { org, id }`.
   - Also reject `task:` and `session:` prefixes in `daimyo-identity` `map_external` (beside the existing `user:` rejection) so an external OIDC service can never spoof a workload `sub`.
2. **Top-of-call-chain session ownership + `parent_session` (`sessions.parent_session`):**
   - When a `Principal::Workload` creates a session, resolve `owner` to the outermost non-workload `sub` in its `act` chain (falling back to the workload's persisted owning task/session in Postgres when `act` is absent, and refusing with `422 invalid-input` if no non-workload owner exists).
   - Record the spawning session (when the caller is a session or a session's turn task) in `sessions.parent_session` (migration `0077_session_parent_session.sql`).
3. **Request-time external-agent memory guard (`crates/daimyo-engine/src/memory.rs:1594`):**
   - Every workload creation path (`admission.rs`, `session/mod.rs`, `session/import.rs`, `session/fork.rs`, and declared mounts in `admission.rs`) refuses attaching any memory store when the target compiled revision has `trust == AgentTrust::External` (`422 invalid-input`, naming `external agent may not attach memory stores`).

## 4. Stage 1A — Internal Runtime-Split Concurrency Quotas (Zero CRD/API Leak)

- Migration `0078_runtime_split_quotas.sql`:
  - `sessions.runtime text NOT NULL DEFAULT 'pod'` (backfilled `'molecule'` where `pod_handle->>'runtime' = 'molecule'`, checked `IN ('pod', 'molecule')`).
  - `tasks.runtime text NOT NULL DEFAULT 'pod'` (same constraint).
- **No `Org` CRD changes** (per SPEC-0003 Goal 7, runtime placement stays invisible in customer-facing Kubernetes resources):
  - `Org.spec.quotas.concurrentSessions` (default `5`) and `concurrentTasks` (default `10`) govern VM-backed (`pod`) workloads.
  - `EngineConfig` holds internal operator-only defaults for Wasm-backed (`molecule`) workloads (`quota_default_molecule_sessions = 64`, `quota_default_molecule_tasks = 64`), still physically bounded by `daimyo-molecule`'s `maxRuns`.
- Partition `lock_hot_admission`, `count_hot_by_org`, and `pick_eviction_victim` by `(org_id, runtime)`, and partition `tasks::count_active_by_org` by `(org_id, runtime)`.

## 5. Stage 1B — Headless `Swarm`

### 5.1 Data Model (`0079_swarms.sql`, RLS per org on every table)

- **`swarms`**:
  - `id text PRIMARY KEY` (`SwarmId`, ULID), `org_id`, `project`, `owner`, `state` (`open | closing | closed`), `ttl_s`, `expires_at`, `budget_usd double precision`, `member_turn_budget_usd double precision`, `settled_spend_usd double precision NOT NULL DEFAULT 0`, `max_hops integer NOT NULL DEFAULT 6`, `max_members integer NOT NULL DEFAULT 32`, `max_concurrent_sessions integer`, `approvers text[] NOT NULL DEFAULT '{}'`, `metadata jsonb NOT NULL DEFAULT '{}'` (≤ 8 KiB), `seq bigint NOT NULL DEFAULT 0`, `created_at`, `updated_at`, `ended_at`.
- **`swarm_events`** (append-only log + SSE source of truth):
  - `(swarm_id, seq)` primary key, `org_id`, `kind` (`swarm.state | swarm.message | swarm.member | swarm.item | swarm.approval | swarm.message_dropped | swarm.idle`), `actor` (sender alias or `"owner"` or `"engine"`), verified `author_kind` (`user | service | member | engine`) and `author_principal` (authenticated `principal.sub()` or `"engine"`, also stamped in NATS CloudEvent `data`), `payload jsonb`, `created_at`.
- **`swarm_items`** (CAS work ledger with expiring leases):
  - `id text PRIMARY KEY` (ULID), `swarm_id`, `org_id`, `title`, `description`, `status` (`open | in_progress | blocked | done | canceled`), `assignee text` (nullable member alias), `lease_expires_at timestamptz` (set automatically when entering/renewing `in_progress`, default `15m`, max `24h`, cleared on other states and automatically released back to `open` when a member is removed via `DELETE /members/{alias}`), `created_by text`, `blocked_by text[] NOT NULL DEFAULT '{}'`, `wake_on_unblock boolean NOT NULL DEFAULT true`, `result jsonb`, `metadata jsonb NOT NULL DEFAULT '{}'` (≤ 8 KiB), `version bigint NOT NULL DEFAULT 1`, `created_at`, `updated_at`.
- **Extensions on `sessions` & `tasks`**:
  - `sessions`: `swarm_id text`, `swarm_alias text`, `swarm_reply_to text`, `swarm_turn_budget_usd double precision` (unique index on `(swarm_id, swarm_alias)` where `swarm_id IS NOT NULL AND state <> 'closed'`; literal alias `"owner"` forbidden).
  - `tasks`: `swarm_id text`, `swarm_reserved_usd double precision`, `swarm_hop integer NOT NULL DEFAULT 0`.

### 5.2 REST & SSE Endpoints

| Method | Path | Contract |
|---|---|---|
| `POST` | `/v1/orgs/{org}/projects/{project}/swarms` | `Idempotency-Key`. Creates swarm + eagerly validates and inserts optional `members[]` (`cold` unless `warm: true`) in one TX. |
| `GET` | `/v1/orgs/{org}/projects/{project}/swarms` | `?state=` |
| `GET` | `/v1/swarms/{id}` | State, settled + reserved spend, members, `metadata`, `seq`. |
| `POST` | `/v1/swarms/{id}:close` | Atomic single-TX admission barrier: marks swarm + all members closing, cancels open tasks/jobs/approvals, emits closing event; async teardown reaps pods/grants. |
| `POST` | `/v1/swarms/{id}/members` | `Idempotency-Key`. `CreateSessionRequest` minus `maxLifetime` (capped to swarm remaining TTL) + `alias` (defaults to agent name, `"owner"` reserved), `turnBudgetUsd?`, `warm?`, `replyTo?`. Same-project agents only. |
| `GET` / `DELETE` | `/v1/swarms/{id}/members[/{alias}]` | List roster or close one member session. |
| `POST` / `GET` | `/v1/swarms/{id}/messages` | `Idempotency-Key` on POST: `{to: [alias…], body, files?, correlationId?, metadata?, steer?}` → `{seq, deliveries[]}` (not a `TurnDoc`). GET `?after=&from=&limit=`. |
| `POST` / `GET` / `PATCH` | `/v1/swarms/{id}/items[/{itemId}]` | CAS work ledger (`version` checked on PATCH; `409 conflict` on stale version). Rejects `blockedBy[]` cycles in TX. |
| `GET` | `/v1/swarms/{id}/events` & `/events/recent` | SSE resuming with `Last-Event-ID` on `swarm_events.seq`, including `swarm.idle`. |
| `GET` | `/v1/sessions?swarm=` & `/v1/approvals?swarm=` | Query filters on existing routes. |

### 5.3 Message Routing, Hop Accounting & Quiescence

- **Addressing modes:**
  - `to: ["auth", "verifier"]` → enqueues one `swarm_message` delivery per target alias through `queue_completion_batch` (warm-on-cold + batching ≤ 32 per turn). Content wrapped with untrusted XML header; `steer` defaults to `false` (only owner may set `steer: true`).
  - `to: []` → logged to `swarm_events`, wakes nobody; readable via `swarm_read`.
  - `to: ["owner"]` → emitted on `swarm_events` SSE only, for Metatron/Colony/Orion.
- **Causal hop accounting (all wake vectors):**
  - Owner `POST /v1/swarms/{id}/messages` or `POST/PATCH /v1/swarms/{id}/items` resets `hop = 0`.
  - When `queue_completion_batch` coalesces deliveries into one turn, the turn records `tasks.swarm_hop = max(incoming.hops)`.
  - Every agent-originated wake (`swarm_post`, `swarm_items` assign/unblock wake, and external member `replyTo` auto-post) stamps `next_hop = turn.swarm_hop + 1`.
  - When `next_hop > swarm.max_hops` (default `6`), the message/change is still logged, delivery is skipped, and `swarm.message_dropped` is recorded.
- **Unblock wake:** when an item transitions to `done` and every id in another open item's `blocked_by` is now `done`, if that item has an `assignee` and `wake_on_unblock == true`, enqueue a `swarm_item` delivery with `hop = completing_turn.hop + 1`.
- **External members:** `baseline-external-own-task` stays untouched. When an external member's turn finishes, the engine auto-posts its output to `replyTo` (default `"owner"`), wrapped untrusted, incrementing `hop`.
- **Quiescence (`swarm.idle`):** checked after every turn settlement, delivery refusal, approval resolution, member removal, or item completion; emits `swarm.idle` when active turns = 0, pending/claimed deliveries = 0, open approvals = 0, and non-expired `in_progress` items = 0.
- **Expiring leases on `swarm_items`:** while `status == in_progress` and `lease_expires_at > now()`, only the current `assignee` or `"owner"` may mutate the item (`409 conflict` otherwise). Once `lease_expires_at <= now()`, any member may reclaim it via CAS `PATCH` (`version` still prevents concurrent double-claims) and `is_quiescent` ignores expired leases. Removing a member releases its `in_progress` items back to `open` (`assignee = null, lease_expires_at = null`) and emits `swarm.item` (`lease_released`).
- **Cold-born members & `maxConcurrentSessions`:** `supervise.rs` handles waking a `Cold` session with `workspace_ref = None` (skipping workspace download, launching fresh `/workspace`). When waking a member would exceed `swarm.max_concurrent_sessions` (applied per runtime class so heavy VM members queue without starving other org sessions), `queue_completion_batch` defers the delivery using the existing quota-deferral backoff without evicting other org pods.

### 5.4 Cedar, Identity & Built-in Tools

- **Cedar (`schema.cedarschema`, `baseline.cedar`):**
  - `entity Swarm in [Project] = { "name": String, "org": String, "project": String, "owner": String, "state": String };`
  - `Task` gains `"swarm"?: String`, `"swarm_alias"?: String`.
  - Actions: `swarm::create`, `swarm::read`, `swarm::post`, `swarm::manage`, `swarm::close`.
  - `baseline-default-swarm-owner` permits owner (`resource.owner == principal.sub`) all swarm actions.
  - `baseline-swarm-member` permits `Task` `swarm::read` and `swarm::post` (covering messages + items + member list) only when `principal has swarm && principal.swarm == resource.name`.
  - Member tool `ask` approvals copy `swarm.approvers` (if non-empty) into `approvals.assignees` so human approvers resolve directly under `baseline-approval-assignee`.
- **Workload JWT & Grants:**
  - `TaskTokenClaims` carries optional `swarm_id` and `swarm_alias`, cryptographically signed by the org's ES256 issuer for downstream MCP verification.
  - `GrantsFile` carries optional `swarm: { id, alias }` so `daimyo-sidecar` and `daimyo-molecule` expose `swarm_post`, `swarm_read`, `swarm_members`, `swarm_item_create`, `swarm_item_update`, `swarm_item_list` (filtered summaries, newest first, paged), `swarm_item_get` (one item in full) on the built-in `daimyo` MCP server **only** for swarm member sessions.
- **Control-plane `/mcp`:** `swarm_create`, `swarm_get`, `swarm_post`, `swarm_read`, `swarm_items`, `swarm_close`.

### 5.5 Spend Ceiling

At turn admission for any task with `swarm_id IS NOT NULL`:
1. Lock the `swarms` row (`SELECT ... FOR UPDATE`).
2. Refuse with `409 conflict` if `state != 'open'` or `now() >= expires_at`.
3. Compute `remaining = swarm.budget_usd - swarm.settled_spend_usd - sum(tasks.swarm_reserved_usd WHERE swarm_id = $1 AND state IN ('pending','admitted','starting','running','canceling'))`.
4. Effective reservation = `min(turn_cap, remaining)`. If `effective < MIN_SWARM_TURN_USD` (`0.01`), refuse with `402 / budget-exceeded` (`swarm_budget_exhausted`).
5. Record `tasks.swarm_reserved_usd = effective` and clamp the turn's LiteLLM virtual key `budgetUsd` to `effective`.
6. On terminal task settlement, atomically add settled spend to `swarms.settled_spend_usd` (and the nonterminal reservation automatically drops out).

## 6. Stage 2 — Addressable Sessions, Workflow Integration & Durable Alarms (Implemented)

- **Keyed Sessions & Keyed Swarms (`0080_keyed_sessions_and_alarms.sql`):**
  - Optional `key` (`sessions.session_key`, `swarms.swarm_key`) and `onClosed` (`recreate` default | `drop` | `reject`) on `POST /v1/orgs/{org}/projects/{project}/agents/{agent}/sessions` and `POST /v1/orgs/{org}/projects/{project}/swarms`, plus MCP `session_create` / `swarm_create`.
  - Unique active key scoped to `(org_id, project, agent, owner, session_key)` for sessions and `(org_id, project, owner, swarm_key)` for swarms (`WHERE state <> 'closed'`), serialized by transaction-scoped advisory locks (`sessions::lock_key_scope`, `swarms::lock_key_scope`).
  - `?key=` filter on `GET /v1/sessions` and `GET /v1/orgs/{org}/projects/{project}/swarms`, plus `?state=open` (`hot | cold`) on `GET /v1/sessions` and MCP `sessions_list`.
- **Workflow `AgentStep.session` & Converging Multi-Trigger Routing:**
  - `SessionTargetSpec` (`{ key: <CEL>, onMissing?: create|drop, onClosed?: recreate|drop|reject, idleTtl?, maxLifetime? }`) supported on both `WorkflowStep::Agent` (`agent.session`) and `AgentSpec.triggers[].session`.
  - `SwarmTriggerTarget` (`{ id?: <CEL>, key?: <CEL>, to: [alias…] }`) supported on `AgentSpec.triggers[].swarm`.
  - Converging deterministic owners: separate triggers targeting the same keyed session normalize owner to `trigger:{project}/{agent}` (for `AgentSpec.triggers`) or `workflow:{project}/{workflow}` (for trigger-started `Workflow` runs) so firing, resolved, and follow-up events share the same session while `onMissing: drop` / `onClosed: drop` burn zero LLM tokens.
  - Added `swarm-triggers-{org}` JetStream consumer (`daimyo.{org}.swarms.>`) on `TASKS-<org>` so triggers can match swarm events and filter on verified `event.data.authorKind == "user"`.
- **Durable `session_alarm` Timers (`timers.kind = 'session_alarm'`):**
  - REST routes: `POST /v1/sessions/{id}/alarms`, `GET /v1/sessions/{id}/alarms`, `DELETE /v1/sessions/{id}/alarms/{alarm_id}` (callable by session owner or the session's own non-external workload token; 5s..=30d; max 32 open alarms per session; automatically canceled on session close).
  - Built-in workload MCP tools `session_alarm_set`, `session_alarm_list`, `session_alarm_cancel` wired into both `daimyo-sidecar` (`/daimyo/mcp`) and `daimyo-molecule` (`mcp__daimyo__session_alarm_*`) when `grants.sessionAlarms == true` (non-external session workloads only).
  - `WorkflowEngine::fire_due_timers` enqueues `JobKind::SessionAlarm` onto `session_job_deliveries` wrapped in `<session_alarm ...>` XML and wakes cold/hot sessions; `wake_cold` and `supervise.rs` now deliver non-native engine wakes (`SwarmMessage`, `SwarmItem`, `SessionAlarm`) even when native `backgroundJobs` is not opted in.

## 7. Stage 3 — Bounded Workflow Swarm Step & `daimyoctl` CLI (Implemented)

- **Workflow `StepKind::Swarm` (`0081_workflow_step_swarm.sql`):**
  - Declarative `swarm` step on `WorkflowSpec.steps[]` (`SwarmStep`, `SwarmStepMember`) combining deterministic workflow CEL/approval gates with dynamic parallel specialist swarms.
  - Supports optional CEL `key` + `onMissing` (`create` | `drop`, allowing empty `members[]` when dropping missing swarms) + `onClosed` (`recreate` | `drop` | `reject`), `ttl`, `budgetUsd`, `memberTurnBudgetUsd`, `maxHops`, `maxMembers`, `maxConcurrentSessions`, `approvers`, initial `members[]` (including spec-declared `memory[]` mounts via `resolve_declared`), kickoff recipients `to[]`, CEL `prompt`, and `closeOnComplete` (defaults to `true` for ephemeral swarms, `false` for keyed swarms).
  - CEL key helpers in `daimyo-expr`: `sha256(string)` (lowercase 64-char hex digest) and `slug(string)` (lowercase ASCII `[a-z0-9-]`, max 96 chars) so arbitrary webhook strings (like Grafana `groupKey`s containing spaces/braces) can construct valid session/swarm/trigger keys directly.
  - Tracked via indexed `workflow_steps.swarm_id`; `TriggerConsumer` (`swarm-triggers-{org}`) wakes waiting workflow runs immediately on `swarm.idle` or `swarm.state == closed`, backed by periodic `reconcile_terminal_tasks` crash-recovery scanning.
  - Step output exposes `{ swarmId, state, ownerMessages, lastOwnerMessage, items, settledSpendUsd }` (collecting `to: ["owner"]` messages strictly after `kickoffSeq` so keyed swarms isolate each kickoff's replies).
  - Ephemeral swarms (`closeOnComplete: true`) auto-close cleanly post-commit on completion, step timeout, or workflow cancellation; keyed swarms stay open for follow-up runs/triggers.
- **`daimyoctl` CLI Support:**
  - `daimyoctl swarms` (alias `swarm`): `create` (with `--file`, `--key`, `--on-closed`, `--member <agent>.<op>[:<alias>][:warm]`, budget/TTL/cap flags), `ls`, `get`, `close`, `members`, `add-member`, `remove-member`, `post`, `messages`, `items`, `item-create`, `item-update`, and `events [--follow]`.
  - `daimyoctl sessions`: added `create` (`--key`, `--on-closed`, `--message`), `--key` and `--state open` on `ls`, `alarms { ls, set, cancel }`, and `--key` / `--on-closed` on `daimyoctl chat`.
- **Remaining Deferred Follow-Ups:** `workflow_run` background `JobKind`, swarm `:pause`/`:resume`, Orion swarm UI, and no-dream scratch `MemoryStore` once SPEC-0004 §10 lands.
