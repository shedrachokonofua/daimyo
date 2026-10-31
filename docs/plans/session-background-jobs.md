# Session Background Jobs Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use executing-plans to implement this plan task-by-task. The integration owner runs checks after the shared edits settle.

**Goal:** Let native subagents, finite background commands and named services continue between replies in omp, Claude and Molecule sessions, with live inspection, independent cancellation and admitted completion delivery in Orion.

**Architecture:** PostgreSQL owns session job/delivery state and the engine remains the sole parent-turn scheduler. Native runtime adapters own execution, output and stop; they retain jobs when the parent reply ends, report lifecycle through the session workload token, and accept completion delivery only inside an admitted turn. Molecule jobs are held by the session-scoped runner, outside the per-turn Wasmtime store.

**Tech Stack:** Rust/Tokio/sqlx/axum, TypeScript/Bun, Svelte 5, omp 18.13.0, Claude Code 2.1.123/SDK 0.2.123, Molecule/Wasmtime/WIT.

**Spec:** `docs/specs/2026-10-06-daimyo-v1-design.md` section 11a.9; Orion `docs/queue-and-native-subagents-design.md` background work extension. User approved implementation and explicitly added Molecule on 2026-10-26.

## Global Constraints

- Reuse existing isolated Daimyo `native-subagents` and Orion `dev/revamp` worktrees; preserve prior edits. Molecule starts clean at b5e6dbd.
- Do not commit, push, deploy or change cluster configuration without user instruction. Local runtime verification is required.
- No tests/build/lint/formatters while sibling agents edit. Run integrated verification once afterward; targeted regression-first probes may precede shared edits only under the integration owner's control.
- Parent reply completion and ordinary foreground interruption preserve registered background jobs. Session close/expiry terminates them.
- No parent model work before engine admission. No browser-side scheduler or synthetic human input.
- Keep current Show work UI; add session-level counts and per-job output/stop without retaining alternative prototype surfaces as permanent designs.
- A runtime capability is true only when implemented and exercised, never inferred from harness name.

## Shared Wire Contract

All JSON uses camelCase. Define Rust structs in `daimyo-types/src/jobs.rs` and matching TypeScript types in `src/background-jobs.ts`. IDs are opaque strings; timestamps are RFC3339 strings.

```typescript
export type JobKind = 'subagent' | 'command';
export type JobState = 'running' | 'stopping' | 'succeeded' | 'failed' | 'canceled' | 'lost';
export interface BackgroundJob {
  id: string; session: string; generation: string; nativeId: string; revision: number;
  kind: JobKind; mode?: 'service'; originTask: string; originTurn: number;
  parentToolCallId: string; parentJobId?: string; label: string; state: JobState;
  createdAt: string; startedAt?: string; endedAt?: string;
  command?: string; cwd?: string; exitCode?: number; summary?: string;
  result?: unknown; outputCursor?: number; deliveryError?: string;
  outputSnapshot?: { baseCursor: number; text: string; eof: boolean };
}
export interface JobReport {
  generation: string; eventId: string; job: BackgroundJob; consumedBy?: string;
}
export interface JobDelivery { id: string; job: BackgroundJob; }
export interface JobOutput {
  text: string; cursor: number; nextCursor: number; eof: boolean;
  gap?: { from: number; to: number };
}
export interface SessionBackgroundContext {
  generation: string; deliveries: JobDelivery[];
}
```

Session TaskContext gains optional `session.backgroundJobs: SessionBackgroundContext`. Engine attaches this context to enabled sessions, including user turns with pending completions. Runtime generation is persisted per launch and provided as nonsecret launch env `DAIMYO_JOB_GENERATION`; workload id remains existing session identity. Completion acknowledgement is a job report with `consumedBy` equal to the admitted task id and stable delivery receipt; no result injection from a report alone.

Accepted extension: `outputSnapshot` carries a retained tail bounded to 65,536 UTF-8 bytes with absolute `baseCursor` and explicit `eof`, persisted with each report for output reads after runtime loss. Service readiness stays in the native launching-call result, not a public `ready` field. `JobReport` is unchanged and delivery state remains internal.

External engine routes:

- `POST /v1/sessions/{id}/job-events` (`JobReport`), own session workload token only; validate generation, origin and monotone lifecycle, idempotent event ID.
- `GET /v1/sessions/{id}/jobs` -> `{jobs: BackgroundJob[]}` and `GET .../jobs/{job}` -> snapshot; session read permission.
- `GET .../jobs/{job}/output?cursor=&limit=` -> JobOutput, 64 KiB maximum; session read permission.
- `POST .../jobs/{job}:stop` -> snapshot, session use permission; 202 while stopping, 200 terminal.
- Durable event `daimyo.session.job.v1` data is the snapshot. Session view adds `backgroundJobs: {supported:boolean,kinds:JobKind[]}` and `jobCounts: {subagent:number,command:number}`.

Authenticated engine-to-runtime controls use the existing live A2A capability URL with method `daimyo/jobs` (JSON-RPC) and parameters `{action:'list'|'output'|'stop', generation, jobId?, cursor?, limit?, requestId?}`. List returns `{jobs:BackgroundJob[]}`, output returns JobOutput, stop returns the native snapshot. Implement these in SDK Agent request dispatch and Molecule runner A2A dispatch; do not create a model turn for control. The engine uses existing A2aClient transport and propagates its authorization/capability rather than opening an unauthenticated port. Native list includes all live generation jobs for adoption.

Internal runtime job observer posts through `http://127.0.0.1:15003/v1/sessions/{id}/job-events` for CLI harnesses; Molecule uses its existing workload API client/token. A completion is retained until acknowledged in an admitted context. Native adapter public interface is `list`, `output`, `stop`, `deliver(deliveries, taskId)` plus an event observer; concrete runtime-specific wire remains private.

## Task 1: Durable Contract, Storage And Configuration

Files: new `crates/daimyo-types/src/jobs.rs`; modify type module exports, `task.rs`, `contract.rs`, `crd.rs`, config compiler, API DTO/OpenAPI, store module exports; new forward migration and `crates/daimyo-store/src/session_jobs.rs`.

- [ ] Add wire structs/enums from Shared Wire Contract, `TriggerKind::Job`, session background context and session history provenance.
- [ ] Add Agent sessions `backgroundJobs` false by default and positive finite `budgetUsd` required when enabled; compile into harness config. Reject unsupported adapter capabilities explicitly.
- [ ] Persist job rows, report idempotency IDs, delivery claim/receipt and runtime generation with org RLS. Lock session before jobs for registration/cooling/close races. Terminal snapshots may enrich output but cannot restart execution.
- [ ] Add store methods for monotone report upsert, list/get, busy state, stop intent, completion claim/acknowledgement/suppression and lost-generation reconciliation.
- [ ] Regression scenarios: duplicate report, stale generation, terminal reversal, completion/stop race, cross-org access, claim/redelivery.

## Task 2: Engine Admission, Routes, Lifetime And Accounting

Files: engine `session/{mod,supervise,transcript,fork,rewind}.rs`, new session jobs module, store session/ledger queries, API session/job routes, sidecar origin-aware policy/audit context, broker grants, archive readers.

- [ ] Expose routes and A2A runtime control bridge with existing session authorization; register OpenAPI.
- [ ] Generate/fence runtime generation at launch and attach admitted background context. Register jobs only from active task or registered parent job origin.
- [ ] Dispatch human turns before unclaimed completion batches, append stable `job` origin and job IDs; never admit arbitrary reporter-supplied input. Queue native follow-up only after owner permission/budget/quota checks. Attach pending completions to human context rather than duplicate replies.
- [ ] Reconcile controls/inventory on adoption. Keep busy sessions from cooling/eviction; close/expiry stops jobs and suppresses wakes; confirmed runtime loss yields lost jobs. Fork does not clone live jobs; rewind suppresses dropped-origin pending deliveries; incompatible rotation conflicts while jobs live.
- [ ] Move enabled-session shared-key spend to one authoritative session ledger scope, preserve standalone/task accounting, enforce session cap across grant renewal and no-active-turn periods. Existing aggregation must not double bill.
- [ ] Propagate launching job context for policy/approval/audit after origin reply ends; do not attach it to later active human turn.
- [ ] Smoke with local DB/services and actual reporting/runtime controls, including queue/wake races and expiry.

## Task 3: SDK Session-Lifetime Jobs And Native CLI Adapters

Files: SDK `src/{agent,context,background-jobs}.ts`, `src/harness/{runner,session-process,session-protocol,omp-session,claude-session,drivers,permission-extension}.ts`; reproducible pinned omp integration files under `harness/omp/`; image build and tests.

- [ ] Route native lifecycle frames without an active turn; persist bounded report spool and delivery receipts under harness workspace. Add job controls to Agent A2A dispatch.
- [ ] omp: apply a reproducible narrowly scoped pinned runtime patch/integration for generic command and service inventory/output/cancel, manual completion delivery and foreground-only abort; include both shipped dist/source execution paths as applicable. Confirm package version/patch anchors and fail build on mismatch. Not a temporary /tmp edit.
- [ ] End reply on awaitingAsyncWork only after report registration flush; retain retry scheduling within reply. Do not cancel session jobs on normal parent end/interrupt. Deliver persisted completions exactly once within engine-supplied task context.
- [ ] Claude: use pinned task lifecycle and stop_task control. Establish native idle gating/interrupt preservation through actual executable semantics; implement required pre-model gate at runtime/provider admission seam rather than pretending stdout buffering is sufficient. Never claim unsupported parity.
- [ ] Tool permissions and job controls preserve declared group denial; internal URL control does not require granting arbitrary write access.
- [ ] Real CLI probe: delayed command plus subagent, reply ends, second human reply completes, retained output and result delivery, independent stop and interrupt during wait.

## Task 4: Molecule Native Job Ownership

Files: Molecule `wit/agent.wit`, process WIT as needed, `crates/molecule/{tools,task,bash,react,control}.rs`, `crates/molecule-host/{hooks,run,linker,process,spawn}.rs`; Daimyo `bins/daimyo-molecule/src/{run,bindings,api,harness}.rs`; pinned dependency/component build path.

- [ ] Extend native WIT/tool contract for asynchronous whole Bash/task execution, wait and retained session job handles. Session-owned work must not be terminated by guest resource drops at reply end.
- [ ] Add host job hook/registry held outside turn store. Background agent/command futures use session grants/deadline/workspace, retain origin/policy and expose output/stop; foreground cancel token is distinct from session/job cancellation.
- [ ] Implement observer/control/delivery in daemon Run; keep jobs across per-turn Wasmtime stores. Map child lifecycle as job events, not parent assistant text.
- [ ] Build matching molecule-agent component and pin consistent host/component sources; no stale WIT binary or machine-local dependency as final shipping path.
- [ ] Real Wasmtime probe covers command/subagent across two parent turns, output, wait interruption and one-of-two cancellation.

## Task 5: Orion Session Background Surface

Files: thread types/transcript/client, server Daimyo client and thread service, new job API proxy routes, `ThreadView.svelte`, existing native subagent component/workspace panel/composer, thread-list/project reporting persistence.

- [ ] Fold durable job snapshots independently of foreground turn termination and update original rows by job identity/origin.
- [ ] Show running agent/command counts above composer, allow fresh Send when foreground idle, retain current queue and explicit interruption behavior while reply active.
- [ ] Add per-job Stop and bounded cursor output through authorized Orion server routes; show stopping/exit/nonzero/gap/lost states without fabricated success.
- [ ] Render engine job-origin turns as completion notices with no user bubble and no browser scheduling; avoid duplicate coordinator reporting.
- [ ] Chromium smoke desktop and 390px: two jobs, second message while running, output, independent stop, reconnect/thread switch, completion, wait interruption.

## Verification And Delivery

- [ ] After shared edits settle, run focused Rust/SDK checks and behavioral regressions, then real end-to-end native runtime and engine smoke. Existing failures from history are not rerun merely to reconfirm them.
- [ ] Review security-sensitive origin, generation, permission, spend and completion-idempotency paths. Fix findings before delivery.
- [ ] Update affected docs/changelog with observed evidence, remove probe scripts, and report only exercised behavior and exact unavailable prerequisites.

### Observed Integration Checks (2026-10-27, Coder)

- Final storage wire contract: 16 session-job database regressions pass on an isolated local PostgreSQL instance.
- Origin-aware approvals: the later-human-turn origin regression passes, including rejection of a new approval after session close.
- Actual sidecar HTTP: absent background identity uses the foreground policy; null, empty, partial and whitespace-containing identities return 400, and a valid identity preserves explicit Bash denial. MCP rejects malformed/repeated background headers without an upstream call and strips the valid internal header before forwarding.
- Generated OpenAPI: the actual export includes `BackgroundJob.outputSnapshot`, its absolute `baseCursor`, and cursor-output `gap` fields.
- Shared accounting smoke: two admitted turns and subsequent idle spend produce one session total of USD 1.75, zero turn ledger rows and the same org aggregate. This uses a deterministic provider-total adapter, not live provider billing.
- Orion Chromium: two background-job scenarios pass on each of desktop-light and small-mobile-light, including durable delivery refusal without a synthetic completion reply. These use lifecycle fixtures, not native execution.
- Real engine + PostgreSQL + SDK + pinned patched omp: a command and native subagent survive two human turns, finish with the parent scheduler stopped, make no unadmitted parent model request, then both enter one successful job-origin completion turn. Command exit 7 and retained output remain available after runtime shutdown. The model endpoint is deterministic; execution and lifecycle are native.
- Concurrent session spend: a competing writer during provider reads previously left the second turn stuck admitted. Serializing settlement against the locked current reading admits it and produces the exact single session/org total without a turn bill. A retained regression covers the race.
- Exhausted-budget completion: refusal now has a legal admitted-to-failed budget transition; the delivery remains refused with no poll-driven re-queue.
- The frozen-source omp/engine smoke also proves named-service readiness without exit, independent service stop, and foreground native-wait interruption while the finite command and subagent remain live. Exactly three retained completions settle after scheduler restart; command exit 7 and retained output survive runtime shutdown.
- Final review regressions repaired: default-session async turn boundaries, control promises after CLI exit, shrinking output windows, and 32 large multibyte completions in a bounded notice. The focused SDK suite passes 61 tests / 395 assertions; TypeScript typechecking passes.
- The final native patch passes frozen installation, source/patch checksum checks and zero-fuzz application. A native transport probe verifies registration before execution, concurrent immutable job origins, foreground isolation and per-request MCP identity; a real standalone child preserves its result and inherited denial with background jobs disabled.
- The permanent engine background suite passes 21 tests, including terminal-claim cleanup, failed-start refusal, budget exhaustion, rewind suppression, retained output and exact concurrent accounting. Runtime lifecycle evidence follows; no deployment, commit or merge is implied.
- Workspace SQLx metadata regeneration and all-target checks pass on Coder. The offline API suite passes all 69 tests after documenting job-route authentication responses and cursor/limit query parameters.
- After restoring the persistent CLI line stream and cancellation-safe registration flush, the frozen-source omp/engine smoke passes again: two human replies, foreground-wait interruption preserving jobs, independent service stop, no unadmitted parent call, three delivered completions in one job-origin reply, and retained exit-7 output after shutdown. No detached registration-flush promise or blanket child-model hold remains.
- The portable pinned Molecule host and matching Wasm agent/bash components build from `.daimyo-sources/molecule`; the daemon passes 18 library tests, the host passes 43, including independent root completion and job-addressed approvals. The final all-target Rust workspace check passes.
- Real daemon + Wasmtime smoke: finite command, native child and two other commands (one named service) survive two human replies; foreground-wait cancellation preserves all four, independent stops preserve unrelated jobs, the finite command exits 7 with retained output, and four receipts name only the engine-admitted task. Exactly four parent model calls occur before explicit completion admission; no native completion wakes the parent. Model and report endpoints are deterministic, native execution is real.
- Pinned patched Claude 2.1.123 + real engine/PostgreSQL/SDK: two human turns finish while the finite command, native child and named service remain live; foreground TaskOutput interruption preserves them, service readiness is distinct from exit, and independent service stop leaves the command and child running. No parent model request occurs while completion admission is stopped. Restarting admission delivers exactly three completions in one job-origin turn; exit 7, final command bytes and child result remain available after runtime shutdown.
- Real Claude policy/timing probes: a child completes during a foreground tool without injecting an unadmitted task notification; a denied child write creates no file, and native model/MCP requests retain child identity. These are deterministic-provider native execution checks, not live-provider billing evidence.
- Final integrated SDK/harness run: 112 tests, 526 assertions, zero failures across seven files, including the pinned real-CLI suite; TypeScript checking passes. Large live/terminal output regressions preserve UTF-8 tails, exact absolute byte offsets and explicit gaps with and without an earlier read. Endpoint-free native hooks now use resolved availability rather than fetching an absent permission endpoint; declared denial stays enforced.
- Review findings are resolved. Container images were not built: buildah and podman are unavailable, and Docker cannot connect to its daemon on this Coder workspace. No production-provider, image, deployment or merge result is claimed.
