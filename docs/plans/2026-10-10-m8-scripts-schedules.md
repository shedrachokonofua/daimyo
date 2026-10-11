# M8 — Script Workflows

Built on `m8-script-workflows` against spec §11.5. Schedules are a separate slice.

## What shipped

- `Workflow.spec.script` (`crates/daimyo-types/src/crd.rs`): exactly one of `steps` and `script`. `script.source` is inline code or a ConfigMap key, `language` is `typescript` (default) or `python`, with `phases` and `concurrency` (default 16). The Workflow CRD was regenerated.
- A script run is an ordinary workflow run whose one graph step is the built-in `workflow-runner` job. `crates/daimyo-workflow/src/script.rs` records every `agent`, `approval` and `sleep` call as a workflow-step row through the graph engine's own insert, completion, approval and timer paths. The step path is `<phase>/<index>` (the phase is `.` at the top) or `<phase>/<caller key>`.
- Replay: a repeated report of the same call returns the stored result and starts nothing. A different call that resolves to a key already used is `invalid-input` (`script-key-reused`). A runner task that ends `lost` (its VM died) restarts the script as the next runner attempt, bounded by the run's deadline; the restarted runner replays finished calls and re-attaches to running ones, so no agent runs twice. A `failed`/`canceled`/`timed out` runner ends the run. Only the run's own runner task may report its calls (`authorize_runner` pins the principal to the runner step's task).
- Admission: `run_script` stores an ad-hoc script as a workflow and starts it; `save_script` copies a run's script onto a named workflow.
- REST: `POST /v1/orgs/{org}/projects/{project}/workflow-scripts:run` and `:save`, plus the runner's `script-calls` report and poll routes. MCP: `workflow_run_script`, `workflow_save`. CLI: `daimyoctl workflows watch`, `run`, `save`.
- `harness/workflow-runner`: the Bun image (Python interpreter included) running `sdk/typescript/daimyo-agent-sdk/src/workflow-runner.ts`, which installs the SDK globals (`agent`, `parallel`, `approval`, `sleep`, `phase`, `log`, `fail`) and seeds `Date.now` and `Math.random`. Built by `build:workflow-runner`, added to `tag-unchanged`.
- The runner's call poll carries the step path as one percent-encoded segment (`./0` travels as `.%2F0`, which axum decodes back): sent raw, the URL parser folds `/./` away and a phase path is two segments, so any call not done on its first report — every approval, every timer, any agent task still running — polled a path the route could not match and failed the run with a 404.
- Step events keep a valid NATS subject: a root-phase script path (`./0`) would leave an empty token that no stream matches, so `step_subject` carries the root phase as `_` while the event payload keeps the real step path. Graph step paths are unchanged.

## Tests

`crates/daimyo-workflow/tests/script.rs`: replay after a crash starts no second task; an approval inside a script resolves to its decision; a timer waits until it is due; a reused key is an error; a lost runner is restarted as the next attempt and its replay starts no duplicate call. `events.rs` unit tests: a root-phase path makes a valid subject token, graph paths keep their dots. `sdk/typescript/daimyo-agent-sdk/tests/workflow-runner.test.ts` (bun): the poll of a root-phase and of a phase step path each arrive as one encoded segment.

## Verification (aether, disposable install)

`scripts/e2e-aether.sh --keep --id c0ffee01 --tag 743240ef…` (server `5c7a7554…`, the lost-runner restart), runner image `4c49f620…` from `9aaf4645…` (the poll-encoding fix), org `e2ec0ffe`, through the public API and `daimyoctl`. The script workflow `m8sw-echo-twice` calls `echo.say` twice with an approval in between; the runner pod was deleted while the approval was open. Run `01M4KSBTKFMWF91YJXEJABYF6R` ended `succeeded` with `{first, second, decision}`:

- The runner task of attempt 1 ended `lost`; the engine started attempt 2 (`script/1 failed — "the runner VM died; the engine restarts the script"`, `script/2 succeeded`), which `daimyoctl workflows watch` streamed live.
- Call `./0` replayed from its stored step: its echo task (`01M4KSC54Y…`, created 20:51:49, before the kill) is the only task at key `<run>/./0/1`, and the run's `first` is that step's stored output. The restarted runner re-attached to the open approval; after `approvals resolve --decision approve` (as `user:e2e`, recorded `resolvedBy`) call `./2` ran fresh (20:52:17).
- Exactly four idempotency keys (`script/1`, `script/2`, `./0/1`, `./2/1`), one task each; exactly two `echo.say` tasks — no duplicate calls.

The first attempt at this verification found both bugs fixed above: the run failed with `script call 0 does not exist` (the unencoded poll path), and the call-step events never published (`no stream found for given subject …step../0`).

## Not done here

Schedules (§12.6) belong to the schedules slice.

## Task A — Schedules (built, audited)

Cron schedules on `Agent` and `Workflow` (§12.6), fired by one loop per install. Built through `b370c76`; the audit closed the gaps the first pass left.

- **Types.** `ScheduleSpec` and `ScheduleOverlap` on both specs (`crates/daimyo-types/src/crd.rs`). `TriggerKind::Schedule`.
- **When.** `crates/daimyo-cron` parses 5-field cron in an IANA timezone. A spring-forward gap never fires; a fall-back fires the repeated minute once, at its earlier offset. An outage fires only the newest missed slot; `Schedule::slots_in` counts the dropped ones from `next_fire_at` when the schedule has never fired.
- **Store.** Migration `0021_schedules.sql` and `crates/daimyo-store/src/schedules.rs`. The controller replaces an owner's rows on apply, keeping `paused` and `last_slot`, and recomputes `next_fire_at` only when the cron, timezone or jitter changed. Deleting the CR deletes the rows. `previous_active` matches a schedule's runs by `trigger.by` (its principal), so overlap sees every run it started, not only the one `last_run_id` points at.
- **Loop.** `crates/daimyo-workflow/src/schedule.rs`, spawned from `bins/daimyo-server/src/wiring.rs`, holds `LockKey::Schedules` (7) for one round and races it against `AdvisoryLockGuard::lost()`. A slot is claimed with `FOR UPDATE SKIP LOCKED`, recorded in `last_slot`, and the row's `next_fire_at` advances, in one transaction that commits before the run starts, so two replicas and a restart never start it twice; a crash after the record may drop the slot's run, and a dropped slot never replays. `overlap: skip` consumes the slot without a run while a run of the schedule is non-terminal. A pause that lands between the claim and the fire counts as `skipped_paused` and consumes nothing.
- **Identity.** Scheduled runs, including `:run-now`, belong to the service principal `schedule:<org>/<kind>/<owner>/<name>` and carry `trigger {kind: schedule, by: <that principal>}`.
- **Validation.** A schedule `input` that does not compile is `Ready=False` with reason `CelInvalid` (`schedules[i].input`), for agents and workflows.
- **Surfaces.** `GET /v1/orgs/{org}/schedules`, `POST .../schedules/{name}:pause|resume|run-now`. `daimyoctl schedules ls|get|pause|resume|run-now`. MCP `schedules_list`. Cedar actions `schedule::read|pause|resume|run` with baseline permits.
- **Metrics.** `daimyo_schedule_fires_total{org,kind,result}` with results `fired`, `skipped_overlap`, `skipped_paused`, `skipped_missed`, `skipped_error` — each slot the missed-slot rule drops counts once as `skipped_missed` — and `daimyo_schedule_slots_skipped_total{org}` for the same dropped slots.
- **Tests.** `crates/daimyo-workflow/tests/schedules.rs`: two loops fire one slot once, a paused schedule never fires, an outage keeps only the newest slot and counts the dropped ones, overlap skip, a resumed schedule fires the next future slot only, a `Europe/Zurich` schedule fires at local time, and a fall-back slot fires once at its earlier offset. `daimyo-cron` unit tests cover the DST edges and the never-fired count.
- **CRDs.** `deploy/helm/daimyo/crds/*.yaml` is regenerated from `daimyo-types` (one clean document per file; the split in `faa5fdd` left each file truncated).
- **Gate.** `scripts/e2e-aether.sh --m8` applies `deploy/e2e/sched-agent.yaml` (echo, `* * * * *` UTC) and checks three slots fire on time across a server kill, plus pause, run-now and resume.
## Task B — Script workflows

**Owns:** `Workflow.spec.script`, `workflow-scripts:run`/`:save` routes, MCP `workflow_run_script`/`workflow_save`, `harness/workflow-runner/**`, TS SDK `workflow` module, workflow engine integration (runner task supervision and replay), `daimyoctl workflows run-script|save|watch` (TUI: phases → calls → task events; stop/restart a call).
**Tests:** a 20-call two-phase script completes; killing the runner mid-run replays without duplicate tasks (assert task count by idempotency key); approval inside a script; sleep across a server restart; lint rejects nondeterminism; saved script reruns with new input.

**Built-in runner (no CR):** `workflow-runner` is a platform agent, not an `Agent` object. Its image is `[harness.images].workflow-runner` (`deploy/helm/daimyo/values.yaml`), mirrored into each org by `daimyo_config::ensure_runner` (`crates/daimyo-config/src/platform.rs`) before a runner task is admitted, so a script runs in any project. An `Agent` may not take the name (`ReservedAgentName`). A runner the engine cannot start fails its run with the reason instead of retrying (`refuse_runner`). Tests: `crates/daimyo-config/tests/compile.rs` (ready without attestation, reserved name, non-digest image), `crates/daimyo-engine/tests/engine_test.rs` (any project; unconfigured image), `crates/daimyo-workflow/tests/script.rs` (refused runner fails the run).

## Gate (aether)

§21 M8 acceptance via `scripts/e2e-aether.sh --m8`.
