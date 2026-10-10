# M8 — Script Workflows

Built on `m8-script-workflows` against spec §11.5. Schedules are a separate slice.

## What shipped

- `Workflow.spec.script` (`crates/daimyo-types/src/crd.rs`): exactly one of `steps` and `script`. `script.source` is inline code or a ConfigMap key, `language` is `typescript` (default) or `python`, with `phases` and `concurrency` (default 16). The Workflow CRD was regenerated.
- A script run is an ordinary workflow run whose one graph step is the built-in `workflow-runner` job. `crates/daimyo-workflow/src/script.rs` records every `agent`, `approval` and `sleep` call as a workflow-step row through the graph engine's own insert, completion, approval and timer paths. The step path is `<phase>/<index>` (the phase is `.` at the top) or `<phase>/<caller key>`.
- Replay: a repeated report of the same call returns the stored result and starts nothing. A different call that resolves to a key already used is `invalid-input` (`script-key-reused`). A runner task that ends `lost` (its VM died) restarts the script as the next runner attempt, bounded by the run's deadline; the restarted runner replays finished calls and re-attaches to running ones, so no agent runs twice. A `failed`/`canceled`/`timed out` runner ends the run. Only the run's own runner task may report its calls (`authorize_runner` pins the principal to the runner step's task).
- Admission: `run_script` stores an ad-hoc script as a workflow and starts it; `save_script` copies a run's script onto a named workflow.
- REST: `POST /v1/orgs/{org}/projects/{project}/workflow-scripts:run` and `:save`, plus the runner's `script-calls` report and poll routes. MCP: `workflow_run_script`, `workflow_save`. CLI: `daimyoctl workflows watch`, `run`, `save`.
- `harness/workflow-runner`: the Bun image (Python interpreter included) running `sdk/typescript/daimyo-agent-sdk/src/workflow-runner.ts`, which installs the SDK globals (`agent`, `parallel`, `approval`, `sleep`, `phase`, `log`, `fail`) and seeds `Date.now` and `Math.random`. Built by `build:workflow-runner`, added to `tag-unchanged`.

## Tests

`crates/daimyo-workflow/tests/script.rs`: replay after a crash starts no second task; an approval inside a script resolves to its decision; a timer waits until it is due; a reused key is an error; a lost runner is restarted as the next attempt and its replay starts no duplicate call.

## Not done here

Schedules (§12.6) belong to the schedules slice. The aether verification (echo twice with an approval between, killed mid-run, resumed without duplicate calls) follows the push.
## Task A — Schedules (built)

Cron schedules on `Agent` and `Workflow` (§12.6), fired by one loop per install.

- **Types.** `ScheduleSpec` and `ScheduleOverlap` on both specs (`crates/daimyo-types/src/crd.rs`). `TriggerKind::Schedule`.
- **When.** `crates/daimyo-cron` parses 5-field cron in an IANA timezone. A spring-forward gap never fires; a fall-back fires the repeated minute once, at its earlier offset. An outage fires only the newest missed slot.
- **Store.** Migration `0021_schedules.sql` and `crates/daimyo-store/src/schedules.rs`. The controller replaces an owner's rows on apply, keeping `paused` and `last_slot`, and recomputes `next_fire_at` only when the cron, timezone or jitter changed. Deleting the CR deletes the rows.
- **Loop.** `crates/daimyo-workflow/src/schedule.rs`, spawned from `bins/daimyo-server/src/wiring.rs`, holds `LockKey::Schedules` (7) for one round and races it against `AdvisoryLockGuard::lost()`. A slot is claimed with `FOR UPDATE SKIP LOCKED`, recorded in `last_slot`, then started with idempotency key `schedule/<kind>/<owner>/<name>/<slot>`, so two replicas and a restart fire it once. `overlap: skip` consumes the slot without a run while the previous one is non-terminal.
- **Identity.** Scheduled runs belong to the service principal `schedule:<org>/<kind>/<owner>/<name>`.
- **Surfaces.** `GET /v1/orgs/{org}/schedules`, `POST .../schedules/{name}:pause|resume|run-now`. `daimyoctl schedules ls|get|pause|resume|run-now`. MCP `schedules_list`. Cedar actions `schedule::read|pause|resume|run` with baseline permits.
- **Metrics.** `daimyo_schedule_fires_total{org,kind,result}`, `daimyo_schedule_slots_skipped_total{org}`.
- **Tests.** `crates/daimyo-workflow/tests/schedules.rs`: two loops fire one slot once, a paused schedule never fires, an outage keeps only the newest slot, overlap skip, and a `Europe/Zurich` schedule fires at local time. `daimyo-cron` unit tests cover the DST edges.
## Task B — Script workflows

**Owns:** `Workflow.spec.script`, `workflow-scripts:run`/`:save` routes, MCP `workflow_run_script`/`workflow_save`, `harness/workflow-runner/**`, TS SDK `workflow` module, workflow engine integration (runner task supervision and replay), `daimyoctl workflows run-script|save|watch` (TUI: phases → calls → task events; stop/restart a call).
**Tests:** a 20-call two-phase script completes; killing the runner mid-run replays without duplicate tasks (assert task count by idempotency key); approval inside a script; sleep across a server restart; lint rejects nondeterminism; saved script reruns with new input.

## Gate (aether)

§21 M8 acceptance via `scripts/e2e-aether.sh --m8`.
