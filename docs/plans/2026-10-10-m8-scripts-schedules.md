# M8 — Script Workflows and Schedules Implementation Plan

> Post-rename vocabulary (task, approval). Same working rules as M7.

**Spec:** §11.5 (script workflows), §12.6 (schedules), §21 M8 row.

## Decisions

| # | Decision |
|---|---|
| Z1 | Schedules are stored per Agent/Workflow schedule entry in a `schedules` table (org, owner kind/name, schedule name, cron, tz, next_fire_at, paused, last_fire_at, last_task_id). The controller mirrors CR schedules into it; the timers loop claims due rows with `FOR UPDATE SKIP LOCKED`, creates the task/workflow run with key `schedule/<kind>/<name>/<scheduledAt>`, and advances `next_fire_at` in the same transaction. Cron parsing via the `croner` crate (5-field, DST-aware with `chrono-tz`). |
| Z2 | The `workflow-runner` is a built-in Bun image (`harness/workflow-runner`) running the script with an SDK that talks only to the Daimyo API through the sidecar. Each SDK call maps to: `agent` → create task with idempotency key = call key, then follow its SSE; `humanTask` → create approval with the key; `sleep` → durable timer with the key; `phase` → step rows. The engine treats the runner as a normal task of the workflow run; if it ends `lost`/`crash`, the workflow engine restarts it (bounded retries) and replays. |
| Z3 | Determinism: the runner seeds `Math.random` and freezes `Date.now` to the workflow run's start plus elapsed durable sleeps; scripts that call other nondeterministic APIs are rejected by a lint pass at submit (no `fetch`, no `setTimeout` beyond the SDK, no dynamic import). |

## Task A — Schedules

**Owns:** types (`schedules` on Agent and Workflow specs), migration + store, config mirroring, schedule loop in the engine, API (`GET /v1/orgs/{org}/schedules`, `:pause`, `:resume`, `:run-now`), `daimyoctl schedules`, MCP `schedules_list`.
**Tests:** next-fire computation incl. DST transitions; two engines never double-fire (concurrent claim test); restart during a due window fires once; `overlap: skip`; missed-fire policy (only the most recent); run-now.

## Task B — Script workflows

**Owns:** `Workflow.spec.script`, `workflow-scripts:run`/`:save` routes, MCP `workflow_run_script`/`workflow_save`, `harness/workflow-runner/**`, TS SDK `workflow` module, workflow engine integration (runner task supervision and replay), `daimyoctl workflows run-script|save|watch` (TUI: phases → calls → task events; stop/restart a call).
**Tests:** a 20-call two-phase script completes; killing the runner mid-run replays without duplicate tasks (assert task count by idempotency key); approval inside a script; sleep across a server restart; lint rejects nondeterminism; saved script reruns with new input.

## Gate (aether)

§21 M8 acceptance via `scripts/e2e-aether.sh --m8`.
