# M4 — Workflows and Triggers Implementation Plan

> Read the M1 plan's Global constraints and Decisions; they still apply. Each task owns the paths listed.

**Goal (spec §21 M4):** workflow engine with all step types, human tasks, timers, event waits, webhooks, trigger consumer. Local gate: the §11.2 `staging-attack` workflow runs end to end from a CI webhook with a fake Siege agent (Python SDK) — attack → map(human triage → condition → file-issue) — including a human task resolved through `daimyoctl tasks resolve`, and crash-resume tests pass.

**Spec:** §6.1 (`Workflow`, `Policy`), §11, §12, §14.1 workflow/human-task routes, §16, §17.

## Decisions this plan adds

| # | Decision |
|---|---|
| W1 | `daimyo-expr` wraps `cel-interpreter`: `Expr::compile(&str) -> Result<Expr>`, `Expr::eval(&self, &Scope) -> Result<Value>`, `Expr::eval_bool`. Scope variables per §11.1 (`input`, `steps`, `item`, `index`, `iteration`, `event`). Expressions compile at controller time; compile errors are `Ready=False` conditions on the CR. Evaluation has a 10 ms budget and 1 MiB result cap. |
| W2 | Tables (migration `0005_workflows.sql`): `workflows` (mirrored CR + generation), `workflow_runs` (id, org, project, workflow, generation, input, state, output, failure, deadline, trigger, principal, act, lease cols), `workflow_steps` (workflow_run_id, step_path text e.g. `triage[3].review`, type, state, attempt, input, output, run_id/human_task_id/timer_id refs, started/ended), `human_tasks` (id, org, project, workflow_run_id, step_path, title, description, assignees text[], form jsonb, decisions text[], state open/resolved/expired/canceled, decision, values, resolved_by, expires_at), `timers` (id, org, due_at, kind, target_id, fired_at), `event_waits` (id, org, subject, filter, workflow_run_id, step_path, deadline, matched_at). |
| W3 | The workflow engine is event-driven inside PostgreSQL: a `workflow_advance` loop (LockKey-free, row locks with `FOR UPDATE SKIP LOCKED` on workflow_runs with a `needs_advance` flag) re-evaluates a run whenever a step completes; step completion sources are run terminal transitions (engine sets `needs_advance` on the parent in the same tx), human task resolution, timer firing (`LockKey::Timers` loop), event-wait matches (trigger consumer). |
| W4 | Agent steps create runs with idempotency key `workflow_run_id/step_path/attempt` (§8.2) and `trigger {kind: workflow, by: <workflow run principal>}`. Retries apply backoff `initial * 2^(attempt-1)` capped at `max`. |
| W5 | Webhook verification: `gitlabToken` compares `X-Gitlab-Token` in constant time with the secret; `hmacSha256` verifies `X-Daimyo-Signature: sha256=<hex>` over the raw body. Webhook endpoints are authenticated only by verification (no bearer). |
| W6 | Trigger consumer: per org, a durable pull consumer `triggers` on `TRIGGERS-<org>` (work queue) and a durable `state-triggers` on `RUNS-<org>`/`WORKFLOWS-<org>` state subjects; it starts runs/workflow runs with the JetStream message id as idempotency key, completes matching `event_waits`, commits, then acks. |

## Task A — `daimyo-expr` and Workflow/Policy CRDs

**Owns:** `crates/daimyo-expr/**`, `Workflow` and `Policy` CRDs in `daimyo-types::crd`, controller support in `daimyo-config` (compile and validate all CEL, mirror `Workflow` with generations, mirror `Policy` text for `AuthzSource`), migration `0005_workflows.sql` + store modules `workflows`, `workflow_runs`, `workflow_steps`, `human_tasks`, `timers`, `event_waits`.
**Tests:** CEL scope variables and errors; the §11.2 example compiles; invalid CEL → condition; store module CRUD + RLS.

## Task B — `daimyo-workflow` engine

**Owns:** `crates/daimyo-workflow/**`.
```rust
pub struct WorkflowEngine { pub fn new(deps: Arc<WorkflowDeps>) -> Self; pub async fn run(self, shutdown); }
pub struct WorkflowAdmission { pub async fn start(&self, principal, req: StartWorkflow) -> Result<WorkflowRunView, Problem>; pub async fn cancel(...); pub async fn get(...); }
pub struct HumanTasks { pub async fn list(&self, principal, q) -> Result<Page<HumanTaskView>, Problem>; pub async fn resolve(&self, principal, id, Resolution{decision, values}) -> Result<HumanTaskView, Problem>; }
```
All §11.1 step types, `timeout`, `retry`, `onFailure`, workflow `timeout`; pinned generation; crash resume reconciles started steps (§11.3); human task resolution validates form schema + decision + Cedar `humantask::resolve`; expiry → `expired`. Events `daimyo.workflow.run.v1`, `daimyo.workflow.step.v1`, `daimyo.humantask.v1` via outbox.
**Tests:** property test: random completion orders of a parallel/map graph converge to the same final state; each step type; retry/backoff; onFailure; timeout; crash between step start and commit resumes without duplicating the agent run (idempotency key); human task resolve authorization and validation.

## Task C — Triggers, webhooks, API, CLI

**Owns:** trigger consumer in `crates/daimyo-events/**` (or a `triggers` module in daimyo-workflow if it needs workflow types — prefer `daimyo-workflow::triggers`), webhook + workflow + human-task routes in `crates/daimyo-api/**`, SSE `/v1/workflow-runs/{id}/events`, server wiring, `daimyoctl workflows start|get|events|cancel` and `tasks ls|resolve`, engine hook setting `needs_advance` on terminal runs owned by workflow steps.
**Tests:** webhook verification (good/bad token, bad signature, replayed body allowed — idempotency comes from the message id); duplicate trigger delivery creates one run (§20 recovery); agent trigger with CEL filter starts a run; workflow trigger starts a workflow run; event wait completes on a matching event.

## Local M4 gate

`scripts/e2e-m4.sh`: kind; fake Siege agent (`examples/fake-siege`, operations `attack` returning two findings and `file-issue`); apply the §11.2 workflow (form ConfigMap included); POST a signed CI webhook → workflow runs; resolve one triage task `accept` and one `reject` via `daimyoctl tasks resolve`; workflow `succeeded` with exactly one `file-issue` run; kill the server mid-workflow and confirm resume.
