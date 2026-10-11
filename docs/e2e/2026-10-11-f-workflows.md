# E2E campaign 2, area F: workflows, approvals, triggers, webhooks, schedules, script workflows

Tester: TestF. Date: 2026-10-11, about 05:37–06:15 UTC. Prod build: server `c3244e3` (digest `sha256:76afcc50…`, verified against the GitLab tag), chart `adab513` on the Mac checkout. Venue: prod org `qa` (`org-qa`, `qa-tasks`, project `qa`), plus a disposable install `daimyo-e2e-f2d1e5a7` (`--tag c3244e3f21bf151e2856b6db905c2dd8dedbb417`), which was created but **not used for any check** before the budget ran out, and was torn down.

Tools: REST via `daimyo-smoke` token (`/tmp/daimyo-token.sh`, re-minted per call). MCP over the public URL (`/mcp`, `X-Daimyo-Org: qa`), which now works (campaign 1's Host 403 is gone). `daimyoctl` built from `c3244e3` (image digest `sha256:7844e9bf…`), run as one-shot pods in `org-qa`. NATS publishes from a pod `f2-nats-pub` in `daimyo-system` (labels `app.kubernetes.io/name: daimyo`, `component: migrate`, `instance: daimyo`; the NetworkPolicy also needs `instance`), connecting as `org-qa`. Postgres via read-only `psql`. Prometheus.

All prod objects were named `f2-*`. Every object was deleted in cleanup (see the end).

## Summary

| Check | Result |
|---|---|
| F1 graph workflow: agent steps, CEL between steps, conditions, SSE | PASS |
| F1b harness agent step | BLOCKED (not run; budget) |
| F2a approval resolve via REST, validation, 409/404, non-assignee 403 | PASS |
| F2b approval resolve via MCP (no values → 422 with the real `note` error, D13 stays fixed) | PASS |
| F2c approval resolve via daimyoctl | PASS |
| F2d reject → else branch | PASS |
| F2e approval expiry fires its timeout branch on time | PASS |
| F3a timers (`duration`, `until`) | PASS |
| F3b waitEvent output is the event; a filter error does not block other waits | PASS |
| F4a parallel / map (maxConcurrency) / loop | PASS |
| F4a loop maxIterations failure | PASS |
| F4b retry backoff, onFailure compensation, successor reads `steps.*` after compensation | PASS |
| F4b no compensation → run fails, successor not started | PASS |
| F4b step-start CEL error fails the step fast (D4) | PASS |
| F5 run cancel cancels the step row and its task | FAIL (defect 1: child task stays `canceling`) |
| F5 second cancel → 409 terminal | PASS |
| F5 run cancel cancels open approvals | PASS |
| F6a ext triggers: filter, input, dedupe on Msg-Id and CE id, nogo / missing-field ignored, principal `trigger:<subject>` | PASS |
| F6b spoofed CE subject does not fire; bogus CE subject on the real NATS subject does fire; task-state trigger fires | PASS |
| F6c workflow trigger (`f2-trigwf`): one run per CE id, even with two Msg-Ids | PASS |
| F7 webhooks (HMAC, replay, stale timestamp) | BLOCKED (not run; budget) |
| F8a JetStream order (`WORKFLOWS-qa`) | BLOCKED (nats CLI cannot read history non-interactively; ordering checked via SSE, which is JetStream-sourced) |
| F8b SSE: full stream, `after`, `Last-Event-ID`; sequences 1..11 monotonic | PASS |
| F9 server restart mid-workflow (disposable) | BLOCKED (not run; budget) |
| Audit rows for workflow / approval / schedule actions (campaign 1 D17) | PASS |
| S-1 schedule on a workflow: cron, `input` over `scheduledAt`, `schedule:` principal, trigger `kind: schedule` | PASS |
| S-2 overlap skip / overlap allow | PASS |
| S-3 pause (slot skipped) / resume (next future slot, not the passed one) | PASS |
| S-4 run-now (also while paused; `next_fire_at` unchanged) | PASS |
| S-5 timezone and DST `next_fire_at` (Europe/Zurich) | PASS |
| S-6 daimyoctl `schedules ls/pause/resume/run-now`; MCP `schedules_list` | PASS |
| S-7 missed slots and exactly-once across an outage (disposable) | BLOCKED (not run; budget) |
| S-8 `daimyo_schedule_fires_total` / `slots_skipped` in Prometheus | BLOCKED (no `daimyo_*` series exist in Prometheus at all; see defect 9) |
| Q-1 ad-hoc TypeScript script: agent call, `log`, `key` | PASS |
| Q-2 phase / parallel / sleep / approval / keyed call in one script | PASS |
| Q-3 deterministic key collision → error | FAIL (defect 5: recorded as `agent_error`, not `invalid-input`) |
| Q-4 `fail(reason)` | FAIL (defect 5: run failure is only `workflow-runner failed`) |
| Q-5 Python scripts | FAIL (defect 4) |
| Q-6 `:save` and rerun; name collision 409; saving a non-script 422; unknown run 404 | PASS |
| Q-7 `script-calls` from a user principal refused (403); terminal run refused (409) | PASS |
| Q-8 CR script with `phases` allowlist; undeclared phase fails the run | PASS |
| Q-9 CR script with ConfigMap source | FAIL (defect 3) |
| Q-10 built-in `workflow-runner` works in project qa with no runner Agent CR | PASS |
| Q-11 cancel a running script: runner torn down, child task | PARTIAL (runner canceled in ~1 s; child echo task stuck `canceling`, defect 1) |
| Q-12 replay after a kill (disposable) | BLOCKED (not run; budget) |
| Q-13 MCP `workflow_start`, `workflow_run_script`, `workflow_run_get` | PASS |
| Q-14 daimyoctl `workflows run --source`, `watch` (follows to terminal) | PASS |
| Q-15 `workflow-runner` reserved-name check on an Agent CR | BLOCKED (invalid CR, disposable only; not run) |

## Evidence by check

### F1 graph workflow (PASS)
Workflow `f2-pipeline`: `first` echo `say` (`"word " + input.topic`), `second` echo (`steps.first.output.echo.text + " / " + string(size(...))`), `route` condition `size(steps.second.output.echo.text) > 5` → `then.long` / `else.short`.
- Run `01M4MQHBRC221YEVB3P2S5NN4S` POST `…/workflows/f2-pipeline/runs` with `Idempotency-Key f2-f1-run1` → 200 pending. Succeeded 47 s after creation. Output `{first: "word kumquat", second: "word kumquat / 12", route.long: "long"}`.
- Each echo task takes about 15 s from step start to step end (Kata cold start). Engine transitions are sub-second (`steps.second` started 0.4 s after `steps.first` ended). Campaign 1's 30 s per transition (D10) is gone.
- SSE `GET /v1/workflow-runs/<id>/events`: 11 events, sequences 1..11, ids 310..320, closed after the terminal event.
- F1b (harness step) not run.

### F2 approvals (PASS)
Workflow `f2-approve`: approval `review` (title `"Approve " + input.item`, description, assignee `user:service-account-daimyo-smoke`, form requires `note` with `minLength 1`, decisions approve/reject, timeout 2h), then `route` condition → `approved` / `rejected` timers (3 s).
- Approval documents now include `form` (D14 fixed).
- F2a, approval `01M4MQK1F5DE42S0KQBF8PJJ9B`:
  - decision `maybe` → 422 `decision "maybe" is not allowed`, `allowed: approve, reject`.
  - no values → 422 `"note" is a required property`.
  - `note: ""` → 422 `"" is shorter than 1 character`.
  - `note: 5` → 422 `5 is not of type "string"`.
  - POST without `:resolve` → 404 `approval … does not exist`. Still misleading, since the approval exists (minor, campaign 1 wording not fixed).
  - unknown id → 404.
  - `approve` with note → 200 `resolved`, `resolvedBy user:service-account-daimyo-smoke`.
  - second resolve → 409 `… is resolved, which is terminal`.
  - Extra property `zz` was accepted and stored in `values` (JSON Schema default; observation, not a defect).
- F2b MCP `approval_resolve` (approval `01M4MQK1XF83…`): no values → isError 422 with the real `note` message (D13 fixed); bad decision → 422; approve with note → resolved; run succeeded.
- F2c daimyoctl `approvals resolve … --values '{}'` → 422 with the `note` error; with note → resolved. (The wrapper printed exit 0 because of a pipe in my helper. The CLI itself reported the error.)
- F2d reject (`01M4MQK2RN3FJH74D9H0SWYE6Y`) → run succeeded through `route.rejected`.
- All four approval runs succeeded. Approval `route` timers fired.
- F2e, workflow `f2-expire` (approval assigned to `user:nobody-f2`, step timeout 45 s, `onFailure` timer 3 s, then `after` echo reading `steps.review.state`). Run `01M4MQQ5AHXTKFCEAYVFPR5H2Y`: approval step started 05:42:07.505, failed `expired` at 05:42:52.692 (0.19 s after the 45 s deadline). Timer `expired` ran; `after` succeeded with `state:failed`. Run succeeded. Campaign 1's D3 is fixed.
- Non-assignee resolve (run `01M4MQSCQ72…`, approval `01M4MQSCXJG75MT34PEYD9WEW8`, assigned to `nobody-f2`, resolved as smoke) → 403 `policies: ["baseline-approval-assignee"]`.
- F5 cancel of `f2-approve` run `01M4MS6CQ7R2R6BVW3DVFBAH8S` at its approval: run `canceled`, approval `canceled` (resolved_at set).

### F3 timers and waitEvent (PASS)
- `f2-wait`: `nap` timer 20 s; `nap-until` timer `until` = 05:47:08Z (60 s out); `wake` waitEvent `daimyo.qa.ext.f2-wake` filter `event.data.status == "wake"`; `done` echo.
- Timer precision: `nap` 05:46:08.6 → 05:46:28.8 (20.2 s). `nap-until` fired 05:47:08.2, 0.2 s after `until`.
- `f2-wait2`: `wake2` waitEvent same subject, filter `event.data.other == 1`.
- My first publish was not a full CloudEvent (no `time`, `sequence`, `datacontenttype`). The trigger parser logged `trigger message is not a CloudEvent; acknowledged` and dropped it. That was my malformed event, not a product defect. Re-published with all fields (`f2-ev-1b`, 05:48:56): `f2-wait` matched, `wake` output = the CloudEvent, `done` echoed `got hello`. `f2-wait2` (filter `event.data.other == 1`) got a filter error on the same event (missing key) and did not block `f2-wait`.
- Event 2 (`f2-ev-2`, `other: 1`, 05:49:25) → `f2-wait2` matched, `done2` echoed `got2 hello-2`. Both runs succeeded.

### F4 parallel / map / loop / failure (PASS)
- `f2-flow` (run `01M4MR581JQVKDXMTDBMQRWCH2`): parallel branches (`left`; `right-wait` timer 5 s then `right`) succeeded. Map over `["a","b","c"]` with maxConcurrency 2 → `item-0-a`, `item-1-b`, `item-2-c`. Loop `while: iteration < 3`, `maxIterations 5`, timer 1 s → `iterations: 3`. Succeeded.
- `f2-loopmax` (`while: true`, maxIterations 2) → `failed`, `steps.spin: loop steps.spin exceeded maxIterations`.
- `f2-retry` (step `flaky`: `f2-echo.say` with `{"text": 5}`, violates `text: string`; `retry {maxAttempts: 2, backoff: {initial: 2s, max: 5s}}`; `onFailure` echo; then `after` reading `steps.flaky.state`). Run `01M4MRX6ESJS2W30WJQN22VE1J`:
  - attempt 1 at 06:02:54.00, attempt 2 at 06:02:56.25 (2.25 s, matching the 2 s backoff).
  - `flaky.onFailure.compensate` succeeded (06:03:09).
  - `after` succeeded with `state:failed`. Run succeeded.
- `f2-retry-nocomp` (same flaky step, no onFailure; successor `never`): run `01M4MRX6Q29S3W68MCBDWYD38V` → `failed`, `steps.flaky: input does not match the schema of say`; `never` not started.
- Note, my mistake: the first version of `f2-retry` used the shared `echo` agent, whose input schema is `{type: object}`, so `{"text": 5}` was accepted and retry was never exercised. Re-run with `f2-echo` (requires `text: string`) as above. Also one first-attempt CR had the wrong `backoff` shape and was rejected by the apiserver; nothing persisted.
- `f2-fail` (`input.missing.field` in agent input): run `01M4MRV5YNJGS132CP29D4CPFV` → failed fast with `steps.boom: CEL evaluation of steps.boom.agent.input failed: No such key: missing` (D4 fixed).

### F5 cancel (FAIL, defect 1)
- `f2-cancel` run `01M4MR761W2S85F9C57DWXKB9N`, step `slow` (echo, `sleepMs 300000`), step task `01M4MR767PDFJM1Q5Y697XC5NK`.
- `POST /v1/workflow-runs/<id>:cancel` at 05:51:36 → 200 `canceled`/`canceled`. `steps.slow` canceled.
- Task went to `canceling` (state event seq 5 at 05:51:36.3). Its pod `task-01m4mr767…` was still `2/2 Running` at 05:52:17 and 05:54:28. The task row reached `canceled` at 05:52:36 (about 60 s; the reaper settled it).
- Second cancel → 409 terminal. PASS.
- Plain echo task (no workflow), direct `POST …/operations/say/tasks` with `sleepMs 300000`, task `01M4MRBY36AE9NWS39F881Y85W`, cancel at 05:53:58: also `canceling` with the pod running; row `canceled` at 05:54:58. So the stall is in the task cancel path, not the workflow engine.
- Script child task (ad-hoc script `f2-script-x`, run `01M4MS238FQ922GA2EQ0FY5TJJ`, cancel at 06:05:58): runner task `01M4MS23GG…` `canceled` and its pod gone promptly, but child echo task `01M4MS2C7HNGHSR2TMF8KGKQF1` stayed `canceling` with pod `2/2 Running` (44 s and more after cancel).

### F6 triggers (PASS)
- Agent `f2-trig` (echo image) with triggers: (a) `daimyo.qa.ext.f2-ci`, filter `event.data.status == "go"`, input `"trig:" + string(event.data.n)`; (b) `daimyo.qa.tasks.qa.f2-echo.>`, filter `event.data.state == "succeeded"`, input `"state:succeeded"`.
- Published via NATS (full CloudEvents):
  - `f2-trig-e1` go n=1 → task `01M4MRDYRF…` `trig:1` succeeded.
  - `f2-trig-e2` nogo → no task.
  - `f2-trig-e3` go n=3, published twice with the same Msg-Id → one task `01M4MRDYVS…` `trig:3`.
  - `f2-trig-e6` no status → no task.
  - Trigger tasks carry principal `trigger:daimyo.qa.ext.f2-ci` and trigger `{kind: trigger}` (DB check).
- State trigger: seed task `01M4MRE11JZHHY8G0F1S4TPH6C` (`f2-echo.say`) succeeded → task `01M4MREFW75XS3VQXBCNB7NC8R` `state:succeeded`, principal `trigger:daimyo.qa.tasks.qa.f2-echo.01M4MRE11…state`.
- Spoof, NATS subject `daimyo.qa.ext.f2-other` with CE subject `daimyo.qa.ext.f2-ci` (`f2-spoof-2`, data go n=70) → no task (PASS). Bogus CE subject `agents/whatever` on NATS subject `daimyo.qa.ext.f2-ci` (`f2-bogus-1`, n=71) → task `01M4MRFPJF2A9BRZ8VFVC0VN6W` `trig:71` (matching is on the NATS subject; PASS).
- Workflow trigger `f2-trigwf` (`daimyo.qa.ext.f2-wf`, filter `kind == "start"`, input `{num}`): `f2-wf-1` and `f2-wf-1b` (different CE ids, same content) → two runs (correct). Same CE id `f2-wf-dupce` under two Msg-Ids (`f2-wf-dupa`, `f2-wf-dupb`) → one run `01M4MRJCYNVSH0137090PJ354C` (PASS). `kind: other` → no run.

### F8 events (PARTIAL)
- SSE `GET /v1/workflow-runs/01M4MQHBRC221YEVB3P2S5NN4S/events`: 11 frames, sequence 1..11, ids 310..320. Full replay, `?after=315` → 316..320, `Last-Event-ID: 315` → 316..320 (PASS).
- Direct JetStream read (`WORKFLOWS-qa`): `nats stream view` needs a TTY; the ephemeral consumer add from the pod failed silently. BLOCKED.
- Audit (`audit` table): `workflow::start` 121, `workflow::read` 243, `workflow::cancel` 5, `approval::resolve` 26, `approval::read` 64, `schedule::pause` 4, `schedule::resume` 3, `schedule::run` 4, `schedule::read` 46. D17 fixed.

### Schedules on workflows (PASS, except as noted)
Workflows `f2-sched` (`tick`, cron `*/2 * * * *`, input `{"at": scheduledAt}`, overlap skip, body: timer 150 s + echo) and `f2-sched-allow` (same, overlap allow, timer only).
- Fires: `f2-sched` 05:52, 05:56 (05:54 and 05:58 slots skipped, as a run was still in flight: `overlap skip`). `f2-sched-allow` fired 05:58:01 while its 05:56 run was still running (overlap allow).
- Principal `schedule:qa/workflow/f2-sched/tick`; trigger `{kind: schedule, by: schedule:qa/workflow/f2-sched/tick}`. `next_fire_at` advanced after each skip.
- Pause `POST /v1/orgs/qa/schedules/tick:pause {owner: f2-sched, kind: workflow}` at 05:58:15: paused, `next_fire_at` held at 06:00. 06:00 slot: no run for `f2-sched` (skipped_paused); `f2-sched-allow` fired 06:00:00.3.
- Run-now while paused (`:run-now`, 05:58:18) → run `01M4MRMSNN4EPP0R3F8KS27XBB`, `next_fire_at` unchanged.
- Resume at 06:00:20 → `next_fire_at` 06:02 (next future slot, not the passed 06:00 one).
- daimyoctl (c3244e3 image): `schedules ls --org qa`, `schedules pause|resume|run-now --kind workflow --owner f2-sched-allow tick`: all work (run-now returned `runId`). MCP `schedules_list`: works.
- Timezone / DST (CR `f2-sched-tz`, Europe/Zurich, timer-only body, then deleted before its first fire):
  - `30 2 25 10 *` (fall-back day) → `next_fire_at` 2026-10-25T00:30:00Z (02:30 CEST, the earlier offset; fires once).
  - `30 2 28 3 *` (spring-forward day 2027-03-28, nonexistent 02:30) → 2028-03-28T00:30:00Z (2027 skipped).
  - `0 9 * * *` with `jitter: 5m` → `next_fire_at` 2026-10-11T07:00:00Z, `jitter_secs` 300. (Whether the jittered fire time is persisted is not visible from `next_fire_at`.)
- Not run (disposable needed): missed slots during an outage, exactly-once across a replica kill, `daimyo_schedule_*` metrics (no `daimyo_*` series exist in Prometheus at all; defect 9).

### Script workflows (mostly PASS, defects 1, 3, 4, 5)
- Q-1 `f2-script-a` (`agent("echo/say", {…}, {key: "hello"})`, `log`, `return`) → succeeded, output `{echoed: "hi f2", at: "f2"}`. Steps: `./hello` (echo task), `script` (runner task).
- Q-2 `f2-script-b` (run `01M4MRQ78DJYSX2VV4SZM28J7D`): `phase("fan", parallel([...]))` with `fan/0`, `fan/1`; `sleep("3s")`; `approval({...})` as step `./1` (approval `01M4MRRFQZT6ABP85GPCWGVDFG`, resolved via REST); keyed `final` call `./final`. Output `{pair: ["a","b"], decision: "approve", later: "after approve"}`. Succeeded.
- Q-3 key collision (`f2-script-c`, two calls with key `dup`): run failed `workflow-runner failed`. The runner task `01M4MRQ7X2JE5QJ27CX1TS8TD7` has `failureReason agent_error` and message `script call failed: 422 … script-key-reused: ./dup`. Spec §11.5 says `invalid-input` (`script-key-reused`). Defect 5.
- Q-4 `fail("f2 deliberate failure")` (`f2-script-e`): run `failed` / `workflow-runner failed`. Runner task `failureMessage` = `f2 deliberate failure`, `agent_error`. The reason never reaches the run. Defect 5.
- Q-5 Python (`f2-script-g`, `language: python`) and MCP python: run `failed`/`workflow-runner failed`; runner task message `python scripts are executed by the python runner` (`sdk/typescript/daimyo-agent-sdk/src/workflow-runner.ts:93-95`). Defect 4.
- Q-6 `:save` of `s-b` run as `f2-saved` → succeeded; `POST /workflows/f2-saved/runs` → generation 2, pending. `:run` with name `f2-saved` → 409 `workflow f2-saved already exists`. `:save` of an unknown run → 404. `:save` of a graph run → 422 `the workflow run is not a script`. PASS.
- Q-7 forged `POST …/workflow-runs/script-calls` with a user principal on a live script → 403 `only the workflow-runner task may report script calls`; poll route same 403; forged call on a terminal graph run → 409. PASS.
- Q-8 CR `f2-script-phases` (inline code, `phases: [plan]`, script enters `exec`): run `01M4MRV1SS4Y19RB01K6ESN4Q1` failed; runner task message `phase "exec" is not declared`. PASS (run-level message generic, defect 5).
- Q-9 CR with ConfigMap source (`f2-script-phases`/`f2-script-cm`, `source: {configMap: f2-script-src, key: …}`): controller status `Ready=False`, `workflow shape is invalid: script source is empty`. Cause: `ScriptSource::code()` returns `""` for `ConfigMap` (`crates/daimyo-types/src/crd.rs:2093`), and nothing resolves it. Approval forms are resolved by `KubeConfigMapSchemas` (`crates/daimyo-config/src/controller.rs:1936`). Defect 3. **Self-inflicted:** these two CRs (and the ConfigMap) existed in prod for about 5 minutes; I deleted them as soon as the status showed.
- Q-10 Built-in runner: every script run above executed with `agent: workflow-runner` and no Agent CR. `kubectl -n org-qa get agent workflow-runner` returns nothing. PASS. The reserved-name rejection (`ReservedAgentName`) is an invalid CR and was not tested in prod.
- Q-11 Script cancel: `f2-script-x` run `01M4MS238FQ922GA2EQ0FY5TJJ` canceled at 06:05:58; runner task `canceled` and its pod gone within about 25 s. Child echo task stuck `canceling` (defect 1).
- Q-12 Replay after kill: not run (disposable).
- Q-13 MCP: `workflow_start` (`f2-pipeline`) → pending; `workflow_run_script` (TypeScript) → run `01M4MRZZQ7CYZBD07DMPPD9K6R` succeeded path (child `./0` echo running); python via MCP → failed (defect 4); `workflow_run_get` returns the state. PASS.
- Q-14 `daimyoctl workflows run --source /dev/stdin --name f2-cli-script qa/qa` → run `01M4MS126DDCRYBN6AV31W1G65`; `workflows watch` followed SSE to the terminal event; output `{got: "via daimyoctl"}`. PASS.

## Defects

**D-F1 (major): a canceled step's agent task never stops.** Repro: workflow with an echo step `{"text":"slow","sleepMs":300000}`; start a run; `POST /v1/workflow-runs/<id>:cancel`. The run and step go `canceled` at once. The task goes `canceling`, and its pod stays `Running` for at least 52 s (observed to 05:54 and beyond). The task row reaches `canceled` only after about 60 s (reaper). A plain `POST /v1/tasks/<id>:cancel` on the same echo task reproduces it. Campaign 1 saw the pod gone after 12 s. Evidence: runs `01M4MR761W2S85F9C57DWXKB9N` (task `01M4MR767PDFJM1Q5Y697XC5NK`), direct task `01M4MRBY36AE9NWS39F881Y85W`, script child `01M4MS2C7HNGHSR2TMF8KGKQF1`. Suspected component: task cancel path in the engine/launcher (`cancel_requested` handling and pod deletion), and echo's handling of cancel. Area A/G should confirm.

**D-F2 (major): quota rejection fails a workflow run permanently.** Repro: org at its concurrent-task limit (10) when a workflow's agent step is admitted. The step fails with `steps.after: 10 org tasks are active, the limit is 10`, the run goes `failed`, and nothing retries. Spec §8.2 says a quota rejection does not keep the idempotency key and that a retry is admitted once capacity frees, so a workflow step should wait or retry rather than fail the run. Evidence: run `01M4MQSCQ72HFK2V89B2JS9YRP` (expiry test, shared org load). Suspected: workflow step admission (`crates/daimyo-workflow/src/engine.rs`, step start error handling).

**D-F3 (major): ConfigMap script sources are never resolved.** Repro: a Workflow with `spec.script.source: {configMap: X, key: Y}`. The CR is `Ready=False` with `workflow shape is invalid: script source is empty`. Spec §11.5 requires resolution like approval forms. Evidence: `kubectl -n org-qa get workflow` on the two CRs (deleted). Suspected: `crates/daimyo-types/src/crd.rs` `ScriptSource::code()` returns `""`; `crates/daimyo-config/src/controller.rs` has no script-source resolution (compare the approval form path at line ~1936).

**D-F4 (major): Python scripts do not run.** Repro: `POST …/workflow-scripts:run` with `"language": "python"`, any source. The run fails: the runner throws `python scripts are executed by the python runner`. Spec §11.5 says both runtimes ship in the image and `script.language` may be `python`. Evidence: runs `01M4MRQ8ND8MNY109WPY140M54`, `01M4MS007MBTFHWCTHTSENEBAP`-family (MCP python). Suspected: `sdk/typescript/daimyo-agent-sdk/src/workflow-runner.ts:93-95` (no Python path); the image installs `python3` but nothing uses it.

**D-F5 (minor-major): script failure reasons are lost at run level, and key collisions use the wrong error class.** (a) `fail(reason)`, phase violations, and collisions all end the run as `failure: "workflow-runner failed"`; the real text exists only on the runner task `failureMessage`. (b) A key collision is `failureReason: agent_error`, but spec §11.5 says `invalid-input` (`script-key-reused`). Evidence: runs `01M4MRQ7KXTKJKG6105Z412S1J`, `01M4MRQ837YWPT7C7758RDT5W8`, `01M4MRV1SS4Y19RB01K6ESN4Q1`. Suspected: `crates/daimyo-workflow/src/script.rs` (runner task result mapping to the run failure) and the runner's error type.

**D-F6 (minor): `daimyoctl` `--help` prints the token.** Repro: `DAIMYO_TOKEN=<token> daimyoctl schedules get --help` (also `workflows run --help`). clap shows the env default, so the full bearer token appears in the help text. The token is not reproduced here. Suspected: `bins/daimyoctl` global `--token` arg uses `env = "DAIMYO_TOKEN"` without hiding the value (`hide_env_values`).

**D-F7 (minor, carried from campaign 1): approval POST without `:resolve` → 404 "does not exist"** (`approval … does not exist` for an existing approval). Still present.

**D-F8 (observation, not filed): approval list default is the caller's assignee.** `GET /v1/approvals?org=qa` returns only approvals assigned to the caller. `?assignee=user:other` returns other users' approvals to any caller holding `approval::read`. That is only because my Policy granted `approval::read` to Users; the baseline does not. Worth a look when Policy scoping is reviewed.

**D-F9 (blocking for area J): no `daimyo_*` series in Prometheus.** `count by (__name__) ({__name__=~"daimyo_.*"})` returns nothing, although `daimyo_schedule_fires_total` is listed as a metric name. Schedule metrics could not be verified. Suspected: scrape config / ServiceMonitor for `daimyo-server`.

## Blocked / not run (budget)
- F1b harness step; F7 webhooks (the disposable install was created, but its Org/webhook config and server restart were not done); F9 restart mid-workflow; S-7 missed slots and exactly-once under outage; Q-12 replay after kill; Q-15 reserved-name Agent check; F8a direct JetStream order (see above); S-8 schedule metrics (D-F9).
- The disposable install `daimyo-e2e-f2d1e5a7` was created with `--keep --tag c3244e3…` and reached GREEN in the install script's own probes (task adoption across a server kill, Kata, no secret in agent). No area-F check ran on it.

## Cleanup
Prod `org-qa`: deleted Workflows `f2-approve`, `f2-cancel`, `f2-expire`, `f2-fail`, `f2-flow`, `f2-loopmax`, `f2-pipeline`, `f2-retry`, `f2-retry-nocomp`, `f2-sched`, `f2-sched-allow`, `f2-script-phases`, `f2-trigwf`, `f2-wait`, `f2-wait2`; Agents `f2-echo`, `f2-trig`; Policy `f2-workflows` (neutralized to `when { false }` first, then deleted). The ConfigMap `f2-script-src` and the two invalid script CRs were deleted earlier (see Q-9). Pod `f2-nats-pub` (`daimyo-system`) deleted. One-shot `daimyoctl` pods (`--rm`) are gone.
Runs and step history rows remain in Postgres (the platform keeps them). Stuck child task `01M4MS2C7HNGHSR2TMF8KGKQF1` (`canceling`, pod running) will be reaped with the echo task lifecycle; flagged for area A.
Disposable install `daimyo-e2e-f2d1e5a7`: deleted namespaces `daimyo-e2e-f2d1e5a7`, `org-e2ef2d1e`, `e2ef2d1e-tasks`; Org `e2ef2d1e`; ClusterRole and ClusterRoleBinding `daimyo-e2e-f2d1e5a7-server`; GitLab deploy token 106. Shared CRDs untouched.
Schedule and trigger side effects: `f2-sched` and `f2-sched-allow` runs (every 2 minutes) were stopped by CR deletion; no further fires.
