# E2E area F: workflows, approvals, triggers, webhooks (§11, §12)

Tester: CampaignF. Date: 2026-10-10, roughly 01:45–02:40 UTC. Prod server: commit 53ef50e (`daimyo-server@sha256:bf21140b…`); Workflow CRD fix 3c51d53 applied by Main at about 02:00.
Venues: prod org `qa` (`org-qa`, `qa-tasks`, project `qa`) and disposable install `daimyo-e2e-1ec159dc` (org `e2e1ec15`, `scripts/e2e-aether.sh --keep --tag 53ef50e0691a92a7370a1c65616ed0ed77f31f20`).

Tools:
- REST: `curl` with a fresh `daimyo-smoke` token from `/tmp/daimyo-token.sh`. Principal `user:service-account-daimyo-smoke`, a User because the qa issuer prefix is `user:`.
- MCP: Python Streamable HTTP client with `X-Daimyo-Org: qa`.
- daimyoctl: `daimyoctl@sha256:57515966…` run as a pod in the disposable namespace against `https://daimyo.home.shdr.ch`.
- NATS: `kubectl port-forward svc/daimyo-nats` plus `nix shell nixpkgs#natscli`.
- Postgres: read-only `psql` on `daimyo-pg-1`.

Prerequisite in qa: the baseline has no permits for `workflow::*` or `approval::*`. I added Policies `f-workflows` (User: `workflow::start|read|cancel`, `approval::read|resolve`) and `f-workflows-trigger` (Service: `workflow::start|read`; trigger principals are `Service trigger:<subject>`). Each Policy CR accepts only one Cedar statement, and `@id(...)` annotations are rejected; see D16.

## Summary

| Check | Result |
|---|---|
| F1 graph workflow with echo + harness agent, CEL between steps, SSE | PASS (about 30 s per step transition, D10) |
| F2a approval resolved via REST (+ validation edge cases) | PASS |
| F2b approval resolved via MCP `approval_resolve` | PASS via port-forward; public URL blocked by the Host 403 that CampaignH filed |
| F2c approval resolved via daimyoctl | PASS |
| F2d reject → else branch | PASS |
| F2e approval expiry → expiry branch | FAIL (D3, D5) |
| F3a timer `duration` and `until` | PASS (late, D10) |
| F3b waitEvent resumed by an ext event | FAIL (output `{}` D6; a filter error blocks other waits D7) |
| F4a parallel / map (maxConcurrency) / loop / loop maxIterations | PASS |
| F4b retry + onFailure + failure handling | FAIL (D4, D5) |
| F5 cancel a running workflow → its step tasks are canceled | FAIL (D2) |
| F6a ext triggers (Agent + Workflow), filter, input, exactly-once | PASS |
| F6b triggers on task/workflow state subjects; subject routing | FAIL (D8) |
| F7a HMAC/gitlabToken webhook verification | PASS |
| F7b webhook replay | FAIL (D11) |
| F8a JetStream task/workflow/approval events in order; outbox drained | PASS |
| F8b SSE reconnect and resume (`after` / `Last-Event-ID`) | FAIL (D9) |
| F9 server restart mid-workflow (disposable) | PASS |

## F1 — graph workflow with agent steps (qa)

Agent `f-harness` (claude-code, `moira/flash`, budget $1, tools off, maxTurns 4, 500m/1Gi). Workflow `f-pipeline`:
- `first`: echo.say with `'{"text": "word " + input.topic}'`
- `ask`: f-harness.ask with `'{"prompt": "Reply with only the last word … UPPERCASE …: " + steps.first.output.echo.text}'`
- `final`: echo.say with `'{"text": steps.ask.output.text, "from": steps.first.output.echo.text, "len": size(steps.ask.output.text)}'`

Request:
```
POST /v1/orgs/qa/projects/qa/workflows/f-pipeline/tasks  Idempotency-Key: f1-run1  {"input":{"topic":"kumquat"}}
→ 200 run 01M4HRXMH2B7GTN5A2HX887FZF (state pending)
```
The spec and OpenAPI path `…/workflows/f-pipeline/runs` returns 404 (D12).

Result: `succeeded` at 02:08:37, started 02:05:24. Output:
`{"first":{"output":{"echo":{"text":"word kumquat"}}},"ask":{"output":{"text":"KUMQUAT"}},"final":{"output":{"echo":{"len":7,"from":"word kumquat","text":"KUMQUAT"}}}}` (each step also carries `state: succeeded`).

Step tasks:

| Step | Task | Agent |
|---|---|---|
| first | 01M4HRXMKSFCFTZ8AX20Y2G6D1 | echo |
| ask | 01M4HRZFA652PS7ZDP7F9ZHRHE | f-harness |
| final | 01M4HS1NNK6X46FQGGGMJW0GAB | echo |

All three have principal `user:service-account-daimyo-smoke` and trigger `{kind: workflow}`. The `act` field is empty, so the workflow run is not recorded as the actor.

SSE: `curl -N /v1/workflow-runs/01M4HRXMH2B7GTN5A2HX887FZF/events`, opened right after the start, received 9 frames (ids 9, 10, 11, 38, 41, 54, 67, 81, 88) and closed after the terminal event:
- run `pending`, run `running`
- `first`, `ask` and `final`, each running then succeeded
- run `succeeded`

Every workflow event has `"sequence": 0`, and its CloudEvent `subject` is the NATS subject (`daimyo.qa.workflows.qa.f-pipeline.<run>.step.steps.first`), whereas task events use a resource path (D15).

Timing: each step boundary costs about 30 s. `first` ended 02:05:54 and `ask` started 02:06:25; `ask` ended 02:07:06; `final` ended about 02:08:07; the run ended 02:08:37 (D10).

## F2 — approvals (qa)

Workflow `f-approve`:
- `review`: approval with `title '"Approve " + input.item'`, `assignees [user:service-account-daimyo-smoke]`, form `{required:[note], note:{type:string,minLength:1}}`, decisions `[approve, reject]`, timeout 2h.
- `route`: condition `steps.review.output.decision == "approve"`; `then` runs timer `approved`, `else` runs timer `rejected`.

Runs:

| Run | Item |
|---|---|
| 01M4HRXVVRR1QEAFJZ8V6Y170R | rest |
| 01M4HRXW04DA3YZXTNFF8MJJHH | mcp |
| 01M4HRXW49F9G0V73X9S2PPMGD | ctl |
| 01M4HRXW8SSXZXCN92B97MEAN5 | reject |

`GET /v1/approvals?org=qa` → 200 listing the four approvals. The document has no `form` field (D14).

### F2a — REST, approval 01M4HRXVYF0EJ0MVBTGW3JRSST
| Request | Result |
|---|---|
| decision `maybe` | 422 `decision "maybe" is not allowed`, `allowed: approve, reject` |
| no values | 422 `"note" is a required property` |
| `note: ""` | 422 `"" is shorter than 1 character` |
| `approve` with note | 200 `state resolved`, `resolvedBy user:service-account-daimyo-smoke` |
| resolve again | 409 `… is resolved, which is terminal` |
| unknown id | 404 |
| POST without the `:resolve` suffix | 404 `approval … does not exist` (misleading wording) |
| non-assignee (`f-expire` approval assigned to `user:nobody-f`) | 403 `policies:["baseline-approval-assignee"]` |

Run 01M4HRXVVRR1QEAFJZ8V6Y170R `succeeded`; `route` took `then`, and timer `approved` fired.

### F2b — MCP
- `https://daimyo.home.shdr.ch/mcp` without `X-Daimyo-Org` → 401. With it → 403 `Forbidden: Host header is not allowed` (filed by CampaignH).
- Through `kubectl port-forward svc/daimyo-api 18080:80` (Host localhost): `initialize` 200; `approvals_list {}` lists the open approvals.
- `approval_resolve {approvalId, decision: approve}` without values → isError 422 `null is not of type "object"` (D13).
- `{approval_id: …}` → 422 `missing field approvalId` (the advertised name mismatch is filed by H).
- `approval_resolve {approvalId: 01M4HRXW4YT9C90BP9DW5G2A43, decision: approve, values: {note: "approved via MCP"}}` → resolved. Run 01M4HRXW04DA3YZXTNFF8MJJHH `succeeded`.

### F2c — daimyoctl
- `daimyoctl approvals ls --org qa` → table of the open approvals.
- `approvals resolve 01M4HRXW78WXYXQWXD0RCYENJV --decision approve --values '{}'` → exit 1, `422 … "note" is a required property`.
- The same with `--values '{"note":"approved via daimyoctl"}'` → `approval 01M4HRXW78WXYXQWXD0RCYENJV is resolved`. Run 01M4HRXW49F9G0V73X9S2PPMGD `succeeded`.

### F2d — reject
`POST /v1/approvals/01M4HRXWC8Y35CQEGP85TFZKNE:resolve {"decision":"reject","values":{"note":"rejected on purpose"}}` → 200. Run 01M4HRXW8SSXZXCN92B97MEAN5 `succeeded` via `steps.route.else.rejected`.

JetStream order for the REST run (WORKFLOWS-qa):
1. run pending, run running
2. step review running
3. approval open (`daimyo.qa.approvals.01M4HRXVYF0EJ0MVBTGW3JRSST`), approval resolved
4. step review succeeded
5. route running, route succeeded
6. `then.approved` running, `then.approved` succeeded
7. run succeeded

### F2e — expiry: FAIL
**Workflow `f-expire`**: approval assigned to `user:nobody-f`, step `timeout: 45s`, `onFailure` timer `expired-branch`. Run 01M4HRXWDHC76C7R3SF2WAWFE1, approval 01M4HRXWENZWJW0XDS8GTF6TWB, `expiresAt 02:06:18`.
- At 02:08 and again at 02:31 the approval was still `open`, the step `running`, and the run `running` with `needs_advance=f` and no lease.
- The `timers` table held no row for it, and only one approval event (`open`) was ever published.
- Nothing wakes a run when an approval or step timeout passes (D3). I canceled it at cleanup.

**Workflow `f-expire2`**: assignee smoke, `timeout: 30s`, `onFailure` timer, then step `after`: condition `steps.review.state == "failed"`.
- Run 01M4HS2CZKFZCBVSAK8KZRTZFN, and again 01M4HSEM1TV1FMA77SYRS849C7. `review` failed with `timeout` at exactly 30 s; the timeout happens to equal the 30 s lease cadence, so a re-advance landed on it. `onFailure.expired-branch` succeeded.
- The run then wedged. Log at 02:16:42: `CEL evaluation of steps.after.condition failed: Undeclared reference to 'steps'` / `workflow advance failed`. The run stayed `running` with `needs_advance=f` (D5, D4).

## F3 — timers and event waits (qa)

Workflow `f-wait`:
- `nap`: timer 20s
- `nap-until`: timer until `input.until`
- `wake`: waitEvent on `daimyo.qa.ext.f-wake`, filter `event.data.status == "wake"`
- `done`: condition `steps.wake.output.data.msg == "hello"`

Run 01M4HS2H4BPX557VBD0D41J50T with `until=02:08:55Z`:
- `nap` started 02:08:05 and fired 02:08:35, 30 s for a 20 s timer.
- `nap-until` started 02:09:05, already past 02:08:55, and fired immediately with `firedAt 02:08:55Z`. **F3a PASS.**
- `wake` running from 02:09:35; `event_waits` row 01M4HS59D9S6QNRBEWRJ74T611.

Second waiter `f-wait2`: waitEvent on the same subject, filter `event.data.other == 1`. Run 01M4HS7YH9RS5F71NXHAQ3QB9N.

Events published to `daimyo.qa.ext.f-wake` as CloudEvents with `Nats-Msg-Id`:
1. 01M4HS8XXBGESS700FBCAHFMFY `{status: wake, msg: hello}` matches f-wait only. Log at 02:12:09: `CEL evaluation of waitEvent.filter failed: No such key: other` / `trigger failed; acknowledged`. Neither wait matched (`matched_at` null for both), and the consumer showed `Outstanding Acks: 1`, so the message was not acknowledged despite the log line. One wait whose filter errors rolls back matching for every other wait on the subject (D7).
2. 01M4HSAGX6RFAE5V3ZQK4W2KCH `{status: wake, msg: hello, other: 1}` → both waits matched at 02:12:29.

`steps.wake` then succeeded with **output `{}`**; the spec says output = the event (D6). The next step's condition failed with `No such key: data` and the run wedged (02:12:59 `workflow advance failed`, D4). **F3b FAIL.**

## F4 — parallel / map / loop / failure handling (qa)

### F4a — workflow `f-flow`, run 01M4HSDYTJ9RKGGKR4EAFC11H3, input `{"items":["a","b","c"]}`
- `fan` (parallel): branch 0 (`left`, echo) and branch 1 (`right-wait` timer 5s, then `right` echo). `left` and `right-wait` both started at 02:14:19.84; both branches succeeded. **PASS.**
- `each` (map over `input.items`, maxConcurrency 2, echo `"item-" + string(index) + "-" + item`): elements 0 and 1 started together at 02:16:50, element 2 at 02:17:50. Outputs `item-0-a`, `item-1-b`, `item-2-c`. **PASS.**
- `spin` (loop `while: iteration < 3`, maxIterations 5, timer 1s): `loop[0..2].tick` succeeded and the loop stopped after 3 iterations. **PASS.**
- `f-loopmax` (`while: true`, maxIterations 2): run 01M4HT4WMEGTYVG80K7B51459P `failed`, `steps.spin: loop steps.spin exceeded maxIterations`. **PASS.**

### F4b — failure handling: FAIL
**`f-flow.flaky`**: agent f-trig.say with input `{"text": 5}`, which violates the op's inputSchema; `retry {maxAttempts: 2, backoff 2s/5s}` plus `onFailure` echo.
- Log at 02:21:50: `workflow advance failed … input does not match the schema of say`.
- No step row was written, the retry and onFailure never ran, and the run stayed `running` with `needs_advance=f` (D4).

**`f-fail`**: step input `'{"text": input.missing.field}'`. Run 01M4HSDYZ8NGJBARJFET2C89PG stuck in `pending`. Log at 02:14:20: `CEL evaluation of steps.boom.agent.input failed: No such key: missing` (D4).

**`f-retry`**: agent `f-bad` is the echo image with outputSchema requiring `nope`, so its task ends `failed/schema`. `retry {maxAttempts: 2}`, `onFailure` echo, then `after` echo referencing only `input`. Run 01M4HT4WGG8WDA5Q2E4NN4VSEF, `succeeded` at 02:31:34:
- `flaky` attempt 1 failed (task 01M4HT4WJS3MWKPKQ9CZA26EVG, failed/schema)
- `flaky` attempt 2 failed (task 01M4HT6QAS68DT0KGPX81E89PM); it started 30 s after attempt 1 although the backoff was 2 s (D10)
- `onFailure.compensate` succeeded with `{"echo":{"text":"compensated r1"}}`
- `after` succeeded

So retry and compensation work for runtime failures.

**`f-retry-nocomp`** (no onFailure): run 01M4HTC1A39CQHD430REW0JCV9 `failed`, `steps.flaky: agent task 01M4HTC1F6BK8PVMXW1M3JAQKS failed`. The next step never started. Correct.

A successor that reads `steps.*` after a compensated failure wedges the run; see f-expire2 above (D5).

## F5 — cancel a running workflow (qa): FAIL

Workflow `f-cancel`: step `slow` is echo.say `{"text":"slow","sleepMs":300000}`.

Run 01M4HSRD9QG7RPJPC5G2ESFTCD; step task 01M4HSRDDYM3DCAM5420FBYGRM is `running`, and pod `task-01m4hsrddym3dcam5420fbygrm` has runtimeClassName `kata` and is Running.

```
02:20:17 POST /v1/workflow-runs/01M4HSRD9QG7RPJPC5G2ESFTCD:cancel → 200 {"state":"canceled","failure":"canceled"}
```
- 20 s later and again 90 s later (02:21:46) the task was still `running` with `cancel_requested=f`, the pod was still Running (age 39 s at the first check), and `steps.slow` was still `running`.
- A second cancel returns 409 `… is canceled, which is terminal`.
- `cancel_run` in `crates/daimyo-workflow/src/engine.rs` only calls `finish_run`. Open approvals are canceled (approval 01M4HRXWENZWJW0XDS8GTF6TWB went `canceled` when its run was canceled), but tasks are not.
- I canceled the orphan task by hand with `POST /v1/tasks/01M4HSRDDYM3DCAM5420FBYGRM:cancel`.

The reverse direction works. Another tester's bulk cancel (audit: `user:service-account-daimyo-smoke task::cancel` at 02:18:46) canceled step task 01M4HSNSXTX7HBWSFDKS0YTGVW of run 01M4HSNSRAN5SV31BCKEBVJ8DE; the step and run then went `failed` with `steps.slow: agent task … canceled` within about 20 s.

## F6 — triggers on `daimyo.qa.ext.<name>` (qa)

Agent `f-trig` (echo image, op `say` with input requiring `text`) with two triggers:
- (a) subject `daimyo.qa.ext.f-ci`, filter `event.data.status == "go"`, input `'{"text": "trig:" + string(event.data.n)}'`
- (b) subject `daimyo.qa.tasks.qa.echo.>`, filter `event.data.state == "succeeded"`

Prod NATS has no auth (one `$G` account for every org, D18), so I published through a port-forward with `nats pub -H Nats-Msg-Id:<id>`. Events on `daimyo.qa.ext.f-ci`, TRIGGERS-qa sequences 1–10:

| Event | Payload / how sent | Result |
|---|---|---|
| e1 01M4HR5BV27ADAQN0ZX9DG8TH7 | go, n=1 | task 01M4HR5C7J3MZJA5XSY4P8DCKK `{"text":"trig:1"}` succeeded |
| e2 | nogo, n=2 | no task |
| e3 01M4HR5CBKFBTAZC5FRMDETF8A | published twice with the same Msg-Id (2nd `Duplicate: true`) | one task (trig:3) |
| e4 01M4HR5CNDFWHNPM1K2HX5Q6EY | published twice with different Msg-Ids, same CloudEvent id | one task (trig:4); the log shows "agent trigger started a task" twice with the same task id; idempotency key `01M4HR5CNDFWHNPM1K2HX5Q6EY/f-trig/say` |
| raw | non-CloudEvent JSON | dropped, `trigger message is not a CloudEvent; acknowledged` |
| e6 | `{n:6}`, no `status` | no task, `trigger filter failed; treated as no match` |
| e1 again at 01:55:10 | same CloudEvent id, new Msg-Id, past the 2-minute dedupe window | still 4 tasks total, so exactly-once holds through the idempotency key |

Trigger-created tasks carry `principal trigger:daimyo.qa.ext.f-ci` and `trigger {kind: trigger}`. **F6a PASS.**

Workflow trigger: `f-trigwf`, subject `daimyo.qa.ext.f-wf`, filter `event.data.kind == "start"`, input `'{"num": event.data.num}'`.
- 01M4HSHDZYKPF2Y5H1XTJ1J6ZN `{kind:start, num:7}` published twice with different Msg-Ids, plus `{kind:other}`.
- Result: exactly one run, 01M4HSHFN70V41Q3VQB3SEPQCH, input `{"num":7}`, `succeeded`. This needs the Service `workflow::start` permit. **PASS.**

**F6b FAIL (D8).** Triggers match `trigger.subject` against the CloudEvent `subject` attribute, not the NATS subject.
- Trigger (b): echo task 01M4HR99ZQ405VT5C4XVZ7V0QT succeeded. Its state events were on `daimyo.qa.tasks.qa.echo.01M4HR99….state` and the `state-triggers-qa` consumer delivered them, but no f-trig task started. The CloudEvent subject is `agents/echo/tasks/<id>`.
- e7 01M4HR5D6G81B2CE15BBQHCCJP was published on NATS subject `daimyo.qa.ext.f-other` with CE subject `daimyo.qa.ext.f-ci`. It **fired the f-ci trigger** (task 01M4HR5HPF3HESEBQ9VQR1CMF1 `trig:7`), and the task's principal claims `trigger:daimyo.qa.ext.f-ci`.
- e8 01M4HR5DAQM759S20X2XPRHB0K was published on `daimyo.qa.ext.f-ci` with CE subject `agents/whatever`. It did **not** fire.
- CampaignK reproduced the state-subject case independently.

## F7 — webhooks (disposable)

qa has `webhooks: []`, and the Org is not editable under my approval, so this ran in the disposable install.

Setup:
- Org `e2e1ec15` patched with webhooks `ci` (hmacSha256, secret `orgs/e2e/webhooks/ci`), `gl` (gitlabToken), and `missing` (secret absent).
- Static secrets added to the server ConfigMap, then the server restarted.
- Agent `f-trig` with triggers on `ext.ci` (filter `event.data.status == "smoke_passed"`) and `ext.gl`. Workflow `f-hook` triggered on `ext.ci`.

Requests go to `POST http://<api>/v1/orgs/e2e1ec15/webhooks/<name>` with no bearer token:

| Case | Response |
|---|---|
| valid `X-Daimyo-Signature: sha256=<hmac>` | 200 `{accepted:true,eventId:01M4HSGCJ0GDG6KRKCT6137JQW}` → task 01M4HSGERKVE1XNHMNGPBE9K86 `ci:f7-good` + run 01M4HSGESWFW41NBRBYM1CGQGJ |
| replay of the identical request | 200 with new eventId 01M4HSGCJC7TNTDHTYE75N03WH → **second task 01M4HSGEVC769PBFM27Z8DW50G + second run 01M4HSGEWDDP1SXHCZBTHX2VJH** (D11) |
| valid signature, filter not matched | 200, no task |
| wrong key / signature over another body / missing / no `sha256=` prefix / body tampered (+1 space) | 401 `webhook verification failed` |
| uppercase hex digest | 200 (accepted; harmless) |
| gitlab good token | 200; gitlab bad token → 401 |
| gitlab non-JSON body | 200; data published as a string → task `gl:plain text body` |
| unknown webhook | 404; webhook whose secret is missing → 401 |

The idempotency keys are the per-request event ids (`<eventId>/f-trig/say`, `<eventId>/f-hook`), so a replay is a brand-new event. Nothing in the handler (timestamp, nonce, body-hash dedupe) stops replay.

**F7a PASS. F7b FAIL.**

## F8 — JetStream events and outbox (qa)

- Streams `TASKS-qa`, `WORKFLOWS-qa`, `TRIGGERS-qa` (WorkQueue, max age 7d, dedupe window 2m), and `AUDIT-qa` exist. All have Replicas: 1 on a 3-node NATS cluster.
- Task 01M4HR99ZQ405VT5C4XVZ7V0QT, read from TASKS-qa in order: admitted(1), starting(2), running(3), event `{"text":"f6-state-probe"}`(4), succeeded(5).
- Workflow and approval order for run 01M4HRXVVRR1QEAFJZ8V6Y170R: see F2.
- Outbox query `select org_id, count(*) filter (where published_at is null) …`:
  - 01:58: qa 0 unpublished / 0 failing / 532 total.
  - 02:33: qa 0 unpublished / 0 failing / 2148 total, max attempts 0, max publish lag 9.4 s.
- **F8a PASS.**

**F8b FAIL (D9).** Workflow SSE reconnect and resume, on completed run 01M4HRXMH2B7GTN5A2HX887FZF:
- Plain reconnect: no frames, and the connection stays open until the client timeout (20 s).
- `?after=0`, `?after=9`, `?after=41`, and `Last-Event-ID: 67` each return `: stream error` at once.
- Server log: `workflow event stream failed … JetStream error: deliver policy can not be updated (code 500, error code 10012)`.
- Cause: `crates/daimyo-events/src/stream.rs:258` creates an ephemeral consumer with the fixed name `sse-wf-<run>`. A later client reuses the drained consumer or collides on deliver policy (`nats consumer ls WORKFLOWS-qa` shows `sse-wf-01M4HRXMH2B7GTN5A2HX887FZF` still alive).
- Task SSE (`sse-<task>`, line 182) has the same pattern [INFERENCE: read from code, not exercised].

## F9 — server restart mid-workflow (disposable)

Workflow `f-durable`:
1. `slow`: echo sleepMs 60000
2. `nap`: timer 60s
3. `gate`: approval for `user:e2e`
4. `fan`: parallel echo `a` and `b`, sleepMs 30000 each
5. `final`: echo with `"final " + steps.slow.output.echo.text`

Run 01M4HSMNN123PX0WBRT0CK84ZG:
- 02:18:28: deleted the server pod while `steps.slow` (task 01M4HSMNWHDTNY5A58B1YJ5BBC) was running. The step completed once at 02:19:13 (attempt 1).
- The 60 s timer took 60 s. The gate was resolved via REST at 02:22:08.
- 02:23:02: deleted the server pod while `fan.a`/`fan.b` (tasks 01M4HSX65WH4T60CVNAQAMWMCP and 01M4HSX67395SEC701GZFFGBJZ) were running. Both completed at 02:23:26.
- `final` (task 01M4HSZJ9BY7XCRY4QT1KNZS6A, `final durable-1`) succeeded and the run `succeeded`.
- Every step row is attempt 1, and exactly 4 tasks exist for the run (`select … from tasks where input->>'text' like 'durable%' or …`). No duplicate steps or tasks. **PASS.**

The harness's own built-in check failed during install. "TASK 2 (slow, kill server mid-task)" ended with `error: timed out waiting for the condition on jobs/e2e-ctl-task2` (job pod `e2e-ctl-task2-cw9rv` Error). That probe belongs to A/K and I did not investigate it.

## Defects

**D1 (critical; fixed by 3c51d53, co-found with CampaignH).** The Workflow CRD declared step bodies as bare `type: object` and pruned them.
- `kubectl apply --dry-run=server` of a 1-step agent workflow → `strict decoding error: unknown field "spec.steps[0].agent.agent"`.
- With `--validate=false` the stored steps were `[{"agent":{},"id":"s1"}]`.

**D2 (major).** Canceling a workflow run leaves its running step tasks (and their Kata pods) running, and the step row stays `running` forever. See F5.

**D3 (major).** Approval expiry and step `timeout` are never scheduled. They are only noticed if something else re-advances the run. An approval sat `open` more than 25 minutes past `expiresAt` (F2e).

**D4 (major).** Any error while starting a step wedges the run permanently in `pending`/`running` with `needs_advance=false`. Retry, `onFailure` and run failure are all skipped. Observed causes:
- a CEL evaluation error in an agent input (f-fail);
- a CEL error in a condition (f-wait `done`, f-expire2 `after`);
- task admission rejecting the input (f-flow `flaky`).

The log only says `workflow advance failed: the request could not be completed`.

**D5 (major).** After an `onFailure` compensation succeeds, later steps evaluate CEL without `steps` in scope (`Undeclared reference to 'steps'`).
- In `graph.rs` `walk`, the compensation-succeeded branch does `continue` without `scope = scope.with_steps(...)`.
- Together with D4, a workflow that reads a failed step's state after compensating can never finish.

**D6 (major).** A `waitEvent` step's output is `{}` instead of the matched CloudEvent (§11.1), so later steps cannot read the event.

**D7 (major).** One `event_waits` filter that fails to evaluate on an event (missing key) aborts `on_event` for every wait on that subject.
- The transaction rolls back and the message is left unacked and redelivered.
- Waits whose filters do match never complete for that event.
- The log claims "acknowledged".

**D8 (major).** Triggers and event waits compare against the CloudEvent `subject` attribute instead of the NATS subject.
- Triggers on `daimyo.<org>.tasks.…` and `….state` subjects never fire.
- A publisher can fire any ext trigger of the org by setting the CE subject.

**D9 (major).** SSE for workflow runs cannot be resumed or reopened, because the fixed consumer name `sse-wf-<run>` causes JetStream error 10012 (§12.5).

**D10 (major).** Every workflow step transition waits for the 30 s advance lease.
- A 1 s or 5 s timer takes about 30 s.
- A 2 s retry backoff becomes 30 s.
- A 3-step pipeline takes more than 3 minutes, of which about 2.5 minutes is idle engine latency.

**D11 (major).** Webhook requests can be replayed: an identical HMAC-signed request is accepted again and starts another task and workflow run. There is no timestamp, nonce or body dedupe.

**D12 (minor).** The spec §14.1 and `/v1/openapi.json` path `POST /v1/orgs/{org}/projects/{project}/workflows/{workflow}/runs` returns 404 with an empty body; the server mounts `…/workflows/{workflow}/tasks`.

**D13 (minor).** MCP `approval_resolve` without `values` sends `null`, which fails `{type: object}` forms. REST defaults to `{}`.

**D14 (minor).** The approval document (REST list, MCP list, resolve) omits the `form` schema, so a resolver cannot see which values are required.

**D15 (minor).** `daimyo.workflow.*` and `daimyo.approval.v1` events always have `sequence: 0`, and their CE `subject` is the NATS subject. This conflicts with §12.1 and with task events.

**D16 (minor).** A Policy CR accepts exactly one Cedar statement. `@id("…")` → `policy text is invalid: … unexpected token '@'`; two statements → `unexpected token 'permit'`.

**D17 (minor).** Workflow, approval and webhook actions do not reach the `audit` table: `select … from audit where action like 'workflow%' or action like 'approval%'` returned 0 rows after these tests.

**D18 (major).** Prod NATS has no authentication.
- All orgs share account `$G` (`nats account info` via port-forward), and daimyo-system has no NetworkPolicy.
- Any in-cluster client can publish to any org's `ext` subjects and start tasks, and read every org's streams (§12.2 says per-org accounts).
- Streams run with Replicas 1.

## Cleanup

prod `org-qa`:
- Canceled the stuck runs (f-expire, both f-expire2 runs, f-wait, f-flow, f-fail) and the orphan task 01M4HSRDDYM3DCAM5420FBYGRM.
- Emptied the triggers on f-trig and f-trigwf and neutralized both Policies (`when { false }`) before deletion, because deleted CRs leave DB rows behind (tracked by ControllerRobust).
- Deleted Workflows f-pipeline, f-approve, f-expire, f-expire2, f-wait, f-wait2, f-flow, f-fail, f-cancel, f-trigwf, f-retry, f-retry-nocomp, f-loopmax; Agents f-trig, f-harness, f-bad; Policies f-workflows, f-workflows-trigger.

disposable:
- Deleted namespaces `daimyo-e2e-1ec159dc`, `org-e2e1ec15`, `e2e1ec15-tasks`; Org `e2e1ec15`; ClusterRole/Binding `daimyo-e2e-1ec159dc-server`; GitLab deploy token 58.
- The shared CRDs were left untouched.

## Re-run 2026-10-10 (e7be2e6)

Tester: RerunF, 11:20–11:47 UTC. Prod server `daimyo-server@sha256:d989b37cb5006da3b48da3c2774b8981deab6bd2eec28dc0eb08b8e526a8242c` = the registry `main` tag (the e7be2e6 build, verified against the GitLab registry API); migrations at 0016 (`daimyo-migrate-0016-hcmqp` Completed); NATS 3-node with per-org accounts (`daimyo-nats-auth`, account `qa`, user `org-qa`) and NetworkPolicy `daimyo-nats`. Venues: prod org `qa` (`org-qa`, project `qa`) and disposable install `daimyo-e2e-45c3a523` (org `e2e45c3a`, `scripts/e2e-aether.sh --keep --tag main`).

Echo steps only — no model was used anywhere in this re-run. All CRs `f-`-prefixed, labelled `daimyo.shdr.ch/instance: daimyo` + `daimyo.shdr.ch/campaign: e2e`, in `org-qa`; image agents 250m/512Mi/1Gi; ≤2 concurrent tasks. Prod NATS publishes ran from pod `f-nats-pub` (`natsio/nats-box`) in `daimyo-system` labelled `app.kubernetes.io/name: daimyo`, `app.kubernetes.io/component: migrate`, connecting as user `org-qa` (password from Secret `daimyo-nats-auth`) to `nats://daimyo-nats:4222` — the NetworkPolicy admits exactly those labels.

Resources created: Policy `f-workflows` (two `@id`-annotated statements); Agents `f-echo` (`say`, inputSchema requires `text: string`) and `f-trig` (`say` + triggers); Workflows `f-expire`, `f-mcp`, `f-wait`, `f-wait2`, `f-fail`, `f-cancel`.

| Check | Result |
|---|---|
| F2e approval expiry fires its branch | **PASS** (D3, D5 fixed) |
| F3b waitEvent output is the event; a filter error doesn't block other waits | **PASS** (D6, D7 fixed) |
| F4b step-start error fails the step, then retry/onFailure apply; steps visible after compensation | **PASS** (D4, D5 fixed) |
| F5 cancelling a run cancels its step tasks and pods | **PASS** (D2 fixed) |
| F6b triggers match the NATS subject; a task-state trigger fires; a spoofed CE subject doesn't | **PASS** (D8 fixed) |
| F7b webhook replay → 409; stale timestamp → 401 | **PASS** (D11 fixed) |
| `POST …/workflows/{wf}/runs` works | **PASS** (D12 fixed) |
| Step transitions take seconds, not 30 s | **PASS** (D10 fixed) |
| Workflow/approval CloudEvent sequences increase | **PASS** (D15 fixed) |
| Approval form is in the approval document | **PASS** (D14 fixed) |
| Policy CRs accept multi-statement Cedar with `@id` | **PASS** (D16 fixed) |
| MCP `approval_resolve` without values works | **PASS** (D13 fixed) |
| F8b SSE reconnect/resume on an ended run (not assigned; checked anyway) | **PASS** (D9 fixed) |

### D12 — the `/runs` route
`POST /v1/orgs/qa/projects/qa/workflows/f-expire/runs` (Idempotency-Key `f2e-rerun1`) → **200** `{"id":"01M4JRPAFAXAJ84QRHYWWE34HN","state":"pending",…}`. The first pass got 404 with an empty body. Every run below was started through this route.

### F2e — approval expiry fires its branch (D3, D5)
Workflow `f-expire`: `review` approval (assignee `user:nobody-f`, form requires `note`, timeout **45s**, `onFailure` timer `expired` 3s), then `after` echo `'{"text": "state:" + steps.review.state}'`. Run `01M4JRPAFAXAJ84QRHYWWE34HN` started 11:20:39.

- Approval `01M4JRPAM356TPC9PK3QK9KES9`: `expires_at 11:21:24.811998` (= step start + 45 s), and it **expired on its own**: `state expired`, `resolved_at 11:21:25.037261` — 0.23 s after the deadline. The first pass: still `open` 25 minutes past `expiresAt`, no `timers` row, nothing waking the run.
- `steps.review` → `failed` at 11:21:25.037 with `error: expired` (attempt 1 recorded).
- `steps.review.onFailure.expired` (timer 3s): running 11:21:25.095 → succeeded 11:21:28.338 — **the expiry branch fired**, and a 3 s timer took 3.24 s (first pass: 30 s for every timer).
- `steps.after`: succeeded, output `{"echo": {"text": "state:failed"}}` — `steps.review.state` is readable after a compensated failure (D5 fixed; the first pass wedged here with `Undeclared reference to 'steps'`).
- Run `succeeded` 11:21:41. **PASS.**

### F3b — waitEvent output is the event; a filter error doesn't block other waits (D6, D7)
`f-wait` (`wake`: waitEvent on `daimyo.qa.ext.f-wake`, filter `event.data.status == "wake"`; `done`: echo `'{"text": "got " + steps.wake.output.data.msg}'`) and `f-wait2` (`wake2`: same subject, filter `event.data.other == 1`). Runs `01M4JRV0YJJ4JNBT694BXMEDEB` / `01M4JRV136HGBQZN4V8VT1HTA6`, waits `01M4JRV14T6MZS5F9M2B9N785H` / `01M4JRV157YD61FXB9VNY4KC7E` both registered by 11:23:13.

- Event 1 `01M4JRV1RE1ECC3060DB5B344` published 11:23:38 on `daimyo.qa.ext.f-wake`, data `{"status":"wake","msg":"hello"}` — **no `other` key**, so `f-wait2`'s filter errors. Result: `f-wait`'s wait `matched_at 11:23:38.678` and `f-wait2`'s stayed unmatched. The erroring filter no longer aborts matching for the other wait (D7 fixed; first pass: neither matched, the message stayed unacked and was redelivered).
- `steps.wake` output **is the matched CloudEvent** (D6 fixed): `{"id":"01M4JRV1RE1ECC3060DB5B344","data":{"msg":"hello","status":"wake"},"time":"2026-10-10T11:23:27Z","type":"daimyo.ext.v1","source":"/orgs/qa/projects/qa","subject":"daimyo.qa.ext.f-wake","sequence":0,"datacontenttype":"application/json"}`.
- `steps.done` succeeded with `{"echo": {"text": "got hello"}}` — the successor read `steps.wake.output.data.msg` (the first pass died with `No such key: data` and wedged the run). Run `succeeded`.
- Event 2 `01M4JRV2EV261F7236B337144` (`{"status":"wake","msg":"hello-2","other":1}`) published 11:24:37 → `f-wait2`'s wait `matched_at 11:24:39.030`, `steps.wake2` output is that event, run `succeeded`. **PASS.**
- Note: no filter-error line was visible at INFO level in the server log for event 1 (the fix logs it and counts it as no match); the DB/behaviour evidence above is what confirms it.

### F4b — a step-start error fails the step, then retry/onFailure apply (D4, D5)
Workflow `f-fail`, run `01M4JRY68A8S4G621F2XQV5WAW` (started 11:24:57):

| Step | Attempt | State | Evidence |
|---|---|---|---|
| `steps.boom` (`input.missing.field`) | 1 | failed 11:24:57.603 | `CEL evaluation of steps.boom.agent.input failed: No such key: missing` — **a step row with the error now exists** (first pass: no row at all, run wedged `running`, `needs_advance=f`) |
| `steps.boom` | 2 | failed 11:24:59.868 | **retry applied**; attempt 2 started 2.26 s after attempt 1 = the declared 2 s backoff (first pass: 30 s) |
| `steps.boom.onFailure.compensate` | 1 | succeeded 11:25:12.880 | `{"echo": {"text": "compensated"}}` |
| `steps.after` | 1 | succeeded | `{"echo": {"text": "boom-state:failed"}}` — **steps visible after compensation** (D5 fixed) |
| `steps.admit` (input `{"text": 5}` vs the op schema) | 1 | failed 11:25:29.483 | `input does not match the schema of say` — task-admission refusal is also recorded as a failed attempt (the second D4 cause) |
| `steps.admit.onFailure.admitfail` | 1 | succeeded | `{"echo": {"text": "admit-compensated"}}` |
| `steps.fin` | 1 | succeeded | `{"echo": {"text": "fin:failed"}}` |

Run `succeeded` — both step-start error kinds now fail the step and let retry/`onFailure`/successors run instead of wedging the run. **PASS.**

### F5 — cancelling a run cancels its step tasks and pods (D2)
Workflow `f-cancel` (`slow`: echo `{"text":"slow","sleepMs":300000}`). Run `01M4JS102XN28C37DMW8DFQWB3` started 11:26:29; step task `01M4JS10BXA92GMTNMKJWFWRZX` running, pod `task-01m4js10bxa92gmtnmkjwfwrzx` 2/2 Running.

- 11:26:54 `POST /v1/workflow-runs/01M4JS102XN28C37DMW8DFQWB3:cancel` → **200** `{"state":"canceled","failure":"canceled"}`.
- `steps.slow` → `canceled`, `ended_at 11:26:54.283` (same instant as the run).
- The step task was **canceled through the task engine**: `cancel_requested=t`, task event sequence 5 `canceling` at 11:26:54.522 (first pass: `cancel_requested=f`, task and pod still running 90 s later).
- The pod was **gone by 11:27:06** (12 s after the cancel).
- Task row reached terminal `canceled` at 11:27:54 (60 s after the cancel — settled by the reaper once the pod was gone; the step and the pod were immediate).
- Second cancel → **409** `workflow run … is canceled, which is terminal`. **PASS.**

### F6b — triggers match the NATS subject (D8)
`f-trig` trigger (a): subject `daimyo.qa.ext.f-ci`, filter `event.data.status == "go"`, input `'{"text": "trig:" + string(event.data.n)}'`.

| Case | Publish | Result |
|---|---|---|
| Spoofed CE subject | 11:31:10, NATS subject `daimyo.qa.ext.f-other`, CE `subject` attr `daimyo.qa.ext.f-ci`, id `01M4JS2F5A09F0EE6F284FAFB2`, data `{status: go, n: 70}` | **no task** (checked through 11:34). The first pass fired `trig:7` off this spoof |
| Bogus CE subject, right NATS subject | 11:31:13, NATS subject `daimyo.qa.ext.f-ci`, CE `subject` attr `agents/whatever`, id `01M4JS2F90C39438D35D48F087`, data `{status: go, n: 71}` | task `01M4JS9Q5EZ2XERA80W6P9WK5F` `trig:71` **succeeded**, principal `trigger:daimyo.qa.ext.f-ci` (the first pass did not fire) |
| Task-state trigger | added trigger (b) subject `daimyo.qa.tasks.qa.f-echo.>` filter `event.data.state == "succeeded"`; seed task `01M4JSDQCBN9ZB7KAVKQ6634SF` (`f-echo.say`, `f6b-seed`) succeeded ~11:33:40 | task `01M4JSE7Z99ZTFBJ8XXN76GE4W` created 11:33:43, text `state:succeeded`, principal **`trigger:daimyo.qa.tasks.qa.f-echo.01M4JSDQCBN9ZB7KAVKQ6634SF.state`** — state-subject triggers now fire (the first pass: never) |

Matching is on the NATS subject the message arrived on. **PASS.**

### F7b — webhook replay and stale timestamps (D11), disposable install
The disposable install `daimyo-e2e-45c3a523` (org `e2e45c3a`) hit a **new defect on arrival** — see D-N1 below; it was fixed on main (`a72b797`) while I was testing and Main confirmed the hand-patched install could stay. Org patched with webhooks `ci` (hmacSha256, secret `orgs/e2e45c3a/webhooks/ci` = `<redacted>`, added as a static secret in the server ConfigMap) and `gl` (gitlabToken), server rolled. Requests to `POST http://127.0.0.1:18099/v1/orgs/e2e45c3a/webhooks/<name>` (port-forward to `daimyo-e2e-45c3a523-api`), no bearer token:

| Case | Response |
|---|---|
| valid `X-Daimyo-Timestamp: <now>` + `X-Daimyo-Signature: sha256=<HMAC-SHA256(key, "<ts>.<body>")>` | **200** `{"accepted":true,"eventId":"01M4JSS415PESDZ2RK84VX9BB5"}` |
| **replay of the identical request** | **409** `this webhook delivery was already accepted` (first pass: 200 + a second task and run) |
| **stale timestamp** (`now−600 s`, correctly signed) | **401** `the webhook timestamp is more than 5 minutes from the server clock` |
| future timestamp (`now+600 s`, correctly signed) | **401** same detail |
| missing `X-Daimyo-Timestamp` | **401** `webhook verification failed` (the header is now required) |
| wrong signature / signature over the original body but body+1 space | **401** `webhook verification failed` |
| different timestamp+body | **200**, new eventId `01M4JSS42VSVME71NCZKFG08NQ` (dedupe is per delivery, not per webhook) |
| gitlabToken valid → replay with the same `Idempotency-Key` | **200** `eventId 01M4JSRCEYD7K5GJ7VBWP7K2A8` → **409** `this webhook delivery was already accepted` |
| unknown webhook | **404** `webhook nope does not exist` |

The 409 comes from the JetStream duplicate ack on `Nats-Msg-Id webhook/<name>/<signature>` (TRIGGERS dedupes 15 min > 2× the 5-minute tolerance). **PASS.**

### D10 — step transitions take seconds, not 30 s
- Approval resolved 11:21:16.878 → the next step started 11:21:16.916 (**38 ms**; the first pass waited out the 30 s lease).
- 3 s timer: 3.24 s. 45 s approval timeout: fired 0.23 s late. 2 s retry backoff: 2.26 s.
- Every other step boundary in these runs was ≤0.4 s (`expired`→`after` 0.21 s, `compensate`→`after` 0.04 s, `after`→`admit` 0.21 s, `admitfail`→`fin` 0.12 s). The ~13 s an echo step takes is the Kata pod, not the engine. **PASS.**

### D15 — workflow/approval CloudEvent sequences increase
SSE on run `01M4JRPAFAXAJ84QRHYWWE34HN` (9 frames): `sequence` 1…9, one per event of the run — run pending 1, running 2, `steps.review` running 3, failed 4, `onFailure.expired` running 5, succeeded 6, `after` running 7, succeeded 8, run succeeded 9 (first pass: every workflow event had `sequence: 0`). The SSE `id` is the stream sequence, `sequence` is per-resource.
Approval events (outbox rows 2654/2660/2688/2700): `daimyo.approval.v1` open `sequence 1` → resolved/expired `sequence 2`. Outbox for qa: 0 unpublished, 0 failing. **PASS.**

### D14 — the approval form is in the approval document
`GET /v1/approvals?org=qa&assignee=user:nobody-f` → approval `01M4JRPAM356TPC9PK3QK9KES9` carries `"form":{"required":["note"],"properties":{"note":{"type":"string","minLength":1}}}`. MCP `approvals_list` shows `"form":{}` for the f-mcp approval. A resolver can now see which values are required (first pass: no `form` field anywhere). **PASS.**

### D13 — MCP `approval_resolve` without values
Over the **public** URL `https://daimyo.home.shdr.ch/mcp` with `X-Daimyo-Org: qa` (the first-pass Host 403 is gone): `initialize` 200 (rmcp 3.5.1); `tools/list` advertises `approval_resolve` with `required: [approvalId, decision]` and an optional `values`; `approval_resolve {"approvalId":"01M4JRPDV1CF2NKPCNNFPQCF1G","decision":"approve"}` **without `values`** → 200, `state resolved`, `values {}`, `resolvedBy user:service-account-daimyo-smoke` (first pass: 422 `null is not of type "object"`). Run `01M4JRPDRPAC6Z916QYR7SZKZ9` then succeeded. **PASS.**

### D16 — Policy CRs accept multi-statement Cedar with `@id`
Policy `f-workflows` applied with **two statements, both `@id`-annotated** (`@id("f-wf-engine") permit(… action in [Action::"workflow::start", …"workflow::read", …"workflow::cancel"] …)` and `@id("f-approval") permit(… approval::read/resolve …)`) → status `Ready` / `policy mirrored` (first pass: `unexpected token '@'`, and two statements → `unexpected token 'permit'`). Both statements were really evaluated: every workflow start/read/cancel and approval read/resolve above was authorized by them, and the audit rows cite the annotation ids — `workflow::start allow {f-wf-engine,h-smoke-workflows#0}`, `approval::read allow {f-approval,h-smoke-workflows#0}` (a bare statement gets the indexed `<name>#<n>` id, as documented). **PASS.**

### Incidental (not assigned)
- **D17** — workflow/approval decisions now reach the `audit` table (the rows quoted above); the first pass found none.
- **D9 / F8b** — SSE on the ended run `01M4JRPAFAXAJ84QRHYWWE34HN`: a plain reconnect replays all 9 frames and closes in <1 s; `?after=3` and `Last-Event-ID: 6` each resume from the right stream position (frames 13,14,15,16,19,20); `?after=99` (past the end) closes immediately with no frames and **no** `: stream error` / JetStream 10012. Fixed by `54a5761`/`cd4a39c`.

### D-N1 (new, found during this re-run; fixed on main while testing)
**Disposable installs crashlooped on `main` at `3862d45`**: `scripts/e2e-aether.sh --keep --tag main` (install `daimyo-e2e-45c3a523`) failed after "applying chart" — `daimyo-server` and the `migrate` job pods died with `StartError`: `failed to create containerd task … error mounting "…/volumes/kubernetes.io~secret/signer-keys" to rootfs at "/etc/daimyo/signer": … mkdirat(…rootfs/etc/daimyo, "signer", 0o755): Read-only file system (os error 30)`. Cause: `values-e2e.yaml` mounts the `daimyo-e2e-signer` Secret at `/etc/daimyo/signer`, nested under the read-only `config` emptyDir mounted at `/etc/daimyo`, and the distroless image has no such directory, so runc cannot create the mountpoint. Migrations never ran (job `BackoffLimitExceeded`), the server exited with `relation "orgs" does not exist`, and the install wedged at "waiting for agent echo". Introduced by `4fe6a9b`; **fixed on main by `a72b797`** (signer keys now at `/etc/daimyo-signer`) while this re-run was in flight — RerunK hit the same wall. Workaround used here: patched the deployment/job mountPath and the ConfigMap `pemDir` to `/signer`, recreated the migrate job (`f-migrate-rerun`, Complete in 6 s), server rolled out healthy.

### Cleanup (re-run)
- prod `org-qa`: all six runs terminal (`f-expire`, `f-mcp`, `f-wait`, `f-wait2`, `f-fail` succeeded; `f-cancel` canceled); no orphan task pods in `qa-tasks`. Deleted Workflows `f-expire`, `f-mcp`, `f-wait`, `f-wait2`, `f-fail`, `f-cancel`; Agents `f-echo`, `f-trig`; Policy `f-workflows`; pod `f-nats-pub` in `daimyo-system`. Mirror deletes confirmed: `agents`/`workflows`/`policies` rows for `f-%` in org qa = 0 (no trigger-neutralizing dance needed anymore — CR deletes really remove the rows).
- disposable: namespaces `daimyo-e2e-45c3a523`, `org-e2e45c3a`, `e2e45c3a-tasks`, Org `e2e45c3a`, ClusterRoleBinding `daimyo-e2e-45c3a523-server`, GitLab deploy token 69 (`daimyo-e2e-45c3a523`) all deleted. Shared CRDs untouched.

## Stabilization re-test 2026-10-10 (280b110)

Tester: StabFG, 17:05–17:40 UTC. Prod server verified at the 280b110 build: `daimyo-server@sha256:ad56e4ae39114056fb20bf2ea61c2b3efd49d9256fe1cbca82ea35bf0ab20c63` (= `280b11081fd18ba24b606ad2aedf21dc58ac38c2`). Echo steps only — no model was used. All CRs `sf-`-prefixed, labelled `daimyo.shdr.ch/instance: daimyo` + `daimyo.shdr.ch/campaign: e2e`, in `org-qa`; Policy `sf-workflows` (three `@id`-annotated statements: User workflow::start|read|cancel, User approval::read|resolve, Service trigger::start|read); Workflows `sf-pipe` (two echo steps with CEL between them), `sf-approve` (approval + condition branch + 2 s timer) and `sf-trigwf` (trigger on `daimyo.qa.ext.sf-go`). Prod NATS publishes ran from pod `sg-nats-pub` (`natsio/nats-box`) in `daimyo-system` labelled `app.kubernetes.io/name: daimyo`, `app.kubernetes.io/component: migrate`, connecting as user `org-qa` to `nats://daimyo-nats:4222`.

| Check | Result |
|---|---|
| Workflow/approval CloudEvent `subject` is the resource path (80e005e, J-D14) | **PASS** |
| D-H17: a run whose advance lease expired is adopted (4074957) | **PASS** (disposable install) |
| D-N1: a disposable install of 280b110 comes up clean | **PASS** (incidental) |

### 80e005e — CloudEvent subject is the resource path

The first pass recorded every workflow event's CloudEvent `subject` as the NATS subject (D15); the re-run fixed the sequences but the envelope `subject` stayed the NATS subject (J-D14). On 280b110 the envelope `subject` is the resource path while the NATS routing key is unchanged.

**SSE** on run `01M4KCP8FZBA1JCATYHAE9AVK5` (`sf-pipe`, input `{"topic":"kumquat"}`, started 17:10:09, `succeeded` in 24 s with output `echo:word kumquat`), 7 frames:

| type | subject | sequence |
|---|---|---|
| `daimyo.workflow.run.v1` | `workflows/sf-pipe/runs/01M4KCP8FZBA1JCATYHAE9AVK5` | 1, 2, 7 |
| `daimyo.workflow.step.v1` | `…/steps/steps.first` | 3, 4 |
| `daimyo.workflow.step.v1` | `…/steps/steps.ask` | 5, 6 |

**Outbox** (all `published_at` set — the outbox drained) for the three runs, NATS routing key vs envelope subject:

| NATS subject (routing key, unchanged) | envelope `subject` |
|---|---|
| `daimyo.qa.workflows.qa.sf-pipe.<run>.state` | `workflows/sf-pipe/runs/<run>` |
| `daimyo.qa.workflows.qa.sf-pipe.<run>.step.steps.first` | `workflows/sf-pipe/runs/<run>/steps/steps.first` |
| `daimyo.qa.workflows.qa.sf-approve.<run>.step.steps.route.then.ok` | `workflows/sf-approve/runs/<run>/steps/steps.route.then.ok` |
| `daimyo.qa.approvals.01M4KCQ86QJ2QSGM2MZFS1NH8V` | `approvals/01M4KCQ86QJ2QSGM2MZFS1NH8V` |

Approval `01M4KCQ86QJ2QSGM2MZFS1NH8V` (`sf-approve` run `01M4KCQ7ZMT7W0PD462AT90F9D`): open `sequence 1` → resolved `sequence 2`, both with envelope subject `approvals/<id>`; the run then succeeded through the `then` branch. Nested step paths keep their dots (`steps.route.then.ok`).

**Trigger-started run**: event `01M4KDSFGO1BG00000000000001` (`{"go":true,"n":9}`) published on `daimyo.qa.ext.sf-go` → run `01M4KDYYMC8GAN1NJPNEZM3J29`, principal `trigger:daimyo.qa.ext.sf-go`, `succeeded`; its 5 events carry `workflows/sf-trigwf/runs/<run>` and `…/steps/steps.only`, sequences 1–5, all published.

**Live JetStream frames** (direct reads from `WORKFLOWS-qa` via `$JS.API.STREAM.MSG.GET`, not just the outbox): stream seq 140 `daimyo.qa.workflows.qa.sf-pipe.<run>.step.steps.first` → body `type daimyo.workflow.step.v1, subject workflows/sf-pipe/runs/<run>/steps/steps.first, sequence 4`; seq 145 → run event subject `workflows/sf-approve/runs/<run>`; seq 150 → `…/steps/steps.route`. The bytes on the stream match the outbox.

**PASS.**

### D-H17 — an expired advance lease is adopted (4074957)

Disposable install `daimyo-e2e-dee280b1` (`scripts/e2e-aether.sh --keep --id dee280b1 --tag 280b11081fd18ba24b606ad2aedf21dc58ac38c2`), org `e2edee28`, project `marrow`. The script's own probes went green first (`E2E GREEN: task1 succeeded, kata verified, no secret in agent, sweep done, adoption succeeded`), and the resolved server image is exactly the prod digest `sha256:ad56e4ae…`. Workflow `sfg-drill` (one echo step, `sleepMs: 60000`) plus Policy `sfg-drill-pol` permitting `user:e2e`.

The pre-fix failure was a run whose advance never committed: the claim cleared `needs_advance` and left a lease that then expired, and nothing ever revisited it, so the run stayed `pending` forever. Reproduced by injecting exactly that state into a live run and watching the engine:

| run | injected state | observed |
|---|---|---|
| `01M4KDRD90ENXNPVF6YKXTM2NJ` | `needs_advance=f`, `lease_owner='dead-replica'`, `lease_expires_at` one minute in the past (17:27:51, injected 17:28:51) | adopted within one poll: by 17:28:51+≤25 s the lease was claimed and released (`lease_owner` and `lease_expires_at` both cleared); the step ran and the run `succeeded` at 17:30:03 |
| `01M4KDVK3F3ZPWSTGDGQZT89WB` | `needs_advance=f`, `lease_owner='live-replica'`, `lease_expires_at` one hour ahead | **untouched** after 30 s — a live lease is never taken. Released afterwards; the run then `succeeded` |

Both halves of the claim predicate are therefore live: an expired lease is the only trace the engine needs to adopt a run whose flag was cleared, and a lease that has not expired is left alone. (Before 4074957 the first row would have stayed `running` indefinitely.)

Two kills of the install's server pod mid-workflow were also exercised. A manual kill cannot reliably land inside the advance transaction — the echo step's admission commits in the same second the run starts — so both landed just after the commit, and both runs still completed (`01M4KDJCEQDB5EJ0XEP9DBDSN9` and `01M4KDQD3Q13YAFDTWZ84KXVKY`, each `succeeded`, one step task each, no duplicates). The second kill's server log shows the task-engine side of the same story: `adoption scan candidates: 1` then `adopted task 01M4KDQD96X13DE0SS4ARA6XA7 state: Admitted` from the dead replica's lease.

**PASS.**

### D-N1 — incidental

The disposable install came up with no intervention: migrations completed, the server rolled out healthy, and the script's probes passed. The signer-keys mount failure that crashlooped installs at `3862d45` (D-N1, fixed by `a72b797`) does not reproduce on 280b110.

### Cleanup (stabilization re-test)
- prod `org-qa`: all four runs terminal (`sf-pipe`, `sf-approve`, `sf-trigwf` succeeded; the approval resolved). Deleted Workflows `sf-pipe`, `sf-approve`, `sf-trigwf` and Policy `sf-workflows`. Mirror deletes confirmed: `agents`/`workflows`/`policies` rows for `sf-%`/`sg-%` in org qa = 0, and no live task of mine remains. Pod `sg-nats-pub` deleted from `daimyo-system`.
- disposable: namespaces `daimyo-e2e-dee280b1`, `org-e2edee28`, `e2edee28-tasks`, Org `e2edee28`, ClusterRole and ClusterRoleBinding `daimyo-e2e-dee280b1-server`, and GitLab deploy token 82 all deleted (token confirmed gone from the active deploy-token list; no namespace, Org or ClusterRole matching the install remains). Shared CRDs untouched.
