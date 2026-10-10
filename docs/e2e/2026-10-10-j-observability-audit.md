# E2E area J: observability, audit, archive, events (spec §12, §15)

Tester: CampaignJ. Date: 2026-10-10 (UTC 01:45–02:20). Prod server commit 53ef50e
(`daimyo-server@sha256:bf21140b…`), org `qa`. Disposable install `daimyo-e2e-fa0afc46`
(org `e2efa0af`, `scripts/e2e-aether.sh --keep --tag 53ef50e0691a92a7370a1c65616ed0ed77f31f20`, E2E GREEN).

Objects created in `org-qa` (all labelled `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`):
Agents `j-echo` (echo-agent `sha256:fcc30586…`, op `say`), `j-strict` (same image, output schema
`required: [neverPresent]`), `j-omp` (harness omp, `moira/flash`, sessions enabled), SandboxClass `j-shell`,
Policy `j-smoke-sandbox`, Workflow `j-wf` (agent → approval → condition → agent). All deleted at the end.

Helpers: `/tmp/j-api.sh` (curl + fresh `daimyo-smoke` token), metrics scraped through the API-server
pod proxy `kubectl get --raw /api/v1/namespaces/daimyo-system/pods/<pod>:9090/proxy/metrics`, NATS read via
`kubectl port-forward svc/daimyo-nats` + `natscli`, S3 via aws CLI with `daimyo-system/daimyo-s3`
credentials, Loki/Tempo via Grafana datasource proxy with `grafana_sa_token`.

## Results

| ID | Check | Result |
|---|---|---|
| J1 | Task archive (echo ok/timeout/cancel, failed, harness, session turns) | **PASS** for terminal archive; **FAIL** for session transcript archive and post-terminal artifacts |
| J2 | Audit coverage, hash chain, tamper detection, export | **FAIL** |
| J3 | §15.4 metrics present and moving; failing rows 0 | **FAIL** (7 of 12 never sampled; double counting; spend in cents) — failing rows = 0 PASS |
| J4 | Traces reach Tempo, server + sidecar spans join | **FAIL** |
| J5 | Logs correlate by task id; no secrets | **PASS** (correlation, no secrets) with **FAIL** on §15.4 field names |
| J6 | Every subject family publishes; outbox drains; streams per org | **PASS** (with minor event-envelope defects) |

---

## J1 — Task archive

Tasks created 01:55:08Z (`POST /v1/orgs/qa/projects/qa/agents/<a>/operations/<op>/tasks`, Idempotency-Key set):

| Task | Agent / input | Final state (API) | Archive prefix |
|---|---|---|---|
| 01M4HRATG0N3Z4HQVTVF2DAAH7 | j-echo `{"text":"j1-ok"}` | succeeded | `tasks/qa/j-echo/2026/10/01M4HRATG0N3Z4HQVTVF2DAAH7/` |
| 01M4HRATM31GQTWYCJDVFNGZGZ | j-echo `{"sleepMs":60000}`, `deadline: 20s` | timed_out / timeout | `tasks/qa/j-echo/2026/10/01M4HRATM31GQTWYCJDVFNGZGZ/` |
| 01M4HRATQXFA937B16Y6NSW6P4 | j-echo `{"sleepMs":180000}` then `:cancel` | canceled / canceled | `tasks/qa/j-echo/2026/10/01M4HRATQXFA937B16Y6NSW6P4/` |
| 01M4HRATVC51FAFDF5JDX8CPPT | j-strict | failed / start (qa-tasks ResourceQuota exhausted by parallel testers; still a failed terminal task) | `tasks/qa/j-strict/2026/10/01M4HRATVC51FAFDF5JDX8CPPT/` |
| 01M4HRAVFRB5VV2WD6KMWKEPVP | j-omp `{"prompt":"Reply with exactly the word PONG…"}` | succeeded, result `{"text":"PONG"}` | `tasks/qa/j-omp/2026/10/01M4HRAVFRB5VV2WD6KMWKEPVP/` |

Every prefix holds `events.jsonl`, `input.json`, `result.json`, `task.json`. A script (`/tmp/j/cmp.py`) compared
each archive with `GET /v1/tasks/{id}` and `GET /v1/tasks/{id}/events` (SSE):
`state`, `failure_reason`, `result`, `ended_at` equal the API; `input.json` equals `task.json.input`;
`events.jsonl` equals the SSE stream event-for-event (same ids, same payloads) and sequences are contiguous
1..n; NATS `TASKS-qa` subject `daimyo.qa.tasks.qa.j-echo.01M4HRATQXFA937B16Y6NSW6P4.{state,event}` carries the
same six event ids (`01M4HRATQXG1S37XPXCX8SHGP7 … 01M4HRCWPC4NWKGR0V7H0VKREE`). All five: all checks True.
`task.json` has the task row, revision `{id, content_hash}` (fingerprint), resolved config (`{"model":"moira/flash"}`
or the full harness config), grants without secrets (`daimyo_api`, `models` with `external_ref` hash only),
cost, timings, failure reason. Minor inconsistency: `cost` is `{"usd":0.0}` for succeeded/failed but `{}` for the
timed-out and canceled tasks.

Session turns: session `01M4HRHH639P4R0YATTS93HTDG` on `j-omp` (2 turns; turn 2 answered `ZEBRA-42`, so the
context carried), then `:close`. Each turn is archived as a task
(`tasks/qa/j-omp/2026/10/01M4HRHMRCCV9VN76X7X4ZG138/`, `…/01M4HRK45Z3S4AVDKWZHMYDJNB/`). **No session-level
transcript object exists**: `aws s3 ls s3://daimyo-qa/` shows only `datasets/ tasks/ audit/`; nothing under
`sessions/` after close, and none for the other closed sessions of e-chat/h-chat. The code has no session
transcript archive writer (`grep -ri transcript` only finds the resume payload and the type docs); only
`sessions/<project>/<agent>/<id>/workspace-<n>.tar.zst` exists for cold snapshots. → FAIL (defect J-D7).

Post-terminal artifact: `PUT /v1/tasks/01M4HRATG0N3Z4HQVTVF2DAAH7/artifacts/j-late.txt` at 02:06Z, 14 min after
the task succeeded → `200 {"key":"tasks/qa/j-echo/2026/10/01M4HRATG0N3Z4HQVTVF2DAAH7/artifacts/j-late.txt","size":15}`.
The object lands but `events.jsonl`/`task.json` (written 01:55:23) are never rewritten, so the archive no longer
matches the event stream. Same for A's task `01M4HR3G5RBWTRQAEXZ75DA3JF`: NATS has seq 6
`daimyo.task.artifact.v1 {"name":"h.txt"}` at 01:51:36, the archive's `events.jsonl` stops at seq 5 (01:51:24). (J-D8)

## J2 — Audit

**Coverage.** `select action, decision, count(*) from audit group by 1,2` at the end of the run:
`agent::invoke allow 165 / deny 13`, `task::cancel 20`, `session::create 13`, `session::close 13`,
`dataset::write 6`, `artifact::write 2`. My task creates are rows 60–64 and my cancel is row 66
(`task::cancel agents/j-echo/tasks/01M4HRATQXFA937B16Y6NSW6P4`). **Never audited**:
- attestation POST: the server logged 6× `POST /v1/orgs/qa/attestations 200` since the 01:43 restart, 0 audit rows;
- approval resolve: I resolved `01M4HSE7W7B5DQG8104DH7EQXK` (accept, 200, run `01M4HSCD2RDYY1SXNQNKV8SDTE`
  succeeded); five other resolved approvals exist in `approvals`; 0 `approval::*` rows;
- workflow run start/cancel: 0 rows;
- sandbox create/exec/delete (17× `POST /v1/orgs/qa/sandboxes 200`, `DELETE 204`) and Cedar 403 denials
  (2× sandbox create 403, 3× `GET /v1/approvals 403`): 0 rows. The only `deny` rows are admission limit/budget
  rejections (`admission.rs:187/237`). CampaignG filed the sandbox part as G-D11.
(J-D2)

**Hash chain verification.** There is no verify API or CLI (no audit route in `/v1/openapi.json`, nothing in
`daimyoctl`); the only verifier is the daily export job (`audit_export_loop`, 00:15 UTC). Its run on 2026-10-10
00:15Z (Loki, both replicas):
`"audit day exported","org":"personal","day":"2026-10-09","records":8,"broken":"Some(Broken { index: 0, id: 1, reason: \"hash does not match the record\" })"`.
The untampered production chain fails its own verification at the first record.

Root cause, reproduced offline (`/tmp/j-verify.py`, a re-implementation of `chain_hash`/`canonical_record`):
for all 20 prod rows that existed then (personal 1–11, qa 12–20), `prev_hash` links are correct and the stored hash
matches **only** when `detail` keys are in insertion order (`revision` before `run`/`task`). The DB returns
jsonb order (`{"task":…, "revision":…}`), and serialising that gives a different string, e.g. row 1:
`…"detail":{"run":"01M4H2NGHPFQ9NEEDFEG8HJFX1","revision":"r-1"}}` → hash ≠ `2e9fdaa8…`. `serde_json`'s
`preserve_order` feature is on in the server build (`cargo tree -p daimyo-server -e features -i serde_json`:
`serde_json feature "preserve_order"` ← `cedar-policy-core v4.13.0`), so `json!` keeps insertion order, and the
"canonical JSON" depends on map order. Every row whose `detail` has more than one key in non-jsonb order
(every `agent::invoke` row) breaks verification. (J-D1, major)

**Tamper test (disposable install `e2efa0af`).** 5 audit rows (ids 1–5, all `agent::invoke`). Offline verifier
before: all links ok, all hashes match (insertion order). As the application role `daimyo_engine`:
`update audit set resource='agents/echo/marrow/operations/TAMPERED' where id=3` → `UPDATE 1`;
`delete from audit where id=4` → `DELETE 1`. Verifier after: `3 … hash: NO-MATCH`, `5 … PREV-MISMATCH`, so the chain
does detect the edit and the deletion. But:
- Daimyo itself cannot be asked to verify (daily job only), and its verifier already reports every org broken at
  index 0 (above), so a real tampering would look the same as normal operation;
- both app roles have `UPDATE, DELETE` on `audit` (`information_schema.role_table_grants`: `daimyo_api` and
  `daimyo_engine` → DELETE/INSERT/SELECT/UPDATE; migration `0003_audit_ledger.sql` `GRANT SELECT, INSERT, UPDATE, DELETE ON audit`).
  The table is not append-only at the DB level, and the hash is unkeyed, so anyone holding an app DB credential
  can rewrite a row and recompute every later hash. (J-D3, minor)

**Export.** `s3://daimyo-personal/audit/2026/10/09.jsonl` (8 records, ids 1–8, written 2026-10-10T00:15:00Z),
`s3://daimyo-seven30/audit/2026/10/09.jsonl` (0 bytes, 0 records). `qa` was created 2026-10-10 01:36Z, so it gets its
first export on 2026-10-11 00:15Z (not observable in this run). The earlier `audit export failed` warnings (Loki, 18 lines at
00:15Z, `PUT https://s3.seaweed.home.shdr.ch/daimyo-e2e/… 403`) were all for leftover disposable orgs
(`e2e2f824`, `e2e49221`, … `e2efa95a`) that the previous server build had in its `orgs` table. None for prod orgs;
those orgs are gone now (`orgs` = personal, qa, seven30). Both replicas run the export (two `audit day exported`
lines per org, 00:15:00.108 and .112), so each day's object is written twice with no lock (J-D9, minor).

## J3 — Metrics

Scraped both replicas before (`m0`), after the J1 tasks (`m2`), with a live sandbox (`m1`), with an open approval (`m6`),
and at the end (`m7`). Every §15.4 family has a `# TYPE` line (12/12; `render()` adds empty stubs).
Samples:

| Metric | Samples ever seen | Notes |
|---|---|---|
| tasks_total | yes | moved for j-echo/j-strict/j-omp |
| task_duration_seconds | yes | |
| active_tasks | yes | refreshed from the store on scrape |
| outbox_failing_rows | yes | `{org=personal,qa,seven30} 0` on every scrape: PASS |
| spend_usd_total | yes | **value is integer cents**: c-probe 4+1=5 against ledger $0.047; sub-cent spends (d-omp $0.0012, c-http1 $0.0044) never counted |
| admission_rejections_total | **never** | 13 tasks `rejected` (12 limits, 1 budget) in `tasks`; counter only called from `session/mod.rs` |
| lease_adoptions_total | **never** | 6 `adopted task` log lines since the restart; `observe_adoption` has 0 callers |
| outbox_lag_seconds | **never** | 1982 outbox rows published; `observe_outbox_lag` has 0 callers |
| trigger_consumer_pending | **never** | `set_trigger_pending` 0 callers |
| workflow_steps_total | **never** | j-wf ran 4 steps; `observe_workflow_step` 0 callers |
| approvals_open | **never** | approval `01M4HSE7W7…` open at the `m6` scrape; `set_approvals_open` 0 callers |
| active_sandboxes | **never** | sandbox `01M4HRQTJHB6F9DSFQYCYYS2EE` ready at the `m1` scrape; `set_active_sandboxes` 0 callers |

(J-D4, major; spend units J-D5, minor.)

**Double counting across replicas.** After J1, `daimyo_tasks_total{agent="j-echo",reason="canceled"}` and
`{reason="timeout"}` were 1 on **both** pods (5bv5n and 5pvsp), so `sum()` = 2 for one task each. Logs: 5pvsp
`"adopted task","task":"01M4HRATQXFA937B16Y6NSW6P4","state":"Canceling","lease_owner":"Some(\"daimyo-server-5ccfb44f9-5bv5n-1\")"`
at 01:56:16 while 5bv5n was still supervising (its `supervision ended` came at 01:56:45). Same for
`01M4HRATM31GQTWYCJDVFNGZGZ` (adopted 01:55:59). 5 of 6 `adopted task` lines were in state Canceling. CampaignA
found the root cause: `await_agent_stop` (the cancel grace loop) never renews the lease. Effect for J: canceled and
timed-out tasks count twice in `tasks_total`/`task_duration_seconds`, and their archive is written twice. (J-D6)

Not scraped: Prometheus has no `daimyo_*` series and no target in `daimyo-system` except CNPG
(`count by (job)(up{namespace="daimyo-system"})` → `daimyo-system/cnpg` only); the server pod has no scrape
annotation, and there is no ServiceMonitor/PodMonitor. (J-D11, minor, aether deployment)

## J4 — Traces

- Task pod `task-01m4hratg0n3z4hqvtvf2daah7` (watch capture): `runtimeClassName: kata`, agent env
  `TRACEPARENT=00-882167af3e3542953a75d5da66e30344-33298a7786e5d51e-01`; the `daimyo-sidecar` container has no env
  at all (no OTEL settings).
- Tempo (`/api/traces/882167af3e3542953a75d5da66e30344`) → 404. `service.name` values in Tempo: `celld, colonyd,
  deskplane-mcp, mnemo`. No daimyo service. TraceQL `{resource.service.name=~"daimyo.*"}` over 24 h → `[]`.
- Prod config: `[otel]` is empty (aether `daimyo.tf:411` `otel = { endpoint = null }`).
- Disposable install with `[otel] endpoint = "http://otel-daemonset-opentelemetry-collector.observability.svc.cluster.local:4318/v1/traces"`
  added to its ConfigMap and the server restarted: the server logs
  `"global tracing subscriber already installed; otlp layer skipped"` (`wiring.rs:842-844`; `main.rs:133-140`
  already called `tracing_subscriber::fmt()….init()`). After 3 echo tasks (01M4HS3EFK…, 01M4HS3EJY…, 01M4HS3ENG…,
  all succeeded), Tempo still had no daimyo service. **The OTLP exporter can never be installed.**
- Code: `TraceContext::from_env()` makes a new random traceparent on every call when the server has no
  `TRACEPARENT` env (it has none: the container env is `[]`). It is called separately for the pod env
  (`supervisor.rs:985`), the A2A request (`:195`), and the adopter's resubscribe (`:252`), so the pod's
  TRACEPARENT and the A2A `traceparent` header are unrelated ids, and no server span carries them. The sidecar
  has no OpenTelemetry code (`grep -i otel|opentelemetry|traceparent bins/daimyo-sidecar` → nothing), so there are
  no "sidecar spans per proxied call".
→ FAIL (J-D10, major).

## J5 — Logs

- Correlation: `grep 01M4HRATQXFA937B16Y6NSW6P4` across both replicas returns the cancel request, the
  supervisor/adoption lines (`"task":"01M4HRATQXFA937B16Y6NSW6P4"`), and the end of supervision on both pods. Failed-start
  cause is in the log (`"task failed to start","task":"01M4HRATVC51FAFDF5JDX8CPPT","error":"…exceeded quota: namespace-quota…"`).
  The sidecar logs (Loki, pod `task-01m4hratg0n3z4hqvtvf2daah7`) carry `"task":"01M4HRATG0N3Z4HQVTVF2DAAH7"`. PASS.
- Secrets: 6987 server log lines: real `sk-` keys 0 (the 9 regex hits were `task-01m4…` pod names), `Bearer <token>`
  0, JWT `eyJ….eyJ` 0, `hvs.` 0, `X-Amz-Signature` 0, `password=`/`secret=` 0. Loki over 3 h for
  `k8s_namespace_name="qa-tasks"` (agent + sidecar logs) and `daimyo-system`: 0 matches for each pattern. PASS.
- §15.4 fields: field-key census over all lines: `task` (126), `agent` (9), `org` (7); **no `task_id`, `project`,
  or `trace_id` key anywhere**, and `http request` lines (1896) carry only `request_id/method/path/status`
  (task id only inside `path`). → FAIL on log schema (J-D12, minor).

## J6 — Outbox, subjects, streams

- Streams (natscli `stream ls`/`info`): `AUDIT-qa [daimyo.qa.audit]`, `TASKS-qa [daimyo.qa.tasks.>, daimyo.qa.sessions.>, daimyo.qa.sandboxes.>]`,
  `WORKFLOWS-qa [daimyo.qa.workflows.>, daimyo.qa.approvals.>]` (limits, max_age 720 h, dup window 120 s),
  `TRIGGERS-qa [daimyo.qa.ext.>]` workqueue, max_age 168 h. The same four exist for personal and seven30. Matches §12.2.
- Families observed in NATS for my resources:
  - tasks: `daimyo.qa.tasks.qa.j-echo.<id>.state` / `.event` (above);
  - sessions: `daimyo.qa.sessions.qa.j-omp.01M4HRHH639P4R0YATTS93HTDG` (hot 01:58:48, closed 02:00:11);
  - sandboxes: `daimyo.qa.sandboxes.01M4HRQTJHB6F9DSFQYCYYS2EE` creating → ready → deleting → deleted (create, exec `sh -c 'echo j-exec-ok; id -u'` → `10001`, delete);
  - workflows: `daimyo.qa.workflows.qa.j-wf.01M4HSCD2RDYY1SXNQNKV8SDTE.state` + `.step.steps.{first,gate,second}` (run succeeded, output `after j6`);
  - approvals: `daimyo.qa.approvals.01M4HSE7W7B5DQG8104DH7EQXK` open → resolved (accept);
  - audit: `AUDIT-qa` 113 messages = 113 `audit` rows for qa (checked at 02:03Z).
  (The workflow part had to wait for the WorkflowCrdFix rollout. The run route is `POST …/workflows/{workflow}/tasks`:
  the `/runs` path in `/v1/openapi.json` returns 404 with an empty body; this belongs to Area H.)
- Outbox after activity: `select count(*) filter (where published_at is null)…` → `0 unpublished, 0 failing, 1982 total`;
  last 3 h per family: tasks 1379, workflows 152, sandboxes 76, sessions 26, approvals 23, audit 221 (qa), all published.
  The old `daimyo.personal.runs.*` rows (pre-rename) were retired by an operator at 00:10:33 (`published_at` identical).
- Event envelope findings (J-D13, minor):
  - `sequence` is 0 on every sandbox, workflow, step and approval event, and 1 on both session events (hot and closed).
    §12.1 says "per-resource event sequence".
  - The sandbox `ready` event has `"class":""`.
  - Session CloudEvents use the NATS subject as `subject` (`daimyo.qa.sessions.qa.j-omp.<id>`) instead of the
    resource path (`agents/j-omp/sessions/<id>`).
  - `GET /v1/sessions/{id}/events` makes up its session events at read time: seq 11–14 got new ids and times on each
    request (`01M4HRMX0B…` at 02:00:38, then `01M4HRQEHJ…` at 02:02:02), and the turn events have `"turn":"<session id>"`.
    Their ids never match the NATS events (`01M4HRHH6ZB9…`, `01M4HRM2CWT7…`), so consumers cannot deduplicate.

## Defects

| ID | Severity | Title |
|---|---|---|
| J-D1 | major | Audit hash chain never verifies: canonical JSON depends on map order (serde_json preserve_order via cedar-policy-core), DB jsonb reorders `detail` |
| J-D2 | major | Audit misses attestation post, approval resolve, workflow runs, sandbox ops, and Cedar denials |
| J-D3 | minor | `audit` is not append-only: app roles hold UPDATE/DELETE; no on-demand verify API/CLI |
| J-D4 | major | 7 of 12 §15.4 metrics are never updated (no callers) |
| J-D5 | minor | `daimyo_spend_usd_total` counts integer cents; sub-cent spend dropped |
| J-D6 | major | Canceling tasks adopted by the second replica → terminal processing twice (metrics double-count, archive written twice) — root cause filed by A |
| J-D7 | minor | Closed sessions have no transcript archive object |
| J-D8 | minor | Artifacts accepted after terminal state; archive events.jsonl/task.json not updated |
| J-D9 | minor | Daily audit export runs on every replica (no lock) |
| J-D10 | major | No traces: OTLP layer skipped even when configured; traceparent regenerated per call; sidecar has no tracing; prod otel endpoint null |
| J-D11 | minor | Daimyo metrics not scraped by aether Prometheus |
| J-D12 | minor | Logs lack `task_id`, `project`, `trace_id` fields (§15.4) |
| J-D13 | minor | Event envelopes: sequence 0/1 constant, empty class, session subject = NATS subject, session SSE ids not stable |

## Cleanup

Deleted from `org-qa`: Agents j-echo, j-strict, j-omp; SandboxClass j-shell; Policy j-smoke-sandbox; Workflow j-wf
(`kubectl get … | grep /j-` → none). Sandbox 01M4HRQTJHB6F9DSFQYCYYS2EE deleted via API; session 01M4HRHH639P4R0YATTS93HTDG closed.
Disposable install: namespaces daimyo-e2e-fa0afc46, org-e2efa0af, e2efa0af-tasks; Org e2efa0af; ClusterRole and
ClusterRoleBinding daimyo-e2e-fa0afc46-server; GitLab deploy token 62. All verified gone. Shared CRDs untouched. Port-forwards and watchers stopped.
Incidentally, during the 02:11Z prod outage (caused by Agent d-bad-tpl, not by J) I deleted and re-applied my own j-wf as a precaution.

---

## Re-run 2026-10-10 (e7be2e6)

Tester: RerunJ. Window 11:09–12:12 UTC. Prod: server/migrate image
`daimyo-server@sha256:d989b37cb5006da3b48da3c2774b8981deab6bd2eec28dc0eb08b8e526a8242c` (e7be2e6),
sidecar `daimyo-sidecar@sha256:25f4569fb9b95632dea0ea8f8f6976a9afbe67545ed7a3f96e3700e1f84b61f4`,
migrations at 0016 (pod `daimyo-migrate-0016-hcmqp` logged `"audit chain rehashed to canonical JSON","rows":284`
at 10:10:35Z), NATS per-org accounts (streams `AUDIT-qa/TASKS-qa/WORKFLOWS-qa/TRIGGERS-qa` recreated 10:58:53Z),
org `qa`, Prometheus now scrapes job `daimyo-system/daimyo` (2 targets up).
No disposable install: the GitLab registry was down for an operator-run metadata migration
(`https://registry.gitlab.home.shdr.ch/v2/` → 502 from 11:57Z through the end of this run at 12:12Z), so
`scripts/e2e-aether.sh` could not resolve or pull images. The two checks that needed one (the kill/adoption
drill and an `UPDATE`/`DELETE` attempt as the app role) are recorded as blocked below; prod was not tampered with.

Objects created in `org-qa` (all labelled `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`):
Agents `j-echo` (echo, op `say`), `j-omp` (harness omp, moira/flash, budgetUsd 0.25, maxTurns 4, sessions),
`j-qecho` (project j-quota), `j-qompb` (project j-budget, models grant 0.25); Projects `j-quota`
(`quotas.concurrentTasks: 1`), `j-budget` (`budget.monthlyUsd: 0.001`); SandboxClass `j-shell`; Policies
`j-smoke-sandbox`, `j-audit-admin` (`audit::verify`); Workflows `j-wf` (agent → approval → agent),
`j-wf-deny` (approval assigned to `user:qa-nonexistent`). NATS reader pod `j-nats-reader` in `daimyo-system`
(labels `app.kubernetes.io/{name,instance}: daimyo`, `component: migrate`, image nats-box 0.19.3, creds from
Secret `daimyo-nats-auth` user `org-qa`) subscribed to `daimyo.qa.>` (8442 lines captured). All deleted at the end.

| ID | Check | Result |
|---|---|---|
| J1r | Session transcript archive; late artifact refused | **PASS** |
| J2r | Audit chain verifies (API + offline); append-only; coverage; export once | **PASS** (export once **BLOCKED(time)** — next tick 2026-10-11 00:15Z) |
| J3r | §15.4 metrics move; spend sub-cent USD; no double counting | **PASS** for 6 of the 7 formerly-silent metrics; `lease_adoptions_total` **BLOCKED(infra)** — no adoption in prod since the 11:02Z restart and the registry outage blocked the kill drill |
| J4r | Traces in Tempo, server + sidecar spans joined | **PASS** |
| J5r | Logs carry task_id/org/project/agent/trace_id | **PASS** (observation: one line is logged outside the task span) |
| J6r | CloudEvent sequences, subjects, session event log | **PASS** with a new minor defect (J-D14: workflow/approval `subject` is still the NATS subject) |

### J2r — Audit

**Chain verifies.** `GET /v1/orgs/qa/audit:verify` (Policy `j-audit-admin`:
`permit (principal == User::"user:service-account-daimyo-smoke", action == Action::"audit::verify", resource is Org);`)
→ `200 {"ok":true,"records":374}` at 11:19Z, `{"ok":true,"records":1135}` at 11:43Z, `{"ok":true,"records":1488}`
at 11:56Z — after every action below. Without a permitting Policy the same call is
`403 {"type":"…/errors/policy-denied","detail":"audit::verify is not permitted for this principal"}`.
Both decisions are themselves audited: rows 1146 `audit::verify allow orgs/qa`, 1140 `audit::verify deny orgs/qa`.

**Offline, independent.** `/tmp/j/verify_chain.py` re-implements the chain (canonical JSON: keys sorted by
UTF-16 code unit, no whitespace; `sha256(prev_hash_hex || canonical)`; record = org, ts (chrono AutoSi RFC3339),
principal, act, action, resource, decision, policy_ids, request_id, detail). Dumped as postgres:
- 11:22Z: 464 rows → `{"result":"OK","records":464}`; mutating row id 15's `detail.task` locally →
  `hash mismatch: stored 364d74b3… expected dd4dfdcb…` at index 3 (tampering detected).
- 11:44Z: 1138 rows (ids ≤ 1149) → `{"result":"OK","records":1138}`.
All `chain_version` values are 2 (427 rows at 11:20Z); the one-time rehash is the migrate-0016 log line above.
(J-D1 fixed.)

**Append-only.** `\dp audit`: `daimyo_api=ar/daimyo`, `daimyo_engine=ar/daimyo` (INSERT+SELECT only; was
`arwdDxt`). Triggers: `audit_append_only BEFORE DELETE OR UPDATE ON public.audit FOR EACH ROW EXECUTE FUNCTION
audit_append_only()` and `audit_no_truncate BEFORE TRUNCATE … FOR EACH STATEMENT`; the function raises
`'audit is append-only: % is not allowed'` with `ERRCODE insufficient_privilege`. `audit_exports(org_id, day,
records, exported_at)` exists with PK `(org_id, day)`. Read-only as postgres in prod (no tampering). The
behavioural half of J-D3 — an `UPDATE`/`DELETE` attempt as `daimyo_engine` actually failing with
`insufficient_privilege` — needs a disposable install and is **BLOCKED(infra)** by the registry outage; the
grant revocation plus the two triggers are the deployed enforcement.

**Coverage** (`select action, decision, count(*) from audit where org_id='qa' and ts > '11:18Z' group by 1,2`):
`agent::invoke allow 125/deny 2`, `agent::read allow 8/deny 63`, `approval::read allow 22`,
`approval::resolve allow 3/deny 1`, `artifact::write allow 1`, `attestation::write allow 11`,
`audit::verify allow 3/deny 1`, `dataset::read 8`, `dataset::write 9`, `sandbox::create allow 9`,
`sandbox::delete allow 10/deny 1`, `sandbox::use allow 40`, `session::create 4`, `session::read 47`,
`session::use 4`, `task::cancel 16`, `task::read 297`, `workflow::cancel 3`, `workflow::read 56`,
`workflow::start 10`. My own rows:
- attestation POST (`POST /v1/orgs/qa/attestations` 200, id `01M4JS8T4F4ZVW2XM1VVWDY41A`, 11:30:40Z) →
  row 934 `attestation::write allow orgs/qa`.
- sandbox `01M4JS3XVB1BZMH4NSGFWKBQAS`: row 800 `sandbox::create allow orgs/qa/sandbox-classes/j-shell`,
  rows 805/808/827/832 `sandbox::use allow`, row 819 `sandbox::delete allow`.
- workflow run `01M4JS53HS6C45YVEHFJTBG2YM` (j-wf, succeeded: first → gate accept → second.after) →
  row 840 `workflow::start allow orgs/qa/projects/qa/workflows/j-wf`; run
  `01M4JSG94ZFCJZ600YBE0DDX2N` (j-wf-deny) → row 1008 `workflow::start`, row 1118 `workflow::cancel allow`.
- approval `01M4JS5H8R2SYD0AR1KNPW2PEC` resolved accept → row 921 `approval::resolve allow`.
- Cedar denials: resolving approval `01M4JSGMX89HP509DMJDYG9BV1` (assignee `user:qa-nonexistent`) as the smoke
  client → `403 {"detail":"the request is not permitted","policies":["baseline-approval-assignee"]}` →
  row 1112 `approval::resolve deny orgs/qa/approvals/01M4JSGMX89HP509DMJDYG9BV1`; `audit::verify` without a
  Policy → row 1140 deny.
- admission denials: quota rejection → row 1482 `agent::invoke deny agents/j-qecho/j-quota/operations/say`
  `detail {"task":"01M4JTJP0PGMDE3DAV8W66HBAF","limit":1,"scope":"project"}`; budget rejection → row 1487
  `agent::invoke deny agents/j-qompb/j-budget/operations/say` `detail {"task":"01M4JTK7J8BMSMAQ65YGK6VJ5G",
  "scope":"project","remainingUsd":0.001}`. Both tasks are `rejected` rows (failure_reason `limits`/`budget`).
(J-D2 fixed: attestation, approval resolve, workflow run start/cancel, sandbox create/exec/delete and every
Cedar denial — allow and deny — are audited.)

**Export once.** BLOCKED(time): the daily tick is 00:15Z; today's 00:15Z run was the old build
(pods `daimyo-server-7fdbc94b46-*`, 4 `audit day exported` lines = 2 per replica), and the e7be2e6 build
deployed at ~10:10Z, so its first export is 2026-10-11 00:15Z. Code/table evidence that it will run once:
`audit::claim_export` takes `pg_advisory_xact_lock(hashtext('audit-export:<org>:<day>'))` and returns false when
`audit_exports` already has the row; `record_export` inserts the claim in the same transaction
("exactly one replica exports each day; a failed export rolls back and leaves the day claimable").
`audit_exports` is empty (no export has run on the new build yet). (J-D9 fixed in code, unobserved.)

### J3r — Metrics

Prometheus `https://prometheus.home.shdr.ch/api/v1/query`, job `daimyo-system/daimyo` (2 targets up — J-D11
fixed: the chart's pod annotations scrape both replicas). All 12 §15.4 families have series. The seven
formerly-silent ones:

| Metric | Evidence it moves |
|---|---|
| admission_rejections_total | `{limit="project"} 1→2` after my 429 (`POST …/j-qecho/…/tasks` → `429 {"detail":"1 project tasks are active, the limit is 1","scope":"project","retry_after":30}`); live scrape `{limit="budget"} 1` after my 402 (`{"detail":"the project budget remainder is 0.001 USD","scope":"project","remainingUsd":0.001}`) |
| lease_adoptions_total | **BLOCKED(infra)**: no series in prod (no adoption since the 11:02Z restart; kill drills are disposable-only) and the registry 502 blocked the install drill. Wiring confirmed: `observe_adoption("missed")` at engine.rs:181 and `observe_adoption("adopted")` at :191 in the adoption scan (first pass: 0 callers), exported as `lease_adoptions_total{result}` per §15.4 |
| outbox_lag_seconds | histogram with samples: `_count{org="qa"} 851` at 11:27Z, `1734` at 11:52Z (live + Prometheus) |
| trigger_consumer_pending | refreshed per scrape from JetStream consumer info; `{org="qa"} 0` at 11:25Z, `3` at 11:52Z (a peer's ext backlog), back to 0 |
| workflow_steps_total | 14 series by {type,state}; my j-wf run contributed `type="agent"/"approval"/"condition" state="succeeded"` and j-wf-deny `state="canceled"` |
| approvals_open | `{org="qa"} 0 → 2` while my approval `01M4JS5H8R…` and H's were open (live scrape 11:29Z), `→ 0` after resolve/cancel |
| active_sandboxes | `{org="qa"} 0 → 1` while sandbox `01M4JS3XVB1BZMH4NSGFWKBQAS` was ready (live scrape 11:27Z), `→ 0` after delete |

**Spend is float USD (J-D5 fixed).** `daimyo_spend_usd_total{agent="d-ops-claude",org="qa",project="qa"} =
0.00237435` — sub-cent, and exactly the ledger sum for that agent since the 11:02Z restart
(`0.002151 + 0.000223 + 0.000000`). First pass: integer cents (`5` for c-probe). My own j-omp task
`01M4JSFX5MNWWJ8R6V3NY6ARS1` recorded `usd 0.000000` in the ledger (moira/flash is a $0 subscription model in
LiteLLM, per the campaign plan's known note), and `observe_spend` skips 0 — so no j-omp series. The counter is
a float (`CounterVec.inc_by`), verified against the ledger.

**No double counting (J-D6 fixed).** My three j-echo terminal tasks each counted once, on one pod:
`daimyo_tasks_total{agent="j-echo"}` = `succeeded/none 1` (6t8lw), `timed_out/timeout 1` (nzmz4),
`canceled/canceled 1` (nzmz4) — first pass had 1 on **both** pods for the canceled and timed-out tasks.
No `adopted task` log lines in Loki for the window, and each archive was written once (single S3 timestamp).

**Other families.** `tasks_total` 43 series; `task_duration_seconds_count{agent="j-echo"}` 4+2;
`active_tasks{org="qa"}` tracked live; `outbox_failing_rows` 0 on every scrape, matching the DB
(`select count(*) filter (where published_at is null) … → 0 unpublished, 0 retrying, 4074 total` for qa).

### J4r — Traces (J-D10 fixed)

Task `01M4JRWKKZ7KR74WSMN2HP8KQW` (j-echo): derived trace id
`sha256("daimyo.task.trace/01M4JRWKKZ7KR74WSMN2HP8KQW")[:16] = 00bf7e9f6a07eda27c9d23b9efff1490`, root span
`c30949d396283c77`. The task pod's agent container env `TRACEPARENT=00-b3c546df…` for task
`01M4JRZBP9818B9Q44Y71VET1N` equals its derived traceparent exactly, and the `daimyo-sidecar` initContainer
carries the same `TRACEPARENT` plus
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://otel-daemonset-opentelemetry-collector.observability.svc.cluster.local:4318/v1/traces`
(prod `[otel]` is configured now).

Tempo (Grafana proxy, datasource `P214B5B846CF3925F`, `GET /api/traces/<id>`):
- `00bf7e9f6a07eda27c9d23b9efff1490`: 2 spans — `daimyo-server` root `task` (span id = the derived root
  `c30949d396283c77`, attrs task_id/org/project/agent/operation/trace_id) and child `task.supervise`.
- `60ed1d451af3ee2b15bf044e1d5abd35` (harness task `01M4JSFX5MNWWJ8R6V3NY6ARS1`, j-omp): 4 spans in ONE trace —
  `daimyo-server task` (root `7eec7ae3805f6d81`) → `daimyo-server task.supervise`, and
  `daimyo-sidecar sidecar.proxy` (parent = the server root `7eec7ae3`) → `daimyo-sidecar proxy`.
  Server and sidecar spans are joined through the derived traceparent.
- TraceQL `{resource.service.name=~"daimyo.*"}` returns daimyo traces (first pass: `[]`, no daimyo service).

### J5r — Logs (J-D12 fixed)

Supervision log lines carry the full §15.4 field set, e.g. for my canceled task:
`{"agent":"j-echo","org":"qa","project":"qa","task_id":"01M4JS18XCR7BGPB6QX9KCC0GY",
"trace_id":"6da21e7922d2ff3cd64b89c8efdf348a","message":"the task ended under its supervisor",…}` — and
`6da21e79…` is exactly `sha256("daimyo.task.trace/01M4JS18…")[:16]`. 14 such lines in the window (task failed
to start, stream severed, harness errors), all with task_id/org/project/agent/trace_id. Sidecar lines carry
task_id + trace_id too: `{"message":"proxied","task_id":…,"trace_id":…,"method":…,"status":…}` (qa-tasks).
`task_id` replaced the old `task` key. Observation (not a §15.4 violation — the spec scopes those fields to
task-scoped spans): `"supervision ended"` (engine.rs:217) is logged outside the task span and so carries only
`task_id`; correlation by task id still works, but the clean success path has no server line with the full set.

### J1r — Archive

- Terminal archives still complete and single-written: `tasks/qa/j-echo/2026/10/{01M4JRWKKZ…,01M4JRZBP9…,
  01M4JS18XC…}/{events.jsonl,input.json,result.json,task.json}`. `task.json` (flat: task/org/project/agent/
  operation/state/revision{id,content_hash}/config/input/result/grants(secret-free)/cost/timings) matches
  `GET /v1/tasks/{id}` on state, failure_reason, result, `timings.ended_at == endedAt`; `events.jsonl` ids equal
  the SSE stream event-for-event (6/6 for the timed-out task, 2/2 for the canceled one) with contiguous
  sequences; `input.json == task.json.input`.
- **Late artifact refused (J-D8 fixed):** `PUT /v1/tasks/01M4JRWKKZ7KR74WSMN2HP8KQW/artifacts/j-late.txt`
  14 min after success → `409 {"type":"…/errors/conflict","detail":"task … is succeeded; artifacts are accepted
  only until the task ends"}`; no `artifacts/` object in S3 (first pass: `200` and the object landed).
- **Session transcript archived (J-D7 fixed):** session `01M4JT4HFBMKHBD9F0NEQB1N05` on j-omp (2 turns; turn 2
  answered `ZEBRA-42`, so the context carried), then `:close` → S3
  `sessions/qa/j-omp/2026/10/01M4JT4HFBMKHBD9F0NEQB1N05/session.json` (579 B: session/agent/project/revision/
  owner/state closed/turns/turn_operation/created_at/ended_at) and `…/transcript.jsonl` (4160 B, 14 events:
  2 `daimyo.session.v1` (hot, closed) + both turns' 10 `daimyo.task.state.v1` + 2 `daimyo.task.event.v1`, in
  turn order), plus the cold `sessions/qa/j-omp/01M4JT4HF…/workspace-1.tar.zst`.

### J6r — Events

NATS capture (reader pod, `daimyo.qa.>`):
- sandbox `01M4JS3XVB1BZMH4NSGFWKBQAS`: `daimyo.sandbox.v1` sequence 1 creating, 2 ready, 3 deleting,
  4 deleted — and the ready event now carries `"class":"j-shell"` (was `""`). Subject `sandboxes/<id>`.
- workflow run `01M4JS53HS6C45YVEHFJTBG2YM`: one sequence 1..11 shared by the run's state events and its step
  events (`steps.first` 3-4, `steps.gate` 5-6, `steps.second` 7/10, `steps.second.then.after` 8-9, state
  succeeded 11). Run `01M4JSG94ZFCJZ600YBE0DDX2N`: 1..7 ending `canceled`.
- approvals: `01M4JS5H8R…` sequence 1 open → 2 resolved(accept); `01M4JSGMX8…` 1 open → 2 canceled.
- tasks: per-task contiguous sequences (t-ok 1..5 = the archive's 5 ids; canceled task 1..2).
- sessions: subject is the resource path `agents/j-omp/sessions/01M4JT4HFBMKHBD9F0NEQB1N05` (was the NATS
  subject) and the sequence is the log position (1 hot, 14 closed). `GET /v1/sessions/{id}/events` returns the
  same 13 stored events with **stable ids** across two reads (first pass: ids regenerated per request) —
  `read1 == read2`, ids `01M4JT4HHJ…` … `01M4JT8XTW…`.
(J-D13 fixed.)

**New defect J-D14 (minor):** `daimyo.workflow.run.v1`, `daimyo.workflow.step.v1` and `daimyo.approval.v1`
still put the NATS subject in the CloudEvent `subject` field
(`daimyo.qa.workflows.qa.j-wf.01M4JS53HS….state`, `daimyo.qa.approvals.01M4JS5H8R…`) where §12.1 (spec line 683)
says `subject` is the resource path — tasks (`agents/<a>/tasks/<id>`), sessions (`agents/<a>/sessions/<id>`),
sandboxes (`sandboxes/<id>`) and audit (`audit/<id>`) all use resource paths.

### Disposable install — not run (BLOCKED, infra)

`scripts/e2e-aether.sh --keep --tag main` (the repo script, at 3862d45 with both installer fixes Main
announced: the org config-namespace RBAC and the `/etc/daimyo-signer` key mount) could not run: the GitLab
registry returned 502 for the whole window (checked 11:57, 11:58, 12:01, 12:04, 12:06, 12:09, 12:12Z) while an
operator ran `gitlab-ctl registry-database import`, and installs must not run from cached digests. Two checks
therefore stay open, both needing a kill/write drill that prod forbids:
1. `daimyo_lease_adoptions_total{result="adopted"}` moving on a real adoption (wiring confirmed in code, above).
2. `UPDATE`/`DELETE` on `audit` as `daimyo_engine` failing with `audit is append-only: … is not allowed`
   (grants and both triggers confirmed deployed in prod, above).
No install was created, so there is nothing of mine to clean up on that side.

### Defect status

| ID | Status |
|---|---|
| J-D1 | **FIXED** — chain verifies via API and offline; canonical JSON; 284 legacy rows rehashed by migrate-0016 |
| J-D2 | **FIXED** — attestation, approval resolve (allow+deny), workflow start/cancel/read, sandbox create/use/delete, Cedar denials, admission denials all audited |
| J-D3 | **FIXED (deployed enforcement verified; behavioural drill BLOCKED(infra))** — app roles hold only `ar`; `audit_append_only` (BEFORE DELETE OR UPDATE, per row) and `audit_no_truncate` (BEFORE TRUNCATE) raise `insufficient_privilege`; on-demand `GET /v1/orgs/{org}/audit:verify` works and `daimyoctl` has the `audit` command (bins/daimyoctl/src/main.rs:113). An actual `UPDATE` as `daimyo_engine` was not attempted (needs a disposable install; registry 502) |
| J-D4 | **FIXED for 6 of 7** — admission_rejections (project+budget), outbox_lag, trigger_consumer_pending, workflow_steps, approvals_open, active_sandboxes all have series and moved; `lease_adoptions_total` wiring confirmed in code (engine.rs:181/191) but unobserved — no prod adoption since the 11:02Z restart and the registry outage blocked the kill drill |
| J-D5 | **FIXED** — float USD counter, matches the ledger to 8 decimals (0.00237435) |
| J-D6 | **FIXED** — canceled/timed-out tasks counted once, one archive, no adoption log lines |
| J-D7 | **FIXED** — closed session writes session.json + transcript.jsonl |
| J-D8 | **FIXED** — late artifact PUT is 409, nothing lands in S3 |
| J-D9 | **FIXED in code, BLOCKED(time)** — advisory-lock claim + audit_exports; first observable run 2026-10-11 00:15Z |
| J-D10 | **FIXED** — one OTLP subscriber, trace derived from the task id, TRACEPARENT on agent+sidecar, sidecar spans joined in Tempo |
| J-D11 | **FIXED** — Prometheus job `daimyo-system/daimyo`, 2 targets up |
| J-D12 | **FIXED** — supervise-span lines carry task_id/org/project/agent/trace_id; sidecar lines carry task_id+trace_id |
| J-D13 | **FIXED** — per-resource sequences, sandbox class, session subject + stable SSE ids (residual J-D14) |

New defect: **J-D14** (minor) `daimyo.workflow.run.v1`/`daimyo.workflow.step.v1`/`daimyo.approval.v1` put the
NATS subject in the CloudEvent `subject` field instead of the resource path (§12.1, spec line 683); tasks,
sessions, sandboxes and audit all use resource paths. Observation (no defect filed): `"supervision ended"`
(engine.rs:217) is logged outside the task span and carries only `task_id`.

### Cleanup

Deleted from `org-qa` (verified gone: `kubectl get … | grep /j-` → none, and the store mirror rows are 0):
Agents j-echo, j-omp, j-qecho, j-qompb; Workflows j-wf, j-wf-deny; SandboxClass j-shell; Policies
j-smoke-sandbox, j-audit-admin; Projects j-quota, j-budget. Reader pod `j-nats-reader` deleted from
`daimyo-system`. Sandbox `01M4JS3XVB1BZMH4NSGFWKBQAS` deleted via the API (row `deleted`, gauge back to 0);
session `01M4JT4HFBMKHBD9F0NEQB1N05` closed; every task I created is terminal (succeeded / timed_out /
canceled / rejected) and no `task-01m4j…` pod of mine remains in `qa-tasks`. Workflow runs
`01M4JS53HS6C45YVEHFJTBG2YM` (succeeded) and `01M4JSG94ZFCJZ600YBE0DDX2N` (canceled) are terminal; approval
`01M4JSGMX89HP509DMJDYG9BV1` canceled with its run. Nothing was written to prod Postgres (read-only queries
only) and no disposable install was created. Archives, audit rows, ledger rows and NATS messages are the
system's own records and stay.

---

## Stabilization re-test 2026-10-10 (280b110)

Tester: StabJ. Window 16:57–17:29Z. Prod: server
`daimyo-server@sha256:ad56e4ae39114056fb20bf2ea61c2b3efd49d9256fe1cbca82ea35bf0ab20c63` (280b110, both
replicas `daimyo-server-84c8997969-*`, up 53 min at start), sidecar `sha256:2573c67f…`, Prometheus job
`daimyo-system/daimyo` 2 targets up. Disposable install `daimyo-e2e-sjadopts` (org `e2esjado`,
`scripts/e2e-aether.sh --keep --id sjadopts --tag 280b11081fd18ba24b606ad2aedf21dc58ac38c2`, E2E GREEN,
server scaled to 2 replicas for the drill) and a throwaway one (`daimyo-e2e-b3a81ba4`, same tag, torn down
by the script, EXIT 0).

Objects created in `org-qa` (all labelled `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`):
Agents `sj-echo` (echo `sha256:fcc30586…`, op `say`, 250m/512Mi/1Gi) and `sj-omp` (harness omp, moira/flash,
budgetUsd 0.25, maxTurns 4, sessions, 500m/1Gi/1Gi); Workflow `sj-wf` (agent → approval → agent); Policies
`sj-workflows` (workflow/task/approval for the smoke principal) and `sj-audit-admin` (`audit::verify`,
temporary, removed immediately after the check). NATS reader pod `sj-nats-reader` in `daimyo-system`
(labels `app.kubernetes.io/{name,instance}: daimyo`, `component: migrate`, nats-box 0.19.3, context `sj-qa`
with Secret `daimyo-nats-auth` user `org-qa`) captured `daimyo.qa.>`. All deleted at the end.

| ID | Check | Result |
|---|---|---|
| J4s | Traces in Tempo, server and sidecar spans joined, on 280b110 | **PASS** |
| J1s | Session transcript archive on 280b110 | **PASS** |
| J6s | Workflow/approval event subjects and sequences (J-D14, 80e005e) | **PASS** |
| J3s | `daimyo_lease_adoptions_total` moves on a real adoption (disposable kill) | **PASS** |
| J2s | Audit chain verifies after today's activity; temp admin Policy removed | **PASS** |
| J2s-export | Daily export runs exactly once per org | **BLOCKED(time)** — now 17:29Z, before 2026-10-11 00:15Z |
| J3s-snap | `daimyo_session_snapshots_total{org,outcome}` moves | **PASS** |

### J4s — Traces (re-verified on 280b110)

Two tasks, both trace ids derived as `sha256("daimyo.task.trace/<task id>")[:16]`, fetched from Tempo
(Grafana proxy, datasource `P214B5B846CF3925F`, `GET /api/traces/<id>`):

- `01M4KCSJ386AS7JS6YG2ANA9H9` (sj-echo, succeeded) → trace `e42b62389ac453100e8e0b0b66a4dc4f`: 2 spans,
  `daimyo-server task` (root, attrs task_id/org/project/agent/operation/trace_id) → `daimyo-server task.supervise`.
- `01M4KCT0PZSBB0BYXTXAEN4TPM` (sj-omp harness, result `{"text":"PONG"}`) → trace
  `df04bedae74607f5fe7205398fc6550d`: 4 spans in one trace — `daimyo-server task` (root span
  `25e331cf2979bee0`) → `daimyo-server task.supervise`, and `daimyo-sidecar sidecar.proxy`
  (**parentSpanId = the server root `25e331cf2979bee0`**, attrs task_id/trace_id/method POST) →
  `daimyo-sidecar proxy` (status 200). Server and sidecar spans are joined through the derived traceparent.

### J1s — Session transcript archive (re-verified on 280b110)

Session `01M4KCXNE64TAZP30F3QQXAY6F` on sj-omp, then `:close` at 17:25:57Z → S3
`sessions/qa/sj-omp/2026/10/01M4KCXNE64TAZP30F3QQXAY6F/`:
- `session.json` (692 B): session/org/project/agent/revision r-1/turn_operation ask/owner/state closed/
  workspace_ref/turns/created_at/ended_at. Turns: turn 1 task `01M4KCXNHZRJEDNER30CTCA4WD` succeeded
  (result `{"text":"ZEBRA"}`), turn 2 task `01M4KDBFFRJ4K5C4GRMD9XWHGV` failed `agent_error`.
- `transcript.jsonl` (4719 B, 14 events): 2 `daimyo.session.v1` (hot, closed) + both turns' state and
  event records in turn order (2 pending, 2 admitted, 2 starting, 2 running, 2 `daimyo.task.event.v1`,
  1 succeeded, 1 failed).
- the close also saved the workspace: `workspace_ref` =
  `sessions/qa/sj-omp/01M4KCXNE64TAZP30F3QQXAY6F/workspace-1.tar.zst` (14 118 B, sha256 `c98bfb30…`,
  Loki `"saved the session workspace"` at close).

Turn 2 is the known sweeper bug (Main, SweepSessions): it failed `agent_error` with the task event
`401 Authentication Error, Invalid proxy server token passed` — the session's model grant was revoked
within minutes of creation, so a second model turn from a session cannot succeed. The transcript records
that failure faithfully; the archive itself is complete. No further session model turns were attempted
(marked BLOCKED per Main's instruction).

### J6s — Workflow/approval subjects and sequences (J-D14 fixed, 80e005e)

Workflow `sj-wf` run `01M4KCBS01BDMSC0J0JW8F22NF` (started 17:04:25Z, approval
`01M4KCC6VHWT1SZ1W96S51YV9T` resolved accept at 17:10:06Z, run succeeded). Captured on `daimyo.qa.>`:

| type | subject | seq | state |
|---|---|---|---|
| daimyo.workflow.run.v1 | `workflows/sj-wf/runs/01M4KCBS01BDMSC0J0JW8F22NF` | 1 | pending |
| daimyo.workflow.run.v1 | `workflows/sj-wf/runs/01M4KCBS…` | 2 | running |
| daimyo.workflow.step.v1 | `workflows/sj-wf/runs/01M4KCBS…/steps/steps.first` | 3, 4 | running, succeeded |
| daimyo.workflow.step.v1 | `…/steps/steps.gate` | 5, 6 | running, succeeded |
| daimyo.approval.v1 | `approvals/01M4KCC6VHWT1SZ1W96S51YV9T` | 1, 2 | open, resolved(accept) |
| daimyo.workflow.step.v1 | `…/steps/steps.second` | 7, 8 | running, succeeded |
| daimyo.workflow.run.v1 | `workflows/sj-wf/runs/01M4KCBS…` | 9 | succeeded |

Every `subject` is the resource path (was the NATS subject on e7be2e6), the run and its steps share one
contiguous sequence 1..9, and the approval has its own counter 1..2. **J-D14 fixed.**

### J3s — `daimyo_lease_adoptions_total` moves (disposable kill)

Install `daimyo-e2e-sjadopts` (org `e2esjado`, images at the 280b110 digests above), server scaled from the
chart's 1 replica to 2. Baseline scrape: pod `…-6hhvg` held `daimyo_lease_adoptions_total{result="adopted"} 1`
(the installer's own task-2 kill drill) and pod `…-jvgwz` held none.

Then a slow echo task `01M4KDCSQZ7SQXPTWF4GKBVA8E` (`{"text":"sj-adopt","sleepMs":120000}`, pod
`task-01m4kdcsqz7sqxptwf4gkbva8e` Running) and the supervising server pod `…-6hhvg` was deleted. The
surviving replica's log:
`{"message":"adopted task","task_id":"01M4KDCSQZ7SQXPTWF4GKBVA8E","state":"Running","lease_owner":"Some(\"daimyo-e2e-sjadopts-server-57f5d78f44-6hhvg-1\")","timestamp":"2026-10-10T17:23:22.677702Z"}`,
and its live scrape then showed `daimyo_lease_adoptions_total{result="adopted"} 1` where it had been absent.
The adopted task ended `succeeded` (its events stream closed on sequence 5). The counter moves on a real
adoption. **J-D4's last unobserved metric confirmed.**

### J2s — Audit chain after today's activity

Temporary Policy `sj-audit-admin` (removed right after):
`permit(principal == User::"user:service-account-daimyo-smoke", action == Action::"audit::verify", resource is Org)`.
`GET /v1/orgs/qa/audit:verify` → `200 {"ok":true,"records":3127}` at 17:11Z, after the whole day's activity
across every tester (1488 at the 11:56Z re-run). The chain still verifies. Policy deleted at 17:26Z and
confirmed gone (`kubectl get policies -n org-qa` lists no `sj-`).

### J2s-export — Daily export once per org: BLOCKED(time)

Checked at 17:29Z, before the 2026-10-11 00:15Z tick. The only `audit day exported` lines in Loki are the
2026-10-10 00:15:00Z run of the **old** build (pods `daimyo-server-7fdbc94b46-zhwfc` and `-c2gd9`, two lines
per org — the pre-fix double export), and `audit_exports` is still empty (`select count(*) … → 0`): no
export has run on 280b110 yet, so exactly-once cannot be observed. Same blocker as the re-run; the
advisory-lock claim is unchanged in this build.

### J3s-snap — `daimyo_session_snapshots_total{org,outcome}`

The metric had no series at all at 16:57Z (Prometheus `query=daimyo_session_snapshots_total` → `[]`).
At 17:27Z, after the session closes, live scrapes:

| pod | series |
|---|---|
| daimyo-server-84c8997969-5prnt | `{org="qa",outcome="saved"} 10` |
| daimyo-server-84c8997969-hrn2q | `{org="qa",outcome="saved"} 14`, `{org="qa",outcome="failed"} 2` |

My own close is in there: Loki `"saved the session workspace","session":"01M4KCXNE64TAZP30F3QQXAY6F",
"bytes":14118` at 17:25:59Z, and the session row's `workspace_ref` points at the stored object. The two
`failed` are real too — Loki shows `"saving the workspace on close failed","session":"01M4KDANRZRD12KKVQ3HPZCSPZ"`
twice (another tester's session; the error text is a tracer-provider log line the sidecar printed, not a
secret). 12 qa sessions closed since 16:00Z and the `saved` total is 24, i.e. each close is counted on both
replicas — the same double-count shape as the old J-D6, now on this counter. Recorded as an observation
below, not re-tested further.

### Observation (no new defect id)

`daimyo_session_snapshots_total{outcome="saved"}` for org qa sums to 24 across the two replicas against 12
closed sessions: a session's workspace save is counted once per replica. Same shape as J-D6 (terminal
processing observed by both replicas), on a metric that did not exist at the re-run. Not filed — flagging
for the report.

### Cleanup

Deleted from `org-qa` (verified: `kubectl get agents,workflows,policies,sandboxclasses -n org-qa | grep sj-`
→ none): Agents sj-echo, sj-omp; Workflow sj-wf; Policies sj-workflows, sj-audit-admin (the temporary
`audit::verify` admin, removed at 17:26Z immediately after the verify call). Reader pod `sj-nats-reader`
deleted from `daimyo-system`. Session `01M4KCXNE64TAZP30F3QQXAY6F` closed; every task I created is terminal
(sj-echo trace task succeeded, sj-omp PONG task succeeded, sj-wf's two step tasks succeeded, both session
turns terminal) and no `task-01m4k…` pod of mine remains in `qa-tasks`. Workflow run
`01M4KCBS01BDMSC0J0JW8F22NF` succeeded; approval `01M4KCC6VHWT1SZ1W96S51YV9T` resolved.

Disposable installs: `daimyo-e2e-b3a81ba4` / `org-e2eb3a81` / `e2eb3a81-tasks` and deploy token 79 removed by
the script's own teardown (EXIT 0, teardown proof clean). `daimyo-e2e-sjadopts` / `org-e2esjado` /
`e2esjado-tasks`: the installer's idempotent re-run hit `AlreadyExists` on the kept namespaces and its
teardown deleted them; verified gone (`kubectl get ns` → NotFound for all three), and both its deploy tokens
are gone (token 80 revoked, token 84 created and deleted by that teardown; the active-token listing shows
neither). The server was scaled back to 1 replica before teardown. Shared CRDs untouched. Prod Postgres was
read-only. Archives, audit rows and NATS messages are the system's own records and stay.
