# E2E campaign 2, area J: observability, audit, archive, events (spec §12, §15)

Tester: TestJ. Date: 2026-10-11 (UTC 07:00–07:25 for prod reads; daily export observed at 00:15Z).
Prod: server images `registry.gitlab.home.shdr.ch/so/daimyo/daimyo-server@sha256:76afcc50…` (two replicas
`daimyo-server-97cb9fd96-8dntp` and `-8tzhp`, started 05:31Z), org `qa`. Metrics read through the API-server
pod proxy (`kubectl get --raw /api/v1/namespaces/daimyo-system/pods/<pod>:9090/proxy/metrics`), DB read-only
(`kubectl exec daimyo-pg-1 -c postgres -- psql -U postgres -d daimyo`), logs and traces via the Grafana
datasource proxy (Loki uid `loki`, Tempo uid `P214B5B846CF3925F`).

Disposable install: `daimyo-e2e-6a2e0b51` (org `e2e6a2e0`, `scripts/e2e-aether.sh --keep --id 6a2e0b51 --tag
c3244e3f21bf151e2856b6db905c2dd8dedbb417 --m8`). The installer's own probes passed except one (M8 metric
assertion, see D10). Torn down by exact name, see Cleanup.

Objects I created in prod: Policy `j2-audit-admin` in `org-qa` (temporary, `audit::verify` for the smoke principal;
deleted after one verify). No agents, schedules, files or workflows were created by me in prod.

## Results

| ID | Check | Result |
|---|---|---|
| J-A1 | Task archive for M7/M8 tasks (`events.jsonl`, `input.json`, `result.json`, `task.json`), grades in `task.json`, journal objects, session transcript | **BLOCKED** (S3 read) |
| J-A2 | Archive is written once; late artifacts refused | BLOCKED (S3 read); API refuses late artifacts as in campaign 1 (not re-tested) |
| J-AU1 | Audit hash chain verifies (`GET /v1/orgs/qa/audit:verify`) | **PASS** (`{"ok":true,"records":7876}`) |
| J-AU2 | Audit rows exist for every M7/M8 mutation (files, memory, tool calls, approvals, schedules, workflow scripts, fork) | **PASS** for presence; **FAIL** for decision detail and expiry (D1, D2, D7) |
| J-AU3 | Append-only at DB level (app roles, owner) | **PASS** (grant level + triggers, see below) |
| J-AU4 | Tamper detection by `audit:verify` | **BLOCKED** (disposable policy not mirrored, see D9) |
| J-M1 | §15.4 families present and sampled (both replicas) | **PASS** for spec-listed families; `daimyo_memory_search_duration_seconds` never sampled (D5) |
| J-M2 | `outcome_grades_total` = grades (DB `task_grades`) = `daimyo.task.graded.v1` events | **PASS** (31 = 31 = 31; passed 9 / failed 22 in both DB and metric sums) |
| J-M3 | `tasks_total` vs DB terminal tasks (same clock, after old replicas drained) | **PASS** (canceled 22/22, agent_error 21/21, budget 1/1, limits 2/2, outcome 16/16, schema 3/3, start 3/3, lost 8/8, needs_review 1/1, timed_out 2/2, succeeded 244 vs 243 within one-task timing) |
| J-M4 | `spend_usd_total` vs ledger (qa, since 05:33Z) | **PASS** (0.095388 vs 0.095386, per-agent match) |
| J-M5 | Schedule fire metrics vs schedule keys | **PASS** for `fired` (workflow 24 = 24 non-manual keys since pod start; agent 3 at scrape, 4 keys at 07:05); **FAIL** `skipped_paused` never recorded (D4) |
| J-M6 | Gauges vs DB (`active_tasks`, `active_sandboxes`, `approvals_open`, `outbox_failing_rows`) | **PASS** for tasks (9 = 9), sandboxes (4 = 4); **FAIL** `active_sessions` (D6); **FAIL** `outbox_failing_rows{qa}=2` (D3) |
| J-M7 | Durable resume and dreams metrics | `tasks_total{o2-durable,succeeded}` = 2 for 2 tasks (one resumed); `memory_dreams_total{failed}`=1 (known N-D13) |
| J-T1 | Traces: task root + supervise + sidecar spans, one trace per task, durable resume in the same trace | **PASS** (Tempo: `faa15bc2…` harness task 6 spans; resumed task `fcf6de11…` 16 spans, same trace across resume) |
| J-T2 | Outcome grader is in its own trace, not linked to the caller | observation (spec does not require a link; see O1) |
| J-L1 | Logs carry task_id and trace_id on task-scoped lines; resume is logged | **PASS** (WARN "the instance is gone; resuming the durable task from its journal" with task_id+trace_id) |
| J-L2 | No secrets in logs | **PASS**: 0 hits for `X-Amz-Signature`, `secretAccessKey`, LiteLLM-style `sk-…`, `Bearer <token>`, JWTs, `hvs.`, `password=` in `daimyo-system` and `qa-tasks`, 2026-10-10 07:00Z to now |
| J-E1 | Every subject family publishes; failing rows 0 | **FAIL**: families publish (approvals, audit, sandboxes, sessions, tasks, workflows) but 2 poison rows never publish (D3) |
| J-E2 | CloudEvent envelope per §12.1 (`source`, resource-path `subject`, `sequence`, ULID `id`) | **PASS** for all types since 2026-10-10 17:00Z; older NATS-subject events (J-D14) are pre-fix builds |
| J-E3 | `daimyo.task.resumed.v1` and sequences across a durable resume | **PASS** (seq 5 `resumed {attempt:1}` in the task's contiguous 1..14) |
| J-E4 | `daimyo.session.v1` fork event names `{forkedFrom, atTurn}` | **PASS** (3 fork events, state cold, `forkedFrom` and `atTurn` present) |
| J-E5 | Tool approvals emit `daimyo.approval.v1` with `kind=tool` lifecycle (open, resolved, canceled, expired) | **PASS** for events (80 approval events, 0 NATS-subject since 17:00Z) |
| J-X1 | Daily audit export runs exactly once per org (00:15Z 2026-10-11) | **PASS** (one `audit day exported` per org from pod `daimyo-server-6b58ccf469-j2m5l`; `audit_exports` has 1 row per org: qa 4359, personal 3, seven30 0; records equal `audit` rows for 2026-10-10: qa 4359, personal 3; `broken: None` for all) |
| J-X2 | Export object in S3 (`audit/2026/10/10.jsonl`) | **BLOCKED** (S3 read; see Archive below) |

## Archive (J-A1, J-A2): BLOCKED

Per the brief, archive reads must use the server's S3 credentials via `kubectl exec` into a server pod, or report
BLOCKED. The server image is distroless: `kubectl exec … -- sh` fails (`executable file not found`), and the
binary has only `serve|crds|help`. The Daimyo API has no archive-read route, and `GET /v1/orgs/qa/files/tasks/…`
returns `404 file … does not exist` (the files table has no row for engine keys). I did not read the S3 secret
from `daimyo-system` to run an S3 client from the Mac. So archive contents for M7/M8 features (grades in
`task.json`, `daimyo.task.graded.v1` in `events.jsonl`, journal objects, transcript) are **not verified here**.
Campaign 1's terminal-archive check (J1, J1r, J1s) was not re-run.

## Audit (J-AU1..4)

**Chain (PASS).** Temporary Policy `j2-audit-admin` in `org-qa` (`permit(principal == User::"user:service-account-daimyo-smoke", action == Action::"audit::verify", resource is Org);`), then `GET /v1/orgs/qa/audit:verify` → `200 {"ok":true,"records":7876}` at 07:20Z. Policy deleted, `kubectl get policy -n org-qa` shows no `j2-`.

**Coverage (PASS for presence).** From `audit` (org qa, 2026-10-10 04:00Z onward):

| Feature | Audit actions observed | Notes |
|---|---|---|
| Files (N, M8 uploads/complete/delete/expiry) | `file::write` upload 31, complete 16, unlabelled 31; `file::delete` 58 + expiry 2; `file::read` allow 44, deny 5 | `daimyo:sweeper` writes `file::delete` expiry rows |
| Memory (N) | `memory::write` create-store 10, put 19, restore 4, sync 9, sidecar task writes (principal `task:…`) 48; `memory::delete` 24; `memory::dream` 1 (allow); `memory::read` 68 allow / 2 deny | |
| Tool policies (M) | `tool::call` allow 6, deny 8, `n/a` 8 (ask, `approvalId` in detail) | `ask` audited with `decision=n/a`, not allow/deny (observation O2) |
| Approvals (M, F) | `approval::resolve` allow 23, deny 3 (principal = resolver) | **detail is `{}` on all 26 rows** (D1) |
| Schedules (P) | `schedule::read`, `pause`, `resume`, `run`; scheduled admissions: `agent::invoke` / `workflow::start` with principal `schedule:qa/…/<name>` | |
| Script workflows (Q) | `workflow::start` 130 allow / 8 deny; `workflow::start` with principal `schedule:…` | `workflows/Bad Name` admitted (D3) |
| Fork (E/O) | `session::create` with detail `{forkedFrom, atTurn}` (6 forks) | |
| Durable (O) | `task::read` polling; no resume audit row | Spec does not require one |

**Missing or wrong audit rows.**
- **D1 (major).** The `approval::resolve` row records `decision=allow` for a *denial*: row 5077 (`allow_once` deny on tool approval `01M4MQPCQ67D4PJ9G8316NDTJ1`) and 4811 (deny on `01M4MQKMHB53N5TTNBN7GGWM1X`) both show `decision=allow`, `detail={}`. The approver's choice (`allow_once`, `allow_session`, `deny`, `accept`, `reject`, `approve`) and the deny note are not in the audit trail. Spec §9.4: "every decision (rule or person) is an audit record with the policy or approver".
- **D2 (major).** Approval expiry and cancel write no audit row: 5 expired and 7 canceled workflow approvals and 1 expired and 2 canceled tool approvals all have 0 `audit` rows (checked by `resource LIKE '%<id>%'`). Expiry denies a tool call (spec §9.4), and §15.2 says "every mutation appends an audit row".

**Append-only (PASS).** In disposable `daimyo-e2e-6a2e0b51` (org `e2e6a2e0`, 15 audit rows):
- As `daimyo_engine`: `UPDATE`, `DELETE`: `ERROR: permission denied for table audit` (no grant at all).
- As the table owner: `UPDATE` → `audit is append-only: UPDATE is not allowed`; `DELETE` → `DELETE is not allowed`; `TRUNCATE` → `TRUNCATE is not allowed` (trigger `audit_append_only`, `audit_no_truncate`).

**Tamper detection (BLOCKED).** Not completed. `audit:verify` in the disposable needs a Policy. I applied `j2-audit-admin` into `org-e2e6a2e0`, but the disposable DB never mirrored it (0 `policies` rows, no policy log lines in 10 min), and the verify job returned `403` (D9). The same CR was mirrored into **prod's** `policies` table (D8, see Incident). I did not insert rows into the disposable DB by hand, so the owner-level rewrite and detection step did not run.

## Metrics (J-M1..M7)

Scrapes: `/tmp/j-m-*.txt` (07:03Z, both pods), `/tmp/j-t-*.txt` (07:11Z, both pods). DB comparisons at the same clock.

Families present (HELP/TYPE) on both replicas: `active_sandboxes`, `active_sessions`, `active_tasks`, `admission_rejections_total`, `approvals_open`, `memory_dreams_total`, `memory_index_total`, `memory_sync_total`, `memory_versions_total`, `nats_up`, `outbox_failing_rows`, `outcome_grades_total`, `schedule_fires_total`, `schedule_slots_skipped_total`, `session_snapshots_total`, `spend_usd_total` (float USD), `task_duration_seconds`, `tasks_total`, `trigger_consumer_pending`, `lease_adoptions_total`, `outbox_lag_seconds`, `workflow_steps_total`, `memory_search_duration_seconds`.

Gauge refresh on scrape (`crates/daimyo-api/src/routes/metrics.rs`): `active_tasks`, `active_sandboxes`, `approvals_open`, `outbox_failing_rows`, `trigger_consumer_pending` are DB-refreshed per scrape, and they agree with the DB (see J-M6).

- **D3 (major).** `daimyo_outbox_failing_rows{org="qa"} 2`, not 0. Outbox ids 8736 and 8737 (`workflows/Bad Name` state events, created 05:39:22Z) have `attempts=25`, `last_error='jetstream publish error: publish failed: invalid subject format'`, and their subject is `daimyo.qa.workflows.qa.Bad Name.01M4MQJ4MJ1EZCDJZB62QHNZFY.state`. The workflow row `workflows(qa, qa, 'Bad Name')` exists, and run `01M4MQJ4MJ1EZCDJZB62QHNZFY` (trigger `api`, principal smoke, input `{}`) is `running` with **0** `workflow_steps`. The space in the name is accepted at workflow creation/start, and the NATS subject is built from it unchecked. Spec §12.2 says rows are "never dropped" and only an operator retires them, so the gauge stays non-zero until someone does. The workflow start itself is audited `workflow::start allow` twice (05:39:23Z). Repro, from prod evidence (not re-run in prod): a script run (or save) with a workflow name containing a space. Suspected component: `daimyo-api` workflow-scripts name handling and `daimyo-engine` subject build (`daimyo_events::outbox`). Caveat: created by another tester's run; I did not repeat it in prod.
- **D4 (minor).** `skipped_paused` never appears. `p2-tick/tick` was paused at 07:03:30Z (audit `schedule::pause`) and resumed at 07:09:42Z, so six minute slots passed while paused. The due-slot query filters `NOT paused` (`crates/daimyo-store/src/schedules.rs`), so paused slots are never claimed and never counted. The label is in spec §12.6 (`skipped_paused`), and the code only increments it on a claim/pause race (`crates/daimyo-workflow/src/schedule.rs:247`).
- **D5 (minor).** `daimyo_memory_search_duration_seconds`: HELP/TYPE only, no samples, after N's four search calls on `n2-search`. `observe_memory_search` has no caller outside tests (`metrics.rs:649`).
- **D6 (minor).** `daimyo_active_sessions{org="qa"}` is 2 (pod `8dntp`) and 1 (pod `8tzhp`) while the DB has 0 hot sessions. The gauge is set only from `refresh_hot` at session transitions (`session/mod.rs:1276`), not on scrape, so each replica keeps a stale count.
- **Spend (J-M4, PASS).** Metric sum 0.095388, ledger 0.095386 (qa since 05:33Z); per-agent values match, including grader spend (`d2-grader` 0.001487) and `l2-harness` (0.011781).
- **Schedules (J-M5).** `schedule_fires_total{kind=workflow,result=fired}` is 12 on each replica = 24 = non-manual workflow schedule keys since 05:31Z. Agent fires: 3 on `8tzhp` at scrape, 4 keys at 07:05Z (timing). Metrics count each slot once across replicas.

## Traces (J-T1, J-T2)

Tempo trace id = `sha256("daimyo.task.trace/<task id>")[:16]`:
- `01M4MTM92Q6KKH9BXEVBT2DKP9` (harness, `d2-out-claude`, failed `agent_error`): trace `faa15bc2…`, 6 spans; `daimyo-server task` (root) → `task.supervise`; `daimyo-sidecar sidecar.proxy` children of the root, with `task_id` and `trace_id` attributes; proxy spans with status 200.
- `01M4MWESW9ZAGHPNQAYT0TX223` (durable, `o2-durable`, resumed once): trace `fcf6de11…`, 16 spans from both attempts; root `task`, `task.supervise`, 7 `sidecar.proxy` children. One trace across the resume.
- O1 (observation): the grader task `01M4MTN05RVE8B04AD9HRCDXNA` is its own trace (`ac896d2d…`), not linked to the caller's trace. Spec §15.4 only requires a link to the admitting *request*, so I did not file it.
- O3 (observation): the resume leaves no span of its own. The supervise span is not repeated for the resumed attempt (`task.supervise` appears once), and the resume is visible only in the event and the WARN log.

## Logs (J-L1, J-L2)

- `2026-10-11T07:05:53Z` WARN `"the instance is gone; resuming the durable task from its journal","task_id":"01M4MWESW9ZAGHPNQAYT0TX223","trace_id":"fcf6de11a8acbf30b94d18b07bb32715"`; `"supervision ended"` (07:06:44) carries `task_id` only (known, J observation).
- The sidecar logs `proxied` and `sidecar starting` with `task_id` and `trace_id`.
- Secret scan (J-L2): 0 hits for every pattern listed above, over `daimyo-system` and `qa-tasks`, from 2026-10-10 07:00Z to now. The `grants_issued` text hits (14) are Postgres statement logs and carry no values.

## Events (J-E1..E5)

Read from `outbox.event` (every published row keeps its CloudEvent; the NATS publish status is in `published_at`/`last_error`).
- Envelope keys: `id, source, subject, type, time, datacontenttype, data, sequence`. `subject` is the resource path for every type since 2026-10-10 17:00Z (`agents/<a>/tasks/<id>`, `agents/<a>/sessions/<id>`, `sandboxes/<id>`, `approvals/<id>`, `workflows/<w>/runs/<id>[/steps/<path>]`, `audit/<id>`). Earlier NATS-subject values are pre-fix (J-D14, fixed at 280b110). `source` is `/orgs/qa/projects/qa`.
- Types in the last 2 days (qa): `daimyo.task.graded.v1` 31, `daimyo.task.resumed.v1` 2 (`o2-durable`, `o2-max1`), `daimyo.approval.v1` 80, `daimyo.session.v1` 219 (includes 3 forks), `daimyo.workflow.run.v1` 362, `daimyo.workflow.step.v1` 640, `daimyo.sandbox.v1` 116, `daimyo.task.state.v1` 3,197, `daimyo.task.event.v1` 1,453, `daimyo.audit.v1` 7,466.
- **E-resumed:** `o2-durable` task `01M4MWESW9ZAGHPNQAYT0TX223`: seq 1–5 (admitted, starting, running, text/tool), seq 6 `daimyo.task.resumed.v1 {"attempt":1}` at 07:05:53Z, then seq 7–14, `succeeded` at seq 14. Contiguous, no repeats.
- **E-fork:** `daimyo.session.v1` `data` = `{"state":"cold","atTurn":2,"session":"…","forkedFrom":"01M4MQGR8AW3TYNTXM64PA7R1D"}`, sequence 1 (fork-start).
- **E-grades:** `daimyo.task.graded.v1` seq 5 on `agents/d2-out-claude/tasks/01M4MTM92…`, 31 events = 31 `task_grades` rows.

Outbox state (qa): 2 unpublished (D3), attempts 25. Other orgs: 0.

## Outbox and export (J-X1, PASS)

`audit_exports` has 3 rows, one per org, `exported_at` 00:15:00–00:15:01Z on 2026-10-11, records qa 4359, personal 3, seven30 0. Loki (`k8s_namespace_name="daimyo-system"`, `|~ "audit day|audit export"`): one `audit day exported` line per org, all from pod `daimyo-server-6b58ccf469-j2m5l`, `broken: "None"`. `audit` rows dated 2026-10-10 UTC: qa 4359, personal 3, matching the exported counts. The 10-09 personal line with `broken` and the `audit export failed` lines for disposable orgs are the pre-fix build (campaign 1, J-D9), not repeated. The S3 object itself is BLOCKED (see Archive).

## Defects

| ID | Severity | Title | Repro | Evidence | Suspected component |
|---|---|---|---|---|---|
| D1 | major | `approval::resolve` audit does not record the approver's decision; denials are `decision=allow`, `detail={}` | Resolve a tool approval with `deny`; query `audit where action='approval::resolve'` | 26/26 rows `detail={}`; row 5077 (`01M4MQPCQ67D4PJ9G8316NDTJ1`, deny) `decision=allow` | `daimyo-engine` approvals resolve path; `daimyo-workflow/src/approvals.rs` |
| D2 | major | Approval expiry and cancel are not audited (workflow and tool) | Let a tool approval expire (`approvalTimeout`); query audit by approval id | 0 rows for 5 expired + 7 canceled workflow approvals, 1 expired + 2 canceled tool approvals; spec §9.4, §15.2 | approvals sweeper (`daimyo-workflow`), tool approvals sweep (`daimyo-engine`) |
| D3 | major | An unvalidated workflow name poisons the outbox; `outbox_failing_rows{qa}` stays 2 and the run never advances | Start a script run (or save) with name `Bad Name` | outbox 8736/8737 attempts 25 `invalid subject format`; run `01M4MQJ4MJ1EZCDJZB62QHNZFY` `running`, 0 steps; gauge 2 | `daimyo-api` workflow-scripts name validation; `daimyo-engine` subject build; `daimyo_events::outbox` |
| D4 | minor | `skipped_paused` is never counted | Pause a schedule across two slots, then scrape `schedule_fires_total` | `p2-tick/tick` paused 07:03:30–07:09:42Z, no `skipped_paused` series; `schedules.rs` `NOT paused` filter | `daimyo-store/src/schedules.rs`; `daimyo-workflow/src/schedule.rs` |
| D5 | minor | `daimyo_memory_search_duration_seconds` never observed | Run `POST /v1/memory-stores/{s}:search` on a search store, scrape | HELP/TYPE only, no samples after N's searches | `daimyo-engine/src/memory.rs` search path (no `observe_memory_search` call) |
| D6 | minor | `daimyo_active_sessions` stale per replica, not refreshed on scrape | Close all hot sessions, scrape both pods | pod `8dntp` 2, `8tzhp` 1, DB hot 0 | `daimyo-engine/src/session/mod.rs` (`refresh_hot`), `daimyo-api/src/routes/metrics.rs` (no refresh) |
| D7 | minor | Audit `resource` formats are inconsistent: `files/<key>`, `orgs/qa/files/<key>`, `memory-stores/<s>`, `agents/…` and `orgs/…`; 31 `file::write` rows have no `op` detail | `select split_part(resource,'/',1), count(*) from audit group by 1` | 33 prefix variants for `file::*` and `memory::*` | `daimyo-engine/src/files.rs`, `memory.rs`, `audit.rs` |
| D8 | major | **Cross-install leak:** a Policy CR in disposable org namespace `org-e2e6a2e0` was mirrored into **prod** `policies` | `kubectl apply` a Policy in `org-e2e6a2e0` (org not in prod `orgs`) | prod `policies(org_id='e2e6a2e0', name='j2-audit-admin', updated_at 07:16:27Z)`; removed when the CR was deleted | `daimyo-controller` policy mirror (`daimyo-config`), which mirrors by namespace without checking the org against its own `orgs` table |
| D9 | minor (needs investigation) | Disposable controller did not mirror a Policy CR in its own org namespace | Same CR; 10 min later `policies` = 0 rows, no policy log lines; verify returns 403 | disposable DB `policies` 0 rows | disposable install controller (policy mirror) or namespace watch scope |
| D10 | minor (installer) | `e2e-aether.sh --m8` asserts `fired >= 3` on the post-kill replica's counter; counters reset on pod restart | Run `--m8` | `AssertionError: metrics fired=2 < 3 fired slots` (07:13 slot fired by the old pod, 07:14 and 07:15 by the new one) | `scripts/e2e-aether.sh` M8 probe (should sum across replicas or use `increase()`) |

Observations (no defect filed):
- O1: grader task has its own trace, not linked to the caller (spec only requires a link to the admitting request).
- O2: `tool::call` `ask` decisions are audited as `decision=n/a` (the approval is the decision; not allow/deny).
- O3: no span for the durable resume; visible only in the event and the WARN log.
- O4: `tasks_total` has no `state="rejected"` series; 27 `rejected`/`limits` rows since 05:33Z are counted only in `admission_rejections_total{limit=org|sessions}`.
- O5: `supervision ended` log line lacks `trace_id` (known).
- O6: campaign 1 J-D6 (double count of adopted canceled tasks) did not reproduce: tasks_total matches the DB after the old replicas drained.

## Campaign 1 J-D status (re-observed)

| ID | Status now |
|---|---|
| J-D1 chain verify | PASS (7876 records) |
| J-D2 audit coverage | PARTIAL: D1, D2 |
| J-D3 append-only | PASS (grants and triggers); tamper detection BLOCKED (D9) |
| J-D4 metrics moving | PASS except D4, D5, D6 |
| J-D5 spend units | PASS (float, matches ledger) |
| J-D6 double count | PASS (tasks_total = DB after drain) |
| J-D7 session transcript | BLOCKED (S3) |
| J-D8 late artifacts | BLOCKED (S3); not re-tested via API |
| J-D9 export once per org | PASS (one replica, one row per org) |
| J-D10 traces | PASS (server and sidecar spans joined) |
| J-D11 Prometheus scrape | not checked (Prometheus not read; pod proxy used) |
| J-D12 log fields | PASS |
| J-D13 envelopes | PASS |
| J-D14 subjects | PASS since 17:00Z 2026-10-10 |

## Incident (disclosure)

At 07:16Z I applied the temporary Policy `j2-audit-admin` to org-e2e6a2e0 (the disposable org) through the shared cluster. Production's controller mirrored it into prod's `policies` table (row org_id `e2e6a2e0`). The disposable's controller did not. I deleted the CR at ~07:22Z and confirmed the prod row was removed (count 0). The prod `policies` table has only `qa` rows now. No other prod row was touched by me. Logged as D8, plus D9 for the disposable side. Main should check whether any other disposable-org Policy, Agent or ConfigBundle reached prod the same way.

## Cleanup

- Prod `org-qa`: Policy `j2-audit-admin` (temporary) deleted; `kubectl get policy -n org-qa` shows no `j2-`.
- Prod `org-e2e6a2e0` (namespace not in prod's orgs): Policy `j2-audit-admin` deleted; prod mirror row removed (verified 0).
- Disposable `daimyo-e2e-6a2e0b51`, `org-e2e6a2e0`, `e2e6a2e0-tasks`: deleted by exact name (namespaces deleted; `kubectl get ns` → NotFound).
- Org `e2e6a2e0` (cluster-scoped, exact name): deleted.
- ClusterRole and ClusterRoleBinding `daimyo-e2e-6a2e0b51-server`: deleted.
- GitLab deploy token 114: `DELETE projects/so%2Fdaimyo/deploy_tokens/114` returned success.
- Port-forwards to the disposable API stopped; the disposable verify Job deleted with its namespace; local token file removed.
- Audit rows, ledger rows, outbox and archives created by my probes are system records and stay (`audit::verify` rows, the temporary policy's rows).
- Grafana queries used the existing read-only datasource token in `/tmp/j-gt` (left by campaign 1); no token value appears in this document.
