# E2E campaign 2, area P: schedules (§12.6)

Tester: TestP. Date: 2026-10-11, about 07:00–07:30 UTC. Prod build: server `c3244e3` (2 replicas, `daimyo-server-97cb9fd96-8dntp`, `-8tzhp`), chart as deployed. Disposable install `daimyo-e2e-5e2a0c01` (`--keep --tag c3244e3f21bf151e2856b6db905c2dd8dedbb417`, org `e2e5e2a0`), torn down at the end.

Tools: REST via `daimyo-smoke` token (`/tmp/daimyo-token.sh`, minted per call). MCP `/mcp?org=qa`. `daimyoctl` image `daimyoctl@sha256:7844e9bf…` run as one-shot pods in `org-qa` (`--token` from a fresh mint). Postgres via read-only `psql` on prod. Metrics read from each pod's `:9090` through the apiserver pod proxy (`kubectl get --raw …/pods/<pod>:9090/proxy/metrics`). Local `kubectl port-forward` sessions died repeatedly (about every 5 to 10 minutes), so I stopped using them. Prod `daimyo_*` series are not in Prometheus (campaign 2 F defect 9, unchanged).

Prod objects: Agent `p2-tick` (`org-qa`, project `qa`, echo image digest `sha256:fcc30586…`, labels instance/campaign). Schedules: `tick` (`* * * * *`, skip), `slow` (`*/3`, skip, sleepMs 200000), `slow-allow` (`*/3`, allow, sleepMs 200000), `zurich` (`20 9 * * *`, Europe/Zurich, skip).

Disposable objects (`org-e2e5e2a0`, deleted at the end): Agents `p2-ticker` (echo digest `sha256:c97db96d…`; `every-minute` `* * * * *` skip, `jit` `* * * * *` jitter 30s, `divzero` `*/5` with a runtime division by zero), `p2-dst` (Zurich DST cases), `p2-bad-cron`, `p2-bad-tz`, `p2-bad-jitter`, `p2-bad-noop`, `p2-bad-cel` (invalid CRs), Workflow `p2-wf` (timer step, schedule `wf-min` `*/2`), Policy `p2-wf-start` (workaround, see D-P1).

## Summary

| ID | Check | Result |
|---|---|---|
| P1 | Cron on an agent fires on time (prod `tick`, each minute 07:03–07:22; disposable `every-minute`) | PASS |
| P2a | Cron on a workflow, prod (`f2-sched`, campaign 2 F S-1) | PASS (from F) |
| P2b | Cron on a workflow, fresh org without an org Policy (disposable `p2-wf`) | FAIL (D-P1) |
| P2c | Same workflow after a Policy permits `workflow::start` for services | PASS (`wf-min` 07:22 succeeded) |
| P3 | Exactly one task per slot with 2 replicas, prod, over 19 slots (07:03–07:21) | PASS |
| P3b | Exactly one task per slot, disposable, 2 replicas, 07:09–07:22 | PASS |
| P3c | Replica pod killed mid-run; no duplicate or lost slot 07:20–07:22 | PASS |
| P4 | Pause: the slot passing while paused produces no task; `next_fire_at` held | PASS |
| P5 | Resume: next fire is the next future slot, not the paused one (no catch-up) | PASS |
| P6 | Run-now while paused and while active (REST and CLI); `next_fire_at` unchanged; key `manual/<ulid>` | PASS |
| P7 | Overlap skip (prod `slow` skipped 07:06, 07:12, 07:18; `skipped_overlap` counted) | PASS |
| P8 | Overlap allow (prod `slow-allow` fires while the previous run is still running) | PASS |
| P9 | Timezone Europe/Zurich fires at local time (prod `zurich` 09:20 CEST = 07:20Z) | PASS |
| P10 | DST `next_fire_at`: fall-back day, spring gap (2027 skipped), summer 09:00 | PASS (fall-back fire not observed live) |
| P11 | Jitter: fires at slot + offset in [0, 30s); offset deterministic per slot | PASS |
| P12 | Outage (server at 0 replicas 07:16:10–07:19:38): dropped slots never fire, newest slot fires on wake, `skipped_missed` counted | PASS (one wake slot consumed by overlap, see P12 notes) |
| P13 | Invalid CRs: bad cron, unknown timezone, jitter > 1h, no operation, bad CEL | PASS (5 reasons as spec §12.6) |
| P14 | Runtime input error (`divzero`): slot recorded `skipped_error`, advances, no task | PASS |
| P15 | Metrics on each pod's `:9090`: fires by result and `slots_skipped` reconcile with DB | PASS (except D-P3 attribution) |
| P16 | `daimyoctl schedules ls` | PASS |
| P17 | `daimyoctl schedules get` | PASS, but JSON omits `project` and `timezone` (D-P2) |
| P18 | `daimyoctl schedules pause|resume|run-now` | PASS |
| P19 | MCP `schedules_list` | PASS (tool requires `org` argument; no pause/resume/run-now MCP tools, as spec §12.6 lists) |
| P20 | Deleting the CR deletes its schedule rows | not run (performed at teardown; see Cleanup) |
| P21 | `skipped_paused` metric (race between claim and pause) | not observed; not reproducible on demand |

## Evidence

### P1, P3: agent cron and exactly-once (prod, 2 replicas)
- Mirror: `schedules` rows for `p2-tick` at apply (07:02:30). `next_fire_at` 07:03, 07:03, 07:03, 07:20 (zurich). REST list and MCP `schedules_list` agree.
- DB `tasks` where `trigger->>'kind'='schedule'` grouped by (schedule, slot): every (schedule, slot) pair has exactly one task, 07:03 to 07:21. Keys follow `schedule/agent/p2-tick/<name>/<yyyymmddThhmmssZ>` (`idempotency_keys`, no duplicate keys).
- Replica metrics (apiserver proxy): pod `8dntp` `fired{kind=agent}` 16, pod `8tzhp` 12. Sum 28 slot fires, plus run-now (not counted as a slot fire) = 29 accepted tasks. DB: 29 accepted non-rejected tasks including the run-now. [Reconciles.]

### P2: workflows
- Prod: F covered `f2-sched` and `f2-sched-allow` (S-1 to S-4). Not repeated.
- Disposable `p2-wf`, no Policy: the 07:19:33 fire logged `schedule run failed to start … the request is not permitted`, then `schedule slot skipped … reason: Error`. No `workflow_runs` row. Earlier fires (07:12, 07:14, 07:16, 07:18) also produced no run (their replica logs were lost in the restart; the DB has zero schedule runs for `p2-wf` before 07:22).
- Direct user call, same org: `POST /v1/orgs/e2e5e2a0/projects/marrow/workflows/p2-wf/runs` → `403 policy-denied`, `detail: the request is not permitted`, `policies: []`.
- Policy `p2-wf-start` (`permit (principal is Service, action == Action::"workflow::start", resource is Workflow)`) applied: the 07:22 fire succeeded (run `schedule/workflow/p2-wf/wf-min` at 07:22:01).

### P4, P5, P6: pause, resume, run-now (prod `tick`)
- 07:03:30 `POST …/schedules/tick:pause` (`{owner: p2-tick, kind: agent}`) → 200, `paused: true`, `nextFireAt` 07:04.
- 07:03:35 `:run-now` (paused) → 200 `runId 01M4MWCBFZGFD5QTC7CHK2TZ34`, key `schedule/agent/p2-tick/tick/manual/01M4MWCBB2X3K2WADR3YSY81MT`, input `"tick 2026-10-11T07:03:36.025416197+00:00"` (see D-P5). `next_fire_at` 07:04 unchanged.
- 07:04 slot passed while paused: no task for 07:04 (DB).
- 07:04:55 `:resume` → 200, `paused: false`, `next_fire_at` 07:05 (not 07:04). 07:05 task `01M4MWEXXV4WX4YBVRJ3MNHK3F` fired once.
- CLI run-now (07:22:43) → `{runId: 01M4MXFBWXQ66EQC7Q53RV65BE}`; `next_fire_at` 07:23 unchanged.

### P7, P8: overlap
- `slow` (skip, 200 s runs every 3 min): slot 07:06 skipped (`schedule slot skipped … reason: Overlap`, pod `8dntp` 07:06:00.19), 07:12 and 07:18 also skipped. Fires at 07:03, 07:09, 07:15, 07:21.
- `slow-allow` (allow): fires 07:03, 07:06 while 07:03 still running, 07:09, 07:12, 07:15, 07:18 (running at query time), 07:21.
- Disposable outage: the 07:16 run was interrupted by the server kill and only ended at 07:19:33.7. The 07:19 `every-minute` slot was consumed as `Overlap` (correct: the earlier run was still non-terminal).

### P9, P10: timezones and DST
- Prod `zurich` (`20 9 * * *`, Europe/Zurich): task `01M4MWXX…` for slot `2026-10-11T07:20:00` created at 07:20:00.25Z (09:20 CEST). After the fire `next_fire_at` = 2026-10-12 07:20Z.
- Disposable `p2-dst` (`next_fire_at` from the mirror): `30 2 25 10 *` Zurich → 2026-10-25 00:30Z (earlier offset of the repeated hour). `30 2 28 3 *` Zurich (2027 spring gap) → 2028-03-28 00:30Z (2027 skipped). `0 9 * * *` Zurich → 2026-10-12 07:00Z.
- Not observed: a live fire across a transition (would need time travel). The fall-back "fires once" rule and the spring-gap "never fires" rule rest on `next_fire_at` only.

### P11: jitter
- Disposable `jit` (jitter 30s, `* * * * *`): task create times within the slot: 07:09 +12.8s, 07:10 +18.3s, 07:11 +27.4s, 07:12 +29.2s, 07:13 +23.2s, 07:14 +27.1s, 07:15 +21.8s, 07:20 +17.9s, 07:21 +10.6s, 07:22 +15.2s. All in [0, 30s).
- 07:19 `jit`: created 07:19:33 (+33s). That is the wake-up fire: the server was down at the slot time, so the slot was due on restart, after jitter had elapsed. [INFERENCE: the delay comes from the outage, not from jitter.]
- Jitter > 1 h → `ScheduleInvalid` (below).

### P12: outage and missed slots (disposable, 2 replicas, server at 0 for 07:16:10–07:19:38)
- Fires before the outage: every-minute 07:09–07:16, jit 07:09–07:15, divzero 07:10, 07:15, workflow none (before the policy).
- After wake (07:19:38): `every-minute` 07:19 consumed as `Overlap` (the 07:16 run still non-terminal); `jit` 07:19 fired once (task `01M4MX9J179Y8AHGBFV9HC5FEH`, created 07:19:33, succeeded 07:19:57); slots 07:17 and 07:18 (every-minute), 07:16, 07:17, 07:18 (jit) never fired later (no tasks, no idempotency keys).
- Metrics on the restarted replica `skd8s` (before its kill): `agent skipped_missed` 5, `slots_skipped_total` 5 (every-minute 07:17+07:18 = 2, jit 07:16+07:17+07:18 = 3). `agent skipped_overlap` 1 (every-minute 07:19). Matches the DB.
- `last_slot`: every-minute and jit 07:19, `wf-min` 07:18 (refused, see P2). Next fire times advanced past the outage.
- Note: the wake fire of `every-minute` is skipped (overlap with a run the outage interrupted). Spec-consistent, but a user sees no fire for that minute.

### P13: invalid schedule CRs (disposable only)
- `p2-bad-cron` (`61 * * * *`): `Ready=False ScheduleInvalid`, message names the cron error.
- `p2-bad-tz` (`Mars/Olympus`): `Ready=False ScheduleInvalid`, `is not an IANA timezone`.
- `p2-bad-jitter` (`2h`): `Ready=False ScheduleInvalid`, `jitter exceeds 1h`.
- `p2-bad-noop` (no operation): `Ready=False ScheduleInvalid`, `names no operation`.
- `p2-bad-cel` (input `{nope: `): `Ready=False CelInvalid`, `schedules[0].input expression is invalid`.
- Each CR also has `Compiled=False SchemaMissing` because my test agents omitted `outputSchema`. That is my test-agent shape, not a schedule issue. (Not filed.)
- Not run: an unknown `operation` name (spec does not state the reason).

### P14: runtime input error
- `divzero` (`*/5`, input `1 / (size(scheduledAt) - size(scheduledAt))`): slots 07:10 and 07:15 each recorded `skipped_error` (metric `fires_total{kind=agent,result=skipped_error}` 1 on the replica that claimed it), `last_slot` advanced to 07:15, no task created.

### P15: metrics (apiserver proxy, per pod)
- Prod `8dntp`: `agent fired 16, skipped_error 2, skipped_overlap 2`; `workflow fired 12, skipped_missed 1, skipped_overlap 4`; `slots_skipped_total 1`.
- Prod `8tzhp`: `agent fired 12, skipped_missed 1, skipped_overlap 1`; `workflow fired 12, skipped_overlap 3`; `slots_skipped_total 1`.
- The agent `skipped_missed` on `8tzhp` has no outage behind it. See D-P3.
- Disposable at the end: `pbp45` `agent fired 1`; `tjktg` `agent fired 4, skipped_error 1; workflow fired 1, skipped_error 1`. Disposable outage counters are listed in P12.
- Counter names, labels and the `{org,kind,result}` set match spec §12.6.

### P16–P19: CLI and MCP
- `daimyoctl schedules ls -o json` (prod, one-shot pod): 4 items for `p2-tick` with `kind, owner, name, cron, paused, nextFireAt`. The `timezone` field is absent (see D-P2).
- `daimyoctl schedules get --kind agent --owner p2-tick zurich -o json`: `{kind, owner, name, cron, paused, nextFireAt}`. No `project`, no `timezone`.
- `daimyoctl schedules pause --kind agent --owner p2-tick zurich` → `{kind, owner, project, name, cron, timezone, paused: true, nextFireAt 07:20Z}`. `resume` → same with `paused: false`, `nextFireAt` 07:20Z unchanged (the 07:20 fire then ran). Pause and resume print `project` and `timezone`; `get` does not (D-P2).
- `daimyoctl schedules run-now --kind agent --owner p2-tick tick` → `{runId}`.
- MCP `tools/list` includes `schedules_list`. `tools/call schedules_list` needs `{"org": "qa"}` (`missing field org` otherwise, a 422 problem inside a tool result). Result lists 4 schedules with `paused` and `nextFireAt`. No MCP pause, resume or run-now tool exists; spec §12.6 lists only `schedules_list` for MCP, so this is consistent.

### P20: CR deletion
- Deferred to teardown (prod `Agent p2-tick`, explicit name). See Cleanup.

## Defects

**D-P1 (major): a scheduled workflow never runs in an org without an org Policy.** Baseline Cedar (`crates/daimyo-authz/baseline.cedar`) has `schedule::*` permits and `agent::invoke` for services but no `workflow::start`, `workflow::read` or `workflow::cancel` permit for any principal. A schedule fire for a workflow therefore fails at admission with "the request is not permitted", and the slot is recorded as `skipped_error` and advanced. Spec §12.6 says scheduled principals "pass baseline admission the way any service principal does", and §7.4 lists `workflow::start` among the actions without an exception note (only `audit::verify` has "no baseline permit"). A user's direct `POST …/workflows/<name>/runs` is refused the same way (403, `policies: []`).
- Repro: `kubectl apply` a Workflow `p2-wf` (`steps: [timer 2s]`, `schedules: [{name: wf-min, cron: "*/2 * * * *", timezone: UTC, input: '{"at": scheduledAt}'}]`) into an org with no Policy. Wait for a slot. Server log: `schedule run failed to start … the request is not permitted`; `schedule slot skipped … Error`; no `workflow_runs` row. Direct REST run as a user → 403.
- Evidence: disposable `e2e5e2a0`, `p2-wf`, 07:19:33 log lines; user probe 403 (above). Workaround to continue testing: Policy `p2-wf-start` (service `workflow::start` on `Workflow`). After it, `wf-min` 07:22 succeeded.
- Component: `crates/daimyo-authz/baseline.cedar` (no workflow permits) against spec §7.4 and §12.6.

**D-P2 (minor): `daimyoctl schedules get` drops `project` and `timezone`.** `pause` and `resume` print both; `get -o json` prints neither. A user reading one schedule cannot see its timezone. Repro: `daimyoctl --org qa schedules get --kind agent --owner p2-tick zurich -o json` (prod, 07:14). Component: `bins/daimyoctl` (schedules `get` output struct).

**D-P3 (minor): a slot dropped while paused is counted as `skipped_missed`, not `skipped_paused`.** The `tick` slot 07:04 passed while paused. On resume (07:04:55) it was dropped and counted in `skipped_missed` on the replica that then served it (pod `8tzhp`, `skipped_missed` 1, `slots_skipped_total` 1, no other missed slot in prod). [INFERENCE: timing and counts fit this; the counter has no timestamps.] Spec §12.6 defines `skipped_paused` for this result. Component: `crates/daimyo-workflow/src/schedule.rs` (resume path / `slots_in` count from `next_fire_at`).

**D-P4 (minor): a quota-rejected schedule fire is `rejected limits` with an empty message, and counted as `skipped_error`.** Prod 07:09: `tick` and `slow-allow` tasks `01M4MWP8MZKT…`, `01M4MWP9KGGF…` → `rejected`, `failure_reason: limits`, `failure_message` empty, while the org was at `concurrentTasks`. The slot is consumed (per §8.2 a quota rejection does not keep the key, so no retry). Operators see neither the cause nor a distinct metric (`skipped_error`). Component: schedule fire admission mapping (`crates/daimyo-workflow/src/schedule.rs`, `Skip::Error`) and the rejected task's message.

**D-P5 (observation, not filed): run-now's `scheduledAt` is not slot-aligned.** Run-now input is `"tick 2026-10-11T07:03:36.025416197+00:00"` (nanoseconds). Spec §12.6 defines `scheduledAt` as the slot. Only the key is spec-defined (`manual/<ulid>`). Probably acceptable; flagged for the spec owner.

## Cleanup
- Prod: `Agent p2-tick` (namespace `org-qa`) — deleted by explicit name at the end. Its schedule rows removed with the CR (P20 check).
- Prod CLI one-shot pods (`p2-ctl-ver`, `p2-ctl-help`, `p2-cli-*`) deleted by name.
- Disposable install `daimyo-e2e-5e2a0c01`: deleted namespaces `daimyo-e2e-5e2a0c01`, `org-e2e5e2a0`, `e2e5e2a0-tasks`; Org `e2e5e2a0`; ClusterRole and ClusterRoleBinding `daimyo-e2e-5e2a0c01-server`; deploy token 110.
- Port-forwards: all died on their own; none killed by this tester after the Main notice.
