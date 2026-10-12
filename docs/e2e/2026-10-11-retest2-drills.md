# Campaign 2 re-test 2, drills area (R2Drills / tester R2DrillsB)

Date: 2026-10-11 to 2026-10-12 (UTC; the install ran 02:46 to 03:55 UTC on 2026-10-12).
Build: install `ea550056` built from tag `fb7f18ab8a44a04c021e1904464ea83d4b61e3d2` (`--keep --m3 --m8`, id `ea550056`, Org `e2eea550`, namespaces `daimyo-e2e-ea550056`, `org-e2eea550`, `e2eea550-tasks`). Prod was not drilled. No tokens are printed here.
Access: own port-forward on 19125 (`svc/daimyo-e2e-ea550056-api`), re-opened after the server pods were replaced. The listener on 19123 belongs to another tester and was left alone.
Models: none. The install uses the fake LiteLLM gateway, and all drill tasks are held echo-image tasks (no model calls).

## Install gate (script result)

- The script exited 1 at the M8 assertion: `metrics fired=2 < 3 fired slots`. The M3 steps before it passed: sandbox `01M4Q06RSAPMVQEH07W0JGD550` deleted, no sandbox or probe pods or Secrets left in `e2eea550-tasks`, and `caller` delegation done.
- The install was kept (`--keep`), and I did not re-run the script.
- G-N5 (the `--m3` sandbox assertion scopes to its own sandbox): PASS, as far as the log shows. The sandbox check passed, and the only other Secret in the tasks namespace was `daimyo-e2e-registry`, which the check ignores.

## Defects

| ID | Result | Evidence |
|---|---|---|
| M-D4 | **FAIL** (not within 60 s, in two toggles) | Held task `01M4Q2MAC5PYCYPJ6P7YYGVW7S` (`d-r2-mcp`, `sleepMs 900000`). Its first call `a-parked` parked as approval `01M4Q2NDSFXZJVRA1Y072VE540` (audit 65, `agent:fake_lookup=ask`, 03:31:53). Org patched to `toolPolicies: [{name: fake_lookup, policy: deny}]` at **03:32:05**. Next call at +2 s (`b-after-patch`, audit 68, `agent:fake_lookup=ask`, approval `01M4Q2NV2PYAJQSHGFV7RSXW0X`). The first denied call was at 03:33:25 (+80 s, audit 71, `tool::call deny {org:fake_lookup=deny}`, `-32002 ... (org:fake_lookup=deny)`, no approval row). Second toggle: Org set to `[]` at 03:34:16 and deny again at 03:35:24. Probes then gave ask at +7 s (03:35:31, approval `01M4Q2W2JH…`), ask at +30 s (03:35:54, `01M4Q2WS92…`), ask at +56 s (03:36:20, `01M4Q2XJAR…`), and deny at +92 s (03:36:56, audit 78, `org:fake_lookup=deny`). So the flip lies in (56 s, 92 s] for the second toggle and in (2 s, 80 s] for the first. Expected (spec §9.4 and fix commit `adbafd9`: "a running task sees an Org change within 60 s"): denial by +60 s. Actual: still `ask` at +56 s, deny only later. Not finer-grained than the probe interval. [INFERENCE] The lag comes from the grants Secret rewrite on the lease heartbeat plus kubelet secret-volume propagation. The fix path (`52bf043`, `adbafd9`) was not reproduced beyond these measurements. Parked approvals created before the deny (`…2NDSF…`, `…2NV2P…`, `…2W2JH…`, `…2WS92…`, `…2XJAR…`) stayed `open`. Install deleted afterwards, so they are moot. Task canceled 03:36:58. |
| D-Q1 | PASS (after install fix) | Install had no `workflow-runner` image pin. Run `01M4Q3292BZPA8H8QBWH1776JP` (03:38:54) failed at once with `the workflow-runner image is not configured` (not a quota test; see new defect RD2-01). Fix: `[harness.images] "workflow-runner" = registry.gitlab.home.shdr.ch/so/daimyo/daimyo-harness-workflow-runner@sha256:fe1a6e8a2bdfa89d067c4b3eacf8d6587fa08543bf8934f2d4c01d0191566ec0` in the install ConfigMap, server rolled out 03:40:12. Org `quotas.concurrentTasks: 1`. Hold `01M4Q31FWJ59RZNVVRDJR95MT8` (`d-r2-dur`, `sleepMs 900000`) running from 03:38:29. Run `01M4Q35DP40D0Z4BTFVHJDNRV4` (`workflow-scripts:run`, 03:40:37): `pending`, then `running`. Step `script` `pending` with error `1 org tasks are active, the limit is 1`, and an armed timer (`01M4Q35RPKNB2A0TDHSZZVGYF3`, due 03:40:58; retries at 03:40:39, 03:40:41, 03:40:46, 03:41:13). Hold canceled 03:41:01, canceled 03:41:04. Step task `01M4Q36GY57TMBGBGEVP8XHSBK` admitted 03:41:13, run `succeeded` 03:41:23. Never `running` without steps. Caveat: the ticker schedule's fires were `rejected` by quota during this window, as expected. `concurrentTasks` set back to 10 afterwards. |
| E-D3 | PASS | Scaled to 2 replicas 03:41:59 (`…-server-76d7c9b77-dxwh9`, `…-xdf7d`). Session `01M4Q382CW94YME2GF87SNQ0NR` (`d-r2-sess`) created 03:42:04. Turn task `01M4Q38873MRY7BQNVFMWMMTAC` (`sleepMs 60000`), running 03:42:16 in pod `task-01m4q382cw94yme2gf87snq0nr`. Force-deleted both server pods at 03:42:47. Replacements `…-49s4q` and `…-jc2xq` Ready 03:43:00. `49s4q` logged `holding the adoption lock` at 03:42:48. Turn `succeeded` 03:43:16, `result {"echo":{"text":"e-d3-turn","sleepMs":60000}}`. Events stored once: `task_events` for the turn has 5 rows, sequences 1..5, all distinct. The session event stream (SSE, `GET /v1/sessions/…/events`) has sequences 1..7, all distinct and in order, with the turn's terminal state event once (seq 7). Session left `hot`; the namespace delete removed it. |
| O-D2 | BLOCKED | The fixture exists (`d-r2-dur` grant `o2` with allowlist `o_slow_read: allow`, annotated `o2-mcp` with `readOnlyHint` and `idempotentHint`). The check needs a harness agent that re-issues the interrupted MCP call after resume. The install has no harness image pinned, and `fake-litellm` serves no completions (`--real-litellm` was not used). An echo task cannot exercise the replay path. Not run. |
| O-residual | PASS (per the O-retest description; the defect text itself is not in the docs) | Description used: unreadable or missing journal segment (`2026-10-11-retest-o.md`, row O-residual). Task `01M4Q3GP5JEGWVZA35Q70J3QAD` (`d-r2-dur`, `sleepMs 900000`) running 03:47:00. Removed `tasks/marrow/d-r2-dur/2026/10/01M4Q3GP5JEGWVZA35Q70J3QAD/journal/events-000000000001.jsonl` from the install's S3 data dir (rm, not re-checked after the drill). Force-deleted pod 03:47:26. Events: `resumed.v1 {attempt:1}`, then `lost`, `failureReason lost`, `failureMessage "the journal could not be read to guard interrupted calls; not resumed"`, `resumes_used 1`, ended 03:47:29. Not stuck `running`, and the reason is stated. |
| S3-04 | PASS (emulated order) | I used `--keep`, so the script's own teardown did not run. I emulated its order: Org annotated `daimyo.shdr.ch/confirm-delete=e2eea550`, Org deleted with `--wait` (gone), then the 3 namespaces (gone), then ClusterRole/ClusterRoleBinding `daimyo-e2e-ea550056-server` (both NotFound after the delete), then deploy token `129` (name `daimyo-e2e-ea550056`, deleted; list shows no match). |

## M8 assertion (the install gate's failure): cause

Cause: **counter reset by the server restart, not a skipped slot and not a short window.** The probe's assertion compares a per-process counter with the total number of slots across a kill.

- `daimyo_schedule_fires_total{result="fired"}` is an in-memory counter in each server process (`crates/daimyo-engine/src/metrics.rs`). The fire path in `crates/daimyo-workflow/src/schedule.rs` increments it on `Fire::Fired`.
- Fires (DB, UTC): slot `02:50:00` task `01M4Q08R1SMTY24SW5Z91428MV` created 02:50:01, succeeded. Slot `02:51:00` task `01M4Q0AJM731RSDMKYFEQKB79N` created 02:51:01, succeeded. Slot `02:52:00` task `01M4Q0CCZG3JC0BKA9K1CB7NEV` created 02:52:00, succeeded 02:52:15. Each fire was 0 to 1 s after its minute, so none was late and none was skipped.
- The kill came at ~02:50:05. The replacement server pod `…-mcd6g` started 02:50:06, so the 02:50:00 fire was counted in the old process, which died with its counter.
- The scrape reads the new process only: `fired=2` is exactly the 02:51 and 02:52 fires.
- Schedule row at check time: `last_slot 20261012T025200Z`, `paused f`, consistent with a healthy schedule.

So the gate's M8 failure is a bug in the install probe, not the schedule. Fix the probe to sum fires across restarts, or to count only slots created after the restart, or to read the fire count from the DB. This is recorded as RD2-02.

## Core checks

| Check | Result | Evidence |
|---|---|---|
| Install reaches Ready (server, S3, issuer, echo, 3 fixture agents) | PASS | `d-r2-mcp`, `d-r2-dur`, `d-r2-sess` Ready=True after the fixture apply. |
| G-N5 (`--m3` sandbox assertion scoped to its own sandbox) | PASS | Install log M3 section, see above. |
| Org toolPolicies reach a running task | FAIL (bound not met) | M-D4 above. |
| Workflow run waits on capacity and starts when freed | PASS | D-Q1 above. |
| Session turn adopted after both replicas are killed, events once | PASS | E-D3 above. |
| Schedule fires on time across a kill | PASS (slots), FAIL (probe) | Slots 02:50, 02:51, 02:52 each on time. The probe's metric assertion failed (RD2-02). |
| Durable task whose journal is unreadable ends with a stated reason | PASS | O-residual above. |

## New defects

- **RD2-01 (minor, test-harness gap):** the e2e install cannot run workflow scripts. The chart needs `config.harness.images.workflow-runner`, which the install script never sets (it has `--harness` only for `claude-code`, `codex`, `omp`). Every script run fails at start with `the workflow-runner image is not configured`. Repro: install `ea550056` as built; `POST …/workflow-scripts:run` returns `pending`, then the run fails at once (run `01M4Q3292BZPA8H8QBWH1776JP`). Expected: the install pins the runner digest, like the harness images.
- **RD2-02 (minor, test-harness bug):** the M8 probe's assertion `fired >= slots` compares a per-process Prometheus counter with slots that span a server restart. It fails whenever the kill lands after a fire. Repro: the install run above; the metric shows 2 for 3 slots, and the restart moved the 02:50 fire into the dead process. Expected: the assertion counts fires across the restart, or reads the DB.
- **RD2-03 (observation, not a Daimyo defect yet):** an Org `toolPolicies` change does not reach a running task within the 60 s stated in spec §9.4 in the two toggles measured. See M-D4. Main should confirm with a finer-grained probe (e.g. 2 s intervals) and decide whether this is the M-D4 fix's remaining lag.

## Cleanup

- Tasks: M-D4 task `01M4Q2MAC5PYCYPJ6P7YYGVW7S` canceled. D-Q1 hold `01M4Q31FWJ59RZNVVRDJR95MT8` canceled. E-D3 turn `01M4Q38873MRY7BQNVFMWMMTAC` succeeded. O-residual task `01M4Q3GP5JEGWVZA35Q70J3QAD` lost. The rest were in the install, deleted with it.
- Session `01M4Q382CW94YME2GF87SNQ0NR` was not closed explicitly, and was removed with its namespace.
- Install namespaces, Org, ClusterRole/Binding and deploy token 129 removed. Verified: no namespaces matching `ea550056` or `e2eea550`, no `e2eea550` Org, no cluster RBAC, no deploy token matching `ea550056`. The namespace `daimyo-e2e-ea550056` was Terminating for under a minute and then gone.
- Prod: nothing touched.
- Port-forward on 19125 killed.
- Scratch files in `/tmp/r2drills` removed.
