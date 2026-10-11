# E2E campaign 2 — Area K: resilience (disposable install)

Tester: TestK. Date: 2026-10-11 (UTC). Build: main `c3244e3f21bf151e2856b6db905c2dd8dedbb417` (server `sha256:76afcc50…`, sidecar `sha256:c3858741…`, echo `sha256:c97db96d…`, workflow-runner `sha256:3d6b61a2…`, claude-code harness `sha256:60e7a1f4…`, rubric-grader `sha256:ccc566cd…` resolved from its `main` tag because it has no c3244e3 tag, as the script's fallback does).
Spec: §8.5, §8.7, §11.3, §11.5, §11a.2, §11c.2, §11c.3, §12.6, §6.4, §18.4. Campaign 1 K (`2026-10-10-k-resilience.md`) re-run.

## Venue

- Disposable install `scripts/e2e-aether.sh --keep --id c2a7e4b1 --tag c3244e3f… --m3 --m8` (Mac checkout `~/projects/daimyo` at `b2594dc`; script/chart from that checkout). id `c2a7e4b1`, org `e2ec2a7e`, namespaces `daimyo-e2e-c2a7e4b1` (system), `org-e2ec2a7e` (config), `e2ec2a7e-tasks` (tasks), deploy token 111.
- Install changes (disposable only):
  1. `config.toml` `[harness.images]` added `workflow-runner` and `claude-code` digests (the e2e script has no flag for the runner). Config ConfigMap `daimyo-e2e-c2a7e4b1-config` replaced + rollout.
  2. Server scaled to 2 replicas (spec §18.4).
  3. Test CRs in `org-e2ec2a7e` (all `Ready=True`): Agents `k2-echo-sess` (sessions idleTtl 3m), `k2-durable` (durability `onLost: resume`, maxResumes 3), `k2-grader` (rubric-grader image, `grade`), `k2-echo-out` (calls `k2-grader.grade`, `k2-echo-out.say`), `k2-echo-trig` (trigger `daimyo.e2ec2a7e.ext.k2`), `k2-echo-trig2` (clone of echo spec, trigger `…ext.k2b`); Workflow `k2-wf` (echo → approval `user:e2e` → echo); Policy `k2-user` (User: agent::invoke, workflow::start, approval::resolve, sandbox, file, schedule, session actions). `ticker` (script's 1-minute schedule) used for the schedule kill.
  4. Pod `k-tools` (natsio/nats-box) in system ns for in-cluster curl/nats calls.
- **No model spend**: fake LiteLLM only; every task is echo, browser-probe or rubric-grader (deterministic). The memory-sync check needs a real model and was not run (see BLOCKED).
- Logs and raw outputs: `/tmp/daimyo-k2/` on the Mac (`k3.log`, `k5.log`, `B2.log`, `C.log`, `D.log`, `E.log`, …). Not committed.

## Results

| ID | Check | Result | Ids |
|---|---|---|---|
| K1b | Force-kill lease holder (2 replicas), task mid-run | **PASS** | task `01M4MX3QYF1JF7WGBT7QNC27CK` |
| K1a/K1c/K1d | Graceful kill, both-replica kill while unsupervised, kill while admitted | NOT RUN | (time; K1b covers adoption) |
| K2 | Server kill during a session turn (60 s turn, > 30 s lease) | **PASS** with D-K2-4 (minor) | session `01M4MX6E6MS0H8KPQ6A93WBPN3`, turn1 `01M4MX6EEYVVDZ71E3QK90QG2H`, turn2 `01M4MXCYQBJCSAS80MVGHTCRT4` |
| K3 | Kill during workflow agent step, and during approval resolve | **PASS** | run `01M4MYAX5KYRYYF2JPTBE2QXR2`, approval `01M4MYCQ001NVZ9CJKWVQZNRGW` |
| K4a | Kill during long user-sandbox exec | **PASS** | sandbox `01M4MZ12JHFWW401E0SD7XWYYW` |
| K4b | Kill while a task creates its sandbox; leak check | **PASS** (K-D5 stays fixed) | task `01M4MZ9Z7G82ZZHAY274ZEH9FW` |
| K5 | NATS outage (sts 0 for ~80 s): outbox, API readiness, task, triggers | **PASS** | task `01M4MZHTNADH7M53TSKYCS1BEB`; trigger `k2-full2` |
| K6 | Postgres stop (fast) in the dev container | **PASS** | task `01M4MZX653QPBPJ6GFWEEKBSFQ` |
| K7 | `rollout restart` with 5 running tasks | **PASS** | `01M4N00HPZ…`, `01M4N00K6H…`, `01M4N00MZK…`, `01M4N00PTK…`, `01M4N00RKP…` |
| K9 | Singleton loops and sweeper after restarts | **PASS** | advisory keys 1,2,4,5,6,8 on one replica |
| A | Kill exactly at a schedule slot (`ticker`, 1-minute cron, 2 replicas) | **PASS** | slot `20261011T081000Z` |
| B | Kill during a script workflow agent step | **FAIL** → D-K2-1, D-K2-2 | run `01M4N19RWWTHK8J2X4AZATBF9B` |
| C | Kill during an outcome grading round | **FAIL** → D-K2-3 (caller result correct) | caller `01M4N1TJ45RR1SEWSNT9PR1KNH` |
| D | Files upload with server kill (mid-PUT and before complete) | **PASS** | `projects/marrow/k2/d-midput.bin`, `d-precomplete.bin` |
| E | Durable task (`onLost: resume`) after pod deletion | **PASS** | task `01M4N20VCP8R6S40Y9M5NFH1G4` |
| E-ctl | Non-durable task (`echo`) after pod deletion (control) | **BLOCKED** (env) | `01M4N2N9B5TRG1SJ59737Z5XWQ`, `01M4N2YTC50WMK6H4M95HBT4FH` |
| M | Postgres blip during a memory sync (harness agent, memory store) | **BLOCKED** (env, and no real LiteLLM configured) | — |

## Per-check evidence

### K1b — force-kill lease holder, 2 replicas (PASS)
- Task `01M4MX3Q…` (echo sleepMs 60000). Holder `…-76r8n-1` force-deleted 07:16:42. Adopted by `…-xjbkq-1` at 07:17:12.8 (`adopted task`, lease TTL ~30 s); `succeeded` 07:17:42.
- `task_events`: 5 rows, 5 distinct sequences; `grants` unrevoked 0. Pod samples: one replacement pod after the kill.

### K2 — session turn kill (PASS, with a minor note)
- Session `01M4MX6E…` (`k2-echo-sess`, idleTtl 3m). Turn1 (sleepMs 60000) running 07:18:22; both replicas force-killed 07:18:42.
- Turn1 ended `lost` at 07:19:13 (no orphan `running`). Session pod survived the server kill (2/2 Running) and was `hot` until idle.
- Turn2 `POST /v1/sessions/{id}/messages` at ~07:21: session cold-resumed, turn2 `succeeded`. `sessions.workspace_ref` = `sessions/marrow/k2-echo-sess/…/workspace-1.tar.zst` saved at going cold.
- **D-K2-4 (minor):** §11a.2 says a crash turn leaves the session `cold`. The session stayed `hot` for ~2.5 min (until idleTtl) after its turn was `lost`.

### K3 — workflow step and approval-resolve kills (PASS)
- Run `01M4MYAX5…`. Kill 1 at 07:38:06 with step `first` task `running`; `first` succeeded (task `01M4MYAXF0…`).
- Approval `01M4MYCQ001NVZ9CJKWVQZNRGW` resolved (`approved`, `user:e2e`) then both replicas force-killed right after (07:48:29).
- Run `succeeded` 07:49:44. Steps: `first|1|succeeded`, `gate|1|succeeded`, `second|1|succeeded`. One approval row. Output contains all three.

### K4a — user sandbox exec kill (PASS)
- Sandbox `01M4MZ12…` (shell, ready). Exec `for i…; sleep 5; done; echo done > k4done` with both replicas killed at 07:50:08. Client saw tick 1–3 and curl rc 18; no `exit` event (expected for a non-resumable stream).
- The command kept running: `GET …/files/k4done` → `done`; sandbox `ready`. `DELETE` → 204.

### K4b — kill while a task creates its sandbox (PASS; K-D5 remains fixed)
- Task `01M4MZ9Z…` (browser-probe). Killed both replicas at 07:55:09 as sandbox pod `sandbox-01m4mzaqad07pnkfkexx2hymcx` appeared.
- Task ended `failed agent_error` (502 from sidecar, as in campaign 1) at 07:55:42.
- Sandbox row `01M4MZAQAD07PNKFKEXX2HYMCX` = `deleted`. After 150 s no `sandbox-*`, no `task-*` pod, no grants Secret left in `e2ec2a7e-tasks`.
- (The first attempt at 07:51 was invalid: its detector matched the K4a sandbox pod. That sandbox was then deleted by API.)

### K5 — NATS outage (PASS)
- `kubectl scale sts …-nats --replicas=0` at 07:58:59; back at 08:00:25 (`nats is reachable again` 08:00:47 in logs).
- During the outage every 5–7 s: `/readyz` **200**, `GET /v1/tasks` **200** (K-D4 fixed: campaign 1 had NotReady and 30 s timeouts). `outbox` unpublished rose 7 → 33; drained to 0 by 08:01:06; `max(attempts)=6`, `last_error` `ensuring streams … timed out`.
- Task `01M4MZHTNADH7M53TSKYCS1BEB` created during the outage: `succeeded`.
- NATS restart wiped JetStream (no persistence in the e2e chart); the server recreated `TASKS/AUDIT/TRIGGERS/WORKFLOWS-e2ec2a7e` and consumer `triggers-e2ec2a7e` (08:00:47).
- **Triggers after restore:** my first trigger publishes were malformed CloudEvents (no `time`, `sequence` int, `datacontenttype`); the consumer logged `trigger message is not a CloudEvent; acknowledged` (WARN) and dropped them. That is my input error, not a defect (campaign F saw the same). With a complete CE (`sequence: 1`) on `daimyo.e2ec2a7e.ext.k2` after the restart the agent trigger admitted a task `trig k2-full2`, principal `trigger:daimyo.e2ec2a7e.ext.k2`, trigger `{kind: trigger}`.

### K6 — Postgres stop in place (PASS)
- `pg_ctl stop -m fast` in `daimyo-e2e-c2a7e4b1-dev-postgres-0` at 08:05:33 with echo task `01M4MZX653…` running (sleepMs 60000).
- `/readyz` 503 at 08:05:33, 200 from 08:05:42. Neither server pod restarted or exited (RESTARTS 0, no terminated state). Task `succeeded` 08:06:36; 5 events, 5 distinct sequences. (The exec returned 137 because the DB container restarted under it; no server impact.)

### K7 — rolling restart with 5 running tasks (PASS)
- 5 × echo sleepMs 75000 all `running` at 08:07:33; `rollout restart` 08:07:33 → complete 08:07:51.
- All 5 `succeeded`, 5 events each, distinct sequences.

### K9 — singleton loops (PASS)
- `pg_locks` advisory: keys 1,2,4,5,6,8 granted to one replica (`…-2pnl9`); the standby (`…-h292n`) holds none. Key 3 (Timers) per tick.
- `sweeper started` logged only on the holder. Standby logs no `lock held elsewhere` noise (K-D8 fixed).

### A — schedule slot across a kill (PASS)
- Both replicas killed at the minute boundary 08:10:00 (`ticker`, `schedule/agent/ticker/every-minute/<slot>`).
- Every slot 07:07–08:12 has exactly one task (`idempotency_keys` joined to `tasks`), including the 08:10:00 slot that fired across the kill. `schedules.last_slot` = `20261011T081200Z`, `next_fire_at` 08:13:00 (advanced; no skip, no repeat).

### B — script workflow kill (FAIL: D-K2-1, D-K2-2)
- First attempt was invalid: my step lookup used `step_path LIKE 'step-a%'` (the path is `./step-a`) so the kill happened after the run had already finished (run ended 08:22:30). The second valid attempt is below.
- The **Python** script variant fails with `python scripts are executed by the python runner` (runner task `01M4N0ATB4…`): the fix `1c60fd3` (campaign 2 D-F4) is not in the `c3244e3` tag, so the deployed runner image has no Python support. Not a new defect; TypeScript used below.
- Run `01M4N19RWWTHK8J2X4AZATBF9B` (`const r = await agent("echo/say", {text:"s1", sleepMs:60000}, {key:"step-a"}); …step-b…`). Step `./step-a` task `01M4N1A26BSR0WGQ9VJ6FEV1T9` `running` 08:29:57; both replicas force-killed at 08:29:57.
- `step-a` **succeeded** 08:30:56 (task recorded it; the 60 s sleep finished). The runner's report of that result to the engine failed: runner task `01M4N19S40GVNVFFM5XKGY6EDD` `failed agent_error`, message `script call failed: 503 … unavailable … the request could not be completed` at 08:30:56.73.
- The controller pruned the run's workflow row at 08:29:59 (see D-K2-1). From then the engine logged every 30 s `workflow store error: workflow k2-script-b2-1791707372 is gone` / `workflow advance failed`.
- The run was still `running` at 08:37 and 09:00+ with `step-b` never created; the runner task was already `failed`.
- A fresh script run after the prune (`01M4N1RBNXM7KR4JR90KG5JQD7`) succeeded: the platform `workflow-runner` row is back. So only in-flight script runs are lost.

### C — outcome grading round kill (FAIL: D-K2-3; caller result correct)
- Caller `01M4N1TJ45RR1SEWSNT9PR1KNH` (`k2-echo-out.say`, text "draft one", outcome rubric "must not contain draft", grader `k2-grader.grade`, maxIterations 3).
- Attempt 1 succeeded 08:38:44. Grader `01M4N1V0DY3EB0CCECKST1DN7A` admitted 08:38:59. Both replicas killed 08:39:00 while it was `admitted`.
- Recovery created a **second** grader for the same iteration, `01M4N1VYF3X3QBPF76GXZSGAWB` (08:39:29.9). Keys differ: `outcome:<caller>:1:01M4N1V0AHY2…` vs `outcome:<caller>:1:01M4N1VYCCSZ…`, so admission did not dedupe.
- Both graders ran to `succeeded` (V0DY at 08:39:30, VYF3 at 08:39:48). Only VYF3's verdict was recorded: `task_grades` iteration 1 `passed=false` with grader `01M4N1VYF3…`, iteration 2 `passed=true` with grader `01M4N1X216…` (08:40:06 admitted).
- Caller `succeeded` 08:40:22, `failure_reason` null. Follow-up echo `01M4N1WGNQ…`.

### D — files upload with kills (PASS)
- `POST /v1/orgs/e2ec2a7e/files` presign for `projects/marrow/k2/d-midput.bin`; PUT of a 4,194,305-byte body started; both replicas killed 1 s later (08:40:51). PUT returned **200** (S3 path does not depend on the server).
- `:complete` after the restart with `{"sizeBytes":4194305}` → **204**. Listing shows `sizeBytes` 4194305.
- Second key `d-precomplete.bin`: PUT 200, kill before complete (08:41:03), complete after restart → 204; a repeated complete → 204 (idempotent).
- Minor: a complete body without `sizeBytes` returns **422** with plain text `Failed to deserialize the JSON body…` (not RFC 9457). See D-K2-5.
- Leftover: `projects/marrow/k2/d1.txt` presign-only row (never uploaded) — deleted in cleanup.

### E — durable task resume (PASS)
- Task `01M4N20VCP8R6S40Y9M5NFH1G4` (`k2-durable`, sleepMs 60000) running 08:42:28. Its pod `task-01m4n20v…` force-deleted 08:42:33.
- Engine relaunched a new pod with the same task id (`resumes_used = 1`); events: `admitted, starting, running, text, daimyo.task.resumed.v1 (seq 5), text, succeeded (seq 7)`. Sequence numbers continue without gap. `succeeded` 08:43:55.

### E-ctl and cluster block (BLOCKED)
- Control `echo` tasks (`01M4N2N9B5…` at 08:56, `01M4N2YTC5…` at 09:02) never reached `running`: pods stayed `Pending` or failed readiness (`did not start within 300s: timed out waiting for /readyz`), so the non-durable pod-loss outcome (expected `lost`) is **not measured**.
- Cause (env, not Daimyo): the namespace pod binding is denied by the Kyverno policy `arm-pool-guardrails` (`deny-ambient-namespace-on-arm-pool`, `limit-arm-pool-memory-requests`, `require-arm-ok-for-arm-pool`): "failed to GET resource … /api/v1/nodes/talos-neo: permission denied". Event on pod `task-01m4n36zz6…`: `FailedScheduling … admission webhook "validate.kyverno.svc-fail" denied the request`. A fresh bind probe `01M4N38NNYDHS9B88K9HH14F9Q` (09:06) was still `admitted` with its pod `Pending` after 150 s.

### M — memory sync with Postgres blip (BLOCKED)
- Not run: needs a harness task (real LiteLLM, moira/flash) and a task pod to bind; both blocked (the install points at the fake gateway; the cluster denies task pod binding, see above). The `claude-code` harness image is in the install config.

## Defects

### D-K2-1 (critical) An in-flight script workflow run is stranded `running` forever after a server restart
- **Repro:** start `POST …/workflow-scripts:run` with a TypeScript script whose first `agent(...)` call runs ~60 s. While that agent step is `running`, force-delete all server pods. The step succeeds, but the run never finishes; the engine logs every 30 s `workflow store error: workflow <name> is gone` / `workflow advance failed`.
- **Evidence:** run `01M4N19RWWTHK8J2X4AZATBF9B`; kill 08:29:57; controller log `08:29:59 removed the rows of an object deleted while unwatched kind=Workflow name=k2-script-b2-1791707372` and `08:30:00 … kind=Agent name=workflow-runner`. `select … from workflows where name like 'k2-script%'` returns no rows after the prune.
- **Mechanism:** `resync_deleted` (`crates/daimyo-config/src/controller.rs` ~L1490–1505) runs after each watch `InitDone` and deletes DB rows for any Workflow/Agent that has no CR. Ad-hoc script workflows (`workflow-scripts:run` stores a DB-only Workflow, spec §11.5) and the built-in `workflow-runner` Agent have no CR, so they are pruned.
- **Suspected component:** daimyo-config `controller.rs::resync_deleted`; daimyo-api `routes/scripts.rs` (DB-only workflows must be exempt from CR pruning, or be tracked by a non-CR source).

### D-K2-2 (major) The script runner gives up on one transient 503 and its failure does not fail the run
- **Repro:** same as D-K2-1. The runner's report of the completed `step-a` call got `503 unavailable` during the server restart; the runner job failed at once (`agent_error`, message `script call failed: 503 …`), with no retry.
- **Evidence:** runner task `01M4N19S40GVNVFFM5XKGY6EDD` events seq 4 `failed agent_error`; the parent step `script` stayed `running` for 7+ min after the runner task failed.
- **Expected:** the runner retries engine calls across a restart (spec §11.5 replay: "re-attaches to its task … the script restarts"), and a terminal runner failure fails the script step and run.
- **Suspected component:** `sdk/typescript/daimyo-agent-sdk/src/workflow-runner.ts` (no retry on `script-calls`), daimyo-workflow (runner job failure not propagated to the run).

### D-K2-3 (major) Outcome grader is admitted twice for one iteration when a server dies during grading
- **Repro:** caller with `outcome` (rubric + grader `k2-grader.grade`, maxIterations 3). Kill both replicas while the first grader task is `admitted`.
- **Evidence:** caller `01M4N1TJ45RR…`; graders `01M4N1V0DY…` (created 08:38:59, admitted at the kill, succeeded 08:39:30 unrecorded) and `01M4N1VYF3…` (created 08:39:29.9, the recorded grade). Idempotency keys `outcome:<caller>:1:<ULID>` differ, so no dedupe. `task_grades` has one row for iteration 1 only. Extra grader spend and an unlinked grader task.
- **Expected:** one grader task per iteration; a grader admitted before the crash is re-attached; grades link to it.
- **Suspected component:** daimyo-engine outcome loop (key derivation: non-deterministic ULID inside the key; recovery path re-admits instead of re-attaching).

### D-K2-4 (minor) Session stays `hot` after its crash turn is `lost`
- **Repro:** K2 above. Turn ends `lost` at 07:19:13; the session stays `hot` until idleTtl (~07:21:01 `cold`).
- **Expected (§11a.2):** "the turn ends failed (crash) or lost; the session becomes cold".
- **Suspected component:** daimyo-engine session supervisor (`lose_inflight` path).

### D-K2-5 (minor) Malformed JSON bodies on `:complete` are not RFC 9457 problems
- **Repro:** `POST /v1/orgs/e2ec2a7e/files/projects%2Fmarrow%2Fk2%2Fx.bin:complete` with `{}`.
- **Evidence:** `422`, body `Failed to deserialize the JSON body into the target type: missing field \`sizeBytes\``, plain text.
- **Suspected component:** daimyo-api request extractor (`crates/daimyo-api/src/extract.rs`), serde rejection mapping.

### Notes, not filed as defects
- Python script workflows fail on the deployed runner (`python scripts are executed by the python runner`): fix `1c60fd3` is newer than tag `c3244e3`. Needs a redeploy, not a fix.
- The e2e harness `--m8` probe asserted `daimyo_schedule_fires_total >= 3` across a kill; the counter is per process and resets on restart, so that assertion is wrong (the install still stopped at EXIT=1 after the probe).
- Cluster: Kyverno `arm-pool-guardrails` denies task pod bindings in every tasks namespace (`permission denied` on GET `/api/v1/nodes/talos-neo`). Environment issue for aether; blocks every task pod, including other areas.

## Not covered in this area
- K1a, K1c, K1d, K8 (deadline storm), K-D11 long-turn positive path (only the killed 60 s turn), K-D13 handle-less reap, session going cold by idle (not timed), memory sync with Postgres blip (M), non-durable pod-loss control (E-ctl).

## Cleanup
- Resources created in `org-e2ec2a7e` and `e2ec2a7e-tasks`, all removed with the disposable install (see below). Presign-only `projects/marrow/k2/d1.txt` deleted by key.
- Install teardown: namespaces `daimyo-e2e-c2a7e4b1`, `org-e2ec2a7e`, `e2ec2a7e-tasks`; Org `e2ec2a7e`; ClusterRole/Binding `daimyo-e2e-c2a7e4b1-server`; deploy token 111. Shared CRDs untouched.
- Prod (`qa`, `org-qa`): nothing created or touched.
