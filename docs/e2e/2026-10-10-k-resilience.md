# E2E campaign — Area K: resilience (disposable install)

Tester: CampaignK. Date: 2026-10-10 (UTC times below). Spec: §8.5, §11.3, §11a.2, §12, §18.4.

## Venue

- Disposable install from `scripts/e2e-aether.sh --keep --m3 --tag 53ef50e0691a92a7370a1c65616ed0ed77f31f20`
  (harness copied with `git archive HEAD scripts deploy examples`, run from `/tmp/daimyo-k` on the Mac).
  - id `5a01abe7`, org `e2e5a01a`, namespaces `daimyo-e2e-5a01abe7` (system), `org-e2e5a01a` (config), `e2e5a01a-tasks` (tasks), deploy token 57.
  - Images: server `daimyo-server@sha256:bf21140b…`, sidecar `daimyo-sidecar@sha256:98730294…`, echo `echo-agent@sha256:14017071…` (all 53ef50e).
  - Fake LiteLLM only (model `e2e-fake`); no moira/flash anywhere in this area.
- The harness itself passed tasks 1, 2 (its own single-replica kill), 4 (caller → echo); task 3 (browser-probe) failed `agent_error` "list index out of range" — the exec-SSE/SDK mismatch CampaignG owns (fixed on main by 75193e0).
- Changes I made to the install (allowed: disposable):
  1. `kubectl scale deploy/daimyo-e2e-5a01abe7-server --replicas=2` (spec §18.4 runs two replicas; values-e2e has one).
  2. Persistent signer key: the e2e values use `[signer] kind="local"` with in-memory keys generated per process (see defect K-D10). I created Secret `k-signer` (`e2e5a01a.pem`, PKCS#8 P-256 named curve), mounted it at `/etc/daimyo-signer` on the server container and changed the config to `pemDir = "/etc/daimyo-signer"`. Done at 02:15Z; K1a–K1d, K2 (first session), K4a ran before; K2b, K3, K4b, K5–K8 after.
  3. Org quota `concurrentTasks` 10 → 25 for K8 (`kubectl patch org.daimyo.shdr.ch e2e5a01a`).
  4. Test CRs in `org-e2e5a01a`: Agents `k-echo-sess` (echo image, `sessions: {enabled: true}`), `k-echo-trig` (echo image, trigger on `daimyo.e2e5a01a.ext.k5`), Workflow `k-wf` (echo → approval → echo), Policies `k-user-sandbox`, `k-user-workflow` (permit the `user:e2e` principal sandbox/workflow/approval actions).
- Tooling: toolbox pod `k-tools` (natsio/nats-box: curl, jq, nats) in the system ns; API calls `curl` via `http://daimyo-e2e-5a01abe7-api` with a test-issuer token (`sub=e2e`); Postgres read via `kubectl exec …-dev-postgres-0 -- psql -U daimyo -d daimyo`.
- Pod/lease sampler (`/tmp/daimyo-k/sampler.sh`): every ~2 s logs `name/uid=phase` of every pod in `e2e5a01a-tasks`, server pods, and `id:state:lease_owner` of non-terminal tasks. Duplicate launch = more than one pod uid for one task.

## Results

| ID | Check | Result |
|---|---|---|
| K1a | Graceful server kill (1 replica) mid slow task | PASS |
| K1b | Force-kill the lease holder (2 replicas) mid slow task, SSE client attached | PASS |
| K1c | Kill both replicas; task finishes while unsupervised | PASS |
| K1d | Kill both replicas while task `admitted` with pod already created | PASS |
| K2 | Server kill during a session turn | FAIL (K-D1; also K-D2 found) |
| K3 | Server kill during a workflow agent step and right after an approval resolve | PASS (K-D7 latency noted) |
| K4a | Server kill during a long user-sandbox exec | PASS |
| K4b | Server kill while a task creates its sandbox; leak check after task end | FAIL (K-D5) |
| K5 | NATS outage: outbox backs off, drains, streams/consumers recreated, triggers resume | PASS |
| K5c | API availability during NATS outage | FAIL (K-D4) |
| K6 | Postgres restart in the install | PASS (K-D9 noted) |
| K7 | `rollout restart` of the server while 5 tasks run | PASS |
| K8 | Deadline storm: 20 tasks with 30 s / 5 s deadlines | PASS (K-D6 noted) |
| K9 | Singleton loops after restarts (advisory locks) | FAIL (K-D3) |

---

## K1 — server kill during a streaming slow task

### K1a: graceful delete, single replica (before scale-up)
- `POST /v1/orgs/e2e5a01a/projects/marrow/agents/echo/operations/say/tasks` `{"input":{"text":"k1a","sleepMs":60000}}` → task `01M4HRADXEERXKPHHCSEG0KTE8`.
- Running at 01:55:09; `kubectl delete pod daimyo-e2e-5a01abe7-server-69b9c574bf-mxj2k` at 01:55:19.
- Replacement `…-zr55x` listening 01:55:21; log `adoption scan … candidates:1` + `adopted task 01M4HRADX… lease_owner Some("…mxj2k-1")` at 01:55:47.8 (old lease expired 01:55:47.1: TTL 30 s, graceful shutdown did not release it); `supervision ended terminal Some(Succeeded)` 01:56:07.
- `task_events`: 5 rows (admitted, starting, running, text "k1a", succeeded), 5 distinct event ids; outbox 5 rows all published, attempts 0.
- Pods: one uid `a2b4fce7-…` over 32 samples. Result `{"echo":{"text":"k1a","sleepMs":60000}}`. **PASS**.

### K1b: force kill of the lease holder, 2 replicas, SSE client attached
- Task `01M4HRFDRGGJHW5SWYVNJQ8ZR2` (sleepMs 60000), lease `…-7w5r8-1`; SSE follower in `k-tools` (`curl -N …/events?after=<last>` with reconnect loop).
- 01:58:01 `kubectl delete pod …-7w5r8 --grace-period=0 --force`. `…-zr55x` adopted at 01:58:23 (`adopted task … lease_owner Some("…7w5r8-1")`), succeeded 01:58:52.8.
- Samples: lease `7w5r8` ×14 → `zr55x` ×12 → `succeeded:-`; one pod uid `f4b2b2c0-…`.
- SSE: one connection (served by the surviving replica) 01:57:44 → 01:58:52 delivered ids 1–5 once, stream closed after terminal.
- 5 events, 5 distinct ids, 5 outbox rows published once. **PASS**.

### K1c/K1d: task finishing while no replica supervises it
- K1c: task `01M4HRJZBADDGKJRQH1WDH4R9S` (sleepMs 30000, running 01:59:47) — both replicas force-killed at 02:00:14; the agent completed ~02:00:17 with no supervisor; adoption via resubscribe recorded `succeeded` 02:00:37 with the result `{"echo":{"text":"k1d","sleepMs":30000}}` (terminal event taken from the A2A replay). 5 events, one pod uid `e408be7b-…`, pod + grants Secret deleted.
- K1d: task `01M4HRPQHC2DEGRFYA62HWPBK4`; killed both replicas at 02:01:39 the moment `pod/task-01m4hrpqhc…` existed while the row was still `admitted` (the engine records `starting` only right before `running`, ~10 s after the pod is created). After the 30 s lease the new replica reused the existing pod (`starting` 02:02:08, `running` 02:02:08.9, `succeeded` 02:02:29). One pod uid `59f600e4-…` in 22 samples; no second pod. **PASS**.
- `grants_issued`: every task of K1 has 0 unrevoked rows.

## K2 — server kill during a session turn

The echo image works as a session agent (`examples/echo-agent` ignores `ctx.session`; `Agent.spec.sessions.enabled: true` is enough).

### K2 (first run, before the signer change)
- `POST …/agents/k-echo-sess/sessions` `{"operation":"say","idleTtl":"10m","maxLifetime":"1h","message":{"text":"k2 turn1","sleepMs":40000}}` → session `01M4HRSDT68EYSD1PCSWFM5ZAA`, turn-1 task `01M4HRSDW7RDKH84X5346BWEYM` (running 02:03:27, `lease_owner` NULL — turns are supervised by the session lease, not the task lease).
- 02:03:32 force-killed both server replicas.
- Result: the turn never completes and never fails. At 02:05 (90 s after the kill, 50 s after the agent's 40 s sleep) the task is still `running`, `task_events` stop at seq 4 (the text event), `updatedAt` 02:03:26. The new replica re-claimed the session (`sessions.lease_owner = …-hs7gc-1`) and turn 2 (`POST /v1/sessions/{id}/messages` `{"input":{"text":"k2 turn2"}}` → task `01M4HRX6NWZHJ4560YBBGBMFA2`) ran and `succeeded` at 02:05:11, while turn 1 stayed `running`.
- It was still `running` at 02:48 (45 min later) and is counted in `daimyo_active_tasks{org="e2e5a01a"}` (value 1, then 2 after K2b) and so in the org's concurrent-task quota.

### K2b (rerun after the signer change)
- Session `01M4HTTRYSY34EMZKJZ51YK7K2` (`idleTtl: 3m`), turn-1 task `01M4HTTS0Q9Q8S8FDHEG5B85Z4` running 02:39:01 (session lease `…m964d-1`); both replicas force-killed 02:39:07.
- 02:40: turn 1 still `running`; turn 2 `01M4HTXWCMFR07D36SV2F9E2YB` `succeeded` 02:40:30. Turn 1 still `running` at teardown.
- Cause (code read, `crates/daimyo-engine/src/session/supervise.rs` `run()` and `crates/daimyo-store/src/sessions.rs::next_pending_turn`): the adopting supervisor only drains turns with `state = 'pending'`; an in-flight `running` turn is neither re-attached (A2A resubscribe) nor failed (`crash`/`lost`), which §11a.2 requires. `lose_inflight` only runs when the pod is gone.
- **FAIL** → defect K-D1.

### Session going cold / close never works (found while waiting on K2)
- Session 2's last activity was 02:40:30 with `idle_ttl_s=180`. At 02:43:30 the replica logged `WARN session supervision stopped session=01M4HTTRYSY34EMZKJZ51YK7K2 error="backend handle: sidecar exited 1: "`; the session stayed `hot`, the lease passed `bjkzz` → `g8gnf`, and the same WARN repeated about once a minute (02:44:30, …). Session 1 logged the same WARN on every replica that claimed it (02:33:13, 02:35:14, 02:36:44).
- `POST /v1/sessions/{id}:close` → 200, `state: closed`; 50 s later both session pods `task-01m4hrsdt68…` (43 min old) and `task-01m4httrysy34…` were still `2/2 Running`, their `-grants` Secrets and `-config` ConfigMaps still existed, and `grants_issued` had an unrevoked `daimyo_api` grant for `01M4HTTRYSY34EMZKJZ51YK7K2`. `sessions.lease_owner` of session 1 stayed on dead replica `…hb445-1` (closed sessions are not re-claimed).
- Root cause, reproduced by hand: the supervisor runs `exec_in_sidecar(["snapshot","--url",…,"--dir","/workspace"])`, i.e. it execs a program named `snapshot`. The sidecar image is distroless with only `/daimyo-sidecar`:
  - `kubectl exec task-01m4httrysy34… -c daimyo-sidecar -- snapshot --help` → `the file snapshot was not found`
  - `… -- true` (the grant-renewal wake-up exec at supervise.rs:930) → `the file true was not found`
  - `… -- /daimyo-sidecar snapshot --help` → the sidecar's own `invalid snapshot request: unknown snapshot argument --help` (so the binary's subcommand works; argv[0] is missing).
- Going cold and close both snapshot first, so neither completes; pods, grants and ConfigMaps live until `maxLifetime` (default 7 d). → defect K-D2. (I deleted the two pods and Secrets by hand at 02:46 to free the namespace pod quota for K8.)

## K3 — server kill during a workflow step and during an approval resolve

- Workflow `k-wf` (`first`: echo `sleepMs 40000` → `gate`: approval for `user:e2e` → `second`: echo `sleepMs 20000`) applied in `org-e2e5a01a` (CRD schema now keeps step bodies; the shared CRD fix was live). Start needs a `workflow::start` permit for users (first try 403 `policy-denied`; added Policy `k-user-workflow`).
- `POST /v1/orgs/e2e5a01a/projects/marrow/workflows/k-wf/tasks` `{"input":{"text":"k3"}}` → run `01M4HVGNQREV52ZAETJVR7Y36E`.
- Kill 1, during the agent step: step `first` task `01M4HVGNSZ7MMVHC816MBT2R40` running 02:50:58 → both replicas force-killed 02:51:03 → task adopted and `succeeded`; step `first` ended 02:51:37.8.
- Kill 2, during resolve: approval `01M4HVK5SPZAC73MXMVN6EFZ4C` opened 02:52:07.9; `POST /v1/approvals/{id}:resolve` `{"decision":"approved","values":{}}` sent, both replicas force-killed 130 ms later (02:52:18.54). The resolve returned 200 (`resolved_at` 02:52:18.41, committed just before the kill). After restart: `gate` succeeded 02:52:37.9, `second` started 02:53:07.97 and succeeded, run `succeeded` at ~02:54:15.
- Duplicates: exactly 2 tasks for the run (`first`, `second`, attempt 1 each), 1 approval row, 3 `workflow_steps` rows with attempt 1. Output `{"first":{…"k3 first"…},"gate":{"decision":"approved",…},"second":{…"k3 second"…}}`. **PASS**.
- Latency: every step transition takes a fixed ~30 s, kills or not. No-kill baseline run `01M4HVT9M2T3HATEM9ZSKN3SBG`: first ended 02:55:31.09 → gate started 02:56:01.15; approval resolved 02:56:02.23 → gate ended 02:56:31.27; second started 02:57:01.30; second ended 02:57:35.17 → run ended 02:58:05.25. → defect K-D7 (minor).

## K4 — server kill during a sandbox exec

### K4a: user sandbox, long exec (before the signer change; user principal, so unaffected)
- Policy `k-user-sandbox` (permit `User` sandbox create/use/delete). `POST /v1/orgs/e2e5a01a/sandboxes` `{"class":"shell","ttl":"15m"}` → `01M4HRYSDZY7WQC31R4RDWR1H4` `ready`.
- `POST /v1/sandboxes/{id}/exec` `{"command":["sh","-c","for i in 1..8; do echo tick $i; sleep 5; done; echo done > k4done; echo finished"],"timeoutSeconds":120}`; both replicas force-killed at 02:06:25.
- Client: received `stdout` tick 1–3, then the stream ended with curl rc=18 (transfer closed mid-chunk) and no `exit` event. That is a clear, detectable error for an SSE client (no reconnect exists for exec, as expected).
- The command kept running in the sandbox: after restart, `GET /v1/sandboxes/{id}` → `ready`, `GET …/files/k4done` → `done`, a new exec `ls -la` worked (exit 0). `DELETE` → row `deleted`, pod gone. **PASS**.

### K4b: task-owned sandbox, server killed during sandbox creation
- `browser-probe.probe` task `01M4HSMCHTS2D5T4NMTHWDG1VP` (url `http://e2e-web.daimyo-e2e-5a01abe7.svc:8080/`). As soon as `pod/sandbox-01m4hsmxtqff753vz7kq97zb39` appeared (02:18:08) I force-killed both replicas; the sandbox row was `creating` (the create request was still in flight).
- Agent side, clearly reported: the task failed `agent_error` with `Server error '502 Bad Gateway' for url 'http://127.0.0.1:15003/v1/orgs/e2e5a01a/sandboxes'` (adopted 02:18:38.3, failed 02:18:38.6).
- Leak: task-end cleanup set sandbox row `01M4HSMXTQFF753VZ7KQ97ZB39` to `deleted` (updated 02:18:38.7, `backend handle` NULL), but the pod (labels `daimyo.shdr.ch/sandbox=01M4HSMX…`, `owner-task=01M4HSMC…`, `activeDeadlineSeconds: 900`) stayed `Running` (seen 02:19:57), went to `Error` when its active deadline passed (~02:33), and the `Error` pod object was still in the namespace at teardown (40 min). Nothing deletes it: the reaper only looks at non-deleted expired rows, and cleanup needs the handle.
- **FAIL** → defect K-D5.
- Note: the first K4b attempt (02:07, before the signer change) failed `agent_error` before creating any sandbox. The cause was the per-replica signer keys (K-D10): task tokens minted by one replica are rejected (401) by the other.

## K5 — NATS restart

- Trigger fixture: Agent `k-echo-trig` with `triggers: [{subject: daimyo.e2e5a01a.ext.k5, operation: say, input: '{"text": "trig " + event.data.n}'}]`; events published from `k-tools` with `nats pub daimyo.e2e5a01a.ext.k5 -H Nats-Msg-Id:<id> <CloudEvent with subject=daimyo.e2e5a01a.ext.k5>`. Baseline `base1` → task `01M4HSWCGZ3A15Q8AY20TNYCHM` `succeeded` (`trigger.kind=trigger`).
  - My first trigger used the task-state subject `daimyo.e2e5a01a.tasks.marrow.echo.*.state` and never fired (consumer `state-triggers-e2e5a01a` acked stream seq 160, no task, no log): triggers are matched against the CloudEvent `subject` (`agents/echo/tasks/<id>`), not the NATS subject. Already filed by CampaignF as F6; cross-reference only.
- K5a (long outage): 02:22:57 `kubectl scale sts daimyo-e2e-5a01abe7-nats --replicas=0`; 02:23:09 created echo task `01M4HSY4VV77X0MHGM6ZHDH2YA` (200); 02:24:05 scaled back to 1, NATS ready 02:24:16.
  - Outbox, sampled every ~2 s (`/tmp/daimyo-k/k5-samples.log`): unpublished 0 → 2 → 6 rows; `attempts` 1, 2, 3, 4, 5 at 02:23:23/34/45/56/02:24:01 (exponential backoff), `last_error` `ensuring streams: nats error: request error: timed out`; drained to 0 by 02:24:17 (≤1 s after NATS ready). Logs: `WARN outbox row failed to publish; retrying later … attempts:9 retry_in…` for rows queued during the outage.
  - The task created during the outage still ran and `succeeded` (engine independent of NATS); all 5 of its events reached the new `TASKS-e2e5a01a` stream exactly once (`nats stream subjects`: `.state` ×4, `.event` ×1; outbox `max(attempts)=5`, all published).
  - NATS has no persistence in the e2e chart, so the restart wiped JetStream; the server recreated all 4 streams (`AUDIT/TASKS/TRIGGERS/WORKFLOWS-e2e5a01a`) and both consumers (`triggers-e2e5a01a`, `state-triggers-e2e5a01a`).
  - Triggers resume: 02:24:28 `pub after1` → task `01M4HT0HSM4163S05P28Z70578` `{"text":"trig after1"}` `succeeded` within 1 s.
- K5b (`kubectl delete pod daimyo-e2e-5a01abe7-nats-0`, ~20 s outage, 02:25:10): `daimyo_outbox_failing_rows` scraped from each pod IP (`:9090/metrics`) went 0 → **2 on both replicas** (02:25:45) → 0 (02:25:47); unpublished rows peaked at 12 and drained by 02:25:45. The metric is exposed and moves as specified.
- **PASS** for the outbox, stream recreation and trigger resumption.

### K5c — API availability during a NATS outage → FAIL (K-D4)
- The server readiness probe is `GET /readyz` (period 5 s, failureThreshold 3), and `/readyz` returns `{"status":"not ready","checks":{"database":"ok","nats":"timed out"}}` while NATS is down.
- 02:26:26 NATS scaled to 0. The Endpoints of `daimyo-e2e-5a01abe7-api` went from `ready=10.244.6.240 10.244.8.220` to `ready= notready=10.244.6.240 10.244.8.220` by 02:27:12. Every API call then timed out (curl exit 28, 30 s) until NATS returned. After NATS was scaled back to 1 (02:31:50), `GET /v1/tasks?org=e2e5a01a` → 200 at 02:31:51.
- During K5a the same thing happened: metrics scrapes through the Service failed from 02:23:18 to 02:24:17.
- So any NATS outage longer than ~15 s takes the whole REST/A2A/MCP API down, although the outbox is designed to absorb exactly that and task execution continues.

## K6 — Postgres restart

- The e2e Postgres keeps its data in an `emptyDir`, so deleting the pod would wipe the database. Instead I restarted the postgres container in place (emptyDir survives): `kubectl exec daimyo-e2e-5a01abe7-dev-postgres-0 -- su postgres -c 'pg_ctl stop -m fast -D "$PGDATA"'` at 02:33:01. The container restarted (restartCount 1) and was ready within ~2 s.
- In flight: echo task `01M4HTFH491HVCA36BEGBXWFG8` (sleepMs 60000, running since 02:32:51, lease `…729b6-1`).
- Effects:
  - Replica `…729b6` (it held the singleton advisory locks 1, 2, 4, 5) logged `ERROR role failed error="database error: … Connection refused"` at 02:33:01.76, then `engine stopped` / `workflow engine stopped`, and the process exited with **exit code 0** (`lastState.terminated.reason=Completed`). The kubelet restarted it at 02:33:03, it re-acquired locks 1, 2, 4, 5 (`pg_locks`, backend_start 02:33:03.41) and adopted the task.
  - Replica `…v2qt9` (no locks) kept serving. API `GET /v1/tasks/{id}` returned 200 at every 3 s sample through the restart (one sample with both endpoints, one with one).
  - Task `succeeded` at 02:33:51.4, 5 events, result intact.
- After: no task stuck apart from the K2 orphan; outbox drained. **PASS** (K-D9 minor: a 2 s DB blip restarts the lock-holding replica and the exit is reported as success).

## K7 — rolling restart while 5 tasks run

- 5 × echo `sleepMs 75000`: `01M4HTK2TB54091YZV7BTYSGTC 01M4HTK32B9C4CNXQ044HPFW8V 01M4HTK3AEG45WZFJDPBNWGDYF 01M4HTK3GY51NTPJB9H6DQG3TR 01M4HTK3RWW5FQ6GKCXZCEHD4Z`, all running at 02:34:53 → `kubectl rollout restart deploy/daimyo-e2e-5a01abe7-server` (done 02:35:11, both replicas replaced, maxSurge 1).
- All 5 `succeeded` (02:36:05–02:36:07), 5 events each (5 distinct ids each), one pod uid per task (6 unique task pods in the samples = these 5 + the session pod).
- Lease handover example (`01M4HTK2…`): `v2qt9-1` until the pod terminated (~02:35:11), then `7868694c7b-m964d-1` at 02:35:41. That is a 30 s unsupervised window per rolling restart, because SIGTERM does not release task leases (the spec allows it; the shutdown could hand over at once). **PASS**.

## K8 — deadline storm

- Org quota raised to 25. Two orphaned session pods deleted by hand first, because namespace quota `pods: 20`.
- 20 creates fired concurrently from `k-tools` at 02:46:31: 15 × `{"deadline":"30s"}` and 5 × `{"deadline":"5s"}`, all echo `sleepMs 600000`. All 20 were `admitted`.
- 02:47:39: 12 + 4 `canceling/timeout`, 3 + 1 `timed_out`; 02:48:10: **20/20 `timed_out` (reason `timeout`)**, 0 task pods left.
- Leak check after: `grants_issued` for the 20 tasks: 40 rows, 0 unrevoked; no task pods, grants Secrets or task ConfigMaps left (only the K2 session ConfigMaps, K-D2); `daimyo_tasks_total{state="timed_out",reason="timeout"} 20`; 20 unique pod uids, at most 20 pods at once.
- Timings: 30 s tasks ended 61–90 s after creation (≈60 s after their deadline, the full cancel grace). 5 s tasks ended 58–87 s after creation, up to **82 s after their deadline**. Example `k8-19-5s`: deadline 02:46:36.8, yet `starting` 02:46:56.5, `running` 02:46:56.87, `canceling/timeout` 02:46:56.88, text event 02:46:56.89, `timed_out` 02:47:56.2. A task whose deadline has already passed still gets grants minted and a Kata pod started before it is canceled. **PASS** (K-D6 minor).

## K9 — singleton loops after restarts

- Every boot of every replica logs `sandbox reaper holds the sweeps lock` and then `daimyo_broker::sweep: sweep lock is held by another replica`. `pg_locks` after K1a shows advisory locks 1, 2, 4, 5 held by the single live replica, and nobody holds lock 3 (timers take it per tick).
- `crates/daimyo-store/src/lock.rs`: both the sandbox reaper (`daimyo-sandbox/src/service.rs:374`) and the broker task sweeper (`daimyo-broker/src/sweep.rs:108`) use `LockKey::Sweeps` (5). `task_sweeper` returns `Ok(())` immediately when `try_advisory_lock` fails and never retries. So the broker sweeper (re-revoking grants of terminal tasks, retrying unfinished pod/Secret cleanup) never runs on any replica.
- Production shows the same (read-only logs, 01:44Z boot): `daimyo-server-5ccfb44f9-5bv5n` and `-5pvsp` both log `sweep lock is held by another replica`, and neither logs `sweeper started`. **FAIL** → K-D3.
- Log noise on the same singleton loops (K-D8): the standby replica logs `INFO outbox lock held elsewhere; waiting` every ~210 ms; in prod `daimyo-server-5ccfb44f9-5bv5n` printed 200 such lines/min, and the holder printed `adoption scan … candidates:0` 60 lines/min.

---

## Defects

### K-D1 (major) In-flight session turn orphaned in `running` forever after a server loss
- Repro: Agent with `sessions.enabled: true` (echo image). Create a session whose first message is `{"text":"x","sleepMs":40000}`. Once the turn task is `running`, `kubectl delete pod -l app.kubernetes.io/component=server --grace-period=0 --force`. Wait 2 min, then send another message.
- Observed: turn task (`01M4HRSDW7RDKH84X5346BWEYM`, `01M4HTTS0Q9Q8S8FDHEG5B85Z4`) stays `running` with no further events (45 min and counting), and its result is lost. Later turns run fine. The orphan counts in `daimyo_active_tasks` and the org's concurrent-task quota.
- Expected (§11a.2): the turn ends `failed` (`crash`) or `lost` (or is re-attached).
- Suspected: `daimyo-engine/src/session/supervise.rs` (adopting supervisor drains only `next_pending_turn`, `state='pending'`; no reconciliation of `running` turns; `lose_inflight` only when the pod is gone).

### K-D2 (critical) Sessions never go cold and `:close` never tears down: the snapshot exec has no program path
- Repro: create any session with a short `idleTtl` (e.g. 3m), let it idle; or call `POST /v1/sessions/{id}:close`.
- Observed: `WARN session supervision stopped … error="backend handle: sidecar exited 1: "` every ~60 s (each replica re-claims and fails again). The session stays `hot`; after `:close` the pod (`task-<session>`), `-grants` Secret, `-config` ConfigMap and the API grant (`grants_issued.revoked_at` NULL) remain. A closed session's lease stays on the dead replica. Pods live until `maxLifetime` (default 7 d).
- Root cause, confirmed by hand: `exec_in_sidecar(["snapshot","--url",…])` (supervise.rs ~767) runs a program called `snapshot`; the distroless sidecar image has only `/daimyo-sidecar` (`kubectl exec … -c daimyo-sidecar -- snapshot` → `the file snapshot was not found`; `-- /daimyo-sidecar snapshot …` reaches the subcommand). The grant-renewal wake-up `exec_in_sidecar(["true"])` (supervise.rs:930) fails the same way, silently.
- Suspected component: daimyo-engine session supervisor / launcher `exec_in_sidecar` argv. Prod uses the same images, so it is likely affected; area E should confirm there.

### K-D3 (major) Broker task sweeper never runs (lock key shared with the sandbox reaper, no retry)
- Repro: boot any server (prod or e2e); `grep 'sweep lock is held by another replica'` in every replica's log; no replica logs `sweeper started`.
- Evidence: e2e boots at 01:51:34, 01:55:21, 02:33:03; prod 5bv5n/5pvsp at 01:44Z. `LockKey::Sweeps` is used by both `SandboxService::task_reaper` and `Broker::task_sweeper`; the latter returns on the first failed `try_advisory_lock`.
- Impact: the §8.1 safety net (revoke grants / finish pod+Secret cleanup of terminal tasks after a crash mid-finish) is dead code in production.
- Suspected: daimyo-broker `sweep.rs` / daimyo-store `lock.rs`.

### K-D4 (major) Readiness depends on NATS: a NATS outage takes the whole API down
- Repro: `kubectl scale sts <release>-nats --replicas=0`; after ~15 s every server pod is NotReady (`/readyz` → `nats: timed out`); all API requests time out until NATS is back.
- Evidence: K5c Endpoints `ready= notready=10.244.6.240 10.244.8.220` 02:27:12–02:31:50; curl exit 28 on `GET /v1/tasks`.
- Expected: the outbox (§12.2) absorbs NATS outages; the API and engine should stay up (degrade only on NATS-dependent features such as webhooks, SSE live tail). Suspected: daimyo-api `meta::readyz` check set + chart `readinessProbe`.

### K-D5 (major) Task-owned sandbox pod leaks when the server dies during sandbox creation
- Repro: run a task that creates a sandbox (e.g. browser-probe); as soon as `pod/sandbox-*` appears, force-delete all server pods. Let the task end.
- Observed: sandbox row `01M4HSMXTQFF753VZ7KQ97ZB39` marked `deleted` at task end with NULL backend handle; pod `sandbox-01m4hsmxtqff753vz7kq97zb39` stayed Running until its `activeDeadlineSeconds` (900 s), then remained as an `Error` pod object indefinitely (40 min at teardown).
- Suspected: daimyo-sandbox `create` (handle persisted only after the pod is ready) + `delete_owned_by_task` / reaper (skip rows without a handle instead of deleting by the `daimyo.shdr.ch/sandbox` label).

### K-D6 (minor) Expired deadlines still launch, and timeouts finish up to 82 s late
- Repro: 20 concurrent echo tasks with `"deadline":"5s"` (and `sleepMs` large).
- Observed: the deadline timer only arms in `Running` (supervisor.rs `deadline_sleep, if state == Running`). Tasks past their deadline while `admitted` still mint grants and start a Kata pod, then cancel. `timed_out` lands 60 s (full cancel grace) to 82 s after the deadline.
- Suspected: daimyo-engine supervisor (check the deadline before launch; `admitted` past deadline → `timed_out` without launching).

### K-D7 (minor) Each workflow step transition takes a fixed ~30 s
- Repro: start any multi-step workflow (no faults). Baseline run `01M4HVT9M2T3HATEM9ZSKN3SBG`: task end → next step start 30.06 s; approval resolved 02:56:02.2 → step succeeded 02:56:31.3; last step end → run end 30.08 s.
- Suspected: daimyo-workflow engine advances on a 30 s poll/reconcile rather than on task-terminal / approval-resolve events (`WorkflowEngine::on_task_terminal` not effective). Cross-check with area F.

### K-D8 (minor) Log noise from singleton loops
- The standby replica logs `INFO outbox lock held elsewhere; waiting` ~5×/s (prod `daimyo-server-5ccfb44f9-5bv5n`: 200 lines/min). The adoption-lock holder logs `INFO adoption scan … candidates:0` every second (prod 60/min). Suspected: daimyo-events outbox, daimyo-engine adoption loop (log state changes only, or use debug level).

### K-D9 (minor) A transient DB error restarts the whole server and exits 0
- Repro: restart Postgres for ~2 s. The replica holding the singleton locks logs `ERROR role failed … Connection refused`, stops every role and exits with code 0 (`Completed`). In-flight tasks it supervised wait for the 30 s lease. The exit status hides the crash from restart and alert metrics.
- Suspected: daimyo-server `wiring` (role supervision: retry with backoff, or exit non-zero).

### K-D10 (minor, harness) e2e install signs task tokens with per-process in-memory keys
- `values-e2e.yaml` `signer: {kind: local, orgs: [...]}` without `pemDir` makes `LocalSigner::generate` create keys per process. With 2 replicas, or after any server restart, task tokens minted by one process are rejected by another.
- Repro: scale the e2e server to 2 and run 4 × `caller.relay`: 3 of 4 failed `agent_error`; the child `POST …/agents/echo/operations/say/tasks` → **401** on the other replica (log 02:11:19.566 on `…npdzv`). After mounting a shared PEM and setting `pemDir`, 4/4 succeeded.
- Impact: any resilience test of task→API flows (calls, sandboxes, artifacts) across a restart is invalid on the stock disposable install. Suspected: `deploy/helm/daimyo/values-e2e.yaml` / `scripts/e2e-aether.sh` (generate one PEM Secret per install).

## Cross-references (not filed again)
- Agent triggers on task-state subjects never fire: CloudEvent subject vs NATS subject (CampaignF F6). Reproduced here with trigger subject `daimyo.e2e5a01a.tasks.marrow.echo.*.state`.
- browser-probe `list index out of range` (exec SSE payload without `type`): CampaignG, fixed on main 75193e0.

## Cleanup
See the final report: install `5a01abe7` torn down (namespaces, Org `e2e5a01a`, ClusterRole/Binding `daimyo-e2e-5a01abe7-server`, deploy token 57); shared CRDs untouched; nothing created in `org-qa`/`qa-tasks`.

---

## Re-run 2026-10-10 (e7be2e6)

Tester: RerunK. Re-run of every check that FAILED or was BLOCKED in the first pass, plus re-confirmation of the
PASSes, on a **fresh disposable install** built from the images prod runs. UTC times.

### Venue

- `scripts/e2e-aether.sh --keep --m3 --tag main` from `~/projects/daimyo` @ `a72b797` (script/chart), images
  **server `sha256:d989b37c…`, sidecar `sha256:25f4569f…`** — byte-identical to the live prod digests
  (`kubectl -n daimyo-system get deploy daimyo-server`), i.e. the `e7be2e6` build; echo `sha256:3497d830…`,
  caller `sha256:dc18ba91…`, browser-probe `sha256:38b6f890…`, sandbox-browser `sha256:233c5940…`.
  No `WARN: … has no tag` lines: with `--tag main` every digest resolved directly. (Registry tags are full 40-hex
  SHAs, so `--tag e7be2e6` never matches and silently falls back to `main` — same digests today.)
- id `aaa6e481`, org `e2eaaa6e`, ns `daimyo-e2e-aaa6e481` / `org-e2eaaa6e` / `e2eaaa6e-tasks`, deploy token 73.
- **2 replicas** (spec §18.4): the install ran with a rolling set of pods because of the kill tests
  (`…-8l7nn/…-2l7cz` → `…-jkcch/…-wvvjm` → `…-8nclj/…-tg25h` → `…-7hw4j/…-8nclj` → `…-7cz96/…-k4jtc` →
  `…-h4p56/…-t2xln` → `…-5k5st/…-h4p56` → `…-868dfb5b6b-*`).
- Fake LiteLLM only (model `e2e-fake`); no moira/flash anywhere in this area. No model-using task or session.
- Test CRs in `org-e2eaaa6e` (all `Ready=True`): Agents `k-echo-sess` (sessions, idleTtl 10m), `k-echo-cold`
  (sessions, idleTtl 2m), `k-echo-trig` (trigger on `daimyo.e2eaaa6e.ext.k5`), Workflow `k-wf`
  (echo 40 s → approval → echo 20 s), Policies `k-user-sandbox`, `k-user-workflow`. Org quota 10 → 25 for K8.
- Tooling: `k-tools` (natsio/nats-box, label `app.kubernetes.io/part-of: daimyo-e2e` so the NATS NetworkPolicy lets
  it through), API calls with a test-issuer token (`sub=e2e`), store reads via
  `kubectl exec …-dev-postgres-0 -- psql -U daimyo -d daimyo`, metrics scraped per pod IP on `:9090`.
  NATS publishes use the org account (`--user org-e2eaaa6e`, password from Secret `…-nats-auth`) — the per-org
  accounts of faa728d work from the harness pod.
- **Install-local changes** (disposable install; both are harness defects now fixed on main by 5818aa0 + the FQDN
  storage-endpoint commit): added port 9000 to the `daimyo-e2e-tasks` NetworkPolicy egress, and patched ConfigMap
  `…-config` `[storage] endpoint` from `http://e2e-s3:9000` to `http://e2e-s3.daimyo-e2e-aaa6e481.svc:9000`
  (+ `rollout restart` at 14:26). Without them no sidecar S3 upload can work from a task pod (see K-D15).
- Raw logs on the Mac: `/tmp/daimyo-k2/` (install.log, k2kill.log, k2repro.log, k4b.log, k5c-samples.log,
  k5-samples.log, k6.log, k8.log, kd6b.log, kc.log, krelay.log, kcold2.log, k1b.log, notes.md).

### Results

| ID | Check | First pass | Re-run on e7be2e6 |
|---|---|---|---|
| K1b | Force-kill the lease holder mid slow task, SSE attached | PASS | **PASS** |
| K2 | Server kill during a session turn leaves no orphan running turn | FAIL (K-D1) | **PASS** |
| K4b | Server kill during sandbox creation leaves no pod | FAIL (K-D5) | **PASS** |
| K5 | NATS outage: outbox backoff/drain, streams+consumers recreated, triggers resume | PASS | **PASS** |
| K5c | NATS outage leaves the API Ready and serving | FAIL (K-D4) | **FAIL** (K-D4 not fully fixed → K-D4b) |
| K6 | Transient Postgres blip does not kill the process | PASS (K-D9) | **PASS** (K-D9 fixed) |
| K8 | Deadline storm, 20 tasks | PASS (K-D6) | **PASS** (K-D6 fixed) |
| K9 | Sweeper and reaper both run and survive restarts | FAIL (K-D3) | **PASS** (+ K9c: the sweeper really cleans; K-D12 new) |
| — | Canceled/timed-out tasks are counted once | n/a | **PASS** |
| — | 2 replicas + `caller.relay`: no 401s (shared signer key) | FAIL (K-D10) | **PASS** |
| — | Log noise gone at INFO | FAIL (K-D8) | **PASS** |
| — | Deadlines past expiry don't launch pods | FAIL (K-D6) | **PASS** (state) / **FAIL** (cleanup → K-D13) |
| K2b/K-D2 | Session goes cold / `:close` tears down | FAIL (K-D2) | **teardown PASS**, cold path **FAIL** (K-D14 mint loop + snapshot exec) |
| K3 | Kill during a workflow step / after an approval resolve | PASS | see below |
| K7 | `rollout restart` while 5 tasks run | PASS | see below |

### K9 — sweeper and reaper (K-D3) → PASS

- `pg_locks` (advisory) on the install: keys **1, 2, 4, 5, 6** all granted to one replica; key 3 (Timers) is taken
  per tick. `LockKey` now has six distinct keys (`crates/daimyo-store/src/lock.rs`: Outbox 1, Controller 2, Timers 3,
  Adoption 4, Sweeps 5, SandboxReaper 6) — the first-pass collision (reaper and sweeper both on 5) is gone (2dd8e48).
- Holder log at boot: `holding the adoption lock`, `sweeper started every_secs=300`, `config controller holds the
  lock`, `outbox publisher holds the lock`, `sandbox reaper holds its lock`, then `sweep complete revoked=0 tasks=0
  finished=0` every 300 s (12:48:16 / 12:53:16 / 12:58:16).
- Standby: `sweep lock is held by another replica; retrying` (13:02:02) — it **retries** now; in the first pass it
  returned and never ran again.
- **K9b (failover)**: locks 5+6 on `…-tg25h` (10.244.6.86) at 14:04:23, force-killed 14:04:24; the replacement
  `…-7hw4j` (10.244.6.121) logged `sandbox reaper holds its lock` **14:04:26.308**, `sweeper started` 14:04:26.308
  and `sweep complete` 14:04:26.429 — both loops re-acquired ~2 s after boot; `pg_locks` 5@/6@10.244.6.121 at 14:04:35.
- **K9c (the sweeper does its §8.1 job)**: task `01M4K2TKJ5ZY003Z05WJW26XCN` was canceled 14:17:55.743 and both
  replicas were killed in the same second, so its finish was left undone (`backend_handle` NULL, pod + grants Secret
  still there). The replacement `…-7cz96` logged `sweeper started` 14:17:57.349 and
  **`sweep complete revoked=0 tasks=0 finished=1`** 14:17:57.473; the pod and Secret were gone by 14:19:12.
- Prod cross-check (read-only): `daimyo-server-c5b586cc8-nzmz4` holds keys 1, 2, 5, 6 and logs `sweeper started`
  11:08:38 + `sweep complete` every 300 s (11:28:38 `revoked=2 tasks=2`); `-6t8lw` holds key 4 and logs the sweep
  retry every 300 s. First pass: neither replica ever logged `sweeper started`.

### K-D8 — log noise at INFO → PASS

- Install: standby `…-2l7cz` (2 min uptime) 24 lines total, of which 17 are `http request`; holder `…-8l7nn`
  (17 min) 286 lines, 268 of them `http request`, 3 `sweep complete`; **0 × `outbox lock held elsewhere`,
  0 × idle `adoption scan`** on either pod (≈1 non-request line/min).
- `adoption scan` is now logged only when it finds something: `adoption scan candidates:1` at 14:41:27 (K1b).
- Prod (read-only, 40 min window on both pods): 0 × `outbox lock held elsewhere`, 0 × `adoption scan`
  (first pass: 200/min and 60/min); 1088 and 1127 lines/40 min, essentially all request logging.

### K5c — API availability during a NATS outage → FAIL (K-D4 only half fixed → K-D4b)

- 13:06:40 `scale sts …-nats --replicas=0`.
- The `readyz` **handler** is fixed (0592003): through the Service at 13:06:46 and 13:06:53 it returned **200**
  `{"status":"ready","checks":{"database":"ok","nats":"unavailable","natsError":"timed out"}}`, and
  `GET /v1/tasks` returned 200 — readiness no longer fails on NATS.
- But the handler **blocks 2.00 s** on its NATS probe (`NATS_PROBE_TIMEOUT = 2s`,
  `crates/daimyo-api/src/routes/meta.rs:62`), while the chart's readiness probe is
  `timeoutSeconds: 1, periodSeconds: 5, failureThreshold: 3` (`deploy/helm/daimyo/templates/deployment.yaml:103`;
  **prod `daimyo-system/daimyo-server` has the identical probe**). Direct pod-IP calls at 13:08:22 returned
  `200` in `t=2.003 s` / `t=2.002 s` — the process is healthy and serving.
- Consequence: by 13:07:00 both pods were `Ready=False`, the EndpointSlice read `10.244.8.140=false
  10.244.6.223=false`, and **every request through the Service timed out** (curl 28, `HTTP=000`), including
  `POST …/tasks` (30 s, `HTTP=000`) — a write blackout, not just degraded reads.
- 13:09:34 NATS back to 1, ready 13:09:55; 13:10:10 `/readyz` 200 `nats:"ok"`, `daimyo_nats_up 1` on both pods.
  API unavailable ≈13:07:00 → 13:10:05 (~3 min) for a ~3 min NATS outage; ~15 s of outage is enough to lose it.
- Everything else in K5 behaved (see below), so the outage is survivable — the probe is what takes the API down.

### K5 (re-confirmed) — outbox, streams, triggers → PASS

- Outbox: rows 35, 36 (`daimyo.e2eaaa6e.audit`) stayed unpublished through the outage with `attempts` 1 → 8 and
  `last_error="ensuring streams: nats error: request error: timed out"` (exponential backoff);
  `daimyo_outbox_failing_rows{org="e2eaaa6e"}` 0 → 2 on both pods → 0; both rows published by 13:12 (`unpub=0`).
- JetStream is wiped by the restart (no persistence in the e2e chart): all four streams were recreated at 13:09:56
  (`AUDIT/TASKS/TRIGGERS/WORKFLOWS-e2eaaa6e`) and both consumers (`triggers-e2eaaa6e` on TRIGGERS,
  `state-triggers-e2eaaa6e` on TASKS) at 13:09:56-57.
- Triggers resume: `nats pub daimyo.e2eaaa6e.ext.k5` (org account, `Nats-Msg-Id: k5-after1-…`) at 13:13:08 →
  task `01M4JZ4AE78MTD9Z4FEG6D6KG2` `trigger={"by":"trigger:daimyo.e2eaaa6e.ext.k5","kind":"trigger"}`
  **succeeded** with `{"echo":{"text":"trig after1"}}` (the CEL input template resolved).

### K2 — server kill during a session turn (K-D1) → PASS

- Session `01M4K1BB6JCP6SEYCSN7GKK0ZS`, turn 1 `01M4K1BB98AN9GT2FWKG2XWZTH` (`sleepMs: 20000`, i.e. shorter than
  the 30 s lease TTL — see K-D11 for why a longer turn cannot be used on this build): admitted 13:52:08.643,
  starting .647, running 13:52:09.103, text .108; session lease `…wvvjm-1`, exp 13:52:38.
- 13:52:10 both replicas force-killed; replacements Running by 13:52:19.
- **13:52:38.716** — the instant the dead replica's session lease expired — `…hbbbh-1` claimed the session and ended
  turn 1 **`lost` / reason `lost`** (event seq 5). First pass: the turn stayed `running` for 45 min and kept eating
  the org's concurrent-task quota.
- Turn 2 `01M4K1EY6E4NWCBPE90T0Z4HD0` (13:53:55): admitted → starting → running → text → **succeeded** in 47 ms on
  the still-hot pod, result `{"echo":{"text":"k2 kill turn2"}}`, 5 events.
- The session stayed `hot` with its pod (`task-01m4k1bb6jcp6seycsn7gkk0zs` 2/2) and its lease renewed continuously
  afterwards; `daimyo_active_tasks{org="e2eaaa6e"}` back to **0** on both replicas. §11a.2 satisfied.

### K4b — kill during sandbox creation (K-D5) → PASS

- browser-probe task `01M4K1JFDQMQ24XJHA03KX8TMF` created 13:55:50; at 13:56:04 pod
  `sandbox-01m4k1jw386h45h45hxxbj058k` existed with its row still **`creating`** → both replicas force-killed.
- The task failed `agent_error` with "Server error '502 Bad Gateway' for url
  `http://127.0.0.1:15003/v1/orgs/e2eaaa6e/sandboxes`" (WARN `daimyo_engine::supervisor` 13:56:33.671,
  trace `17b4e2c48a90cc4c8130d0fd6f9790cf`) — clearly reported to the agent, as in the first pass.
- The row went `deleted` **with `pod=sandbox-01m4k1jw386h45h45hxxbj058k` recorded** (2dd8e48 stores the
  deterministic pod name), the replacement replica logged `sandbox reaper holds its lock` 13:56:06.429, and the
  orphan sandbox pod was **gone within 15 s** of the task ending (samples at T+15/30/60/90 s: `sandbox pods=[]`).
  First pass: it stayed Running until its 900 s `activeDeadlineSeconds` and then lingered as an `Error` object for
  40 min. Grants: 1 row, 0 unrevoked; no other leftovers.

### K6 / K-D9 — transient Postgres blip → PASS

- Task `01M4K1SQWPGQP4Z019PESX4MM4` (`sleepMs: 60000`) running 14:00:02, lease `…8nclj-1` (10.244.8.184), which
  held advisory locks 1, 2, 4, 5, 6. 14:00:02 `pg_ctl stop -m fast` inside `…-dev-postgres-0`
  (container restartCount 0 → 1; emptyDir survives).
- **No server pod restarted**: both `ready=1/1 restarts=0`, `lastState` empty. First pass: the lock holder stopped
  every role and exited **0** (`Completed`). The only blip log lines on the holder are two
  `WARN sqlx::pool::acquire acquired connection, but time to acquire exceeded slow threshold` (14:00:05) — the roles
  rode the blip out (b673ee1: transient errors are retried with backoff, and a fatal exit is non-zero — the install
  also shows the startup path exiting **1** when it beat the migrations: `daimyo-server failed error="… relation
  \"orgs\" does not exist at line 1449"`).
- `/readyz` through the Service returned **200 at every 3 s sample** from 14:00:02 to 14:00:58+, and the task ended
  **succeeded** `{"echo":{"text":"k6","sleepMs":60000}}`.
- The sibling re-took the singleton locks during the blip (outbox 14:00:03.909, controller 14:00:04.290, sandbox
  reaper 14:00:06.828, sweeper 14:01:06.646); afterwards all five keys were on one replica again.

### K8 + K-D6 — deadline storm → PASS

- Org quota raised to 25; 20 concurrent creates at 14:06:53.8-54.3 (15 × `deadline: 30s`, 5 × `deadline: 5s`,
  `sleepMs: 600000`), all HTTP 200 and `admitted`.
- **20/20 `timed_out` reason `timeout`** by 14:07:24. The 5 s tasks ended 14:06:59.69-59.94 — **0.45-0.75 s after
  their deadline** — with events `[admitted>timed_out]` only: no `starting`, no `running`, no text event and no
  60 s cancel grace (first pass: 58-87 s after creation, up to 82 s past the deadline, with a full launch and
  cancel grace). The 30 s tasks ended 14:07:24.19-24.45.
- Counted once: `daimyo_tasks_total{agent="echo",reason="timeout",state="timed_out"}` = 14 (`…-8nclj`) + 6
  (`…-7hw4j`) = **exactly 20**.
- Leaks: at most 20 pod uids at once (namespace pod quota), 21 distinct task pods over the storm; afterwards only
  the hot session pod remained, `grants_issued where revoked_at is null` = **0**.
- Nuance: those 5 s tasks were already mid-launch when their deadline passed, so they did mint their 2 grants and
  get a pod (§8.5 allows "still admitted, **or starting its pod**"); everything was revoked and deleted afterwards.

### Deadlines already past expiry (kd6b) → state PASS, cleanup FAIL (K-D13)

- 3 tasks (`deadline: 10s`, `sleepMs: 600000`) created 14:13:16.29-16.71; both replicas force-killed in the same
  second (the dying replicas had already minted grants and created the pods: pod `creationTimestamp` 14:13:16,
  `activeDeadlineSeconds: 309`).
- The replacements (`…-7mlmw`, `…-885df`, booted 14:13:19) logged `adopted task … state=Admitted
  lease_owner=Some("…8nclj-1"/"…7hw4j-1")` 14:13:47.264 and `supervision ended terminal=Some(TimedOut)`
  14:13:47.38-.41: rows `timed_out/timeout`, events `[admitted>timed_out]` — **no grants minted and no launch by the
  adopting replica** ✓ (§8.5). The 2 `grants_issued` rows each are the pre-kill mint, all revoked.
- **But the pods and grants Secrets the dead replicas had created were never deleted** → K-D13 below.

### Counted once (canceled / timed_out) → PASS

- Cancel of a running task `01M4K2QW7J6TCKXDH4Z3EZQDWN`: admitted 14:16:16.308 → starting 14:16:28.814 →
  running 14:16:29.116 → text .152 → canceling 14:16:29.652 → **canceled 14:16:29.731**; 6 events with exactly
  **1 terminal event**; `daimyo_tasks_total{state="canceled"}` 0 → **1** on the settling replica; its pod and grants
  Secret were gone 70 s later, 0 unrevoked grants.
- Global: `select task_id, count(*) from task_events where event->'data'->>'state' in
  ('succeeded','failed','canceled','timed_out','lost') group by task_id having count(*) > 1` → **empty** for the
  whole install (~50 tasks across the storm, kills, cancels, timeouts and lost turns). The same query on prod
  (read-only) → empty.
- A kill *during* `canceling` could not be timed: echo acknowledges `tasks/cancel` in 41 ms
  (`01M4K2TKJ5ZY003Z05WJW26XCN` canceling 14:17:55.702 → canceled 14:17:55.743), so it was terminal before the kill
  landed; its unfinished cleanup was finished by the sweeper instead (K9c above).

### K-D10 — 2 replicas, shared signer key, `caller.relay` → PASS

- 4 × `caller.relay` at 14:23:27 (`01M4K3514ZV63VD9NF54NDYFMT`, `01M4K351B2K4YQK293V7KRH862`,
  `01M4K351FXEYRVCJJT2JJ9F8HT`, `01M4K351MTTSH14WDEWX7PSP7F`), all HTTP 200 and **4/4 succeeded** with
  `{"echo":{"text":"relay-N"}}`; each has exactly one child `echo.say` whose principal is
  `task:e2eaaa6e/marrow/caller/<parent>` (delegation chain intact).
- **0 responses with `"status":401`** in either replica's log (first pass: 3 of 4 relays failed, the child POST got
  401 on the sibling). Both pods mount Secret `daimyo-e2e-signer` (`e2eaaa6e.pem`) at `/etc/daimyo-signer` and the
  rendered config carries `[signer] kind="local" pemDir="/etc/daimyo-signer"` (4fe6a9b + a72b797).

### K1b — force-kill the lease holder mid slow task, SSE attached → PASS

- Task `01M4K44PQ39CSECJQG3QCEE11W` (`sleepMs: 60000`), lease `…t2xln-1`; SSE follower in `k-tools`
  (`GET /v1/tasks/{id}/events?after=<cursor>` with a reconnect loop). 14:41:04 `kubectl delete pod …-t2xln
  --grace-period=0 --force`.
- `…h4p56` logged `adoption scan candidates:1` 14:41:27.381 → `adopted task … state=Running
  lease_owner=Some("…t2xln-1")` 14:41:27.382 → `supervision ended terminal=Some(Succeeded)` 14:41:57.025.
- Result `{"echo":{"text":"k1b","sleepMs":60000}}`; **5 events with 5 distinct event ids**; the SSE client received
  sequences 1-5 exactly once each (ids 2-4 at 14:40:58 before the kill, id 5 `succeeded` at 14:41:57 after the
  reconnect) — the stream survived the loss of the replica that had served it.

### K3 — server kill around a workflow approval resolve → PASS (and K-D7 fixed)

- Workflow `k-wf` (echo `sleepMs 40000` → approval for `user:e2e` → echo `sleepMs 20000`), run
  `01M4K4B5NJ0CN316G2A9Z7W23E` started 14:44:17.200 (`POST …/workflows/k-wf/runs` → 200; note the route moved from
  the first pass's `…/workflows/{wf}/tasks` to `…/workflows/{wf}/runs`, bd083cb).
- Steps (`workflow_steps`, keyed by `workflow_run_id`): `first` agent attempt=1 14:44:17.241 → 14:45:09.970;
  `gate` approval attempt=1 14:45:10.058 → 14:50:37.770; `second` agent attempt=1 14:50:37.802 → 14:51:15.184.
  **3 rows, 3 distinct step ids, max attempt 1**; exactly **2 tasks** for the run
  (`01M4K4B5R0HV9RSF4QXXRMCTXD` first, `01M4K4PSCD5D37SZM48TDXWFFC` second) and **1 approval**
  (`01M4K4CS9G1VQ867Q1G9N97C35`, created 14:45:10.058) → no duplicates.
- Kill 1 (14:47:28, both replicas force-killed) landed while the run sat in the `gate` step waiting for the
  approval: the run survived it and the approval stayed `open` (the agent-step kill itself is covered by K1b —
  a workflow agent step is an ordinary task and was adopted there).
- Kill 2: `POST /v1/approvals/01M4K4CS9G1VQ867Q1G9N97C35:resolve {"decision":"approved","values":{}}` at
  14:50:36.4 (resolved_at **14:50:37.637**) and both replicas force-killed at 14:50:37 — the engine still committed
  the gate (`gate` ended 14:50:37.770) and created the `second` step's task at **14:50:37.805**; the replacement
  replicas (`…-brmlq`, `…-knm4m`, started ~14:50:37) carried it to `succeeded` 14:51:14.928 and the run to
  **`succeeded` 14:51:15.396** with the full output
  `{"gate":{…"decision":"approved","resolvedBy":"user:e2e"},"first":{…"k3 first"…},"second":{…"k3 second"…}}`.
- **K-D7 (fixed)**: every transition is now sub-second instead of a fixed ~30 s — `first` ended 14:45:09.970 →
  `gate` started 14:45:10.058 (**88 ms**); approval resolved 14:50:37.637 → `gate` ended 14:50:37.770 (**133 ms**)
  → `second` started 14:50:37.802 (**165 ms**); `second` ended 14:51:15.184 → run succeeded 14:51:15.396
  (**212 ms**). First pass: 30.06 s, 30.0 s, 30.03 s, 30.08 s.

### K7 — `rollout restart` while 5 tasks run → PASS

- 5 × echo `sleepMs: 75000` (`01M4K4WP8AR3T2QN36J4VXRAMT`, `01M4K4WPCNR617DE8CSME1RRBW`,
  `01M4K4WPJ33PBZSV67FW6R9XDW`, `01M4K4WPRCCAA9A1715R1XF39R`, `01M4K4WPX7YK8YXQQ7E0TXNEWZ`), all `running` with
  their leases on `…-dt4td-1` at 14:54:34-14:55:14 → `kubectl rollout restart deploy/…-server` (both replicas
  replaced; `…-dt4td`/`…-rkjhd` came up).
- **All 5 succeeded** (14:55:16-14:55:21), each with **5 events and 5 distinct event ids**; the tasks whose lease
  holder was replaced were adopted and finished. `rollout status` reported a clean rollout.
- Leftovers in the tasks ns: 3 pods — the K-D13 orphans from kd6b, not K7's.

### Not re-run on this build

- **K4a** (user sandbox, kill during a long exec): not repeated — it PASSED in the first pass, its subject
  (sandbox lifecycle across a kill) is re-covered by K4b here, and the remaining budget went to the failing checks.
- The re-runs of K-D11, K2 (long turn), K5c, K-D12 and the session go-cold/resume cycle on the **`ecb75b8`** build
  (which carries 9e161ce + the readiness fix) are recorded in the next section.

### New and remaining defects (re-run)

#### K-D4b (major) `/readyz` still takes the API down during a NATS outage: the 2 s NATS probe vs the 1 s probe timeout
- K-D4's code half is fixed (0592003: `/readyz` returns 200 with `checks.nats` in the body and `daimyo_nats_up`),
  but the handler still **blocks up to `NATS_PROBE_TIMEOUT = 2 s`** (`crates/daimyo-api/src/routes/meta.rs:62-92`)
  while the chart's readiness probe allows **`timeoutSeconds: 1`** (`deploy/helm/daimyo/templates/deployment.yaml:103-108`,
  no `timeoutSeconds` in values → the Kubernetes default 1). Three failed probes (15 s) later every replica leaves
  the Service's endpoints and the whole REST/A2A/MCP API is unreachable for the entire outage.
- Repro: `kubectl scale sts <release>-nats --replicas=0`; after ~15 s `kubectl get endpointslices -l
  kubernetes.io/service-name=<release>-api` shows every address `ready=false`, and any curl through the Service
  times out (exit 28, `HTTP=000`) — while `curl http://<podIP>:8080/readyz` returns
  `200 {"status":"ready","checks":{"database":"ok","nats":"unavailable","natsError":"timed out"}}` in `t=2.00 s`.
- Evidence: install `aaa6e481`, outage 13:06:40 → 13:09:55; API blacked out 13:07:00 → 13:10:05 (k5c-samples.log).
  **Prod is identically exposed**: `kubectl -n daimyo-system get deploy daimyo-server -o
  jsonpath='{.spec.template.spec.containers[0].readinessProbe}'` →
  `{"failureThreshold":3,"httpGet":{"path":"/readyz","port":"http"},"initialDelaySeconds":5,"periodSeconds":5,"successThreshold":1,"timeoutSeconds":1}`.
- Fix options: make the NATS probe budget clearly smaller than the probe timeout (e.g. 300-500 ms), or report NATS
  from a cached/asynchronous state so `/readyz` never blocks on it, or raise `probes.readinessTimeoutSeconds` in the
  chart above the NATS budget. Suspected: `daimyo-api::routes::meta::readyz` + `deploy/helm/daimyo` probes.

#### K-D11 (critical on e7be2e6) A session turn longer than the lease TTL is canceled and reported `lost` by a sibling
- Repro (no kill needed, 2 replicas): create a session on a sessions-enabled agent with
  `message: {"text":"x","sleepMs":60000}`. The turn runs and ends **`lost` (reason `lost`)** ~30 s later; the driver
  logs `WARN session supervision failed, retrying error="no transition from running on CancelDone { deadline: false }"`.
- Evidence (install `aaa6e481`):
  - Session `01M4JZNZQARTPJVBCBHKXH6MP1`, turn `sleepMs: 40000`: admitted 13:22:59.333, running .477, text .481 →
    **lost 13:23:29.566**; WARN on `…8l7nn` 13:23:29.613. The agent pod saw only two POSTs: `message/stream` from
    the driver and a `tasks/cancel` from the **other** replica (10.244.6.223). `tasks.cancel_requested = f`,
    `deadline = 14:22:48` (the session's maxLifetime), `timers` empty → nobody asked for a cancel.
  - Instrumented rerun, session `01M4K0KFFF3091MM590XVN5TSX`, turn `01M4K0KFK685DH10VF42RE3TSF` (`sleepMs: 60000`),
    lease sampled every 3 s (k2repro.log): 13:38:55 `lease=…jkcch-1 exp=13:39:25` → 13:39:11 `exp=13:39:37`
    (renewed ~13:39:07) → **exp frozen at 13:39:37 for 26 s** → 13:39:38 `exp=13:40:07` (renewed ~13:39:37) → no
    further renewal → turn **lost 13:40:07.954**, `lease=…wvvjm-1 exp=13:40:40` at 13:40:10.
    Turn events: admitted 13:39:07.734, starting .740, running 13:39:08.261, text .270, lost 13:40:07.954.
  - Idle control (same session, no turn): the lease renewed continuously — `exp == now + 30 s` at every 3 s sample
    from 13:45:10 to 13:46:18 → the renewal loop works; **a streaming turn starves it** (renewals 30 s apart ==
    `lease_ttl`, instead of every `lease_renew` = 10 s; `EngineConfig::default()`, never overridden —
    `bins/daimyo-server/src/wiring.rs:72-78` sets only `sidecar_image` and `snapshot_timeout`, and neither value is
    reachable from `daimyo.toml`).
  - Mechanism: the lease lapses mid-turn → the sibling's `claim_hot` takes the session → `ensure_pod` →
    `end_inflight(Some(url))` ends the healthy `running` turn `lost` and sends the agent `tasks/cancel` → the dying
    driver's `finish_turn(Terminal::Canceled)` applies `CancelDone` to a row that is no longer `running`
    (`machine.rs` allows `CancelDone` only from `canceling`) → `no transition from running on CancelDone`.
  - Prod (read-only): session turn `01M4JW1TJGMDVBHS1P986RGFEE` **`lost` after 38 s** (12:19:22 → 12:19:59,
    post-deploy) — the same signature; other long turns survive (`01M4JY0R5RJVC14MDDFR8TZDES` succeeded in 38 s),
    so it is a race at the expiry boundary rather than a certainty.
- Impact on this build: any session turn longer than ~30 s (every real model/harness turn) can be canceled and
  reported `lost`, and the K2 scenario cannot be exercised with a long turn at all.
- **Already fixed on main by `9e161ce`** ("the supervisor renewed its lease only between turns … The lease is now
  renewed on its own clock beside the supervision; a supervisor that finds it taken stops without touching the
  turn"), which is not in `e7be2e6`. Re-run pending on the `ecb75b8` images.

#### K-D12 (minor) A singleton loop that loses its advisory lock keeps running
- The 14:00:02 Postgres restart killed every lock-holding session. The sibling re-acquired locks 5+6, but `…8nclj`
  kept sweeping: `sweep complete` at 13:56:06 (as holder), then **14:01:06 and 14:06:06 while lock 5 belonged to
  another replica** (`pg_locks` 5@10.244.6.121 = `…7hw4j`, holder since 14:04:26).
- Cause: `Broker::task_sweeper` takes the guard once and then `sweep_until` loops `sweep()` + sleep until shutdown
  without re-validating it (`crates/daimyo-broker/src/sweep.rs:115-166`); `SandboxService::task_reaper` does the same
  for `reap_loop` (`crates/daimyo-sandbox/src/service.rs:399-420`); `AdvisoryLockGuard` only touches the connection
  in `release()`.
- Impact: after any DB restart/failover, §18.4/D17's singleton guarantee is broken until the stale replica restarts —
  two replicas sweep (300 s) and reap (15 s) concurrently. Both are idempotent, so no corruption was observed;
  the cost is duplicated work and concurrent `finish(task)` calls. Fixed on main by `ecb75b8` (re-run pending).

#### K-D13 (major) Task pods and grants Secrets created before a crash are never deleted
- kd6b above: 3 tasks ended `timed_out` at 14:13:47 with `tasks.backend_handle = NULL` (the replica that minted
  their grants and created their pods died before persisting the handle). At 14:15:04 (77 s later) all three pods
  were still `2/2 Running` with their `-grants` Secrets; at 14:21:59 (8 m 44 s) they were `0/2 Completed`
  (their `activeDeadlineSeconds: 309` had killed the containers) and **the pod objects and Secrets were still
  there** — nothing deletes them, exactly like the first pass's sandbox leak.
- Why nothing catches them: the timeout path has no handle to delete, and the sweeper's
  `list_unfinished_terminal_tasks` keys off the handle too. Sandboxes got a label-based orphan pass in 2dd8e48
  (`reap_orphans` deletes pods labelled `daimyo.shdr.ch/sandbox=<id>` whose row is missing or deleted, every 15 s);
  task pods carry `daimyo.shdr.ch/task=<id>` but have no equivalent reaper.
- Repro: create tasks with a short deadline and force-kill all server replicas in the same second (or kill them
  while a task is `admitted` with its pod created and the handle not yet written).
- Suspected: `daimyo-engine` completion/`settle_terminal` and `daimyo-broker::sweep` (add a label-based orphan pass
  for `daimyo.shdr.ch/task` pods, their `-grants` Secrets and `-config` ConfigMaps). Fixed on main by `a158a62`
  (pods; being extended to Secrets/ConfigMaps) — re-run pending on the `ecb75b8` images.

#### K-D14 (critical on e7be2e6) Session grant mint loop: a full grant set every 250 ms
- Session `01M4K3HAD983NASN70XM4XWPKT` (k-echo-cold, idleTtl 2m, **maxLifetime 30m**), one short turn succeeded
  14:30:21. Its `grants_expires_at = expires_at = 15:00:10`, i.e. ~30 min out → inside the 30-minute renewal lead,
  so `renewal_due` is true on every poll and `renew_grants` mints a **new full set each time**.
- Measured: `grants_issued` 729 (14:36:24) → 845 (14:36:54) = **116 rows in 30 s (3.9/s)**; **846 rows for one
  6-minute session with one turn**: 512 `daimyo_api` tokens + 31 `model` grants **each with a real LiteLLM
  `external_ref`** (31 virtual keys on the fake gateway). The mint path logs nothing.
- The sweeper copes but churns (one sweep revoked 303 rows); 156 grants were unrevoked at 14:35:12. `:close`
  stopped the loop immediately (1 further row in the next 25 s, unrevoked → 0, pod deleted).
- Same defect class as the prod observation in `9e161ce` ("Mint loop (qa h-chat, 704 mints in 284 s)"), which fixes
  it (renewal due only when the grants lapse within the lead *and* a new set would outlive them; the new set
  replaces the pod Secret; the replaced set is revoked after a kubelet handoff). Not in `e7be2e6` → prod is exposed
  for any session whose grants expire within 30 min (a short `maxLifetime`, or any session in its last 30 min).
  Re-run pending on the `ecb75b8` images.

#### K-D2 on this build — `:close` teardown PASS, going cold still FAIL
- **Teardown works now** (2e92b31/9ba241d): `POST /v1/sessions/{id}:close` → 200, `state=closed`, `ended_at` set;
  the session pod went `Terminating` at once and was gone within 40 s (first pass: alive 43 min until I deleted it);
  `pod_handle` cleared; `grants_issued where revoked_at is null` → **0**; no `-grants` Secret or `-config` ConfigMap
  left. The snapshot exec now reaches the sidecar binary (the first pass's `the file snapshot was not found` is gone).
- **Going cold does not work**: with the S3 endpoint fixed install-locally, the idle snapshot at 14:32:25 (2 min
  after the last activity) failed with an empty sidecar error — `WARN session supervision failed, retrying
  session=01M4K3HAD983NASN70XM4XWPKT error="backend handle: sidecar exited 1: " attempt=1 backoff=250ms`, then
  attempts 5-10 with backoff 4s/8s/16s/32s/60s/60s through 14:34:32. The session stayed `hot`, `snapshot_seq=0`,
  `workspace_ref=NULL`, pod alive; the sidecar's own log shows only `sidecar starting` (no snapshot attempt).
  `:close` logged the same failure ("saving the workspace on close failed") but still closed and tore down.
  A turn sent to the never-cold session stayed `pending` while the supervisor sat in its retry backoff, so cold
  resume is untestable on this build. Before the endpoint fix the failure was explicit
  (`snapshot transfer failed: error sending request for url (http://e2e-s3:9000/…workspace-1.tar.zst?X-Amz-…)`,
  attempt 13, backoff 60 s). Re-check on `ecb75b8`.

#### K-D15 (harness) The disposable install cannot upload to S3 from a task pod
- `[storage] endpoint` rendered as the short name `http://e2e-s3:9000` (values-e2e.yaml), which resolves only inside
  the release namespace. Task pods live in `<org>-tasks` (search domains `<org>-tasks.svc / svc / cluster.local`),
  so from inside a task pod: `e2e-s3` → `DNS FAIL [Errno -2] Name or service not known`, while
  `e2e-s3.daimyo-e2e-aaa6e481.svc.cluster.local` → 10.100.222.35 and TCP 9000 connects.
- `deploy/e2e/networkpolicies.yaml` also had no egress rule for 9000, so even the FQDN was blocked until I added it.
- Consequence: every sidecar S3 upload from a task pod fails in the disposable install — session snapshots (so no
  session ever goes cold), and artifacts/archive writes (§15.1) by the same path. This invalidates cold/resume and
  archive testing for any area using `e2e-aether.sh`.
- Fixed on main (5818aa0 adds the 9000 egress; the newest script commit sets `config.storage.endpoint` to
  `e2e-s3.<sys-ns>.svc.cluster.local`).

#### Install-time observations (harness, fixed on main by 5818aa0)
- The chart's server Deployment is applied before the migrate Job and the script never waits for it: the server
  crash-looped twice with **exit code 1** and `daimyo-server failed error="messaging error: the api state could not
  be built: … relation \"orgs\" does not exist at line 1449"` before migrations landed. (Useful side-evidence for
  b673ee1: a fatal startup error exits non-zero.)
- The harness's own task 1 (`01M4JXQ07G8P1WXVEER3W6PJ1T`) failed `start` with "minting grants failed: model gateway
  request failed: error sending request for url (http://fake-litellm…:4000/key/generate)" because `fake-litellm` was
  SIGKILLed (lastState `Error/137`) at 12:48; the Job hit its backoffLimit and the script exited 1 before tasks
  2/3/4. Everything after that worked (my own health task `01M4JYEDRGGMZAF12A8R09YHYD` succeeded), so the `--keep`
  install was reused for this re-run.
- The three earlier install attempts (`2221c5f4`, `b0a52c66`, `655b7b09`) were cleaned up: namespaces deleted,
  deploy tokens 65 and 67 revoked, ClusterRole/Binding removed. `2221c5f4`/`b0a52c66` died on the two harness bugs
  Main has since fixed (org-config-namespace RBAC applied into the release namespace; signer keys mounted at
  `/etc/daimyo/signer` inside the read-only config mount → server and migrate pods `StartError`, runc
  `mkdirat(…/rootfs/etc/daimyo, "signer") … Read-only file system`).

---

## Re-run 2026-10-10 (ecb75b8) — fix verification

Tester: RerunK. Second disposable install, on the build that carries the session/readiness fixes
(`9e161ce`, `ecb75b8`) — installed after Main reported the images were tagged and prod was running them.

### Venue

- `scripts/e2e-aether.sh --keep --m3 --tag ecb75b83ade133cdee116e7f84ead8b22ac9171b` from `~/projects/daimyo`
  @ `30fa883` (the script now waits for migrations and renders the FQDN S3 endpoint).
- **server `sha256:fc194176…`, sidecar `sha256:2573c67f…`** — the digests Main gave for `ecb75b8` and the ones
  prod runs. The agent/example images have no tag for that commit and fell back to `main`
  (echo `sha256:3497d830…`, caller/browser-probe/sandbox-* unchanged from the previous install).
- id `6a5a80b0`, org `e2e6a5a8`, ns `daimyo-e2e-6a5a80b0` / `org-e2e6a5a8` / `e2e6a5a8-tasks`, deploy token 76.
- 2 replicas; the same fixtures as the previous install (k-echo-sess, k-echo-cold, k-echo-trig, k-wf, both
  policies); no install-local patches were needed — the harness fixes are in the script/chart
  (`[storage] endpoint` renders as the FQDN, tasks-ns egress has 9000, migrations run before the server:
  **no crash-loop, no `relation "orgs" does not exist`**).
- The harness's own probes passed: task 1 `01M4K56HRPGW8CXKQSD24A8T32` succeeded, task 2 (kill the single replica
  mid slow task) ended succeeded after adoption → K1a re-confirmed on this build too.
- Raw logs: `/tmp/daimyo-k2/p2-*.log`, install log `/tmp/daimyo-k3/install.log`.

### K-D11 → FIXED

- Session `01M4K5HFDFJPFWJPC5DQF3ASGW` (k-echo-sess), turn 1 `01M4K5HFFC0C4A1PHG6698SNP8` with
  **`sleepMs: 60000` — twice the 30 s lease TTL**, no kill involved.
- Result: **`succeeded`** with `{"echo":{"text":"p2 long turn","sleepMs":60000}}`, 5 events, 15:05:12 → 15:06:29.
- The lease was renewed throughout the turn: **8 distinct `lease_expires_at` values** in the 3 s samples
  (`…9lkvv-1` holding it continuously) — on `e7be2e6` the same turn saw only 2 renewals 30 s apart and the lease
  lapsed mid-turn.
- **0 WARN/ERROR lines** for this session on either replica: no `no transition from running on CancelDone`,
  no sibling adoption, no unasked `tasks/cancel` to the agent.

### K2 → PASS on this build as well (full cycle)

- Turn 2 `01M4K5KTSZQPNYMN8ZYX8BWQJ5` (`sleepMs: 40000`) `running` at 15:06:32 with lease `…9lkvv-1` exp 15:06:52;
  both replicas force-killed at 15:06:32.
- The turn ended **`lost` / reason `lost` at 15:06:52.692** — the instant the dead replica's session lease expired —
  with 5 events; the session stayed `hot` with its pod and was re-claimed by `…k58pv-1`;
  `daimyo_active_tasks{org}` = 0 on both replicas (no orphan, no quota leak).
- Turn 3 `01M4K5MMAHPV9AFYPRA5W2ZGYC` then **succeeded** with `{"echo":{"text":"p2 turn3"}}` on the same session:
  the §11a.2 cycle (turn ends `lost`, the session survives, the next message runs) works end to end.

### K5c / K-D4b → FIXED

- 15:08:02 `scale sts …-nats --replicas=0`; 15:09:57 back to 1 (ready 15:10:2x). The chart's readiness probe on this
  build is `{"failureThreshold":3,"httpGet":{"path":"/readyz","port":"http"},"initialDelaySeconds":5,
  "periodSeconds":5,"successThreshold":1,"timeoutSeconds":2}` — the timeout is 2 s now, and `/readyz` no longer
  blocks on NATS: during the outage it answered in **0.005-0.029 s** with
  `{"status":"ready","checks":{"database":"ok","nats":"unavailable","natsError":"timed out after 2s"}}` (on
  `e7be2e6` the same call took 2.00 s against a 1 s probe timeout).
- **18 of 18 samples** through the Service: `/readyz` HTTP 200 **and** `GET /v1/tasks?org=…` HTTP 200 for the whole
  outage; the EndpointSlice stayed `10.244.8.148=true 10.244.6.174=true` at every sample — no replica ever left the
  Service (on `e7be2e6` both were `false` within 20 s and every request timed out for ~3 min).
- Writes work during the outage: `POST …/agents/echo/operations/say/tasks` at 15:09:51 → 200, task
  `01M4K5T5ZGVRTJWFCJ3T1VHCY9` **succeeded** `{"echo":{"text":"p2 during outage","sleepMs":5000}}` — the engine is
  NATS-independent as §12.2 intends.
- Outbox: 4 unpublished rows with `attempts` up to 7 during the outage, `daimyo_outbox_failing_rows{org}` 4,
  draining after NATS returned (2 unpublished of 125 at 15:10:55); `daimyo_nats_up` back to 1 on both replicas.
- All four streams recreated (`AUDIT/TASKS/TRIGGERS/WORKFLOWS-e2e6a5a8`); trigger resumption: published
  `daimyo.e2e6a5a8.ext.k5` at 15:10:34 → task `01M4K5VAEYZWVJ1AFKEFJ7TEME` **succeeded**
  `{"echo":{"text":"trig p2after"}}`, `trigger={"by":"trigger:daimyo.e2e6a5a8.ext.k5","kind":"trigger"}`.

### Session go-cold → resume → close (K-D2 / K-D14) → PASS

- `[storage] endpoint` now renders as `http://e2e-s3.daimyo-e2e-6a5a80b0.svc.cluster.local:9000` and the tasks-ns
  NetworkPolicy carries 9000, so no install-local patch was needed (K-D15 fixed by 5818aa0 + the FQDN commit).
- Session `01M4K5YHV1GX3QRAZEJ68T3H5X` (k-echo-cold, idleTtl 2m): turn 1 `01M4K5YHXJJ2WKSWXD3HNH05BS` succeeded
  15:12:35 → **`cold` at 15:14:53** with
  `workspace_ref = sessions/marrow/k-echo-cold/01M4K5YHV1GX3QRAZEJ68T3H5X/workspace-1.tar.zst`, `snapshot_seq = 1`,
  `pod_handle` cleared; the pod `task-01m4k5yhv1gx3qrazej68t3h5x` was **deleted** (`NotFound`) and its grants were
  revoked (**0 unrevoked**). On `e7be2e6` the same session never left `hot` (the snapshot exec failed and the
  supervisor retried with a 60 s backoff, attempt 13).
- **Cold resume**: `POST /v1/sessions/{id}/messages` at 15:14:58 → a new pod with the `restore-workspace` init
  container (sidecar `sha256:2573c67f…`) → turn 2 `01M4K63C7VMRGPMYK34YKR76ZB` **succeeded**
  `{"echo":{"text":"p2 cold turn2"}}`; the session went `hot` again with one fresh grant set.
- **Close**: `POST …:close` → 200 `state=closed`, `ended_at=15:15:45`, `pod_handle` cleared; pod and `-grants`
  Secret gone within 20 s; `grants_issued where revoked_at is null` → **0**.
- **K-D14 (mint loop) fixed**: this session lived 3.5 min with 2 turns, one cold and one resume, and produced
  **14 `grants_issued` rows in total** (1 unrevoked while hot, 0 after close, 9 distinct owners). The same shape on
  `e7be2e6` produced 846 rows in ~6 min at 3.9 rows/s with 31 LiteLLM keys.

### K1a (harness probe) → PASS on this build

- The install's own task 1 `01M4K56HRPGW8CXKQSD24A8T32` ended succeeded (kata pod, grants Secret swept), and its
  task 2 — a single-replica kill mid slow task — ended succeeded after adoption (`EXIT=0`, no probe failures).

### K-D12 → FIXED (a replica that loses its advisory lock stops its singleton loops)

- Before: holder `…-k58pv` (10.244.8.148) swept at 15:06:34 and 15:11:34; sibling `…-xrnrv` logged
  `sweep lock is held by another replica; retrying` at 15:06:35 / 15:11:35.
- 15:16:25 `pg_ctl stop -m fast` inside `…-dev-postgres-0` (every lock session dies). **Neither server pod
  restarted** (`restarts=0` on both) — the K-D9/b673ee1 behaviour holds on this build.
- The stale holder noticed at once: `WARN sandbox reaper lost its lock; stopping until it takes it again`
  15:16:26.520 and `sweep lock is held by another replica; retrying` 15:21:26.528 — and it **swept no more**: its
  last `sweep complete` stays at 15:11:34 (nothing at 15:16:34 or 15:21:34). On `e7be2e6` the same replica kept
  sweeping (14:01:06, 14:06:06) with the lock held elsewhere.
- The sibling took both loops: `sweeper started every_secs=300` 15:16:35.123, `sweep complete` 15:16:35.125 and
  15:21:35.132, `sandbox reaper holds its lock` 15:16:35.631; `pg_locks` 5@/6@10.244.6.174.
- Exactly **one `sweep complete` per 300 s cycle across the pair** (15:16:35, 15:21:35, both from `…-xrnrv`) →
  §18.4/D17's singleton guarantee survives a database restart again.

### K-D13 → PENDING-IMAGE (not verifiable on `ecb75b8`)

- The label-based reap of a handle-less terminal task's grants Secret and config ConfigMap is `30fa883`, which is
  newer than these images, so the kd6b scenario (kill while a task is `admitted` with its pod created and no
  `backend_handle`) was not repeated here. On `e7be2e6` it leaked the pod, the Secret and the ConfigMap
  (see K-D13 above); re-run it on the next build.

### Summary of the re-run

| Item | e7be2e6 (prod at the time of the first re-run) | ecb75b8 |
|---|---|---|
| K2 server kill during a session turn | PASS (turn `lost`, no orphan) | PASS (turn `lost`, turn 3 succeeds) |
| K-D11 turn longer than the lease TTL | **FAIL** (turn killed `lost` at ~30 s) | **FIXED** (60 s turn succeeded, 8 renewals) |
| K4b kill during sandbox creation | PASS (orphan pod reaped < 15 s) | not repeated |
| K5c NATS outage vs API availability | **FAIL** (readyz 2.00 s vs probe 1 s → API down ~3 min) | **FIXED** (18/18 samples 200, endpoints ready) |
| K6 / K-D9 Postgres blip | PASS (no restarts, API 200, task succeeded) | PASS (no restarts during the K-D12 blip) |
| K9 sweeper + reaper | PASS (own locks, failover ~2 s, `finished=1` cleanup) | PASS (failover + no double sweep) |
| K-D12 stale lock holder keeps sweeping | **FAIL** | **FIXED** |
| K-D13 handle-less task pod/Secret leak | **FAIL** | pending `30fa883` |
| K-D14 session grant mint loop | **FAIL** (3.9 grants/s, 846 rows) | **FIXED** (14 rows for the whole cycle) |
| K-D2 cold / close teardown | teardown PASS, cold FAIL | **PASS** (cold + resume + close) |
| K8 + K-D6 deadline storm | PASS (20/20 timed_out, counted once, no launch past expiry) | not repeated |
| K-D8 log noise | PASS (0 lines) | not repeated |
| K-D10 shared signer key | PASS (4/4 relays, 0 × 401) | not repeated |
| K1b / K3 / K7 | PASS (K-D7 transitions 88-212 ms instead of 30 s) | K1a PASS via the harness probes |

---

## Stabilization re-test 2026-10-10 (280b110)

Tester: StabAK. The two K items the `ecb75b8` re-run left open: K-D13 (the `30fa883` label reap of the grants Secret
and config ConfigMap, which is in `280b110` but was not in the `ecb75b8` images) and the past-expiry behaviour on the
final build. Everything else in this area was already verified by a tester on `ecb75b8` or earlier (see the summary
table above).

### Past-expiry deadlines on 280b110 — PASS (spot check, prod)

`echo.say {"text":"kd6 spot","sleepMs":600000}` with `deadline: "10s"`, key `staba-kd6-280b110` → task
`01M4KC9YJQFK5Y0PCY8GBA4S7J` (org `qa`): admitted 17:03:25.787, deadline 17:03:35.783 → **`timed_out` / `timeout`**
at 17:03:36.259 (**0.48 s after the deadline**). Events: `admitted` → `timed_out` only — no `starting`, no `running`,
no text event, no cancel grace. No pod, no `-grants` Secret and no `-config` ConfigMap labelled
`daimyo.shdr.ch/task=01M4KC9YJQ…` remain in `qa-tasks`, and `grants_issued` has **0 unrevoked rows** for the task.
Same outcome as the `e7be2e6` K8/kd6b checks (5 s tasks ended 0.45–0.75 s past their deadline with `[admitted>timed_out]`
only); recorded here because those ran before `280b110`.

### K-D13 — orphan task-object reap — FAIL (pods reaped; Secrets and ConfigMaps blocked by RBAC)

Disposable install `scripts/e2e-aether.sh --keep --m3 --tag 280b11081fd18ba24b606ad2aedf21dc58ac38c2`
(id `9d2d128a`, org `e2e9d2d1`, ns `daimyo-e2e-9d2d128a` / `org-e2e9d2d1` / `e2e9d2d1-tasks`, deploy token 77,
fake LiteLLM only, no model spend). Server `daimyo-server@sha256:ad56e4ae…` — byte-identical to prod `280b110` —
sidecar `daimyo-sidecar@sha256:2573c67f…`. The harness's own probes passed (E2E GREEN, including its adoption probe).
The drill agent `s-ak-deadline` is the install's `echo` spec with `operations[0].deadline: 25s` (image agents at
250m; the install's echo uses 256Mi/512Mi).

**The kd6b scenario, reproduced:** `s-ak-deadline.say {"text":"kd13 crash drill","sleepMs":600000}` → task
`01M4KCKQPWKAR28PYFGKKFAS6J`, admitted 17:08:46.40, deadline 17:09:11.43. The pod
`task-01m4kckqpwkar28pyfgkkfas6j` existed (PodInitializing) when the single server replica `…-vs9wl` was
force-killed at 17:08:53. The replacement `…-7nh7v` (up 17:08:56, `sweeper started` + `sweep complete
finished=0` at 17:08:56.12) logged `adopted task … state=Admitted lease_owner=Some("…vs9wl-1")` at 17:09:17.13 and
`supervision ended terminal=Some(TimedOut)` at 17:09:17.34. The row is `timed_out` / `timeout` with
**`backend_handle IS NULL`** (confirmed in the install's Postgres) — the exact precondition: the replica that created
the pod died before persisting the handle, so no handle-driven finish can reach the objects.

**What the reap did:**

- The pod was gone by 17:19:53 (still `Completed` at 17:15:16; its containers had already been stopped at ~17:14 by
  `activeDeadlineSeconds` — event `DeadlineExceeded`). **But no server path deleted it**: the sweeper logged
  `sweep complete finished=0` at 17:13:56, 17:18:56 and 17:23:56, the only other log lines in the window are
  `task object reap skipped`, and the server pod never restarted. The deletion is unattributed — every peer running
  at the time (Main, DeployCleanup, SweepSessions, StabCD, StabE, StabFG, StabHI, StabJ) confirmed they issued no
  deletes in `e2e9d2d1-tasks`. (Objects carry no `ownerReference`, so it was not owner garbage collection; a fresh
  task's pod, Secret and ConfigMap were all checked and have none.)
- The `-grants` Secret and `-config` ConfigMap were **never reaped** and were still present at 17:21:25, both
  carrying `daimyo.shdr.ch/task=01M4KCKQPWKAR28PYFGKKFAS6J` (13 minutes after the task ended; two full sweep
  cycles had run). They disappeared together with the pod in the same unattributed deletion, not by a reaper.

**Why the reap cannot work:** every sweep cycle logs

```
WARN task object reap skipped: objects unlistable namespace=e2e9d2d1-tasks
error="kubernetes api: ApiError: secrets is forbidden: User \"system:serviceaccount:daimyo-e2e-9d2d128a:daimyo-server\"
cannot list resource \"secrets\" in API group \"\" in the namespace \"e2e9d2d1-tasks\": Forbidden"
```

`KataBackend::task_objects` lists pods, then Secrets, then ConfigMaps and returns on the first error
(`crates/daimyo-launcher/src/kata.rs`, `fn task_objects`), and `reap_orphan_task_objects` skips the whole
namespace when that fails (`crates/daimyo-engine/src/completion.rs`). The chart's tasks-namespace Role grants
`list` on `pods` only — `secrets` and `configmaps` get `create/get/delete`
(`deploy/helm/daimyo` templates; Role `daimyo-e2e-9d2d128a-tasks` in this install). So the `30fa883` reap deletes
nothing anywhere: the missing `list` aborts it before even the pods are considered.

**Prod has the identical gap** (read-only check, no drill run against prod): Role `qa-tasks/daimyo-tasks` grants
`["pods"]=[create,get,list,watch,delete]` but `["secrets"]=[create,get,delete]` and
`["configmaps"]=[create,get,delete]` — no `list`. A server crash mid-start in prod would leak the same objects.

**The handle-driven path is fine** (control): canceling a running echo task (`01M4KDMFPA6CPVBC7R70TA0F94`) deleted its
pod, `-grants` Secret and `-config` ConfigMap — `No resources found` 75 s after the cancel. Only the
handle-less crash path is broken, which is exactly what K-D13 is about.

### New defect

| # | Severity | Title |
|---|---|---|
| K-D16 | major | The orphan task-object reap never runs: it lists Secrets, and the tasks-namespace Role grants no `list` on secrets or configmaps, so every cycle skips the whole namespace. Pods, grants Secrets and config ConfigMaps of a task whose server died before recording `backend_handle` are never reaped (K-D13's `30fa883` fix is a no-op). Prod `qa-tasks` has the same Role. |

### Cleanup

- Agent `s-ak-deadline` deleted from `org-e2e9d2d1` (a first attempt named `k-deadline` was also deleted); the
  shared `echo` agent was left as the harness created it.
- Both drill tasks are terminal (`01M4KCKQ…` timed out, `01M4KDMF…` canceled) with 0 unrevoked grants. The leaked
  Secret and ConfigMap of `01M4KCKQ…` were removed by the unattributed deletion above; nothing of mine remains in
  `e2e9d2d1-tasks`.
- **The disposable install `9d2d128a` is left up on purpose**: the leaked objects were deleted out from under the
  drill, so the namespace is preserved for a follow-up look. Deploy token 77, namespaces `daimyo-e2e-9d2d128a`,
  `org-e2e9d2d1`, `e2e9d2d1-tasks`, Org `e2e9d2d1` and ClusterRole/Binding `daimyo-e2e-9d2d128a-server` remain;
  the shared CRDs were not touched. Tear it down once the leak question is settled.
