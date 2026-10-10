# E2E campaign — Area A: task lifecycle and engine (spec §8, §16, §17)

Tester: CampaignA. Server: prod `53ef50e` (2 replicas `daimyo-server-5ccfb44f9-{5bv5n,5pvsp}`), org `qa`.
Disposable install: `scripts/e2e-aether.sh --keep --tag 53ef50e0691a92a7370a1c65616ed0ed77f31f20`
(id `06659fdd`, org `e2e06659`, fake LiteLLM), torn down afterwards.

Tooling (on the Mac):
- `api.sh METHOD PATH BODY [curl args]` = `curl -X METHOD -H "Authorization: Bearer $(/tmp/daimyo-token.sh)" https://daimyo.home.shdr.ch$PATH --data-binary BODY`
  (token re-minted every 200 s). Task create = `POST /v1/orgs/qa/projects/qa/agents/<agent>/operations/<op>/tasks`
  with body `{"input": {...}}` and header `Idempotency-Key`.
- `db.sh SQL` = `kubectl --context admin@aether-k8s exec -n daimyo-system daimyo-pg-1 -c postgres -- psql -U postgres -d daimyo -c SQL` (read-only selects).
- A pod watcher (`kubectl get pods -n qa-tasks -w`) logged every task-pod transition and saved each pod's spec.

Test agents created in `org-qa` (labels `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`), all deleted at the end:

| Agent | What | Notes |
|---|---|---|
| `a-strict` | echo image (attested digest `sha256:fcc30586…`), op `say` inputSchema `{type: object, additionalProperties: false, required: [text], properties: {text: {string, maxLength 20}, sleepMs: {integer, min 0}}}`, outputSchema requires `[echo, verdict]` (echo never returns `verdict`) | A3, A4 |
| `a-deadline` | echo image, op `say` with `deadline: 20s` | A8 |
| `a-unknownop` | echo image, op `explode` (the image implements only `say`) | A5 (image agent error) |
| `a-crash` | omp harness on `moira/flash`, bash on, `resources {cpu 500m, memory 1Gi, workspace 1Gi}` | A5 (crash) |

(First apply of `a-unknownop` without an outputSchema was rejected with `SchemaMissing` — "operation explode declares no output schema" — correct.)

---

## A1 — happy path admitted → starting → running → succeeded — PASS

`api.sh POST …/agents/echo/operations/say/tasks '{"input":{"text":"hello A1","n":42,"nested":{"x":[1,2,3]}}}' -H 'Idempotency-Key: a1-…'`
→ `200 {"id":"01M4HQYG158W1KM91WA03SGJQ1","state":"admitted",…,"deadline":"…02:48:24"}` (default 1 h deadline).

`GET /v1/tasks/01M4HQYG158W1KM91WA03SGJQ1` → `succeeded`, `result: {"echo":{"n":42,"text":"hello A1","nested":{"x":[1,2,3]}}}` (exactly the input, as returned by the agent).

`GET /v1/tasks/…/events` (SSE, closes by itself):

| id | type | data | time |
|---|---|---|---|
| 1 | task.state | admitted | 01:48:24.486 |
| 2 | task.state | starting | 01:48:35.861 |
| 3 | task.state | running | 01:48:36.081 |
| 4 | task.event | `{"type":"text","text":"hello A1"}` | 01:48:36.096 |
| 5 | task.state | succeeded | 01:48:36.111 |

DB: lease cleared, `next_sequence=6`, `a2a_task_id` set, principal `user:service-account-daimyo-smoke`,
`grants_issued` `models` + `daimyo_api` both `revoked_at 01:48:36.164`, `ledger` row `usd 0.000000 provisional f`.
Pod spec (saved by the watcher, `task-01m4hr4djwenpfatwzrshtp4gv`): `runtimeClassName: kata`, `automountServiceAccountToken: false`,
`restartPolicy: Never`, `activeDeadlineSeconds: 3899` (deadline + 300), native sidecar `daimyo-sidecar` (init, `restartPolicy: Always`),
labels `daimyo.shdr.ch/{org,project,agent,task}`, no ownerReferences. Pod and grants Secret deleted right after the terminal state.

Observation (not filed): the pod is created as soon as the task is admitted (watcher: pod ADDED 01:51:38, same second as admission) but
the `starting` event is only written when the pod is ready (01:51:54); the API reports `admitted` for ~10–16 s while the pod already exists.
§8.1 says admitted→starting happens at "grants minted".

## A2 — idempotency — FAIL (two defects)

1. Same key + same body twice → same task `01M4HR05348W3ENW7G1QTA4DTK`, `200` both times. ✔
2. Same key, **different body** (`"A2 DIFFERENT"`) → `200` with the same task (the original input). §8.2 only says "a repeated key
   returns the existing task", so this matches the spec text; no conflict problem exists. Reported as part of defect D2.
3. No `Idempotency-Key` header, or an empty one → `422 invalid-input` "the Idempotency-Key header is required". ✔
4. **Concurrent same key (D1):** 8 parallel POSTs with key `a2race-1791596966` →
   three different tasks: `01M4HR0CAG62FS2WR3VP2P5TN6` (5 responses), `01M4HR0CB43EGV7YC4TE38Q5C9`, `01M4HR0CBB8ET08JPCRZS11MZA`.
   All three ran to `succeeded` (three pods, three LiteLLM keys). `idempotency_keys` holds one row (→ …TN6); the other two tasks are
   orphans that no key replay can ever return. Cause: `admission.rs` reads the key (`idempotency::get`) then inserts the task and
   `idempotency::insert` with `ON CONFLICT (org_id, scope, key) DO NOTHING`, so the losing transactions commit their task anyway.
5. **Key reused on another agent (D2):** key `a2x-…` used for `echo.say` (task `01M4HRZD9H7F7K4EDHJYKMDPFC`), then
   `POST …/agents/a-strict/operations/say/tasks` with the same key → `200` returning the **echo** task. The key scope is
   `(org, "tasks", key)` — not the agent/operation, principal or body. (Probable cross-principal disclosure: another principal in the
   org who reuses the key receives a task they did not create; not exercised here because a second principal belongs to area B.)
6. **Replay after a quota rejection (D3):** key `a8d-1s-1791598013` got `429 quota-exceeded … retry_after 30` (task row
   `01M4HS0BV2CT7NFYHAY0FT7YPH` `rejected/limits`); retrying the same request with the same key later returns
   `200` with that `rejected` task forever. A client that follows `retry_after` with the same key never gets a task.

## A3 — input schema rejection — PASS

Against `a-strict.say` (each with a fresh key):

| body | result |
|---|---|
| `{"input":{}}` | 422 invalid-input, errors `[{"path":"","message":"\"text\" is a required property"}]` |
| `{"input":{"text":5}}` | 422, `/text` "5 is not of type \"string\"" |
| `{"input":{"text":"this text is far longer than twenty"}}` | 422, `/text` "… is longer than 20 characters" |
| `{"input":{"text":"ok","extra":1}}` | 422, "Additional properties are not allowed ('extra' was unexpected)" |
| `{"input":"notanobject"}` | 422, "\"notanobject\" is not of type \"object\"" |
| `{"input":{"text":"ok","sleepMs":-5}}` | 422, `/sleepMs` "-5 is less than the minimum of 0" |
| `{}` | 422 **text/plain** "Failed to deserialize the JSON body … missing field `input`" |
| `not json` | 400 **text/plain** "Failed to parse the request body as JSON" |
| valid body, `Content-Type: text/plain` | 415 **text/plain** "Expected request with `Content-Type: application/json`" |
| 3 MiB body | 413 **text/plain** "Failed to buffer the request body: length limit exceeded" |

`select count(*) from tasks where agent='a-strict'` → 0 after the schema rejections; no idempotency rows for the keys. §16 maps
schema errors to **422** (the check list said 400) — the server matches §16. The last four rows are axum extractor rejections
returned as plain text, not RFC 9457 problems (defect D9). `?after=abc` on the SSE route also returns a plain-text 400.

## A4 — schema-invalid output — PASS

§8.4: invalid result → `failed` with reason `schema` (`needs_review` is only for `{blocked}`; the campaign plan's "needs_review via
schema-invalid output" contradicts the spec). Engine matches the spec.
`POST …/a-strict/operations/say/tasks '{"input":{"text":"A4 schema"}}'` → task `01M4HR45XDGW7HHHXFHHF0XQWB`
→ `failed`, `failure_reason=schema`, result stored `{"echo":{"text":"A4 schema"}}` (missing `verdict`), ended 01:51:45.

## A5 — agent error / crash — PASS (harness), image-agent error misclassified (defect D6)

- **Harness CLI killed (crash):** `a-crash.ask` `{"prompt":"Write a 300-word story about a lighthouse."}` → task
  `01M4HRSXVPGTY3KGT5J65013HY`. While it was running, `kubectl exec -n qa-tasks task-01m4hrsxvpgty3kgt5j65013hy -c agent -- kill -9 9`
  (pid 9 = `bun /usr/local/bin/omp -p --mode json --model daimyo/moira/flash …`, pid 1 = `bun /opt/daimyo/sdk/src/harness/main.ts`)
  at 02:04:19.55 → `failed/agent_error` at 02:04:19.81. Server log: `agent reported a failure … "omp exited with signal SIGKILL: "`.
  Events: admitted, starting, running, failed(agent_error). The failure message is only in the server log; the task API has no
  error/detail field.
- **Model asked to kill itself:** first try `{"prompt":"Run this exact bash command now: kill -9 -1 ; kill -9 1"}`
  (`01M4HR49B2V4B2ZS2TXNM5BZJ2`) — moira/flash refused and the task `succeeded` with the refusal text. Second try asked for
  `sleep 240 && echo done`; omp auto-backgrounded the bash call and finished (`succeeded`, "running as background job bg_1").
  That task also shows each `tool_call` and `tool_result` event stored twice (seq 5/6, 7/8) — passed to area D.
- **Killing PID 1 of an image agent** (`kill -9 1`, `kill -INT 1` ×3 in the echo container of `01M4HRJN7WRF8F5W1PDCRTCFNV`) does nothing:
  PID 1 in its own namespace ignores signals it has no handler for. That is a kernel property, not a Daimyo defect; the task was then canceled.
- **Image agent asked for an operation it does not implement (D6):** `a-unknownop.explode` → task `01M4HR497XX27Q68MNR2V62M7R`
  → `failed/start` after the pod was Ready (pod Running 01:51:38–01:51:48). Server log: `task failed to start … error: "malformed event:
  expected text/event-stream, got \"application/json\""`. The Python SDK answers `message/stream` with a JSON-RPC error (application/json).
  §8.4/§13.4 classify an agent-reported failure as `agent_error`; the engine reports `start` because it does not parse a JSON-RPC
  error answer to `message/stream`.
  (The same revision became Ready although its operation does not exist in the image's agent card: the attestation is per digest, not per operation set.)

## A6 — cancel from running — PASS for the visible result, with defect D4 (lease lost during the cancel grace)

Run 1: `echo.say {"text":"A6 cancel","sleepMs":120000}` → `01M4HR4DJWENPFATWZRSHTP4GV`; running at 01:51:55;
`POST /v1/tasks/…:cancel` at 01:52:02.09 → `200` returning the row still `running` (the transition to `canceling` is applied
asynchronously, at 01:52:02.317). `canceled/canceled` at 01:53:02.25 (exactly 60 s grace); pod deletion started 01:53:02, pod gone
01:53:04; grants `models` + `daimyo_api` `revoked_at 01:53:02.294`; `lease_owner` NULL. A second `:cancel` while canceling → `200`
(idempotent), state `canceling`.

Run 2 (`01M4HRC7ZEPFK3ZBDFWY1JYFJY`, owner `5bv5n`): canceling at 01:57:49.17, `lease_expires_at` frozen at 01:58:19.17 (never
renewed); `5pvsp` logged `adopted task … state Canceling lease_owner 5bv5n-1` at 01:58:19.6 and wrote `canceled` at 01:58:19.87 —
**30 s instead of the 60 s grace**; 5bv5n then logged `the task ended under its supervisor` at 01:58:49. Reproduced in the disposable
install with 2 replicas (`01M4HSEEF4WPPBTSK1QMK5Q214`: cancel 02:14:59, lease expiry 02:15:29.67, adopted by `72jts` at 02:15:30.41, canceled
02:15:30.89, original owner `rgjhs` "ended under its supervisor" 02:15:59). The cause is in `supervisor.rs`: the lease heartbeat lives only in
`consume_stream`; `begin_cancel → await_agent_stop` waits up to `cancel_grace` (60 s) without renewing a 30 s lease, and the adopter
finalizes a `Canceling` task immediately (`lost()` → `CancelDone`) without its own grace. CampaignJ saw the same thing on metrics:
both replicas count the task in `daimyo_tasks_total` and both write the archive.

Cancel while `admitted` with the pod already being created (`01M4HR74MEBYBBWHYGC1T6TQGN`): `:cancel` → `200 canceled/canceled`
immediately; grants revoked 01:53:12.2; the pod (Init:0/1 at cancel time) kept running until 01:53:30, then the supervisor saw the
terminal row and deleted it (gone 01:53:32). The pod was cleaned up, 18 s after the cancel.

Note: the echo example never checks `ctx.cancelled`; its Python SDK waits its own 60 s before force-cancelling the handler, so
echo never stops before the engine's grace runs out (the engine always reaches the full grace on echo). Example behaviour, not engine.

## A7 — cancel a terminal task — PASS

`POST /v1/tasks/<id>:cancel` on each terminal task → `409 application/problem+json`, `type …/errors/conflict`, detail names the state:
`task 01M4HQYG158W1KM91WA03SGJQ1 is succeeded, which is terminal`; same for `failed` (`01M4HR45…`, `01M4HR497…`),
`timed_out` (`01M4HR4DFQ…`), `canceled` (`01M4HR4DJW…`). Unknown id `01M4HR00000000000000000000` and `garbage` → `404 not-found`.

## A8 — deadline → timed_out — PASS for the outcome (grace also cut short by D4); edge cases with defect D7

`a-deadline.say {"text":"A8 deadline","sleepMs":90000}` → `01M4HR4DFQZW38AB55HGGCV889`, deadline 01:51:58.48 (admission + 20 s).
Events: running 01:51:54.23, text, `canceling/timeout` at 01:51:58.49 (0.01 s after the deadline), `timed_out/timeout` at 01:52:28.69.
Grants revoked 01:52:28.75, pod deleted 01:52:28–01:53:00. The 30 s gap is D4 again: `5pvsp` adopted the `Canceling` task
from its live owner `5bv5n` at 01:52:28.5 and ended it; `5bv5n` logged "ended under its supervisor" at 01:52:58.

Request `deadline` field (`CreateTaskRequest.deadline`) on `echo.say`:

| deadline | result |
|---|---|
| `abc`, `-1m` | 422 "deadline must be a duration such as 45m, 2h or 30s" ✔ |
| `9h` | 200, deadline = created + **8 h** (silently clamped to the §17 maximum) |
| `8h` | 200, deadline created + 8 h ✔ (canceled right away) |
| `0s` | 200, deadline = created_at; the task ended **`failed/start`** (`01M4HS0BCH7PECVMWBGZ5CBWJQ`), not `timed_out`, and was never rejected (D7) |
| `a-deadline` (op 20 s) with request `1h` | the task's deadline is admission + 20 s (the operation deadline wins) |

## A9 — task pod deleted mid-run → lost — PASS

`echo.say {"text":"a9 lost","sleepMs":300000}` → `01M4HRNTPA1V0HK67DQZ2NGGFB`, running 02:01:23.96, lease `5bv5n`.
`kubectl delete pod -n qa-tasks task-01m4hrntpa1v0hk67dqz2nggfb --wait=false` at 02:01:30.13. The pod terminated gracefully (30 s); the lease
kept being renewed while the agent was still answering; at 02:02:00.29 the server logged `stream severed but the instance is alive;
reopening the recorded task's stream once`, then `reattach failed; the instance is treated as gone`; state `lost/lost` at 02:02:00.34.
Lease cleared (owner/expiry NULL), grants revoked 02:02:00.39, ledger row written, pod/Secret/ConfigMap gone; no further adoption log
lines. (Two earlier attempts, `01M4HRC8590XCNNR2JQF6CSH27` and `01M4HRJNB1XVJ6ZRRW8ZZNHCDX`, never started: `failed/start`
"exceeded quota: namespace-quota … requests.cpu=8", see D8.)

## A10 — concurrent-task quota (disposable, org quota 2) — FAIL (defect D5)

`kubectl patch org.daimyo.shdr.ch e2e06659 --type merge -p '{"spec":{"quotas":{"concurrentTasks":2}}}'` → `orgs.spec.quotas = {"concurrentTasks": 2}` in the install's DB.
§8.2/§17: quota failures are rejected with `429 quota-exceeded` and leave a `rejected` row (no queueing).

- **5 parallel creates** (`echo.say sleepMs 40000`): 3 × `200 admitted` (`01M4HS657Z7RM45D4SRX0VKXQF`, `01M4HS659YW0D13Q2GKGMS2KFH`,
  `01M4HS65A32JWM4Q2E8DNVWMZ3`), 2 × `429 {"type":".../quota-exceeded","detail":"3 org tasks are active, the limit is 2","limit":2,"scope":"org","retry_after":30}`
  with rows `rejected/limits`. **3 pods ran at once under a quota of 2** — the quota check (`count_active_by_org`) and the insert
  are not serialized. All 5 accounted for (3 succeeded, 2 rejected).
- **5 sequential creates** (`sleepMs 60000`): 2 admitted (`01M4HS99DEE4X6VFQS7SGEQ45Z`, `01M4HS99HDHTX2Z76DT3CJ1QD5`), then
  `429 … "2 org tasks are active, the limit is 2"` with `rejected/limits` rows (`01M4HS99N5DY390X1AQFNPV0SQ`, `01M4HS99R8FTYD5P0Z9QW3TEHC`).
  (The first of the 5 POSTs hit a dead port-forward and never reached the server.) ✔
- Also observed in prod: the default org quota of 10 was hit by the campaign (`429 "10 org tasks are active, the limit is 10"`,
  rows `rejected/limits`), consistent with §17.

## A11 — adoption after a server kill (disposable) — PASS

- The harness's own probe: `daimyoctl run … echo.say {"sleepMs":30000}` + `kubectl delete pod` of the single server → task
  `01M4HS2VX2R3806CJ24M3CSY3S` events 1–5 once each, `succeeded`.
- Graceful delete of the single replica with 3 tasks running (the A10 burst): the replacement logged `adopted task … Running` for all three
  (02:10:59–02:11:06), all `succeeded`; per task `task_events` = 4 state + 1 agent event (seqs 1,2,3,5 + 4), and `outbox` holds
  the same 5 rows per task with distinct ids, all published.
- **Force kill** (`kubectl delete pod … --grace-period=0 --force` on `zlr7r`, the lease holder of two running tasks, with a second
  replica `72jts` up): leases still showed `zlr7r` until expiry; `72jts` adopted both at 02:12:34/35 (≈ 23 s after the kill), both
  `succeeded` at 02:13:04; each has exactly one `daimyo.task.event.v1` (seq 4) and one outbox row for it; grants revoked.

## A12 — output caps — PASS for event size and result size; event-count cap BLOCKED; defect D10

- **Event > 64 KiB:** `echo.say {"text": 70 KiB of "E"}` → `01M4HRX521S5WP3753ZRDSKZFA` → `failed/limits`; events
  admitted, starting, running, failed(limits) — the oversized text event was not stored. ✔
- **Result > 1 MiB:** `echo.say {"text":"ok","blob": 1 MiB + 100 B}` → `01M4HRX570Q0MJTXM172MXD07J` → `failed/limits`. ✔ But the over-cap
  result is persisted anyway: `octet_length(result::text) = 1048712`, and `GET /v1/tasks/01M4HRX570Q0MJTXM172MXD07J` returns 1,049,063 bytes (D10).
  (`supervisor.rs` `on_terminal` sets `patch.result = Some(result)` also for `TaskInput::LimitExceeded`.)
- **Under the cap:** `echo.say {"text": 60 KiB}` → `01M4HRYC7WJJVY95CSQN2X24G4` `succeeded` (result 61,462 B). ✔
- **Event count > 50,000:** BLOCKED — no deployed agent can emit 50,000 events (echo emits one; harness agents emit one per model/tool
  step), and `Caps` is hard-coded in `EngineConfig::default()` (`bins/daimyo-server/src/wiring.rs` does not expose it), so it cannot be lowered in a disposable install either.
- API input size: a 1 MiB input is accepted; a 3 MiB request body → `413 text/plain`.

## A13 — SSE resume — PASS for resume and live close; FAIL for resume at the end of a terminal task (defect D11)

On terminal task `01M4HQYG158W1KM91WA03SGJQ1` (5 events):
- `?after=3` → ids 4, 5, then the stream closes. ✔  `?after=0` and `?after=-1` → 1–5. ✔  `Last-Event-ID: 4` → id 5. ✔
  Both `?after=1` and `Last-Event-ID: 4` → 2–5 (the query wins).
- `?after=abc` → `400 text/plain` "Failed to deserialize query string".
- **`?after=5` (= the last id) or `?after=99` → `200 text/event-stream` with no bytes and the connection never closes**:
  `curl --max-time 70` ended with "Operation timed out after 70011 ms with 0 bytes received" (no keep-alive comments either).
  A client that has already received the terminal event and reconnects with its `Last-Event-ID` hangs forever.

Live (`01M4HS1436JYMTJADYDQ3WYSYD`, `sleepMs 15000`): a stream opened at creation received id 1 at 02:07:19, 2–4 at 02:07:39, id 5 at
02:07:55 and closed; a second stream opened mid-run with `?after=3` got id 4 at once, id 5 live at 02:07:54, then closed. ✔

---

## Defects

| # | Severity | Title |
|---|---|---|
| D1 | major | Concurrent requests with the same Idempotency-Key create duplicate tasks |
| D2 | major | Idempotency key is org-wide: a key reused for another agent/operation/body returns an unrelated task |
| D3 | minor | Retry after `429 quota-exceeded` with the same Idempotency-Key returns the `rejected` task forever |
| D4 | major | Lease not renewed during the cancel grace: another replica adopts a `canceling` task at 30 s and ends it at once |
| D5 | major | Org concurrent-task quota is bypassed by concurrent admissions (3 running under a limit of 2) |
| D6 | minor | JSON-RPC error answer to `message/stream` (unknown operation) is classified `failed/start` instead of `agent_error` |
| D7 | minor | `deadline: "0s"` is admitted and ends `failed/start`; `9h` is silently clamped to 8h |
| D8 | minor | A transient Kubernetes ResourceQuota rejection of the task pod fails the task `start` immediately, with no retry or queueing |
| D9 | minor | Body/query/content-type/size errors are plain text, not RFC 9457 problems |
| D10 | minor | Result over the 1 MiB cap is stored and served although the task failed `limits` |
| D11 | major | SSE `?after=<last id>` (or Last-Event-ID = last) on a terminal task hangs forever instead of closing |

Reproductions are in the matching sections above (D1/D2/D3: A2; D4: A6/A8; D5: A10; D6: A5; D7: A8; D8: A9; D9: A3; D10: A12; D11: A13).
D8 reproduction: with `qa-tasks` `namespace-quota` at `requests.cpu: 7650m/8` (campaign load), `echo.say` tasks
`01M4HRC82MB4H258SD1R8KN3M0` / `01M4HRC8590XCNNR2JQF6CSH27` → `failed/start`, server log `pods "task-…" is forbidden: exceeded quota: namespace-quota, requested: requests.cpu=300m, used: requests.cpu=7950m, limited: requests.cpu=8`.
Daimyo's org quota (10) is not related to the namespace quota, so admission accepts tasks the namespace cannot run.

## Cleanup

- `kubectl delete -f agents.yaml` → Agents `a-strict`, `a-deadline`, `a-unknownop`, `a-crash` deleted from `org-qa` (none of my `a-*` objects remain).
- All of my prod tasks are terminal (query over my Idempotency-Key prefixes → 0 non-terminal rows); the long-deadline ones (`9h`, `8h`) were canceled.
- Disposable install `06659fdd`: namespaces `daimyo-e2e-06659fdd`, `org-e2e06659`, `e2e06659-tasks` deleted; Org `e2e06659` deleted;
  ClusterRole/ClusterRoleBinding `daimyo-e2e-06659fdd-server` deleted; GitLab deploy token 63 deleted (`GET` → 404); the shared CRDs were not touched; workdir removed.

---

## Re-run 2026-10-10 (e7be2e6)

Tester: RerunA. Prod server `daimyo-server-c5b586cc8-{6t8lw,nzmz4}`, image
`daimyo-server@sha256:d989b37cb5006da3b48da3c2774b8981deab6bd2eec28dc0eb08b8e526a8242c` — byte-identical to the CI
`main` build of `e7be2e6e662c4ddcac04b617da59ff83f3f6a12` (the e2e script resolves the same digest), migrations at
`0016 agent current revision`, `tasks.failure_message` present. Org `qa`, principal `user:service-account-daimyo-smoke`.
Tooling as in the first pass (`/tmp/daimyo-a2/{api.sh,db.sh}`); agents recreated in `org-qa` with the campaign labels
(`a-deadline` op deadline 20 s, `a-unknownop` op `explode`, both image agents at 250m/512Mi/1Gi) plus the shared `echo`
agent. Disposable install for the quota/ResourceQuota/adoption drills: `scripts/e2e-aether.sh --keep --tag main`
(id `2b0a88ba`, org `e2e2b0a8`, fake LiteLLM, `--tag main` = the e7be2e6 build; the registry returned 502 for ~1 h
during a registry-database import, so the install ran late), torn down afterwards.

Install-harness blockers hit on the way (not defects of the deployed build, both already fixed on main):
the org config-namespace RBAC landed in the release namespace ("applying chart" failure, fixed by `3862d45`), and the
signer Secret was mounted at `/etc/daimyo/signer` — inside the read-only `config` ConfigMap mount at `/etc/daimyo` — so
runc could not create the mountpoint (`Read-only file system (os error 30)`), the server CrashLoopBackOff'd and the
migrate job StartError'd: install `088ebf2e` died at "agent echo never became Ready" (fixed by `a72b797`, which mounts
`/etc/daimyo-signer`). Both broken installs were cleaned up (namespaces, Org, deploy tokens 66 and 68 deleted).

### A2 — idempotency — PASS (D1, D2 fixed)

| # | request | result |
|---|---|---|
| 1 | key `a2r-same-1791630948`, body `{"input":{"text":"A2R same"}}`, twice | `200` both times, same task `01M4JRDE6NTWHQR1A5YVCK4NYQ` |
| 2 | same key, body `"A2R DIFFERENT"` | `422 application/problem+json` `…/errors/idempotency-key-reused` — "this Idempotency-Key was already used for a different request; send a new key" |
| 3 | same key, same input, `deadline` `30m` → `45m` | `422 idempotency-key-reused`; the identical replay (`30m` again) → `200` same task `01M4JSWB7FV8P8BD4232PYS2ZT` (the request hash covers the deadline) |
| 4 | key `a2r-same-…` reused on `a-deadline.say` | `422 idempotency-key-reused` (no longer returns the unrelated `echo` task) |
| 5 | no `Idempotency-Key` header / empty header | `422 invalid-input` "the Idempotency-Key header is required", `errors:[{"header":"Idempotency-Key","message":"is required"}]` |
| 6 | **8 parallel POSTs**, key `a2r-race-1791631125` | 8 × `200`, **one** task `01M4JRJTSK8DQ5VP0DGBZW1Q22` in every response |

DB after the race: `idempotency_keys` holds exactly one row for `a2r-race-1791631125`
(`scope=tasks`, `principal=user:service-account-daimyo-smoke`, `request_hash=46b48e25968e…`,
`resource_id=01M4JRJTSK8DQ5VP0DGBZW1Q22`), and a query over `tasks` for that input returns that one row — no orphan
tasks (D1 fixed: the key is claimed before the task is inserted). Migration `0013 idempotency scope` added
`principal` + `request_hash` and re-keyed the table (D2 fixed: a key is bound to one principal and one request hash).

Key accounting over the whole re-run: `idempotency_keys` holds exactly one row per **accepted** request
(13 rows for my `a2r-…`/`a5r-…`/`a6r-…`/`a8r-…`/`a12r-…`/`a13r-…` keys, one of them the first pass's `a6r-1791597354`),
so the `422 idempotency-key-reused` attempts (different body, different deadline, other agent) neither created a task nor
claimed the key, and the original key still replays to its own task.

Prod corroboration of the D3 half (the key is released by a rejection): a join of `tasks` to `idempotency_keys` over the
whole org shows **0 of 16 `rejected` rows still hold a key**, while every other state does
(`succeeded 228/230`, `failed 39/39`, `canceled 37/37`, `timed_out 5/5`, `lost 7/7`, `running 1/1`) — including the two
rejections other testers hit at 11:53:37 (`limits`) and 11:53:55 (`budget`). The full retry-with-the-same-key round trip
still needs a `429` I can provoke, which prod's org quota of 10 cannot do inside the 2-concurrent-task limit →
exercised in the disposable install below.

### A5 — unknown operation → `agent_error` with the agent's message — PASS (D6 fixed)

`POST …/agents/a-unknownop/operations/explode/tasks` → `01M4JRP8FQ96EEWQNDNRMWNRKQ` →
`failed / agent_error`, `failureMessage: "Unknown operation 'explode'"`.
Events: `admitted` 11:20:37.63 → `starting` 11:20:49.05 → `failed` 11:20:49.07 with
`data:{"state":"failed","reason":"agent_error","message":"Unknown operation 'explode'"}`.
The JSON-RPC error answer to `message/stream` is now the agent's own verdict (`supervisor.rs` `launch()`,
`Err(A2aError::Rpc { code, message })`), not `failed/start`.

### A6 — cancel — PASS (D4 fixed: lease renewed through the grace, one finish)

Run 1 `01M4JRSDPKETZZST16AA8M1TS1` (`echo.say sleepMs 120000`, owner `daimyo-server-c5b586cc8-6t8lw-1`):
running 11:22:34.87, `POST :cancel` 11:22:34.875 → `200` (row still `running`), `canceling` 11:22:35.27.
**The lease keeps being renewed during the grace**: at db_now 11:23:02.9 the row still reads
`lease_owner=…6t8lw-1, lease_expires_at=11:23:25.31` (the first pass froze it at cancel + 30 s).
`canceled` 11:23:35.28 — the **full 60 s grace**. `task_events` = 6 rows with a single terminal `canceled`;
`outbox` = 6 rows, one per event, all published. Only the owner logged
`supervision ended … terminal Some(Canceled)`; the peer replica logged no `adopted task` for it.

Run 2 `01M4JT1CASA87XQNHDZWG66S41` (owner `…nzmz4-1`, so both replicas were exercised):
cancel 11:44:23.66 → `canceling` 11:44:23.83 → `canceled` 11:45:23.78 (60.0 s), lease renewed to 11:44:52 during the
grace, 6 events / 6 outbox rows, single settle by the owner.

Cancel while `admitted` (`01M4JRZKN82QBEF3AYSC79Y38V`, the 8 h task): `admitted` 11:25:43.933 → `canceled`
11:25:44.071 (no grace, §8.1), grants `models` + `daimyo_api` revoked 11:25:44.166, lease cleared, pod gone,
2 events / 2 outbox rows. The peer replica's `WARN the task ended under its supervisor` is the superseded supervisor
releasing resources — it did not settle the task a second time (exactly one `canceled` event and outbox row).

Adoption of a `canceling` task (the second half of the D4 fix) needs a replica kill → disposable install below.

### A8 — deadline — PASS (D7 fixed; new past-deadline behaviour)

| request | result |
|---|---|
| `deadline: "0s"` | `422 invalid-input` "deadline must be greater than 0s" (was: admitted, then `failed/start`) |
| `deadline: "9h"` | `422 invalid-input` "deadline exceeds the maximum of 8h" (was: silently clamped to 8 h) |
| `deadline: "8h"` | `200`, created 11:25:43.933 → deadline 19:25:43.976 (+8 h); canceled right away |
| `abc`, `-1m` | `422` "deadline must be a duration such as 45m, 2h or 30s" (unchanged) |
| `a-deadline.say` (op 20 s) with `deadline: "1h"` | task deadline = admission + 20.04 s — the operation deadline wins |

`a-deadline.say {"text":"A8R op deadline","sleepMs":90000}` → `01M4JS27FF62H152TA6C63CWJ7`, deadline 11:27:29.807:
`running` 11:27:22.44 → `canceling/timeout` 11:27:29.819 (0.012 s after the deadline) → `timed_out/timeout`
11:28:29.816 = the **full 60 s grace** (the first pass was cut to 30 s by the adoption). 6 events, one terminal;
6 outbox rows; only the owner logged the settle.

New in `1ac35dd` and confirmed: a task whose deadline passes **before it runs** times out at once, with no cancel grace —
`echo.say` with `deadline: "5s"` (`01M4JSRC4FAYWEGRZPK8KN89V2`): admitted 11:39:15.41, deadline 11:39:20.47,
events `admitted` → `timed_out/timeout` at 11:39:20.69 (no `starting`, no `running`, no `canceling`), the pod the
launcher had already created was deleted, and both grants were revoked 11:39:20.73. (Grants are minted at the start of
`launch()`; here the backend's readiness wait ended at the deadline, so `start_instance` took the
`past_deadline` branch → `time_out_unstarted`.)

### A12 — output caps — PASS for the result cap (D10 fixed); event cap has no message

- **Result over 1 MiB**: `echo.say {"text":"ok","blob":1 MiB+100 B}` → `01M4JRRZVJWZYZTG4B35063NR1` →
  `failed/limits`, `failureMessage: "the result is 1048708 bytes, over the 1048576 byte limit"`,
  `result: null` in `GET /v1/tasks/<id>` **and** `result IS NULL` in the DB (`octet_length(result::text)` → null).
  The over-cap result is no longer stored or served (D10 fixed).
- **Event over 64 KiB**: `echo.say {"text": 70 KiB of "E"}` → `01M4JSWB6XRT9S0ZDNYDCR67EH` → `failed/limits` with
  4 stored events (`admitted`, `starting`, `running`, `failed`) — the oversized text event was not stored. But
  `failureMessage` is **null**: `relay()` transitions with `TaskPatch::default()` and no message, so the detail
  ("output cap exceeded after 1 events (71705 bytes)") only reaches the server log
  (`WARN supervision failed`, 11:41:38.46). See new defect N1.
- **Event count over 50 000**: still **BLOCKED** — `Caps` is still hard-coded
  (`crates/daimyo-engine/src/config.rs`: `max_event_bytes: 64*1024`, `max_events: 50_000`; `bins/daimyo-server/src/wiring.rs`
  does not expose it), so no deployed agent can reach it and a disposable install cannot lower it.

### A13 — SSE resume — PASS (D11 fixed; D9 fixed on this route)

Terminal task `01M4JRDE6NTWHQR1A5YVCK4NYQ` (5 events):

| request | result |
|---|---|
| `?after=0` | ids 1–5, stream closes by itself (0.078 s) |
| `?after=3` | ids 4–5, closes (0.086 s) |
| `?after=5` (= the last id) | `200 text/event-stream`, **0 bytes, closes in 0.056 s** (was: open forever, curl timed out after 70 s with 0 bytes) |
| `?after=99` | closes in 0.074 s, 0 bytes |
| header `Last-Event-ID: 5` | closes in 0.092 s, 0 bytes |
| `?after=abc` | `400 application/problem+json` `invalid-input` "Failed to deserialize query string: after: invalid digit found in string" (was axum `text/plain`) |

Live: task `01M4JSPYF0BCDCFYPNV1PSA90F` (`sleepMs 15000`) — a stream opened at creation received all 5 events and closed
by itself 0.1 s after `endedAt` (11:38:54.18 → closed 11:38:54.28); a second stream opened mid-run with `?after=2`
received ids 3–5 (one live) and closed at the same instant; a resume at the last id after the terminal event closed in
0.07 s with 0 bytes.

### Failure messages in the task API — PASS

`tasks.failure_message` (migration `0012 task failure message`) is served as `failureMessage` by
`GET /v1/tasks/{id}` **and** by the `GET /v1/tasks?org=qa` list, and as `message` on the terminal
`daimyo.task.state.v1` event. Non-null in this re-run for `agent_error` ("Unknown operation 'explode'"), `limits`
(result cap, with the byte counts) and, in the same list, other areas' `agent_error`
("omp: error_max_turns (maxTurns 2)", "claude: error_during_execution", a CEL overload error) and `start`
("minting grants failed: …") rows. Null for `timeout` / `canceled` (no agent message exists) and for the event cap (N1).

### A10 — concurrent-task quota race — PASS (D5 fixed), run at the project scope in prod

Prod's org quota (10) is shared with the whole campaign and the 2-concurrent-task rule forbids saturating it, so the
race was run against a quota of my own: Project `a-quota` (namespace `org-qa`, campaign labels) with
`spec.quotas.concurrentTasks: 2` and Agent `a-quota-echo` (echo image, 250m/512Mi/1Gi) — mirrored as
`projects.spec->'quotas' = {"concurrentTasks": 2}`.

**5 parallel creates** (`a-quota-echo.say {"text":"A10R race","sleepMs":40000}`, keys `a10p-1791633995-{1..5}`) at
12:06:35.68:

| response | count | detail |
|---|---|---|
| `200 admitted` | **2** | `01M4JVAE1NQMHGNWE4NWQ46E8F`, `01M4JVAE2XPYW63W8GKE5DAK1M` |
| `429 quota-exceeded` | **3** | `"2 project tasks are active, the limit is 2"`, `"scope":"project"`, `"limit":2`, `"retry_after":30` |

Sampling `kubectl get pods -n qa-tasks -l daimyo.shdr.ch/agent=a-quota-echo` every 2 s through the burst: **at most 2
task pods at any instant** (the first pass ran 3 pods under a limit of 2). The serialization is
`tasks::lock_admission` — a per-org transaction advisory lock taken in `admission.rs` step 5 *before*
`quota_exceeded`, which walks org → project → agent — so every scope is counted inside the same lock.

Org-scope confirmation in the disposable install `2b0a88ba` (org `e2e2b0a8`, quota patched to 2): the same 5-parallel burst →
**exactly 2 × `200 admitted`** (`01M4JYDJTT9RTSTEX5W36ZG9WP`, `01M4JYDJXERSDD7BSTT1EBQXP0`, both `succeeded`) and
**3 × `429`** `"2 org tasks are active, the limit is 2"`, `"scope":"org"`, `"limit":2`, `"retry_after":30`; the DB holds
exactly 5 rows for the burst (2 succeeded + 3 `rejected/limits`), and the task-pod sampler saw at most 2 pods at once.
This is the exact first-pass scenario (which admitted 3 under a limit of 2).

### D3 — retry after `429 quota-exceeded` with the same Idempotency-Key — PASS (fixed)

Same project/agent as A10 (limit 2), key `a2d3b-1791634408`, body `{"input":{"text":"D3R retry"}}`:

1. Two fillers (`sleepMs 75000`) → `01M4JVQ1HKDXEECSA0KAQNR07Y`, `01M4JVQ1MX53EQ76C579NSBXVZ`; `active = 2` at 12:13:29.
2. `POST` with key `a2d3b-1791634408` at 12:13:29.396 → **`429 quota-exceeded`** `"2 project tasks are active, the
   limit is 2"`, `"scope":"project"`, `"retry_after":30`; rejected row `01M4JVQ217PP7Q8F6E1YZXWSKM`
   (`rejected/limits`, 12:13:29.43).
3. `select … from idempotency_keys where key='a2d3b-1791634408'` → **0 rows**: the rejection released the key
   (`admission.rs` step 5 calls `idempotency::release` in the same transaction as the `rejected` insert).
4. Capacity free at 12:14:58 → the **same key + same body** again → `200` with a **new** task
   `01M4JVSRQV3B8SETQ9R696J62V` (`admitted`, created 12:14:58.25) — not the rejected row, which the first pass returned
   forever. The key row now reads `a2d3b-1791634408 -> 01M4JVSRQV3B8SETQ9R696J62V`, and the task ran to `succeeded`
   with `result {"echo":{"text":"D3R retry"}}`.

A first attempt of this sequence (`d3.sh`, key `a2d3-1791634092`) mis-fired — its capacity probe returned nothing, so no
fillers were created and the first POST was admitted (`01M4JVDCQRK4YWE5H279DCTWQX`, `succeeded`); its replay with the
same key returned that same task, which is correct idempotency but not the 429 path. The run above is the real test.

### D4 — adoption of a `canceling` task after killing the owner — PASS (fixed, both halves)

Disposable install `2b0a88ba` scaled to 2 server replicas. Two drills:

**(1) cooperative agent (the CI `main` echo build, which now interrupts its handler on `tasks/cancel`, commit `a8eb9a6`):**
`echo.say sleepMs 180000` → `01M4JYFT2P29KSMP4Q6NHQAZH6`, running 13:02:13.37, `:cancel` 13:02:13.377 → `canceling`
13:02:13.445 → `canceled` 13:02:13.498 (53 ms: the agent acknowledges the cancel, so no grace is needed). 6 events,
single terminal, 6 outbox rows.

**(2) non-cooperative agent (`a-old-echo`, image digest `fcc30586…` — the same build as prod's echo, which ignores
`tasks/cancel`):** `a-old-echo.say sleepMs 300000` → `01M4JYPJHWD2KZ5RQN1YAFQH80`, running 13:05:54.98 with lease
owner `…server-65cfb85c57-m9tb5-1`; `:cancel` at 13:05:55.05 → `canceling` 13:05:55.13; the lease stayed with the owner
and kept being renewed (`lease_expires_at 13:06:25.14` at db_now 13:05:58.59). The owner pod `m9tb5` was force-killed
at 13:05:58.60 (`kubectl delete pod --grace-period=0 --force`). The surviving replica `bnnvp` logged
`adopted task … state Canceling lease_owner Some("…m9tb5-1")` at 13:06:25.86 (the moment the dead owner's lease expired)
and **waited out only the rest of the grace**: `canceled/canceled` at **13:06:55.10 = cancel + 60.0 s**, not at adoption —
the first pass's adopter ended such a task ~0.4 s after adopting. Exactly 6 events (one terminal `canceled`), 6 outbox
rows, task pod deleted, and only the adopter logged `supervision ended … Some(Canceled)`; the killed owner's replacement
pod logged nothing about the task (no second settle, no `ended under its supervisor`).

### D8 — ResourceQuota rejection is a capacity error, retried until the deadline — PASS (fixed)

Disposable install `2b0a88ba`; a ResourceQuota `a-e2e-block` (`hard: {pods: "0"}`) in the `e2e2b0a8-tasks` namespace
rejects every task pod (`exceeded quota: a-e2e-block, requested: pods=1 … limited: pods=0`).

**a) block, then lift it:** `echo.say {"text":"D8R blocked"},"deadline":"4m"` → task `01M4JYHG5N7ZW64EDY71SK5R7W`
(created 13:02:53.06) did **not** fail `start`: it moved to `starting` at 13:02:53.23 with the reason on the state event —
`"no capacity for the task: pods \"task-…\" is forbidden: exceeded quota: a-e2e-block, requested: pods=1, used: pods=0,
limited: pods=0"` — and the server logged `no capacity for the task; retrying the launch until its deadline` (13:02:53.23).
After the quota was deleted at 13:03:56, the next backoff retry started the pod: `running` 13:04:22.45 → `succeeded`
13:04:22.46, well inside the deadline (13:06:53). One `starting` event naming why, single terminal. (The first pass failed
the task `start` immediately.)

**b) block past the deadline:** `echo.say {"text":"D8Rb blocked"},"deadline":"40s"` → task `01M4JYMZ3H38PTENYQ5RQDEAP1`:
`admitted` 13:04:46.68 → `starting` 13:04:47.01 (same quota message) → retried with backoff → `failed/start` at
13:05:26.79 (= the deadline) with `failureMessage: "no capacity for the task: pods \"task-…\" is forbidden: exceeded
quota: a-e2e-block, requested: pods=1, used: pods=0, limited: pods=0"` — the capacity error is the failure message,
served by the API.

Install-harness note: the e2e script's own first probe failed once because the `fake-litellm` pod happened to restart at
12:48:13 (`minting grants failed: model gateway request failed: error sending request for url
(http://fake-litellm.…:4000/key/generate)` → `failed/start` with exactly that message, task `01M4JXPNMV7SEH1SFV12HSGD3X`);
after the pod came back, every task in this section minted its grants fine. The failure message on the `start` path is
correct behavior; the restart was a transient.

### New defects

| # | Severity | Title |
|---|---|---|
| N1 | minor | An agent event over the 64 KiB cap fails the task `limits` with no `failureMessage`; the detail stays in the server log |

### Cleanup (re-run)

- Agents `a-deadline`, `a-unknownop`, `a-quota-echo` and Project `a-quota` deleted from `org-qa` (no `a-*` objects
  remain); all re-run tasks are terminal (0 rows in an active state for my agents/project), no task pods of mine remain
  in `qa-tasks`, and the shared `echo` agent was left as found.
- Disposable install `2b0a88ba`: namespaces `daimyo-e2e-2b0a88ba`, `org-e2e2b0a8`, `e2e2b0a8-tasks` and Org `e2e2b0a8`
  deleted, ClusterRole/ClusterRoleBinding `daimyo-e2e-2b0a88ba-server` deleted, GitLab deploy token 72 deleted; the
  ResourceQuota `a-e2e-block` died with its namespace; the shared CRDs were not touched. Deploy tokens 66/68 from the
  two aborted installs (see the blockers note) were also deleted; tokens 73–75 belong to other testers.
- The Mac-side port-forward (28491) and the registry watcher were stopped.

---

## Stabilization re-test 2026-10-10 (280b110)

Tester: StabAK. Prod server `daimyo-server@sha256:ad56e4ae…` (`280b110`, which contains `a158a62`), org `qa`,
principal `user:service-account-daimyo-smoke`. The only area-A item still pending re-verification was N1 (A12's
event-count cap stays BLOCKED: `Caps` is still hard-coded, unchanged since the re-run).

### N1 — event over the 64 KiB cap now carries a failure message — PASS (fixed)

`echo.say` with `text` = 70 KiB of `E` (request body 71 715 B), key `staba-n1-280b110` → task
`01M4KC8M19TKE4QZ8GPSC3VSME`: admitted 17:02:42.10 → **`failed` / `limits`** at 17:02:58.08 with
`failureMessage: "agent event 1 is 71705 bytes, over the 65536 byte limit"` and `result: null`.

On `e7be2e6` the same request (`01M4JSWB6XRT9S0ZDNYDCR67EH`) failed `limits` with `failureMessage: null` and the
detail only in the server log. `a158a62` puts the byte counts in the task API (and the oversized event is still not
stored: the task ended 16 s after admission, the same shape as the re-run's 4 stored events).

### Cleanup

No new objects: the shared `echo` agent in `org-qa` was used as found and left as found. Both tasks of this re-test
(`01M4KC8M…` and the past-expiry spot check `01M4KC9Y…`, recorded in the K file) are terminal.
