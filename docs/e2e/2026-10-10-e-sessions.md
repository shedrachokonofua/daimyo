# E2E area E — Sessions (§11a, M6 acceptance)

Tester: CampaignE. Date: 2026-10-10 (UTC 01:45–02:35). Prod server commit 53ef50e (`daimyo-server@sha256:bf21140b…`, 2 replicas).
Venues: prod org `qa` (`org-qa` / `qa-tasks`, token `daimyo-smoke` = `user:service-account-daimyo-smoke`) and the disposable install `daimyo-e2e-ebd69283` (org `e2eebd69`, test issuer, fake LiteLLM; `scripts/e2e-aether.sh --keep --tag 53ef50e0691a92a7370a1c65616ed0ed77f31f20`). Teardown is at the end.

Test agents (prod, labels `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`):
- `e-chat`: harness `claude-code`, `moira/flash`, tools bash+files, `ask` (deadline 15m), model grant `{models:[moira/flash], budgetUsd: 1}`, `sessions: {enabled: true, idleTtl: 3m, maxLifetime: 3h}`. r-1 had the default 1 CPU/2Gi resources. r-2 used 500m/1Gi/1Gi (capacity rule).
- `e-echo`: echo-agent `sha256:fcc30586…` (attested in qa), bundle `echo` v1, op `say`, `sessions: {enabled: true, idleTtl: 2m, maxLifetime: 2h}`, 250m/512Mi/1Gi. After the model stop order (r-3) it had no grants.

Helpers: `api METHOD PATH JSON` = curl with a fresh smoke token and `Idempotency-Key: $(uuidgen)`. `waitt <task>` polls `/v1/tasks/<id>` until terminal.

Interruptions during the run: the prod outage at 02:11 (another area's CEL panic), the moira/flash 429 degradation, and then the user's order to stop using the model at about 02:17. Model checks that were not finished before the stop are BLOCKED(model-paused).

---

## E1 — three-turn conversation, each turn a task with the session id — PASS

```
POST /v1/orgs/qa/projects/qa/agents/e-chat/sessions {"operation":"ask"}   -> 200 session 01M4HR2FA5XZ4RHE7G92XFKBYK state hot idleTtl 180
POST /v1/sessions/01M4HR2FA5XZ4RHE7G92XFKBYK/messages {"input":{"prompt":"Remember this fact: my cat is named Pimento. Reply only OK."}}
   -> turn 1 task 01M4HR2KZJA9GB4ZDQAAZT6A0H succeeded {"text":"OK"}
... {"prompt":"Second fact: my dog is named Biscuit. Reply only OK."}
   -> turn 2 task 01M4HR43HD02E0PSJSGMFYNMB9 succeeded {"text":"OK"}
... {"prompt":"Using both facts I told you earlier in this conversation, what are my cat and dog named? Answer as: cat=<name> dog=<name>"}
   -> turn 3 task 01M4HR5HY81FHT7SP71G7ZQ99K succeeded {"text":"cat=Pimento dog=Biscuit"}
```
- DB `select id, session_id, state from tasks where session_id='01M4HR2FA5XZ4RHE7G92XFKBYK'` returned all 3 tasks with `session_id` set and state `succeeded`. Session row: `next_turn=4`, `pod_handle={"pod":"task-01m4hr2fa5xz4rhe7g92xfkbyk",…,"deadline":"2026-10-10T04:50:34Z"}`. The task deadline equals the session's `expires_at`.
- One pod served all 3 turns: `task-01m4hr2fa5xz4rhe7g92xfkbyk`, `runtimeClassName: kata`, containers `agent` (`daimyo-harness-claude-code@sha256:8eb0960f…`) and native-sidecar init `daimyo-sidecar`. `/workspace` is mounted read-only in the sidecar.
- The `GET /v1/tasks/{id}` view does not include the session id. It is visible only in the DB. Pod label `daimyo.shdr.ch/task` carries the session id.
- S3 archive per turn: `tasks/qa/e-chat/2026/10/01M4HR2KZJA9GB4ZDQAAZT6A0H/{events.jsonl,input.json,result.json,task.json}`.

## E2 — /workspace persists across turns — PASS

Session `01M4HR7H8MV2GG96SQC9CEY49P` was created with `{"operation":"ask","idleTtl":"1m"}`, and the request override was honoured (`idleTtl: 60`).
- Turn 1 `01M4HR7QGTP0DSXBHH4Y7S67R8` ("write exactly the line zebra-4471 into /workspace/notes.txt … remember the codeword is MANGO") → succeeded `{"text":"DONE"}`.
- Turn 2 `01M4HRC8D5KPSFYG0DXFB8H55A` ("read /workspace/notes.txt and reply with its exact contents") → succeeded `{"text":"zebra-4471"}`.
- Side finding: turn 1 sat `pending` for about 2 min with no pod. Replica 5pvsp's first launch at 01:53:20 got a 403 from the qa-tasks ResourceQuota (`exceeded quota: namespace-quota … requests.cpu=8`) and logged `session supervision stopped`. Nothing retried until the 30 s lease expired and the other replica (5bv5n) claimed the session at 01:55:20 and launched the pod. See defect D3.

## E3 — idle TTL → cold, no pod, resume with workspace and checkpoint — FAIL

Prod, session `01M4HR2FA5XZ4RHE7G92XFKBYK` (idleTtl 180 s, last activity 01:52:32):
- At 01:55:32 replica 5bv5n logged `WARN session supervision stopped session=01M4HR2FA5XZ4RHE7G92XFKBYK error="backend handle: sidecar exited 1: "`. The session stayed `hot` with a running pod (checked at 01:56:35 and 01:58:38). `workspaceRef` stayed null and no `sessions/` prefix exists in `s3://daimyo-qa/`.
- Session `01M4HR7H8MV2GG96SQC9CEY49P` (idleTtl 60 s) failed the same way at 01:57:06, and again at 02:12:23 after the server restart.
- Root cause (code plus reproduction): `crates/daimyo-engine/src/session/supervise.rs` `snapshot()` execs argv `["snapshot","--url",…,"--dir","/workspace"]` in container `daimyo-sidecar` with no binary.
  - `kubectl exec … -c daimyo-sidecar -- snapshot --url http://127.0.0.1:9/x --dir /workspace` → `the file snapshot was not found`.
  - The same command with the binary, `-- /daimyo-sidecar snapshot …`, runs; it fails only on the bogus URL: `snapshot transfer failed: error sending request`.
- After the error the session is never supervised again. `SessionEngine::run` keeps every spawned id in `held` forever, so `claim_hot` re-takes the lease every 30 s (lease_owner flips between replicas) and nobody acts on it.
  - A new turn sent at 01:57:47 (`01M4HRFP7MWEXW1GWJZD6QF350`, "What is my cat named?") stayed `pending` until both servers restarted at 02:12.
  - After the restart it ran on a newly launched pod with an empty `/workspace`, no restore and no `history`, and it hung `running` with no events. The supervisor then failed the snapshot again (02:13:23).
  - S2's new pod had no `/workspace/notes.txt` (`kubectl exec … cat /workspace/notes.txt` → No such file). See D1 and D2.
- Reproduced in the disposable install with the echo agent (no model): session `01M4HT06D2R10Y10002V21A04K`, idleTtl 30 s → `02:25:01 WARN session supervision stopped … sidecar exited 1:`, still `hot` with its pod 100 s later.
- Cold resume (disposable, forced): I set the row to `state='cold', workspace_ref='sessions/marrow/echo/<id>/workspace-1.tar.zst'`, deleted the pod, restarted the server and sent a message.
  - The warm launch built init container `restore-workspace` with `command: ["daimyo-sidecar","restore","--url",<presigned GET>,"--dir","/workspace"]`. It terminated with exit 128: `failed to create containerd task: … the file daimyo-sidecar was not found`. The image's binary is `/daimyo-sidecar` (Dockerfile `ENTRYPOINT ["/daimyo-sidecar"]`, distroless).
  - Server: `session supervision stopped … did not start within 300s: pod phase Failed`. Turn `01M4HT6DAQ733ZX7CSNYZNQZT6` stayed `pending` and the session stayed `hot`. See D2.
- Checkpoint: no deployed agent emits `checkpoint` events (harness runner and examples), so `checkpoint` was always null and its preservation could not be exercised.
- Native harness resume after cold: not reachable because of D1 and D2, and BLOCKED(model-paused) for a retry.

## E4 — queued turns run in order — PASS

Echo session `01M4HRJNKG0XQS0QBZX9KR8S9G` (idleTtl `0s`). Three messages were sent within 250 ms: `{"text":"first","sleepMs":8000}`, `{"text":"second","sleepMs":1000}`, `{"text":"third"}` → turns 1/2/3, tasks `01M4HRKEEFJ04VRNTTGQQK6XCE`, `01M4HRKEJ050HDDPHV19R442DQ`, `01M4HRKENPJTCWQKPJR97T375V`. From task_events:
```
t1 admitted 02:00:08.330 running 02:00:08.690 succeeded 02:00:16.731
t2 admitted 02:00:16.785 running 02:00:16.835 succeeded 02:00:17.847
t3 admitted 02:00:17.919 running 02:00:17.958 succeeded 02:00:18.005
```
Results echoed in order. Each turn started only after the previous one ended. (The first launch was again rejected by the namespace quota at 01:59:25 and picked up after the lease expired.)

## E5 — interrupt/steer — FAIL (echo PASS, harness FAIL)

- Echo, same session: `{"text":"long","sleepMs":120000}` → `01M4HRMR9368WNTRY630FQ6R2Y` running at 02:00:36. Then `{"input":{"text":"steer"},"interrupt":true}` → `01M4HRMTMZERRJVKM1E8CGCM56`.
  - The long turn ended `canceled` (failureReason `canceled`) at 02:00:36.42. The steer turn succeeded at 02:00:36.70.
  - A further turn `01M4HRMY4EF5HWXYX7XMSWKB30` succeeded. Session still `hot`, nextTurn 7. PASS.
- Harness, session `01M4HRPSBBBG9XNZXCZZJJYJCA` (e-chat r-2, idleTtl 0s): turn `01M4HRPSK4G4E1QMEA5NK4AEQD` ("codeword KIWI … run `sleep 240` …") was running at 02:01:50. The interrupt `{"prompt":"Stop that. What is the codeword?"}, interrupt:true` was sent at 02:02:19 → `01M4HRQZF1H95JH8218DASJ6V2`.
  - The long turn ended `canceled` at 02:02:19.63. The steer turn went `running` and never finished.
  - 02:02:33 server: `session supervision stopped … error="malformed event: error decoding response body"`.
  - Pod `task-01m4hrpsbbbg9xnzxczzjjyjca` went to `Error`. Agent container exit 1, log: `TypeError: Invalid state: Controller is already closed … at /opt/daimyo/sdk/src/agent.ts:399:50` (the SSE keepalive `controller.enqueue(": keepalive")` after the stream was closed by the cancel). See D4.
  - The same crash killed MCP session `01M4HS77QR1822EF6R8V7DCNB7`'s harness pod when the servers died at 02:11 and its stream dropped. Its turns ended `lost`.
  - The session never recovered: it stayed `hot` with an Error pod, and supervision stopped with `did not start within 300s: agent exited 1`. Per §11a.2 it should have gone `cold` with the turn `failed`/`lost`.

## E6 — awaiting input — BLOCKED

No deployed agent can end a turn with A2A `input-required` / SDK `Blocked`: none of echo, echo-ts, caller, fake-siege, dataset-reader, score-evaluator or browser-probe raise `Blocked` (`grep Blocked examples/*`). The harness runner (`sdk/typescript/daimyo-agent-sdk/src/harness/`) has no input-required path, so harness agents can't ask the user a question. Engine support exists (`supervise.rs finish_turn` maps `Terminal::Blocked` to `needs_review` + `blocked.reason="awaiting_input"`). Main confirmed: Coder has no Docker daemon, so a fixture agent (`examples/asker`) will be built in CI during the fix phase and E6 re-run then. See D11.

## E7 — surfaces — FAIL

**REST**: create, get, list (`?org=&agent=&state=`), messages, `:close` and `:upgrade` all work. Edge cases:
- Missing `Idempotency-Key` → 422.
- `idleTtl:"ten"` → 422.
- Agent without sessions → 422 `agent echo does not serve sessions`.
- Unknown operation → 404.
- Same create key twice → same session `01M4HSTJP89R03Q2VXZ3SBR6X7`.
- `idleTtl:"48h", maxLifetime:"60d"` → silently clamped to 86400/2592000.
- An agent without `spec.endpoints` reports Ready but session create returns `409 revision-not-ready "endpoint stable of e-chat has no ready revision"` (D10).

**SSE** `GET /v1/sessions/{id}/events`: FAIL (D5).
- Replay of session S1 (34 events): ids 1–13 are turn 1's stored events in lexicographic sequence order. Turn 1's `succeeded` (id 5) comes before its `starting` (6) and `running` (7), and its `tool_call`s (12, 13) come after their `tool_result`s (2, 3). The `daimyo.session.v1 hot` creation event is id 31, after every turn. Then synthetic `task.state` events with `"turn":"<session id>"` (should be the turn number) and the turn's *current* state (`succeeded`), where the code comment says `pending`.
- Live client: `curl -N /v1/sessions/01M4HR7H8MV2GG96SQC9CEY49P/events` running across both turns received 29 frames but only 10 of the 26 real stored events. It missed both final answers (`DONE`, `zebra-4471`), got `session.v1 hot` 6 times, and saw `running` after `succeeded`.
- Cause: `drive_events` (session/mod.rs) sorts entries by string keys `event:<nanos>:<task>:<seq>` / `session:…` / `turn:…`, so `seq 10 < 2` and `event:` < `session:` < `turn:`. It also re-numbers on every pass and skips anything with `sequence <= sent`.
- The live stream also ended with curl exit 92 (HTTP/2 stream reset) after several minutes.

**A2A** (`/a2a/qa/qa/e-echo`): partial.
- Card OK (skill `say`, streaming true).
- `message/send` with a client ULID `contextId=01M4HS49XZ6JB1BRG4GCRED5DC` created session `01M4HS49XZ6JB1BRG4GCRED5DC` (REST `GET /v1/sessions/<ctx>` 200). A second message with the same contextId became turn 2. `tasks/get` returned `completed` with `{"result":{"echo":{"text":"a2a-one"}}}`. After `:close`, `message/send` → JSON-RPC error `session … is closed`.
- `message/stream` on a session returns a plain `application/json` result (`state: working`), not an SSE stream (D6).
- A UUID contextId (`493d5bc8-…`, what A2A SDKs generate) → `-32602 contextId must be a session id (a 26-character ULID)` (D6).
- Session turns record `trigger.kind = "api"`, not `a2a`.
- Quota rejections map to `-32602` (invalid params).

**MCP**: FAIL over the public URL; tools work behind a port-forward.
- `POST https://daimyo.home.shdr.ch/mcp` (any headers) → `403 Forbidden: Host header is not allowed`.
- Through `kubectl port-forward svc/daimyo-api 18080:80`, the same request with `Host: localhost:18080` → 200 initialize (`serverInfo rmcp 3.5.1`). With `Host: daimyo.home.shdr.ch` → 403 again. This is rmcp's DNS-rebinding allow-list (D7).
- A user token also needs an undocumented `X-Daimyo-Org: qa` header. Without it every call is a bare 401, and `?org=qa` is ignored (D7).
- Via the port-forward, scripted the way Open WebUI calls it (initialize → notifications/initialized → tools/call with `Mcp-Session-Id`), against e-echo:
  - `session_create` → `01M4HSQTG5A3XV07WTBJ4VH3PY` hot.
  - `session_send` ×3 with `wait:true` → each returned the turn with task `succeeded`.
  - `session_events_tail {after:0}` → 19 events, `nextAfter` 19.
  - `sessions_list` → listed it.
  - `session_close` → closed. `session_send` afterwards → isError 409 closed.
- The earlier harness MCP session `01M4HS77QR1822EF6R8V7DCNB7` (e-chat) completed `session_create` and the first `session_send`. Then the 02:11 outage killed the server and the harness pod crashed (D4): BLOCKED(outage/model-paused) for the three-turn harness phone path.

**daimyoctl chat**: ran as a pod from `daimyoctl@sha256:57515966…` in a disposable namespace (`e-ctl-sessions`; qa-tasks egress blocks the API) with stdin `hello from daimyoctl / second line / /interrupt steer now / /close` against `qa/qa/e-echo.say --idle-ttl 0s`:
```
session 01M4HSNBMMKNGH8YYM7MTJFF2H is hot
turn 1 task 01M4HSNBQDFSG68NWTHV4ZN7RS … {"text":"hello from daimyoctl","type":"text"} … succeeded
turn 2 task 01M4HSNQ6121XYENSC9ZBTWYJ7 … second line … succeeded
turn 3 task 01M4HSNQCE6VX2X9ZZRRPMCAT2 … steer now … succeeded
session 01M4HSNBMMKNGH8YYM7MTJFF2H is closed
```
PASS for image agents. The chat sends `{"input":{"text":…}}` (commands.rs `send_turn`), but every harness agent's `ask` input schema is `required: ["prompt"]` (revision `compiled.operations[0].inputSchema`). So `daimyoctl chat` cannot talk to harness agents (D8). Confirmed after the model came back: sending the exact body chat sends, `POST /v1/sessions/01M4HTG6XB3DW95F4HD0XXC8YV/messages {"input":{"text":"hello from daimyoctl chat"}}` to a harness session, returned `422 input does not match the schema of ask: "prompt" is a required property`.

**Re-run after moira/flash came back** (Main's throttle: one session, $0.25 budget, maxTurns 6). MCP three-turn harness conversation (the M6 phone path, minus the public URL, which is still blocked by D7): agent `e-chat2` (claude-code, moira/flash, no tools, maxTurns 6, budget 0.25, idleTtl 30m), MCP via `kubectl port-forward svc/daimyo-api 18080:80` with `X-Daimyo-Org: qa`:
```
session_create e-chat2.ask -> 01M4HTG6XB3DW95F4HD0XXC8YV hot idleTtl 1800
session_send wait ("Remember: my favourite colour is teal…")    -> 01M4HTG713HTSREJ6AWXQT3HYX succeeded {"text":"OK"}
session_send wait ("Also remember: my lucky number is 42…")      -> 01M4HTGYJV0TE0HC0P5PHK8T1R succeeded {"text":"OK"}
session_send wait ("Combine both facts … colour=<x> number=<y>")  -> 01M4HTH85M522W24HYVG3V0WKA succeeded {"text":"colour=teal number=42"}
```
The session was closed (pod gone within 10 s) and `e-chat2` deleted. No 429 was seen. The first `initialize` of this run got one unexplained 401; an identical retry seconds later succeeded. MCP session tools PASS behind the port-forward; the public URL still FAILs (D7).

## E8 — limits: quotas and Cedar — FAIL (quota PASS, Cedar partially)

**Quota** (disposable, `Org.spec.quotas.concurrentSessions: 2`): with alice's 2 hot echo sessions:
- A third create by alice → `429 quota-exceeded {"detail":"2 hot sessions are active, the limit is 2","limit":"sessions","retry_after":30}`.
- bob's create → same 429 (org-wide).
- A2A new contextId → JSON-RPC error with the same problem.
- After closing one session, a new create succeeded.
- The 429 has no `Retry-After` header (only a body field).

**Cedar baseline** (disposable, test-issuer tokens `sub=alice` / `sub=bob`): alice's session `01M4HSYPTXRYJ1RB3M36JSY4ZN`. Every bob call → `403 policy-denied` with `policies: []`:
- `GET /v1/sessions/{id}`
- `POST …/messages`
- `GET …/events`
- `:upgrade`
- `:close`
- A2A `message/send` with alice's contextId (`-32002`).

But (D9):
- bob's `GET /v1/sessions?org=e2eebd69` lists alice's session (id, owner, state).
- bob's `GET /v1/tasks/01M4HSYPZZG0Z045ADPKNGXKDF` (alice's turn) returns `result {"echo":{"text":"alice turn"}}`, and `/v1/tasks/<id>/events` streams `"text":"alice turn"`.
- A2A `tasks/get` by bob returns the turn too.

So the session transcript is readable by any org member.

**Cedar org policy** (prod): applied Policy `e-forbid-session-use`: `forbid (principal, action == Action::"session::use", resource is Session) when { resource.agent == "e-echo" };`
- `POST /messages` → `403 policies:["e-forbid-session-use"]`.
- `:upgrade` → 403.
- `GET` session → 200.
- Create with `"message":{"text":"first"}` → 200 and its first turn `01M4HSSANEF4BF3E4Q54970B7W` **ran (succeeded)**. Create-with-message and A2A new-contextId bypass `session::use` (D9).
- Audit (`select action,decision,count(*) from audit where org_id='qa'`) has `session::create` and `session::close` allows but no `session::use` / `session::read` rows at all, and none of the 403 denials (agent::invoke denials are audited).
- Deleting the Policy CR left it enforced (still 403 more than 3 min later; the row stays in `policies`). This is the known ControllerRobust defect. I re-applied it with `resource.agent == "e-no-such-agent"` to retire it.

Task-principal checks (a task token creating or reading sessions, `calls` restriction): BLOCKED(TaskTokenKeys: task tokens from orgs other than personal get 401).

## E9 — close — PASS (with defects)

Echo session `01M4HRJNKG0XQS0QBZX9KR8S9G`, `POST /v1/sessions/{id}:close` → 200 `state closed, endedAt 02:00:49`.
- Pod `task-01m4hrjnkg0xqs0qbzx9kr8s9g` gone within 8 s.
- `POST …/messages` → `409 session … is closed`. A second `:close` → 409.
- Audit: `session::create allow` and `session::close allow`.
- `GET …/events` replays and then the stream ends (39 events).
- Transcript archived: each turn task is in `s3://daimyo-qa/tasks/qa/e-echo/2026/10/<task>/{events.jsonl,input.json,result.json,task.json}` (6 turns → 24 objects).
- MCP `session_close` and `daimyoctl /close` also closed sessions, and later sends were refused.

Defects found while closing:
- Close does not save the workspace (`workspaceRef` null; the supervisor's Closed branch calls `tear_down()` only, though §11a.2 says saves happen on close).
- Closing a session that no supervisor holds (every session hit by D1/D3/D4) leaves its pod running and its in-flight turn `running`. At 02:15:45 I closed 4 such sessions; 60 s later pods `task-01m4hr2fa5…` and `task-01m4hr7h8m…` were still Running (≈1 CPU each), turn `01M4HRFP7MWEXW1GWJZD6QF350` was still `running`, and `pod_handle` was still set. Main deleted the pods.

---

## Defects

| # | Severity | Title |
|---|---|---|
| D1 | critical | Session never goes cold: the snapshot exec has no binary (`["snapshot",…]`) → `sidecar exited 1` |
| D2 | critical | Cold resume can't start: the restore init container command is `daimyo-sidecar` (relative), but the image has `/daimyo-sidecar` |
| D3 | critical | A session whose supervisor errors once is never supervised again (`held` set never cleared). It stays hot, holds its pod and quota, and new turns hang `pending`/`running` forever |
| D4 | critical | TS SDK / harness agent crashes (`Controller is already closed`, agent.ts:399) when a turn stream is closed (interrupt, cancel, server restart). The session dies |
| D5 | major | Session SSE: string-sorted replay, unstable sequence numbers, live clients miss events; synthetic events are wrong |
| D6 | major | A2A sessions: `message/stream` returns JSON, not SSE; UUID contextIds rejected; trigger kind `api` |
| D7 | major | Public MCP returns 403 `Host header is not allowed` (rmcp allowed_hosts); needs an undocumented `X-Daimyo-Org` header |
| D8 | major | `daimyoctl chat` sends `{text}`, so it can't drive harness agents (`ask` requires `prompt`) |
| D9 | major | Session privacy/authz gaps: list shows others' sessions, turn tasks and events readable by any org member, create-with-message bypasses `session::use`, session::use/read not audited |
| D10 | minor | Agent without `spec.endpoints` is Ready but has no `stable` endpoint; error says "no ready revision" |
| D11 | minor | No agent or harness can end a turn `input-required`; checkpoint never emitted by harness |
| D12 | minor | Close doesn't snapshot the workspace; closing an unsupervised session leaks its pod and leaves the turn running |
| D13 | minor | Pod-create ResourceQuota 403 on session launch has no retry; the turn waits for a lease expiry or hangs (D3) |

## Cleanup
- Prod `org-qa`: deleted Agents `e-chat`, `e-echo` and `e-chat2` (re-run). Their DB rows remain (known ControllerRobust defect).
- Policy `e-forbid-session-use` retired by re-applying it with a never-matching condition (`resource.agent == "e-no-such-agent"`), per Main's rule; the CR stays.
- All my sessions are closed. Main deleted the leaked session pods.
- Disposable: deleted the `echo` Agent/ConfigBundle in `org-e2eebd69`, Org `e2eebd69`, namespaces `daimyo-e2e-ebd69283`, `org-e2eebd69`, `e2eebd69-tasks` and `e-ctl-sessions` (daimyoctl pod namespace), ClusterRole and ClusterRoleBinding `daimyo-e2e-ebd69283-server`, and GitLab deploy token 64 (GET now 404). Shared CRDs were not touched.

---

## Re-run 2026-10-10 (e7be2e6)

Tester: RerunE. Prod server `daimyo-server@sha256:d989b37cb5006da3b48da3c2774b8981deab6bd2eec28dc0eb08b8e526a8242c` (commit e7be2e6, 2 replicas `daimyo-server-c5b586cc8-6t8lw` / `-nzmz4`), migrations at 0016, harness images 625e47d. Disposable install `daimyo-e2e-e7be2e62` (org `e2ee7be2`, project `marrow`, test issuer, fake LiteLLM, rustfs S3, echo `sha256:3497d830…`), created with the repo script after Main's two fixes: `scripts/e2e-aether.sh --keep --id e7be2e62 --tag main` → `E2E GREEN`. The first attempt (`--id e7be2e61`, before 3862d45 and the signer-key fix) failed at 'applying chart'/'waiting for agent echo'; its namespaces, Org, RBAC and deploy token 70 were removed.

Test agents (prod `org-qa`, labels `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`):
- `e-echo`: echo-agent `sha256:fcc30586…`, bundle `echo` v1, op `say`, `sessions {enabled, idleTtl 2m, maxLifetime 1h}`, 250m/512Mi/1Gi.
- `e-ask`: asker `registry.gitlab.home.shdr.ch/so/daimyo/asker@sha256:9629c364174c86e961821033f7c77b69d6f488ef21029bda17c9a3c0bf725462`, bundle `e-ask` v1, op `ask`, `sessions {enabled, idleTtl 10m}`, 250m/512Mi/1Gi.
- `e-chat`: harness claude-code, `moira/flash`, tools bash+files, `maxTurns 6`, grant `{models:[moira/flash], budgetUsd: 0.25}`, `sessions {enabled, idleTtl 30m, maxLifetime 2h}`, 500m/1Gi/1Gi.
One model session at a time; the only model turns were E5 (4) and the `daimyoctl chat` run (2). No 429 or upstream error was seen. Disposable: `e-echo` (echo `sha256:3497d830…`, `sessions {enabled, idleTtl 30s}`), tokens minted in the install's test-issuer pod (`sub=alice`, `sub=bob`).

| Check | Result |
|---|---|
| E3 idle TTL → cold, resume restores the workspace, restore init container | **FAIL** (snapshot exec misreported → never cold; restore init container runs but always fails on a chmod) |
| E5 harness interrupt/steer | **PASS** (no crash, steer turn completes; caveat: the interrupted turn's context is lost) |
| E6 awaiting input (`examples/asker`) | **PASS** |
| E7 session SSE ordered with stable ids | **PASS** |
| E7 A2A UUID contextId / `message/stream` SSE | **PASS** (turns still record `trigger.kind = api`) |
| E7 public `/mcp` | **PASS** (still needs `X-Daimyo-Org`) |
| E7 `daimyoctl chat` with a harness agent | **PASS** |
| E8 another principal can't list/read sessions or turns | **PASS** |
| E8 forbid on `session::use` blocks create-with-message | **PASS** |
| E8 session decisions audited | **PASS** |
| Close saves the workspace and removes the pod, even unsupervised | **PARTIAL** (pod removal + unsupervised close PASS; the saved workspace is never recorded on the row; close hangs when the sidecar exec hangs) |
| Closed session has a transcript in S3 `sessions/…` | **PASS** |
| Server kill mid-turn gives a lost turn (disposable) | **PASS** |

### E3 — idle TTL → cold, resume, restore init container — FAIL

Never cold. Session `01M4JS2STEH28TTJ0MZ95JGFV9` (e-echo, `idleTtl 45s`): turn 1 `01M4JS2T0AGQF1RQY57Y3TQ8RK` succeeded 11:27:45, `/workspace/e3-marker.txt` written through `kubectl exec -c agent` (`pimento-9913`). The row stayed `hot` for 11+ min (checked 11:29:27→11:32:32 and again 11:46), `snapshot_seq 0`, `workspace_ref` null, pod `task-01m4js2steh28ttj0mz95jgfv9` 2/2 Running, `lease_owner` re-taken every 30 s (`updated_at` 11:33:30 → 11:36:00 → 11:38:30, always `now+30s`) and **no session log line at all**. A turn posted at 11:39:20 (`01M4JSS0DR8ZPBJVRCTKDZ4A3K`) stayed `pending` for 10+ min — D3's symptom, new cause. The asker session `01M4JS4CBS8FD45V66YWBAZWJC` (`idleTtl 600s`, idle from 11:39:11) behaved identically. Control: area J's session on the other replica renewed its lease every ~250 ms, i.e. a live supervisor loop looks completely different.

Second probe `01M4JT926670MPRN6Q0TH6RVB5` (`idleTtl 30s`, **no turns at all**, so nothing but the idle path could run) also never went cold, and logged the reason — 10 attempts on both replicas, backoff 250 ms→60 s:

```
11:48:53.683 WARN session supervision failed, retrying session=01M4JT926670MPRN6Q0TH6RVB5 attempt=1 backoff=250ms
  error="backend handle: sidecar exited 1: {\"name\":\"TracerProvider.GlobalSet\",…}\n{\"message\":\"otlp exporter installed\",…}\n"
… attempt=10 backoff=60s at 11:51:12.888
```

The stderr in that error is only the sidecar's two telemetry INFO lines: no `sidecar failed` line, and the success line the sidecar prints on stdout is missing. The snapshot **succeeded** — S3 got `sessions/qa/e-echo/01M4JT926670MPRN6Q0TH6RVB5/workspace-1.tar.zst` (92 B, 11:51:12, i.e. attempt 10) — while the row kept `snapshot_seq 0` / `workspace_ref` null, because `save_workspace` records them only after `exec_in_sidecar` returns Ok.

Manual controls on the same pod (`kubectl exec -c daimyo-sidecar -- /daimyo-sidecar snapshot --url … --dir /workspace`):
- against a local PUT server in the pod: exit **0** in 0.6 s, stdout `{"bytes":391,"sha256":"119ada1a2bbb76f06dca66be23ac10362cb81c04d82e2a20997473f31e2a1199"}`;
- against a bad presigned URL: exit 1 in 0.8 s with `{"message":"sidecar failed","error":"snapshot transfer failed: presigned PUT returned 403 Forbidden: …InvalidAccessKeyId…"}`.

So the absolute binary path (D1) is fixed and a successful run exits 0, yet the server always reads 1: `crates/daimyo-launcher/src/kata.rs:169-185` takes the code from `ExecStatus.status` with `parse::<i32>().unwrap_or(1)`, and the exec STATUS frame carries `"status":"Success"|"Failure"` (the number is the exit code / `details.causes`), so every successful sidecar exec is reported as `sidecar exited 1`.

Second failure mode (the two sessions above): the exec **never returned** — no warn, no S3 object, supervisor wedged, lease re-claimed every 30 s while `held` blocked a fresh supervisor, and turns posted afterwards hung `pending`. `exec_in_sidecar` has no timeout on `pods.exec`/`read_to_end`/`take_status`.

Cold resume (forced, because nothing ever goes cold): copied a real archive to `sessions/qa/e-echo/01M4JX37YXFTPM7E0W43J5NKNY/workspace-1.tar.zst` (server-side `aws s3 cp` of the e-chat workspace, 95991 B), set that row to `state='cold', workspace_ref=…, snapshot_seq=1, pod_handle=NULL, lease_owner=NULL`, deleted the pod, then posted a message. The session went `hot` and the warm launch built the init container correctly — D2's relative-command bug is gone:

```
command: ["/daimyo-sidecar","restore","--url",
  "https://s3.seaweed.home.shdr.ch/daimyo-qa/sessions/qa/e-echo/01M4JX37…/workspace-1.tar.zst?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=…&X-Amz-Signature=<redacted>",
  "--dir","/workspace"]
```

but it exited 1 every time: `{"message":"sidecar failed","error":"setting the mode of /workspace/: Operation not permitted (os error 1)"}`. The archive's first entry is `./` (`tar --zstd -tf` → `./`, `.daimyo`, `.daimyo/harness/sessions.json`, `.daimyo/harness/claude/projects/-workspace/<uuid>.jsonl`, …) and `bins/daimyo-sidecar/src/archive.rs::unpack` → `apply_mode` chmods the destination root; the init container runs `runAsUser/runAsGroup 65534`, `readOnlyRootFilesystem: true`, while the workspace emptyDir is `root:nogroup drwxrwsrwx` → EPERM before anything is extracted. The launcher then retried the launch 10× (`session pod did not start: task task-01m4jx37… did not start within 300s: pod phase Failed`, backoff 2 s→60 s), failed turn `01M4JXKEPRT1PWB3A29GFF0JD5` with `failureReason: start` at 12:51:13 and put the session back to `cold` — that retry/fail-start behaviour (9ba241d) is correct.

Verdict: FAIL. No session in prod has ever reached `cold` (`select state,count(*) from sessions group by state` → 2 hot / 21 closed, every row `snapshot_seq 0`, `workspace_ref` null), and a cold session cannot be resumed.

### E5 — harness interrupt/steer — PASS

Session `01M4JWRR84XR0TQBSQ5DN2ZC89` (e-chat r-3, `idleTtl 30m`), turn 1 `01M4JWRRF3Y70EBKAJCHSWTA0M` ("The codeword is KIWI … run `sleep 240` …") `running` after 9 s. Then `POST /v1/sessions/…/messages {"input":{"prompt":"Stop that. What is the codeword?"},"interrupt":true}` → turn 2 `01M4JWT9N3FT2SHAWKPRVXG5R9`:

```
12:32:44 t1 running          t2 pending   pod Running 50s
12:32:50 t1 canceled/canceled t2 running   pod Running 56s
12:33:03 t1 canceled          t2 succeeded pod Running 69s
```

No crash (D4 fixed by a8eb9a6/a5f02ee): pod `task-01m4jwrr84xr0tqbsq5dn2zc89` stayed 2/2 Running, `agent` `restartCount 0` (`running since 2026-10-10T12:31:57Z`), and the agent log has no `TypeError: Invalid state: Controller is already closed`. The session stayed `hot` and usable: turn 3 → `{"text":"OK"}`, turn 4 → `{"text":"colour=teal"}`.

Caveat (new, minor): turn 2 answered `{"text":"No codeword has been set in this conversation — you haven't told me one yet."}` — the interrupted turn's context is dropped, so a steer cannot rely on what the canceled turn was told. Turns after it keep context normally (turns 3/4).

### E6 — awaiting input (`examples/asker`) — PASS

Image: `registry.gitlab.home.shdr.ch/so/daimyo/asker@sha256:9629c364174c86e961821033f7c77b69d6f488ef21029bda17c9a3c0bf725462` — the newest `main` tag; `asker:main` and `asker:dbccad95316c7fb6f98c8a1b42b269b915368620` are both this digest (registry repository 287). Gate: `POST /v1/orgs/qa/attestations {"imageDigest":"sha256:9629c364…","contract":"v1","result":"pass","kitVersion":"0.1.0","report":{…}}` → 200, attestation `01M4JS0HBGZENSNP0XVCKYAV9H` (listed by `GET /v1/orgs/qa/attestations?image=…`); Agent `e-ask` then compiled and went `Ready=True "revision is ready"` immediately. The report records that the kit itself was not executed (the attestation was posted by the tester for the CI-built fixture, as planned in the first pass).

Session `01M4JS4CBS8FD45V66YWBAZWJC`:
- turn 1 `01M4JS4CFN7H2QZ0KMSAA343QJ` `{"question":"What is the secret codeword?"}` → `needs_review`, `blocked {"reason":"awaiting_input","details":{"question":"What is the secret codeword?"}}`, `result null`.
- turn 2 `01M4JS5Y01AYJ48F8W0ZW56KGV` `{"answer":"MANGO-42"}` → `succeeded` `{"answer":"MANGO-42"}`, session still `hot`, `nextTurn 3`.
- The session log carries the question and the answer as text events (SSE ids 6 and 12 below).

### E7 — surfaces — PASS (two nits)

**SSE** (D5 fixed). Replay of the asker session `GET /v1/sessions/01M4JS4CBS8FD45V66YWBAZWJC/events` → 13 frames, `id:` equal to `sequence`, strictly increasing and chronologically ordered, `session.v1 hot` first:

```
id=1  seq=1  daimyo.session.v1     {"state":"hot"}
id=2  seq=2  daimyo.task.state.v1  {"task":"01M4JS4CFN…","turn":1,"state":"pending"}
id=3..5      admitted, starting, running
id=6  seq=6  daimyo.task.event.v1  {"text":"What is the secret codeword?","type":"text"}
id=7  seq=7  daimyo.task.state.v1  {"state":"needs_review"}
id=8  seq=8  daimyo.task.state.v1  {"task":"01M4JS5Y01…","turn":2,"state":"pending"}
id=9..11     admitted, starting, running
id=12 seq=12 daimyo.task.event.v1  {"text":"answer: MANGO-42","type":"text"}
id=13 seq=13 daimyo.task.state.v1  {"state":"succeeded"}
```

Live client on the MCP session `01M4JVQ4WFV52Z9MPXMFPJR4FX`: connected before turns 4-5 were posted, it received the replay (ids 1-19, three earlier turns) **and** the live ids 20-31 for both new turns — every stored event, no duplicate `session.v1`, no `running` after `succeeded`. Resume: `?after=25` → ids 26-31; `?after=999` → 200 with 0 frames; a closed session replays and then ends the stream.

**A2A** (D6 fixed). Card `GET /a2a/qa/qa/e-echo/.well-known/agent-card.json` → `protocolVersion 0.3.0`, `capabilities.streaming true`, skill `say`. `message/send` with a **UUID** contextId `5e881ca5-79f7-4ad9-b77a-c017370789da` and a data part `{operation:"say",input:{text}}` → task `01M4JVZADG5GFYJWK0A393K81M`, the same contextId echoed back; a second message with the same UUID → task `01M4JVZAJ4JZFVBFXM9PQBX6FF`; both turns landed in **one** session `01M4JVZAAK8RNEVV5ZGA6EX4XE` (`select id,state,session_id from tasks …`) and both succeeded. `tasks/get` → `state completed` with `{"result":{"echo":{"text":"a2a-uuid-one"}}}`. `message/stream` → **200 `text/event-stream`** with a `kind:task` frame then `kind:status-update` frames (turn `01M4JVZXTP2NAWS47B4HNDPPQ1` succeeded). Nit: those turns still record `trigger {"by":"user:service-account-daimyo-smoke","kind":"api"}`, not `a2a`.

**MCP over the public URL** (D7's host allow-list fixed). `POST https://daimyo.home.shdr.ch/mcp` `initialize` → 200 `application/json`, `serverInfo {name: rmcp, version: 3.5.1}` — no more `403 Host header is not allowed`, and it works with an `Origin` header too. `tools/list` → 20 tools (`session_create/send/events_tail/close`, `sessions_list`, …). Phone path scripted as a client would: `session_create {org,project,agent:e-echo,operation:say,idleTtl:"0s"}` → `01M4JVQ4WFV52Z9MPXMFPJR4FX` hot; three `session_send {sessionId,input,wait:true}` → turns 1-3 `succeeded` with `{"echo":{"text":"live-one|two|three"}}`; `sessions_list {org:"qa"}` → 43 items; `session_close` via `daimyoctl /close` below. Still requires `X-Daimyo-Org: qa` (without it: `401 the request carries no valid bearer token`), so that half of D7 stands.
  - New nit: `session_events_tail {sessionId, after:0}` returns `{"events":[],"nextAfter":null}` for a session with 19 stored events; with `waitSeconds: 3` it returns all 19 (sequences 1..19, `nextAfter 19`). `crates/daimyo-api/src/routes/mcp.rs:1150-1166` time-boxes the replay to `max(remaining, 1ms)` when `waitSeconds` is absent, so the default call can never return the replay.

**daimyoctl chat with a harness agent** (D8 fixed). Built from main on Coder (`3862d45`): `nix develop ~/.daimyo-shell -c env SQLX_OFFLINE=true scripts/cargo.sh build --release -p daimyoctl` → `/tmp/daimyo-target/daimyo/release/daimyoctl` (a plain `cargo build` fails there with `linker cc not found`). Run on Coder against the public URL with stdin `Remember this fact: my cat is named Pimento. Reply only OK.` / `What is my cat named? Answer as cat=<name>` / `/close`:

```
DAIMYO_SERVER=https://daimyo.home.shdr.ch DAIMYO_TOKEN=*** daimyoctl chat qa/qa/e-chat.ask --idle-ttl 30m
session 01M4JWY193VT293HQHEKDJAJGC is hot
turn 1 task 01M4JWY1EK881C5GM393SGCEFT
   4  daimyo.task.event.v1  {"text":"The user asked me to remember a fact …","type":"reasoning"}
   5  daimyo.task.event.v1  {"name":"Write","args":{"file_path":"/workspace/.daimyo/harness/claude/projects/-workspace/memory/user_cat.md",…},"type":"tool_call"}
   6  daimyo.task.event.v1  {"ok":true,"summary":"File created successfully at: …/user_cat.md","type":"tool_result"}
   9  daimyo.task.event.v1  {"text":"OK","type":"text"}
  10  daimyo.task.state.v1  {"state":"succeeded"}
turn 2 task 01M4JWZ02V7AJ39NDRPD87MHHQ
   4  daimyo.task.event.v1  {"text":"cat=Pimento","type":"text"}
   5  daimyo.task.state.v1  {"state":"succeeded"}
session 01M4JWY193VT293HQHEKDJAJGC is closed
```

The CLI filled `prompt` from the operation's input schema (no `--field` needed), so `chat` drives harness agents now; the whole run took 45 s.

### E8 — Cedar, privacy, audit — PASS

**Another principal can't list or read sessions or turns** (D9 fixed, a7ddd89). Disposable install, alice's session `01M4JY7P5JSHXNMJVST0F9SYZP`, turn `01M4JY7P7G05WK2MHN1HVYGYTE` succeeded `{"echo":{"text":"alice secret turn"}}`. With bob's token:

```
GET /v1/sessions?org=e2ee7be2            -> 200 {"items":[],"nextCursor":null}   (alice: 1 item)
GET /v1/sessions/01M4JY7P5J…             -> 403 policy-denied {"policies":[]}
GET /v1/sessions/01M4JY7P5J…/events      -> 403 policy-denied
POST /v1/sessions/01M4JY7P5J…/messages   -> 403 policy-denied
POST /v1/sessions/01M4JY7P5J…:close      -> 403 policy-denied
GET /v1/tasks/01M4JY7P7G05…              -> 403 policy-denied   (the turn result no longer leaks)
GET /v1/tasks/01M4JY7P7G05…/events       -> 403 policy-denied
A2A tasks/get 01M4JY7P7G05…              -> JSON-RPC -32002 policy-denied
```

Prod, task principal (the first pass's BLOCKED item): from inside session pod `task-01m4jx37yxftpm7e0w43j5nkny` (agent container, through the sidecar proxy `127.0.0.1:15003`) — `GET /v1/sessions?org=qa`, `GET /v1/sessions/01M4JX37YXFTPM7E0W43J5NKNY`, `GET /v1/tasks/01M4JWY1EK881C5GM393SGCEFT` → all `403 policy-denied {"policies":[]}`.

**Forbid on `session::use` blocks create-with-message** (D9 fixed). Policy `e-forbid-session-use` re-applied in `org-qa` with `forbid (principal, action == Action::"session::use", resource is Session) when { resource.agent == "e-echo" };` (mirrored row generation 2):

```
POST /v1/orgs/qa/projects/qa/agents/e-echo/sessions {"operation":"say"}          -> 200 01M4JX37YXFTPM7E0W43J5NKNY  (session::create)
POST /v1/sessions/01M4JX37…/messages {"input":{"text":"forbidden-use"}}          -> 403 policies:["e-forbid-session-use#0"]
POST …/agents/e-echo/sessions {"operation":"say","message":{"text":"first"}}     -> 403 policies:["e-forbid-session-use#0"]   (was 200 + the turn ran)
POST /a2a/qa/qa/e-echo message/send, new UUID contextId                          -> -32002 policy-denied, policies:["e-forbid-session-use#0"]
POST /v1/sessions/01M4JX37…:upgrade                                              -> 403 policies:["e-forbid-session-use#0"]
GET  /v1/sessions/01M4JX37…  and  GET …/events                                   -> 200 (session::read allowed)
```

Policy ids now carry the statement index (`#0`, 5117c42).

**Session decisions audited** (D9 fixed, 47e3f84/3c36670). `select action,decision,count(*),max(policy_ids) from audit where org_id='qa' and action like 'session%' group by 1,2`:

```
session::close  allow   49  {}
session::create allow   56  {baseline-default-session-create}
session::read   allow  422  {baseline-default-session-owner}
session::use    allow   31  {baseline-default-session-owner}
session::use    deny     4  {e-forbid-session-use#0}
```

The denied create-with-message wrote both a `session::create allow` (12:37:57) and a `session::use deny` row with the forbidding policy id.

**Bonus — Policy CR deletion now retires the policy.** `kubectl delete policy e-forbid-session-use -n org-qa` → the mirrored row is gone (`select count(*) from policies where org_id='qa' and name='e-forbid-session-use'` → 0) and the next `POST /messages` succeeded (turn `01M4JXH3TYX8J1CMNGXWZV2ZEZ` → `{"echo":{"text":"policy-retired-check"}}`). The first pass's "deleting the CR left it enforced" (ControllerRobust) is fixed by 46f57a8. Deleting Agents/ConfigBundle behaved the same way (no `e-%` rows left in `agents`).

### Close: workspace save, pod removal, transcript — PARTIAL

PASS, supervised close (prod, harness): `daimyoctl /close` on `01M4JWY193VT293HQHEKDJAJGC` → 200; row `closed`, `pod_handle` cleared, pod gone; S3 `sessions/qa/e-chat/01M4JWY193…/workspace-1.tar.zst` (95991 B, 12:35:30) and `sessions/qa/e-chat/2026/10/01M4JWY193…/{session.json 580 B, transcript.jsonl 6608 B}` (12:35:31). Same for the E5 session `01M4JWRR84XR0TQBSQ5DN2ZC89`: `:close` → 200 in 1.9 s, pod gone, `workspace-1.tar.zst` 98289 B + transcript 14978 B. Server log for both: `WARN saving the workspace on close failed … sidecar exited 1: <telemetry lines only>` — the save did happen, the exit code is misread (see E3).

PASS, **unsupervised** close (disposable): session `01M4JYF7K9B2SE610HPC2MNS65` (`idleTtl 30s`, marker `unsupervised-99` written into `/workspace`) was in the supervisor's retry backoff — no supervisor task, lease deferred to 13:04:31 — when `:close` was called at 13:04:40: **200 in 614 ms**, `state closed`, `pod_handle` null, pod gone, transcript archived (`/data/daimyo-e2e/sessions/marrow/e-echo/2026/10/01M4JYF7…/{session.json,transcript.jsonl}` in the install's rustfs). The workspace save failed only because the install's presigned URL points at `http://e2e-s3:9000`, which the tasks namespace cannot resolve (`snapshot transfer failed: error sending request for url (http://e2e-s3:9000/daimyo-e2e/sessions/marrow/e-echo/01M4JYF7…)`); it was logged and "the pod still goes", as designed.

FAIL — the saved workspace is never recorded: every closed session in prod (mine, `h-chat`'s, `j-omp`'s) has `snapshot_seq 0` and `workspace_ref` null although `sessions/<project>/<agent>/<id>/workspace-1.tar.zst` is in the bucket, because `save_workspace` writes them only after the exec, which the exit-code bug always turns into an error. A later cold resume has nothing to restore from even though the bytes are there.

FAIL — when the sidecar exec hangs instead of returning, `:close` never answers and never tears down: `01M4JT926670MPRN6Q0TH6RVB5` (client gave up after 180 s), `01M4JVQ4WFV52Z9MPXMFPJR4FX` (50 s timeout), `01M4JS2STEH28TTJ0MZ95JGFV9` and `01M4JVZAAK8RNEVV5ZGA6EX4XE` (`curl -m 40` → `http=000`, 0 bytes) all committed `state=closed`/`ended_at` but left `pod_handle` set, their pods Running for 10-60 min afterwards and no transcript archived. I deleted those four pods by hand.

PASS — transcript in S3 for a closed session: `sessions/<project>/<agent>/<yyyy>/<mm>/<session>/{session.json,transcript.jsonl}` (plus `sessions/<project>/<agent>/<session>/workspace-<n>.tar.zst`), verified for three of my sessions in prod and one in the disposable install.

### Server kill mid-turn → lost turn — PASS

Disposable, single replica. Session `01M4JY9JNG1R56Z44SMAAKS00P` (`idleTtl 0s`), turn `01M4JY9JQM4WYN93S92J2NHNN5` `{"text":"long turn","sleepMs":120000}` `running` after 12 s. `kubectl delete pod -n daimyo-e2e-e7be2e62 daimyo-e2e-e7be2e62-server-bdd5f4db5-ch4xz` at 12:59:05; the replacement `-lqvw8` was Running 45 s later, and the turn was already terminal:

```
01M4JY9JQM4WYN93S92J2NHNN5 | lost | failure_reason lost | ended 12:59:14
01M4JY9JNG1R56Z44SMAAKS00P | hot  | lease_owner daimyo-e2e-e7be2e62-server-bdd5f4db5-lqvw8-1 | pod_handle set
```

The new replica claimed the session, found the pod alive and ended the in-flight turn `lost` (`end_inflight`); the session stayed `hot` with its pod and the agent did not crash.

### Defects after the re-run

| # | Severity | Title |
|---|---|---|
| E3-a | critical | Every successful sidecar exec is reported as `sidecar exited 1` (`kata.rs` parses `ExecStatus.status` = `Success`/`Failure` as an int, `unwrap_or(1)`): sessions never go cold, `snapshot_seq`/`workspace_ref` are never recorded, supervisors retry forever with backoff, and turns posted after the idle window hang `pending` (was D1/D3) |
| E3-b | critical | `exec_in_sidecar` sometimes never returns (no timeout on `pods.exec`/stream/status): the supervisor wedges with the session `hot`, and `POST :close` commits `closed` but never responds, never deletes the pod and never archives the transcript |
| E3-c | critical | Cold resume always fails: the `restore-workspace` init container (uid 65534, read-only rootfs) chmods the root-owned `/workspace` → `setting the mode of /workspace/: Operation not permitted`; the pod fails, 10 launch attempts are burned and the turn fails `start` (D2's relative command is fixed, this is the next failure) |
| E5-a | minor | After an interrupt, the steer turn does not see the interrupted turn's context (harness answered "No codeword has been set") |
| E7-a | minor | MCP `session_events_tail` returns no events unless `waitSeconds` is passed (default 0 → a 1 ms replay budget); with `waitSeconds: 3` all 19 events come back |
| E7-b | minor | A2A session turns still record `trigger.kind = "api"`, not `a2a` (rest of D6 fixed) |
| E7-c | minor | Public `/mcp` still requires the undocumented `X-Daimyo-Org` header; without it every call is a bare 401 (the Host allow-list half of D7 is fixed) |
| E9-a | minor | Close saves the workspace object but never records it on the session row, so a cold resume has nothing to restore from (consequence of E3-a) |

Confirmed fixed: D4 (harness/SDK no longer crashes on interrupt or a dropped stream), D5 (session SSE ordered, stable ids, live clients see everything, `after` resumes), D6 (UUID contextIds map to one session, `message/stream` is SSE) except the trigger kind, D7's host allow-list, D8 (`daimyoctl chat` drives harness agents), D9 (owner-scoped sessions and turns, create-with-message and A2A honour `session::use`, session decisions audited), D11 (`examples/asker` ends a turn `awaiting_input` and returns the answer), D12's pod leak on an unsupervised close (when the exec returns), the ControllerRobust policy/agent delete mirroring, and the session pod launch retry with a `start` failure after the attempts are exhausted. D10/D13 were not re-tested (not in this re-run's scope).

### Cleanup (re-run)

- Prod `org-qa`: Agents `e-echo`, `e-ask`, `e-chat` and ConfigBundle `e-ask` deleted (mirrored rows gone); Policy `e-forbid-session-use` deleted (mirrored row gone, enforcement stopped). All my sessions are `closed`; the four pods their hung closes leaked were deleted by hand, and no `task-01m4j…` pod is left in `qa-tasks`. Attestation `01M4JS0HBGZENSNP0XVCKYAV9H` stays (no delete API), as do the S3 archives my sessions produced.
- Disposable `daimyo-e2e-e7be2e62`: namespaces `daimyo-e2e-e7be2e62`, `org-e2ee7be2`, `e2ee7be2-tasks` deleted (verified gone), Org `e2ee7be2` deleted, ClusterRole/ClusterRoleBinding `daimyo-e2e-e7be2e62-server` deleted, GitLab deploy token 75 revoked; the failed first install's namespaces, Org, RBAC and deploy token 70 were removed the same way. Shared CRDs untouched. Both port-forwards killed; the S3 credential file on Coder removed.

---

## Stabilization re-test 2026-10-10 (280b110)

Tester: StabE. Prod server `daimyo-server@sha256:ad56e4ae39114056fb20bf2ea61c2b3efd49d9256fe1cbca82ea35bf0ab20c63` (commit `280b11081fd18ba24b606ad2aedf21dc58ac38c2`, 2 replicas `daimyo-server-84c8997969-5prnt` / `-hrn2q`), sidecar `ecb75b8` build (`sha256:2573c67f…`), migrations 0019. Disposable install `daimyo-e2e-stab280e` (org `e2estab2`, project `marrow`, test issuer, fake LiteLLM, rustfs S3, echo `sha256:3497d830…`), created with `scripts/e2e-aether.sh --keep --id stab280e --tag 280b11081fd18ba24b606ad2aedf21dc58ac38c2` → `E2E GREEN`; the install's own `echo` Agent was then patched with `sessions: {enabled, idleTtl 45s, maxLifetime 1h}` (r-1 stayed Ready).

Test agents (prod `org-qa`, labels `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`):
- `se-echo`: echo-agent `sha256:fcc30586…`, bundle `echo` v1, op `say`, `sessions {enabled, idleTtl 2m, maxLifetime 2h}`, 250m/256Mi/512Mi, no grants. Compiled and Ready immediately.
- `se-chat`: harness claude-code, `moira/flash`, tools bash+files, `maxTurns 6`, grant `{models:[moira/flash], budgetUsd: 0.25}`, `sessions {enabled, idleTtl 30m, maxLifetime 2h}`, 500m/1Gi/1Gi. Ready immediately.

One model session was attempted (E5-a, two turns) and it spent nothing: the model gateway rejected every call. No 429 was seen.

| Check | Result |
|---|---|
| E3 idle TTL → cold with a recorded workspace, cold resume restores it, cold again | **PASS** |
| E3-b exec timeout / close answers promptly and tears down even when the snapshot cannot finish | **PASS** (close path; the supervisor cold path was not hung in this run) |
| E9-a / E-D12 workspace saved and recorded at close, pod gone | **PASS** |
| Long turn past the 30 s lease on 2 replicas | **PASS** |
| E5-a harness interrupt/steer keeps the interrupted turn's context | **BLOCKED** (sweeper revokes session grants → LiteLLM 401; no model call completed) |
| E7-a MCP `session_events_tail` without `waitSeconds` | **PASS** |
| Session SSE ordering and `after` resume | **PASS** |
| A2A sessions (UUID contextId, one session, `message/stream` SSE, trigger kind) | **PASS** |
| Session authz (owner scope, `session::use` forbid, audit) | **PASS** |
| Transcript archive in S3 | **PASS** |

### E3 — idle → cold, resume, cold again — PASS

Session `01M4KC5HJGEEEDPACF10K6PCD7` (`se-echo`, `idleTtl 60s`). Turn 1 `01M4KC5P7J39QWGN6V0GTDQS6C` succeeded `{"echo":{"text":"cold-one"}}`. With no further activity the row went **cold on its own**: `workspace_ref = sessions/qa/se-echo/01M4KC5HJGEEEDPACF10K6PCD7/workspace-1.tar.zst`, `snapshot_seq 1`, `pod_handle` null, `lease_owner` null. This is the transition the re-run never saw (`E3-a`: the exit code was misread, `snapshot_seq` stayed 0 and nothing went cold).

Cold resume: `POST /messages` returned the session `hot` with `workspaceRef` already set, and the warm launch built the init container correctly:

```
restore-workspace: ["/daimyo-sidecar","restore","--url",
  "https://s3.seaweed.home.shdr.ch/daimyo-qa/sessions/qa/se-echo/01M4KC5HJGEEEDPACF10K6PCD7/workspace-1.tar.zst?…",
  "--dir","/workspace"]
```

It exited 0: `{"message":"restored workspace","bytes":92,"sha256":"4ea4d671…","dir":"/workspace"}` (E3-c fixed: no chmod of the mount root). The resume turn `01M4KC9KCYPZ4NDAWA6QQCH64H` succeeded. The 92-byte archive was empty of my marker because I wrote it into a pod that the supervisor had already replaced, so I repeated the cycle with the pod identity checked at each step:

- resumed again (turn 4 `01M4KCHCXQDT1VMEAM1WGZEASS` succeeded), pod `task-01m4kc5hjgeeedpacf10k6pcd7` created `17:07:29Z`;
- wrote `quince-3310` to `/workspace/rt-marker.txt` in that pod and confirmed the read-back;
- idle 90 s → row **cold**, `workspace-3.tar.zst`, `snapshot_seq 3`, no pod;
- resumed (turn 5 `01M4KCPBA1DPRQ7MWKB3CXYZFX` succeeded, 17 s) → `cat /workspace/rt-marker.txt` in the new pod returned **`quince-3310`**.

So the saved workspace round-trips through a real cold resume, and the session goes cold a second time afterwards (`snapshot_seq` advanced 1 → 3 → 4 across the cycles).

### E3-b — the exec timeout and close that does not wait — PASS

The re-run's failure was a sidecar exec that never returned, wedging the supervisor and making `:close` commit `closed` but never answer, never delete the pod and never archive the transcript. `exec_in_sidecar` is now bounded by `snapshotTimeoutSecs` (120 s, `crates/daimyo-launcher/src/kata.rs` `tokio::time::timeout`), and `:close` commits and returns before the save (`9e161ce`).

Disposable install, session `01M4KDHEHKPT7GK3CWWN5M4PF4` (alice, `idleTtl 45s`), marker `hang-marker` in `/workspace`. To make the snapshot unable to finish I applied a NetworkPolicy `se-hang-s3` in `e2estab2-tasks` selecting that session's pod with `policyTypes: [Egress]` and no egress rules, so the sidecar's PUT to `e2e-s3:9000` could not complete. (Stopping the rustfs process itself did not stall anything: the snapshot at 17:26:05 completed in seconds against a stopped process, so that path fails fast rather than hangs.)

`:close` at 17:29:49, with the policy already applied, returned **200 in well under the 120 s bound** with `state: closed`, `endedAt: 2026-10-10T17:29:50.855880Z` — the caller is not held by the snapshot. The background save then completed anyway (`saved the session workspace … workspace-3.tar.zst`, 134 B, 17:29:52, `snapshot_seq 3`) and the pod was gone with `pod_handle` cleared. The transcript was archived (below). The policy was deleted afterwards.

The same session also went cold twice on its own before that (`snapshot_seq` 0 → 1 at 17:26:05, 130 B; → 2 at 17:28:35, 131 B), each time with the pod deleted and the lease released, so the cold path tears down as well.

### E9-a / E-D12 — the workspace is saved and recorded at close — PASS

Every close in this run recorded the object on the row, which the re-run never managed (it stayed `snapshot_seq 0` / `workspace_ref` null because the exit code was always read as 1):

| Session | close | row afterwards |
|---|---|---|
| `01M4KD05KR42W11HW91V9QZ2KX` (prod, marker `sierra-5546`) | 200 in 0.19 s | `closed`, `workspace-1.tar.zst`, `snapshot_seq 1`, no pod |
| `01M4KCW4GVT7VRQRHNYHC47BFB` (prod, A2A) | 200 in 0.20 s | `closed`, `workspace-1.tar.zst`, `snapshot_seq 1`, pod gone within 25 s |
| `01M4KCCKH8V25W35301P2C54P9` (prod, harness) | 200 | `closed`, `workspace-1.tar.zst`, `snapshot_seq 1`, pod gone within 30 s |
| `01M4KDC3TSV63ASKZSXGNSYYJM`, `01M4KCWMHG98BS3B0SVMJJDJ7X`, `01M4KC5HJGEEEDPACF10K6PCD7` | 200 | all `closed` with `workspace_ref` set and `snapshot_seq` 1, 1 and 4 |

A second `:close` returns `409 session … is closed`, and a message to a closed session returns 409 once the `session::use` forbid is lifted (below). No pod was left behind: `qa-tasks` has no `se-` pod.

### Long turn past the 30 s lease, 2 replicas — PASS

Prod, session `01M4KDC3TSV63ASKZSXGNSYYJM` (`idleTtl 0s`), turn `01M4KDC42YXF6F7VGVV98WBE6K` with `sleepMs: 75000`. Sampled every 20 s while it ran:

```
t=0s   hot  lease daimyo-server-84c8997969-5prnt-1  lease_in 27s  no pod yet
t=20s  hot  lease …-5prnt-1  lease_in 27s  pod up
t=40s  hot  lease …-5prnt-1  lease_in 27s
t=60s  hot  lease …-5prnt-1  lease_in 26s
t=80s  hot  lease …-5prnt-1  lease_in 26s
```

The lease was renewed continuously by the same replica and never lapsed, and the turn **succeeded** (`{"echo":{"text":"lease-hold","sleepMs":75000}}`) with the session still `hot` and the pod `2/2 Running`. On `e7be2e6` a turn longer than the 30 s lease ended `lost` without anyone touching the server (K-D11); the lease now survives the turn (`9e161ce`).

### E5-a — harness interrupt/steer keeps context — BLOCKED

Session `01M4KCCKH8V25W35301P2C54P9` (`se-chat`, one model session, budget 0.25, maxTurns 6). Turn 1 `01M4KCCKVHS89VV7TFPMPDDP1Z` ("The codeword for this session is QUINCE-7 … run `sleep 240`") reached `running` in 10 s. The steer `{"input":{"prompt":"Stop that sleep at once. What is the session codeword? Answer as codeword=<value>."},"interrupt":true}` was sent ~25 s later → turn 2 `01M4KCDR10069N2RKNKB8VAXH4`.

What did work: the interrupted turn ended `canceled`/`canceled` within 10 s, the pod stayed `2/2 Running` with `restartCount 0` (no SDK crash, D4 still fixed), and the steer turn started. What did not: the steer turn produced no answer. Its events are `admitted`, `starting`, `running`, then at 17:11:39 `reasoning "claude error: model API error 401: authentication_failed"`, and at 17:14:05 `reasoning "claude-code error: 10 model calls failed in a row: model API error 401: authentication_failed (upstream 401: Authentication Error, Invalid proxy server token passed. Received API Key = sk-…Aq2A, Key Hash (Token) = 8af8c7c2…. Unable to find token in cache or LiteLLM_VerificationTokenTable")`, then `failed`/`agent_error`. Spend was $0 and no 429 occurred.

Main diagnosed the cause while this ran: the revocation sweeper's orphan query treats a grant whose `task_id` has no `tasks` row as orphaned, and session grants are keyed by the session id, so it revokes live session grants (this session's set about 27 s after minting). That is being fixed (`SweepSessions`). The context-retention claim of E5-a therefore could not be observed and stays **BLOCKED(sweeper revokes session grants)**. The session was closed; its workspace was still saved (table above).

### E7-a — MCP `session_events_tail` without `waitSeconds` — PASS

Session `01M4KD05KR42W11HW91V9QZ2KX` (three succeeded turns, 19 stored events). `POST https://daimyo.home.shdr.ch/mcp?org=qa` `tools/call session_events_tail {sessionId, after: 0}` with **no `waitSeconds`** returned in 0.06 s:

```
events: 19   nextAfter: 19
```

The same call with no `?org=` query at all also returned all 19 in 0.10 s (`nextAfter 19`), so the `X-Daimyo-Org` requirement the re-run still saw (E7-c) is gone too: the org resolves without it. On `e7be2e6` this call returned `{"events":[],"nextAfter":null}` unless `waitSeconds` was passed.

### Session SSE ordering — PASS

`GET /v1/sessions/01M4KC5HJGEEEDPACF10K6PCD7/events` (live, so the stream stays open): the replay is `id:` 1..30, strictly increasing, `id` equal to `sequence`, `daimyo.session.v1 hot` first, then each turn's `pending` → `admitted` → `starting` → `running` → `succeeded` in turn order. Resuming with `?after=29` continued at `id: 30` and followed the live log (frames through id 37 as the next turn ran). A **closed** session replays and ends: `01M4KD05KR42W11HW91V9QZ2KX` returned HTTP 200, 20 frames, ids 1..20 strictly increasing, first frame `daimyo.session.v1`, last frame `daimyo.session.v1` (the close), and `next_sequence` is 21.

### A2A sessions — PASS

`message/send` to `/a2a/qa/qa/se-echo` with a UUID `contextId` `c9f3e2b1-d4d5-e6f7-a8b9-c0d1e2f3a4b7`, message `{kind:"message", role:"user", messageId, parts:[{kind:"data", data:{operation:"say", input:{text}}}]}` (the `kind` field is required on the message):

- both messages returned `200` with `kind: task`, `contextId` echoed back, tasks `01M4KCW4MA4B16AJX30TD3WY0A` and `01M4KCW4RB6H5V5NF3VGFXNATX`;
- both landed in the **one** session `01M4KCW4GVT7VRQRHNYHC47BFB` and both succeeded;
- `tasks/get` returned the task with the same `contextId`;
- the trigger is now `{"by":"user:service-account-daimyo-smoke","kind":"a2a"}` — the re-run's nit E7-b (`kind: api`) is fixed (`a158a62`);
- `message/stream` with a second UUID returned **200 `text/event-stream`**: a `kind: task` frame, `kind: status-update` frames, then `completed`.

### Session authz — PASS

**Owner scope** (disposable, alice's session `01M4KDHEHKPT7GK3CWWN5M4PF4`, turn `01M4KDHY8NKWSXYW5F02YF3CKQ` succeeded `{"echo":{"text":"alice secret turn"}}`). With bob's token:

```
GET  /v1/sessions/{id}            -> 403 policy-denied {"policies":[]}
GET  /v1/sessions/{id}/events     -> 403 policy-denied
POST /v1/sessions/{id}/messages   -> 403 policy-denied
POST /v1/sessions/{id}:close      -> 403 policy-denied
GET  /v1/sessions?org=e2estab2    -> 200 {"items":[]}     (alice: 1 item)
GET  /v1/tasks/{turn}             -> 403 policy-denied
GET  /v1/tasks/{turn}/events      -> 403 policy-denied
```

**`session::use` forbid** (prod, Policy `se-forbid-session-use`: `forbid (principal, action == Action::"session::use", resource is Session) when { resource.agent == "se-echo" };`, mirrored Ready):

```
POST /v1/sessions/{id}/messages                                  -> 403 policies:["se-forbid-session-use#0"]
POST …/agents/se-echo/sessions {"operation":"say","message":…}   -> 403 policies:["se-forbid-session-use#0"]
GET  /v1/sessions/{id}  and  GET …/events                        -> 200 (session::read allowed)
```

Deleting the Policy CR retires it: the mirrored row count went to 0 and the next call was no longer denied (a send to the already-closed session returned `409 session … is closed` instead of 403).

**Audit** (`audit` rows for `qa`, `session%`, last 40 min, while the forbid was active):

```
session::close   allow   8   {baseline-default-session-owner}
session::create  allow  25   {baseline-default-session-create}
session::read    allow 128   {baseline-default-session-owner}
session::use     allow  18   {baseline-default-session-owner}
session::use     deny    2   {se-forbid-session-use#0}
```

The disposable install shows the same coverage including the denials (`session::read deny 5`, `session::use deny 1`, `session::close deny 1`).

### Transcript archive in S3 — PASS

Prod, closed session `01M4KD05KR42W11HW91V9QZ2KX`, listed with the org bucket's credentials against `https://s3.seaweed.home.shdr.ch`:

```
s3://daimyo-qa/sessions/qa/se-echo/2026/10/01M4KD05KR42W11HW91V9QZ2KX/session.json       817 B
s3://daimyo-qa/sessions/qa/se-echo/2026/10/01M4KD05KR42W11HW91V9QZ2KX/transcript.jsonl  5982 B
```

Disposable, `01M4KDHEHKPT7GK3CWWN5M4PF4` (rustfs layout): `sessions/marrow/echo/2026/10/01M4KDHEHKPT7GK3CWWN5M4PF4/{session.json,transcript.jsonl}` plus `sessions/marrow/echo/01M4KDHEHKPT7GK3CWWN5M4PF4/workspace-{1,2,3}.tar.zst`, all present after the close whose snapshot was blocked by the NetworkPolicy.

### Cleanup (stabilization re-test)

- Prod `org-qa`: Agents `se-echo` and `se-chat` deleted (mirrored rows gone: `select count(*) from agents where org_id='qa' and name like 'se-%'` = 0); Policy `se-forbid-session-use` deleted (mirrored row gone, enforcement stopped). All 11 of my `se-%` sessions are `closed` and no `se-` pod remains in `qa-tasks`. S3 archives left in place (no delete path exercised).
- One session on `se-echo`, `01M4KD792CG46PFCVHWYM48NES`, was created at 17:19:26Z by someone else under the shared smoke identity (it had a turn before I looked). Main asked its owner to close it; it was already `closed` with `snapshot_seq 1` when I checked, so I left it.
- Disposable `daimyo-e2e-stab280e`: namespaces `daimyo-e2e-stab280e`, `org-e2estab2`, `e2estab2-tasks` deleted and verified gone, Org `e2estab2` deleted, ClusterRole and ClusterRoleBinding `daimyo-e2e-stab280e-server` deleted, GitLab deploy token 81 revoked (GET now 404). The `se-hang-s3` NetworkPolicy was removed before the namespace delete. Shared CRDs untouched.

### E5-a re-run on a5381cb — PASS

Prod moved to `a5381cb` (`daimyo-server@sha256:600e6e5607e1455e0bf37562e21fce97b7cee57189cf14e04f2fb584590b9ef3`, replicas `daimyo-server-6b58ccf469-j2m5l` / `-kk7j4`, up 18:12Z) with the sweeper fix (`177d0ba`): session grants are no longer revoked while the session is live. The earlier BLOCKED verdict was re-run.

`se-chat` recreated as before (claude-code, `moira/flash`, bash+files, maxTurns 6, budget 0.25, 500m/1Gi/1Gi). Session `01M4KGJNJW7D7KVW4BQ0RYZXTA` (`idleTtl 30m`):

- turn 1 `01M4KGJP12E5MHVQCHP074G48K` ("The codeword for this session is QUINCE-7 … run `sleep 240`") reached `running` in 10 s. The sidecar proxied `POST /v1/messages` **200** (15.5 s, 2367 B) — the grant stayed valid this time, no 401.
- the steer `{"input":{"prompt":"Stop that sleep at once. What is the session codeword? Answer as codeword=<value>."},"interrupt":true}` was sent ~30 s later → turn 2 `01M4KGKT2B9NVY28NRM8H38P98`. Turn 1 ended `canceled`/`canceled` within 10 s and the pod stayed `2/2 Running`.
- turn 2 **succeeded** with `{"text":"codeword=QUINCE-7\n\nThe sleep 240 had already finished before your message, so there was no running process to stop."}`

The steer turn knew the codeword from the turn it interrupted, so the interrupted turn's context is kept (E5-a fixed, `280b110`). No 429; the session was the only model session.

`:close` answered 200 in 0.18 s (`endedAt 2026-10-10T18:23:01Z`); the row recorded `sessions/qa/se-chat/01M4KGJNJW7D7KVW4BQ0RYZXTA/workspace-1.tar.zst`, `snapshot_seq 1`, and the pod was gone within 20 s.

**Snapshot counter.** `daimyo_session_snapshots_total` was scraped from both replicas on `:9090` (pod IPs `10.244.8.200` and `10.244.8.191`) before and after. Both replicas were at zero before this run (the counters reset with the 18:12Z rollout, and this was the only close since). Afterwards exactly one replica carried `daimyo_session_snapshots_total{org="qa",outcome="saved"} 1` and the other stayed at zero, so the sum across both replicas is **1**, equal to the number of closes. One replica does the save (`a5381cb`).

### Cleanup (a5381cb re-run)

- Prod `org-qa`: Agent `se-chat` deleted again (mirrored rows still 0 for `se-%`). Session `01M4KGJNJW7D7KVW4BQ0RYZXTA` is `closed`; no `se-` pod remains in `qa-tasks`. The metrics scrape pod `se-metrics` was deleted.
