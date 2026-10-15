# E2E campaign 2, area E: Sessions

Tester: TestE. Date: 2026-10-11 (UTC 05:38 to 06:10). Build: prod `daimyo-server@sha256:76afcc50…` (the chart and images at c3244e3, 2 replicas, `daimyo-server-97cb9fd96-{8dntp,8tzhp}`). Repo HEAD on Coder at the start: adab513.
Venues: prod org `qa` (`org-qa` CRs, project `qa`), and disposable install `daimyo-e2e-e2e2e5a1` (org `e2ee2e2e`, project `marrow`, `scripts/e2e-aether.sh --keep --id e2e2e5a1 --tag c3244e3f21bf151e2856b6db905c2dd8dedbb417`, test issuer, fake LiteLLM). The disposable install was torn down at the end.

Prod CRs (all labelled `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`):
- `e2-notes`: notes-agent `sha256:ae8fe5e7…` (the M6-gate attestation `01M4JS…`/`01M4KK0FCB…`, source `m6-gate`), sessions idleTtl 2m, maxLifetime 1h, memory `e2-mem` (shared, write) and `e2-ro` (shared, read).
- `e2-notes71`: notes-agent `sha256:71cee6c6…` (the main digest, current SDK with journal turn tags). Ready=False `no passing attestation for image digest … and contract v1`. Deleted after the check.
- `e2-echo`: echo `sha256:fcc30586…` (attested), sessions idleTtl 2m.
- `e2-asker`: asker `sha256:9629c364…` (attested), sessions idleTtl 5m.
- `e2-chat`: claude-code, moira/flash, `tools` off, maxTurns 6, grant budgetUsd 0.25, sessions idleTtl 3m.
- Memory stores `e2-mem`, `e2-ro` (REST). File `projects/qa/e2-inputs/brief.txt` (presigned PUT). Policy `e2-forbid-echo-use` (forbid session::use on e2-echo).

Model use: e2-chat only, about 10 moira/flash turns in one session plus one forked session, one session at a time. Ledger spend for e2-chat is $0.000000. No 429 or upstream error from moira/flash was seen.

Helpers (scratch, Mac `/tmp/e2s`, not committed): `api.sh` (fresh smoke token and Idempotency-Key), `mcp.py` (Streamable HTTP client over the public URL), `turn.sh` (post a turn and wait for its terminal state), `q.sh` (read-only prod psql).

Notes on the run:
- A test-issuer restart at about 06:03 in the disposable install made freshly minted tokens return `401 token signature is invalid` while tokens minted before the restart still worked (see D8). The disposable checks used the pre-restart tokens.
- A memory PUT in my first attempt stored a JSON wrapper as the document body (my request body was wrong; the route takes raw bytes). Not a Daimyo defect.

---

## Campaign 1 re-tests (section E)

### E1 multi-turn conversation: PASS
- Harness, session `01M4MQY7FF7414QSEPYPFYRMPD` (e2-chat): turns 1-4 (`KIWI`, `KIWI` repeat, `lucky 42`, `pet Pimento`), then turn 5 `codeword=KIWI lucky=42 pet=Pimento` (task `01M4MR09AHECWJWQ8M5ZXGKMVR`).
- Notes, session `01M4MQGR8AW3TYNTXM64PA7R1D`: turns 1-4 (`alpha-1`, `beta-2`, `gamma-3`, `delta-4`), checkpoint `count` 4.

### E2 /workspace persists across turns: PASS
- Notes `/workspace/notes.txt` held `alpha-1`, `beta-2`, … across turns and after the cold resume (`kubectl exec … cat /workspace/notes.txt`).

### E3 idle TTL → cold, resume with workspace and checkpoint: PASS
- Notes `01M4MQGR8AW3TYNTXM64PA7R1D` (idleTtl 120 s). Last activity 05:40:01. Replica 8tzhp saved `workspace-2` at 05:42:03 (log "saved the session workspace"). Row: `state cold`, `workspace_ref sessions/qa/e2-notes/…/workspace-2.tar.zst`, `snapshot_seq 2`, no pod, `grants_expires_at` null.
- Resume turn `01M4MQSR9B5F8GWXA4RPKEPF1J` (question) on 05:43:32 → succeeded 05:43:54 with `["alpha-1","beta-2","gamma-3","delta-4"]`, count 4. The new pod's init containers were `restore-journal`, `fetch-memory` and `daimyo-sidecar`, all exit 0. `/workspace/notes.txt` and `/workspace/inputs/brief.txt` were restored.
- Harness, `01M4MQY7FF7414QSEPYPFYRMPD` (e2-chat, idleTtl 3m): last activity 05:47:11, cold by 05:50:14 (`workspace-1` saved). Resume turn 6 `01M4MR644EM85Z54963JZHAVJZ` answered `codeword=KIWI lucky=42 pet=Pimento` (native CLI resume; the pod's `/workspace/.daimyo/harness/claude` and `sessions.json` were present).
- Idle probe, `01M4MR8XY8MKREQPQZD1ZXF085` (notes): last turn activity 05:52:09. Cold at 05:54:09 (`workspace-1`). The clean run went cold exactly at idleTtl. See D4 for the anomaly in the first session.

### E4 queued turns run in order: PASS
- Echo `01M4MQKEPQVGW6V35RWNP4G28C`: three messages sent together (`first` sleepMs 8000, `second` sleepMs 1000, `third`). Tasks `01M4MQKF59KBSBAG99JTC75CSK`, `01M4MQKFC1KEKQF7Z1GXPVK0ZV`, `01M4MQKFKHNXR3HSK1SJCTVA9W` finished in order at 05:40:27.9, 05:40:29.0 and 05:40:29.2.

### E5 interrupt and steer: PASS (echo and harness)
- Echo: long turn `01M4MQNC0AZYG2FY9S5D72YFX4` (sleepMs 120000) was `canceled` (`failure_reason canceled`) when `01M4MQNG6MQKXSBV53WSSAT7KP` (interrupt true) ran and succeeded. Session stayed hot.
- Harness `01M4MS6JQGYYTXB5XBDKSN1G59` (count 1 to 1000, running at the interrupt) → `canceled`; steer `01M4MS6K77D66DBB3X8ZE6A7K3` → `{"text":"steered"}`, succeeded. Turn 5 `01M4MS7WT0E49XRJ056XBQKJQN` recalled the steer prompt, so context was kept. No `TypeError` crash (D4 stays fixed). The session stayed hot.
- Session `01M4MS525HDS86FH957C2G25Q3` (harness) closed afterwards.

### E6 awaiting input (asker): PASS
- Session `01M4MR2GJA4N8J04C2XWJTCY5D`: turn `01M4MR2MXVGPF5AYD3Z4G2QBEJ` → `needs_review`, `blocked {"reason":"awaiting_input","details":{"question":"What is the secret codeword?"}}`. Turn `01M4MR33R0WXKBDSSNY2T2MJS2` (`{"answer":"MANGO-42"}`) → succeeded `{"answer":"MANGO-42"}`. The session stayed hot.

### E7 surfaces
- REST create, get, list, messages, `:close`: PASS (`01M4MQGR…`, `01M4MQKEP…`, `01M4MR2GJ…`).
- REST SSE `/v1/sessions/{id}/events` on asker `01M4MR2GJA4N8J04C2XWJTCY5D`: 13 frames, `id` = sequence 1..13, strictly increasing, `session.v1` first, no duplicates. `?after=3` returned ids 4 to 13. PASS.
- A2A `/a2a/qa/qa/e2-echo`, UUID contextId `b8df664b-32cb-4659-8deb-aafae1d67925`: `message/send` returned a task with the same contextId; the turn's trigger is `{"kind":"a2a"}` (CR-era D6 nit fixed). `message/stream` returned `200 text/event-stream` with `kind:task`, `kind:status-update` frames and a final `completed`. PASS.
- Public MCP `https://daimyo.home.shdr.ch/mcp?org=qa`: `initialize` returns 200 without the `X-Daimyo-Org` header (with it, and with an Origin header, also 200). PASS (campaign 1 D7 fixed).
- MCP session tools (`session_create`, `session_send` with `wait`, `session_events_tail`, `session_close`) on `e2-echo` session `01M4MS8PWY6ECTGYDB6EQ87XNG`: PASS. The default `session_events_tail {after:0}` returned all 13 events with `nextAfter 13` (campaign 1 nit fixed).
- `daimyoctl chat qa/qa/e2-echo.say --idle-ttl 2m` run from the image `daimyoctl@sha256:7844e9bf…` (tag c3244e3) on the Mac: two turns and `/close`, session `01M4MR4RX8FH73W4BMQ6X5RREF`. PASS.
- `daimyoctl chat` against a harness agent: NOT RE-RUN in this campaign (campaign 1 D8 PASS, `e-chat` 01M4JWY193…). BLOCKED(not-run) to save model budget.

### E8 quotas and Cedar
- Session quota (disposable, `Org.spec.quotas.concurrentSessions: 2`): with two hot sessions by alice (`01M4MS4GTTJCX3S65BMFZ8EM8M`, `01M4MS4GZ9DJW3N7YGEAJCCCQR`), bob's create → `429 quota-exceeded {"detail":"2 hot sessions are active, the limit is 2","limit":"sessions","retry_after":30}`; alice's third create → same. PASS. No `Retry-After` header (D6).
- Prod default cap: the org `qa` has no `concurrentSessions` set, and the live cap is 5. Prod sessions from other testers hit it during my run (the cap is org-wide). Observed, no action.
- Cedar isolation (disposable, bob against alice's session `01M4MS4GTTJCX3S65BMFZ8EM8M` and turn `01M4MS4PE3RX7KFBV4HQ9GD3CA`): list `{"items":[]}`; GET session, GET events, POST messages, GET turn, GET turn events, `:close`: all 403 `policy-denied`. Audit has `session::read`, `session::use`, `session::close` `deny` rows for `user:bob`. PASS (campaign 1 D9 fixed).
- Cedar in prod: policy `e2-forbid-echo-use` (`forbid … session::use … resource.agent == "e2-echo"`) → `POST /messages` → 403 `policy-denied` with `policies: ["e2-forbid-echo-use#0"]`. Audit row `session::use deny {e2-forbid-echo-use#0}` (`select … from audit`). PASS. Deleting the Policy CR revoked it at once: the next message returned 409 (closed session), not 403. PASS (campaign 1 "delete left it enforced" fixed).
- Create-with-message bypass of `session::use` under a forbid: NOT RE-RUN (campaign 1 E8 PASS).

### E9 close: PASS
- Echo `01M4MQKEPQVGW6V35RWNP4G28C`: `:close` → 200, `state closed`, `endedAt` set. Pod gone within 6 s. `workspace_ref` set (`workspace-1`), `pod_handle` null. Messages afterwards → 409 `session … is closed`; a second `:close` → 409.
- Close under load (disposable, 16 echo sessions `01M4MRZG…`, `01M4MRZH…`, … list in evidence `load_ids`): each had a running turn of sleepMs 90000 when `:close` was sent concurrently (all 16 returned 200 within 2 s). After 45 s: 16 sessions `closed`, 16 turns `canceled` (`failure_reason canceled`), 0 pods left in `e2ee2e2e-tasks` (only the pull secret remained), 0 `pod_handle`, 16 workspaces saved (`snapshot_seq 1`), 0 live rows in `grants_issued` with `revoked_at` null. PASS.

---

## Campaign 2 additions

### C2-1 cold and resume across replicas: PASS for the resume, FAIL for the crash mid-turn (D3)
- Disposable: session `01M4MRPNY7J2T0K6C6ER3ZJNT4` (echo, idleTtl 2m). Turn 1 on lease owner `…-fgp2v`. Marker `marker-m1` written to `/workspace/marker.txt`. Cold at 06:01:37 (`workspace-1`, `pod` null).
- Killed replica `…-fgp2v` (pod delete), then sent turn 2 → resumed on `…-42mvk` (lease owner), marker `marker-m1` restored. PASS.
- Killed the lease owner `…-42mvk` during turn 3 (sleepMs 90000, running): the turn `01M4MRW5ZF1HMTZEY06YEC434J` ended `lost` (`failure_reason lost`, event 5 `state lost`, 06:03:05). The session was adopted by `…-gxkcs` and stayed `hot` with its original pod (`task-01m4mrpny…` still 2/2 Running, `marker2.txt` present). Turn 4 `01M4MRYVSCE648Y2NAJT1180BV` after the adoption: succeeded. See D3.

### C2-2 close under load: PASS (see E9).

### C2-3 file inputs into sessions: PASS via MCP, FAIL via REST (D1)
- File uploaded: `POST /v1/orgs/qa/files {key: projects/qa/e2-inputs/brief.txt}` → presigned PUT 200, `:complete` 204, listing shows `sizeBytes 31` (the object is 30 bytes; D5).
- MCP `session_send {sessionId, input, files:[{key, path:"brief.txt"}], wait:true}` on notes `01M4MQGR…` → turn 3 `01M4MQJ7590FYBRFA7Y7B1GTRW` succeeded; `/workspace/inputs/brief.txt` present with the file content (`E2 brief: codeword FJORD-2207`). PASS.
- MCP `session_send` with a missing key → 403 `policy-denied`, detail `the request is not permitted` (no turn). Allowed by spec (`policy-denied` or `not-found`), but opaque (D7).
- REST `POST /v1/sessions/{id}/messages` with the same missing-key `files` (`input {note: delta-4}`) → 200, turn `01M4MQK8XJ0W2M6Y4NQE0N1GHY` ran and succeeded; the file was silently dropped (D1).

### C2-4 memory mounts in sessions: PASS (mount, read-only, write-back, restore)
- Pod mounts (virtiofs): `/memory/e2-mem` `rw`, `/memory/e2-ro` `ro`.
- Writes from the agent container: to `/memory/e2-ro/facts/hack.md` → `Read-only file system` (rc 2). To `/memory/e2-mem/notes/e2.md` → ok.
- Write-back: memory store `e2-mem` got `notes/e2.md` version 1 (sha256 `0b9ae72a…`, 34 bytes) at 05:41:50, within the 60 s hot sync (no turn boundary needed).
- After the cold resume, the init container `fetch-memory` restored the stores (`/memory/e2-mem/notes/e2.md`, `/memory/e2-ro/facts/ro.md`).
- Not covered: `perUser` scope, `search`, dreams, and the harness system-prompt note.

### C2-5 fork at turn N, history only up to N
- Harness (journal with turn tags, current SDK): parent `01M4MQY7FF7414QSEPYPFYRMPD` (turns 1-4 as in E1). `:fork {atTurn:3}` → `01M4MQZG05TT4T925BDEA7P8SJ`, state cold, `forked_at_turn 3`, `next_turn 4`. Question to the fork → `codeword=KIWI lucky=42 pet=UNKNOWN` (turn 4 `01M4MQZGKAQP8TEJ1F0MFRA52J`). PASS. The parent, asked afterwards, still said `pet=Pimento` (turn 5). PASS.
- Notes (`e2-notes`, image `ae8fe5`, predates the SDK turn tags): parent `01M4MQGR…` has 5 turns. `:fork {atTurn:2}` → `01M4MQWT79KBGS9KEW937XC9JA` (cold, `forked_at_turn 2`). Its first resume (`01M4MQWX3F8KCXJ12S6WF9J0J5`) returned 4 notes, `alpha-1 beta-2 gamma-3 delta-4`, so turns 3 and 4 leaked into a fork at 2. FAIL (D2). The fork journal manifest (`journal/manifest.json`) has `lastSequence 0` and no turn tags, so the fork fell back to the parent's latest state, as §8.7 documents for untagged journals.
- Invalid `atTurn 99` → 422 `atTurn 99 is outside the parent's 5 turns`. PASS.
- Repeated fork with one Idempotency-Key → same fork id `01M4MS8CYNWBNSJBZ9WAF9CK2E`, one row. PASS.

### C2-6 attestation gate for session agents: PASS
- `e2-notes71` (main digest, no attestation) → Ready=False `no passing attestation for image digest sha256:71cee6c6… and contract v1`. Not usable for the fork check (D2 needs it), so the fork check used the harness.

---

## Defects

| # | Severity | Title |
|---|---|---|
| D1 | major | REST session messages silently drop `files`: a missing key is accepted and the turn runs without the input (MCP honours `files`). |
| D2 | major | Fork at `atTurn` restores the parent's latest state when the journal has no turn tags (notes fork at 2 returned turns 3-4). Fork should refuse or flag it, not silently widen. |
| D3 | major | A session turn ends `lost` when its server replica dies, though the agent pod survives. The session is adopted and stays hot, instead of settling as §11a.2 says (turn failed or lost, session cold). |
| D4 | minor (unreproduced) | Prod notes session `01M4MQGR…`: at 05:39:28 replica 8dntp saved a snapshot of a hot session (`workspace-1`) and the pod was torn down and relaunched; supervision logged `session pod did not start within 300s: agent exited 0 (Completed)`; turn 3 ran 30 s later on the new pod. Last activity was 33 s earlier with idleTtl 120 s. A clean idle probe (`01M4MR8XY…`) went cold at exactly idleTtl, so this needs a repro. |
| D5 | minor | `POST …/files/{key}:complete` trusts the client's `sizeBytes` (recorded 31 for a 30-byte object). |
| D6 | minor | Quota 429 (`quota-exceeded`) has no `Retry-After` header (body field only). The A2A facade reports the same quota as JSON-RPC `-32602` (invalid params). |
| D7 | minor | MCP `session_send` with a missing file key returns 403 `policy-denied`, detail `the request is not permitted`, so the caller cannot tell a missing key from a denial. |
| D8 | major (needs repro) | Disposable install: after the test issuer restarted (RESTARTS 1), freshly minted tokens got `401 token signature is invalid` while tokens minted before the restart were still accepted. Suggests the API keeps the old JWKS key and does not refresh on an unknown `kid`. |

Campaign 1 defects, status now: D1 snapshot binary, D2 restore binary, D3 unsupervised session, D4 SDK crash on closed stream, D5 SSE ordering, D6 A2A stream and UUID contextId, D7 public MCP host and header, D8 `daimyoctl chat` with harness, D9 privacy and Cedar audit, D11 awaiting input, D12 close saves workspace: all verified fixed here. D10 (no endpoints) and D13 (quota 403 retry): not re-tested.

## Cleanup
- Prod: closed every session I created (`e2-notes` ×4, `e2-echo` ×2, `e2-chat` parent and fork, `e2-asker`, `e2-echo` A2A and MCP sessions, the interrupt test). Deleted Agents `e2-notes`, `e2-notes71`, `e2-echo`, `e2-asker`, `e2-chat`. Deleted memory stores `e2-mem` and `e2-ro` (REST 204). Deleted file `projects/qa/e2-inputs/brief.txt` (204). Deleted Policy `e2-forbid-echo-use`. No `e2-*` session is left open (`select count(*) … state<>'closed'` = 0).
- Disposable: closed sessions, deleted namespaces `daimyo-e2e-e2e2e5a1`, `org-e2ee2e2e`, `e2ee2e2e-tasks`, the Org `e2ee2e2e`, ClusterRole and ClusterRoleBinding `daimyo-e2e-e2e2e5a1-server`, and GitLab deploy token 105 (GET reports gone). Stopped the port-forward. Shared CRDs untouched.
- Left alone: `qa-tasks` pods of other testers' sessions (`c2-sess`) and one-shot tasks.

## Post-terminal archive isolation (2026-10-13)

At the time of this regression, the session supervisor discovered queued messages
by polling. It now wakes on transactional work notifications, with a configurable
backstop re-read; the archive-isolation requirement remains unchanged.
A terminal task state is committed before terminal settlement finishes. Previously,
settlement awaited four S3 archive PUTs on the turn-driving path. A blocked PUT
therefore left the next message pending while the concurrent lease heartbeat kept
the session hot and owned. A gated archive endpoint reproduces this shape without
timing-dependent sleeps; this establishes the production stall path, not the exact
network cause of the earlier intermittent cold-resume metric-test failure.

Session turns now settle spend, grants, backend handles and memory inline, then
queue best-effort archives to one sequential worker per supervisor. Ordinary task
settlement retains its existing ordering. The worker is owned by the supervisor
future (not detached); completed supervision releases claim exclusion before its
archive queue drains for up to five seconds. Engine shutdown has the same bounded
grace before aborting remaining supervision.
Archive errors and abandoned drains are logged. The regression gates the first
archive PUT, requires the next hot turn to succeed before releasing it, checks
that only one PUT is in flight, and checks all eight objects drain at shutdown.

