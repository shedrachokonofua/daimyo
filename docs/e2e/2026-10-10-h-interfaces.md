# E2E campaign — Area H: interfaces (spec §14)

Tester: CampaignH. Date: 2026-10-10 (UTC 01:45–02:35). Venue: prod org `qa` (`https://daimyo.home.shdr.ch`), server commit 53ef50e (repo HEAD 6417d91 = 53ef50e + docs only).
Principal: `user:service-account-daimyo-smoke` (Keycloak client credentials via `/tmp/daimyo-token.sh`).

Clients (all independent of the Daimyo SDK), on the Mac in `/tmp/daimyo-h/.venv` (Python 3.14):
`httpx` (REST + raw JSON-RPC), `a2a-sdk==0.3.26` (only its pydantic `a2a.types` models, used to validate every A2A response),
`mcp==1.30.0` (official MCP Python client, `streamablehttp_client` + `ClientSession`). Every request/response was logged to
`/tmp/daimyo-h/calls.jsonl` (label, method, path, status, content-type, body). daimyoctl: the released binary extracted from
`registry.gitlab.home.shdr.ch/so/daimyo/daimyoctl@sha256:57515966…` (tag 53ef50e0…) with `crane export`, run on Coder (`/tmp/h-ctl/daimyoctl`, `DAIMYO_SERVER=https://daimyo.home.shdr.ch DAIMYO_ORG=qa DAIMYO_TOKEN=<fresh token>`), plus one Job in a disposable namespace for `conformance --runtime kubernetes`.

Objects created (all labelled `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`; all deleted, see Cleanup):
`Agent h-chat` (claude-code harness, moira/flash, `sessions: {enabled: true}`, op `ask`), `Workflow h-flow` (echo step + approval assigned to the smoke principal, applied after the WorkflowCrdFix), `SandboxClass h-shell` (sandbox-shell@sha256:8ee2e7df…), `Policy h-smoke-workflows` (permits smoke principal `workflow::*`, `approval::*`, `sandbox::*` — the baseline gives users none of these).

Interruptions: workflow CRD pruning (fixed mid-run by 3c51d53, workflow checks re-run afterwards); prod outage 02:11–02:15Z (CrashLoop caused by org-qa/d-bad-tpl malformed CEL; see "Outage" below); moira/flash stop order (~02:22Z) — all model-using checks had already run before it; nothing model-dependent was left running.

---

## H1 — REST (§14.1, errors §16)

Helper `problem_check` asserts: expected HTTP status, `Content-Type: application/problem+json`, `type == https://daimyo.home.shdr.ch/errors/<kind>`, body `status` and `title`.

### Auth
| ID | Request | Observed | Result |
|---|---|---|---|
| H1.auth.none | `GET /v1/orgs/qa/agents` no Authorization | 401 problem `unauthenticated` (no `WWW-Authenticate` header on REST 401s) | PASS |
| H1.auth.bad | `Authorization: Bearer garbage.token.x` | 401 problem `unauthenticated` | PASS |
| H1.auth.basic | `Authorization: Basic …` on `/v1/tasks?org=qa` | 401 problem | PASS |
| H1.tasks.noorg | `GET /v1/tasks` (no `org=`) | 401 `unauthenticated`, detail "no organization could be determined for this request" | PASS (note: misleading 401 for a missing query param) |
| H1.agents.badorgname | `GET /v1/orgs/QA_bad!/agents` | 401 `unauthenticated` (not 422/404) | observation |

### Agents, revisions, endpoints
| ID | Request | Observed | Result |
|---|---|---|---|
| H1.agents.list | `GET /v1/orgs/qa/agents` | 200, `items` with `revisions[{id,contentHash,ready,createdAt}]`, `endpoints[{name,revision}]`, `nextCursor:null` (20→39 agents during the run) | PASS |
| H1.agents.get | `GET /v1/orgs/qa/agents/echo` | 200 but body is a **page** `{"items":[{…echo…}],"nextCursor":null}` (route wired to `list_agents`), not a single agent | PASS (shape note) |
| H1.agents.404 | `/agents/nope-agent` | 404 `not-found` problem | PASS |
| H1.agents.org404 | `/v1/orgs/nope-org/agents` | 404 `not-found` | PASS |
| H1.agents.limit | `?limit=1` | ignored (20 items, no cursor); agents are unpaginated | observation |

### Tasks
| ID | Request | Observed | Result |
|---|---|---|---|
| H1.tasks.create | `POST /v1/orgs/qa/projects/qa/agents/echo/operations/say/tasks` `Idempotency-Key: h-…` `{"input":{"text":"h1-a"}}`; replayed | 200 id `01M4HR3G5RBWTRQAEXZ75DA3JF` state admitted; replay 200 same id; same key + different body → same id (silently) | PASS |
| H1.tasks.nokey | no Idempotency-Key | 422 `invalid-input`, `errors:[{header:"Idempotency-Key",message:"is required"}]` | PASS |
| H1.tasks.schema | `{"input":"notanobject"}` | 422 `invalid-input`, `errors:[{path:"",message:"\"notanobject\" is not of type \"object\""}]` | PASS |
| H1.tasks.deadline | `deadline:"soon"` | 422 `invalid-input` | PASS |
| H1.tasks.badop | `…/operations/nope/tasks` | 404 `not-found` "operation nope is not in revision r-1" | PASS |
| H1.tasks.badagent | `…/agents/nope/operations/say/tasks` | **409 `revision-not-ready`** instead of 404 | FAIL (D-H9) |
| H1.tasks.badendpoint | `endpoint:"nope"` | **409 `revision-not-ready`** "endpoint nope of echo has no ready revision" | FAIL (D-H9) |
| H1.tasks.badproject | `POST /v1/orgs/qa/projects/wrongproj/agents/echo/operations/say/tasks` | **200, task `01M4HR3GD1XMR50H81SRZ9HEWY` created with `project:"wrongproj"`, ran, succeeded**; DB `tasks.project=wrongproj`; audit `agent::invoke` resource `agents/echo/wrongproj/operations/say` allow | FAIL (D-H2) |
| H1.tasks.malformed | body `{not json` | **400 `text/plain`** "Failed to parse the request body as JSON…" | FAIL (D-H8) |
| H1.tasks.noctype | no Content-Type | **415 `text/plain`** | FAIL (D-H8) |
| H1.tasks.missinginput | `{"inputx":{}}` | **422 `text/plain`** "missing field `input`" | FAIL (D-H8) |
| H1.tasks.get | `GET /v1/tasks/{id}` | 200 full TaskView | PASS |
| H1.tasks.get404 / badid | unknown ULID / `not-a-ulid` | 404 `not-found` problem (both) | PASS |
| H1.tasks.paginate | `GET /v1/tasks?org=qa&agent=echo&limit=2` + follow `nextCursor` | 5 pages, 9 ids, no duplicates, same set as `limit=200`; order createdAt desc | PASS |
| H1.tasks.filter.state/agent/project | `state=succeeded`, `project=qa&agent=echo`, `project=nope` | only succeeded; only echo; empty | PASS |
| H1.tasks.badstate / badlimit | `state=bogus` / `limit=abc` | **400 `text/plain`** "Failed to deserialize query string…" | FAIL (D-H8) |
| H1.tasks.badcursor | `cursor=garbage` | 200 first page (cursor silently ignored) | FAIL (minor, in D-H8) |
| H1.tasks.limit0 / limitbig | `limit=0`, `limit=100000` | clamped to 1 / ≤200 | PASS |
| H1.tasks.events | `GET /v1/tasks/{id}/events` | 200 `text/event-stream`, ids 1..5 (`daimyo.task.state.v1` ×4 + `daimyo.task.event.v1`), stream closes after terminal | PASS |
| H1.tasks.events.resume / after | `Last-Event-ID: 2`, `?after=2` | ids 3,4,5 exactly | PASS |
| H1.tasks.events.concurrent | 3 concurrent SSE readers of live task `01M4HS4TSXMXESVPAX7YBAW332` (echo sleepMs 25000), started 0.3 s apart while admitted | `w1:[1,2,3,4,5] w2:[1,3,4,5] w3:[1,4,5]` — live events split between readers | FAIL (D-H5) |
| H1.tasks.cancel | slow echo (`sleepMs:120000`) `POST /v1/tasks/{id}:cancel` | 200 → `canceled`, reason `canceled` | PASS |
| H1.tasks.cancel.409 | cancel a succeeded task | 409 `conflict` | PASS |
| H1.tasks.post.nosuffix / badsuffix | `POST /v1/tasks/{id}`, `…:explode` | 404 `not-found` problem | PASS |

### Artifacts
| ID | Request | Observed | Result |
|---|---|---|---|
| H1.artifacts.put/get | `PUT /v1/tasks/01M4HR3G…/artifacts/h.txt` (user, terminal task) then GET | 200 `{"key":"tasks/qa/echo/2026/10/01M4HR3G…/artifacts/h.txt","size":5}`; GET 200 `application/octet-stream` "hello" | PASS (users with task::read may write artifacts by baseline design) |
| H1.artifacts.get404 | missing name | 404 `not-found` | PASS |
| H1.artifacts.put.badname | `PUT …/artifacts/bad%20name` | 422 `invalid-input` | PASS |
| H1.artifacts.get.badname / traversal | `GET …/artifacts/bad%20name`, `…/..%2F..%2Ftask.json` | **503 `unavailable`** "the request could not be completed" (read path maps `InvalidName` to unavailable; no traversal) | FAIL (D-H10) |

### Sessions (h-chat, harness; ran before the model stop)
| ID | Request | Observed | Result |
|---|---|---|---|
| H1.sessions.notenabled | `POST …/agents/echo/sessions {"operation":"say"}` | 422 "agent echo does not serve sessions" | PASS |
| H1.sessions.badop / badttl | `operation:"nope"` / `idleTtl:"forever"` | 404 `not-found` / 422 `invalid-input` | PASS |
| H1.sessions.create | `POST /v1/orgs/qa/projects/qa/agents/h-chat/sessions` `{operation:"ask",idleTtl:"10m",maxLifetime:"1h",message:{prompt:"Reply with the single word PONG."}}` + replay | 200 session `01M4HR88PFWEBQ2DHM7PGJ3DP7` hot, nextTurn 2; replay same id. Returns the SessionDoc (not the turn) | PASS |
| H1.sessions.turn1 | session `01M4HRBRV81M7VQB462GN5PK28`, turn task from session events `01M4HRBRWJC2FRSR57VX7B29JT` | succeeded, result `{"text":"PONG"}` | PASS |
| H1.sessions.message (+idem) | `POST /v1/sessions/{id}/messages` (requires Idempotency-Key, not in §14.1) | 200 turn 2 task `01M4HRC8PG7TSST4CRWE7CWKXX` → `{"text":"PING"}`; replay same task | PASS |
| H1.sessions.message.schema | `input:"not-an-object"` | 422 `invalid-input` | PASS |
| H1.sessions.message.bad | body without `input` | 422 `text/plain` | FAIL (D-H8) |
| H1.sessions.get / list / filters / paginate | `GET /v1/sessions/{id}`; `?org=qa`, `&agent=h-chat`, `&state=closed`, `limit=1`+cursor | correct; 4 pages, no dups | PASS |
| H1.sessions.badstate | `state=bogus` | 400 `text/plain` | FAIL (D-H8) |
| H1.sessions.events (+resume) | `GET /v1/sessions/{id}/events`, `Last-Event-ID: 3` | ids 1..13 contiguous across both turns (`daimyo.session.v1`, `daimyo.task.state.v1`, `daimyo.task.event.v1`); resume gives 4..13 | PASS |
| H1.sessions.upgrade/close | `:upgrade` (same revision) 200; `:close` 200 closed; close again 409; message to closed 409; upgrade closed 409; `:bogus` 404 | PASS |

### Workflows / workflow runs / approvals (after WorkflowCrdFix; workflow `h-flow`)
| ID | Request | Observed | Result |
|---|---|---|---|
| H1.workflows.start.runs | `POST /v1/orgs/qa/projects/qa/workflows/h-flow/runs` (spec §14.1 and `/v1/openapi.json` path) | **404 with empty body, no content-type** — the router mounts `…/workflows/{workflow}/tasks` instead | FAIL (D-H7) |
| H1.workflows.start | `POST …/workflows/h-flow/tasks` `{"input":{"text":"wf1"}}` + replay | 200 run `01M4HRVWRQ0F6KNPK22SEBQ5PX` pending; replay same id; bad input 422; no key → 200 (key optional here, required on tasks) | PASS |
| H1.workflows.start.unknown | `…/workflows/h-nope/tasks` | 404 (403 `policy-denied` before H policy) | PASS |
| H1.approvals.open | `GET /v1/approvals?org=qa&assignee=me&state=open` | approval `01M4HRXQPD5NKJFSV4VJ8H612P` for the run (`stepPath: steps.review`, title "H review: wf1") | PASS |
| H1.approvals.list.noorg | spec form `GET /v1/approvals?assignee=me&state=open` (no org) | **401 "no organization could be determined"** | FAIL (D-H14) |
| H1.approvals.assignee filters | explicit assignee / `user:somebody-else` | included / excluded | PASS |
| H1.approvals.badstate / limit | `state=bogus` 422 problem; `limit=0`, `limit=4294967295` 200; `cursor=garbage` 200 (ignored); `limit=-1` **400 text/plain** | mostly PASS (D-H8) |
| H1.approvals.resolve | `:resolve` `{decision:"maybe"}` 422; `{values:{notes:5}}` 422 (form); `{decision:"accept",values:{notes:"lgtm from H"}}` 200; again 409 | PASS |
| H1.workflowruns.done | `GET /v1/workflow-runs/{id}` | succeeded, output has `first.output.echo.text=wf1` and `review.output.decision=accept, resolvedBy=user:service-account-daimyo-smoke` | PASS |
| H1.workflowruns.events | `GET /v1/workflow-runs/{id}/events` | 7 events (`daimyo.workflow.run.v1`, `daimyo.workflow.step.v1`), ids are JetStream sequences 1,2,3,8,14,39,42 | PASS |
| H1.workflowruns.events.resume | `Last-Event-ID: 2` or `?after=0/1/2/3/8/14` | **0 events**: `?after=N` → immediate `: stream error`; server WARN "jetstream consumer error: deliver policy can not be updated (10012)"; afterwards even a plain re-read of the same run returned 0 events for ≥60 s (3 tries); `daimyoctl workflows events -o json` right after a first `workflows events` hung until timeout (exit 124) | FAIL (D-H5) |
| H1.workflowruns.cancel | run `01M4HRZJX3XME43W38B7DR0EQC` waiting on approval → `:cancel` | 200 canceled; its approval no longer open; cancel finished run → 409 | PASS |
| H1.workflowruns.404 | get/cancel/events of unknown or malformed id | 404 `not-found` problem | PASS |
| (observation) | runs `01M4HS4VT2S946A4CY0CVX7J0H`, `01M4HS4W0JXWG6RJEZ9ZNQEBSW` created 02:09:21 by daimyoctl | stayed `pending` with `needs_advance=f`, lease expired 02:09:51 (before the 02:11 outage), never adopted after restart; canceled by me at 02:25 | see D-H17 |

### Sandboxes (h-shell)
| ID | Request | Observed | Result |
|---|---|---|---|
| H1.sandboxes.create (+idem) | `POST /v1/orgs/qa/sandboxes` `{class:"h-shell",ttl:"20m",labels:{area:"h"}}` | 200 `01M4HR9JESPYAFJQG9XFSGMPXF` ready; replay same id | PASS |
| H1.sandboxes.badclass / bigttl | `h-nope` → 404; `ttl:"48h"` (maxTtl 2h) → 200, `expiresAt` = now+2h (silently clamped) | PASS (note) |
| H1.sandboxes.exec | `sh -c 'echo out-$((1+1)); echo err >&2; exit 3'` | SSE `stdout {"data":"out-2\n"}`, `stderr`, `exit {"exitCode":3,"timedOut":false}`; `sleep 30` timeout 2 → `{"exitCode":null,"timedOut":true}`; empty command 422 | PASS |
| H1.sandboxes.files | PUT/GET `dir/h.txt` roundtrip; `..` → 422 | PASS |
| H1.sandboxes.file.404 | `GET /v1/sandboxes/{id}/files/nope.txt` | **200 `application/octet-stream`, then HTTP/2 stream reset `INTERNAL_ERROR`** (server log `status:200`); `GET …/files/dir` (a directory) → 200, 0 bytes | FAIL (D-H6) |
| H1.sandboxes.archive | PUT tar into `?path=up`, GET back (`./a/t.txt`), `?path=../..` 422; `?path=does-not-exist` → **aborted chunked body** | PASS / FAIL (D-H6) |
| H1.sandboxes.delete | DELETE 204; GET after delete → **409 conflict** "is deleted"; exec after delete 409; second DELETE 409 | PASS (409 on GET is odd) |
| H1.sandboxes.badbody | `{"klass":…}` | 422 text/plain | FAIL (D-H8) |

### Datasets, attestations, webhooks, OpenAPI
| ID | Request | Observed | Result |
|---|---|---|---|
| H1.datasets.put/get | `PUT /v1/orgs/qa/datasets/h-ds` 2 JSONL lines; GET | 200 `{"name":"h-ds","size":38}`; GET roundtrip byte-identical | PASS |
| H1.datasets.put.bad | `PUT …/h-ds-bad` body `not json\n` | **200 accepted** (no JSON Lines validation) | FAIL (D-H11) |
| H1.datasets.get404 / badname | unknown → 404; `h%20bad` → 422 | PASS |
| H1.datasets.traversal | `GET …/datasets/..%2F..%2Fsecret` | **503 `unavailable`** | FAIL (D-H10) |
| H1.attestations.list/filter | `GET /v1/orgs/qa/attestations[?image=]` | 200, filter exact, no-match empty | PASS |
| H1.attestations.post | `{imageDigest:"registry…/h-fake@sha256:abab…",contract:"v1",result:"fail",kitVersion:"h-e2e"}` | 200 `01M4HR6J4M3EYS3QEYDA9V34Y7` | PASS |
| H1.attestations.post.bad | `imageDigest:"x"`, `contract:"v9"` (both `result:"pass"`) | **200 accepted** (rows `01M4HR6HYW11KT7A9TPE1KA8WG`, `01M4HR6J1QTS15N0ERXEZFGZZG`); `result:"maybe"` → 422 text/plain | FAIL (D-H11, D-H8) |
| H1.webhooks.404 | `POST /v1/orgs/qa/webhooks/h-nope`, unknown org | 404 `not-found` problem | PASS |
| H1.openapi | `GET /v1/openapi.json` | OpenAPI 3.1.0, 31 paths; lists `/workflows/{workflow}/runs` (router: `/tasks`); missing `/v1/orgs/{org}/agents/{agent}`, `/v1/tasks/{id}/artifacts/{name}`, `/a2a/…`, `/mcp`, `/.well-known/oauth-protected-resource` | FAIL (D-H7) |

**H1 overall: FAIL** (routes all exist and mostly behave; defects D-H2, D-H5, D-H6, D-H7, D-H8, D-H9, D-H10, D-H11, D-H14).

---

## H2 — A2A facade (§14.2), independent client

Raw JSON-RPC 2.0 over httpx; each response validated with `a2a.types` (a2a-sdk 0.3.26) `TypeAdapter`. Script `t_a2a.py`, `t_a2a_sess.py`.

| ID | Request | Observed | Result |
|---|---|---|---|
| H2.card | `GET /a2a/qa/qa/echo/.well-known/agent-card.json` | valid `AgentCard`: protocolVersion 0.3.0, url `https://daimyo.home.shdr.ch/a2a/qa/qa/echo`, preferredTransport JSONRPC, `capabilities.streaming:true`, one skill `say` (schemas in description). No `securitySchemes`/`security` although the card and endpoint require a bearer token | PASS (note D-H15) |
| H2.card.noauth / 404 / harness | no token 401; unknown agent 404 problem; h-chat card valid, skill `ask` | PASS |
| H2.message.send | `message/send` data part `{operation:"say",input:{text:"a2a-send"}}` | valid `SendMessageResponse`, Task `01M4HRDTH2MSAM0YT7501GZCGX` state `completed` (blocks until terminal); result is in `status.message` data part; `artifacts: null` | PASS |
| H2.taskid | `GET /v1/tasks/01M4HRDTH2…` | same task, succeeded, `{echo:{text:"a2a-send"}}` | PASS |
| H2.tasks.get | `tasks/get {id, historyLength:10}` | valid `GetTaskResponse`, completed, history 0 | PASS |
| H2.tasks.get.404 | unknown id | `-32001` with problem data | PASS |
| H2.tasks.get.wrongagent | echo task via `/a2a/qa/qa/h-chat` | `-32001` "does not belong to this agent" but **`"id": null`** in the error (request id dropped) | PASS (note D-H15) |
| H2.message.stream | `message/stream` `sleepMs:2000` | `text/event-stream`, 7 frames all valid `SendStreamingMessageResponse`: `task`, then `status-update` working…, last `completed` `final:true` | PASS |
| H2.tasks.cancel | stream a `sleepMs:120000` task `01M4HRENSWBWHR91YE4C9VNJM0`, wait for working, `tasks/cancel` | valid `CancelTaskResponse`, state `canceled` | PASS |
| H2.tasks.resubscribe | `tasks/resubscribe` opened before the cancel | SSE, 4 valid frames, working ×3 → `canceled` | PASS |
| H2.tasks.cancel.terminal | cancel completed task | `-32002` | PASS |
| H2.tasks.resubscribe.terminal | resubscribe a completed task | SSE with one `task` frame (completed) | PASS |
| H2.err.parse | body `{not json` | **`-32600` Invalid Request** (JSON-RPC 2.0 requires `-32700` Parse error) | FAIL (D-H15) |
| H2.err.method / noparams / nodatapart / badop / schema | `tasks/bogus` -32601; no params -32602; text-only message -32602; op `nope` -32001 + problem; input not object -32602 + problem data | PASS |
| H2.err.noauth | JSON-RPC without token | HTTP 401 problem | PASS |
| H2.err.batch / push | JSON array batch → -32600 (batch unsupported); `tasks/pushNotificationConfig/set` → -32601 (card says no push) | PASS |
| H2.idempotent.messageId | same `messageId` twice | same task (`a2a:{messageId}` key) | PASS |
| H2.session.uuid | `message/send` to h-chat with client-generated `contextId` = uuid4 (what a2a-sdk clients generate) | **`-32602` "contextId must be a session id (a 26-character ULID) for a session-enabled agent"** | FAIL (D-H12) |
| H2.session.nocontext | h-chat, no contextId | one-shot task, `contextId` = task id, not a session (`GET /v1/sessions/<ctx>` 404) | PASS |
| H2.session.first / rest / turn1 | ULID contextId `01M4HRT5RMZ2AG7GJV65PTARFM` | Task `01M4HRV97SRFMYWBJ1CTC3QVYK` working (returns immediately), `GET /v1/sessions/<ctx>` 200 hot; turn completes `{"text":"ALPHA"}` | PASS |
| H2.session.stream | `message/stream` with the same contextId | **HTTP 200 `application/json` (a single JSON-RPC result), not `text/event-stream`**; the turn was created (session nextTurn 3) but an SSE client sees zero frames | FAIL (D-H12) |

**H2 overall: FAIL** (one-shot tasks are fully A2A 0.3-valid; sessions via contextId do not work for standard clients).

---

## H3 — MCP server (§14.3)

| ID | Request | Observed | Result |
|---|---|---|---|
| H3.public | `POST https://daimyo.home.shdr.ch/mcp` `initialize` with valid token + `X-Daimyo-Org: qa` (curl and `mcp` client) | **403 `text/plain` "Forbidden: Host header is not allowed"**. Via `kubectl port-forward svc/daimyo-api 18080:80`: `Host: localhost:18080` → 200 + `mcp-session-id`; `Host: 127.0.0.1` → 200; `Host: daimyo.home.shdr.ch` → 403 | FAIL (D-H1) |
| H3.auth | no token | 401 problem + `WWW-Authenticate: Bearer resource_metadata="https://daimyo.home.shdr.ch/.well-known/oauth-protected-resource"`; metadata lists issuers aether, seven30, gitlab | PASS |
| H3.auth.noorg | valid token without `X-Daimyo-Org` | 401 "the request carries no valid bearer token…" (misleading: token is valid, org header missing) | observation |
| H3.replicas | `initialize` on pod 5bv5n (port-forward to pod), `tools/list` with that `Mcp-Session-Id` on pod 5pvsp | pod A: tools; **pod B: `404 Not Found: Session not found`** (rmcp `LocalSessionManager`, 2 replicas) | FAIL (D-H1) |
| H3.session.principal | initialize with `X-Daimyo-Org: qa`, then `tools/call agents_list {org:"qa"}` on the same session with `X-Daimyo-Org: personal` | returns all qa agents; a fresh session initialized as personal returns `{"agents":[]}` → the session keeps the initialize-time principal regardless of the token/org on later requests | FAIL (D-H4) |
| H3.http.verbs | `GET /mcp` (SSE stream), `DELETE /mcp` (session end) | 405 / 405 (allowed by the spec; client copes) | PASS |
| H3.initialize (port-forward) | `mcp` client `initialize` | protocol 2025-11-25, server rmcp/3.5.1, caps `{tools:{}}` | PASS |
| H3.tools.list | `tools/list` | exactly the 20 §14.3 names, all `inputSchema.type=object`, all described | PASS |
| H3.agents | `agents_list {org:qa}` 39 agents (payload `{agents:[…]}` includes revision `conditions`, REST redacts them); `agent_get` echo OK; unknown / wrong project → isError 404 problem | PASS |
| H3.task_* | `task_create` (+idempotent replay) `01M4HRHXZ2T88RYESJP806XB9H`; `task_events_tail` long-poll seqs 1..5 to succeeded (`{events,nextAfter}`); `task_get` result `{echo:{text:"mcp"}}`; `task_cancel` running `01M4HRJBBH4GHMQ81XEYC1NEEP` → canceled; cancel terminal → isError 409; unknown → 404; missing arg → 422; unknown tool → MCP error; `task_create` without key OK (`01M4HSPV3CPHPG2HSYDHHJTB6Q`) | PASS |
| H3.session_* | `session_create` h-chat `01M4HRJHFFDKCQYDG7ZKYPBD3G`; `session_send wait:true` returned after exactly 30 s with turn task `01M4HRJHJVW17TGVWH8N7D5E1C` still `pending` (cap `MAX_WAIT_SECONDS=30`, nothing in the result says it timed out); `session_send` without wait OK; `session_events_tail` seqs 1–3; `sessions_list` (with/without org) OK; `session_close` closed; send to closed → isError 409 | PASS (note D-H16) |
| H3.approvals/workflows | `workflow_start h-flow` `01M4HSK3QWM73C52NCW2VS8XKJ`; `workflow_run_get`; `approvals_list {assignee:"me"}` shows `01M4HSMYF6H60XZR6XF5C3GM20`; **`approval_resolve` with the advertised arg `taskId` → isError 422 "missing field `approvalId`"**; with undocumented `approvalId` → resolved; run succeeded (output includes `review.output.values.notes="mcp"`); unknown workflow/run → 404 | FAIL (D-H3) |
| H3.sandbox_* | create `01M4HRMVG81VG03F43YJ2CHBHG`, write/read `m/x.txt` roundtrip, exec `{stdout:"mcp-file",stderr:"E\n",exitCode:4,timedOut:false}`, delete; read missing file → isError **503** "exec failed: command exited with status 1" (should be 404) | PASS (note D-H6) |

**H3 overall: FAIL** (unreachable at the public URL; tool layer works through a port-forward except `approval_resolve` schema).

---

## H4 — daimyoctl (§14.4), released binary 0.0.1 @ 53ef50e

Outputs in `/tmp/daimyo-h/ctl{1,2,3,4}.out` (Mac). Format checks: `-o table` (default) and `-o json`.

| ID | Command | Observed | Result |
|---|---|---|---|
| H4.agents | `agents ls` (table: NAME PROJECT REVISION DESCRIPTION), `agents ls -o json` (page JSON), `agents get echo` (table NAME PROJECT), `agents get echo -o json` (single object), `agents get nope` → "error: the api returned 404 Not Found: {problem}" exit 1 | PASS |
| H4.run | `run qa/qa/echo.say -f in.json -o json` (task JSON); `--follow` (table: seq, type, data until succeeded); `--follow -o json` (task + NDJSON CloudEvents); `-f bad.json` → "the input file is not valid JSON"; `.nope` → 404; `qa/echo.say` → "the target has no agent" | PASS |
| H4.run.idempotency | under org quota pressure (11/10 active, other testers): `run … --idempotency-key h-ctl-fixed-1` → 429 `quota-exceeded` (server log 01:59:53.841 status 429, DB row `01M4HRKH79QJX7XDMNPR7T9EXY` state `rejected` reason `limits`); same command again → **200, exit 0, returns the rejected task** (log 01:59:53.929 status 200) | FAIL (D-H13) |
| H4.tasks | `tasks ls --agent echo --limit 3` table; `--state succeeded -o json`; `tasks get` table (prints JSON) / json; `tasks events <id> --after 2` follows live (3,4 then 5 canceling, 6 canceled); `tasks cancel` running → "is running" then canceled; again → 409 exit 1; `tasks events -o json` NDJSON; unknown id 404; `--state bogus` → "400 Bad Request: Failed to deserialize…" (server text/plain) | PASS |
| H4.sessions | `sessions ls` table (ID AGENT OPERATION STATE TURN), `--agent h-chat --state closed -o json`; `sessions get` (table mode prints JSON); `sessions upgrade` "upgraded"; `sessions close` "is closed", again 409; unknown 404 | PASS |
| H4.chat | `printf '…\n…\n' \| daimyoctl chat qa/qa/h-chat.ask --idle-ttl 5m` | session `01M4HRRT25N0RYQ20GEG558Z9K` created hot, first turn → **422 "input does not match the schema of ask" (`"prompt" is a required property`)** — chat always sends `{"input":{"text":line}}`; the hot session is left open on error; `--session <id>` same 422 | FAIL (D-H18) |
| H4.chat.echo | same with `qa/qa/e-echo.say` (text-schema session agent, area E's) | 2 turns, events printed, exit 0 at EOF (session left hot until I closed it) | PASS |
| H4.workflows | `workflows start qa/qa/h-flow -f wf.json` (table ID WORKFLOW STATE / json), `workflows get` (JSON in table mode), `workflows events` (all 7 events but **sequence column always `0`**), `workflows events -o json` immediately after → hangs (D-H5), `workflows cancel` finished → 409, waiting run `01M4HSSPGXEP03W6KJYQYM0HGR` → canceled; unknown ids 404 | PASS (notes) |
| H4.approvals | `approvals ls` "(no results)" / table ID TITLE STATE / `-o json`; `--assignee me --state open`; `approvals resolve <id> --decision accept --values @values.json` → resolved, run succeeded with notes "from daimyoctl"; inline `--values '{…}'` again → 409; unknown 404 | PASS |
| H4.sandbox | `sandbox create --class h-shell --ttl 15m --label area=h` OK; unknown class 404; `exec -- …` streams stdout/stderr, non-zero exit → "error: command exited N" exit 1; `--cwd`, `--env`, `--timeout 2` ("command timed out"); `sandbox rm` "deleted", again 409 | PASS |
| H4.sandbox.cp | documented form `sandbox cp local.txt <id>:/workspace/c/local.txt` (help text: "`<id>:/workspace/path`") | **422 "path must be relative to /workspace"** for every `<id>:/workspace/…` (upload, download, `--recursive` both ways). Relative form `<id>:c/local.txt`, `<id>:d` works (file + recursive roundtrip). Download of a missing file: "error: the response body could not be read" (D-H6) | FAIL (D-H19) |
| H4.conformance | Job in disposable ns `h-conf`: `daimyoctl conformance registry…/echo-agent@sha256:fcc30586… --runtime kubernetes --namespace h-conf --pull-secret daimyo-gitlab-registry -o json` | report `start: fail` — "Pod … is invalid: spec.containers[1].image: Required value" — `KubeConformanceConfig.fake_sidecar_image` defaults to `""` and daimyoctl has no flag to set it; docker runtime not available on Coder | FAIL (D-H20) |
| H4.auth | `DAIMYO_TOKEN=garbage daimyoctl agents ls` | 401 "bearer token is not a JWT", exit 1 | PASS |
| H4.login | device flow | not run (manual browser flow, out of scope) | BLOCKED(manual) |

---

## H5 — discovery and health

| ID | Request | Observed | Result |
|---|---|---|---|
| H5.healthz | `GET /healthz` | 200 `{"status":"ok"}`; liveness probe uses it | PASS |
| H5.readyz | `GET /readyz` | 200 `{"status":"ready","checks":{"database":"ok","nats":"ok"}}`; readiness probe uses it | PASS |
| H5.metrics.port | `kubectl port-forward svc/daimyo-api 19090:9090`, `GET /metrics` | 200 Prometheus text; families `daimyo_active_sessions, active_tasks, outbox_failing_rows, spend_usd_total, task_duration_seconds, tasks_total, admission_rejections_total, active_sandboxes, lease_adoptions_total, outbox_lag_seconds, trigger_consumer_pending, workflow_steps_total, approvals_open` (all §15.4 names present). Note `daimyo_spend_usd_total` HELP says "USD cents" | PASS |
| H5.metrics.public | `GET https://daimyo.home.shdr.ch/metrics` (no auth) | **200, the same metric families as the metrics port**, including per-org data for all tenants (`daimyo_active_tasks{org="personal"}`, `{org="seven30"}`, `daimyo_spend_usd_total{agent="c-probe",org="qa",project="qa"} 4`) — `/metrics` is also mounted on the public API router | FAIL (D-H21) |
| H5.oidc | `GET /orgs/qa/.well-known/openid-configuration`, `/orgs/qa/jwks.json` | issuer `https://daimyo.home.shdr.ch/orgs/qa`, jwks_uri, ES256; JWKS one P-256 key kid `1` | PASS |
| H5.oidc.unknown | `/orgs/nope-org/.well-known/openid-configuration`, `/orgs/nope-org/jwks.json` | discovery **200** for a nonexistent org; JWKS **503** whose detail leaks the internal OpenBao URL `https://bao.home.shdr.ch/v1/transit/keys/daimyo-nope-org` | FAIL (D-H22) |
| H5.protected-resource | `/.well-known/oauth-protected-resource` | `{resource, authorization_servers:[aether, seven30, gitlab], bearer_methods_supported:[header]}` | PASS |

---

## Outage (02:11–02:15Z) — reported to Main as it happened

Both `daimyo-server` replicas went CrashLoopBackOff. Previous-container log: `thread 'tokio-rt-worker' panicked at …/antlr4rust-0.3.0-rc2/src/tree.rs:383:9: internal error: entered unreachable code` → `config watch task panicked` → engine stops → exit 0. Culprit: org-qa `Agent d-bad-tpl` (area D) `promptTemplate: "input.(( +"` applied 02:11:13Z. Main deleted it and restarted. Recorded as D-H23 (one malformed CEL string takes down the whole control plane).

---

## Defects

| ID | Severity | Title |
|---|---|---|
| D-H1 | critical | MCP unusable at the public URL (rmcp Host allow-list 403) and MCP sessions are per-replica (404 "Session not found" on the other replica) |
| D-H2 | major | Task create ignores the `{project}` path segment: tasks run for any project name, Cedar/audit see the caller-chosen project |
| D-H3 | major | MCP `approval_resolve` advertises `taskId` but requires `approvalId` |
| D-H4 | major | MCP session keeps the principal from `initialize`; later requests with another token/org act as the original principal |
| D-H5 | major | SSE consumers are named per task/run (`sse-{task}`, `sse-wf-{run}`): concurrent readers split events; workflow-run resume (`after`/`Last-Event-ID`) fails with JetStream 10012 and re-reads return nothing |
| D-H6 | minor | Sandbox read of a missing file/dir returns 200 then aborts the stream (archive too); MCP read returns 503 |
| D-H7 | major | Workflow-run start route is `…/workflows/{w}/tasks`; spec and OpenAPI say `…/runs` (404 empty body); OpenAPI omits agent-get, artifacts, a2a, mcp |
| D-H8 | minor | Extractor rejections (bad JSON, missing field, wrong content-type, bad query enum/number) are `text/plain` 400/415/422, not RFC 9457 problems; garbage cursors silently ignored |
| D-H9 | minor | Unknown agent / unknown endpoint on task create → 409 `revision-not-ready` instead of 404 |
| D-H10 | minor | Invalid artifact/dataset names on GET → 503 `unavailable` (should be 422) |
| D-H11 | minor | No validation of dataset JSON Lines or attestation `imageDigest`/`contract` (pass attestations for `x` and contract `v9` stored) |
| D-H12 | major | A2A sessions: client-chosen (UUID) contextId rejected; `message/stream` on a session turn returns JSON, not SSE |
| D-H13 | major | Idempotency key is consumed by a quota rejection: retry with the same key returns 200 + the `rejected` task instead of admitting |
| D-H14 | minor | `GET /v1/approvals?assignee=me&state=open` (spec form, no org) → 401 |
| D-H15 | minor | A2A protocol nits: parse error code -32600 not -32700; error `id:null` for a request with an id; card lacks securitySchemes though bearer is required |
| D-H16 | minor | MCP `session_send wait:true` silently stops waiting after 30 s and returns a pending turn |
| D-H17 | major | Workflow runs can stay `pending` forever (needs_advance=f, expired lease, never adopted) |
| D-H18 | major | `daimyoctl chat` sends `{"text":…}`; harness agents (`ask` needs `{prompt}`) always 422, and the session is left hot |
| D-H19 | minor | `daimyoctl sandbox cp` documented `<id>:/workspace/path` form always 422 |
| D-H20 | major | `daimyoctl conformance --runtime kubernetes` cannot work: fake sidecar image is empty, no flag |
| D-H21 | major | `/metrics` served unauthenticated on the public API host, exposing every org's names, agents, spend |
| D-H22 | minor | Org discovery answers 200 for nonexistent orgs; JWKS 503 leaks the OpenBao transit URL |
| D-H23 | critical | Malformed CEL in one Agent CR panics the CEL parser and crash-loops every server replica (prod outage 02:11Z) |

Repro details per defect are in the final JSON report to Main.

## Cleanup

Deleted: `Agent h-chat`, `Workflow h-flow`, `SandboxClass h-shell`, `Policy h-smoke-workflows` (first re-applied with a never-matching `when { false }` condition per Main's orphaned-policy note, then deleted); namespace `h-conf` (Job, SA, Role, RoleBinding, copied pull secret); S3 `s3://daimyo-qa/datasets/h-ds`, `datasets/h-ds-bad`, `tasks/qa/echo/2026/10/01M4HR3G5RBWTRQAEXZ75DA3JF/artifacts/h.txt`; `/tmp/h-ctl` on Coder; port-forwards. All 5 h-shell sandboxes are `deleted` in the DB; all H sessions closed; leftover workflow runs canceled.
Could not delete (no API, DB is read-only for testers): attestation rows `01M4HR6HYW11KT7A9TPE1KA8WG` (digest `x`, pass), `01M4HR6J1QTS15N0ERXEZFGZZG` (fake h-fake digest, contract v9, pass), `01M4HR6J4M3EYS3QEYDA9V34Y7` (fake h-fake digest, fail). They cannot match any real image. The task rows/archives of my tasks remain as normal history.

---

## Re-run 2026-10-10 (e7be2e6)

Tester: RerunH. Date: 2026-10-10 (UTC 11:20–13:0x). Venue: prod org `qa` (`https://daimyo.home.shdr.ch`), server image
`daimyo-server@sha256:d989b37cb5006da3…` (main `e7be2e6`), replicas `daimyo-server-c5b586cc8-6t8lw` / `-nzmz4` (both up since 11:16Z),
migrations at 0016 (`daimyo-migrate-0016-hcmqp` Completed 11:04Z). Principal: `user:service-account-daimyo-smoke` (fresh `/tmp/daimyo-token.sh` tokens).

Clients: the first-pass venv `/tmp/daimyo-h/.venv` (httpx; `a2a-sdk` 0.3.26 `a2a.types` to validate every A2A payload; `mcp` 1.30.0 official client),
new scripts `r_rest1.py r_rest2.py r_rest3.py r_quota.py r_sse.py r_sbx.py r_mcp.py r_mcp_client.py r_mcp_sess.py r_mcp_sess2.py r_a2a.py r_a2a_sess.py r_close.py r_close2.py`;
every request/response appended to `/tmp/daimyo-h/calls.jsonl`, per-phase results in `/tmp/daimyo-h/rr_*.json`.
daimyoctl: **built from main on Coder** (`~/src/daimyo` @ `a72b797`; a plain `cargo build` fails with `linker cc not found`, so
`nix develop --command bash -c 'SQLX_OFFLINE=true cargo build --bin daimyoctl'` → `target/debug/daimyoctl`, `daimyoctl 0.1.0`),
run as `DAIMYO_SERVER=https://daimyo.home.shdr.ch DAIMYO_ORG=qa DAIMYO_TOKEN=<fresh> …`.

Objects created (all labelled `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`): `Project h-quota` (`quotas.concurrentTasks: 1`),
`Agent h-quota-echo` (project `h-quota`, echo image, 250m/512Mi/1Gi), `Agent h-chat` (claude-code, moira/flash, `budgetUsd 0.25`, `maxTurns 4`,
500m/1Gi/1Gi, sessions enabled), `Workflow h-flow`, `SandboxClass h-shell`, `Policy h-smoke-workflows`, and the disposable namespace `h-conf`
(SA `h-conf`, namespace-admin RoleBinding, copied `daimyo-gitlab-registry` secret) for the conformance run.

Interruption: the GitLab registry answered 502 from ~11:40Z (operator `registry-database import`), so nothing could be pulled;
`conformance --runtime kubernetes` (D-H20) had to wait for it. Node-cached images (echo-agent, sandbox-shell, harness) let every other check run.

### Re-run checks

| Defect | Check | Result | Evidence |
|---|---|---|---|
| D-H1 | `POST /mcp initialize` at the public URL | **PASS** | 200, `serverInfo {rmcp, 3.5.1}`, protocolVersion `2025-06-18`, caps `{"tools":{}}`; was `403 "Host header is not allowed"` |
| D-H1 | stateless: no session id, any replica answers | **PASS** | no `Mcp-Session-Id` on any response; `tools/list` and `tools/call agents_list` (17 agents) succeed in requests that never saw an `initialize`; official `mcp` client: initialize + `list_tools` (20) + 7 `call_tool`s + `task_get` all OK, transport session id `None` |
| D-H1 | both replicas serve the same session-less requests | **PASS** | per-pod port-forwards: `6t8lw` and `nzmz4` each answer `initialize`/`tools/list` (200, 5203-byte tool doc); public-URL traffic over 15 min logged 17 `/mcp` 200s on `6t8lw` + 18 on `nzmz4`, **0** "Session not found" |
| D-H1 | Host allow-list | **PASS** | `Host: daimyo.home.shdr.ch` → 200, `Host: localhost:18082` → 200, `Host: evil.example.com` → `403 Forbidden: Host header is not allowed` (rebinding protection kept). Through the edge a foreign Host is answered by Caddy (`server: Caddy`, 200, `content-length: 0`) and never reaches Daimyo |
| D-H1 | verbs and auth | **PASS** | `GET`/`DELETE /mcp` → 405 `allow: POST`; no token → 401 problem + `WWW-Authenticate: Bearer resource_metadata="…/.well-known/oauth-protected-resource"` |
| D-H2 | task create in a project the agent is not in | **PASS** | `POST /v1/orgs/qa/projects/wrongproj/agents/echo/operations/say/tasks` → 404 `not-found` problem (was 200 + a running task); `echo` (project `qa`) under path project `h-quota` → 404; the matching pair admits (`01M4JRXJ15E61HNXXCDR0CA9MV`, `project: h-quota`, succeeded) |
| D-H3 | `approval_resolve` schema | **PASS** | advertised `properties [approvalId, decision, values]`, `required [approvalId, decision]`, no `taskId`; calling with `taskId` → isError 422 "the tool arguments do not match the schema"; end to end: `workflow_start h-flow` → run `01M4JT1MCJ48B4WXKYECSJ6NXF`, `approvals_list {assignee:me}` → `01M4JT228C3K66QDM482BDRRHY`, `approval_resolve {approvalId,…}` → resolved, run succeeded with `output.review.output.values.notes = "mcp-r2"` |
| D-H3 | no schema/handler drift | **PASS** | `agents_list`, `agent_get`, `task_get`, `approvals_list`, `sessions_list`, `workflow_run_get` called with exactly their advertised arguments: none answered "missing field" |
| D-H4 | the principal is per request | **PASS** | after a qa `initialize`: `tools/call` with `X-Daimyo-Org: personal` → 401, with no org header → 401, with a bad bearer on the same connection → 401 (the preceding request returned 17 agents); `agents_list {org:"personal"}` as a qa principal → `{"agents":[]}` |
| D-H5 | concurrent SSE readers | **PASS** | task `01M4JSD1086926PDJPJ28KG178` (sleepMs 25000), 3 readers 0.3 s apart: `w1=w2=w3=[1,2,3,4,5]` (was `[1,2,3,4,5] / [1,3,4,5] / [1,4,5]`); a later solo reader gets the same 5 |
| D-H5 | task resume | **PASS** | `?after=3` → `[4,5]`; `?after=5` and `Last-Event-ID: 5` on the ended task → no events and the stream closes in 0.1 s (was an open, silent connection) |
| D-H5 | workflow-run re-reads and resume | **PASS** | run `01M4JRXJ84G206VDZY829TX8DC`: three consecutive reads each returned `[31,32,33,36,37]` (was 0 events for ≥60 s); `?after=N` returned the exact suffix for every N ∈ {31,32,33,36,37}; `Last-Event-ID` identical; no JetStream 10012 in the server log; after the run ended the log is `[31,32,33,36,37,81,82]`, `?after=82` → empty + closed in 0.1 s, `?after=31` → `[32,33,36,37,81,82]` |
| D-H6 | sandbox read of a missing file | **PASS** | sandbox `01M4JSQZAGYFQZGTXBY8MKSSRD`: `GET …/files/nope.txt` → 404 problem "path nope.txt not found in the sandbox" (was 200 + HTTP/2 `INTERNAL_ERROR`) |
| D-H6 | directory / traversal / archive | **PASS** | `GET …/files/dir` → 422 "dir is a directory, not a file" (was 200, 0 bytes); `…/files/..%2F..%2Fetc%2Fpasswd` → 422; `GET …/archive?path=does-not-exist` → 404 problem (was an aborted chunked body); `PUT …/archive` with a non-tar body → 422; valid tar roundtrip OK; reads after `DELETE` → 409 problem in 0.1 s |
| D-H6 | MCP and ctl views | **PASS** | `sandbox_read_file` of a missing file → isError with the 404 problem (was 503 "exec failed: command exited with status 1"); `daimyoctl sandbox cp <id>:/workspace/nope.txt …` → `error: the api returned 404 Not Found: {problem}` (was "the response body could not be read") |
| D-H7 | workflow-run start route | **PASS** | `POST /v1/orgs/qa/projects/qa/workflows/h-flow/runs` → 200 run `01M4JRXJ84G206VDZY829TX8DC` (was 404, empty body); replay with the same key → the same run; the old `…/workflows/h-flow/tasks` → 404 |
| D-H7 | OpenAPI covers every route | **PASS** | `GET /v1/openapi.json` (3.1.0, 41 paths) documents all 36 mounted paths, incl. `/v1/orgs/{org}/agents/{agent}`, `/v1/tasks/{id}/artifacts/{name}`, `/a2a/{org}/{project}/{agent}`(+card), `/mcp`, `/.well-known/oauth-protected-resource`, `/v1/orgs/{org}/datasets`, `…/workflows/{workflow}/runs`; see D-H26 for the one stale entry |
| D-H8 | extractor rejections are problems | **PASS** | 400 malformed JSON (+`errors:[{in:"body"}]`), 415 no Content-Type, 422 missing `input`, 400 `state=bogus` / `limit=abc` / `limit=-1` / sessions `state=bogus`, 404 unparsable path (`/v1/tasks/not-a-ulid`), 422 sandbox `{"klass":…}`, 422 attestation `result:"maybe"`, 413 a 3 MiB body ("Failed to buffer the request body: length limit exceeded") — every one `application/problem+json` with `type …/invalid-input` (or `not-found`) and a matching body `status` |
| D-H8 | garbage cursors | **FAIL (residual, minor)** | `GET /v1/tasks?org=qa&cursor=garbage&limit=2` → 200 with the first page; the cursor is still silently ignored (no `invalid-input`) |
| D-H9 | unknown agent / endpoint | **PASS** | `…/agents/nope-agent/operations/say/tasks` → 404 `not-found`; `endpoint:"nope"` → 404 `not-found` (both were 409 `revision-not-ready`) |
| D-H10 | invalid artifact/dataset names | **PASS** | `GET …/artifacts/bad%20name` → 422, `…/artifacts/..%2F..%2Ftask.json` → 422, `GET …/datasets/h%20bad` → 422, `…/datasets/..%2F..%2Fsecret` → 422 (all were 503 `unavailable`) |
| D-H11 | dataset JSON Lines validation | **PASS** | `PUT …/datasets/h-r2-bad` with `not json\n` → 422 `invalid-input` (was 200); valid JSONL → 200 `{"name":"h-r2-good","size":18}` and a byte-identical GET; the new `GET /v1/orgs/qa/datasets` lists it (`nextCursor null`) |
| D-H11 | attestation validation | **PASS** | `imageDigest:"x"` → 422, `contract:"v9"` → 422, `imageDigest:"sha256:ABC"` → 422 (the first two were stored as `pass` rows in the first pass); no bogus row was created this time |
| D-H12 | client (uuid) contextIds | **PASS** | `message/send` to `/a2a/qa/qa/h-chat` with `contextId 90ee24a5-1ddd-4af4-9d9f-7fcac91bd5fb` (was `-32602 "must be a 26-character ULID"`) → task `01M4JTZCM6SRDN8VEF1ZG1K2M3` carrying that contextId; `a2a_contexts` holds one row (org `qa`, agent `h-chat`, principal smoke) → session `01M4JTZCG52D1AYXTVQRYH183N`; a second message on the same id queued turn 2 on the same session (`nextTurn 3`); `tasks/get` echoes the client uuid |
| D-H12 | `message/stream` on a session turn | **PASS** | 200 `text/event-stream` (was `application/json`, zero frames): 6 frames, all valid `SendStreamingMessageResponse`, all carrying the client uuid — `task` (working) → `status-update … final:false` ×4 → `status-update completed final:true`; the streamed turn `01M4JV177HF7HFK3597NPRHGQ3` succeeded with `{"text":"GAMMA"}` |
| D-H12 | session regressions | **PASS** | all five turns succeeded: ALPHA/BETA (uuid ctx), GAMMA (stream), DELTA (a real session ULID as ctx), EPSILON (no ctx → one-shot, contextId = task id) |
| D-H13 | a quota rejection does not consume the key | **PASS** | with `Project h-quota` (`concurrentTasks: 1`): `01M4JS5BSZ8VQ0W31DG5P39FCH` (sleepMs 120000) took the slot; the next create with key `h-17b15378bbe943f9b98db227d1f661ab` → 429 `quota-exceeded` "1 project tasks are active, the limit is 1" + terminal row `01M4JS5BWBAB4FTQA63Y3J58GW` (`failure_reason=limits`); after canceling the slow task the **same key** admitted a new task `01M4JS5C573DGKGGXWRY4QV26V` which succeeded, and `idempotency_keys` now binds that key (principal `user:service-account-daimyo-smoke`, `request_hash c11814db…`) to the new task, not the rejected one |
| D-H13 | key binding | **PASS** | the same key with another body → 422 `idempotency-key-reused`; the same key and body → 200 and the same task id (first pass: a rejection was replayed as the `rejected` task) |
| D-H14 | cross-org lists need `?org` | **PASS** | `/v1/tasks`, `/v1/approvals?assignee=me&state=open`, `/v1/sessions` → 422 `invalid-input` problem with `"reason":"org-required"` and detail "pass ?org=<org>…" (were 401 `unauthenticated`) |
| D-H15 | parse error code | **PASS** | body `{not json` → `{"code":-32700,"message":"the body is not JSON"}` (was `-32600`) |
| D-H15 | request ids are echoed | **PASS** | success (id 42), `-32001` task of another agent (id 43, was `"id": null`), `-32601` unknown method (id 7), `-32602` no params (id 11), string id `"string-id-1"` |
| D-H15 | card security schemes | **PASS** | the `echo` and `h-chat` cards declare `securitySchemes.bearer = {type: http, scheme: bearer, bearerFormat: JWT}` + `security: [{"bearer": []}]` and still validate as `a2a.types.AgentCard` (protocolVersion 0.3.0, `capabilities.streaming true`) |
| D-H16 | `session_send` reports its wait | **PASS** | on a cold session `wait:true` returned after 30.2 s with `waited:true, timedOut:true` and the turn `01M4JVBEM33TDZGSYX2YA7NE1Y` still `pending` (it later succeeded with `{"text":"PING"}`); on a hot session it returned in 9.8 s with `timedOut:false` and the succeeded task; the tool description says "…or 30s pass (then timedOut is true)"; `sessions_list` advertises `state enum [hot, cold, closed]` |
| D-H18 | `daimyoctl chat` | **PASS** | built from main on Coder; `printf '…ONE.\n…TWO.\n' \| daimyoctl chat qa/qa/h-chat.ask --idle-ttl 5m` → session `01M4JWRXFZKRK3HYCHTKD8AW1Y` hot, turn 1 `01M4JWRXNZCB67P6NE0X7RVPJT` events → `{"text":"ONE"}` succeeded, turn 2 `01M4JWSNV1AV6WKCF6CJQQ4NT1` → reasoning + `{"text":"TWO"}` succeeded, `session … is closed` at EOF, exit 0 in 40 s (was 422 `"prompt" is a required property` and a session left hot) — the field now comes from the operation's schema. `--session 01M4JXZZ4SBV4ASP6CNB2DTE1V` (a session created over REST) → turn `01M4JY0R5RJVC14MDDFR8TZDES` `{"text":"FOUR"}` succeeded, closed at EOF, exit 0 in 42 s. `--field text` (forcing the old field) → 422 problem, the session is created **and closed** on error, exit 1. `chat qa/qa/echo.say` → 422 problem "agent echo does not serve sessions", exit 1 |
| D-H19 | `sandbox cp <id>:/workspace/…` | **PASS** | documented form works both ways: upload `local.txt → <id>:/workspace/c/local.txt` (exit 0), download back (`hello-r2`), `--recursive dir → <id>:/workspace/dir2` and back (`diff -r` identical); the relative form `<id>:c/rel.txt` still works; `<id>:/etc/passwd` → `error: the sandbox path /etc/passwd is outside /workspace; use <id>:/workspace/<path>` (exit 1); `sandbox exec` streams stdout/stderr and exits 1 with "command exited 3"; `sandbox rm` → "deleted", again → 409 problem |
| D-H20 | `conformance --runtime kubernetes` | **FAIL (partly fixed)** | the empty-sidecar-image cause is gone: with the Coder-built ctl (`--sidecar-image …daimyo-sidecar:e7be2e6e…`) the kit creates pod `daimyo-conformance-01m4jxz9x7fw23a0x6tqjw2b5p` in `h-conf` — both containers pull, both start, the agent answers `/readyz` 200 to the kubelet probe (first pass: `start: fail — spec.containers[1].image: Required value`). The run still cannot finish: exit 1 with `readiness`, `agent-card`, `stream:say`, `status`, `cancel`, `resubscribe` all `fail` ("http error: error sending request for url (http://127.0.0.1:37597/…)"), `events` `skip`, only `secrets-env`/`secrets-files` pass. Two causes seen: the **fake sidecar dies at once** — `{"message":"sidecar failed","error":"reading grants file /grants/grants.json: No such file or directory (os error 2)"}` (the kit mounts no grants Secret, so ports 15001/15003 never serve) — and the kit's port-forward never delivers a request although the agent is listening (run 1: kubelet probe `connection refused` for the first seconds, then the pod was killed at the 120 s readiness deadline). Note also: a dev build's default sidecar tag is `daimyo-sidecar:0.1.0`, which does not exist in the registry (tags are 40-hex SHAs + `main`), so `--sidecar-image` is mandatory outside CI; the CI image bakes `DAIMYO_GIT_SHA` (Dockerfile ARG, `.gitlab-ci.yml:341`) and defaults to its own commit tag, which does exist |
| D-H21 | `/metrics` is not public | **PASS** | `GET https://daimyo.home.shdr.ch/metrics` → 404 with an empty body, unauthenticated and with a token (was 200 with every org's names/agents/spend); `svc/daimyo-api:9090/metrics` → 200 Prometheus text, 14 `daimyo_*` families incl. the new `daimyo_nats_up` (the labelled §15.4 families appear once they have data: `daimyo_admission_rejections_total` after the 429 above) |
| D-H22 | unknown-org issuer endpoints | **PASS** | `/orgs/nope-org/.well-known/openid-configuration` and `/orgs/nope-org/jwks.json` → 404 `not-found` problem "organization nope-org does not exist", no `bao.home.shdr.ch`/transit URL anywhere in the body (were 200 and a 503 leak); the known org still answers 200 (issuer `https://daimyo.home.shdr.ch/orgs/qa`, one P-256 JWKS key) |

### Behaviour that changed since the first pass (intentional, re-verified)

| Change | Evidence |
|---|---|
| Artifacts are refused once the task ended (f385014 "no late artifacts"); the first-pass row H1.artifacts.put/get is obsolete | PUT while the task ran → 200 `{"key":"tasks/qa/echo/2026/10/01M4JW6ENBMS96YC8K1RQXKX5P/artifacts/live.txt","size":21}` and a byte-identical GET; after it succeeded → 409 `conflict` "artifacts are accepted only until the task ends"; the artifact stays readable |
| `GET /v1/orgs/{org}/agents/{agent}` is documented and answered as a one-item page (4b2ff06 gave it its own handler) | 200 `{"items":[{name: echo, project: qa, revisions: 1…}],"nextCursor":null}`; `h-quota-echo` → `project: h-quota`; unknown agent → 404 problem |
| A dataset list route exists | `GET /v1/orgs/qa/datasets` → 200 page of `{name,size,updated}` |
| Workflow-run SSE ids are stream-wide JetStream sequences, not per-run 1..N | `31,32,33,36,37,81,82` for one run; resume by position works (D-H5) |
| Idempotency keys are principal-scoped and bound to a request hash | `idempotency_keys` PK `(org_id, scope, principal, key)` + `request_hash`; a reused key with another body → 422 `idempotency-key-reused` |

### New defects found in the re-run

| ID | Severity | Title |
|---|---|---|
| D-H24 | major | `POST /v1/sessions/{id}:close` (and MCP `session_close`) commit the closed state but never answer, and the session pod is left running |
| D-H25 | major | A session turn can end `state=lost` with a healthy pod: the supervisor has "no transition from running on CancelDone" and retries forever |
| D-H26 | minor | The OpenAPI document still advertises `/metrics`, which the API host now answers with 404 (it moved to the metrics port) |
| D-H27 | minor | Unmatched routes answer a bare 404 (empty body, no `Content-Type`) instead of an RFC 9457 problem (§16) |
| D-H28 | major | Saving the session workspace on close always fails (`sidecar exited 1`), so `workspaceRef` stays null and §11a.2 snapshots never exist |

**D-H24** — repro (4 independent cases, all with `Agent h-chat`, org `qa`):

| Session | Close call | Answer | Store afterwards | Pod |
|---|---|---|---|---|
| `01M4JTZCG52D1AYXTVQRYH183N` (A2A-minted, 5 turns) | REST `:close` | none — client `ReadTimeout` after 60 s | `closed`, `endedAt 12:02:13.68Z` | `task-01m4jtzcg52d1ayxtvqryh183n` still `Running` 24 min later |
| `01M4JVBEEWJZDTT52GZGB5EKVV` (MCP session, 3 turns) | MCP `session_close` | none — `ReadTimeout` after **300 s** | `closed`, `endedAt 12:09:50.89Z` | `task-01m4jvbeewjzdtt52gzgb5ekvv` still `Running` 18 min later |
| `01M4JW1TEJGQ0S7C1EGGZ113SP` (1 turn) | REST `:close` | none — `ReadTimeout` after 150 s | `closed`, `endedAt 12:24:05.44Z`, `workspaceRef null` | pod still `Running` |
| `01M4JWF1PTXB1TXZ6GK27P14WQ` (**no turn at all**) | REST `:close` | none — `ReadTimeout` after 150 s | `closed` | pod still `Running` |

A second `:close` on the same session answers `409 conflict` in 0.1 s, so the hang is in the first close's teardown path, not in authorization or the store.
Neither server replica logs an `http request` completion line for the close, nor any WARN/ERROR about the workspace or the teardown; the only nearby lines are
`session supervision failed, retrying … lost its lease` (12:07:45Z) and the D-H25 line below. `crates/daimyo-engine/src/session/mod.rs:582` awaits
`supervise::release_closed` **after** `tx.commit()`, and `release_closed` (`supervise.rs:1348`) awaits `save_workspace` →
`deps.backend.exec_in_sidecar(["snapshot","--url",…,"--dir","/workspace"])` with no timeout before `tear_down_pod`, which matches every observation
(the row is closed, no workspace key is recorded, the pod is never deleted, the response never comes). It is intermittent, not universal: five other closes
answered — `01M4JWRXFZKRK3HYCHTKD8AW1Y` (daimyoctl, 2 turns) 200 in 2.9 s, another tester's `01M4JWY193VT293HQHEKDJAJGC` 200 in 2.8 s, two `--field text`
sessions in ~1 s, and two turn-less sessions closed 30 s after creation (curl 4.5 s, httpx 5.1 s); closing 5 s after creation answers in 0.2 s and the pod is
gone a minute later. Every answering close logged WARN `saving the workspace on close failed … backend handle: sidecar exited 1` (D-H28) and then tore the pod
down; the four hanging ones logged nothing at all and their pods were still `Running` 24–50 min later (one later went `0/2 Error`). Two of the four had a
supervision failure logged before the close (`lost its lease`, `no transition from running on CancelDone`), and both replicas log workspace-save attempts for the
same session, so the supervisors contend for the lease. Impact: a session client can hang forever on close (any HTTP client timeout), and each hung close leaks a
running harness pod (500m/1Gi) — 4 leaked pods in `qa-tasks` during this re-run. Suspected component: `daimyo-engine` `session::close` → `release_closed` →
`save_workspace`/`exec_in_sidecar` awaited with no timeout, plus session supervisor lease contention across the two replicas.

**D-H25** — session `01M4JW1TEJGQ0S7C1EGGZ113SP`, turn `01M4JW1TJGMDVBHS1P986RGFEE` (created by `POST …/agents/h-chat/sessions` with
`message {"prompt":"Reply with the single word CLOSE."}`): events `admitted` 12:19:29Z → `starting` → `running` 12:19:30Z → the task ends
`state=lost`, `failureReason=lost`, `endedAt 12:19:59.80Z`, `result null`, while its pod `task-01m4jw1tejgq0s7c1eggz113sp` stays `Running` and healthy
(`agent` ready, 0 restarts, sidecar proxying model calls until 12:08Z… i.e. the harness never reported a failure). The server logged at 12:19:59.859Z:
`{"message":"session supervision failed, retrying","session":"01M4JW1TEJGQ0S7C1EGGZ113SP","error":"no transition from running on CancelDone { deadline: false }","attempt":1,"backoff":"250ms"}`.
A second session (`01M4JVBEEWJZDTT52GZGB5EKVV`) logged `error: "session … lost its lease"` the same way. Impact: a session turn's answer is lost
(the client sees `lost`, no result) and the supervision loop never settles. Suspected component: `daimyo-engine` session supervision
(`session/supervise.rs` state machine + lease handling), not the API layer.

**D-H26** — `GET /v1/openapi.json` lists `/metrics` (from `routes/openapi.rs:79`) although `routes/mod.rs` no longer mounts it on the API router (ba819b5):
`GET https://daimyo.home.shdr.ch/metrics` → 404, and the metrics port does not serve the document (`:9090/v1/openapi.json` → 404). A generated client therefore
advertises an endpoint that cannot be called on either host.

**D-H27** — `POST /v1/orgs/qa/projects/qa/workflows/h-flow/tasks` (the route bd083cb removed) → `404`, `Content-Type` absent, empty body; the router has no
fallback, so every unmatched path escapes §16's "API errors are RFC 9457 `application/problem+json`". Same for `GET /metrics` (404, empty).

**D-H28** — every close that answers logs, on both replicas, `{"message":"saving the workspace on close failed","session":"01M4JWRXFZKRK3HYCHTKD8AW1Y",
"error":"backend handle: sidecar exited 1: {\"name\":\"TracerProvider.GlobalSet\",…}{\"message\":\"otlp exporter installed\",…}\n","level":"WARN",
"target":"daimyo_engine::session::supervise"}` (12:32:35Z, 12:32:36Z, and for another tester's session at 12:35:28Z/29Z). The sidecar's one-shot `snapshot`
run therefore exits 1 with only its telemetry preamble on stdout, the engine logs and carries on, and the session row keeps `workspaceRef: null` /
`checkpoint: null` (observed on all 9 sessions of this re-run). §11a.2's "save the workspace on close" never produces an object, so a cold start can never
restore it. Suspected component: `daimyo-sidecar snapshot` (or the arguments/environment `supervise::save_workspace` passes it) — the same invocation the
conformance kit's fake sidecar dies on for a missing `/grants/grants.json` (D-H20).

### Re-run cleanup

Deleted: the 4 leaked session pods `task-01m4jtzcg52d1ayxtvqryh183n`, `task-01m4jvbeewjzdtt52gzgb5ekvv`, `task-01m4jw1tejgq0s7c1eggz113sp`,
`task-01m4jwf1ptxb1txz6gk27p14wq` in `qa-tasks`; `Agent h-chat`, `Agent h-quota-echo`, `Workflow h-flow`, `SandboxClass h-shell`, `Policy h-smoke-workflows`,
`Project h-quota`; the disposable namespace `h-conf` (SA, namespace-admin RoleBinding, copied `daimyo-gitlab-registry` secret, conformance pods/ConfigMaps);
the scoped `h-conf` ServiceAccount token and its kubeconfig on Coder (`/tmp/h-ctl2/kubeconfig`); S3 `s3://daimyo-qa/datasets/h-r2-good` and the artifact
`tasks/qa/echo/2026/10/01M4JW6ENBMS96YC8K1RQXKX5P/artifacts/live.txt`. All 3 h-shell sandboxes were deleted through the API during the run
(`01M4JSQZAGYFQZGTXBY8MKSSRD`, `01M4JT24KZFK0DKQ7BP4SHE20E`, `01M4JTPYP81QAJS2D8BD84WYQ5`); every h-chat session is `closed`; both workflow runs
(`01M4JRXJ84G206VDZY829TX8DC`, `01M4JT1MCJ48B4WXKYECSJ6NXF`) are `succeeded`; no attestation row was created this time (all three invalid posts were refused).
Left behind, as normal history: the task/session/workflow-run rows and their event archives, and the Coder build tree `~/src/daimyo/target` (gitignored) with
`target/debug/daimyoctl`.

---

## Stabilization re-test 2026-10-10 (280b110)

Tester: StabHI. Venue: prod org `qa` (`https://daimyo.home.shdr.ch`), server image `daimyo-server@sha256:ad56e4ae…` (commit `280b110`), both replicas `daimyo-server-84c8997969-*` up. Principal `user:service-account-daimyo-smoke` (fresh `/tmp/daimyo-token.sh` tokens). daimyoctl: built on Coder from `280b110` with `DAIMYO_GIT_SHA=280b11081fd18ba24b606ad2aedf21dc58ac38c2` (`nix develop --command bash -c 'SQLX_OFFLINE=true cargo build --bin daimyoctl'`, `target/debug/daimyoctl`); the in-cluster runs used the registry image `daimyoctl:280b11081fd18ba24b606ad2aedf21dc58ac38c2` (digest `sha256:bf4ef64c…`). Objects created (all labelled `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`, all deleted — see Cleanup): Agents `shi-rev`, `shi-sess`; disposable namespace `shi-conf`.

| Item | Check | Result | Evidence |
|---|---|---|---|
| D-H8 residual: garbage cursors (a158a62) | `cursor=garbage` on every list that pages | **PASS** | `/v1/tasks?org=qa&cursor=garbage&limit=1`, `/v1/sessions?org=qa&cursor=garbage&limit=1`, `/v1/approvals?org=qa&assignee=me&state=open&cursor=garbage&limit=1`, `/v1/orgs/qa/datasets?cursor=garbage&limit=1` each answer **422 `application/problem+json`** `invalid-input`, detail `cursor "garbage" is not one a previous page returned` (were 200 with the first page). A real cursor round-trips: `?limit=1` on `/v1/tasks` returns opaque `nextCursor=azE6MDFNNEtFTUY0…` and the next page with it is 200 with one item. Attestations do not page (query is only `?image=`), so there is no cursor there |
| D-H7 residual: 404 fallback (a158a62) | unmatched routes are problems | **PASS** | `GET /v1/nope`, `GET /v1/workflows`, `GET /mcp2`, `GET /v1/orgs/qa/agents/echo/nope` each answer **404 `application/problem+json`** `not-found` with detail `no route for GET <path>` (were an empty body with no content-type) |
| OpenAPI query parameter locations (a158a62) | every `in: path` parameter names a `{segment}` | **PASS** | `GET /v1/openapi.json`: OpenAPI 3.1.0, 40 paths, **0** parameters declared `in: path` whose name is absent from the path template (was 24 query parameters documented as path parameters, breaking generated clients) |
| D-H21 / D-H26: `/metrics` absent from the API | public host and the document | **PASS** | `GET https://daimyo.home.shdr.ch/metrics` and `/v1/metrics` → **404** both unauthenticated and with a token; the OpenAPI document contains no `/metrics` path; `svc/daimyo-api:9090/metrics` → 200 Prometheus text |
| MCP org resolution (a158a62) | `?org=`, task-token `iss`, unique issuer | **PASS** | `POST /mcp?org=qa` with no `X-Daimyo-Org` header → 200 and `agents_list {org:qa}` returns the qa agents (18); the header form still works. A request naming **no** org also resolves: the smoke token's issuer (`https://auth.shdr.ch/realms/aether`) is trusted by exactly one org whose `requiredClaims` the token satisfies (`qa`; `personal` requires `preferred_username=shdrch`, which this token lacks), so the unique-issuer fallback authenticates it — `tools/list` 200. `seven30` trusts a different issuer, so the token cannot be ambiguous. The task-token `iss` path is the same code (`task_token_org` strips `<public base>/orgs/<org>`); not exercised live, no task token was minted for this probe |
| A2A/MCP session turn trigger kinds (a158a62) | the turn's `tasks.trigger.kind` names the surface | **PASS** | on my own session agent `shi-sess` (echo image, sessions enabled): REST `POST …/sessions` turn `01M4KDANYFKJD0VFNSYZ39HRNX` → `{"kind":"api"}`; A2A `message/send` with a client `contextId` turn `01M4KDCEY948PCTY9G5XPZ597Y` → `{"kind":"a2a"}`; MCP `session_send` turn `01M4KDGQEZYXKYJKH11VVFZWMX` → `{"kind":"mcp"}`. All three turns `succeeded`. (Earlier turns on `se-echo` were closed immediately after Main's note that it belongs to another tester) |

### Cleanup (H)

Deleted: Agent `shi-rev`, Agent `shi-sess` (their revisions retired on delete — see the I section); namespace `shi-conf` (conformance Jobs, SA `shi-conf`, namespace-admin RoleBinding, copied `daimyo-gitlab-registry` pull secret, ConfigMaps). Sessions closed before deletion: `01M4KDCERKA8YM0KFG86K6AZVW`, `01M4KDDNP1E6RHVGEFXA1R65K1` (200), and the ones opened earlier on `se-echo` (`01M4KD792CG46PFCVHWYM48NES`, `01M4KC933GC0XMCM85KZQHZ82Q`, `01M4KCBQHZ1JKAG84AHPDDVDJP`, `01M4KC99P1CTKEBK7365HJTPGJ`; `01M4KCW7ENS6EQ2EWH9V6NXDTB` was already closed). Coder: `/tmp/shi-token`, `/tmp/shi-ctl.tgz`, `/tmp/ctl-build.log` removed. Left as normal history: the task and session rows and their event archives.
