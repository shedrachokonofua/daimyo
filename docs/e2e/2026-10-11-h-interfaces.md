# E2E campaign 2 — Area H: interfaces (spec §14, M7/M8 additions)

Tester: TestH. Date: 2026-10-11, roughly 05:39–06:05 UTC. Venue: prod org `qa` (`https://daimyo.home.shdr.ch`), main `c3244e3` images, chart `3c85bf7`. Principal: `user:service-account-daimyo-smoke` (token from `/tmp/daimyo-token.sh`, re-minted every ~3 min; no token is recorded here).

Clients: raw httpx (REST, SSE, raw MCP JSON-RPC, raw A2A JSON-RPC) from the Mac, `/tmp/daimyo-h2/*.py`, every call logged to `/tmp/daimyo-h2/calls.jsonl` (local, not committed). daimyoctl: image `registry.gitlab.home.shdr.ch/so/daimyo/daimyoctl:c3244e3f21bf151e2856b6db905c2dd8dedbb417` via docker `--platform linux/amd64`, `DAIMYO_SERVER=https://daimyo.home.shdr.ch DAIMYO_ORG=qa DAIMYO_TOKEN=<fresh>`. The campaign's daimyoctl ran with bind mounts under `$HOME` (Docker Desktop does not share `/tmp`).

Objects (all `h2-` prefixed; CRs labelled `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`):
- CR `Agent h2-ticker` (echo image, `say`, schedule `h2-yearly` cron `0 0 1 1 *` UTC, input `'{"text": "h2 " + scheduledAt}'`, models grant `moira/flash` budget 0.25). Ready=True/Valid. Deleted at the end.
- CR `Agent h2-sess` (echo image, `say` with `text` schema, `sessions: {enabled: true, idleTtl: 10m, maxLifetime: 1h}`). Ready=True/Valid. Deleted at the end.
- No model-using task was started: all agent work ran on echo; the only model-capable path touched was rejected before admission (dream with `since: banana`). Positive dreams and tool approvals were not run (see Blocked).

## How results were classified

The raw harness output had 172 PASS, 40 FAIL, 17 INFO. Most FAILs were harness mistakes (wrong paths, bodies, key names) or were superseded by a later re-run; these are listed under "Harness corrections". The FAILs that survive reclassification are the defects below. Per-check results use the reclassified outcome.

---

## H-R. REST, M7/M8 routes (§11c, §8.7, §9.4, §11.5, §12.6, §14.1)

### Auth: no token and garbage token on all new routes
| ID | Check | Result |
|---|---|---|
| H-A.none | 35 M7/M8 routes (files, memory-stores, memories, versions, restore, dreams, schedules, scripts, script-calls, fork, tool-approvals, tool-calls, approvals resolve/list): no `Authorization` | PASS: every one `401 application/problem+json` `unauthenticated` |
| H-A.garbage | garbage bearer on `/v1/orgs/qa/files` | PASS: 401 problem |

### Not found (404 problem+json)
| ID | Request | Result |
|---|---|---|
| H-NF.org.* | `GET/DELETE /v1/memory-stores/h2-nope?org=qa`, memories, one memory doc, versions, restore, `:search`, `:dream`, dream `GET/:approve/:deny` with unknown ids | PASS: 404 problem |
| H-NF.files | `GET/DELETE /files/users/nobody/x`, `:complete` on it | PASS |
| H-NF.sched | `:pause` unknown name, `:pause` unknown owner, `:resume` with `kind: workflow` on an agent owner, `:run-now` unknown owner | PASS (404 problem) |
| H-NF.fork | `POST /v1/sessions/<unknown>:fork` | PASS |
| H-NF.tool | `POST /v1/tasks/<unknown>/tool-approvals`, `GET …/tool-approvals/<x>`, `POST …/tool-calls`, `POST /v1/approvals/<unknown>:resolve` | PASS |
| H-NF.scripts | `:save` unknown run, `script-calls` unknown run, `workflows/h2-nope/runs` | PASS (D-H7 route check: `…/workflows/{w}/runs` exists and answers with a problem) |
| H-NF.noorg | memory-store routes without `?org=` | INFO: 422 `invalid-input` "this request names no organization: pass ?org=<org>". Spec gives no org in these paths; OpenAPI lists `org` as a query. Consistent with `/v1/tasks` only if the error is documented |

Note: `GET /v1/memory-stores/{store}` and the memories/versions/dream routes need `?org=` (spec §14.1 is silent). Without it the error is 422, not 401.

### Validation and extractor errors
| ID | Request | Result |
|---|---|---|
| H-VAL (14 cases) | `files expiresAt 2999` → 422; `key` with `%2e%2e`, leading `/`, whitespace, no prefix, 1100 bytes → 422; `memory-stores name "Bad Name!"` → 422; missing `project` → 422; `:search {}` → 422; `:dream since banana` → 422 (no run started); `pause kind pipeline` → 422 `kind must be "agent" or "workflow"`; scripts `{}`, `language: ruby`, bad `name` → 422 problem | PASS for the cases returning problem+json |
| H-VAL.extractor | `POST /files` malformed JSON → **400 text/plain**; no Content-Type → **415 text/plain**; `contentType: 5` → **422 text/plain**; `:complete {}` and `{sizeBytes:"x"}` → **422 text/plain**; `schedules :pause` without `kind` → **422 text/plain**; empty body on `:pause` → **400 text/plain** | FAIL: defect H2-08 (campaign 1 D-H8, still open on every new route). `workflow-scripts:run` malformed JSON and memory `:search` malformed JSON are problem+json (PASS) |
| H-VAL.wfname | `workflow-scripts:run` with `name: "Bad Name"` | FAIL: accepted, 200, Workflow `Bad Name` created (defect H2-09) |

### Opaque cursors
| ID | Check | Result |
|---|---|---|
| H-CUR.garbage | `?cursor=garbage` on files, memory-stores, approvals, sessions, tasks; `?limit=abc` on files and approvals | PASS: 422 problem for the cursor cases (`cursor "garbage" is not one a previous page returned`); `limit=abc` 422 problem |
| H-F/H-M/H-S page walks | `files` (limit=1), `memory-stores`, memory `versions` (limit=1, `[2,1]`), `sessions` (limit=1, 6 pages, created sessions found), `memories` `path_prefix`+`limit` | PASS |
| H-CUR.schedules | `GET /v1/orgs/qa/schedules` envelope | FAIL (contract gap): `{items}` only, no `nextCursor` (SchedulePage). Defect H2-14 |

### Files (§11c.2)
| ID | Check | Result |
|---|---|---|
| H-F.create | `POST /files {key: users/<sub>/h2-file-…, contentType, project, expiresAt +1h}` → `{key,url,expiresAt}` | PASS |
| H-F.put / complete | PUT bytes to presigned URL (200); `:complete {sizeBytes:12}` → 204 | PASS |
| H-F.get | `GET /files/{key}` → presigned GET; bytes `h2 file body` | PASS |
| H-F.list | `?prefix=users/<sub>/h2-file-&limit=…` finds `sizeBytes 12`, owner | PASS |
| H-F.delete | DELETE 204; GET after → 404 problem; second DELETE → 404 problem | PASS |
| H-F.expire | `expiresAt` +60 s, checked after the 5-min sweeper | PASS: 404 problem, absent from list |
| H-F.default | `POST /files {}` without key | FAIL: key is `users/user:service-account-daimyo-smoke/<ulid>`, the principal name, not `users/<sub>/<ulid>` (sub `2b1cb91a-…`). Defect H2-02 |
| H-F.other-user | `POST /files {key: users/someone-else-h2/x.txt}` | FAIL: 200 presigned PUT. Baseline (§11c.2) should deny a write into another user's prefix. Defect H2-03 |
| H-F.engine-prefix | `tasks/<id>/…` key | PASS: 422 problem (key rejected before authorization) |
| H-F.projects | `projects/qa/…` key | INFO: 200 (caller has agent::read on the project) |

### Memory (§11c.3)
| ID | Check | Result |
|---|---|---|
| H-M.store | create (200), duplicate → 409 conflict problem, get, list `limit=1` with cursor | PASS |
| H-M.doc | PUT → v1, PUT → v2; GET → `v2 body`; `?version=1` → `v1 body` | PASS |
| H-M.versions | `versions?path=plan.md&limit=1` pages `[2,1]` | PASS |
| H-M.restore | `:restore`-style `POST …/restore {path, version:1}` → v3 with v1 content | PASS |
| H-M.ls | `memories?depth=1` folds `notes/` (trailing slash on directory path) and `plan.md`; `path_prefix` + `limit=1` | PASS (INFO: directory entries carry the trailing slash) |
| H-M.traversal | `PUT …/memories/..%2Fescape.md` → 422 problem | PASS |
| H-M.search.off | `:search` on a `search:false` store → 422 problem "has no search index" | PASS |
| H-M.sync.user | user token on `:sync` (sidecar route) → 403 policy-denied | PASS |
| H-M.dream.bad | `:dream {since: "banana"}` → 422 problem before any dreamer run | PASS |
| H-M.delete | DELETE doc 204, GET → 404 problem; DELETE store 204, GET → 404 problem | PASS |
| H-M.dup | duplicate store name → 409 conflict problem | PASS |

### Durable and fork (§8.7)
| ID | Check | Result |
|---|---|---|
| H-S.create | h2-sess session with first message (`message` is the operation input) | PASS (first attempt was my body mistake; a second attempt hit the org hot-session cap, see Quota) |
| H-S.messages | two more messages (queued turns) | PASS |
| H-S.fork.at2 | `POST /v1/sessions/S:fork {atTurn: 2}` → new session, `state: cold`, `revision: r-1`, `nextTurn: 3` | PASS |
| H-S.fork.event | fork's event log starts with `daimyo.session.v1` naming `forkedFrom` and `atTurn` | PASS |
| H-S.fork.idem | same `Idempotency-Key` twice → same fork id | PASS |
| H-S.fork.bad | `atTurn` 0, 99, -1 → 422 problem | PASS |
| H-S.fork.default | no body → last turn, 200 | PASS |
| H-S.fork.closed | fork of a closed session (CLI) → 409 conflict problem `session … is closed` | PASS (spec silent; 409 is sensible) |
| H-S.close | `:close` on source and fork → 200 | PASS |

Durable resume (`durability.onLost`) is area O, not exercised here.

### Schedules (§12.6)
| ID | Check | Result |
|---|---|---|
| H-P.list | `GET /v1/orgs/qa/schedules` includes `h2-yearly` (agent, owner h2-ticker, UTC, unpaused, nextFireAt 2027-01-01) | PASS |
| H-P.pause / paused | `:pause {kind, owner}` → 200, `paused: true` | PASS |
| H-P.resume | `:resume` → 200, `paused: false` | PASS |
| H-P.runnow | `:run-now` → 200 `{runId}`; `GET /v1/tasks/<runId>` is a task on h2-ticker | PASS |
| H-P.runnow.nokey | run-now without `Idempotency-Key` | INFO: 200 (server-generated key) |
| H-P.nextfire | `nextFireAt` after pause/resume/run-now unchanged | PASS (spec: run-now does not move it) |
| H-P.pause.twice | pause of a paused schedule | INFO: 200, idempotent |

### Script workflows (§11.5)
| ID | Check | Result |
|---|---|---|
| H-Q.run | `workflow-scripts:run {source: "return {echo: input.text};", input, name}` → pending run; then succeeded with output `{echo: "h2"}` | PASS |
| H-Q.dupname | existing name → 409 conflict problem | PASS |
| H-Q.fail | script `fail('h2 boom')` → run `failed` with `failure: "workflow-runner failed"`; the step's task carries `failureMessage: "h2 boom"`; neither the run document nor its events show the reason | FAIL: defect H2-04 |
| H-Q.save.collide | `:save {workflowRunId: <failed run>, name: "h2-script-echo"}` where `h2-script-echo` already exists | FAIL: 200, and it **overwrote** `h2-script-echo`: a new `workflows/h2-script-echo/runs` run is generation 2 and fails with the `fail('h2 boom')` script. Defect H2-01 |
| H-Q.save | `:save` a run's script under a new name | PASS |
| H-Q.syntax | `return (` | INFO: admitted (200), run ends `failed` `workflow-runner failed` (no admission-time parse check) |
| H-Q.return1 | `return 1;` (non-object output) | INFO: run ends `failed` with the same generic reason. Suspected output-schema rejection (outputSchema `object`), not confirmed. Defect H2-05 |

### Tool approvals (§9.4), negative only
| ID | Check | Result |
|---|---|---|
| H-T.park.user | user token `POST /v1/tasks/<task>/tool-approvals` | PASS: 403 policy-denied (task token only) |
| H-T.audit.user | user token `POST …/tool-calls` | PASS: 403 policy-denied |
| H-T.poll.user | user token `GET …/tool-approvals/<unknown>` | PASS: 403 policy-denied |
| H-T.resolve | `POST /v1/approvals/<unknown>:resolve` | PASS: 404 problem |
| H-T.list | `GET /v1/approvals?org=qa&limit=1` → `{items, nextCursor}` | PASS |
| H-T.noorg | `GET /v1/approvals?assignee=me&state=open` (spec form) | FAIL (campaign 1 D-H14 persists, now 422 instead of 401): defect H2-10 |

Positive tool approvals (park, poll, resolve from REST/MCP/CLI, deny with note, audit) need a running harness task and are area M. Not exercised here.

---

## H-O. OpenAPI (`GET /v1/openapi.json`)
| ID | Check | Result |
|---|---|---|
| H-O.paths | every M7/M8 route mounted in `routes/mod.rs` (47 operations checked) is present with the right methods; `:resume`, `:run-now`, `:complete`, `:fork`, `:restore`, dream `:approve/:deny`, `script-calls` | PASS (campaign 1's missing agent-get, artifacts, a2a, mcp entries are now present; `/runs` path present) |
| H-O.problem | each operation documents its problem responses | FAIL (minor): e.g. `GET /v1/orgs/{org}/files` documents only 200 (no 401/403/422); `DELETE /files/{key}` only 204 (404 is returned); `POST :complete` only 204; `:resume` and `:run-now` only 200 (404 returned); `GET /v1/memory-stores/{store}` no 401/403; `POST /v1/tasks/{id}/tool-calls` no 404. Defect H2-13 |
| H-O.cursor | `cursor` parameter on list routes | FAIL (minor): schedules list has none (H2-14) |

---

## H-M. MCP (`https://daimyo.home.shdr.ch/mcp`, Streamable HTTP)
| ID | Check | Result |
|---|---|---|
| H-MCP.init | `initialize` at the public URL, protocol 2025-11-25, server rmcp 3.5.1 | PASS |
| H-MCP.stateless | no `Mcp-Session-Id`; every later request is request-scoped | PASS (spec §14.3) |
| H-MCP.tools | `tools/list`: 36 tools; all §14.3 names present; M7/M8 `memory_*`, `workflow_run_script`, `workflow_save`, `schedules_list`, `files_*`, `sandbox_delete`; every tool has a description and object schema | PASS |
| H-MCP.unknown | unknown tool → JSON-RPC error `-32602 tool not found` | PASS |
| H-MCP.badtoken | garbage token → 401 with `WWW-Authenticate: Bearer resource_metadata=…` | PASS |
| H-MCP.host | foreign `Host` header through the public URL → **200 empty** | Server guard verified separately (below). Public edge quirk, defect H2-18 |
| H-MCP.host.server | server Host allow-list via port-forward to `svc/daimyo-api`: `Host: evil.example.com` → 403 "Host header is not allowed"; `daimyo.home.shdr.ch`, `localhost:18081` → 200 | PASS |
| H-MCP.principal | per-request org: `agents_list` with `X-Daimyo-Org: personal` on a session-less client → 401 (token not valid for personal); with `qa` → lists h2-sess | PASS (campaign 1 D-H4 fixed: principal is per request) |
| H-MCP.agent_get | `agent_get h2-sess` ok; unknown → isError 404 problem | PASS |
| H-MCP.approval | `approval_resolve {approvalId: unknown}` → isError 404; `approval_resolve {taskId}` → isError 422 (schema requires `approvalId`) | PASS (campaign 1 D-H3 fixed) |
| H-MCP.approvals | `approvals_list {assignee, limit: 1}` → `{approvals, nextCursor}`; garbage cursor → isError 422 | PASS |
| H-MCP.files | `files_upload` inline base64 → stored; `files_list` (sizeBytes 9); `files_get` presigned URL serves bytes; unknown key → isError 404; invalid base64 → isError 422 | PASS |
| H-MCP.mem | `memory_write` v1, v2; `memory_read` v2 and `version: 1`; `memory_list`; `memory_versions` 2; `memory_restore` v1 → v3; `memory_search` on search:false → isError 422; `memory_delete` → ok, then read → isError 404; `memory_dream {since: banana}` → isError 422 without a run; `memory_dream_resolve` unknown → isError 404; missing `content` → isError 422 | PASS |
| H-MCP.sched | `schedules_list` includes `h2-yearly` | PASS |
| H-MCP.sess | `session_create` h2-sess; `session_send {wait: true}` → turn result, `timedOut: false` (campaign 1 D-H16 fixed); `session_events_tail` with `nextAfter`; `sessions_list` with `nextCursor` | PASS |
| H-MCP.task.files | `task_create` with `files: [{key, path}]` on h2-ticker → admitted, succeeded | PASS |
| H-MCP.task.files.missing | `task_create` with a missing file key → isError **403 policy-denied** (spec allows policy-denied or not-found; no task created) | PASS per spec (INFO) |
| H-MCP.script | `workflow_run_script {source, input, name}` → run, output `{mcp: 1}`; `workflow_run_get`; `workflow_save` | PASS |
| H-MCP.script.noinput | `workflow_run_script` **without `input`** → isError 422 "input does not match the workflow schema: null is not of type object" (REST accepts omitted input). Defect H2-06 |
| H-MCP.script.nosrc | `workflow_run_script` without `name` (generated `script-<ulid>`) | FAIL: same 422 as above (`input` missing). Defect H2-06 |
| H-MCP.sandbox | `sandbox_delete` unknown → isError 404 | PASS |
| H-MCP.lists | MCP list results use per-resource keys (`files`, `approvals`, `stores`, `memories`, `versions`, `schedules`) while REST uses `items`; cursors present except `schedules` | INFO / H2-15 (minor, consistency) |

MCP `session_send` positive turn and `task_create` with files ran on echo/h2-sess; no model call.

---

## H-C. daimyoctl (image c3244e3f…, docker linux/amd64)
| ID | Command | Result |
|---|---|---|
| H-C.agents | `agents ls -o json`; `agents get nope` → exit 1, 404 problem text | PASS |
| H-C.sched | `schedules ls` (table and JSON); `get --kind agent --owner h2-ticker h2-yearly`; `pause`/`resume`; `run-now` → `{runId}`; `pause --kind pipeline` → 422 "kind must be…"; unknown owner → "schedule agent/h2-nope/h2-yearly not found" | PASS |
| H-C.files | `files ls --prefix` (JSON and table); `files get <key> --out`; `files get` to stdout; missing → 404 problem; `files rm` ok, again → 404 | PASS |
| H-C.files.put | `files put /data/upload.txt --key users/<sub>/h2-cli-up.txt --project qa` → exit 1 "the api returned 422 … key has an empty, . or .. segment"; the POST `/files` **succeeded** (200) and left an orphan row (`sizeBytes null`); no complete/PUT logged. Same with no `--key` (default key path, row `users/user:service-account-daimyo-smoke/…`) | FAIL: defect H2-07 |
| H-C.mem | `memory edit h2-cli plan.md --from …` (v1); `memory ls` (JSON, table `--depth 1`); `memory cat` (v1 via `--version 1`); `memory log --path`; `memory restore h2-cli plan.md 1` → v2 | PASS |
| H-C.mem.dream | `memory dream approve <unknown>`, `dream deny <unknown>` → 404 problem | PASS (positive dream not run: model) |
| H-C.mem.ls.limit | `memory ls` and `memory log` expose only `--limit`; no cursor | FAIL (minor): cannot page past limit. H2-16 |
| H-C.sessions | `sessions ls --agent h2-sess --state closed -o json`; `sessions fork <closed>` → 409 conflict; `fork <unknown>` → 404 | PASS |
| H-C.approvals | `approvals ls -o json --assignee me --state open`; `approvals resolve <unknown> --decision deny --note x` → 404 | PASS |
| H-C.audit | `audit verify qa` → exit 1 "the audit chain of qa could not be verified" | FAIL (minor): REST gives 403 policy-denied (`audit::verify` has no baseline grant, spec-correct), but the CLI hides the problem. H2-17 |
| H-C.wf.run | `workflows run qa/qa --source script.ts --name h2-cli-script -f script-in.json` → pending run | PASS |
| H-C.wf.dup | same name again → 409 "workflow h2-cli-script already exists" | PASS |
| H-C.wf.start | `workflows start qa/qa/h2-mcp-saved -f in.json --idempotency-key …` → run | PASS |
| H-C.wf.get/watch | `workflows get <unknown>`, `workflows watch <unknown>` → 404 problem | PASS |
| H-C.wf.save | `workflows save qa/qa <run> h2-cli-saved` → run doc (failed, from the `return 1;` script) | INFO (see H2-05) |
| H-C.chat | `printf 'hello h2\n' \| daimyoctl chat qa/qa/h2-sess.say --idle-ttl 5m` → session hot, turn 1 succeeded `{"text":"hello h2"}`, session closed | PASS (campaign 1 D-H18 fixed: chat sends the schema-conformant input) |

---

## H-A2A (§14.2, campaign 1 base)
| ID | Check | Result |
|---|---|---|
| H2.card | agent card for echo, protocol 0.3.0 | PASS |
| H2.err.parse | malformed body → JSON-RPC `-32700` (campaign 1 D-H15 fixed) | PASS |
| H2.send | `message/send` one-shot echo task → completed | PASS |
| H2.oneshot.stream | `message/stream` on h2-sess without contextId → `text/event-stream` | PASS |
| D-H12.uuid | `message/send` to h2-sess with a client UUID contextId → session created (the UUID is accepted); a second message with the same UUID reuses the same session | PASS, with H2-11 |
| D-H12.stream | `message/stream` on a session turn (contextId = UUID) → `text/event-stream`, 6 frames, `status-update` completed | PASS (campaign 1 D-H12 stream part fixed) |
| D-H12.map | response `contextId` echoes the client's UUID; `GET /v1/sessions/<uuid>` → 404; the session id is a ULID not returned | FAIL: H2-11 |

---

## Campaign 1 regression (defects from the Area H campaign 1 report)
| Defect | Status now | Evidence |
|---|---|---|
| D-H1 MCP unusable at public URL / per-replica sessions | FIXED for the public URL and sessions (stateless). Server Host guard enforced (403 for foreign Host via port-forward). Edge quirk: H2-18 | H-MCP.init, H-MCP.stateless, H-MCP.host.server |
| D-H2 task create ignores project segment | FIXED: `wrongproj` → 404 not-found | D-H2 |
| D-H3 `approval_resolve` takes `taskId` | FIXED: `approvalId` | H-MCP.approval |
| D-H4 MCP session keeps the initialize principal | FIXED: per request | H-MCP.principal |
| D-H5 SSE readers split events; workflow-run resume `after` | FIXED: two readers each got ids 1..5; `GET /v1/workflow-runs/{id}/events?after=362` → 363, 364, 374, 375 | D-H5.sse, wfres |
| D-H6 sandbox missing file 200 then reset | BLOCKED: no sandbox class in org-qa; sandboxes are area G | — |
| D-H7 workflow-run start route `…/runs` | FIXED: route is `…/workflows/{w}/runs`, 404 problem for unknown workflow; OpenAPI lists it | H-NF.scripts, H-O.paths |
| D-H8 extractor errors text/plain | NOT FIXED (on new and old routes) | H-VAL.extractor, H2-08 |
| D-H9 unknown agent/endpoint → 409 | FIXED: 404 | D-H9.agent, D-H9.endpoint |
| D-H10 invalid artifact/dataset names → 503 | FIXED: 422 (artifact name and traversal) | D-H10 |
| D-H11 no dataset/attestation validation | FIXED: dataset non-JSONL → 422; attestation `x`/`v9` → 422 | D-H11 |
| D-H12 A2A sessions via contextId | PARTIAL: UUID contextId accepted, stream returns SSE; contextId not mapped to a session id (H2-11) | D-H12.* |
| D-H13 idempotency key consumed by quota rejection | BLOCKED: reproducing needs a quota flood (forbidden in prod) | — |
| D-H14 `GET /v1/approvals` without org | NOT FIXED: 422 (was 401) | D-H14, H2-10 |
| D-H15 JSON-RPC parse error code | FIXED: -32700 | H2.err.parse |
| D-H16 `session_send wait` timedOut | FIXED: `timedOut: false`, turn result | H-MCP.sess |
| D-H18 `chat` with schema-bound agent | FIXED | H-C.chat |
| D-H19 `sandbox cp` `/workspace` paths | BLOCKED: sandbox area G | — |
| D-H20 conformance kube fake sidecar image | OUT OF SCOPE (area I) | — |
| D-H21 `/metrics` public with tenant data | FIXED: `/metrics` on the public API is 404 problem | D-H21 |
| D-H22 JWKS/discovery for unknown org leaks OpenBao URL, 200 discovery | FIXED: 404 problem for both, no internal URL | D-H22.* |

---

## Harness corrections (reclassified, not defects)
- Memory store and dream routes checked without `?org=` (422 instead of 404): re-run with `?org=qa` (H-NF.org.*): all PASS.
- My session create body put the operation input under `message: {input: …}`; the field is the input object itself. Fixed in p2b/p2c.
- `GET /v1/orgs/qa/approvals` is not a route (the approvals route is `/v1/approvals?org=`): 404 "no route" is correct.
- MCP list checks read `items` where the tools return per-resource keys (`files`, `approvals`, `memories`, `versions`): envelope points recorded as H2-15, not a failure of the list itself.
- Session creation hit the org-wide cap of 5 hot sessions (other testers' sessions): retried after closing my own; the cap is shared, not a defect.
- Foreign-Host "200" was the Caddy edge, not the server; the server returns 403 (verified).
- H2-03 (other-user prefix) and the default key were first read as my expectation errors; re-checked against §11c.2 and the live listing: real.

---

## Defects

| ID | Severity | Title | Repro (minimal) | Evidence | Suspected component |
|---|---|---|---|---|---|
| H2-01 | major | `workflow-scripts:save` silently overwrites an existing workflow and returns 200 | 1. `workflow-scripts:run {source:"fail('h2 boom');", name:"h2-script-fail2"}`, wait for failed run R. 2. `POST …/workflow-scripts:save {workflowRunId: R, name: "h2-script-echo"}` (`h2-script-echo` exists) → 200. 3. `POST …/workflows/h2-script-echo/runs {input}` → generation 2, fails with `h2 boom`. | Run `01M4MQVYARYEKS1JE3BT8P75DS`; `01M4MQX75Q98N398GT4Q0FWSF3` (gen 2, failed); step task `01M4MQVYKZVV810GD1SETY92JF` failureMessage `h2 boom`. Expected 409 conflict. | `crates/daimyo-api/src/routes/scripts.rs` save_script; workflow upsert in daimyo-store/daimyo-workflow |
| H2-02 | major | Default upload key uses the principal string, not the caller `sub` | `POST /v1/orgs/qa/files {}` (no key) → key `users/user:service-account-daimyo-smoke/<ulid>`; §11c.2 says `users/<caller sub>/<ulid>` (sub `2b1cb91a-0391-4c2c-b1c3-59452b8b1807`). Listing `prefix=users/<sub>/` misses it. | H-F.default; CLI `files put` default row (rm'd). | `crates/daimyo-api/src/routes/files.rs` create_upload default key |
| H2-03 | major | Any caller can register a file under another user's `users/<sub>/` prefix | `POST /v1/orgs/qa/files {key:"users/someone-else-h2/x.txt"}` → 200 presigned PUT. §11c.2 baseline: users write objects they own and `projects/<project>/`; anything else needs an org Policy. (Suspected: authz evaluates only `owner`, not the prefix. Confirm with area B.) | H-F.other-user (200, row later deleted by me) | `crates/daimyo-authz` file::write attributes; files.rs authorization |
| H2-04 | major | A failed script run does not report the `fail()` reason | `workflow-scripts:run {source:"fail('h2 boom');"}` → run `failure: "workflow-runner failed"`. The step task has `failureMessage: "h2 boom"`; run events show no reason. | H-Q.fail, H-Q.fail.reason (run 01M4MQVYARYEKS1JE3BT8P75DS) | `crates/daimyo-workflow` run failure propagation; sdk `sdk/typescript/daimyo-agent-sdk/src/workflow-runner.ts` |
| H2-05 | minor (suspected) | Script returning a non-object fails with the same generic reason | `workflow-scripts:run {source:"return 1;"}` → failed `workflow-runner failed` (outputSchema of the runner job is `object`). Cause not confirmed from the run document. | H-Q.return1 (`h2-mcp-emptyinput`), H-C.wf.save | `sdk/typescript/daimyo-agent-sdk/src/workflow-runner.ts`, output validation in daimyo-workflow |
| H2-06 | minor | MCP `workflow_run_script` fails when `input` is omitted | `tools/call workflow_run_script {org, project, source:"return 1;", name:"x"}` → isError 422 "input does not match the workflow schema: null is not of type object". REST accepts an omitted `input`; `input` is not in the tool's `required`. | H-MCP.script.noinput, H-MCP.script.nosrc | `crates/daimyo-api/src/routes/mcp.rs` workflow_run_script default |
| H2-07 | major | `daimyoctl files put` fails after creating the row and leaves an orphan | `daimyoctl files put upload.txt --key users/<sub>/x.txt --project qa` → POST /files 200 (row created), then "the api returned 422 … key has an empty, . or .. segment"; no `:complete`; row stays with `sizeBytes null`. Same with the default key. Reproduced twice. | H-C.files.put; server log shows the two POST /files 200 and no 422 request for this path | `bins/daimyoctl` files put (upload/complete path) |
| H2-08 | minor | Extractor rejections on M7/M8 routes are `text/plain`, not problem+json (campaign 1 D-H8, still open) | `POST /v1/orgs/qa/files` with `{"contentType": 5}` → 422 text/plain; malformed JSON → 400 text/plain; no Content-Type → 415 text/plain. Same on `:complete`, `schedules :pause` (422/400). | H-VAL.extractor; `…/files` 400/415 text bodies | `crates/daimyo-api/src/extract.rs` rejection mapping |
| H2-09 | minor | `workflow-scripts:run` accepts an invalid workflow name and creates the Workflow | `workflow-scripts:run {source:"return 1;", name:"Bad Name"}` → 200, Workflow `Bad Name` created. Names must be DNS labels to be CR-safe and usable with `workflows start`. No delete route exists: residue. | H-VAL.wfname, run `01M4MQJ4MJ1EZCDJZB62QHNZFY` | script admission (`routes/scripts.rs` / daimyo-workflow admission) |
| H2-10 | minor | `GET /v1/approvals?assignee=me&state=open` (spec §14.1 form, no org) fails (campaign 1 D-H14, still open) | Token of org qa; no `org` param → 422 "this request names no organization". Was 401 in campaign 1. | D-H14, H-T.noorg | `crates/daimyo-api/src/routes/approvals.rs` org resolution |
| H2-11 | minor | A2A session contextId is echoed raw and is not addressable as a session | `message/send` with `contextId: <UUID>` to h2-sess → session created (ULID), response `contextId` = the UUID, `GET /v1/sessions/<UUID>` → 404. Spec §14.2: a contextId is the session id. Partial D-H12 fix. | D-H12.map | `crates/daimyo-api/src/routes/a2a_facade.rs` |
| H2-12 | minor | Memory-store, store-document and dream routes name no org unless `?org=` is passed | `GET /v1/memory-stores/h2-nope` (no `?org=`) → 422 `invalid-input` "this request names no organization: pass ?org=<org>". The path has no org, the error is not 401/400 as for other missing-org requests, and the OpenAPI marks `org` as an optional query. Contract clarity; `/v1/tasks` without org returns 401. | H-NF.noorg | `crates/daimyo-api/src/routes/memory.rs` org resolution |
| H2-13 | minor | OpenAPI omits problem responses on many M7/M8 operations | `GET /v1/orgs/{org}/files` documents only 200; `DELETE …/files/{key}` 204 only (404 returned); `:complete` 204 only; `:resume`/`:run-now` 200 only (404 returned); `GET /v1/memory-stores/{store}` no 401/403; `POST /v1/tasks/{id}/tool-calls` no 404. | H-O.problem | `crates/daimyo-api/src/routes/openapi.rs` and the utoipa annotations on the new handlers |
| H2-14 | minor | Schedules list has no cursor | `GET /v1/orgs/qa/schedules` → `{items}` only (SchedulePage). Campaign 2 requires opaque cursors on each new list. | H-CUR.schedules | `crates/daimyo-api/src/routes/schedules.rs` |
| H2-15 | minor | MCP list results use per-resource keys, REST uses `items` | `files_list` → `files`, `approvals_list` → `approvals`, `memory_list_stores` → `stores`, `memory_list` → `memories`, `memory_versions` → `versions`, `schedules_list` → `schedules`. Consistency only. | H-MCP.lists | `crates/daimyo-api/src/routes/mcp.rs` |
| H2-16 | minor | CLI list commands cannot page past `--limit` | `files ls`, `memory ls`, `memory log` take `--limit` (default 100) and no cursor; rows beyond it are unreachable from the CLI. | H-C.mem.ls.limit | `bins/daimyoctl` |
| H2-17 | minor | `daimyoctl audit verify` hides the 403 problem | `audit verify qa` → "the audit chain of qa could not be verified" (exit 1). REST: 403 policy-denied `audit::verify is not permitted`. | H-C.audit | `bins/daimyoctl` audit command |
| H2-18 | minor (infra) | Public edge answers 200 with an empty body for unknown Host headers | `curl -H 'Host: evil.example.com' https://daimyo.home.shdr.ch/mcp` → HTTP/2 200 `server: Caddy`, content-length 0. The Daimyo server itself returns 403 for that Host. | H-MCP.host, H-MCP.host.server | Caddy edge config for daimyo.home.shdr.ch (aether) |

Severities: H2-01, H2-02, H2-03, H2-04 and H2-07 are major (silent overwrite of another workflow; wrong key layout breaking prefix authz; cross-user prefix write; lost failure reason; broken CLI upload). The rest are minor. No critical in this area.

---

## Not run / blocked
- Positive tool approvals (park, poll, `allow_once`/`allow_session`/`deny` with note, audit rows), and the approval-required path through REST/MCP/CLI: area M (needs a running harness task; the user token is correctly refused on the sidecar routes).
- Dream positive path (`memory dream`, `:dream` with a valid window, approve/deny of a candidate set): needs the dreamer harness agent (model). Only the validation and not-found paths ran. Area N.
- `:sync` positive path (sidecar only). Area N/C.
- Outcomes on REST and MCP (`outcome` on `task_create`/`session_send`, `daimyoctl run --rubric`): area L, not exercised here.
- `durability.onLost` resume and replay-safety: area O.
- D-H6 and D-H19 (sandbox read-missing and `sandbox cp`): BLOCKED, no sandbox class in org-qa (area G).
- D-H13 (idempotency key consumed by quota rejection): BLOCKED, needs a quota flood, not allowed in prod.
- D-H20 conformance `--runtime kubernetes`: area I.
- `Last-Event-ID` resume on workflow-run events (only `?after=` was re-run; it works).
- Schedule cron firing and exactly-once: area P (`h2-yearly` never fires by design).
- A2A `tasks/resubscribe` and `tasks/cancel` on a session turn were not re-run in this pass (campaign 1 H2 passed them).

## Quota
The org hot-session cap (5) was reached by other testers twice. I closed only my own sessions; my second A2A attempt waited and retried with bounded backoff (2 retries). Nothing was retried in a loop.

## Cleanup
- CRs deleted: `Agent h2-ticker` and `Agent h2-sess` from org-qa (deleting them removed the mirrored `h2-yearly` schedule). `kubectl get agents` in org-qa shows no h2 objects.
- Sessions: all h2-sess sessions closed (source sessions, forks, the chat session, the A2A sessions). None hot.
- Files: every `h2` and `users/user:service-account-daimyo-smoke/…` row I created was deleted (including the orphan rows from `files put`). The 60 s expiring file was swept by the sweeper (H-F.expire).
- Memory stores: `h2-notes`, `h2-mcp` and `h2-cli` deleted (404 on get afterwards).
- Local: CLI fixtures under `$HOME/daimyo-h2-cli` removed; port-forward to `svc/daimyo-api` stopped.
- Residue that has no delete route (Workflows and runs, all named `h2-*` except one): `h2-script-echo` (now generation 2 with a failing script, from H2-01), `h2-script-fail`, `h2-script-fail2`, `h2-script-saved`, `h2-script-syntax`, `h2-script-syntax2`, `h2-mcp-script`, `h2-mcp-saved` (gen 2), `h2-mcp-emptyinput`, `h2-cli-script`, `h2-cli-saved`, and `Bad Name` (H2-09). Also the `echo`/`h2-ticker` task and run history (echo tasks, a run-now task, workflow runs). Main needs to remove these workflows through an operator path; I cannot delete them with the smoke token.
- Dataset: none created (the non-JSONL PUT was rejected 422).

## Checks Main should re-run after fixes
- H2-01 and H2-03: `:save` onto an existing name → 409; `files` write under `users/<other>/` → policy-denied.
- H2-02: default key `users/<sub>/<ulid>`, listable by `prefix=users/<sub>/`.
- H2-04/H2-05: failed script run exposes the `fail()` argument; a `return 1;` script reports why it failed.
- H2-06: `workflow_run_script` with no `input` admitted.
- H2-07: `daimyoctl files put` completes (`sizeBytes` set) with and without `--key`.
- H2-08/H2-10/H2-11: extractor problems; spec-form approvals list; A2A contextId equals the session id.
