# E2E campaign 2, area R: Deskplane computer use via an `mcp` grant, 2026-10-11

Tester: TestR. Prod org `qa`, project `qa`, CRs in `org-qa` named `r2-*` (labels `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`). Prod server `c3244e3`, chart `3c85bf7`. Run window ~07:02Z–07:20Z.

Models: `moira/flash` only. Two model-using tasks (`r2-desk`, claude-code, budget $0.25, maxTurns 6), run one at a time. No moira/strong. No 429 or outage on moira.

Agents created (all deleted at cleanup):
- `r2-probe`: echo image, `desk` mcp grant with auth, **no tools list** (discovery only: the full Deskplane tool list was read through it).
- `r2-held`: echo image, `desk` mcp grant with auth and tools allowlist `[open_session, navigate, click, type_text, screenshot, close_session]`. Used to hold a task pod for JSON-RPC probes from inside the pod (`kubectl exec` into `task-<id>`, `127.0.0.1:15006/desk/mcp`).
- `r2-desk`: claude-code, `moira/flash`, `maxTurns: 6`, `tools: {bash: true, files: false, web: false}`, `desk` mcp grant with the same allowlist.

Probe scripts stayed on the Mac under `/tmp/r2area/` and are not committed. No token or secret value is printed here.

Deskplane's tool surface, read from `tools/list` through the sidecar: 36 tools, including `open_session {persistent, name, kind}`, `navigate {name, url}`, `click {name, x, y, button}`, `type_text {name, text}`, `screenshot {name}`, `close_session {name}`, `list_sessions`, `scrape`, `map_site`, `run_browser_task`, `run_desktop_task`.

## Summary

| Check | Result | Notes |
|---|---|---|
| R1 direct call to Deskplane from an agent pod without a token → 401 | PASS | `{"error":"unauthorized"}`; also from claude's bash in T1 |
| R1b direct call with a bogus bearer → 401 | PASS | |
| R2 grant injects auth; initialize and tool calls succeed through the sidecar | PASS | |
| R3 `tools/list` shows only the allowlist | PARTIAL | only the first entry was captured in the log (see R3) |
| R4 unlisted tool refused (`scrape`, `run_browser_task`, `list_sessions`) | PASS | `-32001 not in this grant's allowlist`; audit `deny`/`allowlist` |
| R5 `open_session` returns `watch_url` | PASS | `https://desktop.home.shdr.ch/s/<name>/` |
| R6 navigate, click, type, screenshot via the grant | PASS | screenshot via the sidecar returns PNG base64 (R6-harness below fails) |
| R7 persistent session resumed by name across two tasks (pod level) | PASS | task A (cancelled) opened `r2-browse`; task B resumed it by name |
| R8 harness agent drives a session: open, navigate, screenshot (T1) | FAIL (D-R1) | open and navigate PASS; screenshot result too large for the harness |
| R9 harness agent resumes the named session in a new task (T2): navigate, click, type, close | PASS | no `open_session` in T2 |
| R10 unlisted tool refused for the harness agent (model-driven) | NOT RUN | refusal shown deterministically in R4; no extra model task spent |
| R11 `close_session`: every session I opened is closed | PASS | `r2-browse` and `r2-model` closed, phase Stopped; then deleted by name |
| R12 grants revoked and task pods gone after each task | PASS | one observation (D-R2) |
| R13 Deskplane session survives the end of the task that opened it | PASS | both sessions outlived their opening task |

Defects: 3 (D-R1 major, D-R2 minor, D-R3 minor). Observations: 2.

---

## R1 direct call without the token — PASS

Pod `task-01m4mwbs3ygdgvfcc462vb91tc` (task `01M4MWBS3YGDGVFCC462VB91TC`, agent `r2-probe`), agent container, Python `http.client` to `deskplane-mcp.deskplane.svc:8100/mcp`, `initialize`:
- no `Authorization` header → **401** `{"error":"unauthorized"}`
- `Authorization: Bearer not-a-real-token` → **401** `{"error":"unauthorized"}` (separate run)

Harness bash, task `01M4MWS92H5X7CG5Q9THN937QT` (T1, step 4): `curl -X POST http://deskplane-mcp.deskplane.svc:8100/mcp ... -d "{}"` printed `401`.

## R2 grant path with auth — PASS

From the same pod, through the sidecar `127.0.0.1:15006/desk/mcp`: `initialize` → 200 with `mcp-session-id`; `notifications/initialized`; tool calls return results from Deskplane (R5, R6). The sidecar injects `Authorization: Bearer` from `orgs/qa/deskplane`; the agent never has the token.

## R3 tools/list — PARTIAL

`tools/list` through `r2-held` (A1, task `01M4MWGVQGS3H672KYZ18DN7D2`, and B1, task `01M4MWMXJRT78PNFK75EJ1F4ND`) returned `200` with `text/event-stream`. The log I captured was truncated after the first tool entry, so I did not verify the full six-name list from the output. The allowlist is enforced on calls (R4), and the grant spec lists exactly the six names. Gap: re-run `tools/list` on a live `r2-held` pod and count.

## R4 unlisted tools refused — PASS

- A2 `tools/call scrape {url}` → `{"error":{"code":-32001,"message":"tool 'scrape' is not in this grant's allowlist"}}`
- A3 `tools/call run_browser_task {task}` → `-32001`, same message
- B2 `tools/call list_sessions {}` → `-32001`, same message
- Audit (`audit`, action `tool::call`): `scrape` → deny, policy `allowlist`, server `desk`; `run_browser_task` → deny, `allowlist`; `list_sessions` (task `01M4MWMXJ…`) → deny, `allowlist`. Allowed calls: `open_session`, `navigate`, `screenshot`, `close_session` → allow, policy `agent:<tool>=allow`.

## R5 open_session returns the watch URL — PASS

A4 (`01M4MWGVQ…`), B3 and T1 all returned:
`{"name":"r2-browse","kind":"browser","persistent":true,"phase":"Ready","watch_url":"https://desktop.home.shdr.ch/s/r2-browse/","message":"session ready"}`
`r2-model` (T1): same shape, `watch_url` `https://desktop.home.shdr.ch/s/r2-model/`.
Reachability: `curl https://desktop.home.shdr.ch/s/r2-browse/` → `302` to `https://desktop.home.shdr.ch/auth/login` (the watch/takeover page requires login). Expected for a takeover URL. Not a defect.

## R6 navigate, click, type, screenshot via the grant — PASS

- A5 `navigate r2-browse https://example.com/` → `navigated: https://example.com/`
- A6 `screenshot r2-browse` → `image_png_base64` returned (PNG, ~76 KB JSON)
- B4 `navigate` to `https://example.org/` (resumed session) → ok
- B5 `screenshot` (resumed) → ok
- T2 `click {x:100,y:100}` → `clicked`; `type_text "hello"` → `typed: 5`

## R7 persistent session resumed by name across two tasks — PASS (pod level)

- Task A `01M4MWGVQGS3H672KYZ18DN7D2` (`r2-held`): open `r2-browse` persistent, navigate, screenshot. Then cancelled (cancel at 07:07:31; grants revoked 07:08:34; pod gone).
- Task B `01M4MWMXJRT78PNFK75EJ1F4ND` (`r2-held`, a different pod): B3 `open_session r2-browse persistent` → `phase Ready` (resumed, same watch URL), B4 navigate, B5 screenshot, B6 `close_session` → `closed: true, persistent: true`.
- Deskplane CR `deskplane/r2-browse` stayed Ready across the gap, then Stopped by close.

## R8 harness agent, session open and navigate, with bash curl — FAIL (D-R1)

T1, task `01M4MWS92H5X7CG5Q9THN937QT`, `r2-desk`, state `succeeded`, 6-turn max, 5 tool calls:
- `mcp__desk__open_session {name:r2-model, persistent:true, kind:browser}` → allow; `phase Ready`, watch URL returned. PASS.
- `mcp__desk__navigate {name:r2-model, url:https://example.com/}` → allow; `navigated`. PASS.
- `mcp__desk__screenshot {name:r2-model}` → allow at the sidecar, but the harness returned: `Error: result (76,340 characters) exceeds maximum allowed tokens. Output has been saved to /workspace/.daimyo/harness/claude/projects/-workspace/.../tool-results/mcp-desk-…`. The model never saw the image. FAIL (D-R1).
- Bash `curl` to Deskplane without a token → `401`. PASS.
- Model's final text quoted the watch URL correctly.

## R9 harness agent resumes the session by name in a new task — PASS

T2, task `01M4MWY8G41ME9T4KZCKKRJ630`, `r2-desk`, a new pod. Prompt said not to call `open_session`. The model used only:
- `mcp__desk__navigate {name:r2-model, url:https://example.org/}` → `navigated: https://example.org/`
- `mcp__desk__click {name:r2-model, x:100, y:100}` → `clicked`
- `mcp__desk__type_text {name:r2-model, text:hello}` → `typed: 5`
- `mcp__desk__close_session {name:r2-model}` → `closed: true, persistent: true`

The task ended `succeeded`. The events show no `open_session` call. The session was `Ready` on `r2-model` before the task started (CR `status.message: session ready`).

## R10 unlisted tool refused for the harness agent — NOT RUN

The refusal path is the same sidecar code path as R4, which ran on the real `desk` grant (A2, A3, B2) and was audited. I did not spend a model task to ask the model to call `scrape`.

## R11 close every session — PASS

- `r2-browse`: closed by B6 (`closed: true`). CR phase `Stopped`, message `stopped by user`.
- `r2-model`: closed by T2 (`closed: true`). CR phase `Stopped`, message `stopped by user`.
- Both CRs were then deleted by exact name (`kubectl -n deskplane delete deskplanesession r2-browse`, then `r2-model`). Deleted from `deskplane`; no `r2-` CRs or `dp-s-r2-*` pods remain.

## R12 grants revoked and pods gone — PASS (one observation)

`grants_issued`, all rows revoked:
- T1 `01M4MWS92H5X7CG5Q9THN937QT`: 3 rows, all revoked at 07:11:32.9 (task ended 07:11:32).
- T2 `01M4MWY8G41ME9T4KZCKKRJ630`: 6 rows, all revoked at 07:14:21.4 (see D-R2).
- Task A `01M4MWGVQGS3H672KYZ18DN7D2`: 3 rows, revoked 07:08:34 (cancel).
- Task B `01M4MWMXJRT78PNFK75EJ1F4ND`: 3 rows, revoked 07:10:05 (cancel).
- Task pods for all four tasks were gone at the time of checking, and the `r2-*` agent pods were gone after the cancels settled.

## R13 session outlives its opening task — PASS

`r2-browse` was opened in task A, which ended (cancel), and resumed in task B. `r2-model` was opened in T1, which ended `succeeded`, and resumed in T2. Both DeskplaneSessions were `Ready` between tasks.

---

## Defects

| id | title | severity | component |
|---|---|---|---|
| D-R1 | Harness agents cannot receive a Deskplane screenshot: the `screenshot` result (76,340 chars, base64 PNG inline) exceeds the claude-code MCP output limit; the harness saves it to a file and returns an error to the model | major | harness MCP tool-result handling for `mcp__desk__screenshot` (claude-code runner); also Deskplane's inline base64 payload size |
| D-R2 | Duplicate grant mint for a single harness task: T2 minted two full sets (`models`, `desk`, `daimyo_api`), at 07:13:23.0 and 07:13:53.0, before the pod was `starting` (07:14:04). T1 minted one set. Both sets were revoked together at the end, so no leak | minor | broker mint on task launch / admission retry (`grants_issued` rows `…:<kind>:<id>`) [INFERENCE] |
| D-R3 | Echo tasks stay `canceling` while their pod runs: `01M4MWGVQ…` took about 63 s from cancel to `canceled` and pod removal; `01M4MWBS3…` about 90 s. Area A is the right owner | minor | engine cancel path for held echo tasks (`sleepMs`) |

Repros:
- D-R1: create a claude-code agent with the `desk` grant (allowlist incl. `screenshot`), `open_session {name, persistent:true}`, then `screenshot {name}`. Expected: image available to the model. Observed: the tool result is `Error: result (… characters) exceeds maximum allowed tokens`. Evidence: task `01M4MWS92…`, event sequence 9–10.
- D-R2: `SELECT task_id, count(*) FROM grants_issued WHERE task_id='01M4MWY8G41ME9T4KZCKKRJ630' GROUP BY 1` → 6. Mint IDs `01M4MWY8JQ…` and `01M4MWZ5WF…` decode to 07:13:23.0 and 07:13:53.0.
- D-R3: `PUT` cancel on `01M4MWGVQ…` at 07:07:31; state `canceling` until ~07:08:34; pod `task-01m4mwgvq…` 2/2 Running until then.

## Observations (not counted as defects)

- O-R1: `persistent: true` on `open_session` works (sessions survived task end and cancel). The DeskplaneSession CR nevertheless records `spec.persistence.enabled: false`. Whether that field is the meaning of `persistent` in the tool is not clear from the CR alone [INFERENCE]. Worth a line in the docs.
- O-R2: Shared org quota hit once during the run: `429 quota-exceeded, 10 org tasks are active`. Caused by my own held tasks plus other testers. I cancelled my held tasks and retried. Not a defect.

## Cleanup

- Agents deleted by name from `org-qa`: `r2-probe`, `r2-held`, `r2-desk`. `kubectl -n org-qa get agents | grep -c '^r2-'` → 0.
- Tasks: `01M4MWBS3…` (r2-probe, cancelled), `01M4MWGVQ…` (r2-held, cancelled), `01M4MWMXJ…` (r2-held, cancelled), `01M4MWS92…` and `01M4MWY8G…` (r2-desk, succeeded). All ended; their grants revoked; no pods left.
- Deskplane sessions: `r2-browse`, `r2-model` closed (`close_session`), then deleted by exact name in `deskplane`. `kubectl -n deskplane get deskplanesessions | grep -c r2-` → 0.
- No Secrets, ConfigMaps or S3 objects created by me. The files `/workspace/r2mcp.py`, `/workspace/scenario.py` and `/workspace/r2-*.json` lived only in the task pods and went with them.
- Mac scratch `/tmp/r2area/` holds probe scripts and outputs; not committed.
