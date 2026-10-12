# Final smoke on the final build (campaign 2 final)

Tester: FinalSmoke, 2026-10-12 (UTC 05:05–05:25). Build: prod main `82d82a5` (tag `campaign2-final`). Venue: prod org `qa`, project `qa`, CRs in `org-qa`, shared smoke identity. Models `moira/flash` only, budget ≤ $0.25 per task, `maxTurns` ≤ 6. No tokens are printed in this report.

## Results

| Id | Result | Evidence |
|---|---|---|
| Smoke 1, echo task | PASS | `POST /v1/orgs/qa/projects/qa/agents/echo/operations/say/tasks` `{"input":{"text":"final-smoke-echo"}}` → task `01M4Q80Y9E6GHJGF9YCPTN527Z` `succeeded`, `result {"echo":{"text":"final-smoke-echo"}}`. |
| Smoke 2, sessions, two turns | PASS | Agent `fs-r2-sess` (echo image, `sessions.enabled`). `POST …/agents/fs-r2-sess/sessions` with turn 1 → session `01M4Q84NQWZRY2EAERDYRE0PP4`, turn 1 task `01M4Q84NYK3XZQ1YWDEA7V3804` `succeeded` (`{"input":{"text":"final-turn-1"}}`). `POST /v1/sessions/01M4Q84NQWZRY2EAERDYRE0PP4/messages` turn 2 → task `01M4Q855AMRC10RHC61WT1ST1B` `succeeded`, `result {"echo":{"text":"final-turn-2"}}`, `nextTurn 3`. Closed by `:close` (200, `state closed`). |
| Smoke 3, script workflow `echo.say` | PASS | `POST /v1/orgs/qa/projects/qa/workflow-scripts:run` name `fs-r2-script`, source `agent("echo/say", {text: input.text}, {key: "say"})`, input `{"text":"final-script"}` → run `01M4Q85ENVAMT3B53R3RS7ZFQQ` `succeeded`, `output {"echoed":{"text":"final-script"}}`; step task `./say` = `01M4Q85PFCPVVGGK8GRHNC641N` (echo). |
| Smoke 4, MCP `task_create`, `input` as JSON string | PASS | `POST /mcp` `tools/call task_create` with `input: "{\"text\":\"final-mcp-string\"}"` → task `01M4Q86DCA0V5H11G60MWGEKBB`, `succeeded`, `result {"echo":{"text":"final-mcp-string"}}`. |
| b3-01 (task token cross-org list) | PASS | Held echo task `01M4Q827HQWSEE647P6HHHKFM3` (`sleepMs 600000`). From its `agent` container, the sidecar at `DAIMYO_API_URL` (`http://127.0.0.1:15003`) carries the task's own token. `GET /v1/orgs/personal/agents` → **403** `policy-denied`, `detail "the request names an organization the caller is not in"`, `policies ["baseline-org-boundary"]`. Audit rows **12619** and **12620**: `task:qa/qa/echo/01M4Q827HQWSEE647P6HHHKFM3`, `agent::read`, `orgs/personal`, `deny`, `{baseline-org-boundary}`. Before the fix, the same request returned 200 with an `allow` row. |
| b3-01 same-task qa list still works | PASS (200) | Same sidecar: `GET /v1/orgs/qa/agents` → **200** `{"items":[],"nextCursor":null}`; audit 12618 and 12621 `agent::read orgs/qa/agents allow {shown 0, withheld 5}`. [Observation] `items` is empty because a task principal has no `agent::read` grant in this org (Cedar default deny; the same behaviour as in the area B report). The status code is the check here. |
| H4-01 (codex, bash and files off, Deskplane `web` grant) | PASS | Agent `fs-r2-codex`: `harness.kind codex`, `model moira/flash`, `tools {bash:false, files:false, web:false}`, `maxTurns 6`, grant `web` (url `http://deskplane-mcp.deskplane.svc:8100/mcp`, Bearer from `orgs/qa/deskplane` key `token`, tools `[open_session, navigate, screenshot, close_session]`), models grant `[moira/flash]` budget $0.25. Task `01M4Q8979JRME58RZE5PD2BTY0` (`ask`) `succeeded`, `result {"text":"Final-8K2M"}`. Events: `web/open_session` ok (`kind browser, persistent false`); `web/navigate` ok (`url data:text/html,<h1>Final-8K2M</h1>`, session `bdiyt15r`); `web/screenshot` ok. No `user cancelled` in any event. Audit 12664, 12667, 12669: `tool::call allow {agent:<tool>=allow}`. [Caveat] The heading is in the prompt and in the navigate URL, so the answer alone does not prove image delivery. The R3-01 discriminative control is in `2026-10-11-retest2-harness.md`. This check covers the H4-01 criterion (tool calls run, no cancel). |
| m3-01 (session-allowed call, one row) | PASS | Agent `fs-r2-mcp` (echo image, grant `desk` url `http://deskplane-mcp.deskplane.svc:8100/mcp`, tools `[{name: close_session, policy: ask}]`). Held task `01M4Q87GDHAH1Z0DR6CQ9EV4H6`. Call 1, `close_session {name: m3-a}` from the agent container to `http://127.0.0.1:15006/desk/mcp`, parked: approval `01M4Q882BA5PEB9ZMBA4ZMEYQ2`. Resolved `allow_session` by the smoke user (`POST /v1/approvals/01M4Q882BA5PEB9ZMBA4ZMEYQ2:resolve?org=qa`), policy `fs-r2-approvals`. Audit 12656 `tool::call ask {agent:close_session=ask}`, 12658 `approval::resolve allow_session`, 12659 `tool::call allow {approval:01M4Q882…=allow_session}`. Call 2, `close_session {name: m3-b}`, after high-water mark 12659: **exactly one** new `tool::call` row, **12660**: `allow`, policy `{session-allow}`, detail `{"server":"desk","tool":"close_session","policy":"session-allow","decision":"allow"}`. No `agent:close_session=ask` row for call 2. Both calls reached Deskplane (`session 'm3-a' / 'm3-b' not found`). |

## Core checks

| Check | Result | Notes |
|---|---|---|
| Echo task | PASS | `01M4Q80Y9E6GHJGF9YCPTN527Z` |
| Sessions, two turns | PASS | `01M4Q84NQWZRY2EAERDYRE0PP4`: `01M4Q84NYK3XZQ1YWDEA7V3804`, `01M4Q855AMRC10RHC61WT1ST1B` |
| Script `echo.say` | PASS | run `01M4Q85ENVAMT3B53R3RS7ZFQQ` |
| MCP `task_create`, string input | PASS | `01M4Q86DCA0V5H11G60MWGEKBB` |
| b3-01 deny (`personal`, task token) | PASS | audit 12619, 12620 |
| b3-01 qa list, task token | PASS | 200, audit 12618, 12621 |
| H4-01 codex with bash/files off | PASS | `01M4Q8979JRME58RZE5PD2BTY0` |
| m3-01 one `session-allow` row | PASS | audit 12660 only |

Core: passed 8, failed 0.

## New defects

None.

## Notes for Main

- [Observation] The codex H4-01 check uses the heading in the prompt. It proves the tool path, not image delivery (see the caveat above).
- [Observation] The task token's qa list returns 200 with `items: []` (withheld 5). This matches the area B report; it is not a regression.

## Cleanup

- Canceled by user (`canceled by user:service-account-daimyo-smoke`): held tasks `01M4Q827HQWSEE647P6HHHKFM3` (echo) and `01M4Q87GDHAH1Z0DR6CQ9EV4H6` (fs-r2-mcp). Their pods are gone.
- Session `01M4Q84NQWZRY2EAERDYRE0PP4` closed (200).
- Approval `01M4Q882BA5PEB9ZMBA4ZMEYQ2` resolved (no open approvals).
- CRs deleted by name from `org-qa`: Agents `fs-r2-sess`, `fs-r2-mcp`, `fs-r2-codex`; Policy `fs-r2-approvals`. Agents `echo`, `d-r2-cc-int`, and the tofu-managed Policies were not touched.
- Deskplane session `bdiyt15r` (codex) was already NotFound when checked.
- Residue with no delete route (left as the platform keeps them): finished tasks `01M4Q80Y9E6GHJGF9YCPTN527Z`, `01M4Q84NYK3XZQ1YWDEA7V3804`, `01M4Q855AMRC10RHC61WT1ST1B`, `01M4Q85PFCPVVGGK8GRHNC641N`, `01M4Q86DCA0V5H11G60MWGEKBB`, `01M4Q8979JRME58RZE5PD2BTY0`, and the script run `01M4Q85ENVAMT3B53R3RS7ZFQQ` with its ad-hoc workflow `fs-r2-script` (DB-only, no delete route).
- Local scratch files on the Mac and in the agent workspaces are deleted or dropped with their pods.
