# Campaign 2 re-test, harness area (R2): R3-01 / D-R1, H4-01 (new), D2-6

**Area:** harness-r2 · **Tester:** R2HarnessB · **Org/project:** `qa` / `qa` (prod, aether) · **Commit under test:** main `7eaeb9c` (tag `campaign2-fixes-1`); R3-01 fix `ef078ee`, D2-6 fix `7eaeb9c`.
**Agents (CRs in `org-qa`):** `d-r2-cc-web` (claude-code), `d-r2-codex-web` (codex), `d-r2-omp-web` (omp). Each has the Deskplane `web` MCP grant (`url http://deskplane-mcp.deskplane.svc:8100/mcp`, Bearer from `orgs/qa/deskplane` key `token`, tools `open_session, navigate, screenshot, close_session`). Sessions enabled on all three (`spec.sessions`: the first run failed with "agent does not serve sessions").
**Deskplane:** sidecar reports `deskplane-mcp` `3.4.8`. The brief's `1fad5266` does not match git history; the R3-01 commit cites Deskplane `100a2b3d`. [INFERENCE] Deskplane is deployed at `100a2b3d` or later.
**Secrets:** no token printed. Helper scripts live on the Mac under `/tmp/daimyo-r3h` (not committed).

## Results

| Id | Result | Evidence |
|---|---|---|
| R3-01 / D-R1, claude-code, `moira/strong` | **PASS** (literal; see caveat) | task `01M4Q2N8DE85NMVFSVKMM59Z2Y`, session `01M4Q2N7W2WVYTMPGT2QARW6MX`, answer `Daimyo-7Q4X` |
| R3-01 / D-R1, omp, `moira/strong` | **PASS** (literal; see caveat) | task `01M4Q2VA7SP9D1TMAP9BCSCEK2`, session `01M4Q2V9VPNMG8ZNS5T7PM4VPY`, answer `Daimyo-7Q4X` |
| R3-01 / D-R1, codex, `moira/strong` | **FAIL** (no answer; model call rejected) | task `01M4Q2TBMCFEHTE55KQJ1GV8YB` and retry `01M4Q2X0JR26N24BA56EQV210P`: `failed/agent_error`, see R3-01-codex |
| D2-6, claude-code, `moira/flash` | **PASS** | session `01M4Q2ZFQ9S9WHGH91TG1BN4R1`, turn 1 `01M4Q2ZG6M8WX087JT40R34ZGE` (cancelled mid `sleep 120`), turn 2 `01M4Q332NP41DC88WNS720FGY9` (succeeded) |
| H4-01 (new, major), codex cannot call Deskplane MCP tools with bash/files off | **FILED** | task `01M4Q36GMMQJQCCNCG9RJ6B04G`: `user cancelled MCP tool call` |
| H4-02 (new, major), codex image turn on `moira/strong` rejected by the model route | **FILED** | tasks above; flash identical flow passes |

**Core checks (re-run with this area's flow):** codex MCP with bash on (flash): PASS. Sidecar screenshot image shape, claude-code / omp / codex: PASS. Control runs (below): claude-code PASS, omp PASS, codex PASS.

## R3-01 / D-R1: screenshot reaches the model as an image

### Method
1. Literal check (brief): `POST /v1/sessions/{id}/messages` on each harness agent, `moira/strong`, `maxTurns 4`, budget `$0.25`. Prompt: call `open_session` (kind browser, persistent false, no name), `navigate` to `data:text/html,<h1>Daimyo-7Q4X</h1>`, `screenshot` once, do not close, answer the heading from the screenshot image only.
2. Sidecar check: from the session's task pod (`qa-tasks/task-<session id lowercase>`, container `agent`), `POST http://127.0.0.1:15006/web/mcp` with `initialize`, `notifications/initialized`, then `tools/call screenshot`.
3. Discriminative control (added by me, flash): the same flow, but the navigate URL's JavaScript writes `'Daimyo-'+Math.random().toString(36).slice(2,6).toUpperCase()`. The random value never appears in the prompt or in any tool argument, so a text-only answer cannot match it.

### Caveat on the literal check
The literal URL and the expected answer appear in the prompt and in the `navigate` arguments, so a model could answer `Daimyo-7Q4X` from text alone. The literal PASS shows the reply but does not prove image delivery. The random-heading control is the discriminating check.

### Literal results (moira/strong)
- **claude-code:** task `01M4Q2N8DE85NMVFSVKMM59Z2Y`: `succeeded`, `result.text = "Daimyo-7Q4X"`. Events: `mcp__web__open_session` ok (`name colaqa5k`, persistent false), `navigate` ok, `mcp__web__screenshot` ok (`Screenshot of session colaqa5k: 1280x657, image/jpeg, 8 KiB`), text `Daimyo-7Q4X`. The sidecar screenshot image (decoded) reads `Daimyo-7Q4X`.
- **omp:** task `01M4Q2VA7SP9D1TMAP9BCSCEK2`: `succeeded`, `result.text = "Daimyo-7Q4X"`. Events: `mcp__web_open_session` (`2sku0rvd`), navigate ok, screenshot ok (`image/jpeg, 8 KiB`), text `Daimyo-7Q4X`.
- **codex:** the first strong run (task `01M4Q2TBMCFEHTE55KQJ1GV8YB`, agent at the time bash `true`) ran `web/open_session` ok, `web/navigate` ok, `web/screenshot` ok, then the model call failed: `failed/agent_error`, `codex: {"error":{"message":"litellm.BadRequestError: OpenAIException - unknown parameter client_metadata. Received Model Group=meta/muse-spark-1.3-contributor ... this model does not support image input ... Received Model Group=ollama-cloud/glm-5.3 ... RateLimitError quota exhausted ... Received Model Group=xiaomi/mimo-v2.6-pro ...`. A retry (task `01M4Q2X0JR26N24BA56EQV210P`) failed with the same error. A killed background run (no ids written) created no task; checked via task list.

### Sidecar check (required shape)
| CLI | Pod | Session name (sidecar-opened, unnamed) | `content` blocks | `structuredContent` |
|---|---|---|---|---|
| claude-code | `task-01m4q2n7w2wvytmpgt2qarw6mx` | `colaqa5k` (model-opened, sidecar screenshot) | `image` (image/jpeg, 10.8 KB base64) + `text` | **absent** |
| omp | `task-01m4q2v9vpnmg8zns5t7pm4vpy` | `gbymnbvo` | `image` (image/jpeg) + `text` | **absent** |
| codex | `task-01m4q2tbagg9m59nwwdh9axsr2` | `nqqz5lq0` | `image` (image/jpeg) + `text` | **absent** |

Negative observation: a screenshot for a session that no longer exists returns `isError false` with a text block and **a `structuredContent`**. That result carries no image. It is not an image result and is not part of R3-01.

### Discriminative control (flash, random heading never in the prompt)
- **claude-code:** session `01M4Q3C4YMCP27RWX8KF5K06D6`, task `01M4Q3C5DE7XQJTMMWR4CRZ3Q7` (`d-r2-cc-web` on flash, no bash): answer `Daimyo-I5WF`. Ground truth: sidecar screenshot of the same live session `ajy7y5l9` decodes to `Daimyo-I5WF`. **PASS**, image-sourced.
- **omp:** session `01M4Q3FF4D09KA7SDXWGPDJ66Q`, task `01M4Q3FFE6E4DS2QHKQYSFBH7C` (flash): answer `Daimyo-VXBF`; the events show the screenshot tool result delivered. **PASS**, image-sourced [INFERENCE: not verified visually; the session closed before the sidecar call].
- **codex:** session `01M4Q3DJNRFTS1R2N0V4S4GR1D`, task `01M4Q3DK08VBTQ6KXCQWV3XQNH` (flash, bash on): answer `Daimyo-D9AB`. The Deskplane session was already gone when I checked, so the value was not visually verified. A 4-character random value that never appears in the prompt cannot be produced by guessing. **PASS**, image-sourced [INFERENCE].
- Codex flash literal flow (bash on): task `01M4Q38YA4ZHQ94BG7ZXA2BK7W`: `open_session`, `navigate`, `screenshot` all ok, answer `Daimyo-7Q4X`.

### Verdict
- claude-code: **PASS** (literal + control + sidecar image shape).
- omp: **PASS** (literal + control + sidecar image shape).
- codex: **FAIL on the strong route** (R3-01 requires an answer; none came). The MCP path and image delivery work on flash (codex flash literal and control both PASS, sidecar image shape PASS). Filed as H4-02.

## H4-01 (new, major): codex cannot call Deskplane MCP tools with bash and files off

### Driver (`sdk/typescript/daimyo-agent-sdk/src/harness/drivers.ts`, `codexDriver`, lines 397–466, main `7eaeb9c`)
`prepare()` (lines 410–439) writes `$CODEX_HOME/config.toml` with:
- `model = "<agent model>"`, `model_provider = "daimyo"`
- `approval_policy = "never"` (line 417)
- `web_search = "disabled"` (web not allowed)
- when bash is not allowed: `[features] shell_tool = false`, `unified_exec = false`
- when files is not allowed: `include_apply_patch_tool = false`, `model_catalog_json = …`, `apply_patch_freeform = false`
- `[mcp_servers.<grant>] url = <sidecar URL>` from `codexMcpToml()` (`src/mcp.ts` 58–65). No per-server approval mode is set.

Config file contents not read directly: the pods were gone when I looked [INFERENCE from source].

`invocation()` (lines 443–467) argv:
- bash **allow** or files **allow**: `codex exec --json --skip-git-repo-check --cd <workspace> --dangerously-bypass-approvals-and-sandbox [--output-schema …] [--ephemeral] -`
- otherwise: `codex exec --json --skip-git-repo-check --cd <workspace> --sandbox read-only [--output-schema …] [--ephemeral] -`

### Deskplane tool annotations (`tools/list` via the sidecar, `serverInfo` `deskplane-mcp 3.4.8`)
Four tools in the grant: `open_session`, `close_session`, `screenshot`, `navigate`. **None has an `annotations` field**, so no `readOnlyHint`, `destructiveHint`, `idempotentHint` or `openWorldHint`. Each has `name`, `description`, `inputSchema`, `_meta`, and `outputSchema` (except `screenshot`). Non-read-only by default.

### Matrix (codex, `moira/flash`, same prompt: call `open_session` with no name)
| Config | Argv gate | Task | `open_session` result |
|---|---|---|---|
| bash **off** (`tools: {bash:false, files:false, web:false}`) | `--sandbox read-only`, no bypass | `01M4Q36GMMQJQCCNCG9RJ6B04G` | `tool_result` `user cancelled MCP tool call`; task `succeeded` with text `user cancelled MCP tool call` |
| bash **on** (`tools.bash: true`, policy allow) | `--dangerously-bypass-approvals-and-sandbox` | `01M4Q37TVDY75EQTYEPQ8V38G5` | `tool_result` ok (`fwg84zs0`) |

Earlier evidence: prior tester's bash-off task `01M4Q0E89JEY1TZJJ8CKBFVYDG` (`moira/strong`) also `user cancelled MCP tool call`; bash-on flash task `01M4Q04870WSWZC8FY4BGQRD7T` succeeded.

Also observed: codex passed `name: null` to `open_session` (`'name': None`) in the bash-on run; the model commented on it. Deskplane accepted it.

### Expected vs actual
- Expected: an agent whose grant allows Deskplane tools can call them with bash and files off, or the driver refuses the grant at admission with a clear message.
- Actual: every `tools/call` is cancelled by codex with `user cancelled MCP tool call`; the Deskplane sidecar and grant are fine (bash-on calls succeed through the same grant).

### Mechanism [INFERENCE]
With bash and files off the driver passes `--sandbox read-only` and no bypass flag. Deskplane's tools carry no `readOnlyHint`, so codex classes them as needing approval. `approval_policy = "never"` means codex has no approval channel, so the approval request is cancelled. Bash on turns on the bypass flag, which removes the approval step. This ties codex MCP access to the bash/files grant.

### Repro
1. `d-r2-codex-web` with `harness.kind: codex`, `tools: {bash:false, files:false, web:false}`, `grants.web` as above, `model: moira/flash`.
2. `POST /v1/orgs/qa/projects/qa/agents/d-r2-codex-web/operations/ask/tasks` with `Idempotency-Key`, input prompt "Call open_session with kind browser and persistent false, no name; reply with session_name".
3. Expect the reply to contain a session name. Observed: `user cancelled MCP tool call`.

## H4-02 (new, major): codex turn with an image on `moira/strong` fails at the model route

- Tasks `01M4Q2TBMCFEHTE55KQJ1GV8YB` (bash on) and `01M4Q2X0JR26N24BA56EQV210P` (bash on): `failed/agent_error` after `open_session`, `navigate`, `screenshot` all `ok`.
- `failureMessage`: `litellm.BadRequestError: OpenAIException - unknown parameter client_metadata. Received Model Group=meta/muse-spark-1.3-contributor`, then `this model does not support image input` for `ollama-cloud/glm-5.3`, then `RateLimitError quota exhausted` for `xiaomi/mimo-v2.6-pro`.
- The same flow on `moira/flash` (task `01M4Q38YA4ZHQ94BG7ZXA2BK7W`, and control `01M4Q3DK08VBTQ6KXCQWV3XQNH`) succeeds.
- Expected: the image-bearing model request completes on the requested model. Actual: the codex request is rejected (`client_metadata`), and the fallback chain has no image-capable, non-rate-limited model.
- Cause [INFERENCE]: codex sends `client_metadata` in the Responses request, which the `moira/strong` route rejects; flash's route accepts it. The brief's `moira/strong` budget was spent on two attempts (both failed).

## D2-6: interrupted turn notice (claude-code, `moira/flash`)

Agent `d-r2-cc-int` (`tools.bash: true`, `maxTurns 6`, budget `$0.25`, sessions enabled; created by the previous tester, not by me).
1. Session `01M4Q2ZFQ9S9WHGH91TG1BN4R1`. Turn 1, task `01M4Q2ZG6M8WX087JT40R34ZGE`: "Run this command in Bash: sleep 120". Events: `tool_call Bash {command: "sleep 120", …}` at sequence 5, no result.
2. Turn 2 via `POST /v1/sessions/{id}/messages` with `interrupt: true`, task `01M4Q332NP41DC88WNS720FGY9`. Turn 1 went to `canceling`, then `canceled`.
3. Turn 2 reply (`succeeded`) quotes the notice verbatim: `Your previous turn was interrupted while this tool call was running; it did not complete and its effects are unknown: Bash({"command":"sleep 120","description":"Sleep for 120 seconds","timeout":150000}).` The model answered exit code UNKNOWN.

**PASS.**

## Cleanup
- Sessions closed (Daimyo): `01M4Q2N7W2WVYTMPGT2QARW6MX`, `01M4Q2TBAGG9M59NWWDH9AXSR2`, `01M4Q2X07HQMRKMXXHQZRZ6V5J`, `01M4Q2V9VPNMG8ZNS5T7PM4VPY`, `01M4Q2ZFQ9S9WHGH91TG1BN4R1`, `01M4Q3C4YMCP27RWX8KF5K06D6`, `01M4Q3DJNRFTS1R2N0V4S4GR1D`, `01M4Q3FF4D09KA7SDXWGPDJ66Q`; `01M4Q3AYPE0DXT6F68K2P7Y2C4` (control run that could not reach the tools) closed.
- Deskplane sessions: closed via `close_session` through the sidecar where the pod was alive; the rest had already ended with their turns. `kubectl -n deskplane get deskplanesession ajy7y5l9` → NotFound.
- Stray tasks: none. The killed background runs created no tasks (checked against the task lists of all three agents).
- Agents `d-r2-cc-web`, `d-r2-codex-web`, `d-r2-omp-web`: deleted by name (see below).
- Not mine, left in place: `d-r2-cc-int` (created by the previous tester; I used it for D2-6 and did not delete it) and the Deskplane sessions `0o0cajt9`, `cj8092wh`, which were created by other testers before my run.
