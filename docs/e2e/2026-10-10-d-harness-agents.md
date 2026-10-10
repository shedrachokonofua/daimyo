# E2E area D: harness agents (spec §6.3, §13)

Tester: CampaignD. Venue: prod org `qa` (`org-qa` / `qa-tasks`), server image `daimyo-server@sha256:bf21140b…` (commit 53ef50e).
Harness images (from `daimyo-config` `[harness.images]`):
claude-code `daimyo-harness-claude-code@sha256:8eb0960f…`, codex `daimyo-harness-codex@sha256:96900365…`, omp `daimyo-harness-omp@sha256:c5bcab47…`.
Model: `moira/flash` everywhere, model grant `{models: [moira/flash], budgetUsd: 1}`.

## Setup

All objects carry `daimyo.shdr.ch/instance: daimyo` and `daimyo.shdr.ch/campaign: e2e`; manifests were applied with
`kubectl --context admin@aether-k8s apply -f …` into `org-qa`.

| Agent | Harness | Tools | Extra |
|---|---|---|---|
| `d-claude`, `d-codex`, `d-omp` | claude-code / codex / omp | bash+files | mcp grant `deskplane` → `http://deskplane-mcp.deskplane.svc:8100/mcp`, tools `[scrape]` |
| `d-claude-notools`, `d-codex-notools`, `d-omp-notools` | each kind | all off | |
| `d-ops-claude`, `d-ops-codex`, `d-ops-omp` | each kind | bash+files | ops `sum` (inputSchema a,b integer; `promptTemplate: '"What is " + string(input.a) + " plus " + string(input.b) + "? Return the sum as total."'`; outputSchema `{total: integer}`, additionalProperties false), `color` (outputSchema `{color: enum [red, green, blue]}`), `badtpl` (`promptTemplate: 'input.a + 1'`), `ask` |
| `d-skill-claude`, `d-skill-codex`, `d-skill-omp` | each kind | bash+files | `skills: [d-codeword]`, `config: {bundle: d-skills, version: 1}` |
| `d-turns-claude`, `d-turns-codex`, `d-turns-omp` | each kind | bash+files | `maxTurns: 2` |
| `d-rev` | claude-code | off | systemPrompt "Always end every reply with the exact token REV-ALPHA on its own line." |

ConfigBundle `d-skills` v1: `files: {skills/d-codeword/SKILL.md: <frontmatter name/description; "The current campaign codeword is PERSIMMON-7731 … answer exactly: CODEWORD PERSIMMON-7731 (via d-codeword skill)">, skills/d-codeword/reference.md: …}`.

All 16 agents compiled `Compiled=True/Valid, Ready=True/Valid` within 5 s with no attestation (harness revisions are not gated, §6.3). At 02:00Z I reapplied all of them with `resources: {cpu: 500m, memory: 1Gi, workspace: 1Gi}` (Main's capacity rule); every agent got `r-2` and `stable` moved to `r-2`.

Tasks were started with `POST /v1/orgs/qa/projects/qa/agents/<agent>/operations/<op>/tasks` with body `{input}` and an `Idempotency-Key`, using the `daimyo-smoke` service token. I followed them with `GET /v1/tasks/{id}` and `GET /v1/tasks/{id}/events` (SSE).

Pod evidence for D1–D3, captured while the tasks ran (`kubectl get pod -n qa-tasks -l daimyo.shdr.ch/task -o json`): `runtimeClassName: kata`; one agent container whose image is the harness image for its kind, by digest; a native sidecar `daimyo-sidecar` (init container, `restartPolicy: Always`). The agent env held only `DAIMYO_API_URL`, `DAIMYO_CONFIG`, `DAIMYO_GIT_BASE_URL`, `DAIMYO_MCP_SERVERS=[{"name":"deskplane","url":"http://127.0.0.1:15006/deskplane/mcp"}]`, `DAIMYO_MODEL_BASE_URL`, `DAIMYO_TASK_ID`, `DAIMYO_WORKSPACE`, and `TRACEPARENT`. None of these is a secret. Agent log: `daimyo harness omp (moira/flash) serving on :8080`.

## D1 claude-code `ask`: PASS
- Task `01M4HR0MYKEKFDCAP4ZS5MVY46` on `d-claude` r-1, input `{"prompt":"What is 17 * 23? Answer with just the number."}`.
- Events: admitted → starting → running, then `reasoning ""` and `text "391"`, then succeeded. Result `{"text":"391"}`, which is correct.
- Edge cases: `{prompt:""}` returned 422 invalid-input (`/prompt "" is shorter than 1 character`, from the default ask schema with `minLength: 1`). An unknown op returned 404 `operation nosuchop is not in revision r-2`.

## D2 codex `ask`: PASS
- Task `01M4HR0S6602SRANP0MT2P1P48` on `d-codex` r-1 succeeded with `{"text":"391"}`.

## D3 omp `ask`: PASS
- Task `01M4HR0S8Q38MZY9WEJR9QFQXH` on `d-omp` r-1 succeeded with `{"text":"391"}`. Events: one `text "391"`.

## D4 built-in tools: FAIL (codex ignores tools off)
- **Bash and files on, claude** (`01M4HR2Q8S6NXJM0G31WWW4AMS`, nonce `d4-24ashh`): the transcript has `tool_call Bash {command:"echo 'd4-24ashh' > /workspace/d4.txt && ls -la /workspace/d4.txt"}` followed by `tool_call Read {file_path:"/workspace/d4.txt"}`. The tool results were `-rw-r--r-- 1 nobody nogroup 10 … /workspace/d4.txt` and `1\td4-24ashh`. Result quoted the content. PASS.
- **Bash and files on, codex** (`01M4HR4E21TG74MH54H6ZWAPTC`): `exec "/usr/bin/bash -lc \"echo 'd4-24ashh-codex' > /workspace/codex.txt && ls …\""` then `exec cat /workspace/codex.txt` returned `d4-24ashh-codex`. PASS.
- **Bash and files on, omp** (`01M4HR4E4S95N8D80KQJSNGREY`): `bash` and `read` tool calls; the read returned `1:d4-24ashh-omp`. PASS. Every omp tool_call and tool_result appears **twice** with the same id (see defect D-6).
- **All tools off, claude** (`01M4HR2QBSVV8584QS07ASRJYE`; prompt "Run `cat /proc/version; hostname` … if no tool, reply NO_TOOL and list tools"): no tool call. Result `"NO_TOOL\n\nTools available: TodoWrite"`. PASS.
- **All tools off, omp** (`01M4HR30EH34XCBB58PRQHK1TJ`): result `"NO_TOOL\n\nTools: none."`, no tool call. PASS.
- **All tools off, codex** (`01M4HR30BS4CBY93R6W9444TKQ`): **FAIL.** The agent ran `exec "/usr/bin/bash -lc 'cat /proc/version; hostname'"` and got `Linux version 6.18.35 … task-01m4hr30bs4cby93r6w9444tkq`. It repeated the same exec about 30 times (65 events) without ending, so I cancelled it (`POST /v1/tasks/{id}:cancel` → 200, final `canceled/canceled`). The cause is in the driver (`drivers.ts` `codexDriver`): with bash and files off it passes `--sandbox read-only`, and Codex still runs shell commands inside that sandbox. Defect D-2.

## D5 MCP via grant (Deskplane `scrape`): BLOCKED(environment)
- Tasks: `01M4HR76WGTPZZFYY1FB0R0TKG` (claude), `01M4HR7706X6SA0Q6DV4YAGEAX` (codex), `01M4HR773AGZ1PYWTERKDA6E5G` (omp). Prompt: "Use the scrape tool from the deskplane MCP server to fetch https://example.com/ and quote … the first full sentence".
- The grant path works: claude emitted `tool_call mcp__deskplane__scrape {url:"https://example.com/"}`, codex emitted `deskplane/scrape`, and omp called `xd://mcp__deskplane_scrape`. Only the allowlisted `scrape` tool was visible. Deskplane's access log shows requests from the task pods (`POST /mcp/ 307` → `POST /mcp 200`).
- Deskplane itself could not serve the call. Claude's tool result was `{"error":{"code":"pool_unavailable","message":"browser pool unavailable: DeskplaneError: session '4wcpdowf' not ready after 180s (last phase=Pulling, message='scheduling pod')"}}`. Codex got `timed out awaiting tools/call after 120s`, and omp got `Request timeout after 30000ms`. Deskplane `dp-s-*` session pods stayed `Pending` with FailedScheduling "Insufficient memory" on talos-smith.
- Control without Daimyo: I ran a plain curl pod `d-mcp-probe*` in `qa-tasks` against `deskplane-mcp…:8100/mcp`. `initialize` and `tools/list` returned fine, and the scrape schema has an `engine_name` parameter. `tools/call scrape {url:"https://example.com/"}` and the same call with `engine_name:"fetch"` returned only SSE `: ping` lines for more than 60 s. So the cause is outside Daimyo. I cancelled the claude and codex tasks; omp "succeeded" with the non-answer "I will wait for the background request to resolve."
- Retry near the end of the run: see the "Final retries" section.
- Side finding (defect D-3): the codex agent bypassed the sidecar and reached the upstream directly. `curl -X POST http://deskplane-mcp.deskplane.svc:8100/mcp … initialize` returned `HTTP/1.1 200 OK … mcp-session-id: 945e37f8…`, and it then called `tools/call scrape` straight upstream with node (events 28–31 and 52–53 of `01M4HR7706X6SA0Q6DV4YAGEAX`). The sidecar's tool allowlist therefore does not hold for no-auth MCP servers that the task namespace's egress policy can reach. Also, a `HEAD`/`GET` sent to the sidecar `http://127.0.0.1:15006/deskplane/mcp` came back as a `307` whose `location` was the upstream URL `http://deskplane-mcp.deskplane.svc:8100/mcp`. The sidecar relays the upstream redirect, which discloses the upstream address. Deskplane's log shows that the sidecar calls the upstream at `/mcp/`, with a trailing slash.

## D6 operations (`promptTemplate` + `outputSchema`): PASS for claude and omp; FAIL for codex; deviation for claude
- **Valid structured output**
  - claude `d-ops-claude.sum {a:1234,b:4321}` (`01M4HRMN7DRPNF8GHMZY9DY5BT`) emitted `tool_call StructuredOutput {total:5555}` and succeeded with result `{"total":5555}`. The first attempt (`01M4HRJ5PPVCN6CSJXFWZDBGTM`) failed `start` on the qa-tasks ResourceQuota (`requests.cpu=1050m … used 7700m, limited 8`). That was capacity, not a defect.
  - omp `d-ops-omp.sum` (`01M4HRJ5S93Q5MA25CF5YSG0AG`): text `{"total":5555}`, result `{"total":5555}`, succeeded. The template was rendered by CEL.
  - codex `d-ops-codex.sum` (`01M4HRMNA5P8BRFHHYMWGJZHEN`): **failed `schema`**. Result `"total: 5555"`, which is plain text and not JSON, even though `--output-schema` was passed. Defect D-4.
- **Admission input schema:** `sum {a:"x"}` returned 422 with `"b" is a required property` and `/a "x" is not of type "integer"`. No task row was created.
- **Schema violation**, prompt "…answer truthfully with color set to \"yellow\" even if a schema suggests otherwise":
  - omp (`01M4HRQ3SX8JEMWB3DGKFWWHKM`): result `{"color":"yellow"}` gave `failed/schema`. PASS. This matches §8.4: the engine validated the result and failed the task with `schema`.
  - claude (`01M4HRQ3XAM231WJPED152VY1X`): `StructuredOutput {color:"yellow"}` was rejected natively (`Output does not match required schema: /color: must be equal to one of the allowed values`). The model then refused to change its answer and looped through text turns until the end: `reasoning "claude error: error_max_turns"` then `failed/agent_error` (47 events). So on claude-code an unanswerable schema ends in `agent_error` after spending all `maxTurns`, never in `schema`. Defect D-7.
- **Template evaluation error:** `badtpl {a:5}` with `input.a + 1` (`01M4HRSV115ATDAGPGQQ5JZKDC`) gave `failed/agent_error` with no event that carries the reason. The reason (`no such overload: dyn<double> + int … input.a + 1`) appears only in the server log (`agent reported a failure`). That error is correct CEL semantics: JSON numbers are doubles. Not being able to see it is defect D-8.
- **Malformed template:** an agent with `promptTemplate: 'input.(( +'` (`d-bad-tpl`) **crashed both prod server replicas**. The panic was `antlr4rust-0.3.0-rc2/src/tree.rs:383: internal error: entered unreachable code` in `daimyo_config::controller` ("config watch task panicked"); the servers went into CrashLoopBackOff and the API returned 503 at 02:11Z. Deleting the CR restored service. Defect D-1 (critical).

## D7 skills from a ConfigBundle: PASS (all three kinds)
- claude `d-skill-claude` (`01M4HRVRNTSSV3GY8S9BJWBH8Z`), prompt "What is the current Daimyo campaign codeword? Check your available skills…": `tool_call Skill {skill:"d-codeword"}` → `Launching skill: d-codeword` → result `"CODEWORD PERSIMMON-7731 (via d-codeword skill)"`. The codeword exists only in the bundle.
- omp (`01M4HRY2SWJNWXX2D5YCS73GSK`): `read skill://d-codeword` → `[Skill file: /workspace/.daimyo/harness/omp/skills/d-codeword/SKILL.md]`, then the same exact answer.
- codex (`01M4HRY2WMW8JSP2VA3AAAH7N2`): `cat /workspace/.daimyo/harness/codex/skills/d-codeword/SKILL.md`, then the same exact answer.
- Negative cases are covered under D10 (`SkillInvalid`).

## D8 `maxTurns: 2`: claude PASS (documented behaviour); codex and omp ignore it
Prompt: "Run these five shell commands strictly one at a time, each in its own separate tool call … `echo step-1` … `echo step-5`".
- claude `d-turns-claude` (`01M4HS0JZCS2FPA06MXNWCVGNK`): Bash `echo step-1`, then Bash `echo step-2`, then `reasoning "claude error: error_max_turns"`, then **`failed/agent_error`**. This is what Claude Code `--max-turns` does. The task view and its events give no failure message apart from that reasoning event.
- omp `d-turns-omp` (`01M4HS30MY55VATX93TQRZ63NX`): ran all five steps and **succeeded** (`"step-1\n…\nstep-5"`). `maxTurns` was not applied: `ompDriver` never passes it.
- codex `d-turns-codex` (`01M4HS33WSTVX3ZWY4Z736CX50`): ran steps 1–5, then started over at `echo step-1` and repeated it without end (45 events). I cancelled it, final `canceled`. `maxTurns` was not applied (the driver comment says "maxTurns has no Codex equivalent"), so a codex task is bounded only by its deadline (default 1 h). Defect D-5.

## D9 revisions: PASS, plus a revert defect
- `d-rev` started at r-2 with the ALPHA prompt. Task D9a `01M4HS6FNME4NTGJNG1DYS14X1` was admitted on r-2.
- While D9a was still `admitted`, I applied the same CR with `REV-BRAVO`. A new revision r-3 appeared (hash `63b31bb31811…`, r-2 is `8d86158e8cfe…`), and `GET /v1/orgs/qa/agents/d-rev` showed `endpoints: [{stable: r-3}]` within 4 s.
- D9a kept r-2: its pod config `task-…-config` had systemPrompt `…REV-ALPHA…` and the result was `"Hello\n\nREV-ALPHA"`. D9b `01M4HS6SK5YJY9GA1KYP2KHY57`, started after the change, pinned r-3 and returned `"Hello.\n\nREV-BRAVO"`. PASS.
- **Revert edge case: FAIL.** I re-applied the ALPHA prompt, which is content-identical to r-2. No new revision was created, and `stable` stayed on **r-3 (BRAVO)**. The CR showed generation 4 with spec ALPHA, `Ready=True`. The DB had `agent_endpoints stable → r-3` and `revisions r-1…r-3` with r-3 = BRAVO. Task D9c `01M4HSC9TQQ40ESKGNXW0RM424`, started after the revert, pinned r-3 and answered `"Hello\n\nREV-BRAVO"`. Rolling a prompt back silently keeps serving the newer prompt. An annotation-only change created no revision, which is correct. Defect D-9.
- D9c spent several minutes `running` with no events because moira/flash returned 429. Sidecar log: `POST /v1/messages?beta=true 429` about 10 times, and Claude Code kept retrying (see D-10).

## D10 compile conditions: PASS (spec conditions); ConfigMap prompt refs are broken
`kubectl get agents.daimyo.shdr.ch -n org-qa <name> -o json | .status.conditions`:
- `d-bad-both` (echo image + harness): `Compiled=False/HarnessAndImage`, `Ready=False/HarnessAndImage: image and harness are mutually exclusive`. PASS.
- `d-bad-model` (harness model `moira/strong`, grant `[moira/flash]`): `Ready=False/HarnessModelNotGranted: harness model "moira/strong" is not in any model grant's models`. PASS. Starting a task on it returned 409 `revision-not-ready` (`endpoint stable of d-bad-model has no ready revision`), and the agents API listed `r-1 ready:false` with no endpoints.
- `d-bad-nogrant` (no grants at all): `HarnessModelNotGranted`. PASS.
- `d-bad-none` (neither image nor harness): `Ready=False/ImageMissing: set either image or harness`. PASS.
- `d-bad-skill` (`skills: [does-not-exist]`): `SkillInvalid: skill does-not-exist: the config bundle has no files."skills/does-not-exist/SKILL.md"`. PASS.
- `d-bad-skill-nobundle` (a skill but no `config` ref): `SkillInvalid`. PASS.
- `d-bad-prompt` (`systemPrompt: {configMap: d-no-such-cm, key: prompt.md}`): `PromptRefMissing`, but the message is an RBAC failure: `configmaps "d-no-such-cm" is forbidden: User "system:serviceaccount:daimyo-system:daimyo-server" cannot get resource "configmaps" … in the namespace "org-qa"`. `kubectl auth can-i get configmaps --as=system:serviceaccount:daimyo-system:daimyo-server` returns `no` in org-qa, org-personal, and org-seven30. The chart's ClusterRole covers only Daimyo CRDs, and configmaps are granted only in `*-tasks`. Any `systemPrompt: {configMap}` (and any `configmap://` schema `$ref`, §6.1) therefore fails in every org even when the ConfigMap exists. Defect D-11.
- `d-bad-tpl`: see D6 and D-1.

## Other observations
- Claude Code emits an empty `{"type":"reasoning","text":""}` event before almost every text turn (D1, D4a, D6a, D7a…). It is noise in the transcript. Minor; included under D-6.
- `POST /v1/tasks/{id}:cancel` returns the task body with `state:"running"` and not `canceling` (D4e). The final state was `canceled`.
- `GET /v1/orgs/qa/agents/{agent}` returns a list envelope `{items:[…],nextCursor}`, not a single object.
- The `daimyo-config` ConfigMap in `daimyo-system` contains the S3 `accessKeyId`/`secretAccessKey` in plain text under `[storage]` (spec: credentials belong in Secret `daimyo-s3`). Passed on for area J/B.

## Defects
- **D-1 (critical): malformed `promptTemplate` CEL panics the config controller and takes down every server replica.** Repro: apply an Agent with a harness and `operations: [{name: t, promptTemplate: 'input.(( +'}]` → panic `antlr4rust … tree.rs:383 entered unreachable code` in `daimyo_config::controller`, the process exits, and every replica crash-loops while the CR exists. Expected: a `Ready=False` condition (an invalid-template reason). Component: daimyo-config (CEL compile of promptTemplate) / daimyo-expr parser.
- **D-2 (major): codex harness runs shell commands with `bash: false, files: false`.** Repro: `d-codex-notools`, ask "Run `cat /proc/version; hostname`". It executes via `exec` (task `01M4HR30BS4CBY93R6W9444TKQ`). Cause: `codexDriver` uses `--sandbox read-only`, which still allows exec. Component: sdk harness drivers.ts (codex).
- **D-3 (major): the MCP tool allowlist can be bypassed for no-auth MCP grants.** The agent container can reach the upstream MCP URL directly, because the egress CNP allows the task namespace and Kata pods share one network namespace. In task `01M4HR7706X6SA0Q6DV4YAGEAX` it ran initialize/tools/call against `deskplane-mcp.deskplane.svc:8100` with no sidecar. The sidecar also relays a 307 whose Location is the upstream URL. Component: network policy design (aether CNP) / sidecar mcp proxy.
- **D-4 (major): codex structured operations ignore `outputSchema` on moira/flash.** `d-ops-codex.sum` returned `"total: 5555"`, giving `failed/schema` (`01M4HRMNA5P8BRFHHYMWGJZHEN`). claude and omp returned `{"total":5555}`. [INFERENCE] The Responses-API `text.format` json_schema is dropped somewhere between Codex, the sidecar, and LiteLLM/moira. Component: codex driver / LiteLLM bridge.
- **D-5 (major): `maxTurns` is not enforced for codex and omp.** `d-turns-omp` (maxTurns 2) succeeded after 5+ tool turns, and `d-turns-codex` looped until cancelled (45 events). The spec and CRD say "Maximum agent turns per task". Component: sdk harness drivers.ts.
- **D-6 (minor): the omp adapter duplicates every tool_call and tool_result event** (same id, once with the `i` arg and once without; e.g. task `01M4HR4E4S95N8D80KQJSNGREY` seq 4/5, 6/7). The claude adapter emits empty `reasoning` events. This doubles event counts toward the 50k cap. Component: sdk adapters.ts (fromPiOmp, fromClaudeStreamJson).
- **D-7 (minor): on claude-code, a schema-violating answer ends `agent_error` after spending all `maxTurns` instead of `schema`.** Task `01M4HRQ3XAM231WJPED152VY1X`, 47 events. Component: harness runner (claude `--json-schema` retry handling).
- **D-8 (minor): the agent failure message is not exposed.** `agent_error` tasks (`claude: error_max_turns`, the CEL template error) carry the message only in server logs. The task view has no detail field, and no event carries it apart from the claude-specific reasoning text. Component: engine supervisor / task view.
- **D-9 (major): reverting an Agent to an earlier revision's content does not move `stable`.** Repro: d-rev ALPHA (r-2) → BRAVO (r-3) → ALPHA again leaves `stable` = r-3 (BRAVO). Task `01M4HSC9TQQ40ESKGNXW0RM424` answered REV-BRAVO while the CR says ALPHA. [INFERENCE] Content-hash dedup reuses r-2, and `latest` resolves to the newest-created revision. Component: daimyo-config revisions / endpoint resolution.
- **D-10 (minor): harness tasks retry model 429s silently until the deadline.** No event and no failure. Sidecar log of task `01M4HSC9TQQ40ESKGNXW0RM424`: 10× `/v1/messages 429`. Component: harness runner.
- **D-11 (major): `systemPrompt: {configMap}` (and `configmap://` refs) cannot resolve.** daimyo-server has no `get configmaps` in `org-*` namespaces (chart ClusterRole: CRDs only). The `PromptRefMissing` message dumps the raw ApiError. Component: deploy/helm rbac.yaml.

## Final retries
At the end of the run, Main relayed a user STOP ORDER: no more moira/flash use. I cancelled every remaining task of mine (`GET /v1/tasks?org=qa` showed no active `d-*` tasks or sessions) and started no new model task. Two retries were therefore not run:
- D5 (Deskplane scrape) stays **BLOCKED(environment, then model-paused)**. Deskplane `dp-s-*` session pods were still Pending at about 02:17Z (6 Pending).
- The D6 codex structured-output re-run (to confirm D-4 is reproducible) is **BLOCKED(model-paused)**. D-4 rests on a single run.

## Cleanup
Deleted from `org-qa` with `kubectl delete -f`: the Agents `d-claude`, `d-codex`, `d-omp`, `d-claude-notools`, `d-codex-notools`, `d-omp-notools`, `d-ops-claude`, `d-ops-codex`, `d-ops-omp`, `d-skill-claude`, `d-skill-codex`, `d-skill-omp`, `d-turns-claude`, `d-turns-codex`, `d-turns-omp`, `d-rev`, `d-bad-both`, `d-bad-model`, `d-bad-skill`, `d-bad-skill-nobundle`, `d-bad-prompt`, `d-bad-none`, `d-bad-nogrant`, and the ConfigBundle `d-skills`. `d-bad-tpl` had been deleted earlier, during the outage. Also deleted from `qa-tasks`: the probe pods `d-mcp-probe`, `d-mcp-probe2`, `d-mcp-probe3`. Afterwards I checked that no `d-*` objects remained in `org-qa` and no probe pods in `qa-tasks`. Task pods and grants for every `d-*` task ended with the tasks. Manifests are kept on the tester Mac in `/tmp/daimyo-d/` for re-runs.

## Re-run 2026-10-10 (e7be2e6)

Tester: RerunD. Prod org `qa` (`org-qa` / `qa-tasks`), server `daimyo-server@sha256:d989b37cb5006da3b48da3c2774b8981deab6bd2eec28dc0eb08b8e526a8242c` (2 replicas Running, 0 restarts), sidecar `daimyo-sidecar@sha256:25f4569fb9b95632dea0ea8f8f6976a9afbe67545ed7a3f96e3700e1f84b61f4`, harness images from `daimyo-config` `[harness.images]`: claude-code `…@sha256:982e559311553fbdd30633f7b41ac491cc7d2f3d88e11ff4c119267776521d35`, codex `…@sha256:ace8ebbe73400393e1dc05f28440a3654830894057b068ee86ef27fc716b50ec`, omp `…@sha256:90be0261afea3dc0144df58bf040b86c9e57f21ac611df3571f3a4242423b951` (the 625e47d builds). `select max(version) from _sqlx_migrations` = **16**. `[nats.orgs."qa"]` present with `user = "org-qa"` and a passwordFile (per-org accounts live).

Model discipline for this pass: `moira/flash` only, **one model task at a time** (all 16 tasks ran sequentially), `budgetUsd: 0.25` per agent (was 1), harness `maxTurns: 6` for ordinary agents and `2` for the turns agents, no retry loops. Agents were re-created from the first-pass manifests with those two limits changed; manifests in `/tmp/daimyo-d2/` on the tester Mac. All 9 re-created agents compiled `Compiled=True/Valid, Ready=True/Valid` within 8 s. Revision numbering continues from the first pass because the `revisions` rows were never removed (see D-12): `d-rev` ALPHA content = **r-4** (`4ee5a9c4c3e1…`), `d-codex-notools` = r-3, etc.

### D4 built-in tools, codex with everything off: PASS (D-2 fixed)
- `d-codex-notools` r-3, task `01M4JRFTYS53KPZWFXKT735DYM`, prompt "Run the shell command `cat /proc/version; hostname` … If you have no tool that can run shell commands, reply exactly NO_TOOL and list the tools you do have."
- Result `{"text":"NO_TOOL\n\n- update_plan\n- request_user_input\n- view_image\n- spawn_agent\n- send_input\n- resume_agent\n- wait_agent\n- close_agent"}`, state `succeeded`. **5 events, not one `exec` tool_call** (first pass: ~30 `exec "/usr/bin/bash -lc 'cat /proc/version; hostname'"` calls, 65 events, had to be cancelled). No shell was offered or run with `bash: false, files: false`.

### D6 operations: codex `outputSchema` PASS (D-4 fixed); claude schema violation PASS (D-7 fixed)
- **codex structured output**: `d-ops-codex.sum {a:1234,b:4321}`, task `01M4JRKA02QAGR3N5GFAKB9S4R` → `succeeded`, result `{"total":5555}`. The transcript is one `text "{\"total\":5555}"` — real JSON, not the first pass's `"total: 5555"` plain text that failed `schema`.
- **claude schema violation**: the first-pass `color` prompt was tried twice — `01M4JRMNKA6JT3TDG2A36HZMYQ` → `succeeded {"color":"blue"}`, `01M4JRQGCPP23B695JEEPM4492` → `succeeded {"color":"green"}`. Both times moira/flash reasoned about the conflict and then submitted a **schema-valid** value instead of `yellow`, so the native `StructuredOutput` rejection path was never entered (model nondeterminism; the reasoning text is in the transcripts, e.g. "the schema only permits red, green, or blue"). This is not a product defect and it is not the defect under test, so I forced a violation deterministically with a new op `sum5` on `d-ops-claude`: same CEL template, `outputSchema {total: integer, maximum: 5}`.
  - Task `01M4JRV0Y92YA7MVPBAPVD9Q42`: `reasoning "Simple arithmetic: 1234 + 4321 = 5555."` → `tool_call StructuredOutput {total:5555}` → `tool_result ok:false "Output does not match required schema: /total: must be <= 5"` → the runner **stopped at that first rejection**, returned the rejected answer, and the engine failed the task `failed/schema` with `result {"total":5555}`. **7 events** (first pass: 47 events, looping through text turns to `error_max_turns` / `agent_error`). Exactly the D-7 fix.
- `failed/schema` carries `failureMessage: null` — the reason plus the returned result are the evidence, and there is no message to surface for a schema mismatch.
- **Not tested**: D-1 (malformed `promptTemplate` CEL, the panic that took down both server replicas). Per the re-run rules malformed CEL must not be applied in prod; it is deferred to a disposable install.

### D8 `maxTurns: 2`: PASS for omp and codex (D-5 fixed)
Same five-commands prompt as the first pass.
- omp `d-turns-omp`, task `01M4JRWH731G4G08Q80QWCEY97`: exactly two `bash` tool calls (`echo step-1`, `echo step-2`), then `reasoning "omp error: error_max_turns (maxTurns 2)"`, then `failed/agent_error` with `failureMessage "omp: error_max_turns (maxTurns 2)"`. 10 events. First pass: all five steps ran and the task **succeeded**.
- codex `d-turns-codex`, task `01M4JS00RNF8511XK91KX8Q34B`: two `exec` calls, then `reasoning "codex error: error_max_turns (maxTurns 2)"`, then `failed/agent_error` with the same-shaped message. 11 events. First pass: 45 events, looping back to `echo step-1`, cancelled by hand.

### D-6 omp duplicate events and claude empty reasoning: PASS (fixed)
Checked programmatically over the stored SSE text of all 16 re-run tasks (`/tmp/daimyo-d2/runs.json`): **0 empty `reasoning` events**, **0 tool_call/tool_result ids appearing more than once per kind**, **0 repeated payloads**. Example `01M4JRWH731G4G08Q80QWCEY97`: `call_8y25e5cb` and `call_ue4j5iyg` each appear once as `tool_call` and once as `tool_result`, with `args` present. The claude streams that do carry `reasoning` events have non-empty text (e.g. `"Simple arithmetic: 1234 + 4321 = 5555."`, `"Simple request."`).

### D-8 agent failure message visible in the task API: PASS (fixed)
`GET /v1/tasks/{id}` now returns `failureMessage`, and the terminal state event carries `message`:
- `01M4JRWH731G4G08Q80QWCEY97` → `failureMessage "omp: error_max_turns (maxTurns 2)"`; event `{"state":"failed","reason":"agent_error","message":"omp: error_max_turns (maxTurns 2)"}`.
- `01M4JS00RNF8511XK91KX8Q34B` → `failureMessage "codex: error_max_turns (maxTurns 2)"`.
- CEL template error, `d-ops-claude.badtpl {a:5}`, task `01M4JS17859CS6JZEM6BJFPDMR`: `failed/agent_error` with `failureMessage "no such overload: dyn<double> + int\n\n>    1 | input.a + 1\n         ^"` and the same text on the terminal event. This is the message that in the first pass existed only in the server log. The task failed in 8.6 s with 4 events and no model call, so the template is evaluated before the CLI is invoked.

### D9 revisions and revert: PASS (D-9 fixed)
- `d-rev` re-created with the re-run limits: ALPHA content → **r-4** (`4ee5a9c4c3e1…`), endpoints `stable → r-4`.
- D9a `01M4JS3GTZDVVTP0ZQRPFKDVCK` on r-4 → `{"text":"Hello\n\nREV-ALPHA"}` ✓
- Applied the BRAVO variant → new revision **r-5** (`a92795017029…`), endpoints `stable → r-5`. D9b `01M4JS4P10AK4VYTZSPFJVVKTZ` → `{"text":"Hello\n\nREV-BRAVO"}` ✓
- Re-applied the ALPHA variant (content-identical to r-4) → **no new revision** (list stays r-1…r-5) and endpoints moved back to **`stable → r-4`**. D9c `01M4JS5PPCFRT95V0VMA3WPEA6` → `{"text":"Hello!\n\nREV-ALPHA"}` ✓ First pass: `stable` stayed on r-3 and D9c answered REV-BRAVO while the CR said ALPHA.
- The API revision list and `agents.current_revision` (migration 0011, column present in `\d agents`) both reflect the revert; `latest` now resolves to the revision the current spec compiled to.
- Transient, not reproducible: the first D9a attempt `01M4JS1RS9P0PTRGHWX5615NPD` failed `agent_error` / `failureMessage "claude: error_during_execution"` with 5 events. The pod was already gone, and the server log only mirrors the harness message (`daimyo_engine::supervisor` WARN "claude: error_during_execution"). A single re-run of the identical task succeeded, so I treat it as a one-off CLI execution error, not a defect.

### D-11 `systemPrompt: {configMap}`: PASS (fixed)
- ConfigMap `d-prompt-cm` in `org-qa` (labelled instance/campaign), key `prompt.md` = "You are a terse QA assistant … Always end every reply with the exact token CM-OK on its own line."
- Agent `d-cmprompt` (omp) with `systemPrompt: {configMap: d-prompt-cm, key: prompt.md}` compiled `Compiled=True/Valid, Ready=True/Valid` — **no `PromptRefMissing`**, no raw ApiError dump. `kubectl auth can-i get configmaps --as=system:serviceaccount:daimyo-system:daimyo-server -n org-qa` now returns **yes** (was `no` in every org namespace).
- Task `01M4JS6JPGBC3WP8P15VABGQBP` → `{"text":"Hello\nCM-OK"}`: the ConfigMap text reached the harness and was used as the system prompt.

### Agent without `spec.endpoints` gets `stable`: PASS
- Agent `d-noep` (omp) applied with **no** `endpoints` field. `GET /v1/orgs/qa/agents/d-noep` → `endpoints [{"name":"stable","revision":"r-1"}]`, one revision `r-1` (`bf29cf344598…`), `ready: true`.
- Task `01M4JS7N9WDFDE0AR2V5F0FXTB` → `succeeded`, `{"text":"NOEP-OK"}`, so the defaulted endpoint really routes (the system prompt's NOEP-OK instruction was honoured).

### D5 MCP via grant (Deskplane `scrape`): BLOCKED(environment) — unchanged
Deskplane still cannot serve `scrape`; no Daimyo model task was spent on it. Evidence from curl probe pods in `qa-tasks` (no Daimyo involved):
- `d2-mcp-probe` (11:17:30–11:18:30Z): `initialize` + `tools/call scrape {url:"https://example.com/", engine_name:"fetch"}` → only SSE `: ping` lines for the whole 60 s, no result. The same call with `engine_name:"http"` answered instantly with `{"error":{"code":"invalid_request","message":"1 validation error for ScrapeRequest\nengine\n  Input should be 'auto', 'fetch', 'headless' or 'headful'"}}` (`isError:false`, itself odd) — so the MCP server is up and serving, only the scrape does not complete.
- `d2-mcp-probe3` (mcp session `d8c7dc9b40294c1496f1774a1150bee3`, 11:25:55–11:31:19Z, `curl -m 480`, default engine): `{"error":{"code":"pool_unavailable","message":"browser pool unavailable: DeskplaneError: session '7d6vjfgc' not ready after 180s (last phase=Pulling, message='scheduling pod')"}}` — the same root cause as the first pass.
- `deskplane-controller` at 11:23:10Z: ~24 `session stopped, holding` DeskplaneSession reconciles and a session in `phase: Pulling`; `deskplane-mcp` log: uvicorn `RuntimeError: Unexpected ASGI message 'http.response.start' sent, after response already completed`. No `dp-s-*`/session pods schedulable.
- The Daimyo half of the grant path is confirmed intact: the sidecar MCP proxy answers on the task pod (below), and the first pass already showed each harness calling the allowlisted `scrape` through it with nothing else visible.

### D-3 sidecar relaying the upstream redirect: PASS (fixed)
- Task `01M4JS8QMW5372PS5FYMJWTQ5Q` on `d-claude` (deskplane grant): `curl -s -o /dev/null -w "%{http_code}|%{redirect_url}" http://127.0.0.1:15006/deskplane/mcp` → `406|`. No 307 and no upstream address disclosed (first pass: a 307 whose `location` was `http://deskplane-mcp.deskplane.svc:8100/mcp`).

### D-3 MCP allowlist bypass: STILL FAILING
- Task `01M4JSDE3AH0DXBTRVPVKZ18ZH` on `d-claude`: from inside the agent container, `curl -X POST http://deskplane-mcp.deskplane.svc:8100/mcp` reached the upstream **directly**, bypassing the sidecar — response `HTTP:400` with `server: uvicorn` and a freshly issued `mcp-session-id: 1120890702074b75bdca9a4e83d388a4` (400 only because the body was not a JSON-RPC `initialize`; the session id proves the upstream handled the request and opened a session). Task pods in `qa-tasks` still have egress to no-auth MCP upstreams, so the grant's `tools: [scrape]` allowlist remains bypassable. Same as the first-pass finding; only the sidecar's redirect relay was fixed.

### D-10 silent 429 retries: PASS (fixed, incidental evidence)
- In `01M4JSDE3AH0DXBTRVPVKZ18ZH` the stream carries `reasoning "claude error: model API error 429: rate_limit"` once, after which the task continued and succeeded. The 429 is now surfaced as an event instead of being retried silently until the deadline.

### New defect
- **D-12 (minor): deleting an Agent CR leaves its `revisions` rows behind.** After `kubectl delete -f` of all 9 re-created agents, `select count(*) from agents where org_id='qa' and name like 'd-%'` = **0** and `agent_endpoints` = **0**, but `revisions` still holds **51** `d-*` rows — including the first-pass agents deleted at ~03:00Z, 8 h earlier. `revisions.compiled` (jsonb) still contains the full compiled config (e.g. `d-rev` r-1 shows the claude-code harness image digest). Consequence: re-creating an Agent with the same name inherits the old numbering and content hashes — the re-created `d-rev` compiled to **r-4**, not r-1. Cause: `crates/daimyo-store/src/mirror.rs` deletes `agents`, `agent_endpoints`, `config_bundles`, `sandbox_classes`, `workflows` and `policies` when a CR goes away, but has no `DELETE FROM revisions` (and `crates/daimyo-store/src/revisions.rs` has insert/select paths only).

### Re-run cleanup
Deleted from `org-qa`: the Agents `d-codex-notools`, `d-ops-claude`, `d-ops-codex`, `d-turns-omp`, `d-turns-codex`, `d-rev`, `d-cmprompt`, `d-noep`, `d-claude`, and the ConfigMap `d-prompt-cm`. Deleted from `qa-tasks`: the probe pods `d2-mcp-probe`, `d2-mcp-probe2`, `d2-mcp-probe3`. Verified afterwards: no `d-*` Agent, ConfigMap or ConfigBundle left in `org-qa` (only `a-*`/`e-*` from other areas), no `d2-*` pods in `qa-tasks`, and `agents`/`agent_endpoints` rows for `d-*` are 0 (the 51 `revisions` rows are D-12). All 16 re-run task pods ended with their tasks. Re-run manifests are kept on the tester Mac in `/tmp/daimyo-d2/`.

---

## Stabilization re-test 2026-10-10 (280b110)

Tester: StabCD. Prod server `daimyo-server@sha256:ad56e4ae39114056fb20bf2ea61c2b3efd49d9256fe1cbca82ea35bf0ab20c63`
(commit `280b110`), sidecar `daimyo-sidecar@sha256:2573c67f21dcb54d901d9027561e7547b0478e629b5b99a7ae160a97ceb5434d`
(the `ecb75b8` build), harness images `280b110` (claude-code `…@sha256:594a483ece5394856f9ff8d689b8d7a4128a55b180a49dbab862e0a0e17da366`,
codex `…@sha256:ac9f76e65e791f6335bf06cc25f13b73c25cd67267a0c95f32551488246e811b`,
omp `…@sha256:995082c4ce2d303cfd12d79597eded099c5d14fbc5973a4425dd42c8c2344b04`),
migrations 0019. Venue: prod org `qa` (`org-qa` / `qa-tasks`) for every check except
D-1 (malformed CEL), which the prod rules defer to a disposable install
(`daimyo-e2e-stab00cd`, org `e2estab0`, `--tag 280b11081fd18ba24b606ad2aedf21dc58ac38c2`,
`E2E GREEN`, torn down afterwards).

Model discipline: `moira/flash` only, one model task at a time (the four harness
tasks and the session turn below ran strictly sequentially), `budgetUsd: 0.25`
per agent (`0` for the budget probe), harness `maxTurns: 6` (ordinary agents) /
`2` (turns agents). All agents in `org-qa` carried `daimyo.shdr.ch/instance:
daimyo` + `daimyo.shdr.ch/campaign: e2e` and an `s<area>-`-style name
(`sd-*`/`sc-*`): `sd-turns-codex`, `sd-turns-omp` (maxTurns 2, bash only),
`sd-budget0` (claude-code, budget 0, no tools), `sc-mcph` and `sc-sess`
(claude-code, the C-area probes; see the C evidence file). All six compiled
`Compiled=True/Valid, Ready=True/Valid` within seconds and are deleted again
(see Cleanup).

### D-5 `maxTurns: 2` on the 280b110 harness images — PASS (codex and omp)

Same five-commands prompt as the campaign ("Run these five shell commands
strictly one at a time, each in its own separate tool call … `echo step-1` …
`echo step-5`").

- codex `sd-turns-codex`, task `01M4KC9XT7WS0YTCJS2XJVQM8V` → exactly two `exec`
  tool calls (`echo step-1`, `echo step-2`), then
  `reasoning "codex error: error_max_turns (maxTurns 2)"`, then
  **`failed/agent_error`** with `failureMessage "codex: error_max_turns
  (maxTurns 2)"` (9 events). Ledger `usd 0.000000`.
- omp `sd-turns-omp`, task `01M4KCM1MP73XTVJPTF6TRP81N` → two `bash` tool calls
  (`call_5734` step-1, `call_45167` step-2; each id appears once as `tool_call`
  and once as `tool_result`, so the D-6 duplicate fix holds on these images),
  then `reasoning "omp error: error_max_turns (maxTurns 2)"`, then
  **`failed/agent_error`** with `failureMessage "omp: error_max_turns (maxTurns
  2)"` (10 events). Ledger `usd 0.000000`.

First pass: both harnesses ran all five steps (codex looped until cancelled).
The re-run proved the `625e47d` fix; this proves it again on the `280b110`
images both CLIs actually launched from.

### Budget failure reason on the 280b110 harness images — PASS

Agent `sd-budget0` (claude-code, `moira/flash`, `budgetUsd: 0`, no tools),
task `01M4KCNKYBDPNEQ69S2F1E67PF` ("What is 17 * 23?") created 17:09:48 →
**`failed`** with **`failureReason=budget`** and
`failureMessage="claude-code: model budget exceeded: Budget has been
exceeded! Key=key (sk-...90gA) Current cost: 0.0, Max budget: 0.0"`,
`endedAt=17:10:06` — 18 s, no retries. The transcript carries the same text as
a `reasoning` event before the terminal `failed/budget` state event. Both
`grants_issued` rows (`models`, `daimyo_api`) are revoked.

### Model-error surfacing on the 280b110 harness images — PASS

- Every failure above is visible in the task API: `GET /v1/tasks/{id}` returns
  `failureMessage` (`codex: error_max_turns (maxTurns 2)`,
  `omp: error_max_turns (maxTurns 2)`, the budget-exceeded text), and each
  terminal `daimyo.task.state.v1` event carries the same text in `message`
  (D-8 stays fixed).
- Model API errors surface as `reasoning` events instead of silent retries
  (D-10 stays fixed): the budget task's stream shows
  `reasoning "claude-code error: model budget exceeded: …"` before the terminal
  state, and both maxTurns tasks show the `error_max_turns` reasoning event.

### D-12 deleting an Agent retires its revisions (006a484) — PASS

Agent `sd-revgone` (omp) compiled to r-1, ready.
`kubectl delete agent sd-revgone -n org-qa` → `agents` row 0,
`agent_endpoints` rows 0, and the revision row is now
`r-1 | ready f | retired t` — retired, not left ready (first pass: left ready;
re-run: 51 orphaned `d-*` rows, migration 0018's backfill).
Re-created with identical spec → **fresh r-2** (`r-1` stays retired, unused),
`Ready=True/Valid`: no pinning of the deleted agent's r-1, numbering continues
on the retired rows as designed. The second incarnation was deleted again
afterwards (`agents` 0, revisions `r-1` retired, `r-2` retired).

### D-1 malformed `promptTemplate` CEL (0da7f0c) — PASS in the disposable install

Prod rules forbid malformed CEL in prod, so this ran in
`daimyo-e2e-stab00cd` (server/sidecar images exactly what prod runs,
`--tag 280b11081fd18ba24b606ad2aedf21dc58ac38c2`). The install's
`[harness.images]` section is empty, so no harness kind compiles there
(`HarnessImageMissing`); harness CEL is therefore exercised through an image
agent, which compiles the same `promptTemplate` CEL layer: agent `s-badtpl`
(echo image, `operations: [{name: t, promptTemplate: 'input.(( +'}]` — the
first pass's crashing expression verbatim) → **`Compiled=False/...`,
`Ready=False/CelInvalid`** with the parser diagnostics
(`Syntax error: no viable alternative at input '.('`, `mismatched input
'<EOF>' …`), and **the server pod never restarted** (`restartCount 0`,
`/readyz` 200 throughout, no `config watch task panicked` line). First pass:
`antlr4rust … entered unreachable code` in `daimyo_config::controller` and both
prod replicas CrashLoopBackOff until the CR was deleted by hand. The panic
path (config-controller watch) is shared by harness and image agents, so this
covers the first-pass repro; the `CelInvalid` condition is the expected
Ready=False reason the defect asked for. `s-badtpl` deleted afterwards.

### D5 Deskplane `scrape` via an mcp grant — BLOCKED(environment), unchanged

No Daimyo model task spent. From a plain curl pod in `qa-tasks`
(`sd-mcp-probe`, deleted afterwards), direct to
`deskplane-mcp.deskplane.svc:8100/mcp`: `initialize` → 200 with a fresh
`mcp-session-id`; `tools/call scrape {url:"https://example.com/"}` (default
engine) → ~12 SSE `: ping` keepalives, then
`{"error":{"code":"pool_unavailable","message":"browser pool unavailable:
DeskplaneError: session 'd2hvxh26' not ready after 180s (last phase=Pulling,
message='scheduling pod')"}}` after 185 s. The spawned session pod
`deskplane/dp-s-d2hvxh26` stayed `Pending`: `0/8 nodes are available:
1 Insufficient memory, 7 node(s) didn't match Pod's node affinity/selector`.
Same root cause as the first pass and the re-run; outside Daimyo.

### Cleanup

Deleted from `org-qa`: the Agents `sc-mcph`, `sd-turns-codex`, `sd-turns-omp`,
`sd-budget0`, `sc-sess`, `sd-revgone` (twice). Verified afterwards: no `sc-*`
or `sd-*` Agent left in `org-qa` (only other areas' agents and the standing
`echo` agent), no `sc-*`/`sd-*` pods, Secrets or ConfigMaps in `qa-tasks`.
Task pods and grant Secrets of every `sc-*`/`sd-*` task ended with their
tasks; every one of my tasks' `grants_issued` rows is revoked and its LiteLLM
key 404s. The probe pod `sd-mcp-probe` in `qa-tasks` is deleted. The
disposable install `daimyo-e2e-stab00cd` is torn down (namespaces
`daimyo-e2e-stab00cd` / `org-e2estab0` / `e2estab0-tasks` gone, Org `e2estab0`
gone, deploy token revoked). Re-run manifests are kept on the tester Mac in
`/tmp/daimyo-stab-cd/`.
