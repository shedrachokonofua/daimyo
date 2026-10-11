# M7 — Declarative Agents, Outcomes Implementation Plan

> Uses post-rename vocabulary: **task** (was run), **approval** (was human task). Read the M1 plan's Global constraints. Edit locally; build and test only via `scripts/remote.sh` in a per-agent worktree and remote dir; pathspec commits; full gate incl. `SQLX_OFFLINE=true cargo build --workspace --all-targets` before every push.

**Spec:** §6.3 (declarative agents), §6.4 (outcomes), §9.1 `mcp` grant (landed separately), §11b (no machines: external MCP servers via `mcp` grants), §21 M7 row.

## Decisions

| # | Decision |
|---|---|
| Y5 | Declarative harness images: `daimyo-harness-claude-code`, `daimyo-harness-codex`, `daimyo-harness-omp`, built in CI from `harness/<kind>/Dockerfile` on the TS SDK (`sdk/typescript`), digests recorded in the server config and pinned into revisions at compile time. |
| Y6 | Outcome grader default: a built-in `grader` harness agent per org (claude-code harness, `sonnet` alias, fixed system prompt that returns `{passed, criteria}` JSON against the rubric). |

## Task A — Declarative harness agents

**Owns:** `daimyo-types` (`AgentSpec.harness`, `HarnessSpec`), `daimyo-config` (compile harness → revision: image digest from server config, rendered harness config JSON into the config bundle, `promptTemplate`/`outputSchema` per operation, default `ask` op), `harness/**` (three images), TS SDK harness runner (`sdk/typescript/src/harness/`), CI image jobs.
**Tests:** CRD round-trip of the §6.3 example; compile produces a Ready revision with digest + hash; changing the system prompt bumps the revision; `image`+`harness` → `HarnessAndImage`; harness runner unit tests per kind with recorded CLI streams; integration with FakeBackend serving the harness runner in-process against a fake model endpoint.

## Task B — Outcomes

**Built (§6.4, migration `0020_outcomes`):**

- `daimyo-types`: `OutcomeRequest` (`rubric` inline or `{configMap,key}`, `grader`, `maxIterations` 1–10, default 3), `ResolvedOutcome` (rubric text, `GraderRef`, `maxIterations`, `iteration`, `caller`), `Grade`/`Criterion`/`Feedback`, the grader's output schema and input shape, `FailureReason::Outcome`, `daimyo.task.graded.v1`.
- `daimyo-store`: `tasks.outcome`; `task_grades` (append-only, PK `(task_id, iteration)`, RLS, api+engine grants) with `grades::{insert,list}`; `ledger::sum_calls`.
- `daimyo-engine`: `outcome::judge` grades every schema-valid result. The grader runs as a **child task of the caller** (fresh context, input `{rubric, result, artifacts}`), so its spend is its own ledger row, it is admitted against the org and project budget on its own projection, and the caller's cancel cascades to it. Verdicts: pass → `succeeded`; fail with iterations left → a **same-pod retry** (a session turn or a harness agent: the feedback is written into the task's input and another `message/stream` goes to the same pod) or a **follow-up task** (an image agent: same operation and principal, endpoint re-resolved from `stable`, the caller's deadline remainder, `feedback` merged into `input`, and `outcome.caller` naming the task the verdict folds back to); fail with none left → `failed/outcome`. The caller waits non-terminal for its follow-up, then folds the follow-up's terminal state, result and failure reason onto itself. Both waits heartbeat the lease that guards them (the task's, or the session's for a turn), so a slow grader never makes the task adoptable. Grades and the graded event always land on the caller's task, whichever attempt produced them. Session turns grade in `finish_turn` and re-send in `drive_turn`; a turn mid-loop is skipped by the session's lost-turn recovery, and a retry's `Started` event no longer re-transitions a running turn.
- `daimyo-api`: `outcome` on task create, session create and session send, resolved by `api::outcome::resolve_for` — the rubric ConfigMap is read from `org-<org>` only when the rubric is a reference (a cluster that cannot be reached is `unavailable`, never a silent missing key), and the grader must have a Ready `stable` revision serving its operation, else `invalid-input`. `grades` appears on the task view once the task is terminal and is omitted before that. MCP `task_create`, `session_create` and `session_send` advertise and accept the same object (parsed from raw JSON so the advertised shape stays the documentation). The archive record carries the grades and its calls' summed spend; `daimyo_outcome_grades_total{org,verdict}` counts every grade.
- `daimyoctl`: `run --rubric <file.md> [--grader <agent>.<operation>|<project>/<agent>.<operation>] [--max-iterations <n>]`.

**Not built:** the per-org built-in `grader` harness agent of decision Y6. An omitted `grader` resolves to `grader/grader.grade` and is refused `invalid-input` until that agent exists and is Ready, so provisioning it is still open (it belongs with Task A's harness images).

**Verified on aether** (disposable install `daimyo-e2e-outcomes`, org `e2eoutco`, server/sidecar/daimyoctl at `e7dc394c`, which carries these commits): a new `examples/rubric-grader` image grades deterministically — `"draft" not in result or "feedback" in result` — so the install's fake LiteLLM (an OpenAI-only text stub, no Anthropic endpoint) is not in the loop, and no model spend was needed. Driven through the public surface by `daimyoctl run <org>/marrow/echo.say -f in.json --rubric rubric.md --grader marrow/m7outcomes-grader.grade --max-iterations N --follow`:

| Case | Task | End state | Grades on the caller |
|---|---|---|---|
| first grade passes | `01M4M31T45T37JK8C78BY3NW15` | `succeeded` | 1: passed |
| fail, then pass | `01M4M32R3GHZ3RQ7XERJNAE4AT` | `succeeded` | 1: failed, 2: passed |
| exhausted (`maxIterations: 1`) | `01M4M34DYC0989MK6R91DBT5SY` | `failed`, reason `outcome`, "the result failed its rubric after 1 attempts", rejected result kept | 1: failed |

The middle case is the fold-back: the follow-up `01M4M33EKQKW2FCS8TZVNBVNQV` ran with `outcome.caller` naming the caller and its input carrying `feedback`, and **both** grades plus both `daimyo.task.graded.v1` events landed on the caller's task, which is the one the CLI returned. Every writer and grader task has its own ledger row. `daimyo_outcome_grades_total{org="e2eoutco"}` read `passed 3`, `failed 4` — the seven grades the run recorded. The install, its Org, cluster roles and the registry deploy token were torn down afterwards.

The run also surfaced a deployment requirement, now in §6.4: the graded agent's revision must list the grader's call **and its own operation** in `calls`, because an image agent's follow-up re-invokes that operation as the caller's call. Without the self-entry the follow-up is refused and the caller ends `failed/outcome` naming the refusal (observed on `01M4M2XD5V18YVNJ00XX1FQ247` before the fix).

**Tests:** engine `outcomes` — pass on the first grade; fail → feedback → pass through a follow-up, with both grades on the caller; exhausted iterations → `failed/outcome` keeping the rejected result; the grader's spend in the caller's ledger; the archive record's grades and summed cost. Engine `sessions` — a turn's outcome retries in the **same pod** (one launch, two messages, the second carrying feedback) and passes on the revision. API — the resolved outcome stored on the task; the built-in grader and the 3-iteration default; empty rubric, `maxIterations` 0/11 and an unready grader → `invalid-input`; a ConfigMap rubric without a cluster → `unavailable`. The MCP advertise/fit test covers the new argument on all three tools.

## Task D — Durable tasks (§8.7)

**Built (§8.7, migration `0025_durable_tasks`):**
- `daimyo-types`: `AgentSpec.durability {onLost, maxResumes}`, `TaskContext.resume` + `InterruptedToolCall`, `tool_call.server`, `daimyo.task.resumed.v1`, the `GrantsFile.journal` sink, `DAIMYO_JOURNAL`. Migration: `tasks.resumes_used`, `sessions.forked_from` / `forked_at_turn`.
- `daimyo-archive::journal`: manifest, chains, segments and prefixes; `Manifest::forked(turn)` keeps the newest chain at or before `turn` and the increments tagged at or before it.
- sidecar `journal.rs`: `POST /journal/events`, `POST /journal/turn`, `POST /journal/sync`, `GET /journal/manifest` on 15000; interval sync; incremental workspace archives with compaction and deletions; `restore-journal`; the MCP replay guard (`mcp__<server>__<tool>` and `<server>/<tool>` names, an unsafe retry answered `tool_interrupted` once, unsafe batches refused whole).
- `daimyo-engine`: `lost_or_resume` (budget, `daimyo.task.resumed.v1`, waits out a terminating pod before it resumes or ends `lost`, c768273); session fork `POST /v1/sessions/{id}:fork`; `daimyoctl sessions fork`.
- SDKs: TS and Python journal events; `ctx.resumed` / `ctx.interrupted`; the harness runner resumes a durable one-shot CLI natively with the interrupted-call notice.
- Fork leak fixed (3434faa). Root cause: session pods never got `DAIMYO_JOURNAL=1`, so the SDK posted no events, the sidecar never tagged a turn, every state archive was untagged, and `forked()` kept every increment, including the parent's turn 2 transcript. Fix: the env var on journalling session pods; `POST /journal/turn` archives what the previous turn left before its CLI or handler runs, then tags later archives with the new turn; the SDKs call it at turn start and `/journal/sync` at turn end.

**Not built / open:**
- A journal written before 3434faa has no turn tags. A fork of such a session restores the parent's latest state, not `atTurn` (the §8.7 bound is not met for those sessions).
- The SDKs drop a failed event post silently (by design, §8.7). That is how the untagged-journal defect stayed hidden; a failed turn-start post does fail the turn.
- Verified on claude-code only. Codex and omp durable resume and fork are untested on aether.
- Ruff is not installed in the Coder Python env, so the Python lint gate was not run; pytest and the other gates were.

**Verified on aether** (install `a1b2c3d4`, org `e2ea1b2c`, server, sidecar, daimyoctl and claude-code harness at `3434faa3ab94df966bf809692f5b515387348fac`, `--real-litellm`):
- Base gate: task succeeded, kata, no grant secret in the agent, server-kill adoption.
- Kill probe: `durable-probe` task `01M4MFPSE1T5RMF5NJJVD4552Z` was running with `fake_slow_write` in flight; its pod was deleted mid-call. `daimyo.task.resumed.v1` (attempt 1) was recorded, the task `succeeded`, `tasks.resumes_used = 1`, and the fake server's count went 0 → 1.
- Fork probe: parent `01M4MFPKK4JK03V4YJRW3W75C9` answered `OK`, `BETA`. Fork `01M4MFQS5EEN082Z3FKFMH5SGS` at `atTurn: 1` lists `["OK"]` and recalls `ALPHA-7`; the parent lists `["OK", "BETA"]`.

**Tests:** sidecar `journal_tests` (11, incl. `a_turn_tags_the_state_it_wrote_and_no_later_state`) and the replay-guard tests; engine `sessions` (41, incl. `forking_a_session_at_a_turn_copies_its_context`, which asserts the forked pod's `DAIMYO_JOURNAL`) and `durable.rs`; TS SDK (122); Python SDK (48).
**Spec:** the §8.7 decisions block (journal layout, the sink in the grants file, `restore-journal`, the replay guard, the fork, turn tags); `DAIMYO_JOURNAL` in §13.3; `tool_call.server` in §13.4.

## Task E — Tool permission policies and approvals (§9.4)

**Built (§9.4, migration `0024_tool_policies`):**

- `daimyo-types`: `tool_policy` — `ToolPolicy` (`allow`/`deny`/`ask`/`auto`), `ToolPolicyEntry {name, policy, when?}`, the `mcp` grant's `tools` entries (`McpTool`: a plain name is the §9.1 allowlist shorthand for `allow`, or `{name, policy, when?}`), `harness.tools` groups (`HarnessTool`: `false`/`true` or `{policy, when?}`), `Org.spec.toolPolicies`, the grants-file `ToolPolicies` block (org entries, harness entries, `approvalTimeoutSecs`, and the `{org, project, agent, task, session}` context CEL sees), `ToolDecision` with the `deny` > `ask` > `allow` lattice, glob matching, and `redact_arguments` (secret-key redaction, 256-char strings, 32 array items, depth 8, 16 KiB total). `ports::DECISION` = 15008.
- `daimyo-config`: `CompiledRevision.toolPolicies` carries one entry per enabled harness group (absent for image agents, so their content hash is unchanged); every `when` rule is compiled at controller time, and a malformed entry — an `auto` with no rule, or an empty name — is a new `ToolPolicyInvalid` condition rather than `CelInvalid`.
- `daimyo-store`: `approvals` grows `kind` (`workflow`|`tool`), `task_id`, `session_id`, `server`, `tool`, `arguments`, `note` and `scope`, with `workflow_run_id`/`step_path` nullable and a CHECK keeping each kind's shape; `insert_tool`, `get_for_task`, `find_session_allow`, `resolve_tool`, `expire_open_tool`, `cancel_for_ended_tasks`.
- `daimyo-workflow`: `Approvals` parks (`park_tool_call`: task-token-only, a prior `allow_session` short-circuits, redacted arguments, assignees are the task's creating user principal, `daimyo.approval.v1`, the `ask` audited), polls (`tool_approval`, expiring lazily on a poll past the timeout), audits rule decisions (`report_tool_call`), and sweeps (`sweep_tool_approvals` + `run_tool_sweep` under `LockKey::ToolApprovals`). `resolve`/`resolve_with_note` split into workflow and tool branches: a tool approval takes `allow_once`, `allow_session` (recording the scope later calls match) or `deny` with a note, and never flags a workflow run.
- `daimyo-api`: `POST /v1/tasks/{id}/tool-approvals`, `GET /v1/tasks/{id}/tool-approvals/{approval}` and `POST /v1/tasks/{id}/tool-calls`, all task-token-scoped; `ApprovalDoc` carries `kind`/`task`/`session`/`server`/`tool`/`arguments`/`note` with `workflowRunId` and `stepPath` now optional; `POST /v1/approvals/{id}:resolve` and MCP `approval_resolve` take `note`.
- `daimyo-broker`: mint writes the policy block from `Org.spec.toolPolicies` plus the pinned revision's harness entries and `[toolPolicies] approvalTimeoutSecs`; an entry that does not parse fails the mint rather than being dropped.
- `daimyo-sidecar`: `policy.rs` is the engine (org and per-grant and harness entries, CEL through `daimyo-expr`, first match in declaration order, the more restrictive level winning, `auto` failing closed, `hides_mcp` for tool lists, `PolicyWatch` recompiling CEL only when the grants file's generation moves); `approval.rs` parks, polls and audits through the task's own API grant; `mcp.rs` decides every `tools/call` after the allowlist, parks an `ask`, refuses a whole batch on any denial, and refuses an `allow` whose audit row did not land; `decision.rs` serves 15008 (`POST /permission` and a minimal MCP `permission_prompt`) and is bound only when a policy block exists.
- `daimyo-server`: `[toolPolicies] approvalTimeoutSecs` (default 600) and the sweep loop.
- Harness runner (`sdk/typescript`): the bundle's per-group policy is parsed and resolved; Claude Code gets `--permission-prompt-tool mcp__daimyo__permission_prompt` with the sidecar added to its MCP config, no `--permission-mode dontAsk`, hooked groups dropped from `--allowedTools`, and `MCP_TOOL_TIMEOUT` raised above the approval timeout; omp loads `permission-extension.ts`, whose `tool_call` handler asks `POST /permission` and blocks on a denial (failing closed when the endpoint cannot answer); Codex `exec` cannot answer an approval headless, so an `ask`/`auto` group is switched off like a denied one. A denied group's tools never reach any CLI. `main.ts` probes 15008 once, so an agent without policies keeps the pre-approved fast path.
- `daimyoctl`: `approvals ls` gained KIND and TOOL columns (a tool approval shows `<server>/<tool>`, a workflow one `<run>:<step>`); `approvals resolve --note`, with `--values` now optional because a tool approval has no form.

**Not built:** the aether acceptance run (a harness agent's Deskplane MCP tool under `ask`, resolved from the phone through MCP `approval_resolve`).

**Tests:** sidecar `policy` unit tests — the defaults (MCP `ask`, built-in `allow`), agent entries and globs in declaration order, an org floor beating a looser agent entry and an agent tightening an org `ask`, an org entry alone, `auto` deciding per call and failing closed on an error or an unknown answer, CEL seeing `{tool, args, agent, task, session, principal}`, and an `auto` with no rule denying. Sidecar `policy_tests` end to end against a fake MCP server and a fake Daimyo API — a denied tool is hidden from `tools/list` and refused without reaching upstream, an `ask` parks and resumes on approve so the call reaches upstream, a rejection returns the approver's note to the agent, an unresolved approval expires into a denial, an org `*delete*` deny beats an agent allow and is audited as `org:*delete*=deny`, and an unlisted tool on an allowlisted grant is refused before any policy while an allow is audited as `agent:<tool>=allow`. SDK `harness.test.ts` — the bundle's policies resolve, Claude's hooked argv and MCP config and timeout, Claude without the endpoint unchanged, Codex switching off an `ask` group, omp's `--extension` and `DAIMYO_PERMISSION_URL`, and omp without the endpoint unchanged.

## Task F — `s3` grant, files, mounts (§11c.1–2)

**Owns:** `IssuedGrant::S3` + broker mint, sidecar S3 endpoint (15007; SigV4 verify-free proxy that parses bucket/key from path-style and virtual-host requests, enforces prefixes with `self`/`owner` placeholders, re-signs with `aws-sigv4`, streams; handles ListObjectsV2 prefix checks, multipart upload, presign-free), launcher env (`AWS_ENDPOINT_URL`, dummy keys), files API + `files` table + lifecycle sweeper, mounts (`files: [{key|prefix, path}]` through the restore init container), MCP `files_*`, `session_send`/`task_create` `files`, Cedar `file::*`, `daimyoctl files`.
**Tests:** `aws s3 cp`/`ls`/multipart through the sidecar inside a test container (or the Rust `aws-sdk-s3` client in-process) against dev S3; prefix escape → AccessDenied; placeholder resolution; mount copies files before the agent starts; presigned upload/download round trip.

### Built

| Piece | Where | Sha |
|---|---|---|
| `IssuedGrant::S3`, broker mint resolving `<self>`/`<owner>` to concrete prefixes, launcher `AWS_ENDPOINT_URL`/`AWS_REGION`/dummy keys | `daimyo-types` grants+crd, `daimyo-broker`, supervisor + session env | `119e81f` |
| Sidecar S3 endpoint on `127.0.0.1:15007`: path-style and virtual-hosted parsing, bucket + prefix + access check, `ListObjectsV2` prefix check, SigV4 re-sign, 403 `AccessDenied` otherwise | `bins/daimyo-sidecar/src/s3.rs` | `119e81f` |
| Bodies stream in **both** directions: the signature carries `UNSIGNED-PAYLOAD` instead of a digest, and a request whose `Content-Length` passes the §17 cap is refused before its body is read | `s3.rs::forward` | `ae29c52` |
| Files API: presigned upload / list / download / `:complete` / delete, `files` table (0022), quotas (1 GiB object, 100 GiB + 100 000 per org), 30-day `expiresAt` cap, audit row per mutation | `daimyo-api/src/routes/files.rs`, `daimyo-engine/src/files.rs`, `daimyo-store/src/files.rs` | `9f48e43` |
| Expiry sweeper: runs on the broker sweep tick **under `LockKey::Sweeps`** (new `SweepTick` hook on `task_sweeper`), deletes the object and the row, audits each delete as `daimyo:sweeper` | `daimyo-broker/src/sweep.rs`, `wiring.rs`, `files.rs::sweep_expired` | `ae29c52` |
| Cedar `file::read/write/delete`; **stricter task rule**: a task reads what its caller could read and writes only `agents/<agent>/home/` + `tasks/<id>/` | `daimyo-authz` baseline+schema+entities | `1b31acb` |
| Task file inputs end to end: `files: [{key\|prefix, path}]` on `task_create`, admission checks shape + read authz + existence + the 1 GiB total, `tasks.files` (0027), presigned at **launch** so a queued or adopted task gets fresh URLs, `fetch-inputs` init container after `restore-workspace`, sidecar `inputs` command writes `/workspace/inputs`, `task.json` names them | `daimyo-types/src/files.rs`, `admission.rs`, `supervisor.rs`, `daimyo-launcher`, `bins/daimyo-sidecar/src/inputs.rs`, `daimyo-archive` | `2472482`, `3f79eb2` |
| Session turn inputs: `session_send` takes `files`, validated exactly as a task's; a pod launch presigns the next pending turn's inputs; a turn carrying inputs the live pod never fetched **snapshots and relaunches** it rather than serving the turn without them | `daimyo-engine/src/session/mod.rs` + `supervise.rs` | `bf4b4b4`, `fd7408a` |
| MCP `files_upload` (inline base64 body to the 10 MiB cap, else the presigned PUT), `files_list`, `files_get`; `task_create` and `session_send` take `files` | `daimyo-api/src/routes/mcp.rs` | `da79871` |
| `daimyoctl files ls\|put\|get\|rm`: listing and deletion through the API, uploads and downloads straight to the bucket through the presigned URL | `bins/daimyoctl` | `e7dc394` |

**Decisions worth keeping:**

- Cedar 4.13 has no string-prefix match (`startsWith` is not an extension function), so a `File` entity carries `prefixes` — every directory prefix of its key — and the task rules test `resource.prefixes.contains(principal.agent_home)`.
- A task's caller is the **outermost link of its token's act chain**. `row_act` names the creator only when the stored chain does not already head with them: a task creator's chain already does (`act_chain` names the actor first), a user or service creator stores none. The Task entity exposes it as `caller`.
- The files API authorizes against the **row's** owner, not the requester's `sub`; using the requester made the owner rule trivially true for every object.
- Existence and size come from a 1-byte ranged GET, not a prefix LIST: it needs only object-level access, which is all a scoped credential may have.
- Inputs are presigned at launch, never at admission — a presigned URL lives 10 minutes and a task may queue longer.
- A session pod carries the inputs of the turn it is about to serve and remembers them; a later turn with different inputs restarts the pod. An input is never silently dropped.

### Open

- A live `aws s3 cp`/multipart round trip through the sidecar against dev S3. The sidecar's bucket, prefix, `..`, encoded-slash and read-only rules are unit-tested; the re-signed streaming path is exercised only by the presigned-URL tests so far.
- Disposable-install verification with the in-install e2e S3.
- Prefix-entry inputs (`prefix:` rather than `key:`) are implemented but untested: they need a bucket LIST, and the dev S3 credential the engine tests use appears to lack `s3:ListBucket`.

## Task G — Memory stores (§11c.3)

**Owns:** migration (`memory_stores`, `memory_versions`, `memory_chunks` with pgvector), store modules, `Agent.spec.memory`, mount + periodic diff sync in the sidecar (write-back on turn end and every 60 s while hot), system-prompt note for harness agents, `DAIMYO_MEMORY` env, REST/CLI/MCP `memory_*`, indexer loop (chunk, embed through LiteLLM embedding alias, FTS), `memory_search` built-in MCP tool in the sidecar (hybrid BM25 + vector with RRF), built-in `dreamer` harness agent + `memory dream` command producing a candidate version set gated by an approval.
**Tests:** write in one session, read in the next; perUser isolation; every write versioned + restore; search ranks the right note above distractors (fixture corpus); dream on fixture transcripts produces a candidate and applies only after approval; read-only store refuses writes.

## Gate (aether)

`scripts/e2e-aether.sh --m7`: the full §21 M7 acceptance list (MCP grant to a browser MCP server, tool approval from the phone, harness `researcher` via `kubectl apply`, file attachment + `aws s3 cp`, memory note found by `memory_search` in a later session, approved dream, outcome iteration).
