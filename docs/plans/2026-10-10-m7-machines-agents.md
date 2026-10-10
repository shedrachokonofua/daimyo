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

**Tests:** engine `outcomes` — pass on the first grade; fail → feedback → pass through a follow-up, with both grades on the caller; exhausted iterations → `failed/outcome` keeping the rejected result; the grader's spend in the caller's ledger; the archive record's grades and summed cost. Engine `sessions` — a turn's outcome retries in the **same pod** (one launch, two messages, the second carrying feedback) and passes on the revision. API — the resolved outcome stored on the task; the built-in grader and the 3-iteration default; empty rubric, `maxIterations` 0/11 and an unready grader → `invalid-input`; a ConfigMap rubric without a cluster → `unavailable`. The MCP advertise/fit test covers the new argument on all three tools.

## Task D — Durable tasks (§8.7)

**Owns:** `daimyo-types` (`AgentSpec.durability {onLost, maxResumes}`, `TaskContext.resume` + `InterruptedToolCall`, `tool_call.server`, `daimyo.task.resumed.v1`, the `GrantsFile.journal` sink), migration 0025 (`tasks.resumes_used`, `sessions.forked_from`/`forked_at_turn`), `daimyo-archive::journal` (the manifest/chain/segment layout, prefixes, fork filtering), the sidecar journal (`journal.rs`: `POST /journal/events|sync` + `GET /journal/manifest` on 15000, the interval sync, incremental workspace archives with compaction and deletions, SigV4 to the org bucket, the `restore-journal` init-container command, the MCP replay guard), `daimyo-engine` resume (the supervisor's `lost_or_resume`: budget, `daimyo.task.resumed.v1`, grants reuse through `Backend::read_grants`, journal restore and the `task.resume` message) and session fork (`POST /v1/sessions/{id}:fork {atTurn?}`), the launcher (`journal_restore` on `LaunchSpec`, the `restore-journal` init container, `read_grants`), the broker's `journal_sink`, both SDKs (journal posting, `ctx.resumed`, harness one-shot session persistence + native resume + the interrupted-call notice), and `daimyoctl sessions fork`.
**Tests:** the sidecar journal round-trips against dev S3 (events flush on a tool result, the incremental chain carries changes and deletions, a restore replays base + increments, a resumed journal continues the sequence); the replay guard (an unsafe retry is answered `tool_interrupted` once, a read-only retry is forwarded, a different call passes); engine `tests/durable.rs` (a pod deleted mid-task is resumed within `maxResumes` and completes, `onLost: fail` keeps `lost`, an exhausted budget ends `lost`, the resume message carries the interrupted call); session fork (an independent session with the parent's context up to `atTurn`).
**Spec:** the §8.7 decisions block (journal layout, the sink in the grants file, `restore-journal`, the replay guard), `DAIMYO_JOURNAL` in §13.3, `tool_call.server` in §13.4.

## Task E — Tool permission policies and approvals (§9.4)

**Owns:** `daimyo-types` (policy types on `mcp` grants and `harness.tools`), sidecar policy engine (CEL `when` via a small embedded evaluator or a decision call to the API) + MCP `tools/call` hold, sidecar decision endpoint for harness permission hooks, harness runner wiring (Claude Code `--permission-prompt-tool` as a local MCP tool served by the sidecar, Codex approval policy, omp permissions), approvals generalization (workflow approvals and tool approvals share the `approvals` table, routes, MCP tools, CLI), `daimyo.approval.v1` events, audit.
**Tests:** allow/deny/ask/auto per tool and glob; `ask` holds the call until resolved (once/session/deny) and denies at timeout; harness bash call gated through the hook; deny hides the tool from `tools/list`; audit rows per decision.

## Task F — `s3` grant, files, mounts (§11c.1–2)

**Owns:** `IssuedGrant::S3` + broker mint, sidecar S3 endpoint (15007; SigV4 verify-free proxy that parses bucket/key from path-style and virtual-host requests, enforces prefixes with `self`/`owner` placeholders, re-signs with `aws-sigv4`, streams; handles ListObjectsV2 prefix checks, multipart upload, presign-free), launcher env (`AWS_ENDPOINT_URL`, dummy keys), files API + `files` table + lifecycle sweeper, mounts (`files: [{key|prefix, path}]` through the restore init container), MCP `files_*`, `session_send`/`task_create` `files`, Cedar `file::*`, `daimyoctl files`.
**Tests:** `aws s3 cp`/`ls`/multipart through the sidecar inside a test container (or the Rust `aws-sdk-s3` client in-process) against dev S3; prefix escape → AccessDenied; placeholder resolution; mount copies files before the agent starts; presigned upload/download round trip.

## Task G — Memory stores (§11c.3)

**Owns:** migration (`memory_stores`, `memory_versions`, `memory_chunks` with pgvector), store modules, `Agent.spec.memory`, mount + periodic diff sync in the sidecar (write-back on turn end and every 60 s while hot), system-prompt note for harness agents, `DAIMYO_MEMORY` env, REST/CLI/MCP `memory_*`, indexer loop (chunk, embed through LiteLLM embedding alias, FTS), `memory_search` built-in MCP tool in the sidecar (hybrid BM25 + vector with RRF), built-in `dreamer` harness agent + `memory dream` command producing a candidate version set gated by an approval.
**Tests:** write in one session, read in the next; perUser isolation; every write versioned + restore; search ranks the right note above distractors (fixture corpus); dream on fixture transcripts produces a candidate and applies only after approval; read-only store refuses writes.

## Gate (aether)

`scripts/e2e-aether.sh --m7`: the full §21 M7 acceptance list (MCP grant to a browser MCP server, tool approval from the phone, harness `researcher` via `kubectl apply`, file attachment + `aws s3 cp`, memory note found by `memory_search` in a later session, approved dream, outcome iteration).
