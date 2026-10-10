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

**Owns:** `daimyo-engine` (`outcome` on CreateTask/SendMessage; grader loop: grader task with fresh context, feedback as next turn or re-task with `input.feedback`, `maxIterations`, verdict → `succeeded` or `failed/outcome`, grades in the task view), `daimyo-api`/MCP/CLI surfaces (`--rubric file.md`), built-in grader agent provisioning.
**Tests:** pass on first grade; fail→feedback→pass; exhaust iterations → failed/outcome; grader spend counted in the budget; session turn with outcome uses the same pod.

## Task E — Tool permission policies and approvals (§9.4)

**Owns:** `daimyo-types` (policy types on `mcp` grants and `harness.tools`), sidecar policy engine (CEL `when` via a small embedded evaluator or a decision call to the API) + MCP `tools/call` hold, sidecar decision endpoint for harness permission hooks, harness runner wiring (Claude Code `--permission-prompt-tool` as a local MCP tool served by the sidecar, Codex approval policy, omp permissions), approvals generalization (workflow approvals and tool approvals share the `approvals` table, routes, MCP tools, CLI), `daimyo.approval.v1` events, audit.
**Tests:** allow/deny/ask/auto per tool and glob; `ask` holds the call until resolved (once/session/deny) and denies at timeout; harness bash call gated through the hook; deny hides the tool from `tools/list`; audit rows per decision.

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
| Cedar `file::read/write/delete` on a `File` resource; **stricter task rule**: a task reads what its caller could read and writes only `agents/<agent>/home/` + `tasks/<id>/` | `daimyo-authz` baseline+schema+entities | `1b31acb` |
| Task file inputs end to end: `files: [{key\|prefix, path}]` on `task_create`, admission checks shape + read authz + existence + the 1 GiB total, `tasks.files` (0027), presigned at **launch** so a queued or adopted task gets fresh URLs, `fetch-inputs` init container after `restore-workspace`, sidecar `inputs` command writes `/workspace/inputs`, `task.json` names them | `daimyo-types/src/files.rs`, `admission.rs`, `supervisor.rs`, `daimyo-launcher`, `bins/daimyo-sidecar/src/inputs.rs`, `daimyo-archive` | `2472482`, `3f79eb2` |

**Decisions worth keeping:**

- Cedar 4.13 has no string-prefix match (`startsWith` is not an extension function), so a `File` entity carries `prefixes` — every directory prefix of its key — and the task rules test `resource.prefixes.contains(principal.agent_home)`.
- A task's caller is the **outermost link of its token's act chain**. `row_act` names the creator only when the stored chain does not already head with them: a task creator's chain already does (`act_chain` names the actor first), a user or service creator stores none. The Task entity exposes it as `caller`.
- The files API authorizes against the **row's** owner, not the requester's `sub`; using the requester made the owner rule trivially true for every object.
- Existence and size come from a 1-byte ranged GET, not a prefix LIST: it needs only object-level access, which is all a scoped credential may have.
- Inputs are presigned at launch, never at admission — a presigned URL lives 10 minutes and a task may queue longer.

### Open

- **Session inputs**: `SendMessage.files`, and the hot-pod case — a turn carrying inputs the running pod never fetched must restart the pod (snapshot, relaunch with restore + `fetch-inputs`) rather than drop them silently.
- **MCP** `files_upload` (inline body to 10 MiB, else the presigned URL), `files_list`, `files_get`, and the `files` param on `task_create`/`session_send`.
- **`daimyoctl files ls|put|get|rm`.**
- A live `aws s3 cp`/multipart round trip through the sidecar against dev S3. The sidecar's bucket, prefix, `..`, encoded-slash and read-only rules are unit-tested; the re-signed streaming path is exercised only by the presigned-URL tests so far.
- Disposable-install verification with the in-install e2e S3.

## Task G — Memory stores (§11c.3)

**Owns:** migration (`memory_stores`, `memory_versions`, `memory_chunks` with pgvector), store modules, `Agent.spec.memory`, mount + periodic diff sync in the sidecar (write-back on turn end and every 60 s while hot), system-prompt note for harness agents, `DAIMYO_MEMORY` env, REST/CLI/MCP `memory_*`, indexer loop (chunk, embed through LiteLLM embedding alias, FTS), `memory_search` built-in MCP tool in the sidecar (hybrid BM25 + vector with RRF), built-in `dreamer` harness agent + `memory dream` command producing a candidate version set gated by an approval.
**Tests:** write in one session, read in the next; perUser isolation; every write versioned + restore; search ranks the right note above distractors (fixture corpus); dream on fixture transcripts produces a candidate and applies only after approval; read-only store refuses writes.

## Gate (aether)

`scripts/e2e-aether.sh --m7`: the full §21 M7 acceptance list (MCP grant to a browser MCP server, tool approval from the phone, harness `researcher` via `kubectl apply`, file attachment + `aws s3 cp`, memory note found by `memory_search` in a later session, approved dream, outcome iteration).
