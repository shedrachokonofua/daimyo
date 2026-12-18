---
id: SPEC-0003
status: review
created: 2026-10-25
updated: 2026-10-25
---

# Molecule runtime: agent runs as wasm instances, not pods

Status: design, 2026-10-25, branch `molecule-runtime`. Builds on SPEC-0001 (`2026-10-06-daimyo-v1-design.md`) and molecule's design (`so/molecule`, `docs/specs/2026-10-13-molecule-design.md`, §8 "Daimyo is one embedder").

## 1. Summary

An Agent whose harness is `molecule` runs each task and each session turn as a wasm component instance (molecule's stock `molecule-agent`) inside a wasmtime host that daimyo operates: the **molecule runner pool**. No pod, no Kata VM, no Kubernetes API call per task. A run starts in milliseconds (§12) instead of the seconds a Kata pod takes.

For customers the change is one field:

```yaml
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Agent
metadata: { name: helper, namespace: org-personal }
spec:
  project: personal
  harness:
    kind: molecule
    model: aether/qwen3.8-flash-next
    systemPrompt: You help with code in the workspace.
    tools: { bash: true, files: true }
  grants:
    - name: models
      model: { models: [aether/qwen3.8-flash-next], budgetUsd: 1 }
    - name: repo
      git: { repo: so/scratch, access: write }
    - name: web
      mcp: { url: http://web-mcp.example.svc:8000/mcp, tools: [search] }
  sessions: { enabled: true }
```

Everything else (admission, quotas, budgets, grants, tool policies and approvals, task and session events, SSE, the ledger, the archive, audit, idempotency, outcomes) is the existing machinery, unchanged.

## 2. Goals and non-goals

Goals (molecule §8):

1. `molecule:model` over the agent's model grants: the per-task LiteLLM virtual key (budget, model allowlist, spend read back into the ledger).
2. `molecule:tools` over MCP grants and `molecule:policy` over the tool permission policies (§9.4 of SPEC-0001): allow / ask / deny, approvals, audit.
3. `molecule:git/remote` over git grants, including group patterns and per-agent identities.
4. Molecule events mapped to daimyo's agent event vocabulary (§13.4), so Cicada, SSE streams and every other consumer see molecule runs like any other.
5. One-shot tasks and session turns, with session state from molecule's serialized state (molecule §2.2); interrupt and cancel through molecule's control interface.
6. A wasm instance per run, epoch deadlines, memory caps, no ambient network, commands as components.
7. Operationally hands-off: one Helm switch; no per-org setup; no runner details in any customer-facing resource.

Non-goals (v1 of this runtime):

- Running wasm in daimyo-server. The control plane runs no agent code (D-M1).
- Arbitrary images or native binaries: molecule's toolset only (molecule §1).
- `kubernetes` and `tunnel` grants, read-write mounted claims (SPEC-0001 §11c.4), and sandboxes for molecule agents (§10).
- A mid-turn "steer" message in daimyo's API. Daimyo has none today: a session message with `interrupt: true` cancels the running turn and runs next (SPEC-0001 §11a.3). That maps onto molecule's cooperative cancel (§8).

## 3. Decisions

| # | Decision | Rationale |
|---|---|---|
| D-M1 | The wasmtime host runs in a **separate runner pool** (`daimyo-molecule`, a StatefulSet in the release namespace), not in daimyo-server | Operator decision (2026-10-25): no agent workload on the control plane. A wasmtime fault, a JIT memory spike or a runaway run cannot take the API, the engine or the controller down; the pool scales and restarts independently |
| D-M2 | Our own small runner over `molecule-host`, **not wasmCloud** | Both embed the same `molecule-host` and take the same hooks (`molecule-wasmcloud::MoleculePlugin::new(HostConfig)`), so wasmCloud saves no binding work. What it adds is a scheduler (lattice, workload deployments) parallel to the engine's claims, leases, quotas and adoption (SPEC-0001 §8.5, D17): two sources of truth for "is this run alive". Its unit is one deployed workload per agent with calls serialized per workload, so a run per task would be a deploy/undeploy per task. A wasmCloud host group can still sit behind the same `Backend` later |
| D-M3 | Molecule is **a harness kind**, `harness.kind: molecule` | Declarative agents already compile a prompt, skills, tools, model alias, operations and templates into a versioned, fingerprinted revision (§6.3). Molecule needs exactly that, not an image |
| D-M4 | The agent component is pinned by digest through the existing `[harness.images]` map: `molecule = "molecule-agent@sha256:<hex>"` | Revisions record and fingerprint it like a harness image; `HarnessImageMissing` applies unchanged; built-in harnesses are exempt from attestation (`controller.rs`), so no new gate |
| D-M5 | The engine reaches the pool through a **launcher `Backend`** (`MoleculeBackend`), routed per launch by a `RoutedBackend` | Every engine path (task supervisor, session supervisor, completion, sweeps, rewind) already talks to a `Backend`. A molecule run looks to the engine like a pod: `start` returns a handle and an A2A URL, `locate` answers liveness, `finish` tears down, `exec_in_sidecar` snapshots. Claims, leases, adoption, capacity retries, deadlines and cancel grace are reused, not rebuilt |
| D-M6 | The runner serves **one A2A agent per run** (contract §13.1) at a capability URL | The engine's stream, resubscribe, cancel and terminal mapping (§8.4) and its event caps apply unchanged. The URL path carries a random per-run secret |
| D-M7 | Grant enforcement in the runner **reuses the sidecar's code**: `daimyo-sidecar` becomes lib + bin, and the runner calls its `PolicyGate`, `ApprovalApi`, `Journal`, `archive` and `snapshot` | One policy engine, one approval and audit path, one journal format, one snapshot format. A molecule run is "the agent and its sidecar in one process", which is what the sidecar's contract already describes |
| D-M8 | **One shared pool per install**, chart-managed; discovery by headless-Service DNS | Hands-off like the rest of daimyo: no per-org configuration, nothing customer-visible. Tradeoff: one runner process may hold grants of several orgs in memory, isolated by the wasm sandbox (no sockets, preopened workspace only) rather than by a process per task as with the sidecar. Sharding pools per org later is a chart value, invisible to customers |
| D-M9 | Session workspaces live on the runner's local disk while hot, are **journaled to S3 at every turn** with the sidecar journal, and snapshotted on going cold; molecule's session state rides inside the workspace at `.daimyo/molecule/turns/<turn>.bin` | §7. It reuses the journal, fork, rewind and cold-restore machinery as is, and the per-turn state files make rewind and fork exact |
| D-M10 | Liveness is pinned to a runner **instance**: the handle stores the runner's address and boot id | A restarted or rescheduled runner has a new boot id, so its runs read as gone (`locate` → none) and the existing lost / cold paths apply. An address that left the Service is gone too. A connection error on a listed address is an error, retried, never a loss |
| D-M11 | Engine → runner calls carry a **bearer token** from a chart-generated Secret; a NetworkPolicy admits only daimyo-server | The start request carries the grants file (secrets), as the kata backend's Secret does |

## 4. Architecture

```mermaid
flowchart LR
  subgraph CP[daimyo-server: api, engine, controller]
    SUP[task / session supervisors]
    RB[RoutedBackend]
    KB[KataPodBackend]
    MB[MoleculeBackend]
    SUP --> RB
    RB -->|image and other harness agents| KB
    RB -->|harness.kind = molecule| MB
  end
  subgraph POOL[daimyo-molecule StatefulSet]
    API[runner API :8090]
    A2A[A2A per run]
    HOST[molecule-host / wasmtime]
    WS[(run workspaces, local disk)]
    API --> HOST
    A2A --> HOST
    HOST --- WS
  end
  MB -->|POST /v1/runs, locate, finish, exec, files| API
  SUP -->|A2A message/stream, resubscribe, cancel| A2A
  HOST -->|model key| LITELLM[LiteLLM]
  HOST -->|git token| GIT[GitLab]
  HOST -->|MCP credential| MCP[MCP servers]
  HOST -->|task token: approvals, audit, artifacts| CP
  HOST -->|journal, snapshots| S3[(org bucket)]
```

### 4.1 What the engine sees

`RoutedBackend` holds the configured pod backend (kata or fake) and, when the pool is enabled, a `MoleculeBackend`. It routes:

- `start` by `LaunchSpec.runtime` (new field, `pod` by default, `molecule` when the revision's harness is molecule);
- every handle-taking method (`locate`, `finish`, `exec_in_sidecar`, `replace_grants`, `read_grants`, `fetch_inputs`, `grant_binding`) by the handle's `runtime` field;
- `discard_unrecorded` to both backends, since an interrupted start of either kind may have left something behind;
- `prepare_grants`, `task_objects`, `delete_task_object` to the pod backend only (molecule agents cannot hold `kubernetes` grants, and the pool has no labelled cluster objects).

A molecule handle is `{"runtime":"molecule","workload":"<id>","runner":"http://<ip>:8090","bootId":"<ulid>","url":"http://<ip>:8090/a2a/<id>/<secret>"}`, persisted in `tasks.backend_handle` / `sessions.pod_handle` like any other.

### 4.2 Placement and capacity

The engine resolves the configured runner Service name (a headless Service, so DNS answers one A record per ready runner pod) and orders the addresses by rendezvous hash of the workload id. `start` tries them in that order. A runner at its `maxRuns` answers `503`; when every runner refuses, `start` returns `LaunchError::Capacity`, which the task and session supervisors already retry with backoff until the deadline (SPEC-0001 §8.3). Quotas stay at admission.

### 4.3 Runner API

All routes but `/healthz` and `/a2a/…` require `Authorization: Bearer <runner token>`. `GET /healthz` answers the runner's boot id and the agent component digests it holds.

| Route | Purpose |
|---|---|
| `POST /v1/runs` (body: `LaunchSpec`) | Prepare the run's directory (restore, journal restore, input files, skills), open its journal, register its A2A agent. `201 {bootId, path}`; `503` at capacity; `400` for a spec the runner cannot serve (unknown component digest) |
| `GET /v1/runs/{workload}` | `200 {bootId, path}` while the run exists, `404` otherwise |
| `DELETE /v1/runs/{workload}` | Cancel any running turn (hard), close the journal, delete the directory. Idempotent |
| `PUT /v1/runs/{workload}/grants`, `GET …/grants` | Replace (session renewal, policy refresh) or read the grants the run holds |
| `POST /v1/runs/{workload}/exec` (body `{args}`) | The sidecar subcommands the engine execs: `snapshot --url <PUT> --dir /workspace` (prints the sidecar's `SnapshotResult`) |
| `POST /v1/runs/{workload}/inputs` | Fetch presigned file inputs into the workspace before a later turn |
| `GET/PUT /v1/runs/{workload}/files/{path}`, `GET …/list`, `GET …/archive` | Live workspace reads and writes for the session file routes (§11a.5) |
| `GET /a2a/{workload}/{secret}[/readyz, /status, /.well-known/agent-card.json]`, `POST /a2a/{workload}/{secret}` | The run's A2A agent (contract §13.1) |

## 5. A run

```mermaid
sequenceDiagram
  participant S as Supervisor
  participant M as MoleculeBackend
  participant R as Runner
  participant W as wasm instance
  S->>M: start(LaunchSpec)
  M->>R: POST /v1/runs
  R-->>M: 201 {bootId, path}
  M-->>S: (handle, a2a url)
  S->>R: message/stream (TaskMessage)
  R->>W: instantiate, run(request)
  W-->>R: events (deltas, text, tool calls, results)
  R-->>S: status-update events
  W-->>R: outcome (answer, session state)
  R-->>S: final status (result)
  S->>M: finish(handle) at terminal
  M->>R: DELETE /v1/runs/{workload}
```

- **Request.** The run's `config_bundle` is the rendered harness document (§6.3). The runner builds molecule's `request`:
  - `config.system-prompt`: `systemPrompt`, then a note naming the git remotes the grants allow;
  - `action-space`: `tools` when `harness.tools.files` is on, `bash` when it is off;
  - `answer-schema`: the operation's output schema when the operation declares one;
  - `limits.max-turns`: `maxTurns` (default `u32::MAX`, unbounded — governed by deadline and budget); `deadline-ms`: the time left to the task deadline; `context-window`: runner config; spawn depth and concurrency: runner config (default 2 and 4, molecule's defaults);
  - `input`: the prompt rendered exactly as the TypeScript harness does: `promptTemplate` (CEL over `input`), else `input.prompt`, else the input as JSON, plus the `files` list and grader `feedback`. A cold-resumed turn with no state file replays `history` the same way.
- **Result.** `completed` → `{"result": {"text": answer}}`, or the parsed JSON answer for a structured operation (the engine's schema check decides). `canceled` → A2A `canceled`. `failed` and host errors → A2A `failed` with the message. `stuck` → `{"blocked": {"reason": "stuck", "details": {"answer": …}}}`, which ends `needs_review`.
- **Instance.** A fresh store per turn (molecule §5). The host's epoch deadline is the task deadline; the memory cap is the agent's `resources.memory`. Commands run as components from the runner's precompiled registry, each in its own store (molecule §4).

## 6. Bindings

### 6.1 Model

Each model grant is an `IssuedGrant::Model {upstream, token}`: the LiteLLM virtual key the broker minted with the grant's budget, model list and task metadata. The runner's `ModelProvider` is molecule's OpenAI-compatible provider pointed at `upstream` with that key and `model = harness.model`. Nothing changes in accounting: the engine already reads the key's spend into the ledger at the terminal (one-shot) or per turn (sessions). A model outside the grant, or a spent budget, is refused by LiteLLM; the model call fails and the run ends `failed`.

### 6.2 Tools and policies

- **Embedder tools.** Each MCP grant is listed through an rmcp Streamable-HTTP client against the grant's `upstream`, with its credential header (`IssuedGrant::Mcp`). The grant's `tools` allowlist and the policy's `deny` hide tools from the list (`PolicyGate::hides_mcp`), as the sidecar does on `tools/list`.
- **Bounded direct MCP tools + on-demand deferral.** Servers with at most 32 granted tools (`MCP_DIRECT_SERVER_MAX`) that fit within the 64-tool direct budget (`MCP_DIRECT_MAX`) are exposed directly as `mcp__<grant>__<tool>` with their full descriptions, JSON Schemas, `outputSchema`, and `annotations`. Larger or overflow servers route through on-demand meta-tools instead, so huge gateways neither blow up prompt context nor crowd out smaller everyday servers:
  - `mcp__daimyo__search_tools {query, limit?}`, whose description lists the deferred tools by server (switching large servers to `<prefix>_* (N)` summaries past 24,000 chars). It returns the matching tools' descriptions, JSON Schema parameters, `outputSchema`, and `annotations`: exact matches first (`tool`, `server.tool`, `server/tool`, `server__tool`), then prefix and keyword matches (default 10, max 25).
  - `mcp__daimyo__call_tool {server, tool, arguments}`, which calls one.
  Inside the runner an MCP tool is `mcp__<grant>__<tool>`, the name the sidecar's journal already splits: policy, audit, approvals and the journal see the tool a call reaches and its own arguments, never the wrapper. The search tool is journaled under no server.
- **Native Molecule tool names.** Molecule built-in tools (`bash`, `read_file`, `write_file`, `edit_file`, `glob`, `grep`, `task`, `update_plan`, `jobs`) are sent to the model verbatim with no wire-level renaming; Daimyo meta-tools use the `mcp__daimyo__*` namespace.
- **Task artifact upload (`mcp__daimyo__upload_artifact`).** Because wasm runs have no raw sockets or localhost sidecar proxy, the runner exposes a built-in `mcp__daimyo__upload_artifact {path, name?}` meta-tool whenever a turn is active with a `DaimyoApi` grant (including inside JS Code Mode). It resolves `path` beneath `/work` (accepting `/workspace` as an alias) with `cap-primitives` so neither `..` traversal nor guest-created symlinks can escape the workspace, streams regular files directly or packs directories into a streaming `.tar` archive (archiving nested symlinks as links without dereferencing them) within the 1 GiB `MAX_ARTIFACT_BYTES` cap, validates artifact names (`^[A-Za-z0-9._-]{1,128}$`, defaulting to the basename or `<dirname>.tar` / `workspace.tar`), and streams `PUT /v1/tasks/{id}/artifacts/{name}` with the run's live `DaimyoApi` bearer token. One-shot tasks target their own `TaskId` (guarded against mismatch); session turns target the active turn's `TaskId` (never the session id), and uploads are refused outside an active turn. The API stores the object in org S3, emits `daimyo.task.artifact.v1` (consumed by outcome graders and task archives), and writes the `artifact::write` audit row.
- **S3 grants (`http://s3.daimyo.internal`).** When a run holds one or more `IssuedGrant::S3` entries, guest env advertises `AWS_ENDPOINT_URL=http://s3.daimyo.internal`, `AWS_REGION`, `DAIMYO_S3_BUCKET`, and dummy AWS keys, and `GrantHttpHandler` routes `s3.daimyo.internal` (path-style) and `<bucket>.s3.daimyo.internal` (virtual-hosted) through `daimyo_sidecar::s3`'s exact bucket, prefix, read/write, 1 GiB `MAX_OBJECT_BYTES`, `memory/` exclusion, and SigV4 `UNSIGNED-PAYLOAD` re-signing rules against the live `GrantsCell`.
- **Dynamic model context window.** Before running a turn, the runner checks a process-wide cache populated from the model gateway's `GET <upstream>/models` (`max_input_tokens`) and hands that window to `AgentLimits::context_window`, falling back to `contextWindow` in `config.toml` when the gateway omits it or is unreachable.
- **Every call goes through `molecule:policy`.** The runner maps the call to the sidecar's policy engine:
  - `bash` → built-in group `bash`;
  - `read_file`, `write_file`, `edit_file`, `glob`, `grep` → built-in group `files`;
  - `mcp__daimyo__call_tool` → MCP `<grant>/<tool>` of the tool it names; a malformed one is denied;
  - `mcp__daimyo__search_tools`, `mcp__daimyo__upload_artifact`, `update_plan` and `task` (molecule's subagents) are orchestration tools, allowed without policy, like Claude Code's `TodoWrite` and `Agent` (§6.3). The search tool only describes tools the grants already allow, and artifact uploads are authorized and audited by the Daimyo API itself.
- **Decisions** come from `PolicyGate::decide_builtin` / `decide_mcp` with the org and agent lattices of §9.4, CEL `when` rules included. `allow` is audited through `ApprovalApi::audit` before the tool runs (an audit failure denies, as in the sidecar). `deny` returns molecule's `deny(reason)`: the reason becomes the tool result and the run continues. `ask` parks an approval through `ApprovalApi::park` and returns molecule's `ask(<approval id>)`; a background poll (`ApprovalApi::poll`) resolves it and delivers `approval(id, decision)` through molecule's control source, so cancel still works while a person decides. `allow_session` scopes, approval timeouts and assignees are the API's, unchanged.

### 6.3 Git

The git command component reaches a remote only through `molecule:git/remote`. The runner's hook accepts a URL only when:

- its origin is a git grant's `upstream`;
- its repository path matches the grant's `RepoPattern` (`so/scratch`, `so/*`), with the sidecar's path rules;
- for `receive-pack` (push), the grant's access is `write`.

It then forwards the smart-HTTP exchange with the grant's token as HTTP Basic (molecule's `HttpGitRemote`, no redirects). Per-agent identities (7f40da5) need nothing new: the token is the per-task PAT the broker minted, and the launcher's `GIT_AUTHOR_*`/`GIT_COMMITTER_*` attribution is passed to the git component's environment.

### 6.4 Events

| molecule event | daimyo `AgentEvent` (§13.4) |
|---|---|
| `delta {msg, block, kind, offset, text}` | `text_delta`, same fields; `tool-args` → `tool_args`, `tool-output` → `tool_output` |
| `text {msg, block, text}` | `text` with `msg`, `block` |
| `reasoning {msg, block, text}` | `reasoning` with `msg`, `block` |
| `tool-call {id, name, args-json}` | `tool_call {id, name, args}`, `server` = the grant for `mcp__…` tools |
| `tool-result {id, output, is-error}` | `tool_result {id, ok: !is-error, summary}` (output cut to 4 KiB) |
| `plan(text)` | `checkpoint {label: "plan", state: {plan}}` |
| `usage` | not forwarded: spend comes from LiteLLM |

Subagent events (paths `root/child-n`) carry the same mapping; their message ids are already unique per run. Deltas stay live-only (§11a.6): one-shot tasks drop them before relay; sessions publish them on the live subject. Successful `mcp__daimyo__upload_artifact` calls also emit a durable `artifact {name, uri}` agent event (relayed and journaled) and record the uploaded artifact metadata on the A2A task's `artifacts` list via `artifact-update`.

## 7. Workspaces and session state

- **Location.** Each run gets a directory on the runner's local volume, `<runs>/<workload>/{work,spool,skills}`. `work` is preopened as molecule's `/work` for the agent and every command; `skills` holds the bundle's skills, mounted read-only at `/skills`; `spool` is the journal's and snapshot's staging. The volume is an emptyDir sized by the chart (`molecule.runs.volumeSize`).
- **One-shot tasks.** The directory lives for the run and is deleted at `finish`. Input files land in `work/inputs` before the first turn, as in a pod.
- **Sessions while hot.** The directory survives across turns (the "pod" of a session is its run on one runner). Each turn is one instance start.
- **Session state and mid-turn checkpoints.** After every tool batch, `molecule-agent` emits `Event::Checkpoint(SessionState)`; the runner atomically writes it beneath `/work` via `cap-primitives` (`.daimyo/molecule/turns/<turn>.checkpoint.bin` for session turns, `.daimyo/molecule/turns/task.checkpoint.bin` for one-shot tasks) and immediately syncs the S3 journal when journaling is enabled. At the end of a session turn the runner atomically commits `work/.daimyo/molecule/turns/<turn>.bin`, removes the superseded `<turn>.checkpoint.bin`, and keeps the state in memory for the next hot turn. On a normal cold resume, fork, or rewind (`task.resume` absent), the runner loads the state of the last turn in `history` (ignoring any stale mid-turn checkpoint), so rewind (`both` and `conversation`) and fork are exact; without a state file it starts fresh and replays `history` into the prompt.
- **Persistence and durable resume (`durability.onLost: resume`, §8.7 of SPEC-0001).** Session runs and durable one-shot tasks carry a journal sink in their grants (`DAIMYO_JOURNAL=1`). The runner opens the sidecar `Journal` over `work`, calls `begin_turn` before each session turn, appends durable events, syncs on every tool result, every mid-turn checkpoint, periodically at `sink.interval_secs`, and at turn completion. When a runner pod dies or restarts mid-task or mid-turn, `locate` reports the run gone (new boot id or missing pod address), and the engine relaunches a fresh run on the pool with `journal_restore` (replaying `/work`, including any committed checkpoint), `grants.journal.resume_guard` armed with every open tool call, and `task.resume`. On resume (`task.resume` present), the runner checks `.daimyo/molecule/turns/<turn>.checkpoint.bin` (or `task.checkpoint.bin` for one-shot tasks) first: if present, `molecule-agent` resumes directly from that mid-turn checkpoint and receives a concise continuation / interrupted-tool notice without duplicating the original prompt; if lost before the first checkpoint, the runner falls back to the previous turn's state (or replays history / fresh start) and prepends the interrupted-tool / restart notice. The runner's MCP tool layer learns `readOnlyHint`/`idempotentHint` from `tools/list` into the journal's `ToolAnnotationStore` and enforces `Journal::claim_batch` before any upstream MCP call (direct, `mcp__daimyo__call_tool`, or JS Code Mode), returning `tool_interrupted` on the first retry of an unsafe interrupted call. Going cold execs `snapshot`, which packs `work` and reports the journal position sampled before and after, exactly as the sidecar does. Cold resume restores the journal chain (`journal_restore`) or the saved workspace (`restore`) before registering the A2A agent.

Why not keep workspaces in S3 only, or on a shared volume: S3-only would put a download on every turn's critical path and break the millisecond start; a RWX volume would add a storage dependency the cluster does not have and still need the journal for fork and rewind. Local disk plus the per-turn journal costs one sync per turn (off the start path) and loses nothing a session has committed when a runner dies.

## 8. Cancel, interrupt, approvals

- **Cancel** (`tasks/cancel`, a deadline, a parent's cascade): the runner sends molecule's `cancel(reason)` on the run's control source. The SDK stops at its next step and returns `canceled` with its session state (the turn's work kept). If the instance has not returned within 10 s, the host's hard kill drops the store (molecule §2.3); the session then resumes from the previous turn's state. The engine's 60 s grace (SPEC-0001 §8.5) bounds the whole thing as for pods.
- **Interrupt** (a session message with `interrupt: true`): the engine cancels the running turn as above, then sends the new message as the next turn, which resumes from the canceled turn's state. This is molecule's steering semantics at turn granularity.
- **Approvals**: §6.2.

## 9. Isolation and limits

- One wasm instance per run, per command and per subagent, each in a fresh store (molecule §5, §6).
- Epoch interruption every 10 ms; the store's deadline is the task deadline, and the host races every pending host call against it, so a stalled provider cannot outlive the run.
- Linear memory capped at the agent's `resources.memory` (default 2 GiB) across the agent and its commands.
- No `wasi:sockets`, no `wasi:http`: the agent and its commands reach models, tools and git only through the runner's hooks, which hold the credentials and enforce the grants.
- Commands are components from a registry precompiled at runner start (`git`, coreutils, `rg`, `jq`, `python3`, `sqlite3`).
- Per runner, at most `maxRuns` held runs (a hot session counts while it holds its directory).
- Not enforced in v1: a per-run disk quota (`resources.workspace`). The pool's emptyDir `sizeLimit` is the bound, shared by the runner's runs.

## 10. What molecule agents cannot declare

Compile refuses these on a molecule harness with `HarnessUnsupported`, naming the field:

- `harness.image` (the component comes from the server's pinned map);
- `harness.tools.web` (molecule has no web tools; use an MCP grant), and `harness.tools.bash` off (bash is molecule's base tool; policy `deny` still works per call);
- `kubernetes` and `tunnel` grants (only `model`, `git`, `http`, `mcp` and `s3` grants reach a wasm run);
- read-write mounted claims (`mounts` with `readOnly: false`, SPEC-0001 §11c.4; read-only mounts are supported);
- `sandboxes`.

`durability.onLost: resume` is supported for both one-shot tasks and session turns (§7, §11).

## 11. Failure and restart

| Event | What happens |
|---|---|
| daimyo-server replica dies | Runs keep running on the pool. Another replica adopts the lease, `locate` finds the run, and the supervisor resubscribes (A2A replay from the run's event record). |
| Runner pod dies or restarts | Its runs are gone: its address leaves the Service or answers with a new boot id, so `locate` → none. With `durability.onLost: fail` (default), one-shot tasks and in-flight session turns end `lost` (and an idle session goes `cold` and relaunches on the next message from the last committed turn). With `durability.onLost: resume`, the engine relaunches a fresh run within `maxResumes`, restores `/work` and any mid-turn checkpoint from the S3 journal, arms the MCP replay guard, and continues the task or turn from the checkpoint (§7). |
| Runner full | `503` → `LaunchError::Capacity` → the supervisors' capacity retry until the deadline. |
| Interrupted start (engine died before persisting the handle) | `discard_unrecorded` deletes the workload on every runner, then the engine mints anew and revokes the superseded set, as for pods. |
| Orphaned run (no engine ever finishes it) | The runner reaps runs past their deadline + 5 min. |
| Journal sync fails at a turn's end | The turn fails (`failed`, the error as message) rather than reporting a result whose state is not durable. |
| Runner process restarts in place (container restart, emptyDir kept) | At start the runner empties its runs directory: those runs belonged to the previous boot, which the engine already reads as gone. |

## 12. Proof and measurements

Run on 2026-10-25 against the local dev stack: Postgres, NATS and S3 from `deploy/dev/k8s` in `daimyo-dev` (cluster mode of `scripts/dev-native.sh`), with daimyo-server (debug build, `launcher.kind = "fake"` for pods, `[molecule]` pointing at `127.0.0.1:8090`) and one runner (release build) as local processes on an AMD Ryzen 9 9950X. The model is the real LiteLLM at `litellm.litellm.svc`, model `aether/qwen3.8-flash-next`: the broker minted a per-task virtual key for every task and session, as in production. The git remote is a local `git http-backend` that accepts a request only with the grant's token. Everything was driven through daimyo's public REST API with a token from a local OIDC issuer. The controller was not running (no CRDs on this stack); the org, project and agent were written into the store by `daimyo_config::reconcile_agent`, the function the controller calls on an `Agent` CR, so the revision is the real compiler's output.

### 12.1 What was proven

| Scenario | Evidence |
|---|---|
| One-shot task | Task `succeeded`; the task's event log holds the agent's `tool_call write_file`, `tool_result ok`, `tool_call read_file`, `tool_result "molecule one-shot"`, the final `text`, and the state transitions `admitted → starting → running → succeeded`. Result `{"text": "Created /work/notes.txt and read it back …"}`. |
| Two-turn session | Turn 1 ("remember the code word 'heron', write plan.md") and turn 2 ("what was the code word, what does plan.md say") both `succeeded`; turn 2 answered `heron` and quoted plan.md. The run kept `.daimyo/molecule/turns/1.bin` and `2.bin`; the session journal in S3 held 4 event segments, a base and 3 increments after turn 2. |
| Cold resume after a runner restart | Twice. (1) The runner process was restarted mid-session: the session went `cold` at the next heartbeat (new boot id → `locate` none); turn 3 relaunched the run from the S3 journal (run prepared in 74 ms, restore included), loaded turn 2's state and answered `heron`. (2) On the final build the runner went away entirely and turn 3 was sent while no runner existed: the turn waited in `starting` through the engine's capacity retry; once a runner came back, the run was rebuilt from the journal in 56 ms and turn 3 answered `heron` 0.5 s later. |
| Tool policy: allow and deny | Agent policy `bash: {policy: auto, when: "args.command.contains('secret') ? 'deny' : 'allow'"}`. `ls -la` ran (`tool_result ok`); `cat secret.txt` was refused (`tool_result ok=false`, `denied by policy (agent:bash=auto)`) and the run continued. The audit chain holds both decisions as `tool::call` rows by `task:proof/proof/helper/<task>` with decision `allow` and `deny`. |
| Git through a git grant | `git clone`, `checkout -b`, `commit`, `push` of a fresh branch (`refs/heads/molecule-proof-1792902307`) to the grant's repository `so/scratch` succeeded; the remote holds commit `cf90730` authored `daimyo-proof-helper <helper.proof@daimyo.invalid>` (the agent identity, through molecule's `agent_env`). Every request the git component made reached the remote with the grant's token. `git clone …/so/other.git` was refused by the runner (`not covered by any git grant`) before any request left it. Pushing over an existing branch with a diverged commit was refused by the remote as non-fast-forward, as it should be. |
| Concurrency | 8 tasks at once on one runner: all `succeeded`, each with its own answer; 8.8 s for all, dominated by the model. |

### 12.2 Cold start

Ten one-shot tasks ("reply with just the word ok"), back to back, on the final build with the runner warm and the host otherwise idle. Two earlier runs agree on every runner-side and `starting → running` figure:

| Stage | What it covers | p50 | max |
|---|---|---|---|
| Runner: run prepared | `POST /v1/runs`: directories, grants, A2A agent registered | 1 ms | 2 ms |
| Runner: agent ready | `message/stream` received → the agent's first model request: a fresh wasm instance from the precompiled component, plus the agent's own setup | 2 ms | 3 ms |
| Engine: `starting → running` | DNS lookup of the pool, `POST /v1/runs`, A2A stream opened (debug build of daimyo-server) | 34 ms | 47 ms |
| Engine: `admitted → starting` | grant minting, dominated by LiteLLM's key creation (the same cost a pod pays; 137 ms to 785 ms) | 666 ms | 785 ms |
| `running` → first durable agent event | the model's first answer | 164 ms | 3.1 s |

For comparison, a Kata pod takes ~4.5 s to start before the agent runs (molecule design §1); the molecule run is ready ~35 ms after `starting`. With the test suite running on the same host and Postgres, `starting → running` rose to a p50 of 137 ms (max 689 ms) while the runner-side figures stayed at 2 ms, so the added time is on the engine's side, whose state transitions write to that Postgres (not profiled further). The first task after restarting both the server and the runner paid 771 ms for `starting → running` (first use of both processes; not broken down further). A hot session turn's agent was ready in 6 ms; the first turn of a session in 30 ms (it starts the journal's turn, an S3 write). The runner precompiles its components at boot in 0.8–4.3 s, and its resident memory was 425 MiB after ~20 runs and 460 MiB with 8 concurrent runs (all command components, `python3` included, held compiled).

### 12.3 Found and fixed along the way

- molecule's SDK streamed only deltas and the plan: no final text, tool-call or tool-result events, so nothing durable reached daimyo's task log. Fixed in molecule (`b5e6dbd`, branch `daimyo-embedder`): `EventSink` gains `text`, `tool_call` and `tool_result`, and each model message gets its own id so its final text replaces its deltas.
- molecule's model provider read its key only from a process environment variable, and agents could not be given environment at all: fixed in molecule (`2bbb0e7`, `34d1b04`) with `provider_with_key` and `HostConfig::agent_env`.
- A restarted runner left the dead boot's run directories behind: the runner now clears them at start.
- Code review before the MR found, and this branch fixes:
  - host-side workspace access (session file routes, input fetches, the session state files) followed guest-made symlinks out of `/work`, into other runs on the same runner. Every such access now resolves beneath the workspace with `cap-primitives`, the crate molecule-host scopes `/work` with; a regression test plants relative and absolute links;
  - deleting a run (finish, close, reaper, retried start) did not wait for a running turn, whose last journal sync could then commit an empty workspace. Teardown now cancels the turn and waits for it (the hard kill bounds the wait), and a torn-down run stops journaling;
  - the git hook matched the grant pattern on the parsed URL; it now applies the sidecar's repository-path rules (`%`, `//`, `..`, segment charset) to the path as written first;
  - journal packing ran on the async workers all runs share; it now runs on a blocking thread;
  - an MCP server that failed once hid every MCP tool for the rest of the run; a failing client is now dropped and reconnected, and the other servers' tools stay listed;
  - a runner missing the pinned agent component failed the launch (409 now, and the engine tries the next runner); a missing run on a file route read as a missing file (410 now, mapped to unavailable so reads fall back to the journal);
  - compile now also refuses `calls` and `sandboxes` on a molecule agent; the runner handles SIGTERM.
- Not fixed (molecule's `git` component, outside daimyo): `git push origin <branch>` needs the full refspec `refs/heads/<b>:refs/heads/<b>`, `rev-parse`, `ls-remote` and `show <rev>:<path>` are unsupported, and remote-tracking refs resolve wrongly in `log`. An agent that reaches for them retries until molecule's stuck detection ends the task `needs_review`.


### 12.4 Checks

- `cargo fmt --all -- --check` and `cargo clippy --workspace --all-targets -- -D warnings` clean after the rebase on `origin/main`; the seven chart test scripts pass.
- The MR pipeline (fmt, clippy, build, helm-test, rust-test, rust-test-engine, python-test, ts-test, scripts-test) passed.
- The full workspace suite run locally passed 94 of 95 test binaries after the rebase (93 of 94 before). The failing binary was `engine_test` each time, with a different single test each run (`a_severed_stream_with_the_instance_gone_ends_lost`; earlier two adoption tests). Those runs shared the dev Postgres with the proof traffic, one advisory lock waited 62 s, every one of those tests passes alone, and CI's `rust-test-engine` passed.
- Not run: the runner image build (`build:daimyo-molecule`) does not run in MR pipelines; its first build is after merge.

## 13. Configuration

Server (`daimyo.toml`):

```toml
[harness.images]
molecule = "molecule-agent@sha256:<hex>"

[molecule]
# Headless Service (or a host name) resolving to the runner pods.
runners = "daimyo-molecule.daimyo-system.svc.cluster.local"
port = 8090
tokenFile = "/var/run/daimyo/molecule/token"
```

Runner (`daimyo-molecule.toml`):

```toml
listen = "0.0.0.0:8090"
tokenFile = "/var/run/daimyo/molecule/token"
components = "/opt/molecule/components"   # command components; agents/*.wasm are the agent components, by sha256
runs = "/var/lib/daimyo-molecule/runs"
maxRuns = 32
contextWindow = 131072
```

Helm: `molecule.enabled` renders the StatefulSet, the headless Service, the NetworkPolicy, the token Secret (generated once, kept across upgrades) and both config sections; `molecule.replicas`, `molecule.maxRuns`, `molecule.resources`, `molecule.runs.volumeSize` size it.

## 14. Open items

- Per-org runner pools (D-M8): recommended only if an org's threat model rules out sharing a process with another org's grants; a chart value, no customer-visible change.
- A first-class mid-turn steer in daimyo's session API would map directly to molecule's `steer` control.
- molecule's `git` component gaps (§12.3) belong in molecule: short refspecs in `push`, `rev-parse`, `ls-remote`, `show <rev>:<path>`, remote-tracking refs in `log`.
- A session keeps every turn's state file (`turns/<n>.bin`), so forks and rewinds to any turn are exact; with long sessions this grows the journal. Pruning to the turns a fork can still target is a follow-up.
- The workspace archive and file PUT routes buffer in memory (up to the 1 GiB PUT cap) in a process shared by all runs; spooling them to disk is a follow-up.
- Per-run disk quota (`resources.workspace`) is not enforced; the pool's emptyDir size bounds all runs together (§9).
- The proof ran the controller-free path (`reconcile_agent` into the store); an Agent CR through the controller on a cluster, and the runner image built by CI, are the first things to check on aether.
