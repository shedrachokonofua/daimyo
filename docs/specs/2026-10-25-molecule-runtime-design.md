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
- `kubernetes`, `http`, `s3` and `tunnel` grants, memory mounts and `durability.onLost: resume` for molecule agents (§10).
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
  HOST -->|task token: approvals, audit| CP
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

All routes but `/healthz` and `/a2a/…` require `Authorization: Bearer <runner token>`.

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
  - `limits.max-turns`: `maxTurns` (default 100); `deadline-ms`: the time left to the task deadline; `context-window`: runner config; spawn depth and concurrency: runner config (default 2 and 4, molecule's defaults);
  - `input`: the prompt rendered exactly as the TypeScript harness does: `promptTemplate` (CEL over `input`), else `input.prompt`, else the input as JSON, plus the `files` list and grader `feedback`. A cold-resumed turn with no state file replays `history` the same way.
- **Result.** `completed` → `{"result": {"text": answer}}`, or the parsed JSON answer for a structured operation (the engine's schema check decides). `canceled` → A2A `canceled`. `failed` and host errors → A2A `failed` with the message. `stuck` → `{"blocked": {"reason": "stuck", "details": {"answer": …}}}`, which ends `needs_review`.
- **Instance.** A fresh store per turn (molecule §5). The host's epoch deadline is the task deadline; the memory cap is the agent's `resources.memory`. Commands run as components from the runner's precompiled registry, each in its own store (molecule §4).

## 6. Bindings

### 6.1 Model

Each model grant is an `IssuedGrant::Model {upstream, token}`: the LiteLLM virtual key the broker minted with the grant's budget, model list and task metadata. The runner's `ModelProvider` is molecule's OpenAI-compatible provider pointed at `upstream` with that key and `model = harness.model`. Nothing changes in accounting: the engine already reads the key's spend into the ledger at the terminal (one-shot) or per turn (sessions). A model outside the grant, or a spent budget, is refused by LiteLLM; the model call fails and the run ends `failed`.

### 6.2 Tools and policies

- **Embedder tools.** Each MCP grant is listed through an rmcp Streamable-HTTP client against the grant's `upstream`, with its credential header (`IssuedGrant::Mcp`). Tools appear to the model as `mcp__<grant>__<tool>`, the name the sidecar's journal already splits. The grant's `tools` allowlist and the policy's `deny` hide tools from the list (`PolicyGate::hides_mcp`), as the sidecar does on `tools/list`.
- **Every call goes through `molecule:policy`.** The runner maps the call to the sidecar's policy engine:
  - `bash` → built-in group `bash`;
  - `read_file`, `write_file`, `edit_file`, `glob`, `grep` → built-in group `files`;
  - `mcp__<grant>__<tool>` → MCP `<grant>/<tool>`;
  - `update_plan` and `task` (molecule's subagents) are orchestration tools, allowed without policy, like Claude Code's `TodoWrite` and `Agent` (§6.3).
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

Subagent events (paths `root/child-n`) carry the same mapping; their message ids are already unique per run. Deltas stay live-only (§11a.6): one-shot tasks drop them before relay; sessions publish them on the live subject.

## 7. Workspaces and session state

- **Location.** Each run gets a directory on the runner's local volume, `<runs>/<workload>/{work,spool,skills}`. `work` is preopened as molecule's `/work` for the agent and every command; `skills` holds the bundle's skills, mounted read-only at `/skills`; `spool` is the journal's and snapshot's staging. The volume is an emptyDir sized by the chart (`molecule.runs.volumeSize`).
- **One-shot tasks.** The directory lives for the run and is deleted at `finish`. Input files land in `work/inputs` before the first turn, as in a pod.
- **Sessions while hot.** The directory survives across turns (the "pod" of a session is its run on one runner). Each turn is one instance start.
- **Session state.** At the end of every turn the runner writes molecule's serialized state to `work/.daimyo/molecule/turns/<turn>.bin` (atomically) and keeps it in memory for the next hot turn. On a turn that resumes (a relaunch after cold, a fork or a rewind), the runner loads the state of the last turn in `history` from that directory: the transcript and the workspace come back from the same journal chain, filtered to the same turn, so rewind (`both` and `conversation`) and fork are exact. With no state file for that turn the runner starts fresh and replays `history` into the prompt, like the TypeScript harness.
- **Persistence.** Session runs always carry a journal sink in their grants (§8.7 of SPEC-0001). The runner opens the sidecar `Journal` over `work`, calls `begin_turn` before each turn, appends every durable event with its turn, and `sync`s at the turn's end, so the turn's workspace and state are in the org bucket before the turn's terminal event reaches the engine. Going cold execs `snapshot`, which packs `work` and reports the journal position sampled before and after, exactly as the sidecar does. Cold resume restores the journal chain (`journal_restore`) or the saved workspace (`restore`) before registering the A2A agent.

Why not keep workspaces in S3 only, or on a shared volume: S3-only would put a download on every turn's critical path and break the millisecond start; a RWX volume would add a storage dependency the cluster does not have and still need the journal for fork and rewind. Local disk plus the per-turn journal costs one sync per turn (off the start path) and loses nothing a session has committed when a runner dies.

## 8. Cancel, interrupt, approvals

- **Cancel** (`tasks/cancel`, a deadline, a parent's cascade): the runner sends molecule's `cancel(reason)` on the run's control source. The SDK stops at its next step and returns `canceled` with its session state (the turn's work kept). If the instance has not returned within 10 s, the host's hard kill drops the store (molecule §2.3); the session then resumes from the previous turn's state. The engine's 60 s grace (SPEC-0001 §8.5) bounds the whole thing as for pods.
- **Interrupt** (a session message with `interrupt: true`): the engine cancels the running turn as above, then sends the new message as the next turn, which resumes from the canceled turn's state. This is molecule's steering semantics at turn granularity.
- **Approvals**: §6.2.

## 9. Isolation and limits

- One wasm instance per run, per command and per subagent, each in a fresh store (molecule §5, §6).
- Epoch interruption every 10 ms; the store's deadline is the task deadline, and the host races every pending host call against it, so a stalled provider cannot outlive the run.
- Linear memory capped at the agent's `resources.memory` (default 1 GiB) across the agent and its commands.
- No `wasi:sockets`, no `wasi:http`: the agent and its commands reach models, tools and git only through the runner's hooks, which hold the credentials and enforce the grants.
- Commands are components from a registry precompiled at runner start (`git`, coreutils, `rg`, `jq`, `python3`, `sqlite3`).
- Per runner, at most `maxRuns` held runs (a hot session counts while it holds its directory).
- Not enforced in v1: a per-run disk quota (`resources.workspace`). The pool's emptyDir `sizeLimit` is the bound, shared by the runner's runs.

## 10. What molecule agents cannot declare

Compile refuses these on a molecule harness with `HarnessUnsupported`, naming the field:

- `harness.image` (the component comes from the server's pinned map);
- `harness.tools.web` (molecule has no web tools; use an MCP grant), and `harness.tools.bash` off (bash is molecule's base tool; policy `deny` still works per call);
- `kubernetes`, `http`, `s3` and `tunnel` grants (no network path exists from a wasm instance; MCP grants are the tool path);
- memory mounts;
- `durability.onLost: resume` (molecule serializes state at the end of a run, so a lost run cannot continue mid-turn; a session keeps every committed turn regardless, §7).

## 11. Failure and restart

| Event | What happens |
|---|---|
| daimyo-server replica dies | Runs keep running on the pool. Another replica adopts the lease, `locate` finds the run, and the supervisor resubscribes (A2A replay from the run's event record). |
| Runner pod dies or restarts | Its runs are gone: its address leaves the Service or answers with a new boot id, so `locate` → none. One-shot tasks end `lost`. A session's in-flight turn ends `lost`; with nothing queued the session goes `cold`; the next message relaunches from the last committed journal chain, i.e. every finished turn. |
| Runner full | `503` → `LaunchError::Capacity` → the supervisors' capacity retry until the deadline. |
| Interrupted start (engine died before persisting the handle) | `discard_unrecorded` deletes the workload on every runner, then the engine mints anew and revokes the superseded set, as for pods. |
| Orphaned run (no engine ever finishes it) | The runner reaps runs past their deadline + 5 min. |
| Journal sync fails at a turn's end | The turn fails (`failed`, the error as message) rather than reporting a result whose state is not durable. |

## 12. Proof and measurements

Measured on the local dev stack (cluster-mode Postgres, NATS and S3 in `daimyo-dev`; daimyo-server and one runner as local processes; LiteLLM at `litellm.litellm.svc`). See §12.1–12.3, filled by the proof run.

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
components = "/opt/molecule/components"   # molecule-agent.wasm plus command components
runs = "/var/lib/daimyo-molecule/runs"
maxRuns = 32
contextWindow = 131072
```

Helm: `molecule.enabled` renders the StatefulSet, the headless Service, the NetworkPolicy, the token Secret (generated once, kept across upgrades) and both config sections; `molecule.replicas`, `molecule.maxRuns`, `molecule.resources`, `molecule.runs.volumeSize` size it.

## 14. Open items

- Per-org runner pools (D-M8): recommended only if an org's threat model rules out sharing a process with another org's grants; a chart value, no customer-visible change.
- A first-class mid-turn steer in daimyo's session API would map directly to molecule's `steer` control.
