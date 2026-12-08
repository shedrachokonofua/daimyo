# Daimyo

**A self-hosted, multi-tenant control plane that runs AI agents on your Kubernetes cluster — as one-shot tasks, hibernating virtual-actor sessions, bounded multi-agent swarms, and deterministic workflows — each isolated in its own Kata microVM or WebAssembly sandbox, over REST, MCP, and A2A.**

Declare an agent once as a Kubernetes resource: what runtime it uses, which operations it serves, and what external capabilities it may touch. Daimyo compiles it into an immutable revision, runs it with zero credentials inside the sandbox, gates risky calls on human approval, persists every turn and work item in PostgreSQL, and writes every state change and policy decision to a verifiable hash-chained audit log.

```yaml
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Agent
metadata:
  name: reviewer
  namespace: org-acme
  labels:
    daimyo.shdr.ch/instance: daimyo
spec:
  project: backend
  contract: v1
  harness:
    kind: molecule        # molecule | strands | claude-code | omp
    model: anthropic/claude-sonnet-5-5
    systemPrompt: "Review pull requests concisely and cite exact file lines."
  operations:
    - name: review
      inputSchema:
        type: object
        required: [prompt]
        properties:
          prompt: { type: string }
  grants:
    - name: models
      model: { models: [anthropic/claude-sonnet-5-5], budgetUsd: 2 }
    - name: code
      git: { repo: acme/backend, access: read }
    - name: tools
      mcp:
        url: https://mcp.example.com/mcp
        auth: { taskToken: { audience: mcp-gateway } }
        tools: ["git_*", "search_*"]
  sessions:
    enabled: true
    idleTtl: 15m
    maxLifetime: 24h
  endpoints:
    stable: { revision: latest }
```

Call it from `daimyoctl`, REST/SSE, MCP, or A2A — as a one-shot task, a keyed long-lived actor session, or a specialist inside a swarm:

```bash
echo '{"prompt":"Check PR #42"}' > input.json
daimyoctl run acme/backend/reviewer.review -f input.json --follow

# Or address a durable, hibernating actor session by stable key
daimyoctl chat acme/backend/reviewer.review --key pr:42
```

> **Status:** early (`0.1`, API group `v1alpha1`). Resource schemas and APIs may still change.

## Why Daimyo

- **Zero credentials inside agents.** Model keys, Git tokens, MCP secrets, HTTP credentials, S3 keys, and Kubernetes ServiceAccounts never enter the agent's container or Wasm memory. Local proxies attach credentials after verifying grants — a prompt-injected agent cannot exfiltrate a key it never held.
- **Right-sized isolation per agent.** Run lightweight triage, research, and MCP orchestration agents as millisecond-start WebAssembly components on a shared [Molecule](https://github.com/shedrachokonofua/molecule) pool (~0.39 MiB idle memory), or run full Linux toolchains, Docker/Nix builds, and custom A2A images in dedicated Kata microVMs — using the same `Agent` CRD, policies, and APIs.
- **Virtual-actor sessions + runtime swarms.** Address long-lived sessions by stable logical key (`incident:talos-psi`, `pr:42`), steer running turns live via a durable outbox, hibernate idle sessions via covering S3 snapshots, schedule durable self-wake alarms, and compose specialist sessions into bounded, budget-capped swarms with peer messaging and a self-healing work ledger.
- **Layered memory & SQL-queryable recall.** Versioned, attach-per-workload Markdown memory stores (`memory_patch` with `expectedVersion` CAS, frontmatter descriptions, observer/dreamer/checker upkeep) paired with L0/L1/L2 progressive-disclosure transcript & tool-call recall — including `sqlparser`-validated read-only Postgres `recall_query` over FTS, `pg_trgm`, and `pgvector`, with automatic secret scrubbing and origin protection.
- **Deterministic guardrails around autonomous agents.** Combine autonomous agent turns and parallel swarm fan-outs with deterministic 0-LLM HTTP/MCP `call` steps (supporting OpenBao secrets and OAuth2 client credentials), parameterized HMAC webhooks, keyed/batched triggers, CEL gates, cron schedules, and human approval forms inside durable `Workflow`s.
- **Hard multi-tenancy & verifiable auditability.** Separate orgs by Kubernetes namespaces, PostgreSQL 17 row-level security, NATS JetStream accounts, per-org ES256 OIDC issuers, Cedar authorization policies, per-task `costUsd` spend ledgers, and hash-chained audit logs.
- **Standard protocols & GitOps-optional control.** OpenAPI 3.1 REST + CloudEvents SSE, stateless Streamable HTTP MCP `2026-07-28` (SEP-2663 Tasks, SEP-3415 Events/Webhooks), and A2A `0.3.0` — manage Agents, Projects, Workflows, Schedules, and S3-backed `ConfigBundle`s declaratively via Kubernetes CRDs or directly through REST, MCP, and `daimyoctl`.

### Is it for you?

Daimyo was built by one person to run agents for several separate orgs and projects on a home Kubernetes cluster ([Aether](https://github.com/shedrachokonofua/aether)). It fits if you already operate Kubernetes, run multiple autonomous or event-driven agents, and want strong isolation, spend bounds, and auditability with no secrets in agent sandboxes.

It expects real infrastructure: Kubernetes with Kata Containers, PostgreSQL 17, NATS JetStream, S3-compatible object storage, an OIDC provider, and a LiteLLM gateway (OpenBao is optional). There is no built-in web console; you operate it with `daimyoctl`, REST/SSE, or any MCP client.

If you just want one agent on a laptop, this is more than you need — [Molecule](https://github.com/shedrachokonofua/molecule) standalone or a plain agent CLI will serve you better.

## Core primitives

### Tasks (one-shot execution)

At-most-once runs with JSON Schema input/output validation, per-task deadlines, idempotency keys, cancellation, per-org/per-project concurrency quotas, LLM budget enforcement (`costUsd` spend tracking + `spec.harness.fallbackModels`), artifact uploads, and crash-recovery journaling (`durability.onLost: resume`). Completed tasks are content-fingerprinted and zstd-archived to S3 for offline evaluation (`daimyoctl eval compare`).

### Sessions (virtual actors)

Multi-turn stateful actors backed by PostgreSQL and S3:

- **Stable keyed addressing:** Create or route to sessions by logical key `(org, project, agent, owner, key)` with advisory-lock serialized single activation, `onMissing: create | drop`, and `onClosed: recreate | drop | reject`. Multiple triggers and workflow runs converge deterministically onto the same actor without duplicate sessions.
- **Serialized mailbox & live steering:** One active turn at a time per session, with queued messages, batched wake deliveries (`session_job_deliveries`), durable mid-turn **steering** (`session_steers` outbox with restart replay, explicit `steer: true/false`, and interactive `daimyoctl chat` input while replies stream), `interrupt`, background jobs, workspace file I/O, `fork`, `rewind`, and live revision `upgrade`.
- **Transparent hibernation:** Sessions can be born cold or cool after `idleTtl` (using covering cold snapshots to S3 at zero compute) and wake automatically on the next turn, trigger, swarm message, or alarm.
- **Durable self-scheduled alarms (`session_alarm`):** Sessions (or owners) can set, list, and cancel future wake-up timers (5s to 30d, up to 32 open per session) via REST, `daimyoctl sessions alarms`, or built-in MCP tools (`session_alarm_set/list/cancel`). Alarms survive server restarts, wake cold sessions, and auto-cancel when the session closes.

### Runtime Swarms (multi-actor coordination)

Dynamic, project-scoped groups of specialist sessions coordinated at runtime — no static topology CRD required:

- **Hard bounds:** One total USD spend ceiling (`budgetUsd` with tail-safe per-turn reservations), optional per-turn caps, one TTL, one causal `maxHops` loop guard, one `maxConcurrentSessions` hot-session cap, one resumable SSE event stream, and one atomic `:close`.
- **Optional keyed swarms:** Address standing swarms by `(org, project, owner, key)` for ongoing incidents or project boards (`onClosed: recreate | drop | reject`).
- **Addressed peer messaging:** `swarm_post` and `swarm_read` append to a durable, sequenced log (`swarm_events`), wake targeted member sessions (`to: [alias…]`), support `to: ["owner"]` replies and owner-only `steer: true`, and stamp every event with a server-verified `authorKind` (`user | service | member | engine`) and `authorPrincipal`.
- **Self-healing work ledger (`swarm_items`):** Optimistic CAS (`version`) work items with `blockedBy` DAG cycle checks, automatic unblock wakes when dependencies finish, and expiring leases (`leaseExpiresAt`, released automatically on expiry or member removal) so crashed specialists never wedge work.
- **Quiescence & event routing:** Emits `swarm.idle` when zero turns, deliveries, approvals, or active leases remain, and publishes all events to NATS JetStream (`daimyo.<org>.swarms.>`) for downstream triggers and workflow waits.

### Workflows, triggers, and schedules

Combine deterministic orchestration with autonomous reasoning:

- **Declarative `Workflow` graphs & ad-hoc scripts:** Compose `agent` steps (one-shot or keyed `session`), bounded `swarm` steps (spin up or reuse a keyed swarm with `onMissing: create | drop` and `onClosed: recreate | drop | reject`, wait for `swarm.idle`/close, collect `ownerMessages`, `lastOwnerMessage`, `items`, and `settledSpendUsd`, auto-close ephemeral swarms on completion/timeout/cancel), deterministic **0-LLM `call` steps** (HTTP or MCP calls through `WorkflowSpec.grants`, including OpenBao secret headers and `oauth2ClientCredentials`), human `approval` steps with JSON Schema forms, `waitEvent`, `timer`, CEL `condition`, `parallel`, `map`, `loop`, and sub-workflows.
- **Event triggers & webhooks:** Parameterized HMAC webhook verification (Grafana, GitHub, GitLab, Standard Webhooks) and NATS subject triggers (`daimyo.<org>.ext.>`, `.tasks.>`, `.swarms.>`) with CEL filters (`sha256()`, `slug()`, `sanitize_markdown()`, and verified `event.data.authorKind == "user"` gating), keyed overlap/cooldown/batching policies (`key`, `onOverlap`, `cooldown`, `batchWindow`, `batchMaxEvents`), and direct routing to tasks, keyed sessions, or swarms.
- **Cron schedules:** `Schedule` resources with 5-field cron, IANA timezones, DST-safe slot resolution, and overlap policies.

```yaml
# Example: deterministic workflow wrapping a bounded parallel swarm + human approval gate
steps:
  - id: investigate
    timeout: 30m
    swarm:
      ttl: 1h
      budgetUsd: 5.0
      members:
        - { agent: logs-analyst, operation: chat, alias: logs }
        - { agent: verifier, operation: chat, alias: verifier }
      to: [logs]
      prompt: '"Investigate alert: " + input.alertName'
  - id: approve-remediation
    approval:
      title: '"Approve fix: " + steps.investigate.output.lastOwnerMessage'
      assignees: ["group:oncall"]
      form: { type: object, properties: { notes: { type: string } } }
      decisions: [approve, reject]
```

### Memory, recall, and files

- **Attachable versioned memory stores (SPEC-0004):** Memory stores are first-class org/project resources with explicit optional `owner` (personal stores vs shared team/handbook stores — no hardcoded per-user namespace model). Callers and specs attach stores per task, session, or swarm member as `"store-name"` or `{ store, access: "read" | "write", instructions }`, authorized via Cedar `memory::attach` and mounted at `/memory/<store>` in both Kata pods and Molecule Wasm sandboxes, with frontmatter `description` indexing and concise guidance injected via `memoryBrief`.
- **Optimistic patching & observer/dreamer/checker upkeep:** Agents and callers update documents safely with `memory_patch` and `expectedVersion` CAS (plus full version history and restore). Background upkeep runs domain-agnostic observer, dreamer, and checker passes guided by per-store `upkeep.instructions` (with optional human approval gating) without enshrining one-off noise.
- **Bitter-Lesson L0/L1/L2 recall & SQL queries:** Past conversations and indexed tool calls are searchable progressively — lightweight L0 listings (`recall_list`), targeted L1 turn/tool reads (`recall_read`), and full L2 hybrid search (`recall_search`) plus **`sqlparser`-validated read-only PostgreSQL SQL (`recall_query`)** backed by FTS, `pg_trgm` fuzzy matching, and `pgvector` embeddings — exposed inside workloads and over `/mcp` alongside the `daimyo-recall` skill. Transcript indexing applies automatic **secret scrubbing** and **origin protection**, and workload recall stays strictly scoped to owned stores so shared handbooks never cross-link users' histories.
- **Zero-leak delegation & org files:** Delegated `spec.calls` never inherit a caller's memory unless opted in (`memory: read | write`). Each org also gets prefix-scoped S3 file storage with presigned upload/download and per-turn `/workspace/inputs` staging.

## Architecture

```mermaid
flowchart TB
  subgraph Callers
    CLI["daimyoctl & humans"]
    MCP["MCP 2026-07-28 clients"]
    SVC["Services, A2A & webhooks"]
  end

  subgraph CP["daimyo-system (daimyo-server)"]
    API["api role<br/>REST + SSE, MCP, A2A, OIDC issuer"]
    ENG["engine role<br/>tasks, keyed sessions, swarms, workflows,<br/>alarms, approvals, triggers, webhooks"]
    CTL["controller + outbox<br/>CRDs → immutable revisions, JetStream publisher"]
    PG[("PostgreSQL 17<br/>(RLS per org, advisory locks)")]
    NATS[("NATS JetStream<br/>(account per org)")]
  end

  subgraph EXEC["Execution planes"]
    KATA["&lt;org&gt;-tasks (Kata microVM pods)<br/>daimyo-sidecar + agent"]
    SBX["&lt;org&gt;-tasks (Kata microVM pods)<br/>ephemeral sandboxes"]
    MOL["daimyo-molecule<br/>Wasmtime runner pool"]
  end

  S3[("S3<br/>session checkpoints, archives, files, audit")]
  EXT["LLM Gateway · Git · MCP servers · OpenBao · K8s"]

  CLI & MCP & SVC --> API
  API <--> PG
  ENG <--> PG
  CTL <--> PG
  CTL --> NATS
  NATS --> ENG
  ENG -->|launch, wake, exec, stream| KATA & SBX & MOL
  KATA -->|localhost sidecar proxies| EXT
  MOL -->|host-managed grants| EXT
  KATA & MOL -->|ES256 workload JWT| API
  ENG --> S3
```

- **Kubernetes CRDs** (`daimyo.shdr.ch/v1alpha1`) hold declared config; the controller compiles immutable, content-fingerprinted revisions.
- **PostgreSQL 17** owns all transactional state: tasks, keyed sessions, swarms, work items, workflows, alarms, quotas, budgets, approvals, MCP tasks/subscriptions, and the hash-chained audit log, behind per-org RLS.
- **NATS JetStream** carries CloudEvents 1.0 streams (`ext`, `tasks`, `swarms`, `workflows`) for triggers, event waits, and live streaming.
- **S3** stores hibernated session workspaces/checkpoints, task archives, artifacts, and org files.

`daimyo-server` is a single binary with four composable roles (`api`, `engine`, `controller`, `outbox`). Run all four in one process or split them; singleton loops coordinate through PostgreSQL advisory locks.

## Execution planes & resources

### Where an agent runs

| Runtime | Isolation | Best for |
| --- | --- | --- |
| **`molecule`** ([Molecule](https://github.com/shedrachokonofua/molecule) pool) | Fresh WebAssembly instance per run/command inside a shared `daimyo-molecule` host (no guest sockets) | High-density lightweight agents: triage, research, MCP orchestration, swarm specialists (~0.39 MiB idle memory, millisecond starts) |
| **`claude-code`**, **`omp`**, **`strands`** | Dedicated Kata microVM pod (harness + `daimyo-sidecar` + always-on static Nix) | Native compilers/toolchains, Docker/Nix builds, browser automation, full Linux userland |
| **Custom image** | Dedicated Kata microVM pod speaking A2A `0.3.0` on `:8080` | Any agent framework, pinned by digest and verified with `daimyoctl conformance` |
| **`SandboxClass`** | Dedicated Kata microVM pod with TTL reaper | On-demand dev/exec environments for agents or humans (`create`, streaming `exec`, tar `cp`) |

**Molecule capabilities & bounds:**
- Supports `model` (with `fallbackModels`), `git`, `http`, `mcp`, and prefix-scoped `s3` grants (via virtual `AWS_ENDPOINT_URL=http://s3.daimyo.internal` with SigV4 re-signing and `memory/` exclusion), multimodal image `read_file`, bundled WASI P2 `everystate.wasm` (TLA+ checker), live mid-turn steering, built-in `daimyo` MCP tools (`memory_*`, `recall_*`, `swarm_*`, `session_alarm_*`, `upload_artifact`, delegation), and `durability.onLost: resume` with S3 workspace checkpoints and MCP replay protection.
- The revision compiler rejects `kubernetes` or `tunnel` grants, read-write mounts, sandboxes, web tools, or `harness.image` on Molecule agents (`HarnessUnsupported`). Within those bounds, switching `harness.kind` moves an agent between Wasm and Kata with zero caller changes.

### Kubernetes resources (`daimyo.shdr.ch/v1alpha1`)

Generated from `crates/daimyo-types` (`daimyo-server crds`) and shipped in [`deploy/helm/daimyo/crds/`](deploy/helm/daimyo/crds/). More examples live in [`deploy/examples/`](deploy/examples/).

| Kind | Purpose |
| --- | --- |
| `Org` | Tenant boundary: namespaces, OIDC issuers, quotas, monthly budget, S3 bucket, OpenBao prefix, git identity, LLM gateway team, external-agent host allowlist. |
| `Project` | Logical grouping and default scoping inside an org. |
| `Agent` | Harness or image spec, JSON Schema operations, `trust` boundary, grants, tool policies, sessions, memory mounts, triggers (task / keyed session / swarm), endpoints. |
| `ConfigBundle` | Versioned prompts, skills (`SKILL.md`), and config files (inline or S3-backed) pinned into compiled agent revisions, manageable via CRDs or REST/CLI. |
| `SandboxClass` | Fixed image digest or `imageRepository` prefix, CPU/memory/workspace limits, and default/max TTLs. |
| `Workflow` | Multi-step graph or script: `agent`, `swarm`, 0-LLM `call`, `approval`, `waitEvent`, `timer`, `condition`, `parallel`, `map`, `loop`, sub-workflows, and keyed/batched triggers. |
| `Schedule` | 5-field cron triggers (IANA timezone + overlap policy) launching agent tasks or workflow runs. |
| `Policy` | Org-scoped Cedar authorization policies layered atop the non-overridable baseline. |

## Security model

### Zero credentials in the sandbox

In Kata pods, **`daimyo-sidecar`** listens on loopback only; the agent sends unauthenticated local requests and the sidecar checks grants/policies, injects the real credential, and forwards upstream. In the Wasm pool, **`daimyo-molecule`** enforces grants and tool policies directly in the host runtime while guests have no sockets at all.

<details>
<summary><strong>Sidecar loopback ports and grant proxies</strong></summary>

| Sidecar loopback port | Grant / role |
| --- | --- |
| `127.0.0.1:15000` | Sidecar readiness (`/readyz`), input delivery, and durable journal position. |
| `127.0.0.1:15001` | **Model proxy** (`model` grant) — virtual keys & per-task / per-swarm USD budget enforcement. |
| `127.0.0.1:15002` | **Git proxy** (`git` grant) — scoped repo allowlist, read/write separation, org/per-agent bot tokens. |
| `127.0.0.1:15003` | **Daimyo API proxy** — injects the workload's ES256 JWT for delegation, artifacts, sandboxes, swarms, and alarms. |
| `127.0.0.1:15004` | **HTTP proxy** (`http` grant) — OpenBao secret headers, OAuth2 client-credentials, or audience-scoped task tokens. |
| `127.0.0.1:15006` | **MCP proxy** (`mcp` grant + built-in `daimyo` MCP) — filters `tools/list`, enforces glob allowlists & `allow`/`ask`/`deny` policies, parks `ask` calls on approvals. |
| `127.0.0.1:15007` | **S3 proxy** (`s3` grant) — prefix-scoped org bucket access with placeholder guest credentials. |
| `127.0.0.1:15008` | **Tool-decision hook** — evaluates built-in harness tool calls against agent policy rules. |
| `127.0.0.1:15009` | **Kubernetes API proxy** (`kubernetes` grant) — Secret-bound ServiceAccount forwarding. |

A `tunnel` grant also allows outbound workload tunnels on any port outside the reserved platform range (`15000`–`15009`, `8080`).

</details>

### Trust boundaries & prompt-injection defenses

- **`trust: private | external`:** Agents handling untrusted external content can be marked `trust: external` (with allowed hosts governed by `Org.spec.externalAgents`). External agents cannot attach org memory, cannot call peer swarm tools directly (their final outputs auto-post to a configured `replyTo` alias), and cannot self-schedule session alarms.
- **Untrusted delivery framing:** Cross-member swarm messages (`<swarm_message>`), work-item wakes (`<swarm_item>`), and scheduled alarms (`<session_alarm>`) are wrapped in explicit untrusted-content XML envelopes with sanitized attributes and escaped content.
- **Verified authorship:** Every `swarm_events` row and NATS CloudEvent carries a server-stamped `authorKind` (`user | service | member | engine`) and `authorPrincipal` so downstream triggers can enforce rules like `event.data.authorKind == "user"` before waking privileged agents.

### Identity, Cedar authorization, and audit

- **Identity:** Humans and services authenticate via org-configured OIDC issuers. Every task/session workload gets a short-lived ES256 JWT from Daimyo's per-org issuer (`/orgs/{org}/.well-known/openid-configuration`, `/orgs/{org}/jwks.json`, RFC 8693 token exchange at `/orgs/{org}/token`), signed with local PEM keys or OpenBao Transit and carrying optional `swarm_id` / `swarm_alias` claims.
- **Authorization:** Every REST, A2A, MCP, sandbox, swarm, and alarm action is evaluated in Cedar against [`schema.cedarschema`](crates/daimyo-authz/schema.cedarschema), the non-overridable [`baseline.cedar`](crates/daimyo-authz/baseline.cedar), and org `Policy` CRs.
- **Audit:** Per-org hash-chained audit log verified with `daimyoctl audit verify`, plus daily S3 export.

## Protocols

### MCP `2026-07-28` (`POST /mcp`)

Stateless Streamable HTTP server (no sticky sessions required) with RFC 9728 OAuth protected-resource metadata at `/.well-known/oauth-protected-resource`:

| Capability | Details |
| --- | --- |
| **Control-plane toolset** | Agents, projects, tasks, sessions (`create`/`send`/`list`/`warm`/`rewind`/`fork`/`close`/`events_tail`), swarms (`swarm_create`/`get`/`post`/`read`/`items`/`close`), workflows, scripts, approvals, sandboxes, schedules, files, memory stores (`memory_read`/`write`/`patch`/`search`/`dream`), and recall (`recall_list`/`read`/`query`/`search`) — all Cedar-authorized. |
| **Built-in workload MCP** | Exposed inside sandboxes by `daimyo-sidecar` and `daimyo-molecule` (`memory_*`, `recall_*`, `swarm_post/read/members/item_*`, `session_alarm_set/list/cancel`, `upload_artifact`, delegation) scoped strictly to the workload's grants and trust level. |
| **Unbuffered SSE & progress** | `sandbox_exec` and blocking `session_send(wait=true)` stream live `notifications/progress` frames and cancel cleanly on disconnect. |
| **MCP Tasks (SEP-2663)** | Clients advertising `io.modelcontextprotocol/tasks` get Postgres-backed task handles; pending tool/workflow approvals surface as `input_required` elicitations resolved statelessly via `tasks/update`. |
| **MCP Events (SEP-3415)** | Portable cursors over `task.events`, `session.events`, `workflow.events`, and `approval.events` via Poll, SSE Stream, or verified Webhooks (Standard Webhooks `v1,` HMAC-SHA256 + SSRF protection). |

### REST and SSE (`/v1/*`) & A2A `0.3.0`

- **REST / SSE:** OpenAPI 3.1 spec served at `GET /v1/openapi.json` (CI-verified against mounted routes), RFC 9457 `application/problem+json` errors with `Retry-After`, and resumable CloudEvents 1.0 SSE streams (`Last-Event-ID` / `?after=`).
- **A2A `0.3.0`:** Per-agent Agent Card at `/a2a/{org}/{project}/{agent}/.well-known/agent-card.json` and JSON-RPC endpoint at `POST /a2a/{org}/{project}/{agent}`.

## Getting started

### Operate Daimyo with `daimyoctl`

```bash
# Point the CLI at your server and org, then sign in with the OIDC device flow
export DAIMYO_SERVER=https://daimyo.example.com DAIMYO_ORG=acme
daimyoctl login --issuer https://sso.example.com/realms/acme

# Run a one-shot task, or attach to a keyed virtual-actor session
daimyoctl run acme/backend/reviewer.review -f input.json --follow
daimyoctl sessions create acme/backend/reviewer.review --key pr:42
daimyoctl sessions ls --state open --key pr:42
daimyoctl sessions alarms set "$SESSION_ID" --delay-seconds 900 --message "Recheck CI status"

# Spin up a bounded specialist swarm, post work, track items, and stream live events
SWARM=$(daimyoctl swarms create --project backend --key incident:42 \
  --budget-usd 5 --ttl 2h \
  --member logs.chat:logs --member verifier.chat:verifier:warm -o json | jq -r .id)
daimyoctl swarms post "$SWARM" --to logs --body "Investigate elevated 5xx on checkout"
daimyoctl swarms items "$SWARM"
daimyoctl swarms events "$SWARM" --follow
daimyoctl swarms close "$SWARM"

# Start a throwaway Kata sandbox
SB=$(daimyoctl sandbox create --class shell --ttl 2h -o json | jq -r .id)
daimyoctl sandbox exec "$SB" -- bash -c 'uname -a && pwd'
daimyoctl sandbox rm "$SB"

# Approvals, memory, audit verification, and agent conformance attestation
daimyoctl approvals ls
daimyoctl memory ls engineering
daimyoctl audit verify
daimyoctl conformance my-registry/agent@sha256:... --agent agent.yaml --attest
```

### Develop locally

Requires Rust (pinned in `rust-toolchain.toml`; edition 2024, MSRV 1.97), Docker or Colima, and [`go-task`](https://taskfile.dev). `nix develop` provides everything.

```bash
git clone https://github.com/shedrachokonofua/daimyo && cd daimyo

# Fetch the pinned Molecule source (set MOLECULE_GIT_URL to use a mirror)
bash scripts/prepare-molecule.sh

# Start PostgreSQL 17, NATS JetStream, and S3 (deploy/dev/compose.yaml)
task dev:up

# Build from the committed .sqlx offline cache
task build

# Format, lint (clippy -D warnings), and test
task fmt
task lint
task test

# Refresh .sqlx offline metadata after changing SQL queries or migrations
task sqlx:prepare
```

Run every control-plane role in one process:

```bash
daimyo-server --config /etc/daimyo/daimyo.toml serve --roles api,engine,controller,outbox --migrate
```

### Deploy to Kubernetes

The Helm chart lives in [`deploy/helm/daimyo`](deploy/helm/daimyo).

1. Install CRDs from [`deploy/helm/daimyo/crds/`](deploy/helm/daimyo/crds/) (or emit them with `daimyo-server crds`).
2. Configure Helm values for PostgreSQL (bundled CloudNativePG or external), NATS JetStream (bundled 3-replica subchart or external), S3, the signer (OpenBao or PEM), the LLM gateway, and pinned harness/sidecar image digests.
3. Optional: enable the Wasm pool with `molecule.enabled: true` and `molecule.agentComponent: molecule-agent@sha256:...` (see [`docs/ops/molecule-runners.md`](docs/ops/molecule-runners.md)).
4. Label every Daimyo custom resource with `daimyo.shdr.ch/instance: <controller.instance>`.

## Repository layout

<details>
<summary><strong>Binaries, crates, harnesses, and SDKs</strong></summary>

| Path | Responsibility |
| --- | --- |
| `bins/daimyo-server` | Control-plane binary composing `api`, `engine`, `controller`, and `outbox` roles + `crds` generator. |
| `bins/daimyo-sidecar` | In-pod zero-credential loopback proxy (`15000`–`15009`), built-in MCP server, tool policy gate, and durable journal writer. |
| `bins/daimyo-molecule` | Wasmtime runner host executing `kind: molecule` Wasm agents on a shared high-density pool. |
| `bins/daimyoctl` | Operator and developer CLI (tasks, keyed sessions, alarms, swarms, workflows, sandboxes, memory, audit, conformance). |
| `crates/daimyo-types` | Shared IDs, CRDs, agent contract v1, swarm/session/alarm models, CloudEvents, and RFC 9457 `Problem` types. |
| `crates/daimyo-store` | PostgreSQL 17 persistence (`sqlx`), migrations, RLS enforcement, advisory locks, outbox, MCP subscriptions. |
| `crates/daimyo-api` | Axum REST/SSE router, OpenAPI 3.1 generator, A2A `0.3.0` facade, and MCP `2026-07-28` server. |
| `crates/daimyo-engine` | Task, keyed session, and runtime swarm state machines, admission, spend ceilings, quotas, durable recovery, and memory dreaming. |
| `crates/daimyo-workflow` | Declarative & script workflow engine (`agent`, `swarm`, `call`, `approval`, `waitEvent`, `timer`), triggers, alarms, and schedules. |
| `crates/daimyo-workload` | Shared workload grant contracts, built-in MCP tool handlers, and sandbox/sidecar/molecule wire helpers. |
| `crates/daimyo-expr` | CEL expression compilation and evaluation for workflow branching, triggers, and transforms. |
| `crates/daimyo-cron` | 5-field cron scheduling in IANA timezones with DST-safe slot resolution. |
| `crates/daimyo-launcher` | Runtime backends (Kata Kubernetes pods + Molecule Wasm runner dispatch). |
| `crates/daimyo-sandbox` | `SandboxClass` lifecycle, pod manifests, exec streaming, file/tar I/O, and TTL reaper. |
| `crates/daimyo-broker` | Short-lived credential minting and revocation (LLM virtual keys, Git tokens, OpenBao secrets, S3, K8s). |
| `crates/daimyo-identity` | Per-org OIDC issuer (PEM / OpenBao Transit ES256), JWKS, and RFC 8693 token exchange. |
| `crates/daimyo-authz` | Cedar schema, non-overridable baseline policy, and org policy evaluator. |
| `crates/daimyo-config` | Kubernetes CRD controller and immutable agent revision compiler. |
| `crates/daimyo-events` | NATS JetStream publisher/consumer and CloudEvents stream subscriptions. |
| `crates/daimyo-archive` | S3 task archival, fingerprinting, and offline evaluation comparison. |
| `crates/daimyo-conformance` | Black-box agent contract conformance suite and signed attestations. |
| `crates/daimyo-a2a` | A2A `0.3.0` JSON-RPC client and server types. |
| `crates/daimyo-supervise` | Panic-isolating loop supervisor with exponential backoff for server subsystems. |
| `crates/daimyo-telemetry` | Structured JSON logging and OpenTelemetry OTLP/HTTP span export. |
| `harness/` | Built-in harness images (`claude-code`, `omp`, `strands`, `workflow-runner`). |
| `sdk/` | Python (`sdk/python`) and TypeScript (`sdk/typescript`) agent SDKs. |
| `deploy/helm/daimyo` | Production Helm chart (server, pre-pull DaemonSet, optional CNPG Postgres, NATS, Molecule StatefulSet). |

</details>

## Further reading

- Core design specification: [`docs/specs/2026-10-06-daimyo-v1-design.md`](docs/specs/2026-10-06-daimyo-v1-design.md)
- Swarms, keyed sessions, and durable alarms (SPEC-0005): [`docs/specs/2026-12-07-swarms-and-keyed-sessions-design.md`](docs/specs/2026-12-07-swarms-and-keyed-sessions-design.md)
- Molecule Wasm runtime: [`docs/specs/2026-10-25-molecule-runtime-design.md`](docs/specs/2026-10-25-molecule-runtime-design.md) and [`docs/ops/molecule-runners.md`](docs/ops/molecule-runners.md)
- Automatic memory & memory attachments: [`docs/specs/2026-11-23-automatic-memory-design.md`](docs/specs/2026-11-23-automatic-memory-design.md) and [`docs/specs/2026-11-28-memory-attachments-design.md`](docs/specs/2026-11-28-memory-attachments-design.md)
- Conformance kit and attestations: [`docs/ops/conformance-kit.md`](docs/ops/conformance-kit.md)
- Upgrades and migrations: [`docs/ops/upgrades.md`](docs/ops/upgrades.md)

## License

Dual-licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.
