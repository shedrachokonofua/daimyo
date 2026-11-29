# Daimyo

Self-hosted, multi-tenant agent control plane written in Rust.

Daimyo gives organizations a single place to declare, isolate, authenticate, observe, and operate AI agents — whether they run as custom containers speaking A2A, managed harness agents in Kata microVMs, or Wasm components on a shared Molecule runner pool.

```mermaid
flowchart TB
  subgraph Callers
    CLI["daimyoctl & humans"]
    MCP["MCP 2026-07-28 clients"]
    SVC["Services, A2A & webhooks"]
  end

  subgraph CP["daimyo-system (daimyo-server)"]
    API["api role<br/>REST + SSE, MCP, A2A, OIDC issuer"]
    ENG["engine role<br/>tasks, sessions, workflows, approvals, webhooks"]
    CTL["controller + outbox<br/>CRDs → immutable revisions, JetStream publisher"]
    PG[("PostgreSQL 17<br/>(RLS per org)")]
    NATS[("NATS JetStream<br/>(account per org)")]
  end

  subgraph EXEC["Execution plane"]
    KATA["&lt;org&gt;-tasks (Kata VM pods)<br/>daimyo-sidecar + agent"]
    SBX["&lt;org&gt;-tasks (Kata VM pods)<br/>ephemeral sandboxes"]
    MOL["daimyo-molecule<br/>Wasmtime runner pool"]
  end

  S3[("S3<br/>archives, files, artifacts, audit")]
  EXT["LiteLLM · GitLab · MCP servers · OpenBao · K8s"]

  CLI & MCP & SVC --> API
  API <--> PG
  ENG <--> PG
  CTL <--> PG
  CTL --> NATS
  NATS --> ENG
  ENG -->|launch, exec, stream| KATA & SBX & MOL
  KATA -->|localhost sidecar proxies| EXT
  MOL -->|host-managed grants| EXT
  KATA & MOL -->|task JWT| API
  ENG --> S3
```

---

## Core principles

- **No credential ever enters an agent container.** Every per-task or per-session grant (LLM virtual key, Git bot token, HTTP API secret, MCP auth, S3 prefix, Kubernetes ServiceAccount) lives inside a localhost sidecar (`daimyo-sidecar`) or the Wasm host (`daimyo-molecule`). The agent talks to `127.0.0.1` with placeholder tokens; the sidecar injects real credentials, enforces allowlists and tool policies, and parks `ask` calls on human approval.
- **Multi-tenant isolation in depth.** Organizations (`Org` → `Project` → `Agent`) are isolated independently across Kubernetes namespaces (`org-<org>` config, `<org>-tasks` execution), PostgreSQL Row-Level Security (`org_isolation`), dedicated NATS JetStream accounts, per-org OIDC issuers, and Cedar authorization policies.
- **One contract, multiple runtimes.** Every agent speaks A2A 0.3.0 over HTTP (`:8080`) or runs on a built-in harness (`claude-code`, `omp`, `strands`, `molecule`). High-isolation workloads run one Kata VM per task/session; high-density workloads run as Wasm component instances inside `daimyo-molecule` without creating a pod per run.
- **CRDs for intent, PostgreSQL for state, JetStream for events.** Kubernetes CRDs hold declarative specs compiled into immutable, fingerprinted revisions; PostgreSQL owns transactional invariants (quotas, budgets, leases, approvals, webhook subscriptions, hash-chained audit logs); NATS JetStream carries CloudEvents 1.0 streams for live tailing, triggers, and workflow waits.

---

## An agent at a glance

Agents, policies, workflows, schedules, and sandbox classes are Kubernetes custom resources reconciled by `daimyo-server` into immutable revisions:

```yaml
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Agent
metadata:
  name: reviewer
  namespace: org-personal
  labels:
    daimyo.shdr.ch/instance: daimyo
spec:
  project: personal
  contract: v1
  harness:
    kind: strands          # claude-code | omp | strands | molecule
    model: moira/balanced
    systemPrompt:
      inline: "Review pull requests concisely and cite exact file lines."
  resources:
    cpu: "2"
    memory: 4Gi
    workspace: 10Gi
    requests: { cpu: 250m, memory: 512Mi }
  operations:
    - name: review
      inputSchema:
        inline:
          type: object
          required: [prompt]
          properties:
            prompt: { type: string }
  grants:
    - name: models
      model: { models: [moira/balanced], budgetUsd: 2 }
    - name: code
      git: { repos: [so/daimyo], access: read }
    - name: tools
      mcp:
        url: https://meridian.example/mcp
        auth: { taskToken: { audience: meridian } }
        tools: ["git_*", "search_*"]
  sessions:
    enabled: true
    idleTtl: 15m
    maxLifetime: 24h
  endpoints:
    stable: { revision: latest }
```

---

## Capabilities

### Declarative CRDs (`daimyo.shdr.ch/v1alpha1`)

Generated directly from `crates/daimyo-types` (`daimyo-server crds`) and bundled in `deploy/helm/daimyo/crds/`:

| Kind | Purpose |
| --- | --- |
| `Org` | Tenant boundary: namespaces, OIDC issuers, quotas, monthly budget, S3 bucket, OpenBao prefix, git identity, LiteLLM team. |
| `Project` | Logical grouping and default scoping inside an org. |
| `Agent` | Container image or harness spec, operations with JSON Schemas, grants, tool policies, sessions, memory mounts, triggers, endpoints. |
| `ConfigBundle` | Versioned prompts, skills (`SKILL.md`), and config files pinned into each compiled agent revision. |
| `SandboxClass` | Fixed image digest or `imageRepository` prefix, CPU/memory/workspace requests & limits, default and max TTLs. |
| `Workflow` | Multi-step orchestration: agent calls, human approvals with form schemas, event waits, durable timers, CEL `if` branches, `parallel`/`map`, loops, sub-workflows. |
| `Schedule` | Cron triggers (with IANA timezone and overlap policy) starting agent tasks or workflow runs. |
| `Policy` | Org-scoped Cedar authorization policies layered atop the compiled baseline (`crates/daimyo-authz/baseline.cedar`). |

### Execution runtimes & harnesses

- **Custom image agents** implement the v1 A2A HTTP contract (`:8080`, `POST /` JSON-RPC `message/stream`, `GET /healthz`). Images are pinned by digest and verified by `daimyoctl conformance` before attestation.
- **Built-in harnesses** (`harness/`) let teams ship agents with zero boilerplate:
  - `claude-code` — Claude Code CLI inside a Kata pod.
  - `omp` / `omp-dev` — `omp` coding harness (with optional dev toolchains).
  - `strands` — `@strands-agents/harness` on Bun with native MCP output schemas, programmatic tool calling, interventions, and background jobs.
  - `molecule` — Wasm components executed inside the `daimyo-molecule` Wasmtime StatefulSet (`bins/daimyo-molecule`), eliminating per-run pod/VM overhead while preserving grants, memory mounts, delegation, and MCP `2026-07-28`.

### Zero-credential sidecar (`daimyo-sidecar`)

In every Kata task or session pod, `daimyo-sidecar` binds loopback-only listeners and terminates/re-signs every outbound grant:

| Loopback port | Role |
| --- | --- |
| `127.0.0.1:15000` | Sidecar readiness (`/readyz`), input delivery, and durable journal position. |
| `127.0.0.1:15001` | Model proxy (`model` grant) — LiteLLM virtual keys, per-task budget enforcement. |
| `127.0.0.1:15002` | Git proxy (`git` grant) — scoped repo allowlist, org/per-agent bot tokens. |
| `127.0.0.1:15003` | Daimyo API proxy — injects the task's signed OIDC JWT for delegation, artifacts, and sandboxes. |
| `127.0.0.1:15004` | HTTP proxy (`http` grant) — OpenBao secret headers or audience-scoped task tokens. |
| `127.0.0.1:15006` | MCP proxy (`mcp` grant + built-in Daimyo MCP) — filters `tools/list`, enforces glob allowlists and `allow`/`ask`/`deny` policies, parks `ask` calls on approvals. |
| `127.0.0.1:15007` | S3 proxy (`s3` grant) — prefix-scoped org bucket access with dummy client credentials. |
| `127.0.0.1:15008` | Tool-decision hook — evaluates built-in harness tool calls against the agent's policy rules. |
| `127.0.0.1:15009` | Kubernetes API proxy (`kubernetes` grant) — Secret-bound ServiceAccount forwarding. |

`tunnel` grants additionally allow the sidecar to dial outbound workload tunnels without touching any reserved platform port (`15000`–`15009`, `8080`).

### Identity, authorization & audit

- **OIDC everywhere:** Humans and services authenticate with org-configured OIDC issuers; every task receives its own ES256-signed workload JWT minted by Daimyo's per-org issuer (`/orgs/{org}/.well-known/openid-configuration`, `/orgs/{org}/jwks.json`, plus RFC 8693 token exchange at `/orgs/{org}/token`). Signer backends support local PEM keys or OpenBao Transit.
- **Cedar authorization:** Every REST, A2A, MCP, and sandbox action is evaluated against `crates/daimyo-authz/schema.cedarschema`, the non-overridable baseline (`baseline.cedar`), and the org's `Policy` CRs.
- **Tamper-evident audit & archives:** Every state transition and authorization decision is recorded in a per-org hash-chained audit log verifiable with `daimyoctl audit verify`. Completed tasks are fingerprinted and archived to S3 for reproducible evaluation (`daimyoctl eval compare`).

### Tasks, sessions, workflows, sandboxes & memory

- **Tasks:** At-most-once execution with JSON Schema input/output validation, deadlines, cancellation, quotas, durable crash-recovery journals, and CloudEvents 1.0 SSE streams.
- **Sessions:** Multi-turn conversations with warm pods while active and cold archival (workspace snapshot + checkpoint + transcript) when idle; supports `chat`, `warm`, `rewind`, `fork`, `upgrade`, file read/write, and background jobs.
- **Workflows & scripts:** Declarative `Workflow` CRs plus ad-hoc script workflows (`workflow-scripts:run`), human approval gates with structured forms, CEL expressions, and webhook/event/cron triggers.
- **Sandboxes:** Ephemeral Kata VMs provisioned from `SandboxClass` definitions (`create`, streaming `exec`, file/tar transfer, TTL clamping, automatic reaping) usable by tasks, services, or human principals.
- **Memory & files:** Org file storage (`files`), versioned Markdown memory stores (`memory-stores`) with hybrid semantic + reranked search, automatic daily Dreamer/Observer consolidation upkeep, and per-user conversation Recall (`recall:search`, `recall:forget`).

---

## Interfaces

### 1. REST + SSE (`/v1/*`)
- Full OpenAPI 3.1 spec served at `GET /v1/openapi.json` (verified by unit test against every mounted axum route).
- Every error returns RFC 9457 `application/problem+json` with `Retry-After` headers on quota/availability responses.
- Live CloudEvents 1.0 streams over `text/event-stream` with `Last-Event-ID` resume.

### 2. MCP `2026-07-28` (`POST /mcp`)
Stateless Streamable HTTP across `daimyo-server` replicas (no sticky sessions, RFC 9728 OAuth protected resource metadata at `/.well-known/oauth-protected-resource`):
- **Tools:** Manage agents, projects, tasks, sessions (`create`/`send`/`list`/`warm`/`rewind`/`fork`/`close`/`events_tail`), workflows, scripts, approvals, sandboxes (`create`/`exec`/`read_file`/`write_file`/`delete`), schedules, files, memory stores, and dreams — all scoped through the caller's Cedar policies.
- **Unbuffered SSE & progress:** `sandbox_exec` and blocking `session_send(wait=true)` stream live `notifications/progress` frames and cancel cleanly on client disconnect.
- **MCP Tasks (SEP-2663, `io.modelcontextprotocol/tasks`):** Clients advertising tasks capability receive Postgres-backed `CreateTaskResult` handles from `task_create`, non-blocking `session_send`, `workflow_start`, `workflow_run_script`, and `memory_dream`, and drive them statelessly via `tasks/get` (surfacing open tool/workflow approvals as `input_required` elicitations), `tasks/update` (resolving approvals), and `tasks/cancel`. Clients without the capability continue receiving normal synchronous tool results.
- **MCP Events (SEP-3415, `io.modelcontextprotocol/events`):** Catalog of `task.events`, `session.events`, `workflow.events`, and `approval.events` with portable cursors across all three delivery modes:
  - **Poll:** `events/list` + `events/poll` (`maxEvents`, `maxAgeMs`/`truncated`, `hasMore`).
  - **Push stream:** `events/stream` over unbuffered SSE (`active`, `event`, `heartbeat`, `terminated`).
  - **Webhooks:** `events/subscribe` + `events/unsubscribe` backed by PostgreSQL (`mcp_event_subscriptions`), mandatory endpoint verification (`/.well-known/mcp-webhook-receiver.json` + signed challenge), Standard Webhooks `v1,` HMAC-SHA256 signing with dual-sign secret rotation, DNS/IP SSRF protection (configurable via `[mcpWebhooks]`), and a singleton advisory-locked delivery worker.

### 3. A2A facade
Org-scoped Agent Cards and JSON-RPC endpoints at `/a2a/{org}/{project}/{agent}/.well-known/agent-card.json` and `POST /a2a/{org}/{project}/{agent}`.

### 4. `daimyoctl` CLI
```bash
# Authenticate via OIDC device flow
daimyoctl login --server https://daimyo.example --org personal

# Run a one-shot task or hold a multi-turn session
daimyoctl run reviewer --op review --input '{"prompt":"Check PR #42"}' --follow
daimyoctl chat reviewer

# Spin up an ephemeral Kata dev sandbox
SB=$(daimyoctl sandbox create --class dev --ttl 2h -o json | jq -r .id)
daimyoctl sandbox exec "$SB" -- bash -c 'nix --version && uname -a'
daimyoctl sandbox rm "$SB"

# Resolve parked approvals, inspect memory, verify audit chain, or attest an image
daimyoctl approvals list
daimyoctl memory search --store personal "deployment policy"
daimyoctl audit verify
daimyoctl conformance my-registry/agent@sha256:... --agent agent.yaml --attest
```

---

## Workspace layout

| Path | Responsibility |
| --- | --- |
| `bins/daimyo-server` | Single control-plane binary composing `api`, `engine`, `controller`, and `outbox` roles + `crds` generator. |
| `bins/daimyo-sidecar` | In-pod zero-credential loopback proxy (`15000`–`15009`), tool policy gate, and durable journal writer. |
| `bins/daimyo-molecule` | Wasmtime runner host executing `kind: molecule` Wasm agents with shared pool density. |
| `bins/daimyoctl` | Operator and developer CLI + agent conformance attestation runner. |
| `crates/daimyo-types` | Shared IDs, CRDs, agent contract v1, CloudEvent envelopes, and RFC 9457 `Problem` types. |
| `crates/daimyo-store` | PostgreSQL 17 persistence (`sqlx`), 68 migrations, RLS enforcement, advisory locks, outbox, MCP subscriptions. |
| `crates/daimyo-api` | Axum REST/SSE router, OpenAPI generator, A2A facade, and MCP `2026-07-28` server (tools, tasks, events, webhooks). |
| `crates/daimyo-engine` | Task/session state machines, admission, budgets, quotas, durable recovery, and memory upkeep. |
| `crates/daimyo-workflow` | Workflow runner, step scheduler, approvals, timers, CEL evaluation, and script execution. |
| `crates/daimyo-launcher` | Runtime backends (Kata Kubernetes pods + Molecule runner dispatch). |
| `crates/daimyo-sandbox` | `SandboxClass` lifecycle, pod manifests, exec streaming, file/tar I/O, and TTL reaper. |
| `crates/daimyo-broker` | Credential minting and revocation (LiteLLM virtual keys, GitLab tokens, OpenBao secrets, S3, K8s). |
| `crates/daimyo-identity` | Per-org OIDC issuer (PEM / OpenBao Transit ES256), JWKS, and RFC 8693 token exchange. |
| `crates/daimyo-authz` | Cedar schema, baseline policy, and org policy evaluator. |
| `crates/daimyo-config` | CRD controller and immutable agent revision compiler. |
| `crates/daimyo-events` | NATS JetStream publisher/consumer and CloudEvents stream subscriptions. |
| `crates/daimyo-archive` | S3 task archival, fingerprinting, and offline evaluation comparison. |
| `crates/daimyo-conformance` | Black-box agent contract conformance suite and signed attestations. |
| `crates/daimyo-a2a` | A2A 0.3.0 JSON-RPC client and server types. |
| `harness/` | Built-in harness images (`claude-code`, `omp`, `omp-dev`, `strands`, `workflow-runner`). |
| `sdk/` | Python and TypeScript agent SDKs (`sdk/python`, `sdk/typescript`). |
| `deploy/helm/daimyo` | Production Helm chart (server, pre-pull DaemonSet, optional CNPG Postgres, NATS subchart, Molecule StatefulSet). |

---

## Development

Prerequisites: Rust (`rust-toolchain.toml`, edition 2024 / MSRV 1.97), Docker/Colima, and [`go-task`](https://taskfile.dev) (or enter the Nix shell via `nix develop`).

```bash
# Start local PostgreSQL 17, NATS JetStream, and S3 (deploy/dev/compose.yaml)
task dev:up

# Build from the committed .sqlx offline cache
task build

# Run formatting, clippy (-D warnings), and the full workspace test suite
task fmt
task lint
task test

# Refresh .sqlx query metadata after changing SQL queries or migrations
task sqlx:prepare

# Print all generated Kubernetes CRDs
cargo run -p daimyo-server -- crds
```

`daimyo-server` is a single binary whose roles can run together in one deployment (relying on PostgreSQL advisory locks for singleton loops) or be split per role:

```bash
daimyo-server --config /etc/daimyo/daimyo.toml serve --roles api,engine,controller,outbox --migrate
```

---

## Deployment

Install via the bundled Helm chart in [`deploy/helm/daimyo`](deploy/helm/daimyo):

1. Install CRDs from `deploy/helm/daimyo/crds/` (or `daimyo-server crds`).
2. Configure PostgreSQL (bundled CNPG or external), NATS JetStream (bundled 3-replica subchart or external), S3 storage, OpenBao/PEM signer, LiteLLM upstream, and pinned harness/sidecar image digests in Helm values.
3. Optional: enable the Wasm runner pool with `molecule.enabled: true` and `molecule.agentComponent: molecule-agent@sha256:...` (see [`docs/ops/molecule-runners.md`](docs/ops/molecule-runners.md)).
4. Label every Daimyo CR (`Org`, `Project`, `Agent`, `ConfigBundle`, `SandboxClass`, `Workflow`, `Schedule`, `Policy`) with `daimyo.shdr.ch/instance: <controller.instance>` so the controller reconciles it.

## Further reading

- Architecture & v1 design specification: [`docs/specs/2026-10-06-daimyo-v1-design.md`](docs/specs/2026-10-06-daimyo-v1-design.md)
- Molecule Wasm runtime: [`docs/specs/2026-10-25-molecule-runtime-design.md`](docs/specs/2026-10-25-molecule-runtime-design.md) & [`docs/ops/molecule-runners.md`](docs/ops/molecule-runners.md)
- Automatic memory & Dreamer upkeep: [`docs/specs/2026-11-23-automatic-memory-design.md`](docs/specs/2026-11-23-automatic-memory-design.md)
- Conformance kit & attestations: [`docs/ops/conformance-kit.md`](docs/ops/conformance-kit.md)
- Upgrade & migration notes: [`docs/ops/upgrades.md`](docs/ops/upgrades.md)

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
